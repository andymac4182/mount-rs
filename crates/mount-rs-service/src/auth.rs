//! OIDC signature verification and exact catalog grant evaluation.

use aws_lc_rs::signature::{
    ECDSA_P256_SHA256_FIXED, RSA_PKCS1_2048_8192_SHA256, RsaPublicKeyComponents, UnparsedPublicKey,
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::net::IpAddr;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use url::Url;

use crate::catalog::{CatalogSnapshot, GrantDefinition, Permission};

const MAX_TOKEN_BYTES: usize = 16 * 1024;
const MAX_JWKS_BYTES: usize = 256 * 1024;
const MAX_TOKEN_LIFETIME_SECONDS: i64 = 12 * 60 * 60;
const CLOCK_SKEW_SECONDS: i64 = 60;

#[must_use]
pub fn is_safe_public_https_url(value: &str) -> bool {
    let Ok(url) = Url::parse(value) else {
        return false;
    };
    let Some(host) = url.host_str() else {
        return false;
    };
    if url.scheme() != "https"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.port().is_some_and(|port| port != 443)
    {
        return false;
    }
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    if matches!(host.as_str(), "localhost" | "metadata.google.internal")
        || host.ends_with(".localhost")
        || host.ends_with(".local")
        || host.ends_with(".internal")
    {
        return false;
    }
    let ip_host = host.trim_start_matches('[').trim_end_matches(']');
    ip_host.parse::<IpAddr>().map_or(true, is_public_ip)
}

fn is_public_ip(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(address) => {
            let octets = address.octets();
            !(address.is_private()
                || address.is_loopback()
                || address.is_link_local()
                || address.is_broadcast()
                || address.is_documentation()
                || address.is_multicast()
                || address.is_unspecified()
                || octets[0] == 0
                || octets[0] >= 240
                || (octets[0] == 100 && (64..=127).contains(&octets[1]))
                || (octets[0] == 198 && (18..=19).contains(&octets[1])))
        }
        IpAddr::V6(address) => {
            if let Some(mapped) = address.to_ipv4_mapped() {
                return is_public_ip(IpAddr::V4(mapped));
            }
            !(address.is_loopback()
                || address.is_unspecified()
                || address.is_unique_local()
                || address.is_unicast_link_local()
                || address.is_multicast()
                || address.segments()[0] == 0x2001 && address.segments()[1] == 0x0db8)
        }
    }
}

#[derive(Deserialize)]
struct DiscoveryDocument {
    issuer: String,
    jwks_uri: String,
}

pub fn validated_jwks_uri(issuer: &str, document: &str) -> Result<String, AuthError> {
    if document.len() > MAX_JWKS_BYTES {
        return Err(AuthError("OIDC discovery document too large"));
    }
    let document: DiscoveryDocument =
        serde_json::from_str(document).map_err(|_| AuthError("invalid OIDC discovery"))?;
    if document.issuer != issuer || !is_safe_public_https_url(&document.jwks_uri) {
        return Err(AuthError("untrusted OIDC discovery"));
    }
    Ok(document.jwks_uri)
}

async fn fetch_public_https(url: &str) -> Result<String, AuthError> {
    if !is_safe_public_https_url(url) {
        return Err(AuthError("untrusted OIDC metadata URL"));
    }
    let parsed = Url::parse(url).map_err(|_| AuthError("invalid OIDC metadata URL"))?;
    let host = parsed
        .host_str()
        .ok_or(AuthError("invalid OIDC metadata host"))?;
    let dns_host = host.trim_start_matches('[').trim_end_matches(']');
    let addresses: Vec<SocketAddr> = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::net::lookup_host((dns_host, parsed.port_or_known_default().unwrap_or(443))),
    )
    .await
    .map_err(|_| AuthError("OIDC metadata DNS timeout"))?
    .map_err(|_| AuthError("OIDC metadata DNS unavailable"))?
    .collect();
    if addresses.is_empty() || addresses.iter().any(|address| !is_public_ip(address.ip())) {
        return Err(AuthError("untrusted OIDC metadata address"));
    }
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(10))
        .resolve_to_addrs(dns_host, &addresses)
        .build()
        .map_err(|_| AuthError("OIDC metadata client unavailable"))?;
    let mut response = client
        .get(url)
        .send()
        .await
        .map_err(|_| AuthError("OIDC metadata unavailable"))?;
    if !response.status().is_success() {
        return Err(AuthError("OIDC metadata unavailable"));
    }
    if response
        .content_length()
        .is_some_and(|length| length > MAX_JWKS_BYTES as u64)
    {
        return Err(AuthError("OIDC metadata too large"));
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| AuthError("OIDC metadata unavailable"))?
    {
        if bytes.len() + chunk.len() > MAX_JWKS_BYTES {
            return Err(AuthError("OIDC metadata too large"));
        }
        bytes.extend_from_slice(&chunk);
    }
    String::from_utf8(bytes).map_err(|_| AuthError("OIDC metadata is not UTF-8"))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthError(&'static str);

impl std::fmt::Display for AuthError {
    fn fmt(&self, output: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        output.write_str(self.0)
    }
}

impl std::error::Error for AuthError {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kty", deny_unknown_fields)]
pub enum Jwk {
    #[serde(rename = "RSA")]
    Rsa { kid: String, n: String, e: String },
    #[serde(rename = "EC")]
    EcP256 { kid: String, x: String, y: String },
}

impl Jwk {
    fn kid(&self) -> &str {
        match self {
            Self::Rsa { kid, .. } | Self::EcP256 { kid, .. } => kid,
        }
    }

    fn algorithm(&self) -> &'static str {
        match self {
            Self::Rsa { .. } => "RS256",
            Self::EcP256 { .. } => "ES256",
        }
    }

    fn verify(&self, message: &[u8], signature: &[u8]) -> Result<(), AuthError> {
        match self {
            Self::Rsa { n, e, .. } => {
                let modulus = decode_b64(n)?;
                let exponent = decode_b64(e)?;
                let public_key = RsaPublicKeyComponents {
                    n: &modulus,
                    e: &exponent,
                };
                public_key
                    .verify(&RSA_PKCS1_2048_8192_SHA256, message, signature)
                    .map_err(|_| AuthError("invalid JWT signature"))
            }
            Self::EcP256 { x, y, .. } => {
                let x = decode_b64(x)?;
                let y = decode_b64(y)?;
                if x.len() != 32 || y.len() != 32 || signature.len() != 64 {
                    return Err(AuthError("invalid JWT signature"));
                }
                let mut key = Vec::with_capacity(65);
                key.push(4);
                key.extend_from_slice(&x);
                key.extend_from_slice(&y);
                UnparsedPublicKey::new(&ECDSA_P256_SHA256_FIXED, key)
                    .verify(message, signature)
                    .map_err(|_| AuthError("invalid JWT signature"))
            }
        }
    }
}

fn decode_b64(value: &str) -> Result<Vec<u8>, AuthError> {
    URL_SAFE_NO_PAD
        .decode(value)
        .map_err(|_| AuthError("malformed JWT encoding"))
}

#[derive(Debug, Clone)]
pub struct VerifiedPrincipal {
    pub issuer: String,
    pub subject: String,
    pub expires_at: i64,
    pub claims: Value,
}

#[derive(Debug, Clone)]
pub struct OidcVerifier {
    issuer: String,
    audiences: Vec<String>,
    keys: Vec<Jwk>,
}

#[derive(Deserialize)]
struct JoseHeader {
    alg: String,
    kid: String,
    #[serde(default)]
    crit: Vec<String>,
    #[serde(default)]
    b64: Option<bool>,
}

#[derive(Deserialize)]
struct JwksDocument {
    keys: Vec<RawJwk>,
}

#[derive(Deserialize)]
struct RawJwk {
    kid: Option<String>,
    kty: String,
    #[serde(default)]
    alg: Option<String>,
    #[serde(default)]
    r#use: Option<String>,
    #[serde(default)]
    crv: Option<String>,
    #[serde(default)]
    n: Option<String>,
    #[serde(default)]
    e: Option<String>,
    #[serde(default)]
    x: Option<String>,
    #[serde(default)]
    y: Option<String>,
}

impl OidcVerifier {
    pub async fn from_discovery(issuer: &str, audiences: &[String]) -> Result<Self, AuthError> {
        if !is_safe_public_https_url(issuer) {
            return Err(AuthError("invalid OIDC issuer"));
        }
        let discovery_url = format!(
            "{}/.well-known/openid-configuration",
            issuer.trim_end_matches('/')
        );
        let discovery = fetch_public_https(&discovery_url).await?;
        let jwks_url = validated_jwks_uri(issuer, &discovery)?;
        let jwks = fetch_public_https(&jwks_url).await?;
        Self::from_jwks_json(issuer, audiences, &jwks)
    }

    pub fn from_jwks_json(
        issuer: &str,
        audiences: &[String],
        document: &str,
    ) -> Result<Self, AuthError> {
        if document.len() > MAX_JWKS_BYTES {
            return Err(AuthError("JWKS too large"));
        }
        let raw: JwksDocument =
            serde_json::from_str(document).map_err(|_| AuthError("invalid JWKS"))?;
        if raw.keys.len() > 100 {
            return Err(AuthError("too many JWKS keys"));
        }
        let keys = raw
            .keys
            .into_iter()
            .filter_map(|key| {
                if key.r#use.as_deref().is_some_and(|usage| usage != "sig") {
                    return None;
                }
                let kid = key.kid.filter(|value| !value.is_empty())?;
                match key.kty.as_str() {
                    "RSA" if key.alg.as_deref().is_none_or(|alg| alg == "RS256") => {
                        Some(Jwk::Rsa {
                            kid,
                            n: key.n?,
                            e: key.e?,
                        })
                    }
                    "EC" if key.crv.as_deref() == Some("P-256")
                        && key.alg.as_deref().is_none_or(|alg| alg == "ES256") =>
                    {
                        Some(Jwk::EcP256 {
                            kid,
                            x: key.x?,
                            y: key.y?,
                        })
                    }
                    _ => None,
                }
            })
            .collect();
        Self::new(issuer, audiences, keys)
    }

    pub fn new(issuer: &str, audiences: &[String], keys: Vec<Jwk>) -> Result<Self, AuthError> {
        if !is_safe_public_https_url(issuer)
            || audiences.is_empty()
            || audiences.iter().any(|aud| aud.is_empty() || aud == "*")
            || keys.is_empty()
        {
            return Err(AuthError("invalid OIDC policy"));
        }
        let unique: std::collections::BTreeSet<_> = keys.iter().map(Jwk::kid).collect();
        if keys.len() > 100
            || unique.len() != keys.len()
            || keys.iter().any(|key| key.kid().is_empty())
        {
            return Err(AuthError("invalid OIDC key set"));
        }
        Ok(Self {
            issuer: issuer.to_owned(),
            audiences: audiences.to_vec(),
            keys,
        })
    }

    #[must_use]
    pub fn keys(&self) -> &[Jwk] {
        &self.keys
    }

    pub fn verify(&self, bearer: &str, now: i64) -> Result<VerifiedPrincipal, AuthError> {
        if bearer.len() > MAX_TOKEN_BYTES {
            return Err(AuthError("JWT too large"));
        }
        let mut segments = bearer.split('.');
        let header = segments.next().ok_or(AuthError("malformed JWT"))?;
        let body = segments.next().ok_or(AuthError("malformed JWT"))?;
        let signature = segments.next().ok_or(AuthError("malformed JWT"))?;
        if segments.next().is_some() || header.is_empty() || body.is_empty() || signature.is_empty()
        {
            return Err(AuthError("malformed JWT"));
        }
        let header: JoseHeader = serde_json::from_slice(&decode_b64(header)?)
            .map_err(|_| AuthError("malformed JWT header"))?;
        if !header.crit.is_empty() || header.b64 == Some(false) {
            return Err(AuthError("unsupported JWT critical header"));
        }
        let key = self
            .keys
            .iter()
            .find(|key| key.kid() == header.kid && key.algorithm() == header.alg)
            .ok_or(AuthError("unknown JWT key or algorithm"))?;
        let signature = decode_b64(signature)?;
        let signing_input = bearer
            .rsplit_once('.')
            .map(|(input, _)| input)
            .ok_or(AuthError("malformed JWT"))?;
        key.verify(signing_input.as_bytes(), &signature)?;
        let claims: Value = serde_json::from_slice(&decode_b64(body)?)
            .map_err(|_| AuthError("malformed JWT claims"))?;
        let issuer = string_claim(&claims, "iss")?;
        let subject = string_claim(&claims, "sub")?;
        let exp = integer_claim(&claims, "exp")?;
        let iat = integer_claim(&claims, "iat")?;
        let nbf = claims.get("nbf").map_or(Ok(None), |value| {
            value
                .as_i64()
                .map(Some)
                .ok_or(AuthError("invalid JWT time"))
        })?;
        if issuer != self.issuer
            || subject.is_empty()
            || !audience_matches(claims.get("aud"), &self.audiences)
            || exp < now - CLOCK_SKEW_SECONDS
            || exp <= iat
            || iat > now + CLOCK_SKEW_SECONDS
            || nbf.is_some_and(|value| value > now + CLOCK_SKEW_SECONDS)
            || exp.saturating_sub(iat) > MAX_TOKEN_LIFETIME_SECONDS
        {
            return Err(AuthError("invalid JWT claims"));
        }
        Ok(VerifiedPrincipal {
            issuer: issuer.to_owned(),
            subject: subject.to_owned(),
            expires_at: exp,
            claims,
        })
    }
}

fn string_claim<'a>(claims: &'a Value, name: &str) -> Result<&'a str, AuthError> {
    claims
        .get(name)
        .and_then(Value::as_str)
        .ok_or(AuthError("invalid JWT claim"))
}

fn integer_claim(claims: &Value, name: &str) -> Result<i64, AuthError> {
    claims
        .get(name)
        .and_then(Value::as_i64)
        .ok_or(AuthError("invalid JWT time"))
}

fn audience_matches(value: Option<&Value>, configured: &[String]) -> bool {
    match value {
        Some(Value::String(single)) => configured.contains(single),
        Some(Value::Array(values)) => values.iter().any(|value| {
            value
                .as_str()
                .is_some_and(|single| configured.iter().any(|aud| aud == single))
        }),
        _ => false,
    }
}

#[must_use]
pub fn authorize_drive(
    catalog: &CatalogSnapshot,
    policy_id: &str,
    claims: &Value,
    partition_id: &str,
    drive_id: &str,
) -> Option<Permission> {
    MatchingGrants {
        catalog,
        policy_id,
        claims,
        partition_id,
        drive_id,
        candidates: None,
    }
    .permission()
}

/// Both permission checks and audit output use this exact view of the
/// request's catalog. Candidates only narrow the search, never grant access.
pub(crate) struct MatchingGrants<'a> {
    pub catalog: &'a CatalogSnapshot,
    pub policy_id: &'a str,
    pub claims: &'a Value,
    pub partition_id: &'a str,
    pub drive_id: &'a str,
    pub candidates: Option<&'a [Arc<str>]>,
}

impl MatchingGrants<'_> {
    pub(crate) fn permission(&self) -> Option<Permission> {
        if !self
            .catalog
            .partitions
            .get(self.partition_id)?
            .drives
            .contains_key(self.drive_id)
        {
            return None;
        }
        self.iter()
            .map(|(_, permission)| permission)
            .max_by_key(|permission| matches!(permission, Permission::Write))
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&str, Permission)> {
        let grants = &self.catalog.grants;
        let all = self.candidates.is_none().then_some(grants);
        let indexed = self
            .candidates
            .into_iter()
            .flatten()
            .filter_map(|id| grants.get_key_value(id.as_ref()));
        all.into_iter()
            .flatten()
            .chain(indexed)
            .filter_map(|(id, grant)| {
                let permission = *grant.drives.get(self.drive_id)?;
                applies(grant, self.partition_id, self.policy_id, self.claims)
                    .then_some((id.as_str(), permission))
            })
    }
}

pub(crate) fn applies(
    grant: &GrantDefinition,
    partition_id: &str,
    policy_id: &str,
    claims: &Value,
) -> bool {
    grant_matches(
        &grant.partition_id,
        partition_id,
        &grant.policy_id,
        policy_id,
        grant.claim_conditions.iter().map(|(path, expected)| {
            (
                crate::request_metadata::claim_pointer(claims, path).and_then(Value::as_str),
                expected.as_str(),
            )
        }),
    )
}

// Inputs are claim strings resolved by the production JSON-pointer lookup above.
// Missing and non-string claims both resolve to None and cannot satisfy a grant.
fn grant_matches<'a>(
    grant_partition: &str,
    partition: &str,
    grant_policy: &str,
    policy: &str,
    conditions: impl Iterator<Item = (Option<&'a str>, &'a str)>,
) -> bool {
    if grant_partition != partition || grant_policy != policy {
        return false;
    }
    let mut any = false;
    for (actual, expected) in conditions {
        any = true;
        if actual != Some(expected) {
            return false;
        }
    }
    any
}

#[cfg(kani)]
mod proofs {
    use super::grant_matches;

    #[kani::proof]
    #[kani::unwind(5)]
    fn remote_grant_requires_exact_scope_and_all_claims() {
        // Two one-byte identities; zero, one, or two resolved conditions.
        let partition: bool = kani::any();
        let policy: bool = kani::any();
        let count: usize = kani::any();
        kani::assume(count <= 2);
        let present: [bool; 2] = kani::any();
        let equal: [bool; 2] = kani::any();
        let actual = [
            present[0].then_some(if equal[0] { "a" } else { "b" }),
            present[1].then_some(if equal[1] { "a" } else { "b" }),
        ];
        let conditions = [(actual[0], "a"), (actual[1], "a")];
        let accepted = grant_matches(
            "a",
            if partition { "a" } else { "b" },
            "a",
            if policy { "a" } else { "b" },
            conditions[..count].iter().copied(),
        );
        let expected = partition
            && policy
            && count != 0
            && present[0]
            && equal[0]
            && (count == 1 || (present[1] && equal[1]));
        assert_eq!(accepted, expected);
        kani::cover!(accepted && count == 2);
        kani::cover!(!accepted && !partition && policy);
        kani::cover!(!accepted && partition && !policy);
        kani::cover!(!accepted && count == 0);
        kani::cover!(!accepted && count == 2 && present[0] && equal[0] && !present[1]);
        kani::cover!(!accepted && count == 2 && present[0] && equal[0] && present[1] && !equal[1]);
    }
}

/// Production authenticator. Only catalog-pinned policies are contacted.
pub struct CatalogAuthenticator {
    catalog: std::sync::Arc<dyn crate::catalog::CatalogStore>,
    /// One slot per catalog policy. Replaced whole when the set of policy
    /// ids changes; a slot that survives keeps its keys.
    policies: arc_swap::ArcSwap<std::collections::BTreeMap<String, std::sync::Arc<PolicySlot>>>,
    source: std::sync::Arc<dyn OidcKeySource>,
}

/// A policy's signing keys. Verifying reads `current` without waiting for
/// anything; only a caller that has to fetch takes `refresh`, so a slow
/// issuer delays the requests that need its new keys and no others.
#[derive(Default)]
struct PolicySlot {
    current: arc_swap::ArcSwapOption<CachedPolicy>,
    /// One discovery or JWKS fetch per policy at a time; the callers that
    /// queued for it re-read `current` and usually find the work done.
    refresh: mount_rs_core::turn_gate::TurnGate,
}

struct CachedPolicy {
    configuration: Value,
    verifier: Option<std::sync::Arc<OidcVerifier>>,
    fetched: tokio::time::Instant,
    attempted: tokio::time::Instant,
}

impl CachedPolicy {
    fn is_fresh(&self, configuration: &Value) -> bool {
        self.configuration == *configuration
            && (if self.verifier.is_some() {
                self.fetched.elapsed().as_secs() < 600
            } else {
                self.attempted.elapsed().as_secs() < 60
            })
    }
}

#[async_trait::async_trait]
pub trait OidcKeySource: Send + Sync {
    async fn fetch(&self, issuer: &str, audiences: &[String]) -> Result<OidcVerifier, AuthError>;
}
/// Public signing keys pinned to exact issuer URLs by the trusted listener
/// configuration. There is no discovery fallback for other issuers. Reopen
/// the listener to replace the key set. All token and grant checks still run.
pub struct PinnedIssuers(std::collections::BTreeMap<String, String>);

impl PinnedIssuers {
    pub fn new(documents: std::collections::BTreeMap<String, String>) -> Result<Self, AuthError> {
        if documents.is_empty() || documents.len() > 100 {
            return Err(AuthError("invalid number of pinned issuers"));
        }
        for (issuer, document) in &documents {
            OidcVerifier::from_jwks_json(issuer, &["check".to_owned()], document)?;
        }
        Ok(Self(documents))
    }
}

#[async_trait::async_trait]
impl OidcKeySource for PinnedIssuers {
    async fn fetch(&self, issuer: &str, audiences: &[String]) -> Result<OidcVerifier, AuthError> {
        let document = self.0.get(issuer).ok_or(AuthError("issuer not pinned"))?;
        OidcVerifier::from_jwks_json(issuer, audiences, document)
    }
}

struct DiscoveryKeySource;
#[async_trait::async_trait]
impl OidcKeySource for DiscoveryKeySource {
    async fn fetch(&self, issuer: &str, audiences: &[String]) -> Result<OidcVerifier, AuthError> {
        OidcVerifier::from_discovery(issuer, audiences).await
    }
}
impl CatalogAuthenticator {
    pub fn new(catalog: std::sync::Arc<dyn crate::catalog::CatalogStore>) -> Self {
        Self::with_key_source(catalog, std::sync::Arc::new(DiscoveryKeySource))
    }
    pub fn with_key_source(
        catalog: std::sync::Arc<dyn crate::catalog::CatalogStore>,
        source: std::sync::Arc<dyn OidcKeySource>,
    ) -> Self {
        Self {
            catalog,
            source,
            policies: arc_swap::ArcSwap::from_pointee(std::collections::BTreeMap::new()),
        }
    }

    /// The slots for exactly the catalog's policies.
    fn policy_slots(
        &self,
        catalog: &crate::catalog::CatalogSnapshot,
    ) -> std::sync::Arc<std::collections::BTreeMap<String, std::sync::Arc<PolicySlot>>> {
        let wanted = &catalog.issuer_policies;
        let current = self.policies.load_full();
        if current.len() == wanted.len() && current.keys().all(|id| wanted.contains_key(id)) {
            return current;
        }
        // Built from whatever is current at each attempt, so two callers
        // that add the same policy end up sharing one slot.
        self.policies.rcu(|current| {
            wanted
                .keys()
                .map(|id| (id.clone(), current.get(id).cloned().unwrap_or_default()))
                .collect::<std::collections::BTreeMap<_, _>>()
        });
        let current = self.policies.load_full();
        if current.keys().all(|id| wanted.contains_key(id)) && current.len() == wanted.len() {
            return current;
        }
        // A caller with a different catalog revision replaced the map in
        // between. Use slots of this caller's own for the ids it lost.
        std::sync::Arc::new(
            wanted
                .keys()
                .map(|id| (id.clone(), current.get(id).cloned().unwrap_or_default()))
                .collect(),
        )
    }

    /// The policy's keys, fetched first if the cached ones are stale or
    /// were fetched for another configuration.
    async fn fresh_policy(
        &self,
        slot: &PolicySlot,
        configuration: &Value,
        policy: &crate::catalog::IssuerPolicyDefinition,
    ) -> std::sync::Arc<CachedPolicy> {
        if let Some(entry) = slot.current.load_full()
            && entry.is_fresh(configuration)
        {
            return entry;
        }
        let _turn = slot.refresh.lock().await;
        if let Some(entry) = slot.current.load_full()
            && entry.is_fresh(configuration)
        {
            return entry;
        }
        let verifier = self
            .source
            .fetch(&policy.issuer, &policy.audiences)
            .await
            .ok()
            .map(std::sync::Arc::new);
        let entry = std::sync::Arc::new(CachedPolicy {
            configuration: configuration.clone(),
            verifier,
            fetched: tokio::time::Instant::now(),
            attempted: tokio::time::Instant::now(),
        });
        slot.current.store(Some(std::sync::Arc::clone(&entry)));
        entry
    }

    /// After `entry`'s keys rejected a token: fetch the keys again, at most
    /// once a minute per policy, and return whichever keys are then current
    /// if they are not the ones that already failed.
    async fn refreshed_verifier(
        &self,
        slot: &PolicySlot,
        entry: &std::sync::Arc<CachedPolicy>,
        policy: &crate::catalog::IssuerPolicyDefinition,
    ) -> Option<std::sync::Arc<OidcVerifier>> {
        // Inside the minute nothing new is coming, unless a fetch is running
        // now: the entry a request reads during a fetch is the attempt that
        // fetch recorded, and its keys may be the ones this token needs.
        if entry.attempted.elapsed().as_secs() < 60 && slot.refresh.try_lock().is_some() {
            return None;
        }
        let _turn = slot.refresh.lock().await;
        let current = slot.current.load_full()?;
        if current.configuration != entry.configuration {
            return None;
        }
        if current.attempted.elapsed().as_secs() < 60 {
            // Someone else fetched while this caller queued.
            let changed = match (&current.verifier, &entry.verifier) {
                (Some(now), Some(before)) => !std::sync::Arc::ptr_eq(now, before),
                (now, _) => now.is_some(),
            };
            return changed.then(|| current.verifier.clone()).flatten();
        }
        // Recorded before the fetch, so a fetch that fails or is cancelled
        // still counts against the minute.
        slot.current.store(Some(std::sync::Arc::new(CachedPolicy {
            configuration: current.configuration.clone(),
            verifier: current.verifier.clone(),
            fetched: current.fetched,
            attempted: tokio::time::Instant::now(),
        })));
        let verifier = std::sync::Arc::new(
            self.source
                .fetch(&policy.issuer, &policy.audiences)
                .await
                .ok()?,
        );
        slot.current.store(Some(std::sync::Arc::new(CachedPolicy {
            configuration: current.configuration.clone(),
            verifier: Some(std::sync::Arc::clone(&verifier)),
            fetched: tokio::time::Instant::now(),
            attempted: tokio::time::Instant::now(),
        })));
        Some(verifier)
    }
}

#[async_trait::async_trait]
impl crate::server::Authenticator for CatalogAuthenticator {
    async fn authenticate(
        &self,
        token: &str,
        partition_id: &str,
    ) -> Result<crate::dispatch::SessionIdentity, ()> {
        if token.len() > MAX_TOKEN_BYTES {
            return Err(());
        }
        let payload = token.split('.').nth(1).ok_or(())?;
        let unverified: Value =
            serde_json::from_slice(&decode_b64(payload).map_err(|_| ())?).map_err(|_| ())?;
        let header: JoseHeader = serde_json::from_slice(
            &decode_b64(token.split('.').next().ok_or(())?).map_err(|_| ())?,
        )
        .map_err(|_| ())?;
        let claimed_issuer = unverified.get("iss").and_then(Value::as_str).ok_or(())?;
        let catalog = self.catalog.load_shared_current().await.map_err(|_| ())?;
        let partition = catalog.partitions.get(partition_id).ok_or(())?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| ())?
            .as_secs() as i64;
        let slots = self.policy_slots(&catalog);
        let mut matched = None;
        for (id, configuration) in &catalog.issuer_policies {
            if !catalog
                .grants
                .values()
                .any(|grant| grant.partition_id == partition_id && grant.policy_id == *id)
            {
                continue;
            }
            let policy: crate::catalog::IssuerPolicyDefinition =
                serde_json::from_value(configuration.clone()).map_err(|_| ())?;
            if policy.issuer != claimed_issuer || !policy.algorithms.contains(&header.alg) {
                continue;
            }
            let slot = slots.get(id).ok_or(())?;
            let entry = self.fresh_policy(slot, configuration, &policy).await;
            let Some(verifier) = &entry.verifier else {
                continue;
            };
            let mut principal = verifier.verify(token, now);
            // At most one discovery/JWKS refresh per minute, including unknown keys.
            if principal.is_err()
                && let Some(verifier) = self.refreshed_verifier(slot, &entry, &policy).await
            {
                principal = verifier.verify(token, now);
            }
            let Ok(principal) = principal else {
                continue;
            };
            if principal.expires_at <= now
                || !catalog.grants.values().any(|grant| {
                    applies(grant, partition_id, id, &principal.claims)
                        && grant
                            .drives
                            .keys()
                            .any(|drive| partition.drives.contains_key(drive))
                })
            {
                continue;
            }
            if matched.is_some() {
                return Err(());
            }
            matched = Some(crate::dispatch::SessionIdentity {
                partition_id: partition_id.into(),
                policy_id: id.clone(),
                issuer: principal.issuer,
                subject: principal.subject,
                signing_algorithm: header.alg.clone(),
                claims: principal.claims,
                expires_at: principal.expires_at,
            });
        }
        matched.ok_or(())
    }
}

#[cfg(test)]
mod refresh_tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const ISSUER: &str = "https://issuer.example.com";

    struct NoCatalog;
    #[async_trait::async_trait]
    impl crate::catalog::CatalogStore for NoCatalog {
        async fn load_current(
            &self,
        ) -> Result<crate::catalog::CatalogSnapshot, crate::catalog::CatalogError> {
            unreachable!("these tests call the key cache directly")
        }
        async fn compare_and_swap(
            &self,
            _: u64,
            _: crate::catalog::CatalogSnapshot,
        ) -> Result<u64, crate::catalog::CatalogError> {
            unreachable!("these tests call the key cache directly")
        }
    }

    /// Counts fetches and holds each one until the test lets it go.
    struct HeldKeys {
        fetches: AtomicUsize,
        entered: tokio::sync::Semaphore,
        release: tokio::sync::Semaphore,
    }
    #[async_trait::async_trait]
    impl OidcKeySource for HeldKeys {
        async fn fetch(
            &self,
            issuer: &str,
            audiences: &[String],
        ) -> Result<OidcVerifier, AuthError> {
            self.fetches.fetch_add(1, Ordering::SeqCst);
            self.entered.add_permits(1);
            self.release.acquire().await.unwrap().forget();
            verifier(issuer, audiences)
        }
    }
    fn verifier(issuer: &str, audiences: &[String]) -> Result<OidcVerifier, AuthError> {
        let key = Jwk::EcP256 {
            kid: "key".into(),
            x: String::new(),
            y: String::new(),
        };
        OidcVerifier::new(issuer, audiences, vec![key])
    }
    struct Fixture {
        source: Arc<HeldKeys>,
        auth: Arc<CatalogAuthenticator>,
        slot: Arc<PolicySlot>,
        configuration: Value,
        policy: crate::catalog::IssuerPolicyDefinition,
    }
    fn fixture() -> Fixture {
        let source = Arc::new(HeldKeys {
            fetches: AtomicUsize::new(0),
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        });
        let configuration = serde_json::json!({"issuer":ISSUER,"audiences":["mount-rs"]});
        Fixture {
            auth: Arc::new(CatalogAuthenticator::with_key_source(
                Arc::new(NoCatalog),
                source.clone(),
            )),
            source,
            slot: Arc::default(),
            policy: serde_json::from_value(configuration.clone()).unwrap(),
            configuration,
        }
    }
    /// Lets every task that can run without a fetch being released run.
    async fn settle() {
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn two_requests_for_a_policy_with_no_keys_share_one_fetch() {
        let fixture = fixture();
        let request = || {
            let (auth, slot) = (fixture.auth.clone(), fixture.slot.clone());
            let (configuration, policy) = (fixture.configuration.clone(), fixture.policy.clone());
            tokio::spawn(async move { auth.fresh_policy(&slot, &configuration, &policy).await })
        };
        let first = request();
        fixture.source.entered.acquire().await.unwrap().forget();
        let second = request();
        settle().await;
        fixture.source.release.add_permits(2);
        let (first, second) = (first.await.unwrap(), second.await.unwrap());
        assert_eq!(
            fixture.source.fetches.load(Ordering::SeqCst),
            1,
            "both requests fetched the policy's keys"
        );
        assert!(Arc::ptr_eq(&first, &second));
    }

    /// Two requests were each refused by the cached keys more than a minute
    /// after the last fetch, so each sees a fetch as due. One fetches. The
    /// other must wait for it and get the keys it brings back: fetching too
    /// breaks the one-fetch-a-minute bound, and not waiting turns away a
    /// valid token signed by the rotated key.
    #[tokio::test(start_paused = true)]
    async fn two_requests_refused_by_stale_keys_share_one_fetch_and_both_get_the_new_keys() {
        let fixture = fixture();
        let stale = Arc::new(CachedPolicy {
            configuration: fixture.configuration.clone(),
            verifier: Some(Arc::new(
                verifier(ISSUER, &fixture.policy.audiences).unwrap(),
            )),
            fetched: tokio::time::Instant::now(),
            attempted: tokio::time::Instant::now(),
        });
        fixture.slot.current.store(Some(stale.clone()));
        tokio::time::advance(std::time::Duration::from_secs(61)).await;
        let request = || {
            let (auth, slot) = (fixture.auth.clone(), fixture.slot.clone());
            let (stale, policy) = (stale.clone(), fixture.policy.clone());
            tokio::spawn(async move { auth.refreshed_verifier(&slot, &stale, &policy).await })
        };
        let first = request();
        fixture.source.entered.acquire().await.unwrap().forget();
        let second = request();
        settle().await;
        fixture.source.release.add_permits(2);
        let (first, second) = (first.await.unwrap(), second.await.unwrap());
        assert_eq!(
            fixture.source.fetches.load(Ordering::SeqCst),
            1,
            "more than one key fetch inside a minute"
        );
        let fetched = first.expect("the fetching request got no keys");
        let waited = second.expect("the request that did not fetch was left with the stale keys");
        assert!(Arc::ptr_eq(&fetched, &waited));
        assert!(!Arc::ptr_eq(&fetched, stale.verifier.as_ref().unwrap()));
    }

    /// A token signed by the rotated key that arrives while the fetch for
    /// that key is under way reads the entry the fetch recorded as its
    /// attempt. That entry is inside the minute, but a fetch is running:
    /// the request must wait for it, not be turned away.
    #[tokio::test(start_paused = true)]
    async fn a_request_arriving_during_the_fetch_waits_for_its_keys() {
        let fixture = fixture();
        let stale = Arc::new(CachedPolicy {
            configuration: fixture.configuration.clone(),
            verifier: Some(Arc::new(
                verifier(ISSUER, &fixture.policy.audiences).unwrap(),
            )),
            fetched: tokio::time::Instant::now(),
            attempted: tokio::time::Instant::now(),
        });
        fixture.slot.current.store(Some(stale.clone()));
        tokio::time::advance(std::time::Duration::from_secs(61)).await;
        let first = {
            let (auth, slot) = (fixture.auth.clone(), fixture.slot.clone());
            let (stale, policy) = (stale.clone(), fixture.policy.clone());
            tokio::spawn(async move { auth.refreshed_verifier(&slot, &stale, &policy).await })
        };
        fixture.source.entered.acquire().await.unwrap().forget();
        // What a request that loads the policy now is given.
        let during = fixture.slot.current.load_full().unwrap();
        assert!(
            !Arc::ptr_eq(&during, &stale),
            "the attempt is recorded before the fetch"
        );
        let second = {
            let (auth, slot) = (fixture.auth.clone(), fixture.slot.clone());
            let policy = fixture.policy.clone();
            tokio::spawn(async move { auth.refreshed_verifier(&slot, &during, &policy).await })
        };
        settle().await;
        fixture.source.release.add_permits(2);
        let (first, second) = (first.await.unwrap(), second.await.unwrap());
        assert_eq!(fixture.source.fetches.load(Ordering::SeqCst), 1);
        let fetched = first.expect("the fetching request got no keys");
        let waited = second.expect("a request that arrived during the fetch was turned away");
        assert!(Arc::ptr_eq(&fetched, &waited));
    }
}
