//! TLS configuration and identity extraction.

use std::{fmt, io::Cursor, sync::Arc};

use rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    crypto::CryptoProvider,
    pki_types::{CertificateDer, PrivateKeyDer},
    server::{NoServerSessionStorage, WebPkiClientVerifier},
    version,
};
use sha2::{Digest, Sha256};
use thiserror::Error;
use x509_parser::{extensions::GeneralName, parse_x509_certificate};

const TLS13: &[&rustls::SupportedProtocolVersion] = &[&version::TLS13];
const DEVICE_ROLE_PREFIX: &str = "urn:agent-tunnel:device:";
const PEER_ROLE_PREFIX: &str = "urn:agent-tunnel:peer:";

/// A SHA-256 digest of a certificate's DER-encoded SubjectPublicKeyInfo.
///
/// This is a public-key pin, rather than a certificate fingerprint.  It
/// remains stable across certificate renewal when the key is deliberately
/// reused, and it is suitable for the separately managed relay peer pin set.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct SpkiSha256([u8; 32]);

impl SpkiSha256 {
    /// Construct a pin from its raw digest bytes.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Return the raw digest bytes.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Return the lower-case hexadecimal representation used by diagnostics.
    #[must_use]
    pub fn to_hex(self) -> String {
        encode_hex(&self.0)
    }
}

impl fmt::Display for SpkiSha256 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&encode_hex(&self.0))
    }
}

/// The authenticated role encoded by a leaf certificate's URI SAN.
///
/// The URI SAN is an identity hint only.  A relay must still map the
/// fingerprint and role identifier to its authoritative credential record.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CertificateRole {
    /// A desktop/connector device identity.
    Device {
        /// Stable device identifier from the URI SAN.
        id: String,
    },
    /// A private relay peer identity.
    Peer {
        /// Stable relay-node identifier from the URI SAN.
        id: String,
    },
}

impl CertificateRole {
    /// Return the role's stable catalogue identifier.
    #[must_use]
    pub fn id(&self) -> &str {
        match self {
            Self::Device { id } | Self::Peer { id } => id,
        }
    }

    /// Return whether this is a device role.
    #[must_use]
    pub const fn is_device(&self) -> bool {
        matches!(self, Self::Device { .. })
    }

    /// Return whether this is a peer role.
    #[must_use]
    pub const fn is_peer(&self) -> bool {
        matches!(self, Self::Peer { .. })
    }
}

/// A parsed Subject Alternative Name value retained for audit and policy
/// checks.  The raw certificate remains outside the application request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SanName {
    /// DNS SAN.
    Dns(String),
    /// URI SAN.
    Uri(String),
    /// RFC 822/e-mail SAN.
    Rfc822(String),
    /// IP address SAN represented as lower-case hexadecimal bytes.
    Ip(String),
    /// Directory name SAN.
    Directory(String),
    /// Other or unsupported GeneralName values rendered for diagnostics.
    Other(String),
}

impl SanName {
    fn as_role_uri(&self) -> Option<&str> {
        match self {
            Self::Uri(uri) => Some(uri),
            _ => None,
        }
    }
}

/// Certificate metadata inserted into an Axum request after a successful
/// rustls client-authenticated handshake.
///
/// There is intentionally no public constructor.  Consumers obtain this
/// value from [`serve`][crate::serve]'s request extension, and the transport
/// crate creates it only from the peer certificate chain returned by rustls.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TlsIdentity {
    spki_sha256: SpkiSha256,
    certificate_not_before: i64,
    certificate_expires_at: i64,
    observed: Arc<Observed>,
}

// One immutable copy per handshake. Requests clone only the handle and
// the small fields that the public const accessors read directly.
#[derive(Debug, Eq, PartialEq)]
struct Observed {
    role: CertificateRole,
    certificate_serial: String,
    subject: String,
    subject_alt_names: Vec<SanName>,
}

impl TlsIdentity {
    /// Return the role parsed from the URI SAN.
    #[must_use]
    pub fn role(&self) -> &CertificateRole {
        &self.observed.role
    }

    /// Return the SPKI SHA-256 public-key pin.
    #[must_use]
    pub const fn spki_sha256(&self) -> SpkiSha256 {
        self.spki_sha256
    }

    /// Return the leaf certificate serial as lower-case, colon-separated
    /// hexadecimal bytes in the same representation used by x509-parser.
    ///
    /// This is observed certificate metadata.  It is not an authorization
    /// decision and must still be compared with the authoritative credential
    /// record by the caller.
    #[must_use]
    pub fn certificate_serial(&self) -> &str {
        &self.observed.certificate_serial
    }

    /// Return the leaf certificate's `notBefore` value as Unix seconds.
    ///
    /// This is observed certificate metadata.  It is not an authorization
    /// decision and must still be checked against the authoritative
    /// credential validity window by the caller.
    #[must_use]
    pub const fn certificate_not_before(&self) -> i64 {
        self.certificate_not_before
    }

    /// Return the leaf certificate's `notAfter` value as Unix seconds.
    #[must_use]
    pub const fn certificate_expires_at(&self) -> i64 {
        self.certificate_expires_at
    }

    /// Return the RFC 4514-like subject rendering supplied by x509-parser.
    #[must_use]
    pub fn subject(&self) -> &str {
        &self.observed.subject
    }

    /// Return the parsed SAN values.
    #[must_use]
    pub fn subject_alt_names(&self) -> &[SanName] {
        &self.observed.subject_alt_names
    }

    /// Return the role identifier from the authoritative SAN marker.
    #[must_use]
    pub fn role_id(&self) -> &str {
        self.observed.role.id()
    }
}

/// Errors while parsing metadata from a certificate chain that rustls has
/// already verified.
#[derive(Debug, Error)]
pub enum TlsIdentityError {
    /// No leaf certificate was supplied.
    #[error("TLS peer did not present a leaf certificate")]
    MissingLeaf,
    /// The leaf DER was malformed.
    #[error("invalid leaf certificate DER: {0}")]
    Certificate(String),
    /// A certificate chain had no role marker or had conflicting markers.
    #[error(
        "leaf certificate must contain exactly one {DEVICE_ROLE_PREFIX}<id> or {PEER_ROLE_PREFIX}<id> URI SAN"
    )]
    InvalidRole,
    /// A role marker was empty.
    #[error("leaf certificate role URI has an empty identifier")]
    EmptyRoleId,
}

/// Errors raised while constructing a rustls configuration from PEM input.
#[derive(Debug, Error)]
pub enum TlsConfigError {
    /// PEM input could not be read.
    #[error("invalid PEM input: {0}")]
    Pem(#[source] std::io::Error),
    /// A certificate chain was empty.
    #[error("{0} PEM did not contain a certificate")]
    MissingCertificate(&'static str),
    /// A private key was absent.
    #[error("private-key PEM did not contain a supported private key")]
    MissingPrivateKey,
    /// A CA bundle was empty.
    #[error("client/server CA PEM did not contain a certificate")]
    MissingCertificateAuthority,
    /// A CA certificate could not be inserted into the trust store.
    #[error("invalid certificate authority: {0}")]
    InvalidCertificateAuthority(String),
    /// Rustls rejected a certificate, key, verifier, or protocol configuration.
    #[error("rustls configuration error: {0}")]
    Rustls(#[source] rustls::Error),
    /// Rustls could not construct a certificate verifier.
    #[error("certificate verifier configuration error: {0}")]
    Verifier(String),
    /// A QUIC wrapper could not be constructed from the rustls configuration.
    #[error("QUIC TLS configuration error: {0}")]
    Quic(String),
}

/// Compatibility alias for callers that want to name client configuration
/// errors explicitly while retaining one error type.
pub type ClientTlsConfigError = TlsConfigError;

/// Parse a leaf certificate and derive its authenticated metadata.
///
/// This function only parses DER.  It does not verify the chain, validity,
/// key usage, or revocation.  Call it only with the certificate chain exposed
/// by a completed rustls handshake, or after an equivalent verifier has run.
pub(crate) fn parse_leaf_identity(
    chain: &[CertificateDer<'_>],
) -> Result<TlsIdentity, TlsIdentityError> {
    let leaf = chain.first().ok_or(TlsIdentityError::MissingLeaf)?;
    let (_, certificate) = parse_x509_certificate(leaf.as_ref())
        .map_err(|error| TlsIdentityError::Certificate(error.to_string()))?;

    let subject = certificate.subject().to_string();
    let subject_alt_names = certificate
        .subject_alternative_name()
        .map_err(|error| TlsIdentityError::Certificate(error.to_string()))?
        .map(|extension| {
            extension
                .value
                .general_names
                .iter()
                .map(san_name)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();

    let role = role_from_sans(&subject_alt_names)?;
    let spki_sha256 = spki_sha256_from_der(leaf.as_ref())?;

    Ok(TlsIdentity {
        spki_sha256,
        certificate_not_before: certificate.validity().not_before.timestamp(),
        certificate_expires_at: certificate.validity().not_after.timestamp(),
        observed: Arc::new(Observed {
            role,
            certificate_serial: certificate.raw_serial_as_string(),
            subject,
            subject_alt_names,
        }),
    })
}

/// Derive the metadata view of one DER leaf certificate with the same parser
/// the device and peer listeners apply after a completed handshake: the role
/// URI SAN, the SPKI SHA-256 pin, the serial and the validity window.
///
/// Like [`parse_leaf_identity`] this only parses; it verifies no chain,
/// signature, validity or revocation.  It exists so an operator provisioning
/// path can record a device credential from the certificate the listener will
/// later see, instead of deriving any of those facts a second way (task row
/// M6-C21).
pub fn leaf_identity_from_der(der: &[u8]) -> Result<TlsIdentity, TlsIdentityError> {
    parse_leaf_identity(&[CertificateDer::from(der)])
}

/// Derive an SPKI SHA-256 pin from a DER-encoded leaf certificate.
pub fn spki_sha256_from_der(der: &[u8]) -> Result<SpkiSha256, TlsIdentityError> {
    let (_, certificate) = parse_x509_certificate(der)
        .map_err(|error| TlsIdentityError::Certificate(error.to_string()))?;
    let mut digest = Sha256::new();
    digest.update(certificate.public_key().raw);
    let bytes: [u8; 32] = digest.finalize().into();
    Ok(SpkiSha256(bytes))
}

fn role_from_sans(sans: &[SanName]) -> Result<CertificateRole, TlsIdentityError> {
    let mut role = None;
    for uri in sans.iter().filter_map(SanName::as_role_uri) {
        let candidate = if let Some(id) = uri.strip_prefix(DEVICE_ROLE_PREFIX) {
            CertificateRole::Device { id: id.to_owned() }
        } else if let Some(id) = uri.strip_prefix(PEER_ROLE_PREFIX) {
            CertificateRole::Peer { id: id.to_owned() }
        } else {
            continue;
        };
        if candidate.id().is_empty() {
            return Err(TlsIdentityError::EmptyRoleId);
        }
        if role.replace(candidate).is_some() {
            return Err(TlsIdentityError::InvalidRole);
        }
    }
    role.ok_or(TlsIdentityError::InvalidRole)
}

fn san_name(name: &GeneralName<'_>) -> SanName {
    match name {
        GeneralName::DNSName(value) => SanName::Dns((*value).to_owned()),
        GeneralName::URI(value) => SanName::Uri((*value).to_owned()),
        GeneralName::RFC822Name(value) => SanName::Rfc822((*value).to_owned()),
        GeneralName::IPAddress(value) => SanName::Ip(encode_hex(value)),
        GeneralName::DirectoryName(value) => SanName::Directory(value.to_string()),
        other => SanName::Other(other.to_string()),
    }
}

/// Parse a mandatory trust bundle for client or server authentication.
pub fn require_root_certificates(pem: &[u8]) -> Result<RootCertStore, TlsConfigError> {
    let certificates = parse_certificates(pem, "CA")?;
    let mut roots = RootCertStore::empty();
    for certificate in certificates {
        roots
            .add(certificate)
            .map_err(|error| TlsConfigError::InvalidCertificateAuthority(error.to_string()))?;
    }
    if roots.is_empty() {
        return Err(TlsConfigError::MissingCertificateAuthority);
    }
    Ok(roots)
}

/// Build a mandatory client certificate verifier from a dedicated CA bundle.
///
/// The verifier rejects anonymous clients; it is suitable for both device and
/// relay-peer listeners.  Role separation remains a separate SAN/catalogue
/// policy check after the handshake.
pub fn require_client_ca(
    ca_pem: &[u8],
) -> Result<Arc<dyn rustls::server::danger::ClientCertVerifier>, TlsConfigError> {
    let provider = aws_lc_provider();
    require_client_ca_with_provider(ca_pem, provider)
}

/// Build a consumer HTTPS server configuration.  Supplying `Some(ca_pem)`
/// switches the listener to mandatory mTLS, which is required for device and
/// peer listeners; `None` leaves consumer authentication to the HTTP layer.
pub fn load_server_config_from_pem(
    certificate_pem: &[u8],
    private_key_pem: &[u8],
    client_ca_pem: Option<&[u8]>,
) -> Result<Arc<ServerConfig>, TlsConfigError> {
    load_server_config_from_pem_with_alpn(
        certificate_pem,
        private_key_pem,
        client_ca_pem,
        &[b"h2", b"http/1.1"],
    )
}

/// Build the public consumer listener's TLS configuration (task row
/// M6-C194, option (e)).
///
/// The same as [`load_server_config_from_pem`], plus **TLS 1.3 stateless
/// session tickets** when the listener does not require client certificates
/// (`client_ca_pem` is `None`).  A client that resumes skips the server's
/// certificate signature, which is most of a full handshake's server CPU, so
/// the reconnects that connection turnover (M6-C193) and `CONNECTION_LIMIT`
/// refusals cause are cheaper.  The ticket key is generated in memory by
/// rustls's `Ticketer`, which rotates it every six hours; it is never
/// written, logged or shared between relays (a resumption on another relay
/// falls back to a full handshake).  Early data (0-RTT) stays off, so a
/// resumed connection cannot replay a request.  With a client CA the listener
/// is an mTLS listener and resumption stays disabled, as on the device and
/// peer listeners: every mTLS connection presents fresh certificate evidence.
pub fn load_consumer_server_config_from_pem(
    certificate_pem: &[u8],
    private_key_pem: &[u8],
    client_ca_pem: Option<&[u8]>,
) -> Result<Arc<ServerConfig>, TlsConfigError> {
    let config = load_server_config_from_pem(certificate_pem, private_key_pem, client_ca_pem)?;
    if client_ca_pem.is_some() {
        return Ok(config);
    }
    let mut config = Arc::unwrap_or_clone(config);
    config.ticketer = rustls::crypto::aws_lc_rs::Ticketer::new().map_err(TlsConfigError::Rustls)?;
    config.send_tls13_tickets = CONSUMER_TLS13_TICKETS;
    // 0-RTT stays off: a resumed connection must not replay a request.
    config.max_early_data_size = 0;
    config.send_half_rtt_data = false;
    Ok(Arc::new(config))
}

/// Tickets sent after each full consumer handshake: one per reconnect a
/// client may make before its next full handshake refreshes them.
const CONSUMER_TLS13_TICKETS: usize = 2;

/// Build a TLS 1.3 server configuration with explicit ALPN and optional
/// mandatory client authentication.
pub fn load_server_config_from_pem_with_alpn(
    certificate_pem: &[u8],
    private_key_pem: &[u8],
    client_ca_pem: Option<&[u8]>,
    alpn_protocols: &[&[u8]],
) -> Result<Arc<ServerConfig>, TlsConfigError> {
    let certificate_chain = parse_certificates(certificate_pem, "server certificate")?;
    server_config_from_chain(
        certificate_chain,
        private_key_pem,
        client_ca_pem,
        alpn_protocols,
    )
}

fn server_config_from_chain(
    certificate_chain: Vec<CertificateDer<'static>>,
    private_key_pem: &[u8],
    client_ca_pem: Option<&[u8]>,
    alpn_protocols: &[&[u8]],
) -> Result<Arc<ServerConfig>, TlsConfigError> {
    let private_key = parse_private_key(private_key_pem)?;
    let provider = aws_lc_provider();
    let builder = ServerConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(TLS13)
        .map_err(TlsConfigError::Rustls)?;
    let mut config = match client_ca_pem {
        Some(ca_pem) => builder
            .with_client_cert_verifier(require_client_ca_with_provider(ca_pem, provider)?)
            .with_single_cert(certificate_chain, private_key)
            .map_err(TlsConfigError::Rustls)?,
        None => builder
            .with_no_client_auth()
            .with_single_cert(certificate_chain, private_key)
            .map_err(TlsConfigError::Rustls)?,
    };
    config.alpn_protocols = alpn_protocols
        .iter()
        .map(|protocol| protocol.to_vec())
        .collect();
    disable_server_resumption(&mut config);
    Ok(Arc::new(config))
}

/// Build a TLS 1.3 client configuration for WSS with a client certificate and
/// a dedicated server trust bundle.  Resumption and early data are disabled.
pub fn load_client_config_from_pem(
    certificate_pem: &[u8],
    private_key_pem: &[u8],
    server_ca_pem: &[u8],
) -> Result<Arc<ClientConfig>, TlsConfigError> {
    load_client_config_from_pem_with_alpn(
        certificate_pem,
        private_key_pem,
        server_ca_pem,
        &[b"h2", b"http/1.1"],
    )
}

/// Build a TLS 1.3 client configuration with explicit ALPN.
pub fn load_client_config_from_pem_with_alpn(
    certificate_pem: &[u8],
    private_key_pem: &[u8],
    server_ca_pem: &[u8],
    alpn_protocols: &[&[u8]],
) -> Result<Arc<ClientConfig>, TlsConfigError> {
    let certificate_chain = parse_certificates(certificate_pem, "client certificate")?;
    client_config_from_chain(
        certificate_chain,
        private_key_pem,
        server_ca_pem,
        alpn_protocols,
    )
}

fn client_config_from_chain(
    certificate_chain: Vec<CertificateDer<'static>>,
    private_key_pem: &[u8],
    server_ca_pem: &[u8],
    alpn_protocols: &[&[u8]],
) -> Result<Arc<ClientConfig>, TlsConfigError> {
    let private_key = parse_private_key(private_key_pem)?;
    let roots = require_root_certificates(server_ca_pem)?;
    let provider = aws_lc_provider();
    let mut config = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(TLS13)
        .map_err(TlsConfigError::Rustls)?
        .with_root_certificates(roots)
        .with_client_auth_cert(certificate_chain, private_key)
        .map_err(TlsConfigError::Rustls)?;
    config.alpn_protocols = alpn_protocols
        .iter()
        .map(|protocol| protocol.to_vec())
        .collect();
    config.resumption = rustls::client::Resumption::disabled();
    config.enable_early_data = false;
    Ok(Arc::new(config))
}

// As in Agent Uplink's tunnel-identity, omit only self-signed issuers
// from the chain presented to a peer. Never change the trust store or
// remove the leaf. A cross-signed issuer can have the same name as its CA.
pub(crate) fn without_own_roots(
    mut chain: Vec<CertificateDer<'static>>,
) -> Vec<CertificateDer<'static>> {
    let mut first = true;
    chain.retain(|cert| std::mem::take(&mut first) || !is_signed_by_its_own_key(cert));
    chain
}

fn is_signed_by_its_own_key(der: &CertificateDer<'_>) -> bool {
    let Ok((_, parsed)) = parse_x509_certificate(der.as_ref()) else {
        return false;
    };
    if parsed.issuer().as_raw() != parsed.subject().as_raw() {
        return false;
    }
    let Ok(certificate) = webpki::EndEntityCert::try_from(der) else {
        return false;
    };
    aws_lc_provider()
        .signature_verification_algorithms
        .all
        .iter()
        .any(|algorithm| {
            certificate
                .verify_signature(
                    *algorithm,
                    parsed.tbs_certificate.as_ref(),
                    &parsed.signature_value.data,
                )
                .is_ok()
        })
}

/// Build a private relay HTTP/3 server configuration with mandatory peer
/// client authentication and ALPN `h3`.
pub fn load_peer_server_config_from_pem(
    certificate_pem: &[u8],
    private_key_pem: &[u8],
    peer_ca_pem: &[u8],
) -> Result<quinn::ServerConfig, TlsConfigError> {
    let certificate_chain = parse_certificates(certificate_pem, "server certificate")?;
    let tls = server_config_from_chain(
        without_own_roots(certificate_chain),
        private_key_pem,
        Some(peer_ca_pem),
        &[b"h3"],
    )?;
    load_quinn_server_config(tls)
}

/// Build a private relay HTTP/3 client configuration with mandatory client
/// authentication, server trust, and ALPN `h3`.
pub fn load_peer_client_config_from_pem(
    certificate_pem: &[u8],
    private_key_pem: &[u8],
    server_ca_pem: &[u8],
) -> Result<quinn::ClientConfig, TlsConfigError> {
    let certificate_chain = parse_certificates(certificate_pem, "client certificate")?;
    let tls = client_config_from_chain(
        without_own_roots(certificate_chain),
        private_key_pem,
        server_ca_pem,
        &[b"h3"],
    )?;
    load_quinn_client_config(tls)
}

/// Wrap a TLS server configuration for Quinn.  The supplied configuration is
/// expected to use TLS 1.3 and `max_early_data_size == 0`.
pub fn load_quinn_server_config(
    tls: Arc<ServerConfig>,
) -> Result<quinn::ServerConfig, TlsConfigError> {
    let crypto = quinn::crypto::rustls::QuicServerConfig::try_from(tls)
        .map_err(|error| TlsConfigError::Quic(error.to_string()))?;
    Ok(quinn::ServerConfig::with_crypto(Arc::new(crypto)))
}

/// Wrap a TLS client configuration for Quinn.  The supplied configuration
/// has early data and resumption disabled by the PEM helpers above.
pub fn load_quinn_client_config(
    tls: Arc<ClientConfig>,
) -> Result<quinn::ClientConfig, TlsConfigError> {
    let crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls)
        .map_err(|error| TlsConfigError::Quic(error.to_string()))?;
    Ok(quinn::ClientConfig::new(Arc::new(crypto)))
}

pub(crate) fn aws_lc_provider() -> Arc<CryptoProvider> {
    Arc::new(mount_rs_core::aws_lc_provider())
}

/// A process that already had a `rustls` crypto provider before this one was
/// installed.
///
/// It is an error rather than a shrug: the only way to see it is for something
/// to have installed a provider before the first line of `main`, and whatever
/// that is has decided the process's cryptography instead of this workspace.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProviderAlreadyInstalled;

impl core::fmt::Display for ProviderAlreadyInstalled {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter.write_str(
            "a rustls crypto provider was already installed before this process chose one",
        )
    }
}

impl std::error::Error for ProviderAlreadyInstalled {}

/// Install AWS-LC before any TLS work, including implicit Rustls builders
/// used by dependencies such as Redis. Transport configs also select it explicitly.
///
/// # Errors
/// [`ProviderAlreadyInstalled`] when a provider was installed before this
/// call. **Treat it as fatal.** It is the only signal available that something
/// ran before `main` and chose the process's cryptography; swallowing it —
/// which this function used to invite by returning a `bool` nobody read — makes
/// the one observable symptom of that invisible.
pub fn install_process_crypto_provider() -> Result<(), ProviderAlreadyInstalled> {
    mount_rs_core::aws_lc_provider()
        .install_default()
        .map_err(|_| ProviderAlreadyInstalled)
}

/// Diagnostic check for the AWS-LC secure random implementation. Only a
/// successful installation establishes who selected the process provider.
#[must_use]
pub fn process_provider_is_aws_lc() -> bool {
    CryptoProvider::get_default()
        .is_some_and(|provider| format!("{:?}", provider.secure_random) == "AwsLcRs")
}

pub(crate) fn require_client_ca_with_provider(
    ca_pem: &[u8],
    provider: Arc<CryptoProvider>,
) -> Result<Arc<dyn rustls::server::danger::ClientCertVerifier>, TlsConfigError> {
    let roots = Arc::new(require_root_certificates(ca_pem)?);
    WebPkiClientVerifier::builder_with_provider(roots, provider)
        .build()
        .map_err(|error| TlsConfigError::Verifier(error.to_string()))
}

pub(crate) fn disable_server_resumption(config: &mut ServerConfig) {
    config.session_storage = Arc::new(NoServerSessionStorage {});
    config.max_early_data_size = 0;
    config.send_tls13_tickets = 0;
    config.send_half_rtt_data = false;
}

pub(crate) fn parse_certificates(
    pem: &[u8],
    description: &'static str,
) -> Result<Vec<CertificateDer<'static>>, TlsConfigError> {
    let mut reader = Cursor::new(pem);
    let certificates = crate::pem::certs(&mut reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(TlsConfigError::Pem)?;
    if certificates.is_empty() {
        return Err(TlsConfigError::MissingCertificate(description));
    }
    Ok(certificates)
}

pub(crate) fn parse_private_key(pem: &[u8]) -> Result<PrivateKeyDer<'static>, TlsConfigError> {
    let mut reader = Cursor::new(pem);
    crate::pem::private_key(&mut reader)
        .map_err(TlsConfigError::Pem)?
        .ok_or(TlsConfigError::MissingPrivateKey)
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    fn section(label: &str, body: &str) -> String {
        format!("-----BEGIN {label}-----\n{body}\n-----END {label}-----\n")
    }

    #[test]
    fn pem_loaders_keep_the_chain_order_and_stop_at_the_first_key() {
        for label in ["PRIVATE KEY", "RSA PRIVATE KEY", "EC PRIVATE KEY"] {
            let input = [
                section("CERTIFICATE", "Zg=="),
                section(label, "YQ=="),
                "ignored text\n".to_owned(),
                section("CERTIFICATE", "Yg=="),
                section("PRIVATE KEY", "Yw=="),
            ]
            .concat();
            let chain = parse_certificates(input.as_bytes(), "test").unwrap();
            let chain: Vec<&[u8]> = chain.iter().map(AsRef::as_ref).collect();
            assert_eq!(chain, [b"f", b"b"]);
            let key = parse_private_key(input.as_bytes()).unwrap();
            assert_eq!(key.secret_der(), b"a");
            assert!(matches!(
                (label, key),
                ("PRIVATE KEY", PrivateKeyDer::Pkcs8(_))
                    | ("RSA PRIVATE KEY", PrivateKeyDer::Pkcs1(_))
                    | ("EC PRIVATE KEY", PrivateKeyDer::Sec1(_))
            ));
        }
    }

    #[test]
    fn pem_loaders_distinguish_absent_sections_from_malformed_input() {
        let cert = section("CERTIFICATE", "YQ==");
        let key = section("PRIVATE KEY", "Yg==");
        assert!(matches!(
            parse_certificates(key.as_bytes(), "peer"),
            Err(TlsConfigError::MissingCertificate("peer"))
        ));
        assert!(matches!(
            parse_private_key(cert.as_bytes()),
            Err(TlsConfigError::MissingPrivateKey)
        ));
        let broken = cert + "-----BEGIN CERTIFICATE-----\nYQ==\n";
        assert!(matches!(
            parse_certificates(broken.as_bytes(), "peer"),
            Err(TlsConfigError::Pem(err)) if err.kind() == std::io::ErrorKind::InvalidData
        ));
        let corrupted = section("PRIVATE KEY", "!!!!");
        assert!(matches!(
            parse_private_key(corrupted.as_bytes()),
            Err(TlsConfigError::Pem(err)) if err.kind() == std::io::ErrorKind::InvalidData
        ));
        // Reading a single key must leave later sections alone.
        assert_eq!(
            parse_private_key((key + &corrupted).as_bytes())
                .unwrap()
                .secret_der(),
            b"b"
        );
    }

    #[test]
    fn role_markers_are_exact_and_unambiguous() {
        let device =
            role_from_sans(&[SanName::Uri("urn:agent-tunnel:device:desktop-01".into())]).unwrap();
        assert_eq!(
            device,
            CertificateRole::Device {
                id: "desktop-01".into()
            }
        );

        let peer =
            role_from_sans(&[SanName::Uri("urn:agent-tunnel:peer:relay-02".into())]).unwrap();
        assert_eq!(
            peer,
            CertificateRole::Peer {
                id: "relay-02".into()
            }
        );

        assert!(matches!(
            role_from_sans(&[SanName::Uri("urn:agent-tunnel:device:".into())]),
            Err(TlsIdentityError::EmptyRoleId)
        ));
        assert!(matches!(
            role_from_sans(&[
                SanName::Uri("urn:agent-tunnel:device:a".into()),
                SanName::Uri("urn:agent-tunnel:peer:b".into())
            ]),
            Err(TlsIdentityError::InvalidRole)
        ));
        assert!(matches!(
            role_from_sans(&[SanName::Dns("device.example.test".into())]),
            Err(TlsIdentityError::InvalidRole)
        ));
    }

    #[test]
    fn fingerprint_is_lower_case_hex() {
        let pin = SpkiSha256::from_bytes([0xab; 32]);
        assert_eq!(
            pin.to_hex(),
            "abababababababababababababababababababababababababababababababab"
        );
    }

    #[test]
    fn requests_share_the_handshake_metadata_after_the_connection_drops() {
        let mut params = rcgen::CertificateParams::new(vec!["relay.test".into()]).unwrap();
        params.subject_alt_names.push(rcgen::SanType::URI(
            "urn:agent-tunnel:peer:relay-01".try_into().unwrap(),
        ));
        let cert = params
            .self_signed(&rcgen::KeyPair::generate().unwrap())
            .unwrap();
        let identity = leaf_identity_from_der(cert.der()).unwrap();
        let request = identity.clone();
        assert!(Arc::ptr_eq(&request.observed, &identity.observed));
        assert_eq!(request, identity);
        drop(identity);
        assert_eq!(request.role_id(), "relay-01");
        assert_eq!(request.subject_alt_names().len(), 2);
    }

    #[test]
    fn identity_exposes_observed_certificate_validity_and_serial() {
        let identity = TlsIdentity {
            spki_sha256: SpkiSha256::from_bytes([0x42; 32]),
            certificate_not_before: 1_700_000_000,
            certificate_expires_at: 1_700_100_000,
            observed: Arc::new(Observed {
                role: CertificateRole::Peer {
                    id: "relay-01".into(),
                },
                certificate_serial: "01:02:ff".into(),
                subject: "CN=relay-01".into(),
                subject_alt_names: vec![SanName::Uri("urn:agent-tunnel:peer:relay-01".into())],
            }),
        };

        assert_eq!(identity.certificate_serial(), "01:02:ff");
        assert_eq!(identity.certificate_not_before(), 1_700_000_000);
        assert_eq!(identity.certificate_expires_at(), 1_700_100_000);
    }
}
