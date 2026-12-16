//! Test issuer. Generate a fresh signing key for each fixture and serve
//! only its public JWK to the real token verifier, without network discovery.
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use mount_rs_service::auth::{AuthError, Jwk, OidcKeySource, OidcVerifier};
use ring::{
    rand::SystemRandom,
    signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair},
};

pub struct TestIssuer(EcdsaKeyPair);

impl TestIssuer {
    pub fn new() -> Self {
        let random = SystemRandom::new();
        let algorithm = &ECDSA_P256_SHA256_FIXED_SIGNING;
        let pkcs8 = EcdsaKeyPair::generate_pkcs8(algorithm, &random).unwrap();
        Self(EcdsaKeyPair::from_pkcs8(algorithm, pkcs8.as_ref(), &random).unwrap())
    }

    pub fn public_key(&self) -> Jwk {
        let point = self.0.public_key().as_ref();
        Jwk::EcP256 {
            kid: "test-key".into(),
            x: URL_SAFE_NO_PAD.encode(&point[1..33]),
            y: URL_SAFE_NO_PAD.encode(&point[33..65]),
        }
    }

    pub fn sign(&self, claims: serde_json::Value, header: serde_json::Value) -> String {
        let header = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&header).unwrap());
        let body = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims).unwrap());
        let input = format!("{header}.{body}");
        let signature = self.0.sign(&SystemRandom::new(), input.as_bytes()).unwrap();
        format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature.as_ref()))
    }
}

pub struct TestKeySource {
    pub key: Jwk,
}

#[async_trait::async_trait]
impl OidcKeySource for TestKeySource {
    async fn fetch(&self, issuer: &str, audiences: &[String]) -> Result<OidcVerifier, AuthError> {
        OidcVerifier::new(issuer, audiences, vec![self.key.clone()])
    }
}
