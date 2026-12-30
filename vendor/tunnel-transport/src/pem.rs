//! Reads PEM sections directly from the supplied buffer using `rustls-pki-types`.
//!
//! The caller decides whether a missing section is an error. Parsing fails
//! with [`io::ErrorKind::InvalidData`] on malformed input and preserves I/O
//! errors. Reading a key stops at the first supported key, without making
//! an extra buffered copy of the input.
//!
//! Adapted from Agent Uplink's `tunnel-identity`. See `UPSTREAM.md`.

use std::io;

use rustls_pki_types::{
    CertificateDer, PrivateKeyDer,
    pem::{self, PemObject, SectionKind},
};

fn next_section(rd: &mut dyn io::BufRead) -> io::Result<Option<(SectionKind, Vec<u8>)>> {
    pem::from_buf(rd).map_err(|error| match error {
        pem::Error::Io(error) => error,
        other => io::Error::new(io::ErrorKind::InvalidData, other.to_string()),
    })
}

/// Every `CERTIFICATE` section of `rd`, in order.
pub fn certs(
    rd: &mut dyn io::BufRead,
) -> impl Iterator<Item = io::Result<CertificateDer<'static>>> + '_ {
    std::iter::from_fn(move || {
        loop {
            match next_section(rd) {
                Ok(Some((kind, der))) => {
                    if let Some(certificate) = CertificateDer::from_pem(kind, der) {
                        return Some(Ok(certificate));
                    }
                }
                Ok(None) => return None,
                Err(error) => return Some(Err(error)),
            }
        }
    })
}

/// The first PKCS#8, PKCS#1 or SEC1 private key of `rd`, or `None` when it
/// holds no key.
pub fn private_key(rd: &mut dyn io::BufRead) -> io::Result<Option<PrivateKeyDer<'static>>> {
    while let Some((kind, der)) = next_section(rd)? {
        if let Some(key) = PrivateKeyDer::from_pem(kind, der) {
            return Ok(Some(key));
        }
    }
    Ok(None)
}
