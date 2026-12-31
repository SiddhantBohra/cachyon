//! Pure-Rust TLS configuration and acceptor builder (`rustls` + `ring`).
//!
//! Uses `rustls` with the `ring` cryptographic provider (zero OpenSSL, cmake,
//! or nasm dependency) and `rustls-pki-types`'s built-in PEM parser (supporting
//! PKCS#8, PKCS#1 RSA, and SEC1 EC private keys as well as full certificate
//! chains). Both TLS 1.3 and TLS 1.2 are enabled.

use anyhow::{bail, Context, Result};
use rustls::crypto::ring;
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use rustls_pki_types::pem::{Error as PemError, PemObject};
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use tokio_rustls::{TlsAcceptor, TlsConnector};

/// How the server authenticates TLS clients (`--tls-auth-clients`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ClientAuth {
    /// Do not request or verify client certificates.
    #[default]
    No,
    /// Request a client certificate and verify it against the configured CA
    /// bundle if presented, while allowing clients without a certificate.
    Optional,
    /// Require every client to present a valid certificate signed by the
    /// configured CA bundle (mutual TLS).
    Yes,
}

impl fmt::Display for ClientAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ClientAuth::No => f.write_str("no"),
            ClientAuth::Optional => f.write_str("optional"),
            ClientAuth::Yes => f.write_str("yes"),
        }
    }
}

impl FromStr for ClientAuth {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "no" => Ok(ClientAuth::No),
            "optional" => Ok(ClientAuth::Optional),
            "yes" => Ok(ClientAuth::Yes),
            other => Err(format!(
                "--tls-auth-clients must be yes, optional, or no, not '{other}'"
            )),
        }
    }
}

/// Files and policy used to build a [`TlsAcceptor`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsConfig {
    /// Path to the PEM-encoded server certificate chain (leaf certificate first).
    pub cert_file: PathBuf,
    /// Path to the PEM-encoded server private key (PKCS#8, PKCS#1 RSA, or SEC1 EC).
    pub key_file: PathBuf,
    /// Optional path to a PEM-encoded CA certificate bundle for verifying
    /// client certificates. Required when [`Self::client_auth`] is
    /// [`ClientAuth::Yes`] or [`ClientAuth::Optional`].
    pub ca_cert_file: Option<PathBuf>,
    /// Client certificate verification mode.
    pub client_auth: ClientAuth,
}

/// Parse one or more PEM-encoded X.509 certificates from `pem`.
pub fn parse_certs_pem(pem: &[u8], source: &str) -> Result<Vec<CertificateDer<'static>>> {
    let mut certs = Vec::new();
    for item in CertificateDer::pem_slice_iter(pem) {
        let cert = item
            .with_context(|| format!("cannot parse PEM certificate in {source}"))?
            .into_owned();
        certs.push(cert);
    }
    if certs.is_empty() {
        bail!("no PEM certificates found in {source}");
    }
    Ok(certs)
}

/// Load one or more PEM-encoded X.509 certificates from a file.
pub fn load_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
    let pem = std::fs::read(path)
        .with_context(|| format!("cannot read TLS certificate file {}", path.display()))?;
    parse_certs_pem(&pem, &path.display().to_string())
}

/// Parse a PEM-encoded private key (PKCS#8, PKCS#1 RSA, or SEC1 EC) from `pem`.
pub fn parse_private_key_pem(pem: &[u8], source: &str) -> Result<PrivateKeyDer<'static>> {
    match PrivateKeyDer::from_pem_slice(pem) {
        Ok(key) => Ok(key),
        Err(PemError::NoItemsFound) => bail!(
            "no PEM private key found in {source} (expected PKCS#8, RSA, or EC private key)"
        ),
        Err(err) => Err(err).with_context(|| format!("cannot parse PEM private key in {source}")),
    }
}

/// Load a PEM-encoded private key (PKCS#8, PKCS#1 RSA, or SEC1 EC) from a file.
pub fn load_private_key(path: &Path) -> Result<PrivateKeyDer<'static>> {
    let pem = std::fs::read(path)
        .with_context(|| format!("cannot read TLS private key file {}", path.display()))?;
    parse_private_key_pem(&pem, &path.display().to_string())
}

/// Build a [`TlsAcceptor`] from PEM files specified in `config`.
///
/// Supports TLS 1.3 and TLS 1.2 using the `ring` cryptographic provider, with
/// optional or required mutual TLS client certificate verification when
/// configured.
pub fn build_acceptor(config: &TlsConfig) -> Result<TlsAcceptor> {
    let certs = load_certs(&config.cert_file)?;
    let key = load_private_key(&config.key_file)?;
    let ca_certs = match (&config.ca_cert_file, config.client_auth) {
        (Some(ca_path), ClientAuth::Yes | ClientAuth::Optional) => {
            let pem = std::fs::read(ca_path).with_context(|| {
                format!("cannot read TLS CA certificate file {}", ca_path.display())
            })?;
            Some(parse_certs_pem(&pem, &ca_path.display().to_string())?)
        }
        (None, ClientAuth::Yes | ClientAuth::Optional) => {
            bail!(
                "TLS client authentication ({}) requires a CA certificate file (--tls-ca-cert-file)",
                config.client_auth
            );
        }
        (_, ClientAuth::No) => None,
    };
    build_acceptor_from_der(certs, key, ca_certs, config.client_auth)
}

/// Build a [`TlsAcceptor`] directly from in-memory PEM buffers.
pub fn build_acceptor_from_pem(
    cert_pem: &[u8],
    key_pem: &[u8],
    ca_pem: Option<&[u8]>,
    client_auth: ClientAuth,
) -> Result<TlsAcceptor> {
    let certs = parse_certs_pem(cert_pem, "server certificate PEM")?;
    let key = parse_private_key_pem(key_pem, "server private key PEM")?;
    let ca_certs = match (ca_pem, client_auth) {
        (Some(ca), ClientAuth::Yes | ClientAuth::Optional) => {
            Some(parse_certs_pem(ca, "CA certificate PEM")?)
        }
        (None, ClientAuth::Yes | ClientAuth::Optional) => {
            bail!(
                "TLS client authentication ({client_auth}) requires a CA certificate bundle"
            );
        }
        (_, ClientAuth::No) => None,
    };
    build_acceptor_from_der(certs, key, ca_certs, client_auth)
}

fn build_acceptor_from_der(
    certs: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
    ca_certs: Option<Vec<CertificateDer<'static>>>,
    client_auth: ClientAuth,
) -> Result<TlsAcceptor> {
    // Intentionally use `ring` so Cachyon builds cleanly with zero OpenSSL,
    // cmake, or nasm dependencies (rustls 0.23.48+ deprecates `ring` only for
    // lacking post-quantum key exchange).
    #[allow(deprecated)]
    let provider = Arc::new(ring::default_provider());
    let builder = ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
        .context("cannot configure TLS 1.2 / TLS 1.3 protocol versions")?;

    let server_config = match client_auth {
        ClientAuth::No => builder
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .context("invalid TLS certificate chain or private key")?,
        ClientAuth::Yes | ClientAuth::Optional => {
            let ca_certs = ca_certs.ok_or_else(|| {
                anyhow::anyhow!(
                    "TLS client authentication ({client_auth}) requires CA certificates"
                )
            })?;
            let mut roots = RootCertStore::empty();
            for (idx, cert) in ca_certs.into_iter().enumerate() {
                roots.add(cert).with_context(|| {
                    format!("cannot add CA certificate #{idx} to TLS trust store")
                })?;
            }
            let verifier_builder =
                WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider);
            let verifier = match client_auth {
                ClientAuth::Yes => verifier_builder
                    .build()
                    .context("cannot build TLS client certificate verifier")?,
                ClientAuth::Optional => verifier_builder
                    .allow_unauthenticated()
                    .build()
                    .context("cannot build optional TLS client certificate verifier")?,
                ClientAuth::No => unreachable!(),
            };
            builder
                .with_client_cert_verifier(verifier)
                .with_single_cert(certs, key)
                .context("invalid TLS certificate chain or private key")?
        }
    };

    Ok(TlsAcceptor::from(Arc::new(server_config)))
}

/// Build a [`TlsConnector`] for outbound TLS connections (e.g. a replica
/// connecting to a TLS-enabled primary).
pub fn build_connector(
    ca_cert_file: &Path,
    client_cert_file: Option<&Path>,
    client_key_file: Option<&Path>,
) -> Result<TlsConnector> {
    let ca_certs = load_certs(ca_cert_file)?;
    let client_auth = match (client_cert_file, client_key_file) {
        (Some(cert), Some(key)) => Some((load_certs(cert)?, load_private_key(key)?)),
        (None, None) => None,
        _ => bail!("TLS client authentication requires both cert and key files"),
    };
    build_connector_from_der(ca_certs, client_auth)
}

/// Build a [`TlsConnector`] directly from in-memory PEM buffers.
pub fn build_connector_from_pem(
    ca_pem: &[u8],
    client_cert_pem: Option<&[u8]>,
    client_key_pem: Option<&[u8]>,
) -> Result<TlsConnector> {
    let ca_certs = parse_certs_pem(ca_pem, "CA certificate PEM")?;
    let client_auth = match (client_cert_pem, client_key_pem) {
        (Some(cert), Some(key)) => Some((
            parse_certs_pem(cert, "client certificate PEM")?,
            parse_private_key_pem(key, "client private key PEM")?,
        )),
        (None, None) => None,
        _ => bail!("TLS client authentication requires both client cert and key PEM"),
    };
    build_connector_from_der(ca_certs, client_auth)
}

fn build_connector_from_der(
    ca_certs: Vec<CertificateDer<'static>>,
    client_auth: Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>,
) -> Result<TlsConnector> {
    #[allow(deprecated)]
    let provider = Arc::new(ring::default_provider());
    let mut roots = RootCertStore::empty();
    for (idx, cert) in ca_certs.into_iter().enumerate() {
        roots
            .add(cert)
            .with_context(|| format!("cannot add CA certificate #{idx} to TLS trust store"))?;
    }
    let builder = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
        .context("cannot configure TLS 1.2 / TLS 1.3 protocol versions")?
        .with_root_certificates(roots);
    let client_config = match client_auth {
        Some((certs, key)) => builder
            .with_client_auth_cert(certs, key)
            .context("invalid TLS client certificate or private key")?,
        None => builder.with_no_client_auth(),
    };
    Ok(TlsConnector::from(Arc::new(client_config)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_client_auth_modes() {
        assert_eq!("no".parse::<ClientAuth>(), Ok(ClientAuth::No));
        assert_eq!("NO".parse::<ClientAuth>(), Ok(ClientAuth::No));
        assert_eq!("optional".parse::<ClientAuth>(), Ok(ClientAuth::Optional));
        assert_eq!("Optional".parse::<ClientAuth>(), Ok(ClientAuth::Optional));
        assert_eq!("yes".parse::<ClientAuth>(), Ok(ClientAuth::Yes));
        assert_eq!("YES".parse::<ClientAuth>(), Ok(ClientAuth::Yes));
        assert!("bogus".parse::<ClientAuth>().is_err());
    }

    #[test]
    fn rejects_empty_pem_with_clear_error() {
        let err = parse_certs_pem(b"not a pem", "empty.pem").unwrap_err();
        assert!(err.to_string().contains("no PEM certificates found"), "{err}");

        let err = parse_private_key_pem(b"not a key", "empty.key").unwrap_err();
        assert!(err.to_string().contains("no PEM private key found"), "{err}");
    }

    #[test]
    fn rejects_mtls_without_ca_bundle() {
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let err = build_acceptor_from_pem(
            cert.cert.pem().as_bytes(),
            cert.signing_key.serialize_pem().as_bytes(),
            None,
            ClientAuth::Yes,
        )
        .err()
        .expect("expected mTLS without CA to fail");
        assert!(err.to_string().contains("CA certificate"), "{err}");
    }

    #[test]
    fn parses_pkcs8_rsa_and_ec_private_key_pem_formats() {
        // PKCS#8 (generated by rcgen)
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let pkcs8 = parse_private_key_pem(
            cert.signing_key.serialize_pem().as_bytes(),
            "pkcs8.key",
        )
        .unwrap();
        assert!(matches!(pkcs8, PrivateKeyDer::Pkcs8(_)));

        // PKCS#1 RSA PEM block
        let rsa_pem = b"-----BEGIN RSA PRIVATE KEY-----\nAQIDBA==\n-----END RSA PRIVATE KEY-----\n";
        let pkcs1 = parse_private_key_pem(rsa_pem, "rsa.key").unwrap();
        assert!(matches!(pkcs1, PrivateKeyDer::Pkcs1(_)));

        // SEC1 EC PEM block
        let ec_pem = b"-----BEGIN EC PRIVATE KEY-----\nAQIDBA==\n-----END EC PRIVATE KEY-----\n";
        let sec1 = parse_private_key_pem(ec_pem, "ec.key").unwrap();
        assert!(matches!(sec1, PrivateKeyDer::Sec1(_)));
    }

    #[test]
    fn rejects_mismatched_cert_and_key() {
        let a = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let b = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let err = build_acceptor_from_pem(
            a.cert.pem().as_bytes(),
            b.signing_key.serialize_pem().as_bytes(),
            None,
            ClientAuth::No,
        )
        .err()
        .expect("expected mismatched cert/key to fail");
        assert!(err.to_string().contains("invalid TLS certificate chain or private key"), "{err}");
    }
}
