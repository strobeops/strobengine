//! Shared TLS configuration helpers for the distributed control plane.

use std::fs;
use std::path::Path;

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tonic::transport::{Certificate, ClientTlsConfig, Identity, ServerTlsConfig};

/// Install the process-default rustls crypto provider if none is installed.
///
/// The dependency graph enables both rustls providers (ring and aws-lc-rs),
/// so callers must select one before tonic constructs a TLS config.
pub(crate) fn install_crypto_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

fn read_pem(kind: &str, path: &Path) -> Result<Vec<u8>, String> {
    let display = path.display();
    let bytes = fs::read(path).map_err(|e| format!("failed to read {kind} '{display}': {e}"))?;
    if bytes.is_empty() {
        return Err(format!("{kind} '{display}' is empty"));
    }
    Ok(bytes)
}

fn validate_certificate_pem(kind: &str, bytes: &[u8]) -> Result<(), String> {
    let mut found = false;
    for cert in CertificateDer::pem_slice_iter(bytes) {
        cert.map_err(|e| format!("invalid {kind}: {e}"))?;
        found = true;
    }
    if !found {
        return Err(format!("{kind} contains no PEM certificate"));
    }
    Ok(())
}

fn validate_private_key_pem(kind: &str, bytes: &[u8]) -> Result<(), String> {
    PrivateKeyDer::from_pem_slice(bytes).map_err(|e| format!("invalid {kind}: {e}"))?;
    Ok(())
}

/// Load and validate a server TLS configuration from PEM files.
pub(crate) fn server_tls_config(
    cert_path: &Path,
    key_path: &Path,
    client_ca_path: Option<&Path>,
) -> Result<ServerTlsConfig, String> {
    install_crypto_provider();
    let cert = read_pem("TLS certificate", cert_path)?;
    validate_certificate_pem("TLS certificate", &cert)?;
    let key = read_pem("TLS private key", key_path)?;
    validate_private_key_pem("TLS private key", &key)?;
    let mut config = ServerTlsConfig::new().identity(Identity::from_pem(cert, key));
    if let Some(ca_path) = client_ca_path {
        let ca = read_pem("TLS client CA certificate", ca_path)?;
        validate_certificate_pem("TLS client CA certificate", &ca)?;
        config = config.client_ca_root(Certificate::from_pem(ca));
    }
    // Validate the PEM material and key parsing now rather than when the
    // listener starts accepting connections.
    tonic::transport::Server::builder()
        .tls_config(config.clone())
        .map_err(|e| format!("invalid TLS server configuration: {e}"))?;
    Ok(config)
}

/// Load a client TLS configuration from optional PEM files.
///
/// When `ca_path` is omitted, built-in webpki roots are enabled. A supplied
/// CA replaces those roots. Certificate and private key must be supplied
/// together and configure a client identity for mTLS.
pub(crate) fn client_tls_config(
    ca_path: Option<&Path>,
    cert_path: Option<&Path>,
    key_path: Option<&Path>,
    domain: Option<&str>,
) -> Result<ClientTlsConfig, String> {
    install_crypto_provider();
    let mut config = match ca_path {
        Some(path) => {
            let ca = read_pem("TLS CA certificate", path)?;
            validate_certificate_pem("TLS CA certificate", &ca)?;
            ClientTlsConfig::new().ca_certificate(Certificate::from_pem(ca))
        }
        None => ClientTlsConfig::new().with_enabled_roots(),
    };
    if let Some(domain) = domain {
        config = config.domain_name(domain);
    }
    if let (Some(cert_path), Some(key_path)) = (cert_path, key_path) {
        let cert = read_pem("TLS client certificate", cert_path)?;
        validate_certificate_pem("TLS client certificate", &cert)?;
        let key = read_pem("TLS client private key", key_path)?;
        validate_private_key_pem("TLS client private key", &key)?;
        config = config.identity(Identity::from_pem(cert, key));
    }
    Ok(config)
}
