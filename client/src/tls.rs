use std::path::Path;
use std::sync::Arc;

use anyhow::{anyhow, Context, Result};
use rustls::crypto::CryptoProvider;
use rustls::{ClientConfig, RootCertStore};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tokio_rustls::TlsConnector;

/// ALPN protocol identifier negotiated during the TLS 1.3 handshake.
pub const ALPN_PROTOCOL: &[u8] = b"entity303/1";

fn crypto_provider() -> Arc<CryptoProvider> {
    #[allow(deprecated)]
    Arc::new(rustls::crypto::ring::default_provider())
}

/// Build a strict **TLS 1.3** [`TlsConnector`] for the client.
///
/// The server certificate is strictly verified against `ca_cert_path`. If `client_auth` is
/// supplied, the client presents its own certificate and private key for mutual TLS (mTLS).
pub fn build_tls_connector(
    ca_cert_path: &Path,
    client_auth: Option<(&Path, &Path)>,
) -> Result<TlsConnector> {
    let provider = crypto_provider();
    let ca_certs = load_certs(ca_cert_path)?;
    let mut root_store = RootCertStore::empty();
    let (added, _) = root_store.add_parsable_certificates(ca_certs);
    if added == 0 {
        return Err(anyhow!(
            "no valid CA certificates found in {}",
            ca_cert_path.display()
        ));
    }

    let builder = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .context("failed to configure TLS 1.3 protocol versions")?
        .with_root_certificates(root_store);

    let mut config = if let Some((cert_path, key_path)) = client_auth {
        let certs = load_certs(cert_path)?;
        let key = load_private_key(key_path)?;
        builder
            .with_client_auth_cert(certs, key)
            .context("failed to configure client mTLS certificate and private key")?
    } else {
        builder.with_no_client_auth()
    };

    config.alpn_protocols = vec![ALPN_PROTOCOL.to_vec()];

    Ok(TlsConnector::from(Arc::new(config)))
}

/// Parse a DNS hostname or IP literal into a `rustls` [`ServerName`].
pub fn parse_server_name(server_name: &str) -> Result<ServerName<'static>> {
    ServerName::try_from(server_name.to_owned())
        .map_err(|_| anyhow!("invalid TLS server name / IP: '{server_name}'"))
}

fn load_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
    let iter = CertificateDer::pem_file_iter(path)
        .with_context(|| format!("failed to open certificate PEM file {}", path.display()))?;
    let mut certs = Vec::new();
    for item in iter {
        certs.push(
            item.with_context(|| format!("failed to parse certificate in {}", path.display()))?,
        );
    }
    if certs.is_empty() {
        return Err(anyhow!("no certificates found in {}", path.display()));
    }
    Ok(certs)
}

fn load_private_key(path: &Path) -> Result<PrivateKeyDer<'static>> {
    PrivateKeyDer::from_pem_file(path)
        .with_context(|| format!("failed to load private key PEM file {}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_dns_and_ip_server_names() {
        assert!(parse_server_name("localhost").is_ok());
        assert!(parse_server_name("127.0.0.1").is_ok());
        assert!(parse_server_name("::1").is_ok());
        assert!(parse_server_name("").is_err());
    }
}
