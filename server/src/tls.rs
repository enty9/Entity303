use std::path::Path;
use std::sync::Arc;

use anyhow::{anyhow, Context, Result};
use rustls::crypto::CryptoProvider;
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::TlsAcceptor;

/// ALPN protocol identifier negotiated during the TLS 1.3 handshake.
pub const ALPN_PROTOCOL: &[u8] = b"entity303/1";

fn crypto_provider() -> Arc<CryptoProvider> {
    #[allow(deprecated)]
    Arc::new(rustls::crypto::ring::default_provider())
}

/// Build a strict **TLS 1.3** [`TlsAcceptor`] for the server.
///
/// When `client_ca_path` is provided, mutual TLS (mTLS) is enforced: every connecting client must
/// present a certificate signed by the specified CA.
pub fn build_tls_acceptor(
    cert_path: &Path,
    key_path: &Path,
    client_ca_path: Option<&Path>,
) -> Result<TlsAcceptor> {
    let provider = crypto_provider();
    let certs = load_certs(cert_path)?;
    let key = load_private_key(key_path)?;

    let builder = ServerConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .context("failed to configure TLS 1.3 protocol versions")?;

    let mut config = if let Some(ca_path) = client_ca_path {
        let ca_certs = load_certs(ca_path)?;
        let mut root_store = RootCertStore::empty();
        let (added, _) = root_store.add_parsable_certificates(ca_certs);
        if added == 0 {
            return Err(anyhow!(
                "no valid CA certificates found in {}",
                ca_path.display()
            ));
        }

        let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(root_store), provider)
            .build()
            .context("failed to build mTLS client certificate verifier")?;

        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)
            .context("failed to configure server TLS certificate and private key")?
    } else {
        builder
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .context("failed to configure server TLS certificate and private key")?
    };

    config.alpn_protocols = vec![ALPN_PROTOCOL.to_vec()];

    Ok(TlsAcceptor::from(Arc::new(config)))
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
    use crate::certs::generate_bundle;

    #[test]
    fn builds_mtls_and_server_only_tls_acceptors() {
        let dir = tempfile::tempdir().unwrap();
        let bundle = generate_bundle(dir.path(), &[], 7).unwrap();

        build_tls_acceptor(&bundle.server_cert, &bundle.server_key, Some(&bundle.ca_cert))
            .expect("mTLS acceptor should build");

        build_tls_acceptor(&bundle.server_cert, &bundle.server_key, None)
            .expect("server-only TLS acceptor should build");
    }
}
