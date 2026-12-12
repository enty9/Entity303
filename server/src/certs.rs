use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose,
};
use time::{Duration, OffsetDateTime};

/// Paths of all PEM artifacts created by [`generate_bundle`].
#[derive(Debug, Clone)]
pub struct GeneratedCerts {
    pub ca_cert: PathBuf,
    pub ca_key: PathBuf,
    pub server_cert: PathBuf,
    pub server_key: PathBuf,
    pub client_cert: PathBuf,
    pub client_key: PathBuf,
}

/// Generate a local Root CA and sign both a server certificate (ServerAuth) and a client
/// certificate (ClientAuth) for TLS 1.3 / mTLS operation.
pub fn generate_bundle(
    out_dir: &Path,
    server_sans: &[String],
    validity_days: u32,
) -> Result<GeneratedCerts> {
    fs::create_dir_all(out_dir)
        .with_context(|| format!("failed to create certificate directory {}", out_dir.display()))?;

    let sans: Vec<String> = if server_sans.is_empty() {
        vec![
            "localhost".to_string(),
            "127.0.0.1".to_string(),
            "::1".to_string(),
        ]
    } else {
        server_sans.to_vec()
    };

    let now = OffsetDateTime::now_utc();
    let not_before = now - Duration::hours(1);
    let not_after = now + Duration::days(i64::from(validity_days.max(1)));

    // 1. Local Root CA
    let mut ca_params = CertificateParams::new(Vec::<String>::new())
        .context("failed to build CA certificate parameters")?;
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "Entity303 Local CA");
    ca_params
        .distinguished_name
        .push(DnType::OrganizationName, "Entity303");
    ca_params.key_usages = vec![
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
    ];
    ca_params.not_before = not_before;
    ca_params.not_after = not_after;

    let ca_key_pair = KeyPair::generate().context("failed to generate CA key pair")?;
    let ca_cert = ca_params
        .self_signed(&ca_key_pair)
        .context("failed to self-sign CA certificate")?;
    let ca_key_pem = ca_key_pair.serialize_pem();
    let issuer = Issuer::new(ca_params, ca_key_pair);

    // 2. Server leaf certificate (signed by CA)
    let mut server_params = CertificateParams::new(sans)
        .context("invalid SAN entry while building server certificate parameters")?;
    server_params
        .distinguished_name
        .push(DnType::CommonName, "Entity303 Server");
    server_params
        .distinguished_name
        .push(DnType::OrganizationName, "Entity303");
    server_params.use_authority_key_identifier_extension = true;
    server_params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    server_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    server_params.not_before = not_before;
    server_params.not_after = not_after;

    let server_key_pair = KeyPair::generate().context("failed to generate server key pair")?;
    let server_cert = server_params
        .signed_by(&server_key_pair, &issuer)
        .context("failed to sign server certificate with CA")?;

    // 3. Client leaf certificate (signed by CA, used for mTLS)
    let mut client_params = CertificateParams::new(vec!["entity303-client".to_string()])
        .context("failed to build client certificate parameters")?;
    client_params
        .distinguished_name
        .push(DnType::CommonName, "Entity303 Client");
    client_params
        .distinguished_name
        .push(DnType::OrganizationName, "Entity303");
    client_params.use_authority_key_identifier_extension = true;
    client_params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    client_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    client_params.not_before = not_before;
    client_params.not_after = not_after;

    let client_key_pair = KeyPair::generate().context("failed to generate client key pair")?;
    let client_cert = client_params
        .signed_by(&client_key_pair, &issuer)
        .context("failed to sign client certificate with CA")?;

    let paths = GeneratedCerts {
        ca_cert: out_dir.join("ca.crt"),
        ca_key: out_dir.join("ca.key"),
        server_cert: out_dir.join("server.crt"),
        server_key: out_dir.join("server.key"),
        client_cert: out_dir.join("client.crt"),
        client_key: out_dir.join("client.key"),
    };

    write_pem_file(&paths.ca_cert, &ca_cert.pem(), false)?;
    write_pem_file(&paths.ca_key, &ca_key_pem, true)?;
    write_pem_file(&paths.server_cert, &server_cert.pem(), false)?;
    write_pem_file(&paths.server_key, &server_key_pair.serialize_pem(), true)?;
    write_pem_file(&paths.client_cert, &client_cert.pem(), false)?;
    write_pem_file(&paths.client_key, &client_key_pair.serialize_pem(), true)?;

    Ok(paths)
}

fn write_pem_file(path: &Path, pem: &str, is_private_key: bool) -> Result<()> {
    fs::write(path, pem).with_context(|| format!("failed to write {}", path.display()))?;

    #[cfg(unix)]
    if is_private_key {
        use std::os::unix::fs::PermissionsExt;
        let perms = fs::Permissions::from_mode(0o600);
        fs::set_permissions(path, perms)
            .with_context(|| format!("failed to chmod 600 on {}", path.display()))?;
    }

    #[cfg(not(unix))]
    let _ = is_private_key;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generates_all_ca_server_and_client_pem_files() {
        let dir = tempfile::tempdir().unwrap();
        let certs = generate_bundle(dir.path(), &[], 30).unwrap();

        for path in [
            &certs.ca_cert,
            &certs.ca_key,
            &certs.server_cert,
            &certs.server_key,
            &certs.client_cert,
            &certs.client_key,
        ] {
            assert!(path.exists(), "missing generated file {}", path.display());
            let content = fs::read_to_string(path).unwrap();
            assert!(content.contains("-----BEGIN "));
        }
    }
}
