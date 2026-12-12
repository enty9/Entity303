use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{anyhow, Context, Result};
use chrono::Local;

use crate::registry::ClientInfo;

const PNG_MAGIC: [u8; 8] = [0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A];

/// Save screenshot bytes received from a client into `output_dir` with sanitized filenames.
pub fn save_screenshot(
    output_dir: &Path,
    client: &ClientInfo,
    format: &str,
    bytes: &[u8],
) -> Result<PathBuf> {
    if bytes.is_empty() {
        return Err(anyhow!("received empty screenshot payload"));
    }

    let safe_ext = sanitize_segment(format, "bin").to_ascii_lowercase();
    if safe_ext == "png" && (bytes.len() < PNG_MAGIC.len() || bytes[..8] != PNG_MAGIC) {
        return Err(anyhow!(
            "screenshot payload claims to be PNG, but lacks valid PNG signature"
        ));
    }

    fs::create_dir_all(output_dir).with_context(|| {
        format!(
            "failed to create screenshots directory {}",
            output_dir.display()
        )
    })?;

    let safe_host = sanitize_segment(&client.hostname, "host");
    let timestamp = Local::now().format("%Y%m%d_%H%M%S_%3f");
    let filename = format!(
        "client-{}-{}-{}.{}",
        client.session_id, safe_host, timestamp, safe_ext
    );
    let path = output_dir.join(filename);

    fs::write(&path, bytes)
        .with_context(|| format!("failed to write screenshot file {}", path.display()))?;

    Ok(path)
}

fn sanitize_segment(raw: &str, fallback: &str) -> String {
    let cleaned: String = raw
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .take(48)
        .collect();
    if cleaned.is_empty() {
        fallback.to_string()
    } else {
        cleaned
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    fn sample_client(hostname: &str) -> ClientInfo {
        ClientInfo {
            session_id: 7,
            client_id: "test-id".to_string(),
            hostname: hostname.to_string(),
            os: "linux".to_string(),
            arch: "x86_64".to_string(),
            peer_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 55555),
            connected_at: Local::now(),
        }
    }

    #[test]
    fn saves_valid_png_and_sanitizes_traversal_hostname() {
        let dir = tempfile::tempdir().unwrap();
        let client = sample_client("../../etc/evil-host");
        let mut png = PNG_MAGIC.to_vec();
        png.extend_from_slice(&[0, 0, 0, 0]);

        let saved = save_screenshot(dir.path(), &client, "png", &png).unwrap();
        assert_eq!(saved.parent().unwrap(), dir.path());
        let name = saved.file_name().unwrap().to_string_lossy();
        assert!(name.starts_with("client-7-etcevil-host-"));
        assert!(name.ends_with(".png"));
        assert_eq!(fs::read(&saved).unwrap(), png);
    }

    #[test]
    fn rejects_corrupt_png_signature() {
        let dir = tempfile::tempdir().unwrap();
        let client = sample_client("workstation");
        let err = save_screenshot(dir.path(), &client, "png", b"not-a-png").unwrap_err();
        assert!(err.to_string().contains("PNG signature"));
    }
}
