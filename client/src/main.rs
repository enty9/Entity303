use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use clap::Parser;
use tokio::sync::watch;
use tracing::info;
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

use client::commands::CommandExecutor;
use client::screenshot::{MockCapturer, ScreenCapturer, SystemCapturer};
use client::session::{self, SessionConfig};
use client::tls;
use client::video::{
    MockVideoSource, SystemCameraSource, SystemVideoSource, VideoSource,
};

#[derive(Debug, Parser)]
#[command(
    name = "entity303-client",
    version,
    about = "Entity303 TLS 1.3 remote command client"
)]
struct Cli {
    /// Server TCP address (`host:port`).
    #[arg(long, default_value = "127.0.0.1:8443")]
    addr: String,

    /// Server hostname or IP matching the server TLS certificate SAN.
    #[arg(long, default_value = "localhost")]
    server_name: String,

    /// Path to the trusted CA certificate (PEM) used to verify the server.
    #[arg(long, default_value = "certs/ca.crt")]
    ca: PathBuf,

    /// Path to the client TLS certificate (PEM) for mTLS authentication.
    #[arg(long, default_value = "certs/client.crt")]
    cert: PathBuf,

    /// Path to the client TLS private key (PEM) for mTLS authentication.
    #[arg(long, default_value = "certs/client.key")]
    key: PathBuf,

    /// Connect without presenting a client certificate (use with server `--no-client-auth`).
    #[arg(long, default_value_t = false)]
    no_client_auth: bool,

    /// Custom client identifier (defaults to `<hostname>-<short-uuid>`).
    #[arg(long)]
    client_id: Option<String>,

    /// Initial reconnect delay in seconds after disconnect or connection failure.
    #[arg(long, default_value_t = 3)]
    reconnect_delay: u64,

    /// Maximum reconnect backoff delay in seconds.
    #[arg(long, default_value_t = 30)]
    max_reconnect_delay: u64,

    /// Use a synthetic test-pattern PNG generator instead of capturing the physical screen.
    #[arg(long, default_value_t = false)]
    mock_screen: bool,

}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();

    if !cli.ca.exists() {
        return Err(anyhow!(
            "CA certificate not found at {}. Generate certificates on the server first (`cargo run -p server -- gen-certs`) and copy ca.crt here.",
            cli.ca.display()
        ));
    }

    let client_auth = if cli.no_client_auth {
        None
    } else {
        if !cli.cert.exists() || !cli.key.exists() {
            return Err(anyhow!(
                "Client mTLS certificate/key not found ({}, {}). Copy client.crt/client.key from server or pass `--no-client-auth`.",
                cli.cert.display(),
                cli.key.display()
            ));
        }
        Some((cli.cert.as_path(), cli.key.as_path()))
    };

    let connector = tls::build_tls_connector(&cli.ca, client_auth)?;

    let hostname = gethostname::gethostname().to_string_lossy().into_owned();
    let short_id = Uuid::new_v4().simple().to_string();
    let client_id = cli
        .client_id
        .unwrap_or_else(|| format!("{hostname}-{}", &short_id[..8]));

    let (capturer, video_source, camera_source): (
        Arc<dyn ScreenCapturer>,
        Arc<dyn VideoSource>,
        Arc<dyn VideoSource>,
    ) = if cli.mock_screen {
        info!("using synthetic MockCapturer & MockVideoSource (--mock-screen)");
        (
            Arc::new(MockCapturer::default()),
            Arc::new(MockVideoSource),
            Arc::new(MockVideoSource),
        )
    } else {
        (
            Arc::new(SystemCapturer),
            Arc::new(SystemVideoSource::new()),
            Arc::new(SystemCameraSource::new(None)),
        )
    };

    let executor = Arc::new(CommandExecutor::with_sources(
        capturer,
        video_source,
        camera_source,
    ));
    let config = SessionConfig {
        server_addr: cli.addr,
        server_name: cli.server_name,
        client_id,
        hostname,
        reconnect_delay: Duration::from_secs(cli.reconnect_delay.max(1)),
        max_reconnect_delay: Duration::from_secs(cli.max_reconnect_delay.max(1)),
    };

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            info!("Ctrl+C received; shutting down client");
            let _ = shutdown_tx.send(true);
        }
    });

    session::run_with_reconnect(config, connector, executor, shutdown_rx).await
}
