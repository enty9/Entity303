use std::path::PathBuf;
use std::time::Duration;

use anyhow::{anyhow, Result};
use clap::{Args, Parser, Subcommand};
use tokio::sync::watch;
use tracing::info;
use tracing_subscriber::EnvFilter;

use server::certs;
use server::console;
use server::handler::CommandServer;
use server::tls;

#[derive(Debug, Parser)]
#[command(
    name = "entity303-server",
    version,
    about = "Entity303 TLS 1.3 remote command server"
)]
struct Cli {
    #[command(subcommand)]
    command: Option<SubCmd>,

    #[command(flatten)]
    run: RunArgs,
}

#[derive(Debug, Subcommand)]
enum SubCmd {
    /// Generate local CA, server, and client X.509 certificates for TLS 1.3 / mTLS.
    GenCerts {
        /// Output directory for generated PEM certificates and keys.
        #[arg(long, default_value = "certs")]
        out_dir: PathBuf,

        /// Subject Alternative Names (DNS hostnames or IP addresses) for the server certificate.
        #[arg(long = "san", value_name = "HOST_OR_IP")]
        sans: Vec<String>,

        /// Validity duration in days.
        #[arg(long, default_value_t = 365)]
        days: u32,
    },
    /// Run the TLS 1.3 command server (default when no subcommand is given).
    Run(RunArgs),
}

#[derive(Debug, Args)]
struct RunArgs {
    /// TCP bind address for incoming encrypted client connections.
    #[arg(long, default_value = "0.0.0.0:8443")]
    bind: String,

    /// Path to the server TLS certificate (PEM).
    #[arg(long, default_value = "certs/server.crt")]
    cert: PathBuf,

    /// Path to the server TLS private key (PEM).
    #[arg(long, default_value = "certs/server.key")]
    key: PathBuf,

    /// Path to the CA certificate used to verify client certificates (mTLS).
    #[arg(long, default_value = "certs/ca.crt")]
    client_ca: PathBuf,

    /// Disable mutual TLS client certificate verification (server-only TLS 1.3).
    #[arg(long, default_value_t = false)]
    no_client_auth: bool,

    /// Directory where received PNG screenshots are stored.
    #[arg(long, default_value = "screenshots")]
    screenshots_dir: PathBuf,

    /// Directory where recorded H.264 video streams are stored.
    #[arg(long, default_value = "recordings")]
    recordings_dir: PathBuf,

    /// Timeout in seconds while waiting for a client command response.
    #[arg(long, default_value_t = 30)]
    command_timeout: u64,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();

    match cli.command {
        Some(SubCmd::GenCerts {
            out_dir,
            sans,
            days,
        }) => {
            let generated = certs::generate_bundle(&out_dir, &sans, days)?;
            println!("Generated TLS 1.3 / mTLS certificate bundle in {}:", out_dir.display());
            println!("  CA cert:     {}", generated.ca_cert.display());
            println!("  CA key:      {}", generated.ca_key.display());
            println!("  Server cert: {}", generated.server_cert.display());
            println!("  Server key:  {}", generated.server_key.display());
            println!("  Client cert: {}", generated.client_cert.display());
            println!("  Client key:  {}", generated.client_key.display());
            Ok(())
        }
        Some(SubCmd::Run(args)) => run_server(args).await,
        None => run_server(cli.run).await,
    }
}

async fn run_server(args: RunArgs) -> Result<()> {
    if !args.cert.exists() || !args.key.exists() {
        return Err(anyhow!(
            "TLS certificate/key not found ({}, {}). Run `cargo run -p server -- gen-certs` first.",
            args.cert.display(),
            args.key.display()
        ));
    }

    let client_ca = if args.no_client_auth {
        None
    } else {
        if !args.client_ca.exists() {
            return Err(anyhow!(
                "mTLS client CA not found ({}). Run `cargo run -p server -- gen-certs` or pass `--no-client-auth`.",
                args.client_ca.display()
            ));
        }
        Some(args.client_ca.as_path())
    };

    let acceptor = tls::build_tls_acceptor(&args.cert, &args.key, client_ca)?;
    let command_server =
        CommandServer::bind(&args.bind, acceptor, args.screenshots_dir.clone()).await?;
    let registry = command_server.registry();
    let streams = command_server.streams();
    let local_addr = command_server.local_addr()?;

    info!(
        %local_addr,
        mtls = !args.no_client_auth,
        screenshots_dir = %args.screenshots_dir.display(),
        "Entity303 server started"
    );

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let accept_task = tokio::spawn(async move { command_server.run_accept_loop(shutdown_rx).await });

    console::run_console(
        registry,
        streams,
        args.screenshots_dir,
        args.recordings_dir,
        Duration::from_secs(args.command_timeout),
        shutdown_tx,
    )
    .await;

    let _ = accept_task.await;
    Ok(())
}
