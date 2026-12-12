use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context, Result};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio_rustls::TlsConnector;
use tracing::{info, warn};

use crate::commands::CommandExecutor;
use crate::protocol::{
    read_frame, write_frame, Frame, MessageHeader, ProtocolError, PROTOCOL_VERSION,
};
use crate::tls;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);

/// Runtime configuration for the encrypted client session.
#[derive(Debug, Clone)]
pub struct SessionConfig {
    pub server_addr: String,
    pub server_name: String,
    pub client_id: String,
    pub hostname: String,
    pub reconnect_delay: Duration,
    pub max_reconnect_delay: Duration,
}

/// Maintain a persistent TLS 1.3 connection to the server, reconnecting with exponential backoff
/// if the channel drops, until `shutdown` signals `true`.
pub async fn run_with_reconnect(
    config: SessionConfig,
    connector: TlsConnector,
    executor: Arc<CommandExecutor>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let mut delay = config.reconnect_delay;

    loop {
        if *shutdown.borrow() {
            break;
        }

        let started = Instant::now();
        match run_once(&config, &connector, Arc::clone(&executor), &mut shutdown).await {
            Ok(()) => {
                if *shutdown.borrow() {
                    break;
                }
                info!("server closed connection; scheduling reconnect");
            }
            Err(err) => {
                if *shutdown.borrow() {
                    break;
                }
                warn!(error = %err, "session error; will reconnect");
            }
        }

        // Reset backoff if the session stayed alive for at least 10 seconds.
        if started.elapsed() >= Duration::from_secs(10) {
            delay = config.reconnect_delay;
        }

        info!(wait_secs = delay.as_secs(), "waiting before reconnect");
        tokio::select! {
            _ = tokio::time::sleep(delay) => {}
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
        }

        delay = (delay * 2).min(config.max_reconnect_delay);
    }

    info!("client shut down cleanly");
    Ok(())
}

/// Open a single TCP+TLS 1.3 connection, complete the `Hello`/`Welcome` handshake, and process
/// server commands over the same encrypted channel until closed or shut down.
pub async fn run_once(
    config: &SessionConfig,
    connector: &TlsConnector,
    executor: Arc<CommandExecutor>,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    let server_name = tls::parse_server_name(&config.server_name)?;

    info!(addr = %config.server_addr, server_name = %config.server_name, "connecting over TCP+TLS 1.3");

    let tcp_stream = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(&config.server_addr))
        .await
        .map_err(|_| anyhow!("TCP connect timed out"))?
        .with_context(|| format!("failed to connect to {}", config.server_addr))?;

    let _ = tcp_stream.set_nodelay(true);

    let tls_stream = tokio::time::timeout(
        CONNECT_TIMEOUT,
        connector.connect(server_name, tcp_stream),
    )
    .await
    .map_err(|_| anyhow!("TLS 1.3 handshake timed out"))?
    .context("TLS 1.3 handshake failed")?;

    let (mut reader, mut writer) = tokio::io::split(tls_stream);

    // 1. Register client with Hello frame.
    let hello = Frame::new(MessageHeader::Hello {
        protocol_version: PROTOCOL_VERSION,
        client_id: config.client_id.clone(),
        hostname: config.hostname.clone(),
        os: std::env::consts::OS.to_string(),
        arch: std::env::consts::ARCH.to_string(),
    });
    write_frame(&mut writer, &hello)
        .await
        .context("failed to send Hello frame")?;

    // 2. Receive Welcome confirmation from server.
    let welcome = tokio::time::timeout(CONNECT_TIMEOUT, read_frame(&mut reader))
        .await
        .map_err(|_| anyhow!("timed out waiting for server Welcome frame"))?
        .context("failed to read Welcome frame")?;

    let session_id = match welcome.header {
        MessageHeader::Welcome {
            protocol_version,
            server_version,
            session_id,
        } => {
            if protocol_version != PROTOCOL_VERSION {
                return Err(anyhow!(
                    "protocol version mismatch: server={protocol_version}, client={PROTOCOL_VERSION}"
                ));
            }
            info!(
                session_id,
                server_version = %server_version,
                "authenticated and registered on TLS 1.3 channel"
            );
            session_id
        }
        other => {
            return Err(anyhow!(
                "expected Welcome frame from server, got {other:?}"
            ));
        }
    };

    // 3. Receive commands from server and send replies over the same encrypted TCP stream.
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    info!(session_id, "shutdown requested; closing TLS channel");
                    return Ok(());
                }
            }
            frame_res = read_frame(&mut reader) => {
                match frame_res {
                    Ok(frame) => match frame.header {
                        MessageHeader::Command { request_id, command } => {
                            info!(session_id, request_id, ?command, "received command from server");
                            let (result, payload) = executor.execute(command).await;
                            let payload_len = payload.len();
                            let response = Frame::with_payload(
                                MessageHeader::Response { request_id, result },
                                payload,
                            );
                            write_frame(&mut writer, &response)
                                .await
                                .context("failed to send command response frame")?;
                            info!(session_id, request_id, payload_len, "sent response over TLS channel");
                        }
                        other => {
                            warn!(session_id, header = ?other, "ignoring unexpected server frame");
                        }
                    },
                    Err(ProtocolError::ConnectionClosed) => return Ok(()),
                    Err(err) => return Err(err).context("error reading command frame from server"),
                }
            }
        }
    }
}
