use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context, Result};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch, Mutex};
use tokio_rustls::TlsAcceptor;
use tracing::{debug, info, warn};

use crate::protocol::{
    read_frame, write_frame, CommandKind, CommandResult, DirectoryEntry, Frame, MessageHeader,
    ProtocolError, PROTOCOL_VERSION,
};
use crate::registry::{ClientMetadata, ClientRegistry, CommandOutcome, PendingRequests};
use crate::storage;
use crate::stream::{IncomingStreamFrame, StreamHub};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
const OUTBOUND_QUEUE_CAPACITY: usize = 32;

/// Summary returned after requesting and persisting a screenshot from a client.
#[derive(Debug, Clone)]
pub struct SavedScreenshot {
    pub session_id: u64,
    pub path: PathBuf,
    pub width: u32,
    pub height: u32,
    pub format: String,
    pub backend: String,
    pub size_bytes: usize,
    pub elapsed: Duration,
}

/// Summary returned after pinging a client.
#[derive(Debug, Clone)]
pub struct PingReply {
    pub session_id: u64,
    pub rtt: Duration,
    pub client_timestamp_ms: i64,
}

/// Summary returned after starting a live H.264 screen video stream on a client.
#[derive(Debug, Clone)]
pub struct StartedStream {
    pub session_id: u64,
    pub stream_id: u64,
    pub fps: u8,
    pub width: u32,
    pub height: u32,
    pub codec: String,
    pub backend: String,
}

/// Parameters for starting a live screen video stream.
#[derive(Debug, Clone, Copy)]
pub struct StartStreamParams {
    pub fps: u8,
    pub width: u32,
    pub height: u32,
    pub bitrate_kbps: Option<u32>,
    pub display: Option<usize>,
}

/// Parameters for starting a live PC camera video stream.
#[derive(Debug, Clone)]
pub struct CameraStreamParams {
    pub fps: u8,
    pub width: u32,
    pub height: u32,
    pub bitrate_kbps: Option<u32>,
    pub device: Option<String>,
}

/// Summary returned after stopping a live screen/camera stream on a client.
#[derive(Debug, Clone)]
pub struct StoppedStream {
    pub session_id: u64,
    pub stream_id: Option<u64>,
    pub frames_sent: u64,
}

/// Summary returned after creating a file on a client.
#[derive(Debug, Clone)]
pub struct CreatedFile {
    pub session_id: u64,
    pub path: String,
    pub bytes_written: u64,
}

/// Summary returned after listing directories on a client.
#[derive(Debug, Clone)]
pub struct DirectoryListing {
    pub session_id: u64,
    pub path: String,
    pub recursive: bool,
    pub entries: Vec<DirectoryEntry>,
}

/// Summary returned after launching a file/program on a client.
#[derive(Debug, Clone)]
pub struct LaunchedFile {
    pub session_id: u64,
    pub path: String,
    pub pid: Option<u32>,
    pub launcher: String,
}

/// Core TLS 1.3 command server managing client connections, commands, and incoming screen streams.
pub struct CommandServer {
    listener: TcpListener,
    acceptor: TlsAcceptor,
    registry: Arc<ClientRegistry>,
    streams: Arc<StreamHub>,
    screenshots_dir: PathBuf,
}

impl CommandServer {
    pub async fn bind(
        bind_addr: &str,
        acceptor: TlsAcceptor,
        screenshots_dir: PathBuf,
    ) -> Result<Self> {
        let listener = TcpListener::bind(bind_addr)
            .await
            .with_context(|| format!("failed to bind TCP listener on {bind_addr}"))?;

        Ok(Self {
            listener,
            acceptor,
            registry: Arc::new(ClientRegistry::new()),
            streams: Arc::new(StreamHub::new()),
            screenshots_dir,
        })
    }

    pub fn local_addr(&self) -> Result<SocketAddr> {
        self.listener
            .local_addr()
            .context("failed to read bound socket address")
    }

    pub fn registry(&self) -> Arc<ClientRegistry> {
        Arc::clone(&self.registry)
    }

    pub fn streams(&self) -> Arc<StreamHub> {
        Arc::clone(&self.streams)
    }

    pub fn screenshots_dir(&self) -> &Path {
        &self.screenshots_dir
    }

    /// Run the TCP+TLS accept loop until `shutdown` signals `true`.
    pub async fn run_accept_loop(self, mut shutdown: watch::Receiver<bool>) -> Result<()> {
        let addr = self.local_addr()?;
        info!(%addr, "TLS 1.3 server listening for client connections");

        loop {
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        info!("server accept loop shutting down");
                        break;
                    }
                }
                accept_res = self.listener.accept() => {
                    match accept_res {
                        Ok((stream, peer_addr)) => {
                            let acceptor = self.acceptor.clone();
                            let registry = Arc::clone(&self.registry);
                            let streams = Arc::clone(&self.streams);
                            tokio::spawn(async move {
                                if let Err(err) = handle_connection(stream, peer_addr, acceptor, registry, streams).await {
                                    warn!(%peer_addr, error = %err, "client connection ended with error");
                                }
                            });
                        }
                        Err(err) => {
                            warn!(error = %err, "failed to accept incoming TCP connection");
                        }
                    }
                }
            }
        }

        Ok(())
    }
}

/// Request a `Ping` over the encrypted channel and measure round-trip time.
pub async fn request_ping(
    registry: &ClientRegistry,
    session_id: u64,
    timeout: Duration,
) -> Result<PingReply> {
    let started = Instant::now();
    let outcome = registry
        .send_command(session_id, CommandKind::Ping, timeout)
        .await?;
    let rtt = started.elapsed();

    match outcome.result {
        CommandResult::Pong { timestamp_ms } => Ok(PingReply {
            session_id,
            rtt,
            client_timestamp_ms: timestamp_ms,
        }),
        CommandResult::Error { message } => Err(anyhow!("client #{session_id} error: {message}")),
        other => Err(anyhow!(
            "unexpected response to Ping from client #{session_id}: {other:?}"
        )),
    }
}

/// Request a `Screenshot` over the encrypted channel and save the returned image to disk.
pub async fn request_screenshot(
    registry: &ClientRegistry,
    screenshots_dir: &Path,
    session_id: u64,
    display: Option<usize>,
    timeout: Duration,
) -> Result<SavedScreenshot> {
    let client_info = registry
        .get_info(session_id)
        .await
        .ok_or_else(|| anyhow!("client #{session_id} is not connected"))?;

    let started = Instant::now();
    let outcome = registry
        .send_command(session_id, CommandKind::Screenshot { display }, timeout)
        .await?;
    let elapsed = started.elapsed();

    match outcome.result {
        CommandResult::Screenshot {
            width,
            height,
            format,
            backend,
        } => {
            let size_bytes = outcome.payload.len();
            let path =
                storage::save_screenshot(screenshots_dir, &client_info, &format, &outcome.payload)?;
            Ok(SavedScreenshot {
                session_id,
                path,
                width,
                height,
                format,
                backend,
                size_bytes,
                elapsed,
            })
        }
        CommandResult::Error { message } => Err(anyhow!(
            "client #{session_id} failed to capture screenshot: {message}"
        )),
        other => Err(anyhow!(
            "unexpected response to Screenshot from client #{session_id}: {other:?}"
        )),
    }
}

/// Instruct a client to start continuously streaming real H.264 screen video over TLS.
pub async fn request_start_stream(
    registry: &ClientRegistry,
    session_id: u64,
    params: StartStreamParams,
    timeout: Duration,
) -> Result<StartedStream> {
    let outcome = registry
        .send_command(
            session_id,
            CommandKind::StartStream {
                fps: params.fps,
                width: params.width,
                height: params.height,
                bitrate_kbps: params.bitrate_kbps,
                display: params.display,
            },
            timeout,
        )
        .await?;

    match outcome.result {
        CommandResult::StreamStarted {
            stream_id,
            fps,
            width,
            height,
            codec,
            backend,
        } => Ok(StartedStream {
            session_id,
            stream_id,
            fps,
            width,
            height,
            codec,
            backend,
        }),
        CommandResult::Error { message } => Err(anyhow!(
            "client #{session_id} failed to start stream: {message}"
        )),
        other => Err(anyhow!(
            "unexpected response to StartStream from client #{session_id}: {other:?}"
        )),
    }
}

/// Instruct a client to stop its active screen stream.
pub async fn request_stop_stream(
    registry: &ClientRegistry,
    session_id: u64,
    timeout: Duration,
) -> Result<StoppedStream> {
    let outcome = registry
        .send_command(session_id, CommandKind::StopStream, timeout)
        .await?;

    match outcome.result {
        CommandResult::StreamStopped {
            stream_id,
            frames_sent,
        } => Ok(StoppedStream {
            session_id,
            stream_id,
            frames_sent,
        }),
        CommandResult::Error { message } => Err(anyhow!(
            "client #{session_id} failed to stop stream: {message}"
        )),
        other => Err(anyhow!(
            "unexpected response to StopStream from client #{session_id}: {other:?}"
        )),
    }
}

/// Instruct a client to start continuously streaming real H.264 camera video over TLS.
pub async fn request_start_camera_stream(
    registry: &ClientRegistry,
    session_id: u64,
    params: CameraStreamParams,
    timeout: Duration,
) -> Result<StartedStream> {
    let outcome = registry
        .send_command(
            session_id,
            CommandKind::StartCameraStream {
                fps: params.fps,
                width: params.width,
                height: params.height,
                bitrate_kbps: params.bitrate_kbps,
                device: params.device,
            },
            timeout,
        )
        .await?;

    match outcome.result {
        CommandResult::StreamStarted {
            stream_id,
            fps,
            width,
            height,
            codec,
            backend,
        } => Ok(StartedStream {
            session_id,
            stream_id,
            fps,
            width,
            height,
            codec,
            backend,
        }),
        CommandResult::Error { message } => Err(anyhow!(
            "client #{session_id} failed to start camera stream: {message}"
        )),
        other => Err(anyhow!(
            "unexpected response to StartCameraStream from client #{session_id}: {other:?}"
        )),
    }
}

/// Instruct a client to stop its active camera stream.
pub async fn request_stop_camera_stream(
    registry: &ClientRegistry,
    session_id: u64,
    timeout: Duration,
) -> Result<StoppedStream> {
    let outcome = registry
        .send_command(session_id, CommandKind::StopCameraStream, timeout)
        .await?;

    match outcome.result {
        CommandResult::StreamStopped {
            stream_id,
            frames_sent,
        } => Ok(StoppedStream {
            session_id,
            stream_id,
            frames_sent,
        }),
        CommandResult::Error { message } => Err(anyhow!(
            "client #{session_id} failed to stop camera stream: {message}"
        )),
        other => Err(anyhow!(
            "unexpected response to StopCameraStream from client #{session_id}: {other:?}"
        )),
    }
}

/// Instruct a client to create a file at `path` with optional text content.
pub async fn request_create_file(
    registry: &ClientRegistry,
    session_id: u64,
    path: String,
    content: Option<String>,
    timeout: Duration,
) -> Result<CreatedFile> {
    let outcome = registry
        .send_command(
            session_id,
            CommandKind::CreateFile {
                path,
                content,
            },
            timeout,
        )
        .await?;

    match outcome.result {
        CommandResult::FileCreated {
            path,
            bytes_written,
        } => Ok(CreatedFile {
            session_id,
            path,
            bytes_written,
        }),
        CommandResult::Error { message } => Err(anyhow!(
            "client #{session_id} failed to create file: {message}"
        )),
        other => Err(anyhow!(
            "unexpected response to CreateFile from client #{session_id}: {other:?}"
        )),
    }
}

/// Instruct a client to list directories/entries at `path`.
pub async fn request_list_directories(
    registry: &ClientRegistry,
    session_id: u64,
    path: Option<String>,
    recursive: bool,
    timeout: Duration,
) -> Result<DirectoryListing> {
    let outcome = registry
        .send_command(
            session_id,
            CommandKind::ListDirectories { path, recursive },
            timeout,
        )
        .await?;

    match outcome.result {
        CommandResult::Directories {
            path,
            recursive,
            entries,
        } => Ok(DirectoryListing {
            session_id,
            path,
            recursive,
            entries,
        }),
        CommandResult::Error { message } => Err(anyhow!(
            "client #{session_id} failed to list directories: {message}"
        )),
        other => Err(anyhow!(
            "unexpected response to ListDirectories from client #{session_id}: {other:?}"
        )),
    }
}

/// Instruct a client to launch/execute a file or program at `path`.
pub async fn request_launch_file(
    registry: &ClientRegistry,
    session_id: u64,
    path: String,
    args: Vec<String>,
    timeout: Duration,
) -> Result<LaunchedFile> {
    let outcome = registry
        .send_command(
            session_id,
            CommandKind::LaunchFile { path, args },
            timeout,
        )
        .await?;

    match outcome.result {
        CommandResult::FileLaunched {
            path,
            pid,
            launcher,
        } => Ok(LaunchedFile {
            session_id,
            path,
            pid,
            launcher,
        }),
        CommandResult::Error { message } => Err(anyhow!(
            "client #{session_id} failed to launch file: {message}"
        )),
        other => Err(anyhow!(
            "unexpected response to LaunchFile from client #{session_id}: {other:?}"
        )),
    }
}

/// Perform the TLS 1.3 handshake, register the client, and pump commands/responses/stream frames
/// over the single encrypted TCP stream.
async fn handle_connection(
    stream: TcpStream,
    peer_addr: SocketAddr,
    acceptor: TlsAcceptor,
    registry: Arc<ClientRegistry>,
    streams: Arc<StreamHub>,
) -> Result<()> {
    let _ = stream.set_nodelay(true);

    let tls_stream = tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream))
        .await
        .map_err(|_| anyhow!("TLS handshake timed out"))?
        .context("TLS 1.3 handshake failed")?;

    let negotiated_version = tls_stream.get_ref().1.protocol_version();
    debug!(%peer_addr, ?negotiated_version, "TLS handshake established");

    let (mut reader, mut writer) = tokio::io::split(tls_stream);

    // Expect `Hello` frame from the client immediately after TLS handshake.
    let hello = tokio::time::timeout(HANDSHAKE_TIMEOUT, read_frame(&mut reader))
        .await
        .map_err(|_| anyhow!("timed out waiting for client Hello frame"))?
        .context("failed to read initial Hello frame")?;

    let (client_id, hostname, os, arch) = match hello.header {
        MessageHeader::Hello {
            protocol_version,
            client_id,
            hostname,
            os,
            arch,
        } => {
            if protocol_version != PROTOCOL_VERSION {
                return Err(anyhow!(
                    "unsupported protocol version {protocol_version} (server expects {PROTOCOL_VERSION})"
                ));
            }
            (client_id, hostname, os, arch)
        }
        other => {
            return Err(anyhow!(
                "expected Hello frame as first message, got {other:?}"
            ));
        }
    };

    let (cmd_tx, mut cmd_rx) = mpsc::channel::<Frame>(OUTBOUND_QUEUE_CAPACITY);
    let pending: PendingRequests = Arc::new(Mutex::new(HashMap::new()));

    let info = registry
        .register(
            ClientMetadata {
                client_id,
                hostname,
                os,
                arch,
                peer_addr,
            },
            cmd_tx,
            Arc::clone(&pending),
        )
        .await;

    let session_id = info.session_id;

    let welcome = Frame::new(MessageHeader::Welcome {
        protocol_version: PROTOCOL_VERSION,
        server_version: env!("CARGO_PKG_VERSION").to_string(),
        session_id,
    });
    if let Err(err) = write_frame(&mut writer, &welcome).await {
        registry.unregister(session_id).await;
        return Err(err).context("failed to send Welcome frame");
    }

    info!(
        session_id,
        client_id = %info.client_id,
        hostname = %info.hostname,
        platform = %format!("{}/{}", info.os, info.arch),
        %peer_addr,
        "client connected over TLS 1.3"
    );

    // Writer task forwards queued server commands onto the TLS stream.
    let writer_handle = tokio::spawn(async move {
        while let Some(frame) = cmd_rx.recv().await {
            write_frame(&mut writer, &frame).await?;
        }
        Ok::<(), ProtocolError>(())
    });

    // Reader loop receives command responses and live stream frames on the same TLS stream.
    let read_result: Result<(), ProtocolError> = loop {
        match read_frame(&mut reader).await {
            Ok(frame) => match frame.header {
                MessageHeader::Response { request_id, result } => {
                    if let Some(tx) = pending.lock().await.remove(&request_id) {
                        let _ = tx.send(CommandOutcome {
                            result,
                            payload: frame.payload,
                        });
                    } else {
                        warn!(
                            session_id,
                            request_id, "received response for unknown or expired request"
                        );
                    }
                }
                MessageHeader::StreamFrame {
                    stream_id,
                    sequence,
                    timestamp_ms,
                    width,
                    height,
                    format,
                    backend,
                } => {
                    streams
                        .publish_frame(IncomingStreamFrame {
                            session_id,
                            stream_id,
                            sequence,
                            timestamp_ms,
                            width,
                            height,
                            format,
                            backend,
                            payload: frame.payload,
                            received_at: Instant::now(),
                        })
                        .await;
                }
                MessageHeader::StreamEnded {
                    stream_id,
                    frames_sent,
                    reason,
                } => {
                    info!(
                        session_id,
                        stream_id,
                        frames_sent,
                        %reason,
                        "client screen stream ended"
                    );
                    streams
                        .mark_ended(session_id, stream_id, frames_sent, reason)
                        .await;
                }
                other => {
                    warn!(session_id, header = ?other, "ignoring unexpected client frame");
                }
            },
            Err(ProtocolError::ConnectionClosed) => break Ok(()),
            Err(err) => break Err(err),
        }
    };

    writer_handle.abort();
    streams.client_disconnected(session_id).await;
    registry.unregister(session_id).await;
    info!(session_id, hostname = %info.hostname, %peer_addr, "client disconnected");

    read_result.context("error reading frames from client")
}
