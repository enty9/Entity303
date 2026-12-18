use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// 4-byte magic prefix marking the start of every framed message on the wire.
pub const FRAME_MAGIC: [u8; 4] = *b"E303";

/// Current wire protocol version.
pub const PROTOCOL_VERSION: u8 = 1;

/// Maximum serialized JSON header size (64 KiB).
pub const MAX_HEADER_SIZE: u32 = 64 * 1024;

/// Maximum raw binary payload size (64 MiB), sufficient for high-res lossless PNG screenshots.
pub const MAX_PAYLOAD_SIZE: u32 = 64 * 1024 * 1024;

/// Wire-level protocol errors.
#[derive(Debug, Error)]
pub enum ProtocolError {
    #[error("connection closed cleanly by peer")]
    ConnectionClosed,

    #[error("invalid frame magic bytes: {0:?}")]
    InvalidMagic([u8; 4]),

    #[error("frame header size {0} exceeds maximum {MAX_HEADER_SIZE}")]
    HeaderTooLarge(u32),

    #[error("frame payload size {0} exceeds maximum {MAX_PAYLOAD_SIZE}")]
    PayloadTooLarge(u32),

    #[error("header serialization/deserialization failed: {0}")]
    Json(#[from] serde_json::Error),

    #[error("I/O error on transport stream: {0}")]
    Io(#[from] std::io::Error),
}

/// Complete framed message transferred over the TLS 1.3 TCP stream.
///
/// Binary layout:
/// ```text
/// [0..4]   magic       = b"E303"
/// [4..8]   header_len  = u32 big-endian
/// [8..12]  payload_len = u32 big-endian
/// [12..]   header      = UTF-8 JSON (`MessageHeader`)
/// [..]     payload     = raw binary bytes (e.g., PNG screenshot)
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub header: MessageHeader,
    pub payload: Vec<u8>,
}

impl Frame {
    pub fn new(header: MessageHeader) -> Self {
        Self {
            header,
            payload: Vec::new(),
        }
    }

    pub fn with_payload(header: MessageHeader, payload: Vec<u8>) -> Self {
        Self { header, payload }
    }
}

/// Control & metadata header serialized as JSON inside every frame.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum MessageHeader {
    /// Sent by client immediately after TLS handshake to register itself.
    Hello {
        protocol_version: u8,
        client_id: String,
        hostname: String,
        os: String,
        arch: String,
    },
    /// Sent by server in reply to `Hello`, confirming registration.
    Welcome {
        protocol_version: u8,
        server_version: String,
        session_id: u64,
    },
    /// Sent by server to instruct the client to execute a command.
    Command {
        request_id: u64,
        command: CommandKind,
    },
    /// Sent by client back to server with command execution outcome.
    /// Binary data (e.g., PNG screenshot) is placed in `Frame::payload`.
    Response {
        request_id: u64,
        result: CommandResult,
    },
    /// Asynchronous video frame pushed by client while screen streaming is active.
    /// Encoded image bytes (JPEG/PNG) are carried in `Frame::payload`.
    StreamFrame {
        stream_id: u64,
        sequence: u64,
        timestamp_ms: i64,
        width: u32,
        height: u32,
        format: String,
        backend: String,
    },
    /// Sent by client when an active screen stream ends.
    StreamEnded {
        stream_id: u64,
        frames_sent: u64,
        reason: String,
    },
}

/// Extensible set of commands the server can dispatch to connected clients.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum CommandKind {
    /// Connectivity & latency check.
    Ping,
    /// Capture a screenshot of the PC display and return PNG bytes in the frame payload.
    Screenshot {
        #[serde(default)]
        display: Option<usize>,
    },
    /// Start continuously capturing and streaming real screen video (H.264) over the TLS channel.
    StartStream {
        /// Target capture rate in frames per second (clamped by client to 1..=60).
        fps: u8,
        /// Target output video width in pixels (rounded to even, >= 64).
        width: u32,
        /// Target output video height in pixels (rounded to even, >= 64).
        height: u32,
        /// Optional target H.264 bitrate in kbps (auto-selected when omitted).
        #[serde(default)]
        bitrate_kbps: Option<u32>,
        /// Optional display/screen index (Linux X11).
        #[serde(default)]
        display: Option<usize>,
    },
    /// Stop the currently active screen video stream on the client.
    StopStream,
    /// Start continuously capturing and streaming PC camera video (H.264) over the TLS channel.
    StartCameraStream {
        /// Target capture rate in frames per second (clamped by client to 1..=60).
        fps: u8,
        /// Target output video width in pixels (rounded to even, >= 64).
        width: u32,
        /// Target output video height in pixels (rounded to even, >= 64).
        height: u32,
        /// Optional target H.264 bitrate in kbps (auto-selected when omitted).
        #[serde(default)]
        bitrate_kbps: Option<u32>,
        /// Optional camera device path/name (platform specific).
        #[serde(default)]
        device: Option<String>,
    },
    /// Stop the currently active camera video stream on the client.
    StopCameraStream,
    /// Create a file at `path` on the client with optional text content.
    CreateFile {
        /// Absolute or relative destination path (directory + file name).
        path: String,
        #[serde(default)]
        content: Option<String>,
    },
    /// List directories (and entries) at `path` on the client.
    ListDirectories {
        #[serde(default)]
        path: Option<String>,
        #[serde(default)]
        recursive: bool,
    },
    /// Launch/execute a file or program at `path` on the client.
    LaunchFile {
        path: String,
        #[serde(default)]
        args: Vec<String>,
    },
}

/// Single filesystem entry returned by `CommandKind::ListDirectories`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DirectoryEntry {
    pub name: String,
    pub path: String,
    pub relative_path: String,
    pub is_dir: bool,
    pub size_bytes: Option<u64>,
}

/// Structured command execution result carried inside `MessageHeader::Response`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum CommandResult {
    /// Reply to `CommandKind::Ping`.
    Pong { timestamp_ms: i64 },
    /// Reply to `CommandKind::Screenshot`; raw image bytes are in `Frame::payload`.
    Screenshot {
        width: u32,
        height: u32,
        format: String,
        backend: String,
    },
    /// Reply to `CommandKind::StartStream`.
    StreamStarted {
        stream_id: u64,
        fps: u8,
        width: u32,
        height: u32,
        codec: String,
        backend: String,
    },
    /// Reply to `CommandKind::StopStream`.
    StreamStopped {
        stream_id: Option<u64>,
        frames_sent: u64,
    },
    /// Reply to `CommandKind::CreateFile`.
    FileCreated { path: String, bytes_written: u64 },
    /// Reply to `CommandKind::ListDirectories`.
    Directories {
        path: String,
        recursive: bool,
        entries: Vec<DirectoryEntry>,
    },
    /// Reply to `CommandKind::LaunchFile`.
    FileLaunched {
        path: String,
        pid: Option<u32>,
        launcher: String,
    },
    /// Error returned if command execution fails on the client.
    Error { message: String },
}

/// Serialize and write a single `Frame` onto an async stream, flushing immediately.
pub async fn write_frame<W>(writer: &mut W, frame: &Frame) -> Result<(), ProtocolError>
where
    W: AsyncWrite + Unpin,
{
    let header_bytes = serde_json::to_vec(&frame.header)?;
    let header_len = u32::try_from(header_bytes.len())
        .map_err(|_| ProtocolError::HeaderTooLarge(u32::MAX))?;
    if header_len > MAX_HEADER_SIZE {
        return Err(ProtocolError::HeaderTooLarge(header_len));
    }

    let payload_len = u32::try_from(frame.payload.len())
        .map_err(|_| ProtocolError::PayloadTooLarge(u32::MAX))?;
    if payload_len > MAX_PAYLOAD_SIZE {
        return Err(ProtocolError::PayloadTooLarge(payload_len));
    }

    let mut prefix = [0u8; 12];
    prefix[0..4].copy_from_slice(&FRAME_MAGIC);
    prefix[4..8].copy_from_slice(&header_len.to_be_bytes());
    prefix[8..12].copy_from_slice(&payload_len.to_be_bytes());

    writer.write_all(&prefix).await?;
    writer.write_all(&header_bytes).await?;
    if !frame.payload.is_empty() {
        writer.write_all(&frame.payload).await?;
    }
    writer.flush().await?;

    Ok(())
}

/// Read and deserialize a single `Frame` from an async stream.
pub async fn read_frame<R>(reader: &mut R) -> Result<Frame, ProtocolError>
where
    R: AsyncRead + Unpin,
{
    let mut prefix = [0u8; 12];
    let first = reader.read(&mut prefix[..1]).await?;
    if first == 0 {
        return Err(ProtocolError::ConnectionClosed);
    }
    reader.read_exact(&mut prefix[1..]).await?;

    let magic: [u8; 4] = prefix[0..4].try_into().expect("4-byte slice");
    if magic != FRAME_MAGIC {
        return Err(ProtocolError::InvalidMagic(magic));
    }

    let header_len = u32::from_be_bytes(prefix[4..8].try_into().expect("4-byte slice"));
    let payload_len = u32::from_be_bytes(prefix[8..12].try_into().expect("4-byte slice"));

    if header_len > MAX_HEADER_SIZE {
        return Err(ProtocolError::HeaderTooLarge(header_len));
    }
    if payload_len > MAX_PAYLOAD_SIZE {
        return Err(ProtocolError::PayloadTooLarge(payload_len));
    }

    let mut header_bytes = vec![0u8; header_len as usize];
    reader.read_exact(&mut header_bytes).await?;

    let mut payload = vec![0u8; payload_len as usize];
    if payload_len > 0 {
        reader.read_exact(&mut payload).await?;
    }

    let header: MessageHeader = serde_json::from_slice(&header_bytes)?;
    Ok(Frame { header, payload })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn roundtrip_command_and_binary_screenshot_response() {
        let (mut tx, mut rx) = tokio::io::duplex(4096);

        let cmd = Frame::new(MessageHeader::Command {
            request_id: 42,
            command: CommandKind::Screenshot { display: Some(0) },
        });
        write_frame(&mut tx, &cmd).await.unwrap();
        let decoded_cmd = read_frame(&mut rx).await.unwrap();
        assert_eq!(decoded_cmd, cmd);

        let fake_png = vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 1, 2, 3, 4];
        let resp = Frame::with_payload(
            MessageHeader::Response {
                request_id: 42,
                result: CommandResult::Screenshot {
                    width: 1920,
                    height: 1080,
                    format: "png".to_string(),
                    backend: "x11rb".to_string(),
                },
            },
            fake_png.clone(),
        );
        write_frame(&mut tx, &resp).await.unwrap();
        let decoded_resp = read_frame(&mut rx).await.unwrap();
        assert_eq!(decoded_resp, resp);
        assert_eq!(decoded_resp.payload, fake_png);
    }

    #[tokio::test]
    async fn detects_clean_eof() {
        let (tx, mut rx) = tokio::io::duplex(64);
        drop(tx);
        let err = read_frame(&mut rx).await.unwrap_err();
        assert!(matches!(err, ProtocolError::ConnectionClosed));
    }

    #[tokio::test]
    async fn rejects_invalid_magic() {
        let (mut tx, mut rx) = tokio::io::duplex(64);
        tx.write_all(b"NOPE\x00\x00\x00\x02\x00\x00\x00\x00{}")
            .await
            .unwrap();
        let err = read_frame(&mut rx).await.unwrap_err();
        assert!(matches!(err, ProtocolError::InvalidMagic([b'N', b'O', b'P', b'E'])));
    }

    #[tokio::test]
    async fn rejects_oversized_payload_header() {
        let (mut tx, mut rx) = tokio::io::duplex(64);
        let mut prefix = [0u8; 12];
        prefix[0..4].copy_from_slice(&FRAME_MAGIC);
        prefix[4..8].copy_from_slice(&2u32.to_be_bytes());
        prefix[8..12].copy_from_slice(&(MAX_PAYLOAD_SIZE + 1).to_be_bytes());
        tx.write_all(&prefix).await.unwrap();

        let err = read_frame(&mut rx).await.unwrap_err();
        assert!(matches!(err, ProtocolError::PayloadTooLarge(_)));
    }

    #[tokio::test]
    async fn roundtrip_stream_commands_and_frames() {
        let (mut tx, mut rx) = tokio::io::duplex(4096);

        let start = Frame::new(MessageHeader::Command {
            request_id: 9,
            command: CommandKind::StartStream {
                fps: 15,
                width: 1280,
                height: 720,
                bitrate_kbps: Some(2000),
                display: None,
            },
        });
        write_frame(&mut tx, &start).await.unwrap();
        assert_eq!(read_frame(&mut rx).await.unwrap(), start);

        let frame = Frame::with_payload(
            MessageHeader::StreamFrame {
                stream_id: 3,
                sequence: 12,
                timestamp_ms: 1_700_000_000_000,
                width: 1280,
                height: 720,
                format: "h264".to_string(),
                backend: "x11grab-x264".to_string(),
            },
            vec![0x00, 0x00, 0x00, 0x01, 0x67, 0x42, 0x00, 0x1E],
        );
        write_frame(&mut tx, &frame).await.unwrap();
        assert_eq!(read_frame(&mut rx).await.unwrap(), frame);

        let ended = Frame::new(MessageHeader::StreamEnded {
            stream_id: 3,
            frames_sent: 12,
            reason: "stopped by server".to_string(),
        });
        write_frame(&mut tx, &ended).await.unwrap();
        assert_eq!(read_frame(&mut rx).await.unwrap(), ended);
    }
}
