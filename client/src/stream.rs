use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use tokio::io::AsyncReadExt;
use tokio::sync::{mpsc, watch, Mutex};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::protocol::{Frame, MessageHeader};
use crate::video::{VideoConfig, VideoError, VideoSource};

const VIDEO_READ_CHUNK_BYTES: usize = 32 * 1024;

/// Logical capture source that can stream independently and concurrently.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StreamKind {
    Screen,
    Camera,
}

struct ActiveStream {
    stream_id: u64,
    stop_tx: watch::Sender<bool>,
    chunks_sent: Arc<AtomicU64>,
    task: JoinHandle<()>,
}

/// Metadata returned when a real H.264 screen video stream starts successfully.
#[derive(Debug, Clone)]
pub struct StartedVideo {
    pub stream_id: u64,
    pub fps: u8,
    pub width: u32,
    pub height: u32,
    pub codec: String,
    pub backend: String,
}

/// Manages live H.264 screen and camera capture tasks on the client.
#[derive(Default)]
pub struct StreamManager {
    next_stream_id: AtomicU64,
    active: Mutex<HashMap<StreamKind, ActiveStream>>,
}

impl StreamManager {
    pub fn new() -> Self {
        Self {
            next_stream_id: AtomicU64::new(1),
            active: Mutex::new(HashMap::new()),
        }
    }

    /// Start a real continuous screen video stream (stopping any previous screen stream first).
    pub async fn start(
        &self,
        video_source: Arc<dyn VideoSource>,
        stream_tx: mpsc::Sender<Frame>,
        control_tx: mpsc::Sender<Frame>,
        config: VideoConfig,
    ) -> Result<StartedVideo, VideoError> {
        self.start_kind(
            StreamKind::Screen,
            video_source,
            stream_tx,
            control_tx,
            config,
        )
        .await
    }

    /// Start a continuous video stream of `kind`, replacing only a previous stream of the same kind.
    pub async fn start_kind(
        &self,
        kind: StreamKind,
        video_source: Arc<dyn VideoSource>,
        stream_tx: mpsc::Sender<Frame>,
        control_tx: mpsc::Sender<Frame>,
        config: VideoConfig,
    ) -> Result<StartedVideo, VideoError> {
        let _ = self.stop_kind(kind, "replaced by new stream").await;

        let mut session = video_source.start(config).await?;
        let mut stdout = session.take_stdout().ok_or_else(|| {
            VideoError::Failed("video pipeline did not provide stdout stream".to_string())
        })?;

        let stream_id = self.next_stream_id.fetch_add(1, Ordering::Relaxed);
        let codec = session.codec.clone();
        let raw_backend = session.backend.clone();
        let backend = match kind {
            StreamKind::Camera if !raw_backend.starts_with("camera") => {
                format!("camera-{raw_backend}")
            }
            _ => raw_backend,
        };
        let eff_cfg = session.config;

        let (stop_tx, mut stop_rx) = watch::channel(false);
        let chunks_sent = Arc::new(AtomicU64::new(0));
        let chunks_counter = Arc::clone(&chunks_sent);

        info!(
            stream_id,
            ?kind,
            fps = eff_cfg.fps,
            width = eff_cfg.width,
            height = eff_cfg.height,
            bitrate_kbps = eff_cfg.bitrate_kbps,
            codec = %codec,
            backend = %backend,
            "started live H.264 video stream"
        );

        let task_codec = codec.clone();
        let task_backend = backend.clone();
        let task = tokio::spawn(async move {
            let mut buf = vec![0u8; VIDEO_READ_CHUNK_BYTES];

            let end_reason = loop {
                tokio::select! {
                    changed = stop_rx.changed() => {
                        if changed.is_err() || *stop_rx.borrow() {
                            break "stopped by request".to_string();
                        }
                    }
                    read_res = stdout.read(&mut buf) => {
                        match read_res {
                            Ok(0) => {
                                break "video capture source ended".to_string();
                            }
                            Ok(n) => {
                                let seq = chunks_counter.fetch_add(1, Ordering::Relaxed) + 1;
                                let frame = Frame::with_payload(
                                    MessageHeader::StreamFrame {
                                        stream_id,
                                        sequence: seq,
                                        timestamp_ms: Utc::now().timestamp_millis(),
                                        width: eff_cfg.width,
                                        height: eff_cfg.height,
                                        format: task_codec.clone(),
                                        backend: task_backend.clone(),
                                    },
                                    buf[..n].to_vec(),
                                );

                                if stream_tx.send(frame).await.is_err() {
                                    break "connection closed".to_string();
                                }
                            }
                            Err(err) => {
                                warn!(stream_id, ?kind, error = %err, "error reading H.264 video stream");
                                break format!("video read error: {err}");
                            }
                        }
                    }
                }
            };

            session.stop().await;

            let total_chunks = chunks_counter.load(Ordering::Relaxed);
            info!(
                stream_id,
                ?kind,
                total_chunks,
                reason = %end_reason,
                "live H.264 video stream stopped"
            );

            let ended = Frame::new(MessageHeader::StreamEnded {
                stream_id,
                frames_sent: total_chunks,
                reason: end_reason,
            });
            let _ = control_tx.send(ended).await;
        });

        self.active.lock().await.insert(
            kind,
            ActiveStream {
                stream_id,
                stop_tx,
                chunks_sent,
                task,
            },
        );

        Ok(StartedVideo {
            stream_id,
            fps: eff_cfg.fps,
            width: eff_cfg.width,
            height: eff_cfg.height,
            codec,
            backend,
        })
    }

    /// Stop the active screen stream (if any) and wait cleanly for teardown.
    pub async fn stop(&self, reason: &str) -> (Option<u64>, u64) {
        self.stop_kind(StreamKind::Screen, reason).await
    }

    /// Stop the active stream of a specific `kind` (if any) and wait cleanly for teardown.
    pub async fn stop_kind(&self, kind: StreamKind, reason: &str) -> (Option<u64>, u64) {
        let active = self.active.lock().await.remove(&kind);
        self.finish_stop(active, reason).await
    }

    /// Stop all active streams (screen + camera) on session shutdown.
    pub async fn stop_all(&self, reason: &str) -> (Option<u64>, u64) {
        let active: Vec<ActiveStream> = {
            let mut guard = self.active.lock().await;
            guard.drain().map(|(_, stream)| stream).collect()
        };
        let mut last = (None, 0);
        for stream in active {
            let res = self.finish_stop(Some(stream), reason).await;
            if res.0.is_some() {
                last = res;
            }
        }
        last
    }

    async fn finish_stop(
        &self,
        active: Option<ActiveStream>,
        reason: &str,
    ) -> (Option<u64>, u64) {
        let Some(stream) = active else {
            return (None, 0);
        };

        debug!(
            stream_id = stream.stream_id,
            reason, "stopping active video stream"
        );
        let _ = stream.stop_tx.send(true);
        let mut handle = stream.task;
        if tokio::time::timeout(Duration::from_secs(3), &mut handle)
            .await
            .is_err()
        {
            handle.abort();
        }
        let sent = stream.chunks_sent.load(Ordering::Relaxed);
        (Some(stream.stream_id), sent)
    }
}
