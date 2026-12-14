use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, watch, Mutex};
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;
use tracing::{debug, info, warn};

use crate::protocol::{Frame, MessageHeader};
use crate::screenshot::{encode_stream_jpeg, ScreenCapturer};

const MAX_CONSECUTIVE_ERRORS: u32 = 5;

struct ActiveStream {
    stream_id: u64,
    stop_tx: watch::Sender<bool>,
    frames_sent: Arc<AtomicU64>,
    task: JoinHandle<()>,
}

/// Manages live screen streaming tasks on the client, ensuring clean cancellation and bounded
/// memory usage via frame-dropping backpressure.
#[derive(Default)]
pub struct StreamManager {
    next_stream_id: AtomicU64,
    active: Mutex<Option<ActiveStream>>,
}

/// Parameters controlling a live screen capture stream.
#[derive(Debug, Clone, Copy)]
pub struct StreamParams {
    pub fps: u8,
    pub max_width: Option<u32>,
    pub quality: Option<u8>,
    pub display: Option<usize>,
}

impl StreamManager {
    pub fn new() -> Self {
        Self {
            next_stream_id: AtomicU64::new(1),
            active: Mutex::new(None),
        }
    }

    /// Start a new screen stream (stopping any previous active stream first).
    pub async fn start(
        &self,
        capturer: Arc<dyn ScreenCapturer>,
        stream_tx: mpsc::Sender<Frame>,
        control_tx: mpsc::Sender<Frame>,
        params: StreamParams,
    ) -> (u64, u8, Option<u32>) {
        // Ensure at most one stream runs per client connection.
        let _ = self.stop("replaced by new stream").await;

        let stream_id = self.next_stream_id.fetch_add(1, Ordering::Relaxed);
        let fps = params.fps.clamp(1, 30);
        let quality = params.quality.unwrap_or(70).clamp(10, 95);
        let max_width = params.max_width.map(|w| w.max(64));
        let display_idx = params.display;

        let (stop_tx, mut stop_rx) = watch::channel(false);
        let frames_sent = Arc::new(AtomicU64::new(0));
        let frames_counter = Arc::clone(&frames_sent);

        info!(
            stream_id,
            fps,
            ?max_width,
            quality,
            ?display_idx,
            "starting live screen stream"
        );

        let task = tokio::spawn(async move {
            let interval_ms = (1000 / u64::from(fps)).max(33);
            let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms));
            ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

            let mut consecutive_errors: u32 = 0;

            let end_reason = loop {
                tokio::select! {
                    changed = stop_rx.changed() => {
                        if changed.is_err() || *stop_rx.borrow() {
                            break "stopped by request".to_string();
                        }
                    }
                    _ = ticker.tick() => {
                        if *stop_rx.borrow() || stream_tx.is_closed() {
                            break "connection closed".to_string();
                        }

                        match capturer.capture(display_idx).await {
                            Ok(shot) => {
                                consecutive_errors = 0;
                                let backend = shot.backend;
                                let raw_bytes = shot.png_bytes;

                                let encoded = tokio::task::spawn_blocking(move || {
                                    encode_stream_jpeg(&raw_bytes, max_width, quality)
                                })
                                .await;

                                match encoded {
                                    Ok(Ok((width, height, jpeg_bytes))) => {
                                        let seq = frames_counter.fetch_add(1, Ordering::Relaxed) + 1;
                                        let frame = Frame::with_payload(
                                            MessageHeader::StreamFrame {
                                                stream_id,
                                                sequence: seq,
                                                timestamp_ms: Utc::now().timestamp_millis(),
                                                width,
                                                height,
                                                format: "jpeg".to_string(),
                                                backend,
                                            },
                                            jpeg_bytes,
                                        );

                                        match stream_tx.try_send(frame) {
                                            Ok(()) => {}
                                            Err(TrySendError::Full(_)) => {
                                                debug!(
                                                    stream_id,
                                                    seq,
                                                    "dropping stream frame due to network backpressure"
                                                );
                                            }
                                            Err(TrySendError::Closed(_)) => {
                                                break "connection closed".to_string();
                                            }
                                        }
                                    }
                                    Ok(Err(err)) => {
                                        warn!(stream_id, error = %err, "failed to encode stream frame");
                                    }
                                    Err(err) => {
                                        warn!(stream_id, error = %err, "stream encode task panicked");
                                    }
                                }
                            }
                            Err(err) => {
                                consecutive_errors += 1;
                                warn!(
                                    stream_id,
                                    consecutive_errors,
                                    error = %err,
                                    "stream screen capture error"
                                );
                                if consecutive_errors >= MAX_CONSECUTIVE_ERRORS {
                                    break format!("capture failed: {err}");
                                }
                            }
                        }
                    }
                }
            };

            let total_frames = frames_counter.load(Ordering::Relaxed);
            info!(
                stream_id,
                total_frames,
                reason = %end_reason,
                "live screen stream stopped"
            );

            let ended = Frame::new(MessageHeader::StreamEnded {
                stream_id,
                frames_sent: total_frames,
                reason: end_reason,
            });
            let _ = control_tx.send(ended).await;
        });

        *self.active.lock().await = Some(ActiveStream {
            stream_id,
            stop_tx,
            frames_sent,
            task,
        });

        (stream_id, fps, max_width)
    }

    /// Stop the currently active screen stream (if any) and wait briefly for clean exit.
    pub async fn stop(&self, reason: &str) -> (Option<u64>, u64) {
        let active = self.active.lock().await.take();
        let Some(stream) = active else {
            return (None, 0);
        };

        debug!(stream_id = stream.stream_id, reason, "stopping active stream");
        let _ = stream.stop_tx.send(true);
        let mut handle = stream.task;
        if tokio::time::timeout(Duration::from_secs(2), &mut handle)
            .await
            .is_err()
        {
            handle.abort();
        }
        let sent = stream.frames_sent.load(Ordering::Relaxed);
        (Some(stream.stream_id), sent)
    }
}
