use std::sync::Arc;

use chrono::Utc;
use tokio::sync::mpsc;
use tracing::{debug, warn};

use crate::protocol::{CommandKind, CommandResult, Frame};
use crate::screenshot::ScreenCapturer;
use crate::stream::{StreamManager, StreamParams};

/// Dispatches incoming server commands to concrete client handlers.
pub struct CommandExecutor {
    capturer: Arc<dyn ScreenCapturer>,
    streams: Arc<StreamManager>,
}

impl CommandExecutor {
    pub fn new(capturer: Arc<dyn ScreenCapturer>) -> Self {
        Self {
            capturer,
            streams: Arc::new(StreamManager::new()),
        }
    }

    /// Stop any running stream (e.g. when the TLS connection closes or client shuts down).
    pub async fn stop_active_streams(&self) {
        let _ = self.streams.stop("session closed").await;
    }

    /// Execute a command received from the server and return the structured response header
    /// together with an optional binary payload (e.g., raw PNG screenshot bytes).
    pub async fn execute(
        &self,
        command: CommandKind,
        stream_tx: &mpsc::Sender<Frame>,
        control_tx: &mpsc::Sender<Frame>,
    ) -> (CommandResult, Vec<u8>) {
        match command {
            CommandKind::Ping => {
                debug!("executing Ping command");
                (
                    CommandResult::Pong {
                        timestamp_ms: Utc::now().timestamp_millis(),
                    },
                    Vec::new(),
                )
            }
            CommandKind::Screenshot {
                display: display_idx,
            } => {
                debug!(?display_idx, "executing Screenshot command");
                match self.capturer.capture(display_idx).await {
                    Ok(shot) => (
                        CommandResult::Screenshot {
                            width: shot.width,
                            height: shot.height,
                            format: shot.format,
                            backend: shot.backend,
                        },
                        shot.png_bytes,
                    ),
                    Err(err) => {
                        warn!(error = %err, "screenshot capture failed");
                        (
                            CommandResult::Error {
                                message: err.to_string(),
                            },
                            Vec::new(),
                        )
                    }
                }
            }
            CommandKind::StartStream {
                fps,
                max_width,
                quality,
                display,
            } => {
                let (stream_id, effective_fps, effective_width) = self
                    .streams
                    .start(
                        Arc::clone(&self.capturer),
                        stream_tx.clone(),
                        control_tx.clone(),
                        StreamParams {
                            fps,
                            max_width,
                            quality,
                            display,
                        },
                    )
                    .await;
                (
                    CommandResult::StreamStarted {
                        stream_id,
                        fps: effective_fps,
                        max_width: effective_width,
                    },
                    Vec::new(),
                )
            }
            CommandKind::StopStream => {
                let (stream_id, frames_sent) = self.streams.stop("stopped by server").await;
                (
                    CommandResult::StreamStopped {
                        stream_id,
                        frames_sent,
                    },
                    Vec::new(),
                )
            }
        }
    }
}
