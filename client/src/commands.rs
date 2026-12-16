use std::sync::Arc;

use chrono::Utc;
use tokio::sync::mpsc;
use tracing::{debug, warn};

use crate::protocol::{CommandKind, CommandResult, Frame};
use crate::screenshot::ScreenCapturer;
use crate::stream::StreamManager;
use crate::video::{SystemVideoSource, VideoConfig, VideoSource};

/// Dispatches incoming server commands to concrete client handlers.
pub struct CommandExecutor {
    capturer: Arc<dyn ScreenCapturer>,
    video_source: Arc<dyn VideoSource>,
    streams: Arc<StreamManager>,
}

impl CommandExecutor {
    pub fn new(capturer: Arc<dyn ScreenCapturer>) -> Self {
        Self::with_video(capturer, Arc::new(SystemVideoSource::new()))
    }

    pub fn with_video(
        capturer: Arc<dyn ScreenCapturer>,
        video_source: Arc<dyn VideoSource>,
    ) -> Self {
        Self {
            capturer,
            video_source,
            streams: Arc::new(StreamManager::new()),
        }
    }

    /// Stop any running video stream (e.g. when the TLS connection closes or client shuts down).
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
                width,
                height,
                bitrate_kbps,
                display: display_idx,
            } => {
                let config =
                    VideoConfig::normalized(fps, width, height, bitrate_kbps, display_idx);
                match self
                    .streams
                    .start(
                        Arc::clone(&self.video_source),
                        stream_tx.clone(),
                        control_tx.clone(),
                        config,
                    )
                    .await
                {
                    Ok(started) => (
                        CommandResult::StreamStarted {
                            stream_id: started.stream_id,
                            fps: started.fps,
                            width: started.width,
                            height: started.height,
                            codec: started.codec,
                            backend: started.backend,
                        },
                        Vec::new(),
                    ),
                    Err(err) => {
                        warn!(error = %err, "failed to start live video stream");
                        (
                            CommandResult::Error {
                                message: err.to_string(),
                            },
                            Vec::new(),
                        )
                    }
                }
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
