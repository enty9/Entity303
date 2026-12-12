use std::sync::Arc;

use chrono::Utc;
use tracing::{debug, warn};

use crate::protocol::{CommandKind, CommandResult};
use crate::screenshot::ScreenCapturer;

/// Dispatches incoming server commands to concrete client handlers.
pub struct CommandExecutor {
    capturer: Arc<dyn ScreenCapturer>,
}

impl CommandExecutor {
    pub fn new(capturer: Arc<dyn ScreenCapturer>) -> Self {
        Self { capturer }
    }

    /// Execute a command received from the server and return the structured response header
    /// together with an optional binary payload (e.g., raw PNG screenshot bytes).
    pub async fn execute(&self, command: CommandKind) -> (CommandResult, Vec<u8>) {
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
            CommandKind::Screenshot { display: display_idx } => {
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
        }
    }
}
