use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command as StdCommand, Stdio};
use std::sync::Arc;

use chrono::Utc;
use tokio::sync::mpsc;
use tracing::{debug, warn};

use crate::protocol::{CommandKind, CommandResult, DirectoryEntry, Frame};
use crate::screenshot::ScreenCapturer;
use crate::stream::{StreamKind, StreamManager};
use crate::video::{
    SystemCameraSource, SystemVideoSource, VideoConfig, VideoSource,
};

const MAX_DIRECTORY_ENTRIES: usize = 5000;
const MAX_DIRECTORY_DEPTH: usize = 64;

/// Dispatches incoming server commands to concrete client handlers.
pub struct CommandExecutor {
    capturer: Arc<dyn ScreenCapturer>,
    video_source: Arc<dyn VideoSource>,
    camera_source: Arc<dyn VideoSource>,
    streams: Arc<StreamManager>,
}

impl CommandExecutor {
    pub fn new(capturer: Arc<dyn ScreenCapturer>) -> Self {
        Self::with_sources(
            capturer,
            Arc::new(SystemVideoSource::new()),
            Arc::new(SystemCameraSource::default()),
        )
    }

    pub fn with_video(
        capturer: Arc<dyn ScreenCapturer>,
        video_source: Arc<dyn VideoSource>,
    ) -> Self {
        Self::with_sources(
            capturer,
            Arc::clone(&video_source),
            video_source,
        )
    }

    pub fn with_sources(
        capturer: Arc<dyn ScreenCapturer>,
        video_source: Arc<dyn VideoSource>,
        camera_source: Arc<dyn VideoSource>,
    ) -> Self {
        Self {
            capturer,
            video_source,
            camera_source,
            streams: Arc::new(StreamManager::new()),
        }
    }

    /// Stop any running video stream (e.g. when the TLS connection closes or client shuts down).
    pub async fn stop_active_streams(&self) {
        let _ = self.streams.stop_all("session closed").await;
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
            CommandKind::StartCameraStream {
                fps,
                width,
                height,
                bitrate_kbps,
                device,
            } => {
                let config = VideoConfig::normalized(fps, width, height, bitrate_kbps, None);
                let source = match device {
                    Some(dev) => Arc::new(SystemCameraSource::new(Some(dev))),
                    None => Arc::clone(&self.camera_source),
                };
                match self
                    .streams
                    .start_kind(
                        StreamKind::Camera,
                        source,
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
                        warn!(error = %err, "failed to start camera video stream");
                        (
                            CommandResult::Error {
                                message: err.to_string(),
                            },
                            Vec::new(),
                        )
                    }
                }
            }
            CommandKind::StopCameraStream => {
                let (stream_id, frames_sent) = self
                    .streams
                    .stop_kind(StreamKind::Camera, "stopped by server")
                    .await;
                (
                    CommandResult::StreamStopped {
                        stream_id,
                        frames_sent,
                    },
                    Vec::new(),
                )
            }
            CommandKind::CreateFile { path, content } => {
                debug!(%path, "executing CreateFile command");
                let result = tokio::task::spawn_blocking(move || create_file_sync(&path, content))
                    .await
                    .unwrap_or_else(|e| Err(format!("create file task failed: {e}")));
                match result {
                    Ok((path, bytes_written)) => (
                        CommandResult::FileCreated {
                            path,
                            bytes_written,
                        },
                        Vec::new(),
                    ),
                    Err(message) => (CommandResult::Error { message }, Vec::new()),
                }
            }
            CommandKind::ListDirectories { path, recursive } => {
                debug!(?path, recursive, "executing ListDirectories command");
                let result = tokio::task::spawn_blocking(move || {
                    list_directories_sync(path, recursive)
                })
                .await
                .unwrap_or_else(|e| Err(format!("directory listing task failed: {e}")));
                match result {
                    Ok((path, entries)) => (
                        CommandResult::Directories {
                            path,
                            recursive,
                            entries,
                        },
                        Vec::new(),
                    ),
                    Err(message) => (CommandResult::Error { message }, Vec::new()),
                }
            }
            CommandKind::LaunchFile { path, args } => {
                debug!(%path, ?args, "executing LaunchFile command");
                let result = tokio::task::spawn_blocking(move || launch_file_sync(&path, &args))
                    .await
                    .unwrap_or_else(|e| Err(format!("launch file task failed: {e}")));
                match result {
                    Ok((path, pid, launcher)) => (
                        CommandResult::FileLaunched {
                            path,
                            pid,
                            launcher,
                        },
                        Vec::new(),
                    ),
                    Err(message) => (CommandResult::Error { message }, Vec::new()),
                }
            }
        }
    }
}

fn home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
}

fn resolve_path(raw: &str) -> PathBuf {
    let trimmed = raw.trim();
    if trimmed == "~" {
        if let Some(home) = home_dir() {
            return home;
        }
    }
    if let Some(rest) = trimmed
        .strip_prefix("~/")
        .or_else(|| trimmed.strip_prefix("~\\"))
    {
        if let Some(home) = home_dir() {
            return home.join(rest);
        }
    }
    PathBuf::from(trimmed)
}

fn create_file_sync(path_raw: &str, content: Option<String>) -> Result<(String, u64), String> {
    if path_raw.trim().is_empty() {
        return Err("file path must not be empty".to_string());
    }
    let path = resolve_path(path_raw);
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent).map_err(|e| {
                format!("failed to create parent directories {}: {e}", parent.display())
            })?;
        }
    }
    let content = content.unwrap_or_default();
    fs::write(&path, content.as_bytes())
        .map_err(|e| format!("failed to write file {}: {e}", path.display()))?;
    let display_path = fs::canonicalize(&path).unwrap_or(path);
    Ok((
        display_path.display().to_string(),
        content.len() as u64,
    ))
}

fn list_directories_sync(
    path_arg: Option<String>,
    recursive: bool,
) -> Result<(String, Vec<DirectoryEntry>), String> {
    let root = match path_arg {
        Some(raw) => resolve_path(&raw),
        None => std::env::current_dir()
            .map_err(|e| format!("failed to determine current directory: {e}"))?,
    };
    let meta = fs::metadata(&root)
        .map_err(|e| format!("cannot access {}: {e}", root.display()))?;
    if !meta.is_dir() {
        return Err(format!("{} is not a directory", root.display()));
    }
    let display_root = fs::canonicalize(&root).unwrap_or_else(|_| root.clone());
    let mut entries = Vec::new();
    walk_entries(&root, "", recursive, 0, &mut entries)
        .map_err(|e| format!("failed to list {}: {e}", root.display()))?;
    Ok((display_root.display().to_string(), entries))
}

fn walk_entries(
    dir: &std::path::Path,
    rel_prefix: &str,
    recursive: bool,
    depth: usize,
    out: &mut Vec<DirectoryEntry>,
) -> std::io::Result<()> {
    if out.len() >= MAX_DIRECTORY_ENTRIES || depth > MAX_DIRECTORY_DEPTH {
        return Ok(());
    }
    let mut items: Vec<(bool, String, fs::DirEntry)> = Vec::new();
    for entry in fs::read_dir(dir)? {
        let Ok(entry) = entry else { continue };
        let name = entry.file_name().to_string_lossy().into_owned();
        let is_dir = entry.file_type().map(|t| t.is_dir()).unwrap_or(false);
        items.push((is_dir, name, entry));
    }
    items.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| a.1.to_lowercase().cmp(&b.1.to_lowercase()))
    });

    let mut subdirs: Vec<(String, PathBuf)> = Vec::new();
    for (is_dir, name, entry) in items {
        if out.len() >= MAX_DIRECTORY_ENTRIES {
            break;
        }
        let rel = if rel_prefix.is_empty() {
            name.clone()
        } else {
            format!("{rel_prefix}/{name}")
        };
        let full = entry.path();
        let size_bytes = if is_dir {
            None
        } else {
            entry.metadata().ok().map(|m| m.len())
        };
        out.push(DirectoryEntry {
            name,
            path: full.to_string_lossy().into_owned(),
            relative_path: rel.clone(),
            is_dir,
            size_bytes,
        });
        if recursive && is_dir {
            subdirs.push((rel, full));
        }
    }

    if recursive {
        for (rel, full) in subdirs {
            let _ = walk_entries(&full, &rel, recursive, depth + 1, out);
        }
    }
    Ok(())
}

fn read_shebang(path: &Path) -> Option<(String, Vec<String>)> {
    let bytes = fs::read(path).ok()?;
    if !bytes.starts_with(b"#!") {
        return None;
    }
    let line_end = bytes.iter().position(|&b| b == b'\n').unwrap_or(bytes.len());
    let line = String::from_utf8_lossy(&bytes[2..line_end]);
    let mut parts = line.split_whitespace();
    let interp = parts.next()?.to_string();
    let args = parts.map(str::to_string).collect();
    Some((interp, args))
}

fn spawn_launcher(mut cmd: StdCommand) -> Result<u32, String> {
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let child = cmd
        .spawn()
        .map_err(|e| format!("failed to launch process: {e}"))?;
    Ok(child.id())
}

#[cfg(unix)]
fn launch_file_sync(path_raw: &str, args: &[String]) -> Result<(String, Option<u32>, String), String> {
    use std::os::unix::fs::PermissionsExt;

    if path_raw.trim().is_empty() {
        return Err("file path must not be empty".to_string());
    }
    let path = resolve_path(path_raw);
    let meta = fs::metadata(&path)
        .map_err(|e| format!("cannot access {}: {e}", path.display()))?;
    let display_path = fs::canonicalize(&path).unwrap_or_else(|_| path.clone());
    let display = display_path.display().to_string();

    let (cmd, launcher) = if meta.is_file() && (meta.permissions().mode() & 0o111 != 0) {
        let mut cmd = StdCommand::new(&display_path);
        cmd.args(args);
        (cmd, "direct".to_string())
    } else if meta.is_file() && !args.is_empty() {
        if let Some((interp, mut interp_args)) = read_shebang(&display_path) {
            let mut cmd = StdCommand::new(interp);
            interp_args.push(display.clone());
            cmd.args(interp_args).args(args);
            (cmd, "shebang".to_string())
        } else {
            return Err(format!(
                "file {} is not executable; make it executable or pass no args to open it",
                path.display()
            ));
        }
    } else if meta.is_file() {
        if let Some((interp, mut interp_args)) = read_shebang(&display_path) {
            let mut cmd = StdCommand::new(interp);
            interp_args.push(display.clone());
            cmd.args(interp_args);
            (cmd, "shebang".to_string())
        } else {
            let mut cmd = StdCommand::new("xdg-open");
            cmd.arg(&display_path);
            (cmd, "xdg-open".to_string())
        }
    } else {
        if !args.is_empty() {
            return Err(format!("{} is a directory, not an executable file", path.display()));
        }
        let mut cmd = StdCommand::new("xdg-open");
        cmd.arg(&display_path);
        (cmd, "xdg-open".to_string())
    };

    let pid = spawn_launcher(cmd)?;
    Ok((display, Some(pid), launcher))
}

#[cfg(windows)]
fn launch_file_sync(path_raw: &str, args: &[String]) -> Result<(String, Option<u32>, String), String> {
    if path_raw.trim().is_empty() {
        return Err("file path must not be empty".to_string());
    }
    let path = resolve_path(path_raw);
    let meta = fs::metadata(&path)
        .map_err(|e| format!("cannot access {}: {e}", path.display()))?;
    if meta.is_dir() && !args.is_empty() {
        return Err(format!("{} is a directory, not an executable file", path.display()));
    }
    let display_path = fs::canonicalize(&path).unwrap_or_else(|_| path.clone());
    let display = display_path.display().to_string();
    let ext = display_path
        .extension()
        .map(|e| e.to_string_lossy().to_ascii_lowercase())
        .unwrap_or_default();

    let cmd = if meta.is_file() && (ext == "exe" || ext == "com") {
        let mut c = StdCommand::new(&display_path);
        c.args(args);
        c
    } else if meta.is_file() && (ext == "bat" || ext == "cmd") {
        let mut c = StdCommand::new("cmd");
        c.arg("/C").arg(&display_path).args(args);
        c
    } else if args.is_empty() {
        let mut c = StdCommand::new("cmd");
        c.arg("/C").arg("start").arg("").arg(&display_path);
        c
    } else {
        return Err(format!("unsupported executable file type: {}", display_path.display()));
    };
    let pid = spawn_launcher(cmd)?;
    let launcher = if ext == "exe" || ext == "com" {
        "direct"
    } else if ext == "bat" || ext == "cmd" {
        "cmd"
    } else {
        "start"
    };
    Ok((display, Some(pid), launcher.to_string()))
}

#[cfg(not(any(unix, windows)))]
fn launch_file_sync(path_raw: &str, args: &[String]) -> Result<(String, Option<u32>, String), String> {
    let _ = args;
    Err(format!("launching files is not supported on this platform ({path_raw})"))
}
