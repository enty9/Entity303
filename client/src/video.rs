use std::future::Future;
use std::pin::Pin;
use std::process::Stdio;
use std::sync::Arc;

use thiserror::Error;
use tokio::process::{Child, ChildStdout, Command};
use tokio::sync::Mutex;
use tracing::{debug, info};

/// Normalized parameters for a live H.264 screen video stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VideoConfig {
    pub fps: u8,
    pub width: u32,
    pub height: u32,
    pub bitrate_kbps: u32,
    pub display: Option<usize>,
}

impl VideoConfig {
    /// Normalize resolution to even H.264-compatible dimensions (>= 64x64) and compute a sensible
    /// default bitrate when none is provided.
    pub fn normalized(
        fps: u8,
        width: u32,
        height: u32,
        bitrate_kbps: Option<u32>,
        display: Option<usize>,
    ) -> Self {
        let fps = fps.clamp(1, 60);
        let width = (width.clamp(64, 3840) / 2) * 2;
        let height = (height.clamp(64, 2160) / 2) * 2;

        let auto_bitrate = ((u64::from(width) * u64::from(height) * u64::from(fps)) / 4000)
            .clamp(350, 8000) as u32;
        let bitrate_kbps = bitrate_kbps.unwrap_or(auto_bitrate).clamp(150, 20_000);

        Self {
            fps,
            width,
            height,
            bitrate_kbps,
            display,
        }
    }
}

/// Errors produced when starting or running a live video capture pipeline.
#[derive(Debug, Error)]
pub enum VideoError {
    #[error("video capture failed: {0}")]
    Failed(String),

    #[error("I/O error starting video pipeline: {0}")]
    Io(#[from] std::io::Error),
}

type PortalCloseFn = Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send>;

/// Running real-time H.264 video capture session emitting Annex-B H.264 bytes on `stdout`.
pub struct VideoSession {
    pub codec: String,
    pub backend: String,
    pub config: VideoConfig,
    child: Child,
    stdout: Option<ChildStdout>,
    portal_cleanup: Option<PortalCloseFn>,
}

impl VideoSession {
    pub fn take_stdout(&mut self) -> Option<ChildStdout> {
        self.stdout.take()
    }

    /// Terminate the encoder child process and close any active Wayland ScreenCast portal session.
    pub async fn stop(mut self) {
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
        if let Some(cleanup) = self.portal_cleanup.take() {
            cleanup().await;
        }
    }
}

impl Drop for VideoSession {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

/// Trait abstracting real OS video capture vs synthetic H.264 test video (`--mock-screen`).
pub trait VideoSource: Send + Sync {
    fn start(
        &self,
        config: VideoConfig,
    ) -> Pin<Box<dyn Future<Output = Result<VideoSession, VideoError>> + Send + '_>>;
}

/// Real operating-system live screen video capture producing continuous H.264 Annex-B streams:
/// - **Linux (Wayland)**: XDG Desktop Portal `ScreenCast` (`ashpd`) -> PipeWire -> GStreamer (`pipewiresrc ! openh264enc`).
/// - **Linux (X11)**: FFmpeg `x11grab` -> `libx264` (`ultrafast`, `zerolatency`).
/// - **Windows**: FFmpeg `gdigrab` -> `libx264`.
/// - **macOS**: FFmpeg `avfoundation` -> `libx264`.
#[derive(Default)]
pub struct SystemVideoSource {
    #[cfg(target_os = "linux")]
    wayland_restore_token: Arc<Mutex<Option<String>>>,
}

impl SystemVideoSource {
    pub fn new() -> Self {
        Self::default()
    }
}

impl VideoSource for SystemVideoSource {
    fn start(
        &self,
        config: VideoConfig,
    ) -> Pin<Box<dyn Future<Output = Result<VideoSession, VideoError>> + Send + '_>> {
        #[cfg(target_os = "linux")]
        {
            let token_slot = Arc::clone(&self.wayland_restore_token);
            Box::pin(async move { start_linux_video(config, token_slot).await })
        }
        #[cfg(target_os = "windows")]
        {
            Box::pin(async move { start_windows_video(config).await })
        }
        #[cfg(target_os = "macos")]
        {
            Box::pin(async move { start_macos_video(config).await })
        }
        #[cfg(not(any(target_os = "linux", target_os = "windows", target_os = "macos")))]
        {
            Box::pin(async move {
                Err(VideoError::Failed(
                    "live screen video capture is not implemented for this OS".to_string(),
                ))
            })
        }
    }
}

/// Real live H.264 video source using FFmpeg `lavfi testsrc2` (for `--mock-screen` and E2E tests).
#[derive(Debug, Default)]
pub struct MockVideoSource;

impl VideoSource for MockVideoSource {
    fn start(
        &self,
        config: VideoConfig,
    ) -> Pin<Box<dyn Future<Output = Result<VideoSession, VideoError>> + Send + '_>> {
        Box::pin(async move { start_mock_h264_video(config).await })
    }
}

async fn start_mock_h264_video(config: VideoConfig) -> Result<VideoSession, VideoError> {
    let input = format!(
        "testsrc2=size={}x{}:rate={}",
        config.width, config.height, config.fps
    );
    let mut cmd = Command::new("ffmpeg");
    cmd.args([
        "-hide_banner",
        "-loglevel",
        "error",
        "-re",
        "-f",
        "lavfi",
        "-i",
        &input,
        "-pix_fmt",
        "yuv420p",
        "-c:v",
        "libx264",
        "-preset",
        "ultrafast",
        "-tune",
        "zerolatency",
        "-b:v",
        &format!("{}k", config.bitrate_kbps),
        "-g",
        &config.fps.to_string(),
        "-keyint_min",
        &config.fps.to_string(),
        "-sc_threshold",
        "0",
        "-flush_packets",
        "1",
        "-f",
        "h264",
        "pipe:1",
    ])
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::inherit())
    .kill_on_drop(true);

    let mut child = cmd.spawn().map_err(|e| {
        VideoError::Failed(format!(
            "failed to spawn ffmpeg for mock H.264 video (is ffmpeg installed?): {e}"
        ))
    })?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| VideoError::Failed("ffmpeg stdout was not captured".to_string()))?;

    Ok(VideoSession {
        codec: "h264".to_string(),
        backend: "lavfi-x264".to_string(),
        config,
        child,
        stdout: Some(stdout),
        portal_cleanup: None,
    })
}

// ============================================================================
// Linux video backends: Wayland (XDG ScreenCast + PipeWire + GStreamer H.264) & X11 (FFmpeg x11grab)
// ============================================================================
#[cfg(target_os = "linux")]
async fn start_linux_video(
    config: VideoConfig,
    restore_token: Arc<Mutex<Option<String>>>,
) -> Result<VideoSession, VideoError> {
    use std::env;

    let is_wayland = env::var_os("WAYLAND_DISPLAY").is_some()
        || env::var("XDG_SESSION_TYPE")
            .map(|v| v.eq_ignore_ascii_case("wayland"))
            .unwrap_or(false);
    let has_x11 = env::var_os("DISPLAY").is_some();

    let mut errors = Vec::new();

    if is_wayland {
        match start_linux_wayland_pipewire(config, restore_token).await {
            Ok(session) => return Ok(session),
            Err(err) => errors.push(format!("wayland-pipewire: {err}")),
        }
    }

    if has_x11 {
        match start_linux_x11_ffmpeg(config).await {
            Ok(session) => return Ok(session),
            Err(err) => errors.push(format!("x11grab-x264: {err}")),
        }
    }

    if errors.is_empty() {
        return Err(VideoError::Failed(
            "no active Wayland or X11 display detected (pass --mock-screen for headless testing)"
                .to_string(),
        ));
    }

    Err(VideoError::Failed(format!(
        "all Linux video capture backends failed ({})",
        errors.join("; ")
    )))
}

#[cfg(target_os = "linux")]
async fn start_linux_wayland_pipewire(
    config: VideoConfig,
    restore_token_slot: Arc<Mutex<Option<String>>>,
) -> Result<VideoSession, VideoError> {
    use std::os::fd::AsRawFd;

    use ashpd::desktop::screencast::{CursorMode, Screencast, SelectSourcesOptions, SourceType};
    use ashpd::desktop::PersistMode;

    info!(
        width = config.width,
        height = config.height,
        fps = config.fps,
        "opening XDG Desktop Portal ScreenCast session for PipeWire video"
    );

    let proxy = Screencast::new()
        .await
        .map_err(|e| VideoError::Failed(format!("failed to connect to ScreenCast portal: {e}")))?;

    let portal_session = proxy
        .create_session(Default::default())
        .await
        .map_err(|e| VideoError::Failed(format!("ScreenCast create_session failed: {e}")))?;

    let saved_token = restore_token_slot.lock().await.clone();
    let options = SelectSourcesOptions::default()
        .set_cursor_mode(CursorMode::Embedded)
        .set_sources(SourceType::Monitor | SourceType::Window)
        .set_multiple(false)
        .set_persist_mode(PersistMode::ExplicitlyRevoked)
        .set_restore_token(saved_token.as_deref());

    proxy
        .select_sources(&portal_session, options)
        .await
        .map_err(|e| VideoError::Failed(format!("ScreenCast select_sources failed: {e}")))?;

    let response = proxy
        .start(&portal_session, None, Default::default())
        .await
        .map_err(|e| VideoError::Failed(format!("ScreenCast start failed: {e}")))?
        .response()
        .map_err(|e| {
            VideoError::Failed(format!(
                "ScreenCast request cancelled or rejected by portal: {e}"
            ))
        })?;

    if let Some(new_token) = response.restore_token() {
        *restore_token_slot.lock().await = Some(new_token.to_string());
    }

    let pw_stream = response.streams().first().ok_or_else(|| {
        VideoError::Failed("ScreenCast portal returned no PipeWire streams".to_string())
    })?;
    let node_id = pw_stream.pipe_wire_node_id();
    let pw_fd = proxy
        .open_pipe_wire_remote(&portal_session, Default::default())
        .await
        .map_err(|e| VideoError::Failed(format!("open_pipe_wire_remote failed: {e}")))?;

    debug!(
        node_id,
        source_size = ?pw_stream.size(),
        "acquired PipeWire video stream from compositor"
    );

    let raw_fd = pw_fd.as_raw_fd();
    let bitrate_bps = config.bitrate_kbps * 1000;
    let caps = format!(
        "video/x-raw,format=I420,width={},height={},pixel-aspect-ratio=1/1,framerate={}/1",
        config.width, config.height, config.fps
    );

    let mut cmd = Command::new("gst-launch-1.0");
    cmd.args([
        "-q",
        "pipewiresrc",
        "fd=3",
        &format!("path={node_id}"),
        "do-timestamp=true",
        "keepalive-time=1000",
        "!",
        "videoconvert",
        "!",
        "videoscale",
        "add-borders=true",
        "!",
        "videorate",
        "!",
        &caps,
        "!",
        "openh264enc",
        "complexity=low",
        "rate-control=bitrate",
        &format!("bitrate={bitrate_bps}"),
        &format!("gop-size={}", config.fps),
        "!",
        "h264parse",
        "config-interval=1",
        "!",
        "video/x-h264,stream-format=byte-stream,alignment=au",
        "!",
        "fdsink",
        "fd=1",
    ])
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::inherit())
    .kill_on_drop(true);

    // Expose the PipeWire remote fd on fd 3 in the child process (clearing FD_CLOEXEC).
    unsafe {
        cmd.pre_exec(move || {
            if raw_fd == 3 {
                let flags = libc::fcntl(3, libc::F_GETFD);
                if flags < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                if libc::fcntl(3, libc::F_SETFD, flags & !libc::FD_CLOEXEC) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
            } else if libc::dup2(raw_fd, 3) < 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }

    let mut child = cmd.spawn().map_err(|e| {
        VideoError::Failed(format!(
            "failed to spawn gst-launch-1.0 for PipeWire H.264 capture: {e}"
        ))
    })?;
    // Child now owns its duplicated fd 3; drop parent copy after spawn.
    drop(pw_fd);

    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| VideoError::Failed("gst-launch-1.0 stdout was not captured".to_string()))?;

    let portal_cleanup: PortalCloseFn = Box::new(move || {
        Box::pin(async move {
            let _ = portal_session.close().await;
        })
    });

    Ok(VideoSession {
        codec: "h264".to_string(),
        backend: "pipewire-openh264".to_string(),
        config,
        child,
        stdout: Some(stdout),
        portal_cleanup: Some(portal_cleanup),
    })
}

#[cfg(target_os = "linux")]
async fn start_linux_x11_ffmpeg(config: VideoConfig) -> Result<VideoSession, VideoError> {
    let display = std::env::var("DISPLAY").unwrap_or_else(|_| ":0.0".to_string());
    let vf = format!(
        "scale={}:{}:force_original_aspect_ratio=decrease,pad={}:{}:(ow-iw)/2:(oh-ih)/2",
        config.width, config.height, config.width, config.height
    );

    let mut cmd = Command::new("ffmpeg");
    cmd.args([
        "-hide_banner",
        "-loglevel",
        "error",
        "-f",
        "x11grab",
        "-framerate",
        &config.fps.to_string(),
        "-i",
        &display,
        "-vf",
        &vf,
        "-pix_fmt",
        "yuv420p",
        "-c:v",
        "libx264",
        "-preset",
        "ultrafast",
        "-tune",
        "zerolatency",
        "-b:v",
        &format!("{}k", config.bitrate_kbps),
        "-g",
        &config.fps.to_string(),
        "-keyint_min",
        &config.fps.to_string(),
        "-sc_threshold",
        "0",
        "-flush_packets",
        "1",
        "-f",
        "h264",
        "pipe:1",
    ])
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::inherit())
    .kill_on_drop(true);

    let mut child = cmd.spawn().map_err(|e| {
        VideoError::Failed(format!("failed to spawn ffmpeg x11grab H.264 capture: {e}"))
    })?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| VideoError::Failed("ffmpeg stdout was not captured".to_string()))?;

    Ok(VideoSession {
        codec: "h264".to_string(),
        backend: "x11grab-x264".to_string(),
        config,
        child,
        stdout: Some(stdout),
        portal_cleanup: None,
    })
}

#[cfg(target_os = "windows")]
async fn start_windows_video(config: VideoConfig) -> Result<VideoSession, VideoError> {
    let vf = format!(
        "scale={}:{}:force_original_aspect_ratio=decrease,pad={}:{}:(ow-iw)/2:(oh-ih)/2",
        config.width, config.height, config.width, config.height
    );
    let mut cmd = Command::new("ffmpeg");
    cmd.args([
        "-hide_banner",
        "-loglevel",
        "error",
        "-f",
        "gdigrab",
        "-framerate",
        &config.fps.to_string(),
        "-i",
        "desktop",
        "-vf",
        &vf,
        "-pix_fmt",
        "yuv420p",
        "-c:v",
        "libx264",
        "-preset",
        "ultrafast",
        "-tune",
        "zerolatency",
        "-b:v",
        &format!("{}k", config.bitrate_kbps),
        "-g",
        &config.fps.to_string(),
        "-keyint_min",
        &config.fps.to_string(),
        "-sc_threshold",
        "0",
        "-flush_packets",
        "1",
        "-f",
        "h264",
        "pipe:1",
    ])
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::inherit())
    .kill_on_drop(true);

    let mut child = cmd.spawn().map_err(|e| {
        VideoError::Failed(format!("failed to spawn ffmpeg gdigrab H.264 capture: {e}"))
    })?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| VideoError::Failed("ffmpeg stdout was not captured".to_string()))?;

    Ok(VideoSession {
        codec: "h264".to_string(),
        backend: "gdigrab-x264".to_string(),
        config,
        child,
        stdout: Some(stdout),
        portal_cleanup: None,
    })
}

#[cfg(target_os = "macos")]
async fn start_macos_video(config: VideoConfig) -> Result<VideoSession, VideoError> {
    let input = format!("{}:none", config.display.unwrap_or(1));
    let vf = format!(
        "scale={}:{}:force_original_aspect_ratio=decrease,pad={}:{}:(ow-iw)/2:(oh-ih)/2",
        config.width, config.height, config.width, config.height
    );
    let mut cmd = Command::new("ffmpeg");
    cmd.args([
        "-hide_banner",
        "-loglevel",
        "error",
        "-f",
        "avfoundation",
        "-framerate",
        &config.fps.to_string(),
        "-i",
        &input,
        "-vf",
        &vf,
        "-pix_fmt",
        "yuv420p",
        "-c:v",
        "libx264",
        "-preset",
        "ultrafast",
        "-tune",
        "zerolatency",
        "-b:v",
        &format!("{}k", config.bitrate_kbps),
        "-g",
        &config.fps.to_string(),
        "-keyint_min",
        &config.fps.to_string(),
        "-sc_threshold",
        "0",
        "-flush_packets",
        "1",
        "-f",
        "h264",
        "pipe:1",
    ])
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::inherit())
    .kill_on_drop(true);

    let mut child = cmd.spawn().map_err(|e| {
        VideoError::Failed(format!(
            "failed to spawn ffmpeg avfoundation H.264 capture: {e}"
        ))
    })?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| VideoError::Failed("ffmpeg stdout was not captured".to_string()))?;

    Ok(VideoSession {
        codec: "h264".to_string(),
        backend: "avfoundation-x264".to_string(),
        config,
        child,
        stdout: Some(stdout),
        portal_cleanup: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_odd_resolution_to_even_h264_dimensions() {
        let cfg = VideoConfig::normalized(15, 801, 601, None, None);
        assert_eq!(cfg.width, 800);
        assert_eq!(cfg.height, 600);
        assert_eq!(cfg.fps, 15);
        assert!(cfg.bitrate_kbps >= 350);
    }
}
