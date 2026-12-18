use std::future::Future;
use std::pin::Pin;
use std::process::Stdio;

use thiserror::Error;
use tokio::process::{Child, ChildStdout, Command};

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

/// Running real-time H.264 video capture session emitting Annex-B H.264 bytes on `stdout`.
pub struct VideoSession {
    pub codec: String,
    pub backend: String,
    pub config: VideoConfig,
    child: Child,
    stdout: Option<ChildStdout>,
}

impl VideoSession {
    pub fn take_stdout(&mut self) -> Option<ChildStdout> {
        self.stdout.take()
    }

    /// Terminate the encoder child process cleanly.
    pub async fn stop(mut self) {
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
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
/// - **Linux (X11)**: FFmpeg `x11grab` -> `libx264` (`ultrafast`, `zerolatency`).
/// - **Windows**: FFmpeg `gdigrab` -> `libx264` (`ultrafast`, `zerolatency`).
#[derive(Debug, Default)]
pub struct SystemVideoSource;

impl SystemVideoSource {
    pub fn new() -> Self {
        Self
    }
}

impl VideoSource for SystemVideoSource {
    fn start(
        &self,
        config: VideoConfig,
    ) -> Pin<Box<dyn Future<Output = Result<VideoSession, VideoError>> + Send + '_>> {
        #[cfg(target_os = "linux")]
        {
            Box::pin(async move { start_linux_x11_ffmpeg(config).await })
        }
        #[cfg(target_os = "windows")]
        {
            Box::pin(async move { start_windows_video(config).await })
        }
        #[cfg(not(any(target_os = "linux", target_os = "windows")))]
        {
            let _ = config;
            Box::pin(async move {
                Err(VideoError::Failed(
                    "live screen video capture is only supported on Linux X11 and Windows"
                        .to_string(),
                ))
            })
        }
    }
}

/// Real operating-system webcam capture producing continuous H.264 Annex-B streams:
/// - **Linux**: FFmpeg `v4l2` device (default `/dev/video0`) -> `libx264`.
/// - **Windows**: FFmpeg `dshow` device -> `libx264`.
#[derive(Debug, Default)]
pub struct SystemCameraSource {
    device: Option<String>,
}

impl SystemCameraSource {
    pub fn new(device: Option<String>) -> Self {
        Self { device }
    }
}

impl VideoSource for SystemCameraSource {
    fn start(
        &self,
        config: VideoConfig,
    ) -> Pin<Box<dyn Future<Output = Result<VideoSession, VideoError>> + Send + '_>> {
        let device = self.device.clone();
        #[cfg(target_os = "linux")]
        {
            Box::pin(async move { start_linux_camera_ffmpeg(config, device).await })
        }
        #[cfg(target_os = "windows")]
        {
            Box::pin(async move { start_windows_camera_ffmpeg(config, device).await })
        }
        #[cfg(not(any(target_os = "linux", target_os = "windows")))]
        {
            let _ = (config, device);
            Box::pin(async move {
                Err(VideoError::Failed(
                    "camera video capture is only supported on Linux and Windows".to_string(),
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
    })
}

// ============================================================================
// Linux camera backend: FFmpeg v4l2 -> libx264
// ============================================================================
#[cfg(target_os = "linux")]
fn detect_linux_camera_device() -> String {
    let mut candidates: Vec<(u8, u32, String)> = Vec::new();
    if let Ok(entries) = std::fs::read_dir("/dev") {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            let Some(num) = name.strip_prefix("video").and_then(|n| n.parse::<u32>().ok())
            else {
                continue;
            };
            let index_path = format!("/sys/class/video4linux/{name}/index");
            let index = std::fs::read_to_string(index_path)
                .ok()
                .and_then(|s| s.trim().parse::<u32>().ok())
                .unwrap_or(0);
            let priority = if index == 0 { 0 } else { 1 };
            candidates.push((priority, num, format!("/dev/{name}")));
        }
    }
    candidates.sort_by_key(|(priority, num, _)| (*priority, *num));
    candidates
        .into_iter()
        .next()
        .map(|(_, _, path)| path)
        .unwrap_or_else(|| "/dev/video0".to_string())
}

#[cfg(target_os = "linux")]
async fn start_linux_camera_ffmpeg(
    config: VideoConfig,
    device: Option<String>,
) -> Result<VideoSession, VideoError> {
    let device = match device {
        Some(d) if d.chars().all(|c| c.is_ascii_digit()) => format!("/dev/video{d}"),
        Some(d) => d,
        None => detect_linux_camera_device(),
    };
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
        "v4l2",
        "-framerate",
        &config.fps.to_string(),
        "-i",
        &device,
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
        VideoError::Failed(format!("failed to spawn ffmpeg v4l2 camera capture: {e}"))
    })?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| VideoError::Failed("ffmpeg stdout was not captured".to_string()))?;

    Ok(VideoSession {
        codec: "h264".to_string(),
        backend: "camera-v4l2-x264".to_string(),
        config,
        child,
        stdout: Some(stdout),
    })
}

// ============================================================================
// Windows camera backend: FFmpeg dshow -> libx264
// ============================================================================
#[cfg(target_os = "windows")]
async fn detect_windows_camera_device() -> Option<String> {
    let output = Command::new("ffmpeg")
        .args([
            "-hide_banner",
            "-list_devices",
            "true",
            "-f",
            "dshow",
            "-i",
            "dummy",
        ])
        .output()
        .await
        .ok()?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    for line in stderr.lines() {
        if !line.contains("(video)") {
            continue;
        }
        let start = line.find('"')?;
        let rest = &line[start + 1..];
        let end = rest.find('"')?;
        return Some(format!("video={}", &rest[..end]));
    }
    None
}

#[cfg(target_os = "windows")]
async fn start_windows_camera_ffmpeg(
    config: VideoConfig,
    device: Option<String>,
) -> Result<VideoSession, VideoError> {
    let device = match device {
        Some(d) => d,
        None => detect_windows_camera_device()
            .await
            .unwrap_or_else(|| "0".to_string()),
    };
    let input = if device.starts_with("video=") {
        device
    } else {
        format!("video={device}")
    };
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
        "dshow",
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
        VideoError::Failed(format!("failed to spawn ffmpeg dshow camera capture: {e}"))
    })?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| VideoError::Failed("ffmpeg stdout was not captured".to_string()))?;

    Ok(VideoSession {
        codec: "h264".to_string(),
        backend: "camera-dshow-x264".to_string(),
        config,
        child,
        stdout: Some(stdout),
    })
}

// ============================================================================
// Linux X11 backend: FFmpeg x11grab -> libx264
// ============================================================================
#[cfg(target_os = "linux")]
async fn start_linux_x11_ffmpeg(config: VideoConfig) -> Result<VideoSession, VideoError> {
    let base_display = std::env::var("DISPLAY").map_err(|_| {
        VideoError::Failed(
            "X11 DISPLAY is not set (only Linux X11 and Windows are supported; pass --mock-screen for headless testing)"
                .to_string(),
        )
    })?;

    let display = match config.display {
        Some(screen) if !base_display.contains('.') => format!("{base_display}.{screen}"),
        _ => base_display,
    };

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
    })
}

// ============================================================================
// Windows backend: FFmpeg gdigrab -> libx264
// ============================================================================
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
