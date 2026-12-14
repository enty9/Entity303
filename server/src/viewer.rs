use std::io::{self, Write};
use std::time::Instant;

use anyhow::Result;
use image::imageops::FilterType;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::stream::{IncomingStreamFrame, StreamState};

/// Render an encoded image (JPEG/PNG) into an ANSI 24-bit TrueColor half-block (`▀`) string.
///
/// Each character cell encodes 2 vertical pixels (foreground = upper pixel, background = lower
/// pixel), yielding crisp real-time video preview directly inside any modern terminal.
pub fn render_halfblock_ansi(image_bytes: &[u8], cols: u16, char_rows: u16) -> Result<String> {
    let dyn_img = image::load_from_memory(image_bytes)?;
    let max_w = u32::from(cols.clamp(20, 200));
    let max_h = u32::from(char_rows.clamp(6, 60)) * 2;

    let src_w = dyn_img.width().max(1);
    let src_h = dyn_img.height().max(1);

    let scale_w = max_w as f64 / src_w as f64;
    let scale_h = max_h as f64 / src_h as f64;
    let scale = scale_w.min(scale_h);

    let dst_w = ((src_w as f64 * scale).round() as u32).clamp(2, max_w);
    let raw_h = ((src_h as f64 * scale).round() as u32).clamp(2, max_h);
    // Keep even pixel height so every character row has both upper and lower pixels.
    let dst_h = (raw_h / 2).max(1) * 2;

    let resized = dyn_img.resize_exact(dst_w, dst_h, FilterType::Triangle).to_rgb8();

    let mut out = String::with_capacity((dst_w as usize) * (dst_h as usize / 2) * 24);
    for y in (0..dst_h).step_by(2) {
        let mut prev_fg: Option<[u8; 3]> = None;
        let mut prev_bg: Option<[u8; 3]> = None;

        for x in 0..dst_w {
            let top = resized.get_pixel(x, y).0;
            let bot = resized.get_pixel(x, y + 1).0;

            match (prev_fg == Some(top), prev_bg == Some(bot)) {
                (true, true) => {}
                (false, false) => {
                    use std::fmt::Write as _;
                    let _ = write!(
                        out,
                        "\x1b[38;2;{};{};{};48;2;{};{};{}m",
                        top[0], top[1], top[2], bot[0], bot[1], bot[2]
                    );
                    prev_fg = Some(top);
                    prev_bg = Some(bot);
                }
                (false, true) => {
                    use std::fmt::Write as _;
                    let _ = write!(out, "\x1b[38;2;{};{};{}m", top[0], top[1], top[2]);
                    prev_fg = Some(top);
                }
                (true, false) => {
                    use std::fmt::Write as _;
                    let _ = write!(out, "\x1b[48;2;{};{};{}m", bot[0], bot[1], bot[2]);
                    prev_bg = Some(bot);
                }
            }
            out.push('▀');
        }
        out.push_str("\x1b[0m\x1b[K");
        if y + 2 < dst_h {
            out.push('\n');
        }
    }

    Ok(out)
}

/// Manages a pinned top-of-terminal live video viewport using ANSI scroll regions (`DECSTBM`),
/// allowing the operator to watch live video AND continue typing commands in the lower region.
#[derive(Default)]
pub struct TerminalViewer {
    watching_session: Option<u64>,
    stop_tx: Option<watch::Sender<bool>>,
    task: Option<JoinHandle<()>>,
}

impl TerminalViewer {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn watching_session(&self) -> Option<u64> {
        self.watching_session
    }

    /// Attach the live terminal renderer to `session_id`'s stream receiver.
    pub async fn attach(
        &mut self,
        session_id: u64,
        mut rx: watch::Receiver<Option<StreamState>>,
        cols: u16,
        rows: u16,
    ) {
        self.detach().await;

        let cols = cols.clamp(40, 180);
        let rows = rows.clamp(8, 32);
        let scroll_start_row = rows + 3;

        // Prepare fixed top viewport and confine normal console output to the bottom scroll region.
        {
            let mut stdout = io::stdout().lock();
            let separator = "─".repeat(usize::from(cols));
            let _ = write!(
                stdout,
                "\x1b[2J\x1b[1;1H\x1b[1;36m[LIVE STREAM client #{session_id} | waiting for frames... | commands: view-stop, stream-stop {session_id}]\x1b[0m\x1b[K\x1b[{};1H\x1b[90m{separator}\x1b[0m\x1b[K\x1b[{scroll_start_row};999r\x1b[{scroll_start_row};1H",
                rows + 2
            );
            let _ = stdout.flush();
        }

        let (stop_tx, mut stop_rx) = watch::channel(false);
        let task = tokio::spawn(async move {
            let started = Instant::now();
            let mut rendered_frames: u64 = 0;

            // Render immediately if a frame is already buffered in the watch channel.
            let initial = rx.borrow_and_update().clone();
            if let Some(state) = initial {
                if handle_state(state, session_id, cols, rows, started, &mut rendered_frames).await
                {
                    reset_scroll_region();
                    return;
                }
            }

            loop {
                tokio::select! {
                    changed = stop_rx.changed() => {
                        if changed.is_err() || *stop_rx.borrow() {
                            break;
                        }
                    }
                    updated = rx.changed() => {
                        if updated.is_err() {
                            break;
                        }
                        let state = rx.borrow_and_update().clone();
                        if let Some(state) = state {
                            if handle_state(state, session_id, cols, rows, started, &mut rendered_frames).await {
                                break;
                            }
                        }
                    }
                }
            }

            reset_scroll_region();
        });

        self.watching_session = Some(session_id);
        self.stop_tx = Some(stop_tx);
        self.task = Some(task);
    }

    /// Close the live terminal viewport and restore normal full-screen terminal scrolling.
    pub async fn detach(&mut self) {
        self.watching_session = None;
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(true);
        }
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

async fn handle_state(
    state: StreamState,
    session_id: u64,
    cols: u16,
    rows: u16,
    started: Instant,
    rendered_frames: &mut u64,
) -> bool {
    match state {
        StreamState::Active(frame) => {
            *rendered_frames += 1;
            let fps = *rendered_frames as f64 / started.elapsed().as_secs_f64().max(0.001);
            draw_frame(&frame, session_id, cols, rows, fps).await;
            false
        }
        StreamState::Ended {
            stream_id,
            frames_sent,
            reason,
        } => {
            let mut stdout = io::stdout().lock();
            let _ = write!(
                stdout,
                "\x1b7\x1b[1;1H\x1b[1;33m[STREAM ENDED client #{session_id} stream #{stream_id} | frames={frames_sent} | {reason}]\x1b[0m\x1b[K\x1b8"
            );
            let _ = stdout.flush();
            true
        }
    }
}

async fn draw_frame(
    frame: &IncomingStreamFrame,
    session_id: u64,
    cols: u16,
    rows: u16,
    fps: f64,
) {
    let payload = frame.payload.clone();
    let rendered =
        tokio::task::spawn_blocking(move || render_halfblock_ansi(&payload, cols, rows)).await;

    let Ok(Ok(ansi_body)) = rendered else {
        return;
    };

    let size_kib = frame.payload.len() as f64 / 1024.0;
    let separator = "─".repeat(usize::from(cols));
    let header = format!(
        "[LIVE client #{session_id} stream #{} | {}x{} {}/{} | frame #{} | {:.1} FPS | {:.1} KiB | view-stop / stream-stop {session_id}]",
        frame.stream_id,
        frame.width,
        frame.height,
        frame.format,
        frame.backend,
        frame.sequence,
        fps,
        size_kib
    );

    let mut stdout = io::stdout().lock();
    // Use synchronized update markers (\x1b[?2026h / l) and DECSC/DECRC (\x1b7 / \x1b8)
    // so the operator's typing cursor in the bottom scroll region stays undisturbed.
    let _ = write!(
        stdout,
        "\x1b[?2026h\x1b7\x1b[?25l\x1b[1;1H\x1b[1;32m{header}\x1b[0m\x1b[K\n{ansi_body}\x1b[{};1H\x1b[90m{separator}\x1b[0m\x1b[K\x1b8\x1b[?25h\x1b[?2026l",
        rows + 2
    );
    let _ = stdout.flush();
}

fn reset_scroll_region() {
    let mut stdout = io::stdout().lock();
    let _ = write!(stdout, "\x1b[r\x1b[0m\x1b[?25h");
    let _ = stdout.flush();
}

#[cfg(test)]
mod tests {
    use super::*;
    use image::codecs::png::PngEncoder;
    use image::{ColorType, ImageEncoder, Rgba, RgbaImage};

    #[test]
    fn renders_ansi_truecolor_halfblocks_from_image() {
        let mut img = RgbaImage::new(64, 32);
        for (x, y, px) in img.enumerate_pixels_mut() {
            *px = if y < 16 {
                Rgba([255, 0, 0, 255])
            } else {
                Rgba([(x * 4) as u8, 128, 255, 255])
            };
        }
        let mut png = Vec::new();
        PngEncoder::new(&mut png)
            .write_image(img.as_raw(), 64, 32, ColorType::Rgba8.into())
            .unwrap();

        let ansi = render_halfblock_ansi(&png, 40, 10).unwrap();
        assert!(ansi.contains('▀'));
        assert!(ansi.contains("\x1b[38;2;"));
        assert!(ansi.contains("\x1b[0m"));
        assert!(ansi.lines().count() <= 10);
    }
}
