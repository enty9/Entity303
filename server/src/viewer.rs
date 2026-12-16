use std::collections::HashMap;
use std::io::{self, Write};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use image::imageops::FilterType;
use tokio::sync::{watch, Mutex, Notify};
use tokio::task::JoinHandle;

use crate::stream::StreamState;

const COMPOSITE_COALESCE: Duration = Duration::from_millis(25);

/// Compute grid dimensions `(grid_cols, grid_rows)` for displaying `count` video tiles together.
pub fn grid_layout(count: usize) -> (usize, usize) {
    match count {
        0 => (0, 0),
        1 => (1, 1),
        2 => (2, 1),
        3 | 4 => (2, 2),
        5 | 6 => (3, 2),
        7..=9 => (3, 3),
        n => {
            let cols = (n as f64).sqrt().ceil() as usize;
            let cols = cols.clamp(1, 4);
            let rows = n.div_ceil(cols);
            (cols, rows)
        }
    }
}

/// Render an encoded image (JPEG/PNG) into exact-size ANSI 24-bit TrueColor half-block (`▀`) lines.
///
/// Every returned line has an exact visible width of `cols` terminal cells, and the vector has
/// an exact length of `char_rows`, making it safe to compose multiple streams side-by-side in a
/// tiled grid without horizontal/vertical misalignment.
pub fn render_halfblock_lines(
    image_bytes: &[u8],
    cols: u16,
    char_rows: u16,
) -> Result<Vec<String>> {
    let dyn_img = image::load_from_memory(image_bytes)?;
    let box_w = u32::from(cols.clamp(12, 200));
    let box_rows = u32::from(char_rows.clamp(4, 60));
    let box_h = box_rows * 2;

    let src_w = dyn_img.width().max(1);
    let src_h = dyn_img.height().max(1);

    let scale = (box_w as f64 / src_w as f64).min(box_h as f64 / src_h as f64);
    let dst_w = ((src_w as f64 * scale).round() as u32).clamp(2, box_w);
    let raw_h = ((src_h as f64 * scale).round() as u32).clamp(2, box_h);
    let dst_h = (raw_h / 2).max(1) * 2;

    let resized = dyn_img
        .resize_exact(dst_w, dst_h, FilterType::Triangle)
        .to_rgb8();

    let pad_left = ((box_w - dst_w) / 2) as usize;
    let pad_right = (box_w as usize).saturating_sub(pad_left + dst_w as usize);
    let img_rows = (dst_h / 2) as usize;
    let pad_top = ((box_rows as usize).saturating_sub(img_rows)) / 2;

    let blank_line = format!("\x1b[48;2;18;18;24m{}\x1b[0m", " ".repeat(box_w as usize));
    let mut lines = Vec::with_capacity(box_rows as usize);

    for _ in 0..pad_top {
        lines.push(blank_line.clone());
    }

    for y in (0..dst_h).step_by(2) {
        let mut line = String::with_capacity((box_w as usize) * 20);
        if pad_left > 0 {
            line.push_str("\x1b[48;2;18;18;24m");
            for _ in 0..pad_left {
                line.push(' ');
            }
        }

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
                        line,
                        "\x1b[38;2;{};{};{};48;2;{};{};{}m",
                        top[0], top[1], top[2], bot[0], bot[1], bot[2]
                    );
                    prev_fg = Some(top);
                    prev_bg = Some(bot);
                }
                (false, true) => {
                    use std::fmt::Write as _;
                    let _ = write!(line, "\x1b[38;2;{};{};{}m", top[0], top[1], top[2]);
                    prev_fg = Some(top);
                }
                (true, false) => {
                    use std::fmt::Write as _;
                    let _ = write!(line, "\x1b[48;2;{};{};{}m", bot[0], bot[1], bot[2]);
                    prev_bg = Some(bot);
                }
            }
            line.push('▀');
        }

        if pad_right > 0 {
            line.push_str("\x1b[48;2;18;18;24m");
            for _ in 0..pad_right {
                line.push(' ');
            }
        }
        line.push_str("\x1b[0m");
        lines.push(line);
    }

    while lines.len() < box_rows as usize {
        lines.push(blank_line.clone());
    }

    Ok(lines)
}

/// Render an encoded image (JPEG/PNG) into a multi-line ANSI 24-bit TrueColor half-block (`▀`)
/// string (convenience helper for single-frame preview and tests).
pub fn render_halfblock_ansi(image_bytes: &[u8], cols: u16, char_rows: u16) -> Result<String> {
    let lines = render_halfblock_lines(image_bytes, cols, char_rows)?;
    Ok(lines.join("\n"))
}

/// Descriptor for a single watched client passed to [`TerminalViewer::set_sessions`].
pub struct WatchTarget {
    pub session_id: u64,
    pub label: String,
    pub rx: watch::Receiver<Option<StreamState>>,
}

/// Snapshot of one tile ready to be stitched into the multi-client grid.
#[derive(Debug, Clone)]
pub struct TileSnapshot {
    pub header: String,
    pub is_live: bool,
    pub lines: Vec<String>,
}

/// Pure function that composes `tiles` into a full multi-tile ANSI mosaic frame.
pub fn compose_grid_frame(
    banner: &str,
    tiles: &[TileSnapshot],
    grid_cols: usize,
    grid_rows: usize,
    tile_cols: u16,
    tile_rows: u16,
) -> String {
    let tile_w = usize::from(tile_cols);
    let tile_h = usize::from(tile_rows);
    let total_w = grid_cols * tile_w + grid_cols.saturating_sub(1) * 3;

    let mut out = String::with_capacity(total_w * (grid_rows * (tile_h + 2) + 4) * 8);
    let _ = std::fmt::Write::write_fmt(
        &mut out,
        format_args!("\x1b[1;36m{}\x1b[0m\x1b[K\n", fit_text(banner, total_w)),
    );

    let blank_tile_line = format!("\x1b[48;2;14;14;18m{}\x1b[0m", " ".repeat(tile_w));
    let h_seg = "─".repeat(tile_w);

    for gr in 0..grid_rows {
        // Tile title row
        for gc in 0..grid_cols {
            if gc > 0 {
                out.push_str(" \x1b[90m│\x1b[0m ");
            }
            let idx = gr * grid_cols + gc;
            if let Some(tile) = tiles.get(idx) {
                let color = if tile.is_live {
                    "\x1b[1;32m"
                } else {
                    "\x1b[1;33m"
                };
                out.push_str(color);
                out.push_str(&fit_text(&tile.header, tile_w));
                out.push_str("\x1b[0m");
            } else {
                out.push_str(&" ".repeat(tile_w));
            }
        }
        out.push_str("\x1b[K\n");

        // Tile image rows
        for row in 0..tile_h {
            for gc in 0..grid_cols {
                if gc > 0 {
                    out.push_str(" \x1b[90m│\x1b[0m ");
                }
                let idx = gr * grid_cols + gc;
                if let Some(tile) = tiles.get(idx) {
                    if let Some(line) = tile.lines.get(row) {
                        out.push_str(line);
                    } else {
                        out.push_str(&blank_tile_line);
                    }
                } else {
                    out.push_str(&blank_tile_line);
                }
            }
            out.push_str("\x1b[K\n");
        }

        // Row separator between tile rows
        if gr + 1 < grid_rows {
            out.push_str("\x1b[90m");
            for gc in 0..grid_cols {
                if gc > 0 {
                    out.push_str("─┼─");
                }
                out.push_str(&h_seg);
            }
            out.push_str("\x1b[0m\x1b[K\n");
        }
    }

    out.push_str("\x1b[90m");
    out.push_str(&"═".repeat(total_w));
    out.push_str("\x1b[0m\x1b[K");

    out
}

fn placeholder_lines(message: &str, cols: u16, rows: u16) -> Vec<String> {
    let w = usize::from(cols);
    let h = usize::from(rows);
    let mid = h / 2;
    let empty = format!("\x1b[48;2;18;18;24m{}\x1b[0m", " ".repeat(w));
    let mut lines = Vec::with_capacity(h);
    for r in 0..h {
        if r == mid {
            let text = fit_text(message, w);
            lines.push(format!("\x1b[38;2;150;155;170;48;2;18;18;24m{text}\x1b[0m"));
        } else {
            lines.push(empty.clone());
        }
    }
    lines
}

fn fit_text(s: &str, width: usize) -> String {
    let char_count = s.chars().count();
    if char_count == width {
        return s.to_string();
    }
    if char_count < width {
        let mut out = String::with_capacity(s.len() + (width - char_count));
        out.push_str(s);
        for _ in 0..(width - char_count) {
            out.push(' ');
        }
        return out;
    }
    if width <= 1 {
        return s.chars().take(width).collect();
    }
    let mut out: String = s.chars().take(width - 1).collect();
    out.push('…');
    out
}

/// Compute per-tile `(tile_cols, tile_rows)` and total viewport line count for a given grid.
fn compute_tile_geometry(
    total_cols: u16,
    total_rows: u16,
    grid_cols: usize,
    grid_rows: usize,
) -> (u16, u16, u16) {
    let total_cols = total_cols.clamp(40, 220);
    let total_rows = total_rows.clamp(10, 44);

    let sep_cols = grid_cols.saturating_sub(1) * 3;
    let tile_cols = ((usize::from(total_cols).saturating_sub(sep_cols)) / grid_cols.max(1))
        .clamp(16, 180) as u16;

    // Viewport lines = 1 banner + grid_rows*(1 tile header + tile_rows) + (grid_rows - 1) dividers + 1 bottom bar
    let overhead_rows = 2 + grid_rows + grid_rows.saturating_sub(1);
    let avail_img_rows = usize::from(total_rows).saturating_sub(overhead_rows);
    let tile_rows = (avail_img_rows / grid_rows.max(1)).clamp(4, 30) as u16;

    let actual_viewport_lines = (overhead_rows + grid_rows * usize::from(tile_rows)) as u16;
    (tile_cols, tile_rows, actual_viewport_lines)
}

/// Manages a pinned top-of-terminal live video mosaic (1 or multiple clients simultaneously)
/// using ANSI scroll regions (`DECSTBM`), while keeping the lower console area free for commands.
#[derive(Default)]
pub struct TerminalViewer {
    watching_sessions: Vec<u64>,
    viewport_cols: u16,
    viewport_rows: u16,
    stop_tx: Option<watch::Sender<bool>>,
    tasks: Vec<JoinHandle<()>>,
}

impl TerminalViewer {
    pub fn new() -> Self {
        Self {
            watching_sessions: Vec::new(),
            viewport_cols: 100,
            viewport_rows: 24,
            stop_tx: None,
            tasks: Vec::new(),
        }
    }

    pub fn watching_sessions(&self) -> &[u64] {
        &self.watching_sessions
    }

    pub fn is_watching(&self, session_id: u64) -> bool {
        self.watching_sessions.contains(&session_id)
    }

    pub fn viewport_size(&self) -> (u16, u16) {
        (self.viewport_cols, self.viewport_rows)
    }

    /// Attach the live multi-client mosaic renderer to one or more client stream receivers.
    pub async fn set_sessions(
        &mut self,
        targets: Vec<WatchTarget>,
        total_cols: u16,
        total_rows: u16,
    ) {
        self.detach().await;

        if targets.is_empty() {
            return;
        }

        let (grid_cols, grid_rows) = grid_layout(targets.len());
        let (tile_cols, tile_rows, viewport_lines) =
            compute_tile_geometry(total_cols, total_rows, grid_cols, grid_rows);
        let scroll_start_row = viewport_lines + 1;

        let ordered_ids: Vec<u64> = targets.iter().map(|t| t.session_id).collect();
        let banner = format_banner(&ordered_ids);

        let initial_tiles: HashMap<u64, TileSnapshot> = targets
            .iter()
            .map(|t| {
                (
                    t.session_id,
                    TileSnapshot {
                        header: format!("#{} {} | waiting...", t.session_id, t.label),
                        is_live: false,
                        lines: placeholder_lines("waiting for frames...", tile_cols, tile_rows),
                    },
                )
            })
            .collect();

        // Draw initial empty mosaic & lock bottom scroll region for interactive CLI commands.
        {
            let snapshot_vec: Vec<TileSnapshot> = ordered_ids
                .iter()
                .filter_map(|id| initial_tiles.get(id).cloned())
                .collect();
            let frame_str = compose_grid_frame(
                &banner,
                &snapshot_vec,
                grid_cols,
                grid_rows,
                tile_cols,
                tile_rows,
            );
            let mut stdout = io::stdout().lock();
            let _ = write!(
                stdout,
                "\x1b[2J\x1b[1;1H{frame_str}\x1b[{scroll_start_row};999r\x1b[{scroll_start_row};1H"
            );
            let _ = stdout.flush();
        }

        let shared_tiles = Arc::new(Mutex::new(initial_tiles));
        let redraw_notify = Arc::new(Notify::new());
        let (stop_tx, stop_rx) = watch::channel(false);

        let mut tasks = Vec::with_capacity(targets.len() + 1);

        // Spawn one lightweight frame-decoder task per watched client stream.
        for target in targets {
            let tiles_ref = Arc::clone(&shared_tiles);
            let notify_ref = Arc::clone(&redraw_notify);
            let mut tile_stop = stop_rx.clone();
            let mut rx = target.rx;
            let session_id = target.session_id;
            let label = target.label;

            let handle = tokio::spawn(async move {
                let started = Instant::now();
                let mut rendered_frames: u64 = 0;

                // Render buffered frame immediately if the client is already streaming.
                let initial_state = rx.borrow_and_update().clone();
                if let Some(state) = initial_state {
                    let ended = process_tile_state(
                        state,
                        session_id,
                        &label,
                        tile_cols,
                        tile_rows,
                        started,
                        &mut rendered_frames,
                        &tiles_ref,
                    )
                    .await;
                    notify_ref.notify_one();
                    if ended {
                        return;
                    }
                }

                loop {
                    tokio::select! {
                        changed = tile_stop.changed() => {
                            if changed.is_err() || *tile_stop.borrow() {
                                break;
                            }
                        }
                        updated = rx.changed() => {
                            if updated.is_err() {
                                break;
                            }
                            let state = rx.borrow_and_update().clone();
                            if let Some(state) = state {
                                let ended = process_tile_state(
                                    state,
                                    session_id,
                                    &label,
                                    tile_cols,
                                    tile_rows,
                                    started,
                                    &mut rendered_frames,
                                    &tiles_ref,
                                )
                                .await;
                                notify_ref.notify_one();
                                if ended {
                                    break;
                                }
                            }
                        }
                    }
                }
            });
            tasks.push(handle);
        }

        // Single compositor task merges concurrent client updates into flicker-free stdout writes.
        let mut comp_stop = stop_rx;
        let comp_ids = ordered_ids.clone();
        let comp_tiles = Arc::clone(&shared_tiles);
        let comp_notify = Arc::clone(&redraw_notify);
        let comp_handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    changed = comp_stop.changed() => {
                        if changed.is_err() || *comp_stop.borrow() {
                            break;
                        }
                    }
                    _ = comp_notify.notified() => {
                        // Coalesce closely-arriving frames from multiple clients into one paint.
                        tokio::time::sleep(COMPOSITE_COALESCE).await;
                        if *comp_stop.borrow() {
                            break;
                        }

                        let snapshot_vec: Vec<TileSnapshot> = {
                            let guard = comp_tiles.lock().await;
                            comp_ids
                                .iter()
                                .filter_map(|id| guard.get(id).cloned())
                                .collect()
                        };

                        let frame_str = compose_grid_frame(
                            &banner,
                            &snapshot_vec,
                            grid_cols,
                            grid_rows,
                            tile_cols,
                            tile_rows,
                        );

                        let mut stdout = io::stdout().lock();
                        let _ = write!(
                            stdout,
                            "\x1b[?2026h\x1b7\x1b[?25l\x1b[1;1H{frame_str}\x1b8\x1b[?25h\x1b[?2026l"
                        );
                        let _ = stdout.flush();
                    }
                }
            }

            reset_scroll_region();
        });
        tasks.push(comp_handle);

        self.watching_sessions = ordered_ids;
        self.viewport_cols = total_cols;
        self.viewport_rows = total_rows;
        self.stop_tx = Some(stop_tx);
        self.tasks = tasks;
    }

    /// Close the live terminal mosaic and restore normal full-screen terminal scrolling.
    pub async fn detach(&mut self) {
        self.watching_sessions.clear();
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(true);
        }
        for task in self.tasks.drain(..) {
            let _ = task.await;
        }
        reset_scroll_region();
    }
}

#[allow(clippy::too_many_arguments)]
async fn process_tile_state(
    state: StreamState,
    session_id: u64,
    label: &str,
    tile_cols: u16,
    tile_rows: u16,
    started: Instant,
    rendered_frames: &mut u64,
    shared_tiles: &Arc<Mutex<HashMap<u64, TileSnapshot>>>,
) -> bool {
    match state {
        StreamState::Active(frame) => {
            *rendered_frames += 1;
            let fps = *rendered_frames as f64 / started.elapsed().as_secs_f64().max(0.001);
            let payload = frame.payload.clone();
            let rendered = tokio::task::spawn_blocking(move || {
                render_halfblock_lines(&payload, tile_cols, tile_rows)
            })
            .await;

            if let Ok(Ok(lines)) = rendered {
                let header = format!(
                    "#{session_id} {label} | {}x{} {:.1}fps {:.1}K #{}",
                    frame.width,
                    frame.height,
                    fps,
                    frame.payload.len() as f64 / 1024.0,
                    frame.sequence,
                );
                shared_tiles.lock().await.insert(
                    session_id,
                    TileSnapshot {
                        header,
                        is_live: true,
                        lines,
                    },
                );
            }
            false
        }
        StreamState::Ended {
            stream_id,
            frames_sent,
            reason,
        } => {
            let header = format!("#{session_id} {label} | ENDED (s#{stream_id}, {frames_sent}f)");
            let msg = format!("stream ended: {reason}");
            shared_tiles.lock().await.insert(
                session_id,
                TileSnapshot {
                    header,
                    is_live: false,
                    lines: placeholder_lines(&msg, tile_cols, tile_rows),
                },
            );
            true
        }
    }
}

fn format_banner(session_ids: &[u64]) -> String {
    let ids = session_ids
        .iter()
        .map(|id| format!("#{id}"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "[LIVE MULTI-VIEW ({}): {ids} | cmds: view-add/remove/stop, stream-stop <id>, ping <id>]",
        session_ids.len()
    )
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

    fn make_png(w: u32, h: u32, r: u8, g: u8, b: u8) -> Vec<u8> {
        let mut img = RgbaImage::new(w, h);
        for (x, y, px) in img.enumerate_pixels_mut() {
            *px = if y < h / 2 {
                Rgba([r, g, b, 255])
            } else {
                Rgba([(x * 4) as u8, 128, 255, 255])
            };
        }
        let mut png = Vec::new();
        PngEncoder::new(&mut png)
            .write_image(img.as_raw(), w, h, ColorType::Rgba8.into())
            .unwrap();
        png
    }

    #[test]
    fn renders_ansi_truecolor_halfblocks_from_image() {
        let png = make_png(64, 32, 255, 0, 0);
        let ansi = render_halfblock_ansi(&png, 40, 10).unwrap();
        assert!(ansi.contains('▀'));
        assert!(ansi.contains("\x1b[38;2;"));
        assert!(ansi.contains("\x1b[0m"));
        assert_eq!(ansi.lines().count(), 10);
    }

    #[test]
    fn computes_expected_grid_layouts() {
        assert_eq!(grid_layout(1), (1, 1));
        assert_eq!(grid_layout(2), (2, 1));
        assert_eq!(grid_layout(3), (2, 2));
        assert_eq!(grid_layout(4), (2, 2));
        assert_eq!(grid_layout(5), (3, 2));
        assert_eq!(grid_layout(6), (3, 2));
        assert_eq!(grid_layout(9), (3, 3));
    }

    #[test]
    fn composes_multi_client_mosaic_frame() {
        let png_a = make_png(64, 36, 255, 40, 40);
        let png_b = make_png(64, 36, 40, 220, 80);
        let png_c = make_png(64, 36, 40, 100, 255);

        let tiles = vec![
            TileSnapshot {
                header: "#1 pc-a | 64x36 5.0fps".to_string(),
                is_live: true,
                lines: render_halfblock_lines(&png_a, 30, 6).unwrap(),
            },
            TileSnapshot {
                header: "#2 pc-b | 64x36 5.0fps".to_string(),
                is_live: true,
                lines: render_halfblock_lines(&png_b, 30, 6).unwrap(),
            },
            TileSnapshot {
                header: "#3 pc-c | 64x36 5.0fps".to_string(),
                is_live: true,
                lines: render_halfblock_lines(&png_c, 30, 6).unwrap(),
            },
        ];

        let (gc, gr) = grid_layout(tiles.len());
        let composite = compose_grid_frame(&format_banner(&[1, 2, 3]), &tiles, gc, gr, 30, 6);

        assert!(composite.contains("#1 pc-a"));
        assert!(composite.contains("#2 pc-b"));
        assert!(composite.contains("#3 pc-c"));
        assert!(composite.contains("│"));
        assert!(composite.contains("─┼─"));
        assert!(composite.contains("═"));
    }
}
