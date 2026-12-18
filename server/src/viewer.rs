use std::collections::HashMap;
use std::io::{self, Write};
use std::process::Stdio;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{anyhow, Result};
use image::imageops::FilterType;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{broadcast, watch, Mutex, Notify};
use tokio::task::JoinHandle;
use tracing::{debug, warn};

use crate::stream::{IncomingStreamFrame, StreamEvent, StreamSource, StreamSubscription};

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

/// Compute aspect-preserving target pixel dimensions `(dst_w, dst_h)` (even `dst_h >= 2`) inside
/// a terminal tile of `box_cols × box_rows` character cells (2 vertical pixels per cell).
pub fn fit_tile_pixels(src_w: u32, src_h: u32, box_cols: u16, box_rows: u16) -> (u32, u32) {
    let max_w = u32::from(box_cols.clamp(12, 200));
    let max_h = u32::from(box_rows.clamp(4, 60)) * 2;
    let src_w = src_w.max(1);
    let src_h = src_h.max(1);

    let scale = (max_w as f64 / src_w as f64).min(max_h as f64 / src_h as f64);
    let dst_w = (((src_w as f64 * scale).round() as u32).clamp(2, max_w) / 2).max(1) * 2;
    let dst_h = (((src_h as f64 * scale).round() as u32).clamp(2, max_h) / 2).max(1) * 2;
    (dst_w, dst_h)
}

/// Convert raw `rgb24` pixels (`img_w × img_h`, even `img_h`) into exact-size ANSI 24-bit
/// TrueColor half-block (`▀`) lines centered inside `box_cols × box_rows`.
pub fn render_rgb24_lines(
    rgb: &[u8],
    img_w: u32,
    img_h: u32,
    box_cols: u16,
    box_rows: u16,
) -> Vec<String> {
    let box_w = usize::from(box_cols.clamp(12, 200));
    let box_h_rows = usize::from(box_rows.clamp(4, 60));
    let dst_w = (img_w as usize).min(box_w);
    let dst_h = ((img_h as usize).min(box_h_rows * 2) / 2) * 2;

    if dst_w == 0 || dst_h < 2 || rgb.len() < (img_w as usize) * (img_h as usize) * 3 {
        return placeholder_lines("invalid frame buffer", box_cols, box_rows);
    }

    let pad_left = (box_w.saturating_sub(dst_w)) / 2;
    let pad_right = box_w.saturating_sub(pad_left + dst_w);
    let img_rows = dst_h / 2;
    let pad_top = (box_h_rows.saturating_sub(img_rows)) / 2;

    let blank_line = format!("\x1b[48;2;18;18;24m{}\x1b[0m", " ".repeat(box_w));
    let mut lines = Vec::with_capacity(box_h_rows);

    for _ in 0..pad_top {
        lines.push(blank_line.clone());
    }

    let stride = (img_w as usize) * 3;
    for y in (0..dst_h).step_by(2) {
        let mut line = String::with_capacity(box_w * 20);
        if pad_left > 0 {
            line.push_str("\x1b[48;2;18;18;24m");
            for _ in 0..pad_left {
                line.push(' ');
            }
        }

        let mut prev_fg: Option<[u8; 3]> = None;
        let mut prev_bg: Option<[u8; 3]> = None;
        let row_top = y * stride;
        let row_bot = (y + 1) * stride;

        for x in 0..dst_w {
            let off_t = row_top + x * 3;
            let off_b = row_bot + x * 3;
            let top = [rgb[off_t], rgb[off_t + 1], rgb[off_t + 2]];
            let bot = [rgb[off_b], rgb[off_b + 1], rgb[off_b + 2]];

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

    while lines.len() < box_h_rows {
        lines.push(blank_line.clone());
    }

    lines
}

/// Render an encoded still image (JPEG/PNG) into exact-size ANSI 24-bit TrueColor half-block (`▀`)
/// lines centered inside `cols × char_rows`.
pub fn render_halfblock_lines(
    image_bytes: &[u8],
    cols: u16,
    char_rows: u16,
) -> Result<Vec<String>> {
    let dyn_img = image::load_from_memory(image_bytes)?;
    let (dst_w, dst_h) = fit_tile_pixels(dyn_img.width(), dyn_img.height(), cols, char_rows);
    let resized = dyn_img
        .resize_exact(dst_w, dst_h, FilterType::Triangle)
        .to_rgb8();
    Ok(render_rgb24_lines(
        resized.as_raw(),
        dst_w,
        dst_h,
        cols,
        char_rows,
    ))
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
    pub sub: StreamSubscription,
}

/// Descriptor for a single watched client stream lane (screen or camera).
pub struct ViewerTarget {
    pub session_id: u64,
    pub source: StreamSource,
    pub label: String,
    pub sub: StreamSubscription,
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
            lines.push(format!(
                "\x1b[38;2;150;155;170;48;2;18;18;24m{text}\x1b[0m"
            ));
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
    let total_rows = total_rows.clamp(10, 48);

    let sep_cols = grid_cols.saturating_sub(1) * 3;
    let tile_cols = ((usize::from(total_cols).saturating_sub(sep_cols)) / grid_cols.max(1))
        .clamp(16, 180) as u16;

    // Viewport lines = 1 banner + grid_rows*(1 tile header + tile_rows) + (grid_rows - 1) dividers + 1 bottom bar
    let overhead_rows = 2 + grid_rows + grid_rows.saturating_sub(1);
    let avail_img_rows = usize::from(total_rows).saturating_sub(overhead_rows);
    let tile_rows = (avail_img_rows / grid_rows.max(1)).clamp(4, 34) as u16;

    let actual_viewport_lines = (overhead_rows + grid_rows * usize::from(tile_rows)) as u16;
    (tile_cols, tile_rows, actual_viewport_lines)
}

/// Manages a pinned top-of-terminal live video mosaic (decoding real H.264 streams from 1 or
/// multiple clients simultaneously) while keeping the lower console area free for commands.
#[derive(Default)]
pub struct TerminalViewer {
    watching_sessions: Vec<u64>,
    watching_entries: Vec<(u64, StreamSource)>,
    viewport_cols: u16,
    viewport_rows: u16,
    stop_tx: Option<watch::Sender<bool>>,
    tasks: Vec<JoinHandle<()>>,
}

impl TerminalViewer {
    pub fn new() -> Self {
        Self {
            watching_sessions: Vec::new(),
            watching_entries: Vec::new(),
            viewport_cols: 100,
            viewport_rows: 24,
            stop_tx: None,
            tasks: Vec::new(),
        }
    }

    pub fn watching_sessions(&self) -> &[u64] {
        &self.watching_sessions
    }

    pub fn watching_entries(&self) -> &[(u64, StreamSource)] {
        &self.watching_entries
    }

    pub fn is_watching(&self, session_id: u64) -> bool {
        self.watching_sessions.contains(&session_id)
    }

    pub fn is_watching_source(&self, session_id: u64, source: StreamSource) -> bool {
        self.watching_entries.contains(&(session_id, source))
    }

    pub fn viewport_size(&self) -> (u16, u16) {
        (self.viewport_cols, self.viewport_rows)
    }

    /// Attach the live multi-client mosaic renderer to one or more screen video subscriptions.
    pub async fn set_sessions(
        &mut self,
        targets: Vec<WatchTarget>,
        total_cols: u16,
        total_rows: u16,
    ) {
        let targets = targets
            .into_iter()
            .map(|t| ViewerTarget {
                session_id: t.session_id,
                source: StreamSource::Screen,
                label: t.label,
                sub: t.sub,
            })
            .collect();
        self.set_targets(targets, total_cols, total_rows).await;
    }

    /// Attach the live mosaic renderer to screen and/or camera stream subscriptions.
    pub async fn set_targets(
        &mut self,
        targets: Vec<ViewerTarget>,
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

        let mut ordered_ids: Vec<u64> = Vec::new();
        let mut ordered_entries: Vec<(u64, StreamSource)> = Vec::new();
        for t in &targets {
            if !ordered_ids.contains(&t.session_id) {
                ordered_ids.push(t.session_id);
            }
            ordered_entries.push((t.session_id, t.source));
        }
        let banner = format_banner(&ordered_ids);

        let initial_tiles: HashMap<usize, TileSnapshot> = targets
            .iter()
            .enumerate()
            .map(|(idx, t)| {
                (
                    idx,
                    TileSnapshot {
                        header: format!("#{} {} | waiting for H.264...", t.session_id, t.label),
                        is_live: false,
                        lines: placeholder_lines("waiting for video stream...", tile_cols, tile_rows),
                    },
                )
            })
            .collect();
        let ordered_keys: Vec<usize> = (0..targets.len()).collect();

        // Draw initial empty mosaic & lock bottom scroll region for interactive CLI commands.
        {
            let snapshot_vec: Vec<TileSnapshot> = ordered_keys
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

        for (tile_idx, target) in targets.into_iter().enumerate() {
            let tiles_ref = Arc::clone(&shared_tiles);
            let notify_ref = Arc::clone(&redraw_notify);
            let tile_stop = stop_rx.clone();

            let handle = tokio::spawn(async move {
                run_tile_worker(
                    tile_idx,
                    target,
                    tile_cols,
                    tile_rows,
                    tile_stop,
                    tiles_ref,
                    notify_ref,
                )
                .await;
            });
            tasks.push(handle);
        }

        // Single compositor task merges concurrent client updates into flicker-free stdout writes.
        let mut comp_stop = stop_rx;
        let comp_ids = ordered_keys;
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
        self.watching_entries = ordered_entries;
        self.viewport_cols = total_cols;
        self.viewport_rows = total_rows;
        self.stop_tx = Some(stop_tx);
        self.tasks = tasks;
    }

    /// Close the live terminal mosaic and restore normal full-screen terminal scrolling.
    pub async fn detach(&mut self) {
        self.watching_sessions.clear();
        self.watching_entries.clear();
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(true);
        }
        for task in self.tasks.drain(..) {
            let _ = task.await;
        }
        reset_scroll_region();
    }
}

/// Active per-tile low-delay FFmpeg H.264 decoder feeding raw RGB24 frames into the mosaic tile.
struct H264TileDecoder {
    stream_id: u64,
    src_width: u32,
    src_height: u32,
    stdin: ChildStdin,
    bytes_fed: Arc<AtomicU64>,
    child: Child,
    reader_task: JoinHandle<()>,
}

impl H264TileDecoder {
    #[allow(clippy::too_many_arguments)]
    fn spawn(
        tile_idx: usize,
        session_id: u64,
        label: String,
        stream_id: u64,
        src_width: u32,
        src_height: u32,
        backend: String,
        tile_cols: u16,
        tile_rows: u16,
        shared_tiles: Arc<Mutex<HashMap<usize, TileSnapshot>>>,
        redraw_notify: Arc<Notify>,
    ) -> Result<Self> {
        let (dst_w, dst_h) = fit_tile_pixels(src_width, src_height, tile_cols, tile_rows);
        let scale = format!("scale={dst_w}:{dst_h}");

        let mut cmd = Command::new("ffmpeg");
        cmd.args([
            "-hide_banner",
            "-loglevel",
            "error",
            "-probesize",
            "4096",
            "-analyzeduration",
            "50000",
            "-flags",
            "low_delay",
            "-f",
            "h264",
            "-i",
            "pipe:0",
            "-fps_mode",
            "passthrough",
            "-vf",
            &scale,
            "-pix_fmt",
            "rgb24",
            "-flush_packets",
            "1",
            "-f",
            "rawvideo",
            "pipe:1",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);

        let mut child = cmd
            .spawn()
            .map_err(|e| anyhow!("failed to spawn ffmpeg H.264 decoder: {e}"))?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| anyhow!("ffmpeg decoder stdin missing"))?;
        let mut stdout = child
            .stdout
            .take()
            .ok_or_else(|| anyhow!("ffmpeg decoder stdout missing"))?;

        let bytes_fed = Arc::new(AtomicU64::new(0));
        let bytes_ref = Arc::clone(&bytes_fed);
        let src_w_atomic = Arc::new(AtomicU32::new(src_width));
        let src_h_atomic = Arc::new(AtomicU32::new(src_height));

        let reader_task = tokio::spawn(async move {
            let frame_bytes = (dst_w as usize) * (dst_h as usize) * 3;
            let mut buf = vec![0u8; frame_bytes];
            let started = Instant::now();
            let mut decoded_frames: u64 = 0;

            loop {
                if stdout.read_exact(&mut buf).await.is_err() {
                    break;
                }
                decoded_frames += 1;
                let elapsed = started.elapsed().as_secs_f64().max(0.001);
                let fps = decoded_frames as f64 / elapsed;
                let kbps = (bytes_ref.load(Ordering::Relaxed) as f64 * 8.0) / (elapsed * 1000.0);
                let lines = render_rgb24_lines(&buf, dst_w, dst_h, tile_cols, tile_rows);

                let header = format!(
                    "#{session_id} {label} | {}x{} h264 {:.1}fps {:.0}kbps ({backend})",
                    src_w_atomic.load(Ordering::Relaxed),
                    src_h_atomic.load(Ordering::Relaxed),
                    fps,
                    kbps
                );
                shared_tiles.lock().await.insert(
                    tile_idx,
                    TileSnapshot {
                        header,
                        is_live: true,
                        lines,
                    },
                );
                redraw_notify.notify_one();
            }
        });

        Ok(Self {
            stream_id,
            src_width,
            src_height,
            stdin,
            bytes_fed,
            child,
            reader_task,
        })
    }

    async fn feed(&mut self, bytes: &[u8]) -> Result<()> {
        self.stdin.write_all(bytes).await?;
        self.stdin.flush().await?;
        self.bytes_fed
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        Ok(())
    }

    async fn stop(mut self) {
        drop(self.stdin);
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
        self.reader_task.abort();
    }
}

async fn run_tile_worker(
    tile_idx: usize,
    target: ViewerTarget,
    tile_cols: u16,
    tile_rows: u16,
    mut stop_rx: watch::Receiver<bool>,
    shared_tiles: Arc<Mutex<HashMap<usize, TileSnapshot>>>,
    redraw_notify: Arc<Notify>,
) {
    let session_id = target.session_id;
    let label = target.label;
    let mut rx = target.sub.rx;
    let mut decoder: Option<H264TileDecoder> = None;

    // Feed cached GOP bootstrap chunks immediately so late-joining viewers start decoding right away.
    for chunk in target.sub.bootstrap {
        handle_chunk(
            tile_idx,
            chunk,
            session_id,
            &label,
            tile_cols,
            tile_rows,
            &mut decoder,
            &shared_tiles,
            &redraw_notify,
        )
        .await;
    }

    loop {
        tokio::select! {
            changed = stop_rx.changed() => {
                if changed.is_err() || *stop_rx.borrow() {
                    break;
                }
            }
            evt = rx.recv() => {
                match evt {
                    Ok(StreamEvent::Chunk(chunk)) => {
                        handle_chunk(
                            tile_idx,
                            chunk,
                            session_id,
                            &label,
                            tile_cols,
                            tile_rows,
                            &mut decoder,
                            &shared_tiles,
                            &redraw_notify,
                        ).await;
                    }
                    Ok(StreamEvent::Ended { stream_id, frames_sent, reason }) => {
                        if let Some(dec) = decoder.take() {
                            dec.stop().await;
                        }
                        let header = format!("#{session_id} {label} | ENDED (s#{stream_id}, {frames_sent}c)");
                        let msg = format!("stream ended: {reason}");
                        shared_tiles.lock().await.insert(
                            tile_idx,
                            TileSnapshot {
                                header,
                                is_live: false,
                                lines: placeholder_lines(&msg, tile_cols, tile_rows),
                            },
                        );
                        redraw_notify.notify_one();
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        debug!(session_id, skipped, "viewer lagged behind H.264 stream");
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }

    if let Some(dec) = decoder.take() {
        dec.stop().await;
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_chunk(
    tile_idx: usize,
    chunk: Arc<IncomingStreamFrame>,
    session_id: u64,
    label: &str,
    tile_cols: u16,
    tile_rows: u16,
    decoder: &mut Option<H264TileDecoder>,
    shared_tiles: &Arc<Mutex<HashMap<usize, TileSnapshot>>>,
    redraw_notify: &Arc<Notify>,
) {
    if chunk.format == "h264" {
        let needs_restart = match decoder.as_ref() {
            Some(dec) => {
                dec.stream_id != chunk.stream_id
                    || dec.src_width != chunk.width
                    || dec.src_height != chunk.height
            }
            None => true,
        };

        if needs_restart {
            if let Some(old) = decoder.take() {
                old.stop().await;
            }
            match H264TileDecoder::spawn(
                tile_idx,
                session_id,
                label.to_string(),
                chunk.stream_id,
                chunk.width,
                chunk.height,
                chunk.backend.clone(),
                tile_cols,
                tile_rows,
                Arc::clone(shared_tiles),
                Arc::clone(redraw_notify),
            ) {
                Ok(dec) => *decoder = Some(dec),
                Err(err) => {
                    warn!(session_id, error = %err, "failed to spawn H.264 tile decoder");
                    shared_tiles.lock().await.insert(
                        tile_idx,
                        TileSnapshot {
                            header: format!("#{session_id} {label} | decoder error"),
                            is_live: false,
                            lines: placeholder_lines(&err.to_string(), tile_cols, tile_rows),
                        },
                    );
                    redraw_notify.notify_one();
                    return;
                }
            }
        }

        if let Some(dec) = decoder.as_mut() {
            if let Err(err) = dec.feed(&chunk.payload).await {
                debug!(session_id, error = %err, "H.264 decoder stdin closed; will restart on next chunk");
                if let Some(old) = decoder.take() {
                    old.stop().await;
                }
            }
        }
    } else {
        // Fallback path for single-image frames (JPEG/PNG).
        let payload = chunk.payload.clone();
        let rendered = tokio::task::spawn_blocking(move || {
            render_halfblock_lines(&payload, tile_cols, tile_rows)
        })
        .await;
        if let Ok(Ok(lines)) = rendered {
            let header = format!(
                "#{session_id} {label} | {}x{} {} #{}",
                chunk.width, chunk.height, chunk.format, chunk.sequence
            );
            shared_tiles.lock().await.insert(
                tile_idx,
                TileSnapshot {
                    header,
                    is_live: true,
                    lines,
                },
            );
            redraw_notify.notify_one();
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
        "[LIVE H.264 MULTI-VIEW ({}): {ids} | cmds: view-add/remove/stop, record <id>, stream-stop <id>, ping <id>]",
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
    fn renders_ansi_truecolor_halfblocks_from_image_and_rgb24() {
        let png = make_png(64, 32, 255, 0, 0);
        let ansi = render_halfblock_ansi(&png, 40, 10).unwrap();
        assert!(ansi.contains('▀'));
        assert!(ansi.contains("\x1b[38;2;"));
        assert!(ansi.contains("\x1b[0m"));
        assert_eq!(ansi.lines().count(), 10);

        let rgb = vec![120u8; 32 * 16 * 3];
        let lines = render_rgb24_lines(&rgb, 32, 16, 40, 10);
        assert_eq!(lines.len(), 10);
        assert!(lines.iter().any(|l| l.contains('▀')));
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
                header: "#1 pc-a | 64x36 h264 15.0fps".to_string(),
                is_live: true,
                lines: render_halfblock_lines(&png_a, 30, 6).unwrap(),
            },
            TileSnapshot {
                header: "#2 pc-b | 64x36 h264 15.0fps".to_string(),
                is_live: true,
                lines: render_halfblock_lines(&png_b, 30, 6).unwrap(),
            },
            TileSnapshot {
                header: "#3 pc-c | 64x36 h264 15.0fps".to_string(),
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
