use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{self, AsyncBufReadExt, BufReader};
use tokio::sync::watch;

use crate::handler::{
    request_ping, request_screenshot, request_start_stream, request_stop_stream,
};
use crate::registry::ClientRegistry;
use crate::stream::StreamHub;
use crate::viewer::{TerminalViewer, WatchTarget};

const DEFAULT_STREAM_FPS: u8 = 5;
const DEFAULT_STREAM_WIDTH: u32 = 640;
const DEFAULT_MULTI_STREAM_WIDTH: u32 = 480;
const DEFAULT_STREAM_QUALITY: u8 = 70;
const DEFAULT_VIEW_COLS: u16 = 100;
const DEFAULT_VIEW_ROWS: u16 = 24;

/// Run the interactive operator console on stdin, allowing live commands and simultaneous
/// multi-client terminal screen viewing.
pub async fn run_console(
    registry: Arc<ClientRegistry>,
    streams: Arc<StreamHub>,
    screenshots_dir: PathBuf,
    command_timeout: Duration,
    shutdown_tx: watch::Sender<bool>,
) {
    print_help();

    let mut viewer = TerminalViewer::new();
    let stdin = io::stdin();
    let mut lines = BufReader::new(stdin).lines();

    loop {
        tokio::select! {
            ctrl_c = tokio::signal::ctrl_c() => {
                viewer.detach().await;
                if ctrl_c.is_ok() {
                    println!("\nShutting down server (Ctrl+C)...");
                }
                let _ = shutdown_tx.send(true);
                break;
            }
            next_line = lines.next_line() => {
                match next_line {
                    Ok(Some(line)) => {
                        let trimmed = line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        if handle_console_command(
                            trimmed,
                            &registry,
                            &streams,
                            &mut viewer,
                            &screenshots_dir,
                            command_timeout,
                        ).await {
                            viewer.detach().await;
                            let _ = shutdown_tx.send(true);
                            break;
                        }
                    }
                    Ok(None) => {
                        // stdin closed (non-interactive mode); keep running until Ctrl+C.
                        if tokio::signal::ctrl_c().await.is_ok() {
                            println!("Shutting down server...");
                        }
                        viewer.detach().await;
                        let _ = shutdown_tx.send(true);
                        break;
                    }
                    Err(err) => {
                        viewer.detach().await;
                        eprintln!("stdin read error: {err}");
                        let _ = shutdown_tx.send(true);
                        break;
                    }
                }
            }
        }
    }
}

/// Process a single console command line. Returns `true` when the server should shut down.
async fn handle_console_command(
    input: &str,
    registry: &Arc<ClientRegistry>,
    streams: &Arc<StreamHub>,
    viewer: &mut TerminalViewer,
    screenshots_dir: &Path,
    command_timeout: Duration,
) -> bool {
    let parts: Vec<&str> = input.split_whitespace().collect();
    let Some(cmd) = parts.first().copied() else {
        return false;
    };

    match cmd {
        "help" | "?" => print_help(),
        "list" | "ls" => {
            let clients = registry.list().await;
            if clients.is_empty() {
                println!("No clients currently connected.");
            } else {
                println!(
                    "{:<4} {:<20} {:<16} {:<16} {:<22} CONNECTED_AT",
                    "ID", "CLIENT_ID", "HOSTNAME", "PLATFORM", "PEER_ADDR"
                );
                for c in clients {
                    println!(
                        "{:<4} {:<20} {:<16} {:<16} {:<22} {}",
                        c.session_id,
                        truncate(&c.client_id, 20),
                        truncate(&c.hostname, 16),
                        format!("{}/{}", c.os, c.arch),
                        c.peer_addr,
                        c.connected_at.format("%Y-%m-%d %H:%M:%S")
                    );
                }
            }
        }
        "ping" => {
            let Some(session_id) = parse_session_id(parts.get(1).copied()) else {
                println!("Usage: ping <client_id>");
                return false;
            };
            match request_ping(registry, session_id, command_timeout).await {
                Ok(reply) => {
                    println!(
                        "Pong from client #{}: rtt={:.2}ms (client_ts={})",
                        reply.session_id,
                        reply.rtt.as_secs_f64() * 1000.0,
                        reply.client_timestamp_ms
                    );
                }
                Err(err) => eprintln!("Ping failed: {err}"),
            }
        }
        "ping-all" => {
            let clients = registry.list().await;
            if clients.is_empty() {
                println!("No clients currently connected.");
                return false;
            }
            let mut handles = Vec::with_capacity(clients.len());
            for c in clients {
                let reg = Arc::clone(registry);
                handles.push(tokio::spawn(async move {
                    (
                        c.session_id,
                        c.hostname,
                        request_ping(&reg, c.session_id, command_timeout).await,
                    )
                }));
            }
            for handle in handles {
                match handle.await {
                    Ok((id, host, Ok(reply))) => {
                        println!(
                            "  [OK] client #{id} ({host}): rtt={:.2}ms",
                            reply.rtt.as_secs_f64() * 1000.0
                        );
                    }
                    Ok((id, host, Err(err))) => eprintln!("  [ERR] client #{id} ({host}): {err}"),
                    Err(err) => eprintln!("  [ERR] ping task failed: {err}"),
                }
            }
        }
        "screenshot" | "shot" | "ss" => {
            let Some(session_id) = parse_session_id(parts.get(1).copied()) else {
                println!("Usage: screenshot <client_id> [display_index]");
                return false;
            };
            let display = match parts.get(2) {
                Some(raw) => match raw.parse::<usize>() {
                    Ok(idx) => Some(idx),
                    Err(_) => {
                        eprintln!("Invalid display index: '{raw}'");
                        return false;
                    }
                },
                None => None,
            };

            println!("Requesting screenshot from client #{session_id}...");
            match request_screenshot(
                registry,
                screenshots_dir,
                session_id,
                display,
                command_timeout,
            )
            .await
            {
                Ok(saved) => {
                    println!(
                        "Saved screenshot from client #{}: {} ({}x{}, {:.1} KiB, backend={}, {:.0}ms)",
                        saved.session_id,
                        saved.path.display(),
                        saved.width,
                        saved.height,
                        saved.size_bytes as f64 / 1024.0,
                        saved.backend,
                        saved.elapsed.as_secs_f64() * 1000.0,
                    );
                }
                Err(err) => eprintln!("Screenshot failed: {err}"),
            }
        }
        "screenshot-all" | "shot-all" => {
            let clients = registry.list().await;
            if clients.is_empty() {
                println!("No clients currently connected.");
                return false;
            }
            println!(
                "Requesting screenshots from {} connected client(s)...",
                clients.len()
            );
            let mut handles = Vec::with_capacity(clients.len());
            for client in clients {
                let reg = Arc::clone(registry);
                let dir = screenshots_dir.to_path_buf();
                handles.push(tokio::spawn(async move {
                    (
                        client.session_id,
                        request_screenshot(&reg, &dir, client.session_id, None, command_timeout)
                            .await,
                    )
                }));
            }
            for handle in handles {
                match handle.await {
                    Ok((_, Ok(saved))) => {
                        println!(
                            "  [OK] client #{}: {} ({}x{}, {:.1} KiB, backend={})",
                            saved.session_id,
                            saved.path.display(),
                            saved.width,
                            saved.height,
                            saved.size_bytes as f64 / 1024.0,
                            saved.backend,
                        );
                    }
                    Ok((id, Err(err))) => eprintln!("  [ERR] client #{id}: {err}"),
                    Err(err) => eprintln!("  [ERR] task failed: {err}"),
                }
            }
        }
        "stream" | "stream-start" => {
            let Some(session_id) = parse_session_id(parts.get(1).copied()) else {
                println!("Usage: stream <client_id> [fps=5] [max_width=640] [--no-view]");
                return false;
            };
            let no_view = parts.contains(&"--no-view");
            let numeric_args: Vec<&str> = parts
                .iter()
                .skip(2)
                .copied()
                .filter(|p| !p.starts_with("--"))
                .collect();

            let fps = match parse_fps(numeric_args.first().copied()) {
                Ok(v) => v,
                Err(msg) => {
                    eprintln!("{msg}");
                    return false;
                }
            };
            let max_width = match parse_width(numeric_args.get(1).copied(), DEFAULT_STREAM_WIDTH) {
                Ok(v) => v,
                Err(msg) => {
                    eprintln!("{msg}");
                    return false;
                }
            };

            // Pre-subscribe so the viewer captures frame #1 immediately.
            let _ = streams.subscribe(session_id).await;
            match request_start_stream(
                registry,
                session_id,
                fps,
                Some(max_width),
                Some(DEFAULT_STREAM_QUALITY),
                None,
                command_timeout,
            )
            .await
            {
                Ok(started) => {
                    if !no_view {
                        let mut ids = viewer.watching_sessions().to_vec();
                        if !ids.contains(&session_id) {
                            ids.push(session_id);
                        }
                        let (cols, rows) = viewer.viewport_size();
                        attach_viewer_grid(registry, streams, viewer, &ids, cols, rows).await;
                    }
                    println!(
                        "Started live screen stream #{} on client #{} ({} FPS, max_width={:?}). Active mosaic: {:?}",
                        started.stream_id,
                        started.session_id,
                        started.fps,
                        started.max_width,
                        viewer.watching_sessions()
                    );
                }
                Err(err) => eprintln!("StartStream failed: {err}"),
            }
        }
        "stream-all" => {
            let clients = registry.list().await;
            if clients.is_empty() {
                println!("No clients currently connected.");
                return false;
            }
            let no_view = parts.contains(&"--no-view");
            let numeric_args: Vec<&str> = parts
                .iter()
                .skip(1)
                .copied()
                .filter(|p| !p.starts_with("--"))
                .collect();

            let fps = match parse_fps(numeric_args.first().copied()) {
                Ok(v) => v,
                Err(msg) => {
                    eprintln!("{msg}");
                    return false;
                }
            };
            let max_width =
                match parse_width(numeric_args.get(1).copied(), DEFAULT_MULTI_STREAM_WIDTH) {
                    Ok(v) => v,
                    Err(msg) => {
                        eprintln!("{msg}");
                        return false;
                    }
                };

            let mut handles = Vec::with_capacity(clients.len());
            for c in &clients {
                let _ = streams.subscribe(c.session_id).await;
                let reg = Arc::clone(registry);
                let sid = c.session_id;
                handles.push(tokio::spawn(async move {
                    (
                        sid,
                        request_start_stream(
                            &reg,
                            sid,
                            fps,
                            Some(max_width),
                            Some(DEFAULT_STREAM_QUALITY),
                            None,
                            command_timeout,
                        )
                        .await,
                    )
                }));
            }

            let mut started_ids = Vec::new();
            for handle in handles {
                match handle.await {
                    Ok((sid, Ok(started))) => {
                        started_ids.push(sid);
                        println!(
                            "  [OK] client #{sid}: stream #{} ({} FPS, width={:?})",
                            started.stream_id, started.fps, started.max_width
                        );
                    }
                    Ok((sid, Err(err))) => eprintln!("  [ERR] client #{sid}: {err}"),
                    Err(err) => eprintln!("  [ERR] start task failed: {err}"),
                }
            }

            if !no_view && !started_ids.is_empty() {
                started_ids.sort_unstable();
                let (cols, rows) = viewer.viewport_size();
                attach_viewer_grid(registry, streams, viewer, &started_ids, cols, rows).await;
            }
        }
        "stream-stop" => {
            let Some(session_id) = parse_session_id(parts.get(1).copied()) else {
                println!("Usage: stream-stop <client_id>");
                return false;
            };
            if viewer.is_watching(session_id) {
                let remaining: Vec<u64> = viewer
                    .watching_sessions()
                    .iter()
                    .copied()
                    .filter(|&id| id != session_id)
                    .collect();
                if remaining.is_empty() {
                    viewer.detach().await;
                } else {
                    let (cols, rows) = viewer.viewport_size();
                    attach_viewer_grid(registry, streams, viewer, &remaining, cols, rows).await;
                }
            }
            match request_stop_stream(registry, session_id, command_timeout).await {
                Ok(stopped) => {
                    println!(
                        "Stopped stream {:?} on client #{} (total frames sent: {})",
                        stopped.stream_id, stopped.session_id, stopped.frames_sent
                    );
                }
                Err(err) => eprintln!("StopStream failed: {err}"),
            }
        }
        "stream-stop-all" => {
            viewer.detach().await;
            let clients = registry.list().await;
            if clients.is_empty() {
                println!("No clients currently connected.");
                return false;
            }
            let mut handles = Vec::with_capacity(clients.len());
            for c in clients {
                let reg = Arc::clone(registry);
                handles.push(tokio::spawn(async move {
                    (
                        c.session_id,
                        request_stop_stream(&reg, c.session_id, command_timeout).await,
                    )
                }));
            }
            for handle in handles {
                match handle.await {
                    Ok((sid, Ok(stopped))) => {
                        println!(
                            "  [OK] client #{sid}: stopped stream {:?} (frames={})",
                            stopped.stream_id, stopped.frames_sent
                        );
                    }
                    Ok((sid, Err(err))) => eprintln!("  [ERR] client #{sid}: {err}"),
                    Err(err) => eprintln!("  [ERR] stop task failed: {err}"),
                }
            }
        }
        "view" => {
            let (cols, rows) = parse_size_flag(&parts)
                .unwrap_or((DEFAULT_VIEW_COLS, DEFAULT_VIEW_ROWS));
            let mut ids = Vec::new();
            let mut i = 1;
            while i < parts.len() {
                if parts[i] == "--size" {
                    i += 2;
                    continue;
                }
                if let Some(id) = parse_session_id(Some(parts[i])) {
                    if !ids.contains(&id) {
                        ids.push(id);
                    }
                } else {
                    eprintln!("Invalid client ID: '{}'", parts[i]);
                    return false;
                }
                i += 1;
            }
            if ids.is_empty() {
                println!("Usage: view <id1> [id2 ...] [--size COLSxROWS]");
                return false;
            }
            let mut valid_ids = Vec::new();
            for id in ids {
                if registry.get_info(id).await.is_some() {
                    valid_ids.push(id);
                } else {
                    eprintln!("Client #{id} is not connected (skipped).");
                }
            }
            if valid_ids.is_empty() {
                return false;
            }
            attach_viewer_grid(registry, streams, viewer, &valid_ids, cols, rows).await;
            println!(
                "Attached multi-client viewer to {:?} ({cols}x{rows}).",
                valid_ids
            );
        }
        "view-all" => {
            let (cols, rows) = parse_size_flag(&parts)
                .unwrap_or((DEFAULT_VIEW_COLS, DEFAULT_VIEW_ROWS));
            let active_streams = streams.list_active().await;
            let ids: Vec<u64> = if !active_streams.is_empty() {
                active_streams.into_iter().map(|s| s.session_id).collect()
            } else {
                registry
                    .list()
                    .await
                    .into_iter()
                    .map(|c| c.session_id)
                    .collect()
            };
            if ids.is_empty() {
                println!("No clients currently connected.");
                return false;
            }
            attach_viewer_grid(registry, streams, viewer, &ids, cols, rows).await;
            println!("Attached multi-client viewer to {:?} ({cols}x{rows}).", ids);
        }
        "view-add" => {
            let Some(session_id) = parse_session_id(parts.get(1).copied()) else {
                println!("Usage: view-add <client_id>");
                return false;
            };
            if registry.get_info(session_id).await.is_none() {
                eprintln!("Client #{session_id} is not connected.");
                return false;
            }
            let mut ids = viewer.watching_sessions().to_vec();
            if !ids.contains(&session_id) {
                ids.push(session_id);
            }
            let (cols, rows) = viewer.viewport_size();
            attach_viewer_grid(registry, streams, viewer, &ids, cols, rows).await;
            println!("Updated live mosaic: {:?}", ids);
        }
        "view-remove" => {
            let Some(session_id) = parse_session_id(parts.get(1).copied()) else {
                println!("Usage: view-remove <client_id>");
                return false;
            };
            let remaining: Vec<u64> = viewer
                .watching_sessions()
                .iter()
                .copied()
                .filter(|&id| id != session_id)
                .collect();
            if remaining.is_empty() {
                viewer.detach().await;
                println!("Closed live terminal viewer.");
            } else {
                let (cols, rows) = viewer.viewport_size();
                attach_viewer_grid(registry, streams, viewer, &remaining, cols, rows).await;
                println!("Updated live mosaic: {:?}", remaining);
            }
        }
        "view-stop" => {
            if !viewer.watching_sessions().is_empty() {
                viewer.detach().await;
                println!("Closed live terminal viewer.");
            } else {
                println!("Terminal viewer is not currently active.");
            }
        }
        "streams" => {
            let active = streams.list_active().await;
            if active.is_empty() {
                println!("No active incoming screen streams.");
            } else {
                println!(
                    "{:<8} {:<10} {:<10} {:<8} {:<12} {:<12} BACKEND",
                    "CLIENT", "STREAM_ID", "FRAMES", "FPS", "RESOLUTION", "TRAFFIC"
                );
                for s in active {
                    println!(
                        "{:<8} {:<10} {:<10} {:<8.1} {:<12} {:<12} {}",
                        s.session_id,
                        s.stream_id,
                        s.frames_received,
                        s.measured_fps,
                        format!("{}x{}", s.width, s.height),
                        format!("{:.1} KiB", s.bytes_received as f64 / 1024.0),
                        s.backend
                    );
                }
            }
        }
        "quit" | "exit" => {
            println!("Shutting down server...");
            return true;
        }
        other => {
            println!("Unknown command '{other}'. Type 'help' to see available commands.");
        }
    }

    false
}

async fn attach_viewer_grid(
    registry: &ClientRegistry,
    streams: &StreamHub,
    viewer: &mut TerminalViewer,
    session_ids: &[u64],
    cols: u16,
    rows: u16,
) {
    let mut targets = Vec::with_capacity(session_ids.len());
    for &sid in session_ids {
        let label = registry
            .get_info(sid)
            .await
            .map(|info| info.hostname)
            .unwrap_or_else(|| "client".to_string());
        let rx = streams.subscribe(sid).await;
        targets.push(WatchTarget {
            session_id: sid,
            label,
            rx,
        });
    }
    viewer.set_sessions(targets, cols, rows).await;
}

fn parse_fps(raw: Option<&str>) -> Result<u8, String> {
    match raw {
        Some(v) => v
            .parse::<u8>()
            .map(|n| n.clamp(1, 30))
            .map_err(|_| format!("Invalid FPS value: '{v}' (expected 1..30)")),
        None => Ok(DEFAULT_STREAM_FPS),
    }
}

fn parse_width(raw: Option<&str>, default: u32) -> Result<u32, String> {
    match raw {
        Some(v) => v
            .parse::<u32>()
            .map(|n| n.max(64))
            .map_err(|_| format!("Invalid max_width value: '{v}'")),
        None => Ok(default),
    }
}

fn parse_size_flag(parts: &[&str]) -> Option<(u16, u16)> {
    let idx = parts.iter().position(|&p| p == "--size")?;
    let spec = parts.get(idx + 1)?;
    let (w, h) = spec.split_once('x').or_else(|| spec.split_once('X'))?;
    let cols = w.parse::<u16>().ok()?;
    let rows = h.parse::<u16>().ok()?;
    Some((cols, rows))
}

fn parse_session_id(arg: Option<&str>) -> Option<u64> {
    arg?.trim_start_matches('#').parse::<u64>().ok()
}

fn truncate(s: &str, max_len: usize) -> String {
    if s.chars().count() <= max_len {
        s.to_string()
    } else {
        let mut out: String = s.chars().take(max_len.saturating_sub(1)).collect();
        out.push('…');
        out
    }
}

fn print_help() {
    println!("Available server commands:");
    println!("  list                                  - list all connected clients");
    println!("  ping <id> | ping-all                  - measure RTT for one or all clients");
    println!("  screenshot <id> [display]             - capture single PNG screenshot (aliases: shot, ss)");
    println!("  screenshot-all                        - request screenshots from all connected clients");
    println!("  stream <id> [fps] [width] [--no-view] - start stream on client & add to live terminal grid");
    println!("  stream-all [fps] [width] [--no-view]  - start streams on ALL clients & open multi-client grid");
    println!("  stream-stop <id> | stream-stop-all    - stop stream on one or all clients");
    println!("  view <id1> [id2 ...] [--size WxH]     - view multiple clients simultaneously in mosaic grid");
    println!("  view-all [--size WxH]                 - view all streaming/connected clients in mosaic grid");
    println!("  view-add <id> | view-remove <id>      - dynamically add/remove a client tile in the grid");
    println!("  view-stop                             - hide live terminal grid (keep streams running)");
    println!("  streams                               - list active incoming screen streams");
    println!("  help                                  - show this help");
    println!("  quit / exit                           - stop server");
}
