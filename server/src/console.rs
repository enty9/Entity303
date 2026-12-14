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
use crate::viewer::TerminalViewer;

const DEFAULT_STREAM_FPS: u8 = 5;
const DEFAULT_STREAM_WIDTH: u32 = 640;
const DEFAULT_STREAM_QUALITY: u8 = 70;
const DEFAULT_VIEW_COLS: u16 = 80;
const DEFAULT_VIEW_ROWS: u16 = 20;

/// Run the interactive operator console on stdin, allowing live commands and real-time terminal
/// screen viewing simultaneously.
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
            let no_view = parts.iter().any(|&p| p == "--no-view");
            let numeric_args: Vec<&str> = parts
                .iter()
                .skip(2)
                .copied()
                .filter(|p| !p.starts_with("--"))
                .collect();

            let fps = match numeric_args.first() {
                Some(raw) => match raw.parse::<u8>() {
                    Ok(v) => v.clamp(1, 30),
                    Err(_) => {
                        eprintln!("Invalid FPS value: '{raw}' (expected 1..30)");
                        return false;
                    }
                },
                None => DEFAULT_STREAM_FPS,
            };

            let max_width = match numeric_args.get(1) {
                Some(raw) => match raw.parse::<u32>() {
                    Ok(v) => Some(v.max(64)),
                    Err(_) => {
                        eprintln!("Invalid max_width value: '{raw}'");
                        return false;
                    }
                },
                None => Some(DEFAULT_STREAM_WIDTH),
            };

            let rx = streams.subscribe(session_id).await;
            match request_start_stream(
                registry,
                session_id,
                fps,
                max_width,
                Some(DEFAULT_STREAM_QUALITY),
                None,
                command_timeout,
            )
            .await
            {
                Ok(started) => {
                    if !no_view {
                        viewer
                            .attach(session_id, rx, DEFAULT_VIEW_COLS, DEFAULT_VIEW_ROWS)
                            .await;
                    }
                    println!(
                        "Started live screen stream #{} on client #{} ({} FPS, max_width={:?}). You can keep typing commands here.",
                        started.stream_id, started.session_id, started.fps, started.max_width
                    );
                }
                Err(err) => eprintln!("StartStream failed: {err}"),
            }
        }
        "stream-stop" => {
            let Some(session_id) = parse_session_id(parts.get(1).copied()) else {
                println!("Usage: stream-stop <client_id>");
                return false;
            };
            if viewer.watching_session() == Some(session_id) {
                viewer.detach().await;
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
        "view" => {
            let Some(session_id) = parse_session_id(parts.get(1).copied()) else {
                println!("Usage: view <client_id> [cols=80] [rows=20]");
                return false;
            };
            let cols = parts
                .get(2)
                .and_then(|s| s.parse::<u16>().ok())
                .unwrap_or(DEFAULT_VIEW_COLS);
            let rows = parts
                .get(3)
                .and_then(|s| s.parse::<u16>().ok())
                .unwrap_or(DEFAULT_VIEW_ROWS);

            if registry.get_info(session_id).await.is_none() {
                eprintln!("Client #{session_id} is not connected.");
                return false;
            }
            let rx = streams.subscribe(session_id).await;
            viewer.attach(session_id, rx, cols, rows).await;
            println!("Attached terminal viewer to client #{session_id} ({cols}x{rows}).");
        }
        "view-stop" => {
            if viewer.watching_session().is_some() {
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
    println!("  list                                  - list connected clients");
    println!("  ping <id>                             - send Ping command and measure RTT");
    println!("  screenshot <id> [display]             - capture single PNG screenshot (aliases: shot, ss)");
    println!("  screenshot-all                        - request screenshots from all connected clients");
    println!("  stream <id> [fps] [width] [--no-view] - start live screen stream & view in terminal");
    println!("  stream-stop <id>                      - stop live screen stream on client");
    println!("  view <id> [cols] [rows]               - attach/resize live terminal viewer");
    println!("  view-stop                             - hide live terminal viewer (keep stream running)");
    println!("  streams                               - list active incoming screen streams");
    println!("  help                                  - show this help");
    println!("  quit / exit                           - stop server");
}
