use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{self, AsyncBufReadExt, BufReader};
use tokio::sync::watch;

use crate::handler::{request_ping, request_screenshot};
use crate::registry::ClientRegistry;

/// Run the interactive operator console on stdin, allowing live commands to connected clients.
pub async fn run_console(
    registry: Arc<ClientRegistry>,
    screenshots_dir: PathBuf,
    command_timeout: Duration,
    shutdown_tx: watch::Sender<bool>,
) {
    print_help();

    let stdin = io::stdin();
    let mut lines = BufReader::new(stdin).lines();

    loop {
        tokio::select! {
            ctrl_c = tokio::signal::ctrl_c() => {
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
                            &screenshots_dir,
                            command_timeout,
                        ).await {
                            let _ = shutdown_tx.send(true);
                            break;
                        }
                    }
                    Ok(None) => {
                        // stdin closed (e.g. non-interactive / daemon mode); keep running until Ctrl+C.
                        if tokio::signal::ctrl_c().await.is_ok() {
                            println!("Shutting down server...");
                        }
                        let _ = shutdown_tx.send(true);
                        break;
                    }
                    Err(err) => {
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
    println!("  list                         - list connected clients");
    println!("  ping <id>                    - send Ping command and measure RTT");
    println!("  screenshot <id> [display]    - request PC screenshot and save PNG (aliases: shot, ss)");
    println!("  screenshot-all               - request screenshots from all connected clients");
    println!("  help                         - show this help");
    println!("  quit / exit                  - stop server");
}
