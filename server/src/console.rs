use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{self, AsyncBufReadExt, BufReader};
use tokio::sync::watch;

use crate::handler::{
    request_create_file, request_launch_file, request_list_directories, request_ping,
    request_screenshot, request_start_camera_stream, request_start_stream,
    request_stop_camera_stream, request_stop_stream, CameraStreamParams, StartStreamParams,
};
use crate::protocol::DirectoryEntry;
use crate::registry::ClientRegistry;
use crate::stream::{StreamHub, StreamSource};
use crate::viewer::{TerminalViewer, ViewerTarget};

const DEFAULT_STREAM_FPS: u8 = 15;
const DEFAULT_STREAM_WIDTH: u32 = 1280;
const DEFAULT_STREAM_HEIGHT: u32 = 720;
const DEFAULT_MULTI_STREAM_FPS: u8 = 10;
const DEFAULT_MULTI_STREAM_WIDTH: u32 = 640;
const DEFAULT_MULTI_STREAM_HEIGHT: u32 = 360;
const DEFAULT_VIEW_COLS: u16 = 100;
const DEFAULT_VIEW_ROWS: u16 = 24;

/// Run the interactive operator console on stdin, allowing live commands and simultaneous
/// multi-client real-time H.264 video viewing in the terminal.
pub async fn run_console(
    registry: Arc<ClientRegistry>,
    streams: Arc<StreamHub>,
    screenshots_dir: PathBuf,
    recordings_dir: PathBuf,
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
                            &recordings_dir,
                            command_timeout,
                        ).await {
                            viewer.detach().await;
                            let _ = shutdown_tx.send(true);
                            break;
                        }
                    }
                    Ok(None) => {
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
#[allow(clippy::too_many_arguments)]
async fn handle_console_command(
    input: &str,
    registry: &Arc<ClientRegistry>,
    streams: &Arc<StreamHub>,
    viewer: &mut TerminalViewer,
    screenshots_dir: &Path,
    recordings_dir: &Path,
    command_timeout: Duration,
) -> bool {
    let parts: Vec<&str> = input.split_whitespace().collect();
    let Some(cmd) = parts.first().copied() else {
        return false;
    };

    match cmd {
        "help" | "?" => print_help(),
        "clear" | "cls" => {
            use std::io::Write as _;
            print!("\x1b[2J\x1b[3J\x1b[H");
            let _ = std::io::stdout().flush();
        }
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
                println!(
                    "Usage: stream <client_id> [fps=15] [WxH | width height] [--record] [--no-view]"
                );
                return false;
            };
            let parsed = match parse_stream_args(
                &parts[2..],
                DEFAULT_STREAM_FPS,
                DEFAULT_STREAM_WIDTH,
                DEFAULT_STREAM_HEIGHT,
            ) {
                Ok(p) => p,
                Err(msg) => {
                    eprintln!("{msg}");
                    return false;
                }
            };

            let _ = streams.subscribe(session_id).await;
            match request_start_stream(
                registry,
                session_id,
                StartStreamParams {
                    fps: parsed.fps,
                    width: parsed.width,
                    height: parsed.height,
                    bitrate_kbps: None,
                    display: None,
                },
                command_timeout,
            )
            .await
            {
                Ok(started) => {
                    if parsed.record {
                        let host = registry
                            .get_info(session_id)
                            .await
                            .map(|c| c.hostname)
                            .unwrap_or_else(|| "client".to_string());
                        match streams
                            .start_recording(session_id, recordings_dir, &host)
                            .await
                        {
                            Ok(path) => {
                                println!("Recording H.264 stream to {}", path.display())
                            }
                            Err(err) => eprintln!("Recording start warning: {err}"),
                        }
                    }
                    if !parsed.no_view {
                        let mut entries = viewer.watching_entries().to_vec();
                        let target = (session_id, StreamSource::Screen);
                        if !entries.contains(&target) {
                            entries.push(target);
                        }
                        let (cols, rows) = viewer.viewport_size();
                        attach_viewer_targets(registry, streams, viewer, &entries, cols, rows)
                            .await;
                    }
                    println!(
                        "Started live {} video stream #{} on client #{} ({}x{} @ {} FPS, backend={}). Active mosaic: {:?}",
                        started.codec,
                        started.stream_id,
                        started.session_id,
                        started.width,
                        started.height,
                        started.fps,
                        started.backend,
                        viewer.watching_entries()
                    );
                }
                Err(err) => eprintln!("StartStream failed: {err}"),
            }
        }
        "camera" | "stream-camera" => {
            let Some(session_id) = parse_session_id(parts.get(1).copied()) else {
                println!(
                    "Usage: camera <client_id> [fps=15] [WxH | width height] [--record] [--no-view]"
                );
                return false;
            };
            let parsed = match parse_stream_args(
                &parts[2..],
                DEFAULT_STREAM_FPS,
                DEFAULT_STREAM_WIDTH,
                DEFAULT_STREAM_HEIGHT,
            ) {
                Ok(p) => p,
                Err(msg) => {
                    eprintln!("{msg}");
                    return false;
                }
            };

            let _ = streams
                .subscribe_source(session_id, StreamSource::Camera)
                .await;
            match request_start_camera_stream(
                registry,
                session_id,
                CameraStreamParams {
                    fps: parsed.fps,
                    width: parsed.width,
                    height: parsed.height,
                    bitrate_kbps: None,
                    device: None,
                },
                command_timeout,
            )
            .await
            {
                Ok(started) => {
                    if parsed.record {
                        let host = registry
                            .get_info(session_id)
                            .await
                            .map(|c| c.hostname)
                            .unwrap_or_else(|| "client".to_string());
                        match streams
                            .start_recording_source(
                                session_id,
                                StreamSource::Camera,
                                recordings_dir,
                                &host,
                            )
                            .await
                        {
                            Ok(path) => {
                                println!("Recording camera H.264 stream to {}", path.display())
                            }
                            Err(err) => eprintln!("Recording start warning: {err}"),
                        }
                    }
                    if !parsed.no_view {
                        let mut entries = viewer.watching_entries().to_vec();
                        let target = (session_id, StreamSource::Camera);
                        if !entries.contains(&target) {
                            entries.push(target);
                        }
                        let (cols, rows) = viewer.viewport_size();
                        attach_viewer_targets(registry, streams, viewer, &entries, cols, rows)
                            .await;
                    }
                    println!(
                        "Started live {} CAMERA stream #{} on client #{} ({}x{} @ {} FPS, backend={}). Active mosaic: {:?}",
                        started.codec,
                        started.stream_id,
                        started.session_id,
                        started.width,
                        started.height,
                        started.fps,
                        started.backend,
                        viewer.watching_entries()
                    );
                }
                Err(err) => eprintln!("StartCameraStream failed: {err}"),
            }
        }
        "stream-all" => {
            let clients = registry.list().await;
            if clients.is_empty() {
                println!("No clients currently connected.");
                return false;
            }
            let parsed = match parse_stream_args(
                &parts[1..],
                DEFAULT_MULTI_STREAM_FPS,
                DEFAULT_MULTI_STREAM_WIDTH,
                DEFAULT_MULTI_STREAM_HEIGHT,
            ) {
                Ok(p) => p,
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
                let host = c.hostname.clone();
                let params = StartStreamParams {
                    fps: parsed.fps,
                    width: parsed.width,
                    height: parsed.height,
                    bitrate_kbps: None,
                    display: None,
                };
                handles.push(tokio::spawn(async move {
                    (
                        sid,
                        host,
                        request_start_stream(&reg, sid, params, command_timeout).await,
                    )
                }));
            }

            let mut started_ids = Vec::new();
            for handle in handles {
                match handle.await {
                    Ok((sid, host, Ok(started))) => {
                        started_ids.push(sid);
                        if parsed.record {
                            let _ = streams
                                .start_recording(sid, recordings_dir, &host)
                                .await;
                        }
                        println!(
                            "  [OK] client #{sid}: {} stream #{} ({}x{} @ {} FPS, backend={})",
                            started.codec,
                            started.stream_id,
                            started.width,
                            started.height,
                            started.fps,
                            started.backend
                        );
                    }
                    Ok((sid, _, Err(err))) => eprintln!("  [ERR] client #{sid}: {err}"),
                    Err(err) => eprintln!("  [ERR] start task failed: {err}"),
                }
            }

            if !parsed.no_view && !started_ids.is_empty() {
                started_ids.sort_unstable();
                let entries: Vec<(u64, StreamSource)> = started_ids
                    .iter()
                    .map(|&sid| (sid, StreamSource::Screen))
                    .collect();
                let (cols, rows) = viewer.viewport_size();
                attach_viewer_targets(registry, streams, viewer, &entries, cols, rows).await;
            }
        }
        "stream-stop" => {
            let Some(session_id) = parse_session_id(parts.get(1).copied()) else {
                println!("Usage: stream-stop <client_id>");
                return false;
            };
            if viewer.is_watching_source(session_id, StreamSource::Screen) {
                let remaining: Vec<(u64, StreamSource)> = viewer
                    .watching_entries()
                    .iter()
                    .copied()
                    .filter(|&(id, src)| !(id == session_id && src == StreamSource::Screen))
                    .collect();
                if remaining.is_empty() {
                    viewer.detach().await;
                } else {
                    let (cols, rows) = viewer.viewport_size();
                    attach_viewer_targets(registry, streams, viewer, &remaining, cols, rows)
                        .await;
                }
            }
            match request_stop_stream(registry, session_id, command_timeout).await {
                Ok(stopped) => {
                    println!(
                        "Stopped stream {:?} on client #{} (chunks sent: {})",
                        stopped.stream_id, stopped.session_id, stopped.frames_sent
                    );
                }
                Err(err) => eprintln!("StopStream failed: {err}"),
            }
        }
        "camera-stop" => {
            let Some(session_id) = parse_session_id(parts.get(1).copied()) else {
                println!("Usage: camera-stop <client_id>");
                return false;
            };
            if viewer.is_watching_source(session_id, StreamSource::Camera) {
                let remaining: Vec<(u64, StreamSource)> = viewer
                    .watching_entries()
                    .iter()
                    .copied()
                    .filter(|&(id, src)| !(id == session_id && src == StreamSource::Camera))
                    .collect();
                if remaining.is_empty() {
                    viewer.detach().await;
                } else {
                    let (cols, rows) = viewer.viewport_size();
                    attach_viewer_targets(registry, streams, viewer, &remaining, cols, rows)
                        .await;
                }
            }
            match request_stop_camera_stream(registry, session_id, command_timeout).await {
                Ok(stopped) => {
                    println!(
                        "Stopped CAMERA stream {:?} on client #{} (chunks sent: {})",
                        stopped.stream_id, stopped.session_id, stopped.frames_sent
                    );
                }
                Err(err) => eprintln!("StopCameraStream failed: {err}"),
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
                        request_stop_camera_stream(&reg, c.session_id, command_timeout).await,
                    )
                }));
            }
            for handle in handles {
                match handle.await {
                    Ok((sid, Ok(stopped), _)) => {
                        println!(
                            "  [OK] client #{sid}: stopped stream {:?} (chunks={})",
                            stopped.stream_id, stopped.frames_sent
                        );
                    }
                    Ok((sid, Err(err), _)) => {
                        if !err.to_string().contains("not connected") {
                            eprintln!("  [ERR] client #{sid}: {err}");
                        }
                    }
                    Err(err) => eprintln!("  [ERR] stop task failed: {err}"),
                }
            }
        }
        "camera-stop-all" => {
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
                        request_stop_camera_stream(&reg, c.session_id, command_timeout).await,
                    )
                }));
            }
            for handle in handles {
                match handle.await {
                    Ok((sid, Ok(stopped))) => {
                        println!(
                            "  [OK] client #{sid}: stopped camera stream {:?} (chunks={})",
                            stopped.stream_id, stopped.frames_sent
                        );
                    }
                    Ok((sid, Err(err))) => eprintln!("  [ERR] client #{sid}: {err}"),
                    Err(err) => eprintln!("  [ERR] stop task failed: {err}"),
                }
            }
        }
        "record" => {
            let Some(session_id) = parse_session_id(parts.get(1).copied()) else {
                println!("Usage: record <client_id>");
                return false;
            };
            let Some(info) = registry.get_info(session_id).await else {
                eprintln!("Client #{session_id} is not connected.");
                return false;
            };
            match streams
                .start_recording(session_id, recordings_dir, &info.hostname)
                .await
            {
                Ok(path) => {
                    println!(
                        "Recording H.264 video from client #{session_id} to {}",
                        path.display()
                    );
                }
                Err(err) => eprintln!("Record failed: {err}"),
            }
        }
        "record-stop" => {
            let Some(session_id) = parse_session_id(parts.get(1).copied()) else {
                println!("Usage: record-stop <client_id>");
                return false;
            };
            match streams.stop_recording(session_id).await {
                Some(rec) => {
                    println!(
                        "Saved H.264 recording for client #{session_id}: {} ({:.1} KiB)",
                        rec.path.display(),
                        rec.bytes_written as f64 / 1024.0
                    );
                }
                None => println!("No active recording for client #{session_id}."),
            }
        }
        "view" => {
            let (cols, rows) =
                parse_size_flag(&parts).unwrap_or((DEFAULT_VIEW_COLS, DEFAULT_VIEW_ROWS));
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
            let entries: Vec<(u64, StreamSource)> = valid_ids
                .iter()
                .map(|&sid| (sid, StreamSource::Screen))
                .collect();
            attach_viewer_targets(registry, streams, viewer, &entries, cols, rows).await;
            println!(
                "Attached multi-client H.264 viewer to {:?} ({cols}x{rows}).",
                valid_ids
            );
        }
        "view-all" => {
            let (cols, rows) =
                parse_size_flag(&parts).unwrap_or((DEFAULT_VIEW_COLS, DEFAULT_VIEW_ROWS));
            let active_streams = streams.list_active().await;
            let entries: Vec<(u64, StreamSource)> = if !active_streams.is_empty() {
                active_streams
                    .into_iter()
                    .map(|s| (s.session_id, s.source))
                    .collect()
            } else {
                registry
                    .list()
                    .await
                    .into_iter()
                    .map(|c| (c.session_id, StreamSource::Screen))
                    .collect()
            };
            if entries.is_empty() {
                println!("No clients currently connected.");
                return false;
            }
            attach_viewer_targets(registry, streams, viewer, &entries, cols, rows).await;
            println!(
                "Attached multi-client H.264 viewer to {:?} ({cols}x{rows}).",
                entries
            );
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
            let mut entries = viewer.watching_entries().to_vec();
            let target = (session_id, StreamSource::Screen);
            if !entries.contains(&target) {
                entries.push(target);
            }
            let (cols, rows) = viewer.viewport_size();
            attach_viewer_targets(registry, streams, viewer, &entries, cols, rows).await;
            println!("Updated live mosaic: {:?}", entries);
        }
        "view-remove" => {
            let Some(session_id) = parse_session_id(parts.get(1).copied()) else {
                println!("Usage: view-remove <client_id>");
                return false;
            };
            let remaining: Vec<(u64, StreamSource)> = viewer
                .watching_entries()
                .iter()
                .copied()
                .filter(|&(id, _)| id != session_id)
                .collect();
            if remaining.is_empty() {
                viewer.detach().await;
                println!("Closed live terminal viewer.");
            } else {
                let (cols, rows) = viewer.viewport_size();
                attach_viewer_targets(registry, streams, viewer, &remaining, cols, rows).await;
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
                println!("No active incoming video streams.");
            } else {
                println!(
                    "{:<8} {:<8} {:<10} {:<10} {:<12} {:<12} {:<8} {:<20} RECORDING",
                    "CLIENT", "SOURCE", "STREAM_ID", "CHUNKS", "BITRATE", "RESOLUTION", "CODEC",
                    "BACKEND"
                );
                for s in active {
                    let rec_col = s
                        .recording_path
                        .as_ref()
                        .map(|p| p.display().to_string())
                        .unwrap_or_else(|| "-".to_string());
                    println!(
                        "{:<8} {:<8} {:<10} {:<10} {:<12} {:<12} {:<8} {:<20} {}",
                        s.session_id,
                        format!("{:?}", s.source).to_lowercase(),
                        s.stream_id,
                        s.chunks_received,
                        format!("{:.0} kbps", s.measured_kbps),
                        format!("{}x{}", s.width, s.height),
                        s.format,
                        s.backend,
                        rec_col
                    );
                }
            }
        }
        "createfile" | "create" | "mkdirfile" => {
            let Some(session_id) = parse_session_id(parts.get(1).copied()) else {
                println!("Usage: createfile <client_id> <path> [content...]");
                return false;
            };
            let Some(path) = parts.get(2).copied() else {
                println!("Usage: createfile <client_id> <path> [content...]");
                return false;
            };
            let content = if parts.len() > 3 {
                Some(parts[3..].join(" "))
            } else {
                None
            };
            match request_create_file(
                registry,
                session_id,
                path.to_string(),
                content,
                command_timeout,
            )
            .await
            {
                Ok(created) => {
                    println!(
                        "Created file on client #{}: {} ({} bytes)",
                        created.session_id, created.path, created.bytes_written
                    );
                }
                Err(err) => eprintln!("CreateFile failed: {err}"),
            }
        }
        "dirs" | "listdirs" | "directories" | "dir" => {
            let Some(session_id) = parse_session_id(parts.get(1).copied()) else {
                println!("Usage: dirs <client_id> [path] [--recursive]");
                return false;
            };
            let mut recursive = false;
            let mut positional: Vec<&str> = Vec::new();
            for arg in &parts[2..] {
                match *arg {
                    "--recursive" | "-r" => recursive = true,
                    other if other.starts_with("--") => {
                        eprintln!("Unknown option: '{other}'");
                        return false;
                    }
                    other => positional.push(other),
                }
            }
            let path = positional.first().map(|s| s.to_string());
            match request_list_directories(
                registry,
                session_id,
                path,
                recursive,
                command_timeout,
            )
            .await
            {
                Ok(listing) => {
                    print_directory_listing(&listing.path, listing.recursive, &listing.entries);
                }
                Err(err) => eprintln!("ListDirectories failed: {err}"),
            }
        }
        "run" | "exec" | "launch" | "launchfile" => {
            let Some(session_id) = parse_session_id(parts.get(1).copied()) else {
                println!("Usage: run <client_id> <path> [args...]");
                return false;
            };
            let Some(path) = parts.get(2).copied() else {
                println!("Usage: run <client_id> <path> [args...]");
                return false;
            };
            let args: Vec<String> = parts[3..].iter().map(|s| (*s).to_string()).collect();
            match request_launch_file(
                registry,
                session_id,
                path.to_string(),
                args,
                command_timeout,
            )
            .await
            {
                Ok(launched) => {
                    println!(
                        "Launched on client #{}: {} (launcher={}, pid={})",
                        launched.session_id,
                        launched.path,
                        launched.launcher,
                        launched
                            .pid
                            .map(|p| p.to_string())
                            .unwrap_or_else(|| "-".to_string())
                    );
                }
                Err(err) => eprintln!("LaunchFile failed: {err}"),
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

struct ParsedStreamArgs {
    fps: u8,
    width: u32,
    height: u32,
    no_view: bool,
    record: bool,
}

/// Parse flexible stream arguments supporting BOTH `WxH` (`1280x720`) AND `width height` (`1280 720`),
/// plus `--record` and `--no-view`. Bitrate and camera device are auto-selected by the client.
fn parse_stream_args(
    args: &[&str],
    default_fps: u8,
    default_w: u32,
    default_h: u32,
) -> Result<ParsedStreamArgs, String> {
    let mut no_view = false;
    let mut record = false;
    let mut positional: Vec<&str> = Vec::new();

    let mut i = 0;
    while i < args.len() {
        match args[i] {
            "--no-view" => no_view = true,
            "--record" => record = true,
            other if other.starts_with("--") => {
                return Err(format!("Unknown option: '{other}'"));
            }
            other => positional.push(other),
        }
        i += 1;
    }

    let mut fps = default_fps;
    let mut width = default_w;
    let mut height = default_h;

    let mut pos_idx = 0;
    // Allow starting directly with WxH (e.g. `stream 1 1280x720`) OR `[fps] [WxH | width height]`.
    if let Some(first) = positional.first() {
        if let Some((w, h)) = parse_resolution_pair(first) {
            width = w;
            height = h;
            pos_idx = 1;
        } else {
            fps = first
                .parse::<u8>()
                .map(|n| n.clamp(1, 60))
                .map_err(|_| format!("Invalid FPS value: '{first}' (expected 1..60)"))?;
            pos_idx = 1;
        }
    }

    let rest = &positional[pos_idx..];
    match rest {
        [] => {}
        [single] => {
            if let Some((w, h)) = parse_resolution_pair(single) {
                width = w;
                height = h;
            } else {
                return Err(format!(
                    "Expected resolution as WxH (e.g. 1280x720) or both width and height (e.g. 1280 720), got '{single}'"
                ));
            }
        }
        [w_raw, h_raw] => {
            width = w_raw
                .parse::<u32>()
                .map_err(|_| format!("Invalid width value: '{w_raw}'"))?;
            height = h_raw
                .parse::<u32>()
                .map_err(|_| format!("Invalid height value: '{h_raw}'"))?;
        }
        _ => {
            return Err("Too many positional arguments. Expected: [fps] [WxH | width height]".into());
        }
    }

    if width < 64 || height < 64 {
        return Err("Resolution width and height must be at least 64 pixels".to_string());
    }

    Ok(ParsedStreamArgs {
        fps,
        width,
        height,
        no_view,
        record,
    })
}

fn parse_resolution_pair(raw: &str) -> Option<(u32, u32)> {
    let (w, h) = raw.split_once('x').or_else(|| raw.split_once('X'))?;
    Some((w.parse::<u32>().ok()?, h.parse::<u32>().ok()?))
}

async fn attach_viewer_targets(
    registry: &ClientRegistry,
    streams: &StreamHub,
    viewer: &mut TerminalViewer,
    entries: &[(u64, StreamSource)],
    cols: u16,
    rows: u16,
) {
    let mut targets = Vec::with_capacity(entries.len());
    for &(sid, source) in entries {
        let host = registry
            .get_info(sid)
            .await
            .map(|info| info.hostname)
            .unwrap_or_else(|| "client".to_string());
        let label = match source {
            StreamSource::Screen => format!("{host} [screen]"),
            StreamSource::Camera => format!("{host} [camera]"),
        };
        let sub = streams.subscribe_source(sid, source).await;
        targets.push(ViewerTarget {
            session_id: sid,
            source,
            label,
            sub,
        });
    }
    viewer.set_targets(targets, cols, rows).await;
}

fn format_size(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    let b = bytes as f64;
    if b < KIB {
        format!("{bytes} B")
    } else if b < KIB * KIB {
        format!("{:.1} KiB", b / KIB)
    } else if b < KIB * KIB * KIB {
        format!("{:.1} MiB", b / (KIB * KIB))
    } else {
        format!("{:.1} GiB", b / (KIB * KIB * KIB))
    }
}

fn print_directory_listing(root: &str, recursive: bool, entries: &[DirectoryEntry]) {
    let dir_count = entries.iter().filter(|e| e.is_dir).count();
    let file_count = entries.len() - dir_count;
    let scope = if recursive { "recursive" } else { "top-level" };
    println!(
        "\x1b[1;36m{root}\x1b[0m \x1b[90m({scope}: \x1b[1;34m{dir_count} dirs\x1b[0m\x1b[90m, \x1b[32m{file_count} files\x1b[0m\x1b[90m)\x1b[0m"
    );
    if entries.is_empty() {
        println!("  \x1b[90m└── (empty)\x1b[0m");
        return;
    }

    if !recursive {
        for (idx, entry) in entries.iter().enumerate() {
            let last = idx + 1 == entries.len();
            let connector = if last { "└──" } else { "├──" };
            if entry.is_dir {
                println!(
                    "  \x1b[90m{connector}\x1b[0m \x1b[1;34m[D] {}/\x1b[0m",
                    entry.name
                );
            } else {
                let size = entry.size_bytes.map(format_size).unwrap_or_default();
                println!(
                    "  \x1b[90m{connector}\x1b[0m \x1b[0;32m[F] {}\x1b[0m \x1b[90m({size})\x1b[0m",
                    entry.name
                );
            }
        }
        return;
    }

    // Build a nested tree from flat relative paths.
    #[derive(Default)]
    struct Node {
        children: Vec<(String, Node)>,
        is_dir: bool,
        size: Option<u64>,
    }
    let mut root_node = Node::default();
    for entry in entries {
        let parts: Vec<&str> = entry
            .relative_path
            .split(['/', '\\'])
            .filter(|p| !p.is_empty())
            .collect();
        if parts.is_empty() {
            continue;
        }
        let mut node = &mut root_node;
        for (i, part) in parts.iter().enumerate() {
            let is_last = i + 1 == parts.len();
            let pos = node.children.iter().position(|(name, _)| name == part);
            let idx = match pos {
                Some(idx) => idx,
                None => {
                    node.children.push((
                        (*part).to_string(),
                        Node {
                            children: Vec::new(),
                            is_dir: if is_last { entry.is_dir } else { true },
                            size: if is_last { entry.size_bytes } else { None },
                        },
                    ));
                    node.children.len() - 1
                }
            };
            if is_last {
                node.children[idx].1.is_dir = entry.is_dir;
                node.children[idx].1.size = entry.size_bytes;
            }
            node = &mut node.children[idx].1;
        }
    }

    fn render(node: &Node, prefix: &str) {
        let len = node.children.len();
        for (i, (name, child)) in node.children.iter().enumerate() {
            let last = i + 1 == len;
            let connector = if last { "└──" } else { "├──" };
            if child.is_dir {
                println!(
                    "{prefix}\x1b[90m{connector}\x1b[0m \x1b[1;34m[D] {name}/\x1b[0m"
                );
            } else {
                let size = child.size.map(format_size).unwrap_or_default();
                println!(
                    "{prefix}\x1b[90m{connector}\x1b[0m \x1b[0;32m[F] {name}\x1b[0m \x1b[90m({size})\x1b[0m"
                );
            }
            let next_prefix = format!("{prefix}{}", if last { "    " } else { "│   " });
            render(child, &next_prefix);
        }
    }
    render(&root_node, "  ");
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
    println!("  list                                                - list all connected clients");
    println!("  ping <id> | ping-all                                - measure RTT for one or all clients");
    println!("  screenshot <id> [display] | screenshot-all          - capture single PNG screenshot(s)");
    println!("  stream <id> [fps] [WxH | W H] [--record] [--no-view]");
    println!("                                                      - start live H.264 video stream & add to terminal grid");
    println!("  stream-all [fps] [WxH | W H] [--record] [--no-view]");
    println!("                                                      - start live H.264 streams on ALL clients");
    println!("  stream-stop <id> | stream-stop-all                  - stop screen video stream on one or all clients");
    println!("  camera <id> [fps] [WxH | W H] [--record] [--no-view]");
    println!("                                                      - start live PC camera H.264 stream & view alongside screen");
    println!("  camera-stop <id> | camera-stop-all                  - stop camera video stream on one or all clients");
    println!("  record <id> | record-stop <id>                      - save live H.264 stream to recordings/*.h264");
    println!("  view <id1> [id2 ...] [--size COLSxROWS]             - view multiple clients simultaneously in mosaic grid");
    println!("  view-all [--size COLSxROWS]                         - view all streaming/connected clients in mosaic grid");
    println!("  view-add <id> | view-remove <id> | view-stop        - manage tiles or hide terminal grid");
    println!("  streams                                             - list active incoming H.264 video streams");
    println!("  createfile <id> <path> [content...]                 - create a file at path on client");
    println!("  dirs <id> [path] [--recursive]                      - list client directories as a pretty tree");
    println!("  run <id> <path> [args...]                           - launch/execute a file or program on client");
    println!("  clear / cls                                         - clear the terminal screen");
    println!("  help                                                - show this help");
    println!("  quit / exit                                         - stop server");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_both_wxh_and_separate_width_height_stream_args() {
        let a = parse_stream_args(&["15", "1280x720"], 10, 640, 360).unwrap();
        assert_eq!((a.fps, a.width, a.height), (15, 1280, 720));

        let b = parse_stream_args(&["20", "800", "600", "--record"], 10, 640, 360).unwrap();
        assert_eq!((b.fps, b.width, b.height, b.record), (20, 800, 600, true));

        let c = parse_stream_args(&["1920x1080", "--no-view"], 15, 1280, 720).unwrap();
        assert_eq!((c.fps, c.width, c.height, c.no_view), (15, 1920, 1080, true));

        assert!(parse_stream_args(&["15", "1280"], 15, 640, 360).is_err());
    }
}
