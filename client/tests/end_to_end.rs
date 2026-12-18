use std::future::Future;
use std::pin::Pin;
use std::process::Command as StdCommand;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;

use client::commands::CommandExecutor;
use client::screenshot::{CaptureError, CapturedImage, MockCapturer, ScreenCapturer};
use client::session::{run_once, run_with_reconnect, SessionConfig};
use client::tls::build_tls_connector;
use client::video::MockVideoSource;
use server::certs::generate_bundle;
use server::handler::{
    request_create_file, request_launch_file, request_list_directories, request_ping,
    request_screenshot, request_start_camera_stream, request_start_stream,
    request_stop_camera_stream, request_stop_stream, CameraStreamParams, CommandServer,
    StartStreamParams,
};
use server::registry::ClientRegistry;
use server::stream::{find_h264_sps_offset, StreamEvent, StreamSource};
use server::tls::build_tls_acceptor;
use server::viewer::{
    compose_grid_frame, grid_layout, render_rgb24_lines, TileSnapshot,
};

async fn wait_for_client(registry: &ClientRegistry) -> u64 {
    for _ in 0..100 {
        let clients = registry.list().await;
        if let Some(first) = clients.first() {
            return first.session_id;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("timed out waiting for client to register on server");
}

struct FailingCapturer;

impl ScreenCapturer for FailingCapturer {
    fn capture(
        &self,
        _display: Option<usize>,
    ) -> Pin<Box<dyn Future<Output = Result<CapturedImage, CaptureError>> + Send + '_>> {
        Box::pin(async { Err(CaptureError::Failed("simulated display unavailable".into())) })
    }
}

/// Probe an H.264 Annex-B file using `ffprobe` and return `(codec_name, width, height)`.
fn probe_h264_file(path: &std::path::Path) -> (String, u32, u32) {
    let out = StdCommand::new("ffprobe")
        .args([
            "-hide_banner",
            "-loglevel",
            "error",
            "-show_entries",
            "stream=codec_name,width,height",
            "-of",
            "default=nw=1:nk=1",
            "-f",
            "h264",
        ])
        .arg(path)
        .output()
        .expect("ffprobe must be available in test environment");
    assert!(
        out.status.success(),
        "ffprobe failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8(out.stdout).unwrap();
    let lines: Vec<&str> = text.lines().map(str::trim).filter(|l| !l.is_empty()).collect();
    assert!(lines.len() >= 3, "unexpected ffprobe output: {text:?}");
    (
        lines[0].to_string(),
        lines[1].parse().unwrap(),
        lines[2].parse().unwrap(),
    )
}

/// Decode first raw RGB24 frame from an H.264 Annex-B byte buffer at `dst_w x dst_h`.
fn decode_first_rgb24_frame(h264_bytes: &[u8], dst_w: u32, dst_h: u32) -> Vec<u8> {
    let tmp = tempfile::Builder::new().suffix(".h264").tempfile().unwrap();
    std::fs::write(tmp.path(), h264_bytes).unwrap();
    let out = StdCommand::new("ffmpeg")
        .args([
            "-hide_banner",
            "-loglevel",
            "error",
            "-f",
            "h264",
            "-i",
        ])
        .arg(tmp.path())
        .args([
            "-frames:v",
            "1",
            "-vf",
            &format!("scale={dst_w}:{dst_h}"),
            "-pix_fmt",
            "rgb24",
            "-f",
            "rawvideo",
            "pipe:1",
        ])
        .output()
        .expect("ffmpeg must be available in test environment");
    assert!(
        out.status.success(),
        "ffmpeg decode failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(out.stdout.len(), (dst_w * dst_h * 3) as usize);
    out.stdout
}

#[tokio::test]
async fn mtls_ping_and_screenshot_end_to_end() {
    let certs_dir = tempfile::tempdir().unwrap();
    let shots_dir = tempfile::tempdir().unwrap();

    let bundle = generate_bundle(certs_dir.path(), &[], 7).unwrap();
    let acceptor =
        build_tls_acceptor(&bundle.server_cert, &bundle.server_key, Some(&bundle.ca_cert)).unwrap();
    let connector = build_tls_connector(
        &bundle.ca_cert,
        Some((&bundle.client_cert, &bundle.client_key)),
    )
    .unwrap();

    let cmd_server =
        CommandServer::bind("127.0.0.1:0", acceptor, shots_dir.path().to_path_buf())
            .await
            .unwrap();
    let addr = cmd_server.local_addr().unwrap();
    let registry = cmd_server.registry();

    let (srv_shutdown_tx, srv_shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(async move { cmd_server.run_accept_loop(srv_shutdown_rx).await });

    let executor = Arc::new(CommandExecutor::with_video(
        Arc::new(MockCapturer {
            width: 320,
            height: 180,
        }),
        Arc::new(MockVideoSource),
    ));
    let client_cfg = SessionConfig {
        server_addr: addr.to_string(),
        server_name: "localhost".to_string(),
        client_id: "e2e-client-1".to_string(),
        hostname: "test-pc".to_string(),
        reconnect_delay: Duration::from_millis(100),
        max_reconnect_delay: Duration::from_secs(1),
    };
    let (cli_shutdown_tx, cli_shutdown_rx) = watch::channel(false);
    let client_task = tokio::spawn(async move {
        run_with_reconnect(client_cfg, connector, executor, cli_shutdown_rx).await
    });

    let session_id = wait_for_client(&registry).await;
    let info = registry.get_info(session_id).await.unwrap();
    assert_eq!(info.client_id, "e2e-client-1");
    assert_eq!(info.hostname, "test-pc");

    let pong = request_ping(&registry, session_id, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(pong.session_id, session_id);
    assert!(pong.client_timestamp_ms > 0);

    let shot1 = request_screenshot(
        &registry,
        shots_dir.path(),
        session_id,
        None,
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert_eq!(shot1.width, 320);
    assert_eq!(shot1.height, 180);
    assert_eq!(shot1.format, "png");
    assert_eq!(shot1.backend, "mock");
    assert!(shot1.size_bytes > 100);
    assert!(shot1.path.exists());

    let decoded = image::open(&shot1.path).unwrap();
    assert_eq!(decoded.width(), 320);
    assert_eq!(decoded.height(), 180);

    let shot2 = request_screenshot(
        &registry,
        shots_dir.path(),
        session_id,
        Some(1),
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert!(shot2.path.exists());
    assert_ne!(shot1.path, shot2.path);

    let _ = cli_shutdown_tx.send(true);
    let _ = srv_shutdown_tx.send(true);
    client_task.await.unwrap().unwrap();
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn streams_screen_and_camera_simultaneously_and_runs_file_commands() {
    let certs_dir = tempfile::tempdir().unwrap();
    let shots_dir = tempfile::tempdir().unwrap();
    let work_dir = tempfile::tempdir().unwrap();

    let bundle = generate_bundle(certs_dir.path(), &[], 7).unwrap();
    let acceptor =
        build_tls_acceptor(&bundle.server_cert, &bundle.server_key, Some(&bundle.ca_cert)).unwrap();
    let connector = build_tls_connector(
        &bundle.ca_cert,
        Some((&bundle.client_cert, &bundle.client_key)),
    )
    .unwrap();

    let cmd_server =
        CommandServer::bind("127.0.0.1:0", acceptor, shots_dir.path().to_path_buf())
            .await
            .unwrap();
    let addr = cmd_server.local_addr().unwrap();
    let registry = cmd_server.registry();
    let streams = cmd_server.streams();

    let (srv_shutdown_tx, srv_shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(async move { cmd_server.run_accept_loop(srv_shutdown_rx).await });

    let executor = Arc::new(CommandExecutor::with_video(
        Arc::new(MockCapturer::default()),
        Arc::new(MockVideoSource),
    ));
    let client_cfg = SessionConfig {
        server_addr: addr.to_string(),
        server_name: "localhost".to_string(),
        client_id: "dual-stream-client".to_string(),
        hostname: "dual-pc".to_string(),
        reconnect_delay: Duration::from_millis(100),
        max_reconnect_delay: Duration::from_secs(1),
    };
    let (cli_shutdown_tx, cli_shutdown_rx) = watch::channel(false);
    let client_task = tokio::spawn(async move {
        run_with_reconnect(client_cfg, connector, executor, cli_shutdown_rx).await
    });

    let session_id = wait_for_client(&registry).await;

    // Start screen stream.
    let screen = request_start_stream(
        &registry,
        session_id,
        StartStreamParams {
            fps: 10,
            width: 320,
            height: 180,
            bitrate_kbps: Some(400),
            display: None,
        },
        Duration::from_secs(5),
    )
    .await
    .unwrap();

    // Start camera stream simultaneously (MockVideoSource shared).
    let mut cam_sub = streams
        .subscribe_source(session_id, StreamSource::Camera)
        .await;
    let mut screen_sub = streams
        .subscribe_source(session_id, StreamSource::Screen)
        .await;
    let camera = request_start_camera_stream(
        &registry,
        session_id,
        CameraStreamParams {
            fps: 10,
            width: 256,
            height: 144,
            bitrate_kbps: Some(300),
            device: None,
        },
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert_ne!(screen.stream_id, camera.stream_id);
    assert!(camera.backend.starts_with("camera"));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut got_screen = false;
    let mut got_camera = false;
    while !(got_screen && got_camera) {
        tokio::select! {
            evt = screen_sub.rx.recv() => {
                if let Ok(StreamEvent::Chunk(chunk)) = evt {
                    assert_eq!(chunk.stream_id, screen.stream_id);
                    assert_eq!((chunk.width, chunk.height), (320, 180));
                    got_screen = true;
                }
            }
            evt = cam_sub.rx.recv() => {
                if let Ok(StreamEvent::Chunk(chunk)) = evt {
                    assert_eq!(chunk.stream_id, camera.stream_id);
                    assert_eq!((chunk.width, chunk.height), (256, 144));
                    assert!(chunk.backend.starts_with("camera"));
                    got_camera = true;
                }
            }
            _ = tokio::time::sleep_until(deadline) => {
                panic!("timed out waiting for simultaneous screen + camera H.264 chunks");
            }
        }
    }
    assert_eq!(streams.list_active().await.len(), 2);

    // Stopping screen keeps camera alive.
    let _ = request_stop_stream(&registry, session_id, Duration::from_secs(5))
        .await
        .unwrap();
    let evt = tokio::time::timeout(Duration::from_secs(3), cam_sub.rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(evt, StreamEvent::Chunk(_)));
    let _ = request_stop_camera_stream(&registry, session_id, Duration::from_secs(5))
        .await
        .unwrap();

    // Create a file on the client.
    let file_path = work_dir.path().join("nested").join("hello.txt");
    let created = request_create_file(
        &registry,
        session_id,
        file_path.to_string_lossy().into_owned(),
        Some("hello from server".to_string()),
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert_eq!(created.bytes_written, 17);
    assert_eq!(
        std::fs::read_to_string(&file_path).unwrap(),
        "hello from server"
    );

    // Create nested dirs and list them recursively.
    std::fs::create_dir_all(work_dir.path().join("alpha").join("beta")).unwrap();
    std::fs::write(work_dir.path().join("alpha").join("file.txt"), "x").unwrap();
    let listing = request_list_directories(
        &registry,
        session_id,
        Some(work_dir.path().to_string_lossy().into_owned()),
        true,
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert!(listing.recursive);
    assert!(listing
        .entries
        .iter()
        .any(|e| e.name == "nested" && e.is_dir));
    assert!(listing
        .entries
        .iter()
        .any(|e| e.relative_path == "alpha/beta" && e.is_dir));
    assert!(listing
        .entries
        .iter()
        .any(|e| e.relative_path == "alpha/file.txt" && !e.is_dir));

    // Launch an executable script on the client and verify it ran.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let marker = work_dir.path().join("launched.marker");
        let script = work_dir.path().join("run.sh");
        std::fs::write(
            &script,
            format!("#!/bin/sh\necho launched > \"{}\"\n", marker.display()),
        )
        .unwrap();
        let mut perms = std::fs::metadata(&script).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&script, perms).unwrap();

        let launched = request_launch_file(
            &registry,
            session_id,
            script.to_string_lossy().into_owned(),
            Vec::new(),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert_eq!(launched.launcher, "direct");
        for _ in 0..100 {
            if marker.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(std::fs::read_to_string(&marker).unwrap().trim(), "launched");
    }

    let _ = cli_shutdown_tx.send(true);
    let _ = srv_shutdown_tx.send(true);
    client_task.await.unwrap().unwrap();
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn rejects_unauthenticated_client_when_mtls_enabled() {
    let certs_dir = tempfile::tempdir().unwrap();
    let shots_dir = tempfile::tempdir().unwrap();

    let bundle = generate_bundle(certs_dir.path(), &[], 7).unwrap();
    let acceptor =
        build_tls_acceptor(&bundle.server_cert, &bundle.server_key, Some(&bundle.ca_cert)).unwrap();
    let connector = build_tls_connector(&bundle.ca_cert, None).unwrap();

    let cmd_server =
        CommandServer::bind("127.0.0.1:0", acceptor, shots_dir.path().to_path_buf())
            .await
            .unwrap();
    let addr = cmd_server.local_addr().unwrap();
    let registry = cmd_server.registry();

    let (srv_shutdown_tx, srv_shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(async move { cmd_server.run_accept_loop(srv_shutdown_rx).await });

    let executor = Arc::new(CommandExecutor::with_video(
        Arc::new(MockCapturer::default()),
        Arc::new(MockVideoSource),
    ));
    let client_cfg = SessionConfig {
        server_addr: addr.to_string(),
        server_name: "localhost".to_string(),
        client_id: "unauth-client".to_string(),
        hostname: "rogue-pc".to_string(),
        reconnect_delay: Duration::from_millis(100),
        max_reconnect_delay: Duration::from_secs(1),
    };
    let (_cli_tx, mut cli_rx) = watch::channel(false);

    let res = run_once(&client_cfg, &connector, executor, &mut cli_rx).await;
    assert!(res.is_err(), "mTLS server must reject client without certificate");
    assert!(registry.list().await.is_empty());

    let _ = srv_shutdown_tx.send(true);
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn rejects_server_signed_by_untrusted_ca() {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let shots_dir = tempfile::tempdir().unwrap();

    let bundle_a = generate_bundle(dir_a.path(), &[], 7).unwrap();
    let bundle_b = generate_bundle(dir_b.path(), &[], 7).unwrap();

    let acceptor =
        build_tls_acceptor(&bundle_a.server_cert, &bundle_a.server_key, None).unwrap();
    let connector = build_tls_connector(&bundle_b.ca_cert, None).unwrap();

    let cmd_server =
        CommandServer::bind("127.0.0.1:0", acceptor, shots_dir.path().to_path_buf())
            .await
            .unwrap();
    let addr = cmd_server.local_addr().unwrap();

    let (srv_shutdown_tx, srv_shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(async move { cmd_server.run_accept_loop(srv_shutdown_rx).await });

    let executor = Arc::new(CommandExecutor::with_video(
        Arc::new(MockCapturer::default()),
        Arc::new(MockVideoSource),
    ));
    let client_cfg = SessionConfig {
        server_addr: addr.to_string(),
        server_name: "localhost".to_string(),
        client_id: "wrong-ca-client".to_string(),
        hostname: "test-pc".to_string(),
        reconnect_delay: Duration::from_millis(100),
        max_reconnect_delay: Duration::from_secs(1),
    };
    let (_cli_tx, mut cli_rx) = watch::channel(false);

    let res = run_once(&client_cfg, &connector, executor, &mut cli_rx).await;
    assert!(
        res.is_err(),
        "client must reject server signed by an untrusted CA"
    );

    let _ = srv_shutdown_tx.send(true);
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn screenshot_error_keeps_encrypted_channel_alive() {
    let certs_dir = tempfile::tempdir().unwrap();
    let shots_dir = tempfile::tempdir().unwrap();

    let bundle = generate_bundle(certs_dir.path(), &[], 7).unwrap();
    let acceptor =
        build_tls_acceptor(&bundle.server_cert, &bundle.server_key, Some(&bundle.ca_cert)).unwrap();
    let connector = build_tls_connector(
        &bundle.ca_cert,
        Some((&bundle.client_cert, &bundle.client_key)),
    )
    .unwrap();

    let cmd_server =
        CommandServer::bind("127.0.0.1:0", acceptor, shots_dir.path().to_path_buf())
            .await
            .unwrap();
    let addr = cmd_server.local_addr().unwrap();
    let registry = cmd_server.registry();

    let (srv_shutdown_tx, srv_shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(async move { cmd_server.run_accept_loop(srv_shutdown_rx).await });

    let executor = Arc::new(CommandExecutor::with_video(
        Arc::new(FailingCapturer),
        Arc::new(MockVideoSource),
    ));
    let client_cfg = SessionConfig {
        server_addr: addr.to_string(),
        server_name: "localhost".to_string(),
        client_id: "err-test-client".to_string(),
        hostname: "headless-pc".to_string(),
        reconnect_delay: Duration::from_millis(100),
        max_reconnect_delay: Duration::from_secs(1),
    };
    let (cli_shutdown_tx, cli_shutdown_rx) = watch::channel(false);
    let client_task = tokio::spawn(async move {
        run_with_reconnect(client_cfg, connector, executor, cli_shutdown_rx).await
    });

    let session_id = wait_for_client(&registry).await;

    let err = request_screenshot(
        &registry,
        shots_dir.path(),
        session_id,
        None,
        Duration::from_secs(5),
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("simulated display unavailable"));

    let pong = request_ping(&registry, session_id, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(pong.session_id, session_id);

    let _ = cli_shutdown_tx.send(true);
    let _ = srv_shutdown_tx.send(true);
    client_task.await.unwrap().unwrap();
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn live_h264_video_stream_with_custom_wxh_recording_and_parallel_commands() {
    let certs_dir = tempfile::tempdir().unwrap();
    let shots_dir = tempfile::tempdir().unwrap();
    let rec_dir = tempfile::tempdir().unwrap();

    let bundle = generate_bundle(certs_dir.path(), &[], 7).unwrap();
    let acceptor =
        build_tls_acceptor(&bundle.server_cert, &bundle.server_key, Some(&bundle.ca_cert)).unwrap();
    let connector = build_tls_connector(
        &bundle.ca_cert,
        Some((&bundle.client_cert, &bundle.client_key)),
    )
    .unwrap();

    let cmd_server =
        CommandServer::bind("127.0.0.1:0", acceptor, shots_dir.path().to_path_buf())
            .await
            .unwrap();
    let addr = cmd_server.local_addr().unwrap();
    let registry = cmd_server.registry();
    let streams = cmd_server.streams();

    let (srv_shutdown_tx, srv_shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(async move { cmd_server.run_accept_loop(srv_shutdown_rx).await });

    let executor = Arc::new(CommandExecutor::with_video(
        Arc::new(MockCapturer {
            width: 320,
            height: 180,
        }),
        Arc::new(MockVideoSource),
    ));
    let client_cfg = SessionConfig {
        server_addr: addr.to_string(),
        server_name: "localhost".to_string(),
        client_id: "h264-client-1".to_string(),
        hostname: "video-pc".to_string(),
        reconnect_delay: Duration::from_millis(100),
        max_reconnect_delay: Duration::from_secs(1),
    };
    let (cli_shutdown_tx, cli_shutdown_rx) = watch::channel(false);
    let client_task = tokio::spawn(async move {
        run_with_reconnect(client_cfg, connector, executor, cli_shutdown_rx).await
    });

    let session_id = wait_for_client(&registry).await;
    let mut sub = streams.subscribe(session_id).await;

    // Request explicit custom resolution 400x240 (width AND height) at 15 FPS!
    let started = request_start_stream(
        &registry,
        session_id,
        StartStreamParams {
            fps: 15,
            width: 400,
            height: 240,
            bitrate_kbps: Some(600),
            display: None,
        },
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert_eq!(started.fps, 15);
    assert_eq!(started.width, 400);
    assert_eq!(started.height, 240);
    assert_eq!(started.codec, "h264");

    // Start recording the live H.264 stream to disk.
    let rec_path = streams
        .start_recording(session_id, rec_dir.path(), "video-pc")
        .await
        .unwrap();

    // Collect real H.264 video chunks containing an SPS header over the encrypted TLS 1.3 channel.
    let mut h264_buf = Vec::new();
    let mut chunk_count = 0usize;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while chunk_count < 6 || find_h264_sps_offset(&h264_buf).is_none() {
        let evt = tokio::time::timeout_at(deadline, sub.rx.recv())
            .await
            .expect("timed out waiting for H.264 video chunks")
            .unwrap();
        if let StreamEvent::Chunk(chunk) = evt {
            assert_eq!(chunk.stream_id, started.stream_id);
            assert_eq!(chunk.width, 400);
            assert_eq!(chunk.height, 240);
            assert_eq!(chunk.format, "h264");
            h264_buf.extend_from_slice(&chunk.payload);
            chunk_count += 1;
        }
    }

    // Verify late-joining subscriber receives cached GOP bootstrap immediately.
    let late_sub = streams.subscribe(session_id).await;
    assert!(
        !late_sub.bootstrap.is_empty(),
        "GOP bootstrap cache should contain SPS/keyframe for late-joining viewers"
    );

    // Run Ping and Screenshot concurrently while H.264 video is streaming.
    let pong = request_ping(&registry, session_id, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(pong.session_id, session_id);

    let shot = request_screenshot(
        &registry,
        shots_dir.path(),
        session_id,
        None,
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert!(shot.path.exists());

    // Stop stream and confirm StreamEnded arrives cleanly.
    let stopped = request_stop_stream(&registry, session_id, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(stopped.stream_id, Some(started.stream_id));
    assert!(stopped.frames_sent >= 1);

    let end_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let evt = tokio::time::timeout_at(end_deadline, sub.rx.recv())
            .await
            .expect("timed out waiting for StreamEnded")
            .unwrap();
        if let StreamEvent::Ended { stream_id, .. } = evt {
            assert_eq!(stream_id, started.stream_id);
            break;
        }
    }
    assert!(streams.list_active().await.is_empty());

    // Verify the recorded .h264 file is real H.264 video at the exact requested 400x240!
    let (codec, probed_w, probed_h) = probe_h264_file(&rec_path);
    assert_eq!(codec, "h264");
    assert_eq!((probed_w, probed_h), (400, 240));

    let _ = cli_shutdown_tx.send(true);
    let _ = srv_shutdown_tx.send(true);
    client_task.await.unwrap().unwrap();
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn stream_ends_cleanly_when_client_disconnects() {
    let certs_dir = tempfile::tempdir().unwrap();
    let shots_dir = tempfile::tempdir().unwrap();

    let bundle = generate_bundle(certs_dir.path(), &[], 7).unwrap();
    let acceptor =
        build_tls_acceptor(&bundle.server_cert, &bundle.server_key, Some(&bundle.ca_cert)).unwrap();
    let connector = build_tls_connector(
        &bundle.ca_cert,
        Some((&bundle.client_cert, &bundle.client_key)),
    )
    .unwrap();

    let cmd_server =
        CommandServer::bind("127.0.0.1:0", acceptor, shots_dir.path().to_path_buf())
            .await
            .unwrap();
    let addr = cmd_server.local_addr().unwrap();
    let registry = cmd_server.registry();
    let streams = cmd_server.streams();

    let (srv_shutdown_tx, srv_shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(async move { cmd_server.run_accept_loop(srv_shutdown_rx).await });

    let executor = Arc::new(CommandExecutor::with_video(
        Arc::new(MockCapturer::default()),
        Arc::new(MockVideoSource),
    ));
    let client_cfg = SessionConfig {
        server_addr: addr.to_string(),
        server_name: "localhost".to_string(),
        client_id: "disconnect-stream-client".to_string(),
        hostname: "stream-pc-2".to_string(),
        reconnect_delay: Duration::from_millis(100),
        max_reconnect_delay: Duration::from_secs(1),
    };
    let (cli_shutdown_tx, cli_shutdown_rx) = watch::channel(false);
    let client_task = tokio::spawn(async move {
        run_with_reconnect(client_cfg, connector, executor, cli_shutdown_rx).await
    });

    let session_id = wait_for_client(&registry).await;
    let mut sub = streams.subscribe(session_id).await;

    let _ = request_start_stream(
        &registry,
        session_id,
        StartStreamParams {
            fps: 10,
            width: 320,
            height: 180,
            bitrate_kbps: Some(400),
            display: None,
        },
        Duration::from_secs(5),
    )
    .await
    .unwrap();

    let first = tokio::time::timeout(Duration::from_secs(5), sub.rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(first, StreamEvent::Chunk(_)));

    let _ = cli_shutdown_tx.send(true);
    client_task.await.unwrap().unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let evt = tokio::time::timeout_at(deadline, sub.rx.recv())
            .await
            .expect("timed out waiting for StreamEnded after client disconnect")
            .unwrap();
        if matches!(evt, StreamEvent::Ended { .. }) {
            break;
        }
    }
    assert!(streams.list_active().await.is_empty());

    let _ = srv_shutdown_tx.send(true);
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn multiple_clients_stream_h264_simultaneously_with_distinct_wxh_and_mosaic() {
    let certs_dir = tempfile::tempdir().unwrap();
    let shots_dir = tempfile::tempdir().unwrap();

    let bundle = generate_bundle(certs_dir.path(), &[], 7).unwrap();
    let acceptor =
        build_tls_acceptor(&bundle.server_cert, &bundle.server_key, Some(&bundle.ca_cert)).unwrap();
    let connector = build_tls_connector(
        &bundle.ca_cert,
        Some((&bundle.client_cert, &bundle.client_key)),
    )
    .unwrap();

    let cmd_server =
        CommandServer::bind("127.0.0.1:0", acceptor, shots_dir.path().to_path_buf())
            .await
            .unwrap();
    let addr = cmd_server.local_addr().unwrap();
    let registry = cmd_server.registry();
    let streams = cmd_server.streams();

    let (srv_shutdown_tx, srv_shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(async move { cmd_server.run_accept_loop(srv_shutdown_rx).await });

    // 3 independent clients connecting simultaneously and streaming distinct WxH H.264 resolutions.
    let specs = [
        ("client-alpha", "pc-alpha", 320u32, 240u32),
        ("client-beta", "pc-beta", 400u32, 200u32),
        ("client-gamma", "pc-gamma", 256u32, 144u32),
    ];

    let mut client_shutdowns = Vec::new();
    let mut client_tasks = Vec::new();
    for (cid, host, w, h) in specs {
        let exec = Arc::new(CommandExecutor::with_video(
            Arc::new(MockCapturer {
                width: w,
                height: h,
            }),
            Arc::new(MockVideoSource),
        ));
        let cfg = SessionConfig {
            server_addr: addr.to_string(),
            server_name: "localhost".to_string(),
            client_id: cid.to_string(),
            hostname: host.to_string(),
            reconnect_delay: Duration::from_millis(100),
            max_reconnect_delay: Duration::from_secs(1),
        };
        let (tx, rx) = watch::channel(false);
        let conn = connector.clone();
        client_shutdowns.push(tx);
        client_tasks.push(tokio::spawn(async move {
            run_with_reconnect(cfg, conn, exec, rx).await
        }));
    }

    let mut connected = Vec::new();
    for _ in 0..100 {
        connected = registry.list().await;
        if connected.len() == 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(connected.len(), 3);

    let mut subs = Vec::new();
    for c in &connected {
        let (_, _, req_w, req_h) = specs
            .iter()
            .find(|(_, host, _, _)| *host == c.hostname)
            .copied()
            .unwrap();
        let sub = streams.subscribe(c.session_id).await;
        let started = request_start_stream(
            &registry,
            c.session_id,
            StartStreamParams {
                fps: 10,
                width: req_w,
                height: req_h,
                bitrate_kbps: Some(450),
                display: None,
            },
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert_eq!((started.width, started.height), (req_w, req_h));
        assert_eq!(started.codec, "h264");
        subs.push((c.session_id, c.hostname.clone(), req_w, req_h, sub));
    }

    // Receive live H.264 video from ALL 3 clients simultaneously, decode first frame of each,
    // and compose into a 2x2 ANSI TrueColor mosaic!
    let mut tiles = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    for (sid, host, req_w, req_h, sub) in &mut subs {
        let mut h264_bytes = Vec::new();
        while h264_bytes.len() < 4096 || find_h264_sps_offset(&h264_bytes).is_none() {
            let evt = tokio::time::timeout_at(deadline, sub.rx.recv())
                .await
                .expect("timed out waiting for multi-client H.264 stream")
                .unwrap();
            if let StreamEvent::Chunk(chunk) = evt {
                assert_eq!((chunk.width, chunk.height), (*req_w, *req_h));
                h264_bytes.extend_from_slice(&chunk.payload);
            }
        }
        let rgb = decode_first_rgb24_frame(&h264_bytes, 36, 16);
        let lines = render_rgb24_lines(&rgb, 36, 16, 36, 8);
        assert_eq!(lines.len(), 8);
        tiles.push(TileSnapshot {
            header: format!("#{sid} {host} | {req_w}x{req_h} h264"),
            is_live: true,
            lines,
        });
    }

    let (gc, gr) = grid_layout(tiles.len());
    assert_eq!((gc, gr), (2, 2));
    let mosaic = compose_grid_frame("[LIVE H.264 MULTI-VIEW]", &tiles, gc, gr, 36, 8);
    assert!(mosaic.contains("pc-alpha | 320x240"));
    assert!(mosaic.contains("pc-beta | 400x200"));
    assert!(mosaic.contains("pc-gamma | 256x144"));
    assert!(mosaic.contains("│"));
    assert!(mosaic.contains("─┼─"));

    assert_eq!(streams.list_active().await.len(), 3);

    // Parallel Ping to all 3 clients + Screenshot to pc-beta while all 3 stream H.264 video.
    for c in &connected {
        let pong = request_ping(&registry, c.session_id, Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(pong.session_id, c.session_id);
    }

    let beta = connected.iter().find(|c| c.hostname == "pc-beta").unwrap();
    let shot = request_screenshot(
        &registry,
        shots_dir.path(),
        beta.session_id,
        None,
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert_eq!((shot.width, shot.height), (400, 200));

    // Stop client #1 stream and confirm the other 2 clients continue delivering H.264 chunks.
    let first_id = subs[0].0;
    let _ = request_stop_stream(&registry, first_id, Duration::from_secs(5))
        .await
        .unwrap();

    let end_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let evt = tokio::time::timeout_at(end_deadline, subs[0].4.rx.recv())
            .await
            .unwrap()
            .unwrap();
        if matches!(evt, StreamEvent::Ended { .. }) {
            break;
        }
    }
    assert_eq!(streams.list_active().await.len(), 2);

    // Verify client #2 keeps producing new H.264 chunks.
    let next_evt = tokio::time::timeout(Duration::from_secs(3), subs[1].4.rx.recv())
        .await
        .expect("client #2 should keep streaming H.264 video")
        .unwrap();
    assert!(matches!(next_evt, StreamEvent::Chunk(_)));

    for (sid, _, _, _, _) in subs.iter().skip(1) {
        let _ = request_stop_stream(&registry, *sid, Duration::from_secs(5))
            .await
            .unwrap();
    }
    for tx in client_shutdowns {
        let _ = tx.send(true);
    }
    let _ = srv_shutdown_tx.send(true);
    for t in client_tasks {
        t.await.unwrap().unwrap();
    }
    server_task.await.unwrap().unwrap();
}
