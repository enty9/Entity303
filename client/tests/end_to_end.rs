use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;

use client::commands::CommandExecutor;
use client::screenshot::{CaptureError, CapturedImage, MockCapturer, ScreenCapturer};
use client::session::{run_once, run_with_reconnect, SessionConfig};
use client::tls::build_tls_connector;
use server::certs::generate_bundle;
use server::handler::{
    request_ping, request_screenshot, request_start_stream, request_stop_stream, CommandServer,
};
use server::registry::ClientRegistry;
use server::stream::StreamState;
use server::tls::build_tls_acceptor;
use server::viewer::render_halfblock_ansi;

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

    let executor = Arc::new(CommandExecutor::new(Arc::new(MockCapturer {
        width: 320,
        height: 180,
    })));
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

    // 1. Ping command over encrypted TCP channel.
    let pong = request_ping(&registry, session_id, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(pong.session_id, session_id);
    assert!(pong.client_timestamp_ms > 0);

    // 2. First Screenshot command over the same encrypted channel.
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

    // 3. Second Screenshot command reuses the same persistent TLS channel.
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

    // Graceful shutdown.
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
    // Client has valid CA to trust server, but presents NO client certificate.
    let connector = build_tls_connector(&bundle.ca_cert, None).unwrap();

    let cmd_server =
        CommandServer::bind("127.0.0.1:0", acceptor, shots_dir.path().to_path_buf())
            .await
            .unwrap();
    let addr = cmd_server.local_addr().unwrap();
    let registry = cmd_server.registry();

    let (srv_shutdown_tx, srv_shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(async move { cmd_server.run_accept_loop(srv_shutdown_rx).await });

    let executor = Arc::new(CommandExecutor::new(Arc::new(MockCapturer::default())));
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
    // Client trusts CA B, while server uses CA A.
    let connector = build_tls_connector(&bundle_b.ca_cert, None).unwrap();

    let cmd_server =
        CommandServer::bind("127.0.0.1:0", acceptor, shots_dir.path().to_path_buf())
            .await
            .unwrap();
    let addr = cmd_server.local_addr().unwrap();

    let (srv_shutdown_tx, srv_shutdown_rx) = watch::channel(false);
    let server_task = tokio::spawn(async move { cmd_server.run_accept_loop(srv_shutdown_rx).await });

    let executor = Arc::new(CommandExecutor::new(Arc::new(MockCapturer::default())));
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

    let executor = Arc::new(CommandExecutor::new(Arc::new(FailingCapturer)));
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

    // Channel must remain usable after a command error.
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
async fn live_screen_stream_with_parallel_commands() {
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

    let executor = Arc::new(CommandExecutor::new(Arc::new(MockCapturer {
        width: 320,
        height: 180,
    })));
    let client_cfg = SessionConfig {
        server_addr: addr.to_string(),
        server_name: "localhost".to_string(),
        client_id: "stream-client-1".to_string(),
        hostname: "stream-pc".to_string(),
        reconnect_delay: Duration::from_millis(100),
        max_reconnect_delay: Duration::from_secs(1),
    };
    let (cli_shutdown_tx, cli_shutdown_rx) = watch::channel(false);
    let client_task = tokio::spawn(async move {
        run_with_reconnect(client_cfg, connector, executor, cli_shutdown_rx).await
    });

    let session_id = wait_for_client(&registry).await;
    let mut rx = streams.subscribe(session_id).await;

    let started = request_start_stream(
        &registry,
        session_id,
        10,
        Some(160),
        Some(70),
        None,
        Duration::from_secs(5),
    )
    .await
    .unwrap();
    assert_eq!(started.fps, 10);
    assert_eq!(started.max_width, Some(160));

    // Wait for at least 3 live video frames over the encrypted TLS 1.3 channel.
    let mut received_sequences = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while received_sequences.len() < 3 {
        tokio::time::timeout_at(deadline, rx.changed())
            .await
            .expect("timed out waiting for stream frames")
            .unwrap();
        if let Some(StreamState::Active(frame)) = rx.borrow().clone() {
            assert_eq!(frame.stream_id, started.stream_id);
            assert_eq!(frame.width, 160);
            assert_eq!(frame.height, 90);
            assert_eq!(frame.format, "jpeg");
            assert_eq!(frame.backend, "mock");
            let decoded = image::load_from_memory(&frame.payload).unwrap();
            assert_eq!(decoded.width(), 160);
            assert_eq!(decoded.height(), 90);
            let ansi = render_halfblock_ansi(&frame.payload, 40, 10).unwrap();
            assert!(ansi.contains('▀'));
            received_sequences.push(frame.sequence);
        }
    }
    assert!(received_sequences.windows(2).all(|w| w[1] > w[0]));

    // While streaming is active, run Ping and Screenshot concurrently on the same TLS channel.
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
    assert_eq!(shot.width, 320);
    assert_eq!(shot.height, 180);
    assert!(shot.path.exists());

    let active = streams.list_active().await;
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].session_id, session_id);
    assert!(active[0].frames_received >= 3);

    // Stop the stream and confirm StreamEnded arrives cleanly.
    let stopped = request_stop_stream(&registry, session_id, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(stopped.stream_id, Some(started.stream_id));
    assert!(stopped.frames_sent >= 3);

    let end_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if let Some(StreamState::Ended { stream_id, .. }) = rx.borrow().clone() {
            assert_eq!(stream_id, started.stream_id);
            break;
        }
        tokio::time::timeout_at(end_deadline, rx.changed())
            .await
            .expect("timed out waiting for StreamEnded")
            .unwrap();
    }
    assert!(streams.list_active().await.is_empty());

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

    let executor = Arc::new(CommandExecutor::new(Arc::new(MockCapturer {
        width: 160,
        height: 90,
    })));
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
    let mut rx = streams.subscribe(session_id).await;

    let _ = request_start_stream(
        &registry,
        session_id,
        10,
        Some(160),
        Some(70),
        None,
        Duration::from_secs(5),
    )
    .await
    .unwrap();

    // Wait for first frame, then disconnect client abruptly.
    tokio::time::timeout(Duration::from_secs(5), rx.changed())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(rx.borrow().clone(), Some(StreamState::Active(_))));

    let _ = cli_shutdown_tx.send(true);
    client_task.await.unwrap().unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if matches!(rx.borrow().clone(), Some(StreamState::Ended { .. })) {
            break;
        }
        tokio::time::timeout_at(deadline, rx.changed())
            .await
            .expect("timed out waiting for StreamEnded after client disconnect")
            .unwrap();
    }
    assert!(streams.list_active().await.is_empty());

    let _ = srv_shutdown_tx.send(true);
    server_task.await.unwrap().unwrap();
}
