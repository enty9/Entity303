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
use server::handler::{request_ping, request_screenshot, CommandServer};
use server::registry::ClientRegistry;
use server::tls::build_tls_acceptor;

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
