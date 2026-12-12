use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use chrono::{DateTime, Local};
use tokio::sync::{mpsc, oneshot, Mutex, RwLock};

use crate::protocol::{CommandKind, CommandResult, Frame, MessageHeader};

/// Identity metadata provided by a connecting client during registration.
#[derive(Debug, Clone)]
pub struct ClientMetadata {
    pub client_id: String,
    pub hostname: String,
    pub os: String,
    pub arch: String,
    pub peer_addr: SocketAddr,
}

/// Metadata describing an active client connected over TLS.
#[derive(Debug, Clone)]
pub struct ClientInfo {
    pub session_id: u64,
    pub client_id: String,
    pub hostname: String,
    pub os: String,
    pub arch: String,
    pub peer_addr: SocketAddr,
    pub connected_at: DateTime<Local>,
}

/// Completed response for a dispatched command.
#[derive(Debug, Clone)]
pub struct CommandOutcome {
    pub result: CommandResult,
    pub payload: Vec<u8>,
}

/// Map of in-flight `request_id -> response channel` for a single client connection.
pub type PendingRequests = Arc<Mutex<HashMap<u64, oneshot::Sender<CommandOutcome>>>>;

#[derive(Debug)]
struct ClientHandle {
    info: ClientInfo,
    cmd_tx: mpsc::Sender<Frame>,
    pending: PendingRequests,
}

/// Thread-safe registry of all currently connected clients.
#[derive(Debug, Default)]
pub struct ClientRegistry {
    next_session_id: AtomicU64,
    next_request_id: AtomicU64,
    clients: RwLock<HashMap<u64, ClientHandle>>,
}

impl ClientRegistry {
    pub fn new() -> Self {
        Self {
            next_session_id: AtomicU64::new(1),
            next_request_id: AtomicU64::new(1),
            clients: RwLock::new(HashMap::new()),
        }
    }

    /// Register a newly authenticated client and assign it a monotonically increasing session ID.
    pub async fn register(
        &self,
        meta: ClientMetadata,
        cmd_tx: mpsc::Sender<Frame>,
        pending: PendingRequests,
    ) -> ClientInfo {
        let session_id = self.next_session_id.fetch_add(1, Ordering::Relaxed);
        let info = ClientInfo {
            session_id,
            client_id: meta.client_id,
            hostname: meta.hostname,
            os: meta.os,
            arch: meta.arch,
            peer_addr: meta.peer_addr,
            connected_at: Local::now(),
        };

        self.clients.write().await.insert(
            session_id,
            ClientHandle {
                info: info.clone(),
                cmd_tx,
                pending,
            },
        );

        info
    }

    /// Remove a client session and cancel any in-flight requests awaiting its reply.
    pub async fn unregister(&self, session_id: u64) -> Option<ClientInfo> {
        let removed = self.clients.write().await.remove(&session_id)?;
        removed.pending.lock().await.clear();
        Some(removed.info)
    }

    /// Return a sorted snapshot of all connected clients.
    pub async fn list(&self) -> Vec<ClientInfo> {
        let mut items: Vec<ClientInfo> = self
            .clients
            .read()
            .await
            .values()
            .map(|handle| handle.info.clone())
            .collect();
        items.sort_by_key(|c| c.session_id);
        items
    }

    /// Look up metadata for a specific connected client.
    pub async fn get_info(&self, session_id: u64) -> Option<ClientInfo> {
        self.clients
            .read()
            .await
            .get(&session_id)
            .map(|h| h.info.clone())
    }

    /// Send a command to a connected client over its existing encrypted TCP channel and await
    /// the correlated response within `timeout`.
    pub async fn send_command(
        &self,
        session_id: u64,
        command: CommandKind,
        timeout: Duration,
    ) -> Result<CommandOutcome> {
        let (cmd_tx, pending) = {
            let guard = self.clients.read().await;
            let handle = guard
                .get(&session_id)
                .ok_or_else(|| anyhow!("client #{session_id} is not connected"))?;
            (handle.cmd_tx.clone(), Arc::clone(&handle.pending))
        };

        let request_id = self.next_request_id.fetch_add(1, Ordering::Relaxed);
        let (resp_tx, resp_rx) = oneshot::channel();
        pending.lock().await.insert(request_id, resp_tx);

        let frame = Frame::new(MessageHeader::Command {
            request_id,
            command,
        });

        if let Err(err) = cmd_tx.send(frame).await {
            pending.lock().await.remove(&request_id);
            return Err(anyhow!(
                "failed to enqueue command for client #{session_id}: {err}"
            ));
        }

        match tokio::time::timeout(timeout, resp_rx).await {
            Ok(Ok(outcome)) => Ok(outcome),
            Ok(Err(_)) => {
                pending.lock().await.remove(&request_id);
                Err(anyhow!(
                    "client #{session_id} disconnected while executing request #{request_id}"
                ))
            }
            Err(_) => {
                pending.lock().await.remove(&request_id);
                Err(anyhow!(
                    "request #{request_id} to client #{session_id} timed out after {}s",
                    timeout.as_secs()
                ))
            }
        }
    }
}
