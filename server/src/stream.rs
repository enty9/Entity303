use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use tokio::sync::{watch, RwLock};

/// Single decoded-header video frame received from a streaming client over TLS.
#[derive(Debug, Clone)]
pub struct IncomingStreamFrame {
    pub session_id: u64,
    pub stream_id: u64,
    pub sequence: u64,
    pub timestamp_ms: i64,
    pub width: u32,
    pub height: u32,
    pub format: String,
    pub backend: String,
    pub payload: Vec<u8>,
    pub received_at: Instant,
}

/// Latest state broadcast to live terminal viewers or programmatic subscribers.
#[derive(Debug, Clone)]
pub enum StreamState {
    Active(Arc<IncomingStreamFrame>),
    Ended {
        stream_id: u64,
        frames_sent: u64,
        reason: String,
    },
}

/// Live metrics for an active incoming screen stream.
#[derive(Debug, Clone)]
pub struct StreamSummary {
    pub session_id: u64,
    pub stream_id: u64,
    pub frames_received: u64,
    pub bytes_received: u64,
    pub width: u32,
    pub height: u32,
    pub format: String,
    pub backend: String,
    pub measured_fps: f64,
}

struct ClientStreamEntry {
    tx: watch::Sender<Option<StreamState>>,
    active_stream_id: Option<u64>,
    last_ended_stream_id: u64,
    started_at: Instant,
    frames_received: u64,
    bytes_received: u64,
    width: u32,
    height: u32,
    format: String,
    backend: String,
}

impl ClientStreamEntry {
    fn new() -> Self {
        let (tx, _rx) = watch::channel(None);
        Self {
            tx,
            active_stream_id: None,
            last_ended_stream_id: 0,
            started_at: Instant::now(),
            frames_received: 0,
            bytes_received: 0,
            width: 0,
            height: 0,
            format: String::new(),
            backend: String::new(),
        }
    }

    fn summary(&self, session_id: u64) -> Option<StreamSummary> {
        let stream_id = self.active_stream_id?;
        let elapsed = self.started_at.elapsed().as_secs_f64().max(0.001);
        Some(StreamSummary {
            session_id,
            stream_id,
            frames_received: self.frames_received,
            bytes_received: self.bytes_received,
            width: self.width,
            height: self.height,
            format: self.format.clone(),
            backend: self.backend.clone(),
            measured_fps: self.frames_received as f64 / elapsed,
        })
    }
}

/// Central broker distributing incoming live screen stream frames to viewers with latest-frame
/// semantics (no unbounded frame queues).
#[derive(Default)]
pub struct StreamHub {
    entries: RwLock<HashMap<u64, ClientStreamEntry>>,
}

impl StreamHub {
    pub fn new() -> Self {
        Self {
            entries: RwLock::new(HashMap::new()),
        }
    }

    /// Subscribe to the latest stream frames for `session_id`.
    /// Can be called before `StartStream` so the viewer never misses the initial frames.
    pub async fn subscribe(&self, session_id: u64) -> watch::Receiver<Option<StreamState>> {
        let mut map = self.entries.write().await;
        let entry = map.entry(session_id).or_insert_with(ClientStreamEntry::new);
        entry.tx.subscribe()
    }

    /// Publish a freshly received `StreamFrame` from `frame.session_id`.
    /// Late in-flight frames belonging to an already-ended stream are safely ignored.
    pub async fn publish_frame(&self, frame: IncomingStreamFrame) {
        let mut map = self.entries.write().await;
        let entry = map
            .entry(frame.session_id)
            .or_insert_with(ClientStreamEntry::new);

        if frame.stream_id <= entry.last_ended_stream_id {
            return;
        }

        if entry.active_stream_id != Some(frame.stream_id) {
            entry.active_stream_id = Some(frame.stream_id);
            entry.started_at = frame.received_at;
            entry.frames_received = 0;
            entry.bytes_received = 0;
        }

        entry.frames_received += 1;
        entry.bytes_received += frame.payload.len() as u64;
        entry.width = frame.width;
        entry.height = frame.height;
        entry.format.clone_from(&frame.format);
        entry.backend.clone_from(&frame.backend);

        entry
            .tx
            .send_replace(Some(StreamState::Active(Arc::new(frame))));
    }

    /// Notify subscribers that a client's active stream ended cleanly or due to an error.
    pub async fn mark_ended(
        &self,
        session_id: u64,
        stream_id: u64,
        frames_sent: u64,
        reason: String,
    ) {
        let mut map = self.entries.write().await;
        let entry = map.entry(session_id).or_insert_with(ClientStreamEntry::new);
        entry.last_ended_stream_id = entry.last_ended_stream_id.max(stream_id);
        if entry.active_stream_id == Some(stream_id) {
            entry.active_stream_id = None;
        }
        entry.tx.send_replace(Some(StreamState::Ended {
            stream_id,
            frames_sent,
            reason,
        }));
    }

    /// Clean up stream state when a client disconnects.
    pub async fn client_disconnected(&self, session_id: u64) {
        let mut map = self.entries.write().await;
        if let Some(entry) = map.remove(&session_id) {
            let stream_id = entry.active_stream_id.unwrap_or(0);
            entry.tx.send_replace(Some(StreamState::Ended {
                stream_id,
                frames_sent: entry.frames_received,
                reason: "client disconnected".to_string(),
            }));
        }
    }

    /// Return live metrics for all currently active incoming streams.
    pub async fn list_active(&self) -> Vec<StreamSummary> {
        let map = self.entries.read().await;
        let mut list: Vec<StreamSummary> = map
            .iter()
            .filter_map(|(&session_id, entry)| entry.summary(session_id))
            .collect();
        list.sort_by_key(|s| s.session_id);
        list
    }
}
