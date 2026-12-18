use std::collections::HashMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use anyhow::{anyhow, Context, Result};
use chrono::Local;
use tokio::sync::{broadcast, RwLock};

const BROADCAST_CAPACITY: usize = 128;
const MAX_GOP_CACHE_BYTES: usize = 2 * 1024 * 1024;

/// Single encoded video chunk (H.264 Annex-B) or image frame received from a streaming client.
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

/// Logical video source lane within a client session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum StreamSource {
    Screen,
    Camera,
}

impl StreamSource {
    /// Derive the lane from the client-provided backend tag (camera backends are prefixed `camera`).
    pub fn from_backend(backend: &str) -> Self {
        if backend.starts_with("camera") {
            Self::Camera
        } else {
            Self::Screen
        }
    }
}

/// Live video event delivered to subscribed terminal viewers or programmatic consumers.
#[derive(Debug, Clone)]
pub enum StreamEvent {
    Chunk(Arc<IncomingStreamFrame>),
    Ended {
        stream_id: u64,
        frames_sent: u64,
        reason: String,
    },
}

/// Subscription handle containing the latest keyframe/GOP bootstrap chunks plus the live channel.
pub struct StreamSubscription {
    pub bootstrap: Vec<Arc<IncomingStreamFrame>>,
    pub rx: broadcast::Receiver<StreamEvent>,
}

/// Live metrics for an active incoming screen video stream.
#[derive(Debug, Clone)]
pub struct StreamSummary {
    pub session_id: u64,
    pub source: StreamSource,
    pub stream_id: u64,
    pub chunks_received: u64,
    pub bytes_received: u64,
    pub width: u32,
    pub height: u32,
    pub format: String,
    pub backend: String,
    pub measured_kbps: f64,
    pub recording_path: Option<PathBuf>,
}

/// Completed video recording summary returned when recording stops.
#[derive(Debug, Clone)]
pub struct RecordingInfo {
    pub path: PathBuf,
    pub bytes_written: u64,
}

struct ActiveRecorder {
    path: PathBuf,
    file: File,
    bytes_written: u64,
}

struct ClientStreamEntry {
    tx: broadcast::Sender<StreamEvent>,
    active_stream_id: Option<u64>,
    last_ended_stream_id: u64,
    started_at: Instant,
    chunks_received: u64,
    bytes_received: u64,
    width: u32,
    height: u32,
    format: String,
    backend: String,
    latest_gop: Vec<Arc<IncomingStreamFrame>>,
    latest_gop_bytes: usize,
    recorder: Option<ActiveRecorder>,
}

impl ClientStreamEntry {
    fn new() -> Self {
        let (tx, _rx) = broadcast::channel(BROADCAST_CAPACITY);
        Self {
            tx,
            active_stream_id: None,
            last_ended_stream_id: 0,
            started_at: Instant::now(),
            chunks_received: 0,
            bytes_received: 0,
            width: 0,
            height: 0,
            format: String::new(),
            backend: String::new(),
            latest_gop: Vec::new(),
            latest_gop_bytes: 0,
            recorder: None,
        }
    }

    fn summary(&self, session_id: u64, source: StreamSource) -> Option<StreamSummary> {
        let stream_id = self.active_stream_id?;
        let elapsed = self.started_at.elapsed().as_secs_f64().max(0.001);
        let measured_kbps = (self.bytes_received as f64 * 8.0) / (elapsed * 1000.0);
        Some(StreamSummary {
            session_id,
            source,
            stream_id,
            chunks_received: self.chunks_received,
            bytes_received: self.bytes_received,
            width: self.width,
            height: self.height,
            format: self.format.clone(),
            backend: self.backend.clone(),
            measured_kbps,
            recording_path: self.recorder.as_ref().map(|r| r.path.clone()),
        })
    }

    fn close_recorder(&mut self) -> Option<RecordingInfo> {
        let mut rec = self.recorder.take()?;
        let _ = rec.file.flush();
        Some(RecordingInfo {
            path: rec.path,
            bytes_written: rec.bytes_written,
        })
    }
}

/// Central broker distributing incoming live H.264 video chunks to terminal viewers (with GOP
/// bootstrap caching for instant late-join decoding) and optional `.h264` disk recorders.
#[derive(Default)]
pub struct StreamHub {
    entries: RwLock<HashMap<(u64, StreamSource), ClientStreamEntry>>,
    session_txs: RwLock<HashMap<u64, broadcast::Sender<StreamEvent>>>,
}

impl StreamHub {
    pub fn new() -> Self {
        Self {
            entries: RwLock::new(HashMap::new()),
            session_txs: RwLock::new(HashMap::new()),
        }
    }

    /// Subscribe to the live screen video stream for `session_id`, receiving the cached latest GOP
    /// bootstrap chunks immediately followed by live chunks.
    ///
    /// For a session with only a camera stream active, camera chunks are delivered as well.
    pub async fn subscribe(&self, session_id: u64) -> StreamSubscription {
        let bootstrap = {
            let map = self.entries.read().await;
            let primary = map.get(&(session_id, StreamSource::Screen)).and_then(|e| {
                (e.active_stream_id.is_some()).then(|| e.latest_gop.clone())
            });
            primary
                .or_else(|| {
                    map.get(&(session_id, StreamSource::Camera)).and_then(|e| {
                        (e.active_stream_id.is_some()).then(|| e.latest_gop.clone())
                    })
                })
                .unwrap_or_default()
        };
        let mut txs = self.session_txs.write().await;
        let tx = txs
            .entry(session_id)
            .or_insert_with(|| broadcast::channel(BROADCAST_CAPACITY).0);
        let rx = tx.subscribe();
        StreamSubscription { bootstrap, rx }
    }

    /// Subscribe to a specific video source lane (screen or camera) for `session_id`.
    pub async fn subscribe_source(
        &self,
        session_id: u64,
        source: StreamSource,
    ) -> StreamSubscription {
        let mut map = self.entries.write().await;
        let entry = map
            .entry((session_id, source))
            .or_insert_with(ClientStreamEntry::new);
        let bootstrap = if entry.active_stream_id.is_some() {
            entry.latest_gop.clone()
        } else {
            Vec::new()
        };
        let rx = entry.tx.subscribe();
        StreamSubscription { bootstrap, rx }
    }

    /// Publish a freshly received `StreamFrame` from `frame.session_id`.
    /// Late in-flight chunks belonging to an already-ended stream are safely ignored.
    pub async fn publish_frame(&self, frame: IncomingStreamFrame) {
        let source = StreamSource::from_backend(&frame.backend);
        let session_id = frame.session_id;
        let mut map = self.entries.write().await;
        let entry = map
            .entry((session_id, source))
            .or_insert_with(ClientStreamEntry::new);

        if frame.stream_id <= entry.last_ended_stream_id {
            return;
        }

        if entry.active_stream_id != Some(frame.stream_id) {
            entry.active_stream_id = Some(frame.stream_id);
            entry.started_at = frame.received_at;
            entry.chunks_received = 0;
            entry.bytes_received = 0;
            entry.latest_gop.clear();
            entry.latest_gop_bytes = 0;
        }

        entry.chunks_received += 1;
        entry.bytes_received += frame.payload.len() as u64;
        entry.width = frame.width;
        entry.height = frame.height;
        entry.format.clone_from(&frame.format);
        entry.backend.clone_from(&frame.backend);

        // Write to active disk recording if enabled.
        if let Some(rec) = entry.recorder.as_mut() {
            if rec.file.write_all(&frame.payload).is_ok() {
                rec.bytes_written += frame.payload.len() as u64;
            }
        }

        let arc_frame = Arc::new(frame);

        // Update GOP bootstrap cache for H.264 Annex-B so late-joining viewers lock on fast.
        if arc_frame.format == "h264" {
            if let Some(sps_offset) = find_h264_sps_offset(&arc_frame.payload) {
                entry.latest_gop.clear();
                entry.latest_gop_bytes = 0;
                let trimmed = if sps_offset == 0 {
                    Arc::clone(&arc_frame)
                } else {
                    let mut cloned = (*arc_frame).clone();
                    cloned.payload = cloned.payload[sps_offset..].to_vec();
                    Arc::new(cloned)
                };
                entry.latest_gop_bytes = trimmed.payload.len();
                entry.latest_gop.push(trimmed);
            } else if !entry.latest_gop.is_empty()
                && entry.latest_gop_bytes + arc_frame.payload.len() <= MAX_GOP_CACHE_BYTES
            {
                entry.latest_gop_bytes += arc_frame.payload.len();
                entry.latest_gop.push(Arc::clone(&arc_frame));
            }
        } else {
            // For single-image formats (JPEG/PNG), keep only the latest frame.
            entry.latest_gop.clear();
            entry.latest_gop_bytes = arc_frame.payload.len();
            entry.latest_gop.push(Arc::clone(&arc_frame));
        }

        let _ = entry.tx.send(StreamEvent::Chunk(Arc::clone(&arc_frame)));
        drop(map);
        let txs = self.session_txs.read().await;
        if let Some(tx) = txs.get(&session_id) {
            let _ = tx.send(StreamEvent::Chunk(arc_frame));
        }
    }

    /// Start recording the incoming screen H.264 video stream of `session_id` to `recordings_dir`.
    pub async fn start_recording(
        &self,
        session_id: u64,
        recordings_dir: &Path,
        hostname: &str,
    ) -> Result<PathBuf> {
        self.start_recording_source(session_id, StreamSource::Screen, recordings_dir, hostname)
            .await
    }

    /// Start recording the incoming H.264 video stream of a specific `source` lane.
    pub async fn start_recording_source(
        &self,
        session_id: u64,
        source: StreamSource,
        recordings_dir: &Path,
        hostname: &str,
    ) -> Result<PathBuf> {
        fs::create_dir_all(recordings_dir).with_context(|| {
            format!(
                "failed to create recordings directory {}",
                recordings_dir.display()
            )
        })?;

        let safe_host: String = hostname
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
            .take(40)
            .collect();
        let safe_host = if safe_host.is_empty() {
            "client".to_string()
        } else {
            safe_host
        };

        let prefix = match source {
            StreamSource::Screen => "video",
            StreamSource::Camera => "camera",
        };
        let timestamp = Local::now().format("%Y%m%d_%H%M%S_%3f");
        let path = recordings_dir.join(format!(
            "{prefix}-client-{session_id}-{safe_host}-{timestamp}.h264"
        ));

        let mut file = File::create(&path)
            .with_context(|| format!("failed to create recording file {}", path.display()))?;

        let mut map = self.entries.write().await;
        let entry = map
            .entry((session_id, source))
            .or_insert_with(ClientStreamEntry::new);
        if entry.recorder.is_some() {
            return Err(anyhow!(
                "recording is already active for client #{session_id} ({source:?})"
            ));
        }

        let mut bytes_written = 0u64;
        if entry.active_stream_id.is_some() && entry.format == "h264" {
            for chunk in &entry.latest_gop {
                file.write_all(&chunk.payload)?;
                bytes_written += chunk.payload.len() as u64;
            }
        }

        entry.recorder = Some(ActiveRecorder {
            path: path.clone(),
            file,
            bytes_written,
        });

        Ok(path)
    }

    /// Stop an active screen video recording for `session_id` and flush the `.h264` file.
    pub async fn stop_recording(&self, session_id: u64) -> Option<RecordingInfo> {
        self.stop_recording_source(session_id, StreamSource::Screen)
            .await
    }

    /// Stop an active video recording on a specific `source` lane.
    pub async fn stop_recording_source(
        &self,
        session_id: u64,
        source: StreamSource,
    ) -> Option<RecordingInfo> {
        let mut map = self.entries.write().await;
        map.get_mut(&(session_id, source))?.close_recorder()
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
        let key = map
            .iter()
            .find(|((sid, _), entry)| {
                *sid == session_id && entry.active_stream_id == Some(stream_id)
            })
            .map(|(key, _)| *key)
            .or_else(|| {
                if map.contains_key(&(session_id, StreamSource::Screen)) {
                    Some((session_id, StreamSource::Screen))
                } else if map.contains_key(&(session_id, StreamSource::Camera)) {
                    Some((session_id, StreamSource::Camera))
                } else {
                    None
                }
            })
            .unwrap_or((session_id, StreamSource::Screen));
        let entry = map.entry(key).or_insert_with(ClientStreamEntry::new);
        entry.last_ended_stream_id = entry.last_ended_stream_id.max(stream_id);
        if entry.active_stream_id == Some(stream_id) {
            entry.active_stream_id = None;
            entry.latest_gop.clear();
            entry.latest_gop_bytes = 0;
            let _ = entry.close_recorder();
        }
        let _ = entry.tx.send(StreamEvent::Ended {
            stream_id,
            frames_sent,
            reason: reason.clone(),
        });
        drop(map);
        let txs = self.session_txs.read().await;
        if let Some(tx) = txs.get(&session_id) {
            let _ = tx.send(StreamEvent::Ended {
                stream_id,
                frames_sent,
                reason,
            });
        }
    }

    /// Clean up stream state and flush any active recording when a client disconnects.
    pub async fn client_disconnected(&self, session_id: u64) {
        let mut map = self.entries.write().await;
        let keys: Vec<(u64, StreamSource)> = map
            .keys()
            .filter(|(sid, _)| *sid == session_id)
            .copied()
            .collect();
        let mut ended_events = Vec::new();
        for key in keys {
            if let Some(mut entry) = map.remove(&key) {
                let stream_id = entry.active_stream_id.unwrap_or(0);
                let _ = entry.close_recorder();
                let event = StreamEvent::Ended {
                    stream_id,
                    frames_sent: entry.chunks_received,
                    reason: "client disconnected".to_string(),
                };
                let _ = entry.tx.send(event.clone());
                ended_events.push(event);
            }
        }
        drop(map);
        let mut txs = self.session_txs.write().await;
        if let Some(tx) = txs.remove(&session_id) {
            for event in ended_events {
                let _ = tx.send(event);
            }
        }
    }

    /// Return live metrics for all currently active incoming streams.
    pub async fn list_active(&self) -> Vec<StreamSummary> {
        let map = self.entries.read().await;
        let mut list: Vec<StreamSummary> = map
            .iter()
            .filter_map(|(&(session_id, source), entry)| entry.summary(session_id, source))
            .collect();
        list.sort_by_key(|s| (s.session_id, s.source));
        list
    }
}

/// Locate the start of an H.264 Annex-B SPS NAL unit (`00 00 00 01 67` or `00 00 01 67`).
pub fn find_h264_sps_offset(bytes: &[u8]) -> Option<usize> {
    if bytes.len() < 4 {
        return None;
    }
    let mut i = 0;
    while i + 3 < bytes.len() {
        if bytes[i] == 0 && bytes[i + 1] == 0 {
            if bytes[i + 2] == 1 && i + 3 < bytes.len() && (bytes[i + 3] & 0x1F) == 7 {
                return Some(i);
            }
            if i + 4 < bytes.len()
                && bytes[i + 2] == 0
                && bytes[i + 3] == 1
                && (bytes[i + 4] & 0x1F) == 7
            {
                return Some(i);
            }
        }
        i += 1;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn locates_h264_annexb_sps_start_codes() {
        let data = [0x11, 0x22, 0x00, 0x00, 0x00, 0x01, 0x67, 0x42, 0x00];
        assert_eq!(find_h264_sps_offset(&data), Some(2));

        let short = [0x00, 0x00, 0x01, 0x27, 0x42];
        assert_eq!(find_h264_sps_offset(&short), Some(0));

        let no_sps = [0x00, 0x00, 0x00, 0x01, 0x41, 0x9A];
        assert_eq!(find_h264_sps_offset(&no_sps), None);
    }
}
