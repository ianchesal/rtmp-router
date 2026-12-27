//! The null destination: measures the stream, and optionally records it to an FLV file.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use tokio::fs::File;
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::sync::watch;
use tokio::time::{MissedTickBehavior, interval};
use tokio_util::sync::CancellationToken;

use super::{OutputTask, Supervisor};
use crate::config::{Destination, DestinationKind};
use crate::hub::{HubState, Phase, SharedHub, SharedQueue, lock};
use crate::media::{FrameKind, MediaFrame};
use crate::presets::{CodecRules, network_presets};
use crate::queue::QueueLimits;
use crate::status::{DestState, REFRESH_INTERVAL, RateMeter, StatusBoard, StreamInfoView};
use crate::stream_info::StreamInfo;
use crate::verdict::evaluate;

/// Version 1, audio and video, a 9 byte header, then the first previous-tag size.
const FLV_HEADER: &[u8] = b"FLV\x01\x05\0\0\0\x09\0\0\0\0";
/// AMF0 `"@setDataFrame"`, a command to RTMP servers which has no place in a file.
const SET_DATA_FRAME: &[u8] = b"\x02\0\x0d@setDataFrame";

pub fn spawn_null(
    dest: &Destination,
    hub: SharedHub,
    hub_rx: watch::Receiver<HubState>,
    status: StatusBoard,
) -> OutputTask {
    let record_path = match &dest.kind {
        DestinationKind::Null { record_path } => record_path.clone(),
        DestinationKind::Rtmp { .. } => None,
    };
    let limits = QueueLimits {
        max_ms: dest.limits.queue_max_ms,
        max_bytes: dest.limits.queue_max_bytes,
    };
    let queue = lock(&hub).subscribe(&dest.name, limits);
    let bytes_sent = Arc::new(AtomicU64::new(0));
    let supervisor = Supervisor::new(dest, Arc::clone(&hub), Arc::clone(&queue), status.clone());
    let (name, rules) = (dest.name.clone(), dest.rules.clone());
    supervisor.spawn(move |cancel, _after_panic| {
        let output = NullOutput {
            name: name.clone(),
            record_path: record_path.clone(),
            rules: rules.clone(),
            hub: Arc::clone(&hub),
            hub_rx: hub_rx.clone(),
            queue: Arc::clone(&queue),
            status: status.clone(),
            recorder: None,
            video: RateMeter::default(),
            audio: RateMeter::default(),
            bytes_sent: Arc::clone(&bytes_sent),
        };
        output.run(cancel)
    })
}

struct NullOutput {
    name: String,
    record_path: Option<PathBuf>,
    rules: CodecRules,
    hub: SharedHub,
    hub_rx: watch::Receiver<HubState>,
    queue: Arc<SharedQueue>,
    status: StatusBoard,
    recorder: Option<FlvWriter>,
    video: RateMeter,
    audio: RateMeter,
    /// Outlives a panic, as do the totals in the queue.
    bytes_sent: Arc<AtomicU64>,
}

impl NullOutput {
    async fn run(mut self, cancel: CancellationToken) {
        loop {
            // After a panic the status is still that of a stream.
            if !is_streamable(&self.hub_rx.borrow()) {
                self.status
                    .update(&self.name, |s| s.state = DestState::Idle);
            }
            tokio::select! {
                biased;
                () = cancel.cancelled() => break,
                state = self.hub_rx.wait_for(is_streamable) => if state.is_err() {
                    break;
                },
            }
            if let Some((generation, burst)) = self.begin() {
                self.stream(generation, burst, &cancel).await;
                self.end().await;
            }
        }
        lock(&self.hub).unsubscribe(&self.name);
    }

    /// Joins the stream: its generation, and the frames to start with. Later
    /// ones arrive in the queue. `None` if the stream has just gone away.
    fn begin(&self) -> Option<(u64, Vec<MediaFrame>)> {
        // Holding the hub, no frame can fall between the burst and the queue.
        let hub = lock(&self.hub);
        let generation = {
            let state = self.hub_rx.borrow();
            is_streamable(&state).then_some(state.generation)?
        };
        Some((generation, self.queue.join(&hub)))
    }

    /// Consumes the stream until it ends, restarts or the output is cancelled.
    async fn stream(
        &mut self,
        generation: u64,
        burst: Vec<MediaFrame>,
        cancel: &CancellationToken,
    ) {
        tracing::info!(destination = %self.name, "null output started");
        self.status.update(&self.name, |s| s.last_error = None);
        self.start_recording().await;
        for frame in &burst {
            self.consume(frame).await;
        }
        let mut refresh = interval(REFRESH_INTERVAL);
        refresh.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            while let Some(frame) = self.pop() {
                // Checked after the pop: the hub announces a new generation
                // before queueing its first frame.
                if !self.is_current(generation) {
                    return;
                }
                self.consume(&frame).await;
            }
            if !self.is_current(generation) {
                return;
            }
            tokio::select! {
                () = cancel.cancelled() => return,
                () = self.queue.notify.notified() => {}
                changed = self.hub_rx.changed() => if changed.is_err() {
                    return;
                },
                _ = refresh.tick() => self.refresh().await,
            }
        }
    }

    /// Leaves the stream and discards what is still queued.
    async fn end(&mut self) {
        self.queue.leave(&self.hub);
        self.flush_recording().await;
        self.recorder = None;
        self.video = RateMeter::default();
        self.audio = RateMeter::default();
        let dropped = self.queue.dropped.load(Ordering::Relaxed);
        self.status.update(&self.name, |s| {
            s.go_offline(DestState::Idle);
            s.dropped_frames = dropped;
            s.bytes_sent = self.bytes_sent.load(Ordering::Relaxed);
            s.verdict = None;
            s.preset_verdicts = None;
        });
        tracing::info!(destination = %self.name, "null output stopped");
    }

    fn pop(&self) -> Option<MediaFrame> {
        lock(&self.queue.queue).pop()
    }

    fn is_current(&mut self, generation: u64) -> bool {
        let state = self.hub_rx.borrow_and_update();
        state.phase != Phase::Idle && state.generation == generation
    }

    async fn consume(&mut self, frame: &MediaFrame) {
        #[cfg(test)]
        assert_ne!(frame.payload, super::PANIC_FRAME);
        let len = frame.payload.len();
        self.bytes_sent.fetch_add(len as u64, Ordering::Relaxed);
        if !frame.is_sequence_header {
            match frame.kind {
                FrameKind::Video => self.video.add(Instant::now(), len),
                FrameKind::Audio => self.audio.add(Instant::now(), len),
                FrameKind::Data => {}
            }
        }
        if let Some(recorder) = &mut self.recorder
            && let Err(error) = recorder.write(frame).await
        {
            self.recording_failed(&error);
        }
    }

    async fn refresh(&mut self) {
        self.flush_recording().await;
        let now = Instant::now();
        let (video_kbps, fps) = (self.video.kbps(now), self.video.fps(now));
        let audio_kbps = self.audio.kbps(now);
        let (queue_ms, queue_bytes) = {
            let queue = lock(&self.queue.queue);
            (queue.span_ms(), queue.bytes())
        };
        let dropped = self.queue.dropped.load(Ordering::Relaxed);
        let info = self.hub_rx.borrow().info.clone();
        self.judge(&info);
        let detected = StreamInfoView::from(&info);
        self.status.update(&self.name, |s| {
            s.state = DestState::Publishing;
            s.video_kbps = video_kbps;
            s.audio_kbps = audio_kbps;
            s.fps = fps;
            s.queue_ms = queue_ms;
            s.queue_bytes = queue_bytes;
            s.dropped_frames = dropped;
            s.bytes_sent = self.bytes_sent.load(Ordering::Relaxed);
            s.detected = Some(detected);
        });
    }

    /// Shows how this destination, and each network preset, judge the stream.
    fn judge(&self, info: &StreamInfo) {
        let verdict = evaluate(info, &self.rules, &self.name);
        self.status.set_verdict(&self.name, verdict, info);
        let presets = network_presets()
            .iter()
            .map(|p| {
                let verdict = evaluate(info, &(p.rules)(), p.name);
                (p.name.to_owned(), verdict.view())
            })
            .collect();
        self.status
            .update(&self.name, |s| s.preset_verdicts = Some(presets));
    }

    /// Replaces any earlier recording.
    async fn start_recording(&mut self) {
        let Some(path) = &self.record_path else {
            return;
        };
        match FlvWriter::create(path).await {
            Ok(recorder) => self.recorder = Some(recorder),
            Err(error) => self.recording_failed(&error),
        }
    }

    async fn flush_recording(&mut self) {
        if let Some(recorder) = &mut self.recorder
            && let Err(error) = recorder.file.flush().await
        {
            self.recording_failed(&error);
        }
    }

    /// The output carries on without the recording.
    fn recording_failed(&mut self, error: &io::Error) {
        self.recorder = None;
        tracing::error!(destination = %self.name, %error, "recording failed");
        self.status.update(&self.name, |s| {
            s.last_error = Some(format!("recording failed: {error}"));
        });
    }
}

fn is_streamable(state: &HubState) -> bool {
    state.phase != Phase::Idle && state.ready
}

struct FlvWriter {
    file: BufWriter<File>,
}

impl FlvWriter {
    async fn create(path: &Path) -> io::Result<FlvWriter> {
        let mut file = BufWriter::new(File::create(path).await?);
        file.write_all(FLV_HEADER).await?;
        Ok(FlvWriter { file })
    }

    async fn write(&mut self, frame: &MediaFrame) -> io::Result<()> {
        let mut payload = &frame.payload[..];
        let tag_type = match frame.kind {
            FrameKind::Audio => 8,
            FrameKind::Video => 9,
            FrameKind::Data => {
                payload = payload.strip_prefix(SET_DATA_FRAME).unwrap_or(payload);
                18
            }
        };
        // An RTMP message length has 24 bits too, so this can't truncate.
        let len = payload.len() as u32;
        let [_, len_bytes @ ..] = len.to_be_bytes();
        let [ts_extended, ts_low @ ..] = frame.timestamp.to_be_bytes();
        let mut header = [0; 11];
        header[0] = tag_type;
        header[1..4].copy_from_slice(&len_bytes);
        header[4..7].copy_from_slice(&ts_low);
        header[7] = ts_extended;
        self.file.write_all(&header).await?;
        self.file.write_all(payload).await?;
        let tag_size = header.len() as u32 + len;
        self.file.write_all(&tag_size.to_be_bytes()).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::Duration;

    use bytes::Bytes;
    use rtmp_core::amf0::{self, Amf0Value};

    use super::*;
    use crate::config::Config;
    use crate::hub::Hub;

    const AAC_HEADER: &[u8] = &[0xaf, 0, 0x12];

    struct Setup {
        hub: SharedHub,
        status: StatusBoard,
        task: OutputTask,
        path: PathBuf,
    }

    /// A null output recording to a file, on a hub of its own.
    fn setup(name: &str) -> Setup {
        let path = std::env::temp_dir().join(format!("{name}-{}.flv", std::process::id()));
        let toml = format!(
            "[ingest]\nkey_env = \"K\"\n\
             [[destination]]\nname = \"test\"\npreset = \"null\"\nrecord_path = {path:?}\n"
        );
        let config = Config::from_toml_str(&toml, &|_| Some("test-key".into())).unwrap();
        let (hub, hub_rx) = Hub::new(1 << 20);
        let hub = Arc::new(Mutex::new(hub));
        let status = StatusBoard::new(&config.destinations);
        let dest = &config.destinations[0];
        let task = spawn_null(dest, Arc::clone(&hub), hub_rx, status.clone());
        Setup {
            hub,
            status,
            task,
            path,
        }
    }

    impl Setup {
        /// Starts a publish whose AVC header and keyframe both hold `id`.
        fn publish(&self, id: u8, ts: u32) {
            let mut hub = lock(&self.hub);
            hub.publish_start();
            let video = |packet_type| Bytes::from(vec![0x17, packet_type, 0, 0, 0, id]);
            hub.on_video(ts, video(0)).unwrap();
            hub.on_audio(ts, Bytes::from_static(AAC_HEADER));
            hub.on_video(ts, video(1)).unwrap();
        }

        async fn wait(&self, state: DestState, bytes_sent: u64) {
            let reached = async {
                loop {
                    let dest = self.status.report().destinations.remove(0);
                    if dest.state == state && dest.bytes_sent == bytes_sent {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(5), reached)
                .await
                .expect("output reaches the expected status");
        }

        /// Stops the output and returns the type, timestamp and body of each recorded tag.
        async fn finish(self) -> Vec<(u8, u32, Vec<u8>)> {
            self.task.stop().await;
            let file = std::fs::read(&self.path).unwrap();
            std::fs::remove_file(&self.path).unwrap();
            let mut rest = file.strip_prefix(FLV_HEADER).unwrap();
            let mut tags = Vec::new();
            while !rest.is_empty() {
                let len = u32::from_be_bytes([0, rest[1], rest[2], rest[3]]) as usize;
                let ts = u32::from_be_bytes([rest[7], rest[4], rest[5], rest[6]]);
                assert_eq!(rest[8..11], [0; 3], "stream id");
                let (tag, after) = rest.split_at(11 + len);
                let (size, after) = after.split_at(4);
                assert_eq!(size, (tag.len() as u32).to_be_bytes());
                tags.push((tag[0], ts, tag[11..].to_vec()));
                rest = after;
            }
            tags
        }
    }

    /// Payload bytes that `Setup::publish` sends.
    const PUBLISH_BYTES: u64 = 6 + 3 + 6;

    #[tokio::test]
    async fn records_tags_with_extended_timestamps() {
        let s = setup("null-records");
        s.publish(1, 0x0123_4567);
        s.wait(DestState::Publishing, PUBLISH_BYTES).await;
        let metadata = Amf0Value::Object(vec![("framerate".into(), Amf0Value::Number(30.0))]);
        lock(&s.hub).on_metadata(std::slice::from_ref(&metadata));
        let sent = PUBLISH_BYTES + 16;
        let body = amf0::encode(&[Amf0Value::String("onMetaData".into()), metadata]);
        s.wait(DestState::Publishing, sent + body.len() as u64)
            .await;
        let tags = s.finish().await;
        assert_eq!(
            tags,
            [
                (9, 0x0123_4567, vec![0x17, 0, 0, 0, 0, 1]),
                (8, 0x0123_4567, AAC_HEADER.to_vec()),
                (9, 0x0123_4567, vec![0x17, 1, 0, 0, 0, 1]),
                (18, 0x0123_4567, body.to_vec()),
            ]
        );
    }

    #[tokio::test]
    async fn new_generation_restarts_from_the_burst() {
        let s = setup("null-generation");
        s.publish(1, 5000);
        s.wait(DestState::Publishing, PUBLISH_BYTES).await;
        lock(&s.hub).publish_end();
        // Different headers, so a new stream. The output does not run until
        // all of it is queued, on a test runtime with one thread.
        s.publish(2, 0);
        s.wait(DestState::Publishing, 2 * PUBLISH_BYTES).await;
        let tags = s.finish().await;
        // Nothing of the old stream, and nothing of the new one twice.
        assert_eq!(
            tags,
            [
                (9, 0, vec![0x17, 0, 0, 0, 0, 2]),
                (8, 0, AAC_HEADER.to_vec()),
                (9, 0, vec![0x17, 1, 0, 0, 0, 2]),
            ]
        );
    }

    /// Giving up on a missing header discards the GOP the new publish began.
    #[tokio::test]
    async fn restart_after_the_header_wait_begins_at_a_keyframe() {
        let s = setup("null-header-wait");
        s.publish(1, 0);
        s.wait(DestState::Publishing, PUBLISH_BYTES).await;
        let video =
            |first_byte, packet_type, id| Bytes::from(vec![first_byte, packet_type, 0, 0, 0, id]);
        {
            let mut hub = lock(&s.hub);
            hub.publish_end();
            hub.publish_start();
            hub.on_video(0, video(0x17, 0, 1)).unwrap();
            hub.on_video(0, video(0x17, 1, 2)).unwrap();
            hub.mark_ready();
        }
        // It has joined the new stream once the header is counted.
        s.wait(DestState::Publishing, PUBLISH_BYTES + 6).await;
        lock(&s.hub).on_video(33, video(0x27, 1, 3)).unwrap();
        lock(&s.hub).on_video(66, video(0x17, 1, 4)).unwrap();
        s.wait(DestState::Publishing, PUBLISH_BYTES + 12).await;
        let tags = s.finish().await;
        assert_eq!(
            tags,
            [
                (9, 0, vec![0x17, 0, 0, 0, 0, 1]),
                (9, 66, vec![0x17, 1, 0, 0, 0, 4]),
            ]
        );
    }

    #[tokio::test]
    async fn resume_with_the_same_headers_keeps_recording() {
        let s = setup("null-resume");
        s.publish(1, 0);
        s.wait(DestState::Publishing, PUBLISH_BYTES).await;
        lock(&s.hub).publish_end();
        s.publish(1, 0);
        s.wait(DestState::Publishing, 2 * PUBLISH_BYTES).await;
        let tags = s.finish().await;
        assert_eq!(tags.len(), 6);
        assert!(tags.windows(2).all(|w| w[0].1 <= w[1].1));
    }

    #[tokio::test]
    async fn goes_idle_when_grace_expires() {
        let s = setup("null-idle");
        s.publish(1, 0);
        s.wait(DestState::Publishing, PUBLISH_BYTES).await;
        lock(&s.hub).publish_end();
        lock(&s.hub).grace_expired();
        s.wait(DestState::Idle, PUBLISH_BYTES).await;
        let dest = s.status.report().destinations.remove(0);
        assert_eq!(dest.detected, None);
        assert_eq!(dest.fps, 0.0);
        s.finish().await;
    }

    #[tokio::test]
    async fn unwritable_recording_is_reported_but_not_fatal() {
        let s = setup("null-missing-dir/x");
        s.publish(1, 0);
        s.wait(DestState::Publishing, PUBLISH_BYTES).await;
        let error = s.status.report().destinations.remove(0).last_error;
        assert!(error.unwrap().starts_with("recording failed: "));
        s.task.stop().await;
    }
}
