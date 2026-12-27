//! Per-route fan-out: sequence headers, metadata, GOP cache, timestamp rewrite.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use bytes::Bytes;
use rtmp_core::VideoCodec;
use rtmp_core::amf0::{self, Amf0Value};
use rtmp_core::chunk::MAX_MESSAGE_LEN;
use rtmp_core::flv::{FlvError, VideoTagInfo, parse_audio_tag, parse_video_tag};
use tokio::sync::{Notify, watch};

use crate::media::{FrameKind, MediaFrame};
use crate::queue::{OutputQueue, QueueLimits};
use crate::stream_info::StreamInfo;

const DEFAULT_FRAME_INTERVAL_MS: u32 = 33;
/// Legacy AVC packet type of an end of sequence.
const LEGACY_END_OF_SEQUENCE: u8 = 2;
/// Enhanced RTMP video packet types which carry no picture.
const EX_SEQUENCE_END: u8 = 2;
const EX_METADATA: u8 = 4;
/// Indexes into [`Hub::headers`].
const VIDEO: usize = 0;
const AUDIO: usize = 1;

/// Lock this before an output's queue or the status board, never after.
pub type SharedHub = Arc<Mutex<Hub>>;

/// Locks even if a holder has panicked: one bad task must not stop the rest.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One output's queue, shared between the hub and the output task.
pub struct SharedQueue {
    pub queue: Mutex<OutputQueue>,
    pub notify: Notify,
    /// Set by the output while it is publishing. Otherwise frames skip it.
    pub accepting: AtomicBool,
    pub dropped: AtomicU64,
}

impl SharedQueue {
    /// Has the hub queue what follows its startup burst, which this returns.
    /// Without a keyframe in the burst, video is held back until the next one.
    pub(crate) fn join(&self, hub: &Hub) -> Vec<MediaFrame> {
        let burst = hub.startup_burst();
        let mut queue = lock(&self.queue);
        queue.clear();
        if !burst.iter().any(|f| f.is_keyframe) {
            queue.start_skipping();
        }
        self.accepting.store(true, Ordering::Release);
        burst
    }

    /// Has the hub skip this output, and discards what is still queued.
    pub(crate) fn leave(&self, hub: &SharedHub) {
        let _hub = lock(hub);
        self.accepting.store(false, Ordering::Release);
        lock(&self.queue).clear();
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Idle,
    Live,
    Grace,
}

#[derive(Clone, Debug, PartialEq)]
pub struct HubState {
    pub phase: Phase,
    /// Increments when outputs must restart their streams.
    pub generation: u64,
    /// The sequence headers are in, or the wait for them timed out.
    pub ready: bool,
    pub info: StreamInfo,
}

struct Header {
    frame: MediaFrame,
    /// Sent by the current publish, not left over from an earlier one.
    current: bool,
}

/// What is needed to continue the old timeline at the first new frame.
struct Rebase {
    /// Frame rate from the earlier publish's metadata.
    framerate: Option<f64>,
    /// Average video frame gap seen in the earlier publish.
    observed_gap: Option<u32>,
}

/// One route's stream, fanned out to its outputs.
pub struct Hub {
    tx: watch::Sender<HubState>,
    state: HubState,
    queues: HashMap<String, Arc<SharedQueue>>,
    metadata: Option<MediaFrame>,
    /// Video and audio sequence headers.
    headers: [Option<Header>; 2],
    /// A republish whose headers are still being compared with the old ones.
    comparing: bool,
    gop: Vec<MediaFrame>,
    gop_bytes: usize,
    gop_max_bytes: usize,
    /// The cache starts at a keyframe and is still within its cap.
    collecting: bool,
    ts_offset: u32,
    last_ingest_ts: Option<u32>,
    rebase: Option<Rebase>,
    last_video_ts: Option<u32>,
    last_keyframe_ts: Option<u32>,
    gap_sum: u64,
    gap_count: u64,
}

impl Hub {
    pub fn new(gop_cache_max_bytes: usize) -> (Hub, watch::Receiver<HubState>) {
        let state = HubState {
            phase: Phase::Idle,
            generation: 0,
            ready: false,
            info: StreamInfo::default(),
        };
        let (tx, rx) = watch::channel(state.clone());
        let hub = Hub {
            tx,
            state,
            queues: HashMap::new(),
            metadata: None,
            headers: [None, None],
            comparing: false,
            gop: Vec::new(),
            gop_bytes: 0,
            gop_max_bytes: gop_cache_max_bytes,
            collecting: false,
            ts_offset: 0,
            last_ingest_ts: None,
            rebase: None,
            last_video_ts: None,
            last_keyframe_ts: None,
            gap_sum: 0,
            gap_count: 0,
        };
        (hub, rx)
    }

    /// Adds an output, replacing any of the same name. It receives nothing
    /// until it sets `accepting`.
    pub fn subscribe(&mut self, name: &str, limits: QueueLimits) -> Arc<SharedQueue> {
        let queue = Arc::new(SharedQueue {
            queue: Mutex::new(OutputQueue::new(limits)),
            notify: Notify::new(),
            accepting: AtomicBool::new(false),
            dropped: AtomicU64::new(0),
        });
        self.queues.insert(name.to_string(), Arc::clone(&queue));
        queue
    }

    pub fn unsubscribe(&mut self, name: &str) {
        self.queues.remove(name);
    }

    /// Starts a publish. Unless the hub is idle, this resumes the earlier
    /// stream if the new sequence headers match its own.
    pub fn publish_start(&mut self) {
        self.rebase = (self.state.phase != Phase::Idle).then(|| Rebase {
            framerate: self.state.info.framerate,
            observed_gap: self.observed_gap(),
        });
        self.comparing = self.rebase.is_some();
        for header in self.headers.iter_mut().flatten() {
            header.current = false;
        }
        self.metadata = None;
        self.reset_gop();
        self.last_video_ts = None;
        self.last_keyframe_ts = None;
        self.gap_sum = 0;
        self.gap_count = 0;
        self.state.phase = Phase::Live;
        self.state.ready = false;
        self.state.info = StreamInfo::default();
        self.publish_state();
    }

    pub fn on_metadata(&mut self, values: &[Amf0Value]) {
        let Some(object) = values
            .iter()
            .find(|v| matches!(v, Amf0Value::Object(_) | Amf0Value::EcmaArray(_)))
        else {
            return;
        };
        let payload = amf0::encode(&[
            Amf0Value::String("@setDataFrame".into()),
            Amf0Value::String("onMetaData".into()),
            object.clone(),
        ]);
        // It may have arrived without the `@setDataFrame`, and only just fit.
        if payload.len() >= MAX_MESSAGE_LEN as usize {
            tracing::warn!(bytes = payload.len(), "metadata is too large, ignoring it");
            return;
        }
        let number = |key| object.get(key).and_then(Amf0Value::as_f64);
        self.state.info.framerate = number("framerate");
        self.state.info.video_kbps = number("videodatarate");
        self.state.info.audio_kbps = number("audiodatarate");
        let frame = MediaFrame {
            kind: FrameKind::Data,
            timestamp: self.last_ingest_ts.unwrap_or(0),
            is_keyframe: false,
            is_sequence_header: false,
            payload,
        };
        self.metadata = Some(frame.clone());
        self.publish_state();
        self.fan_out(&frame);
    }

    /// Forwards an audio tag. One too short to have a header is discarded.
    pub fn on_audio(&mut self, ts: u32, payload: Bytes) {
        let Ok(tag) = parse_audio_tag(&payload) else {
            return;
        };
        self.state.info.audio = Some(tag.codec);
        let frame = MediaFrame {
            kind: FrameKind::Audio,
            timestamp: ts,
            is_keyframe: false,
            is_sequence_header: tag.is_sequence_header,
            payload,
        };
        self.ingest(frame, !tag.is_sequence_header);
    }

    pub fn on_video(&mut self, ts: u32, payload: Bytes) -> Result<(), FlvError> {
        let tag = parse_video_tag(&payload)?;
        // Swallowed: OBS's stop footer is stamped zero, and an output must not
        // end its upstream sequence while the stream may still resume.
        if is_sequence_end(tag, &payload) {
            return Ok(());
        }
        self.state.info.video = Some(tag.codec);
        self.state.info.ex_video = tag.is_ex_header;
        let is_coded = !tag.is_sequence_header && !is_ex_metadata(tag, &payload);
        let is_keyframe = is_coded && tag.is_keyframe;
        if is_coded {
            self.observe_video(ts, is_keyframe);
        }
        let frame = MediaFrame {
            kind: FrameKind::Video,
            timestamp: ts,
            is_keyframe,
            is_sequence_header: tag.is_sequence_header,
            payload,
        };
        self.ingest(frame, is_coded);
        Ok(())
    }

    /// Ends the wait for sequence headers. A republish still lacking one that
    /// the earlier stream had is a different stream.
    pub fn mark_ready(&mut self) {
        // The wait's timer can outlive its publish.
        if self.state.phase != Phase::Live {
            return;
        }
        if self.comparing && self.headers.iter().flatten().any(|h| !h.current) {
            self.restart_stream();
        }
        self.comparing = false;
        self.state.ready = true;
        self.publish_state();
    }

    pub fn publish_end(&mut self) {
        if self.state.phase == Phase::Live {
            self.state.phase = Phase::Grace;
            self.publish_state();
        }
    }

    /// Forgets the stream. Does nothing unless in grace, so a late timer can't
    /// end a resumed publish.
    ///
    /// Counts as a new generation: a watcher which is slow to look may see the
    /// next publish and never the idle phase before it.
    pub fn grace_expired(&mut self) {
        if self.state.phase != Phase::Grace {
            return;
        }
        self.metadata = None;
        self.headers = [None, None];
        self.comparing = false;
        self.reset_gop();
        self.ts_offset = 0;
        self.last_ingest_ts = None;
        self.rebase = None;
        self.state.phase = Phase::Idle;
        self.state.generation += 1;
        self.state.ready = false;
        self.state.info = StreamInfo::default();
        self.publish_state();
    }

    /// What a newly connected output sends before live frames: metadata,
    /// sequence headers, then the GOP cache.
    pub fn startup_burst(&self) -> Vec<MediaFrame> {
        let headers = self.headers.iter().flatten().map(|h| &h.frame);
        self.metadata
            .iter()
            .chain(headers)
            .chain(&self.gop)
            .cloned()
            .collect()
    }

    /// Handles an audio or video frame still carrying the publisher's time.
    /// Only coded media advances the timeline that a republish continues.
    fn ingest(&mut self, mut frame: MediaFrame, is_coded: bool) {
        let slot = match frame.kind {
            FrameKind::Video => VIDEO,
            _ => AUDIO,
        };
        if frame.is_sequence_header && self.comparing {
            let old = self.headers[slot].as_ref();
            if old.is_none_or(|h| h.frame.payload != frame.payload) {
                self.restart_stream();
            }
        }
        if let Some(rebase) = self.rebase.take()
            && let Some(last) = self.last_ingest_ts
        {
            let interval = self
                .state
                .info
                .framerate
                .or(rebase.framerate)
                .filter(|fps| fps.is_finite() && *fps > 0.0)
                .map(|fps| (1000.0 / fps).round() as u32)
                .or(rebase.observed_gap)
                .unwrap_or(DEFAULT_FRAME_INTERVAL_MS);
            self.ts_offset = last.wrapping_add(interval).wrapping_sub(frame.timestamp);
        }
        frame.timestamp = frame.timestamp.wrapping_add(self.ts_offset);
        if is_coded
            && self
                .last_ingest_ts
                .is_none_or(|last| forward_gap(last, frame.timestamp).is_some())
        {
            self.last_ingest_ts = Some(frame.timestamp);
        }

        if frame.is_sequence_header {
            self.headers[slot] = Some(Header {
                frame: frame.clone(),
                current: true,
            });
            if self
                .headers
                .iter()
                .all(|h| h.as_ref().is_some_and(|h| h.current))
            {
                self.comparing = false;
                self.state.ready = true;
            }
        } else {
            self.cache(&frame);
        }
        self.publish_state();
        self.fan_out(&frame);
    }

    /// Gives up resuming: outputs must restart, on the publisher's own times.
    fn restart_stream(&mut self) {
        self.comparing = false;
        self.rebase = None;
        for slot in &mut self.headers {
            slot.take_if(|h| !h.current);
        }
        for header in self.headers.iter_mut().flatten() {
            header.frame.timestamp = header.frame.timestamp.wrapping_sub(self.ts_offset);
        }
        if let Some(metadata) = &mut self.metadata {
            metadata.timestamp = 0;
        }
        self.reset_gop();
        self.ts_offset = 0;
        // The old timeline is over, and may be ahead of the new one.
        self.last_ingest_ts = None;
        self.state.generation += 1;
        // Outputs must see the new generation before any frame of the new stream.
        self.publish_state();
    }

    fn observe_video(&mut self, ts: u32, is_keyframe: bool) {
        if let Some(gap) = self.last_video_ts.and_then(|last| forward_gap(last, ts)) {
            self.gap_sum += u64::from(gap);
            self.gap_count += 1;
        }
        self.last_video_ts = Some(ts);
        if is_keyframe {
            if let Some(gap) = self.last_keyframe_ts.and_then(|last| forward_gap(last, ts)) {
                self.state.info.keyint_s = Some(f64::from(gap) / 1000.0);
            }
            self.last_keyframe_ts = Some(ts);
        }
    }

    fn observed_gap(&self) -> Option<u32> {
        let average = self.gap_sum.checked_div(self.gap_count)?;
        u32::try_from(average).ok()
    }

    fn cache(&mut self, frame: &MediaFrame) {
        if frame.is_keyframe {
            self.reset_gop();
            self.collecting = true;
        }
        if !self.collecting {
            return;
        }
        self.gop_bytes += frame.payload.len();
        self.gop.push(frame.clone());
        if self.gop_bytes > self.gop_max_bytes {
            self.reset_gop();
        }
    }

    fn reset_gop(&mut self) {
        self.gop.clear();
        self.gop_bytes = 0;
        self.collecting = false;
    }

    fn fan_out(&self, frame: &MediaFrame) {
        for output in self.queues.values() {
            if !output.accepting.load(Ordering::Acquire) {
                continue;
            }
            let dropped = lock(&output.queue).push(frame.clone());
            output.dropped.fetch_add(dropped.into(), Ordering::Relaxed);
            output.notify.notify_one();
        }
    }

    /// Wakes watchers only when the state has changed.
    fn publish_state(&self) {
        self.tx.send_if_modified(|sent| {
            let changed = *sent != self.state;
            if changed {
                sent.clone_from(&self.state);
            }
            changed
        });
    }
}

fn is_sequence_end(tag: VideoTagInfo, payload: &[u8]) -> bool {
    if tag.is_ex_header {
        ex_packet_type(payload) == Some(EX_SEQUENCE_END)
    } else {
        // Only AVC has a packet type byte.
        tag.codec == VideoCodec::H264 && payload.get(1) == Some(&LEGACY_END_OF_SEQUENCE)
    }
}

/// Ex-header metadata carries no picture, though it may be flagged a keyframe.
fn is_ex_metadata(tag: VideoTagInfo, payload: &[u8]) -> bool {
    tag.is_ex_header && ex_packet_type(payload) == Some(EX_METADATA)
}

fn ex_packet_type(payload: &[u8]) -> Option<u8> {
    payload.first().map(|b| b & 0x0f)
}

/// The time from `earlier` to `later`, allowing for wrapping. `None` if `later`
/// is not after `earlier`.
fn forward_gap(earlier: u32, later: u32) -> Option<u32> {
    let gap = later.wrapping_sub(earlier);
    (gap != 0 && gap < 1 << 31).then_some(gap)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use rtmp_core::AudioCodec;
    use rtmp_core::amf0;

    use super::*;
    use crate::media::FrameKind;

    const VIDEO_SEQ: &[u8] = &[0x17, 0, 0, 0, 0, 1];
    const AUDIO_SEQ: &[u8] = &[0xaf, 0, 0x12, 0x10];
    const KEY: &[u8] = &[0x17, 1, 0, 0, 0];
    const INTER: &[u8] = &[0x27, 1, 0, 0, 0];
    const SOUND: &[u8] = &[0xaf, 1, 0x21];

    fn hub() -> (Hub, watch::Receiver<HubState>) {
        Hub::new(1 << 20)
    }

    fn limits() -> QueueLimits {
        QueueLimits {
            max_ms: 3000,
            max_bytes: 1 << 20,
        }
    }

    fn output(hub: &mut Hub, name: &str) -> Arc<SharedQueue> {
        let q = hub.subscribe(name, limits());
        q.accepting.store(true, Ordering::Relaxed);
        q
    }

    fn drain(q: &SharedQueue) -> Vec<MediaFrame> {
        let mut queue = q.queue.lock().unwrap();
        std::iter::from_fn(|| queue.pop()).collect()
    }

    fn video(hub: &mut Hub, ts: u32, payload: &'static [u8]) {
        hub.on_video(ts, Bytes::from_static(payload)).unwrap();
    }

    fn audio(hub: &mut Hub, ts: u32, payload: &'static [u8]) {
        hub.on_audio(ts, Bytes::from_static(payload));
    }

    fn headers(hub: &mut Hub, ts: u32) {
        video(hub, ts, VIDEO_SEQ);
        audio(hub, ts, AUDIO_SEQ);
    }

    fn metadata(hub: &mut Hub) {
        let props = [
            ("framerate", 30.0),
            ("videodatarate", 6000.0),
            ("audiodatarate", 160.0),
        ];
        let props = props.map(|(k, v)| (k.to_string(), Amf0Value::Number(v)));
        hub.on_metadata(&[
            Amf0Value::String("onMetaData".into()),
            Amf0Value::EcmaArray(props.to_vec()),
        ]);
    }

    fn times(frames: &[MediaFrame]) -> Vec<u32> {
        frames.iter().map(|f| f.timestamp).collect()
    }

    /// A publish which ends with a video frame at `last`.
    fn ended_at(last: u32) -> (Hub, watch::Receiver<HubState>, Arc<SharedQueue>) {
        let (mut hub, rx) = hub();
        let q = output(&mut hub, "a");
        hub.publish_start();
        metadata(&mut hub);
        headers(&mut hub, 0);
        video(&mut hub, last, KEY);
        hub.publish_end();
        drain(&q);
        (hub, rx, q)
    }

    #[test]
    fn frames_fan_out_to_all_accepting_queues() {
        let (mut hub, _rx) = hub();
        let (a, b) = (output(&mut hub, "a"), output(&mut hub, "b"));
        hub.publish_start();
        video(&mut hub, 0, KEY);
        audio(&mut hub, 10, SOUND);
        let (a, b) = (drain(&a), drain(&b));
        assert_eq!(times(&a), [0, 10]);
        for (x, y) in a.iter().zip(&b) {
            assert_eq!(x.payload.as_ptr(), y.payload.as_ptr());
        }
    }

    #[test]
    fn non_accepting_queue_gets_nothing() {
        let (mut hub, _rx) = hub();
        let q = hub.subscribe("a", limits());
        hub.publish_start();
        metadata(&mut hub);
        video(&mut hub, 0, KEY);
        assert!(drain(&q).is_empty());
    }

    #[test]
    fn unsubscribed_queue_gets_nothing() {
        let (mut hub, _rx) = hub();
        let q = output(&mut hub, "a");
        hub.unsubscribe("a");
        hub.publish_start();
        video(&mut hub, 0, KEY);
        assert!(drain(&q).is_empty());
    }

    #[test]
    fn drops_are_counted() {
        let (mut hub, _rx) = hub();
        let q = output(&mut hub, "a");
        hub.publish_start();
        video(&mut hub, 0, KEY);
        video(&mut hub, 4000, INTER);
        video(&mut hub, 4033, INTER);
        assert_eq!(q.dropped.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn push_notifies_output() {
        let (mut hub, _rx) = hub();
        let q = output(&mut hub, "a");
        hub.publish_start();
        video(&mut hub, 0, KEY);
        // The permit is stored, so this returns at once.
        q.notify.notified().await;
    }

    #[test]
    fn ready_after_both_seq_headers() {
        let (mut hub, rx) = hub();
        assert_eq!(rx.borrow().phase, Phase::Idle);
        hub.publish_start();
        video(&mut hub, 0, VIDEO_SEQ);
        assert_eq!(rx.borrow().phase, Phase::Live);
        assert!(!rx.borrow().ready);
        audio(&mut hub, 0, AUDIO_SEQ);
        assert!(rx.borrow().ready);
        assert_eq!(rx.borrow().info.video, Some(VideoCodec::H264));
        assert_eq!(rx.borrow().info.audio, Some(AudioCodec::Aac));
        assert!(!rx.borrow().info.ex_video);
    }

    #[test]
    fn mark_ready_after_one_header() {
        let (mut hub, rx) = hub();
        hub.publish_start();
        video(&mut hub, 0, VIDEO_SEQ);
        hub.mark_ready();
        assert!(rx.borrow().ready);
        assert_eq!(rx.borrow().generation, 0);
    }

    #[test]
    fn late_mark_ready_is_ignored() {
        let (mut hub, rx) = hub();
        hub.mark_ready();
        assert!(!rx.borrow().ready);
        hub.publish_start();
        video(&mut hub, 0, VIDEO_SEQ);
        hub.publish_end();
        hub.mark_ready();
        assert!(!rx.borrow().ready);
    }

    #[test]
    fn gop_cache_resets_on_keyframe() {
        let (mut hub, _rx) = hub();
        hub.publish_start();
        audio(&mut hub, 0, SOUND);
        assert!(hub.startup_burst().is_empty());
        video(&mut hub, 0, KEY);
        video(&mut hub, 33, INTER);
        video(&mut hub, 2000, KEY);
        audio(&mut hub, 2010, SOUND);
        assert_eq!(times(&hub.startup_burst()), [2000, 2010]);
    }

    #[test]
    fn gop_not_reset_by_sequence_end() {
        let ends: [&'static [u8]; 4] = [
            &[0x17, 2, 0, 0, 0],
            &[0x92, b'h', b'v', b'c', b'1'],
            &[0x94, b'h', b'v', b'c', b'1'],
            VIDEO_SEQ,
        ];
        for end in ends {
            let (mut hub, rx) = hub();
            let q = output(&mut hub, "a");
            hub.publish_start();
            video(&mut hub, 0, KEY);
            video(&mut hub, 1000, end);
            let burst = hub.startup_burst();
            assert!(burst.iter().any(|f| f.timestamp == 0), "{end:?}");
            assert_eq!(rx.borrow().info.keyint_s, None);
            assert!(drain(&q).iter().skip(1).all(|f| !f.is_keyframe), "{end:?}");
        }
    }

    const HEVC_END: &[u8] = &[0x92, b'h', b'v', b'c', b'1'];

    /// Republishes with the headers of `ended_at` and returns the time of the
    /// first new frame.
    fn resumed_at(hub: &mut Hub, q: &SharedQueue) -> u32 {
        hub.publish_start();
        drain(q);
        headers(hub, 0);
        video(hub, 0, KEY);
        drain(q).last().unwrap().timestamp
    }

    #[test]
    fn grace_resume_ignores_trailing_sequence_end() {
        let (mut hub, _rx) = hub();
        let q = output(&mut hub, "a");
        hub.publish_start();
        metadata(&mut hub);
        headers(&mut hub, 0);
        video(&mut hub, 5000, KEY);
        video(&mut hub, 0, HEVC_END);
        hub.publish_end();
        assert_eq!(resumed_at(&mut hub, &q), 5033);
    }

    #[test]
    fn only_coded_media_advances_the_timeline() {
        // Ex-header metadata, a header and an audio frame which steps back.
        let late: [(&[u8], u32); 2] = [(&[0x94, b'h', b'v', b'c', b'1'], 9000), (VIDEO_SEQ, 9000)];
        let (mut hub, _rx) = hub();
        let q = output(&mut hub, "a");
        hub.publish_start();
        metadata(&mut hub);
        headers(&mut hub, 0);
        video(&mut hub, 5000, KEY);
        audio(&mut hub, 4990, SOUND);
        for (payload, ts) in late {
            video(&mut hub, ts, payload);
        }
        hub.publish_end();
        assert_eq!(resumed_at(&mut hub, &q), 5033);
    }

    #[test]
    fn timeline_restarts_after_changed_headers() {
        let (mut hub, _rx, q) = ended_at(5000);
        let changed: &[u8] = &[0xaf, 0, 0x11, 0x90];
        hub.publish_start();
        video(&mut hub, 0, VIDEO_SEQ);
        audio(&mut hub, 0, changed);
        video(&mut hub, 40, KEY);
        hub.publish_end();
        hub.publish_start();
        drain(&q);
        video(&mut hub, 0, VIDEO_SEQ);
        audio(&mut hub, 0, changed);
        video(&mut hub, 0, KEY);
        assert_eq!(drain(&q).last().unwrap().timestamp, 73);
    }

    #[test]
    fn sequence_end_not_forwarded() {
        for end in [&[0x17, 2, 0, 0, 0], HEVC_END] {
            let (mut hub, _rx) = hub();
            let q = output(&mut hub, "a");
            hub.publish_start();
            video(&mut hub, 0, KEY);
            video(&mut hub, 33, end);
            assert_eq!(times(&drain(&q)), [0], "{end:?}");
            assert_eq!(times(&hub.startup_burst()), [0], "{end:?}");
        }
    }

    #[test]
    fn startup_burst_order() {
        let (mut hub, _rx) = hub();
        hub.publish_start();
        metadata(&mut hub);
        audio(&mut hub, 0, AUDIO_SEQ);
        video(&mut hub, 0, VIDEO_SEQ);
        video(&mut hub, 0, KEY);
        video(&mut hub, 2000, KEY);
        video(&mut hub, 2033, INTER);
        let burst = hub.startup_burst();
        assert!(matches!(burst[0].kind, FrameKind::Data));
        let data = amf0::decode_all(&burst[0].payload).unwrap();
        assert_eq!(data[0].as_str(), Some("@setDataFrame"));
        assert_eq!(data[1].as_str(), Some("onMetaData"));
        assert!(data[2].get("framerate").is_some());
        let payloads: Vec<&[u8]> = burst[1..].iter().map(|f| &f.payload[..]).collect();
        assert_eq!(payloads, [VIDEO_SEQ, AUDIO_SEQ, KEY, INTER]);
    }

    #[test]
    fn gop_cache_cap_clears_until_next_keyframe() {
        let (mut hub, _rx) = Hub::new(12);
        hub.publish_start();
        video(&mut hub, 0, KEY);
        video(&mut hub, 33, INTER);
        assert_eq!(hub.startup_burst().len(), 2);
        video(&mut hub, 66, INTER);
        assert!(hub.startup_burst().is_empty());
        audio(&mut hub, 70, SOUND);
        assert!(hub.startup_burst().is_empty());
        video(&mut hub, 2000, KEY);
        assert_eq!(times(&hub.startup_burst()), [2000]);
    }

    #[test]
    fn grace_resume_same_headers_rewrites_ts() {
        let (mut hub, rx, q) = ended_at(5000);
        assert_eq!(rx.borrow().phase, Phase::Grace);
        hub.publish_start();
        metadata(&mut hub);
        headers(&mut hub, 0);
        video(&mut hub, 0, KEY);
        video(&mut hub, 33, INTER);
        let out = drain(&q);
        assert_eq!(times(&out[1..]), [5033, 5033, 5033, 5066]);
        assert_eq!(rx.borrow().generation, 0);
        assert!(rx.borrow().ready);
    }

    #[test]
    fn grace_resume_changed_headers_bumps_generation() {
        // The second header is the changed one, after the first one matched.
        let (mut hub, rx, q) = ended_at(5000);
        hub.publish_start();
        video(&mut hub, 0, VIDEO_SEQ);
        audio(&mut hub, 0, &[0xaf, 0, 0x11, 0x90]);
        assert_eq!(rx.borrow().generation, 1);
        assert_eq!(times(&hub.startup_burst()), [0, 0]);
        drain(&q);
        video(&mut hub, 40, KEY);
        assert_eq!(times(&drain(&q)), [40]);
    }

    #[test]
    fn grace_resume_missing_header_bumps_generation() {
        let (mut hub, rx, _q) = ended_at(5000);
        hub.publish_start();
        video(&mut hub, 0, VIDEO_SEQ);
        video(&mut hub, 0, KEY);
        hub.mark_ready();
        assert_eq!(rx.borrow().generation, 1);
        let burst = hub.startup_burst();
        assert_eq!(burst.len(), 1);
        assert_eq!((burst[0].timestamp, &burst[0].payload[..]), (0, VIDEO_SEQ));
    }

    #[test]
    fn frame_interval_falls_back_to_observed_gap_then_default() {
        for (gaps, expected) in [(&[0, 20, 40][..], 60), (&[40][..], 73)] {
            let (mut hub, _rx) = hub();
            let q = output(&mut hub, "a");
            hub.publish_start();
            for &ts in gaps {
                video(&mut hub, ts, INTER);
            }
            hub.publish_end();
            drain(&q);
            hub.publish_start();
            video(&mut hub, 0, KEY);
            assert_eq!(times(&drain(&q)), [expected]);
        }
    }

    #[test]
    fn ts_offset_wraps_without_panic() {
        let (mut hub, rx, q) = ended_at(u32::MAX - 10);
        hub.publish_start();
        headers(&mut hub, 100);
        video(&mut hub, 133, KEY);
        assert_eq!(times(&drain(&q)), [22, 22, 55]);
        assert_eq!(rx.borrow().generation, 0);
    }

    #[test]
    fn grace_expired_forgets_stream() {
        let (mut hub, rx, q) = ended_at(5000);
        hub.grace_expired();
        assert_eq!(rx.borrow().phase, Phase::Idle);
        assert!(!rx.borrow().ready);
        assert!(hub.startup_burst().is_empty());
        hub.publish_start();
        video(&mut hub, 7, KEY);
        assert_eq!(times(&drain(&q)), [7]);
        // A stale timer must not end a live stream.
        hub.grace_expired();
        assert_eq!(rx.borrow().phase, Phase::Live);
    }

    /// A watcher can miss the idle phase, but not that the stream restarted.
    #[test]
    fn grace_expired_bumps_generation() {
        let (mut hub, rx, _q) = ended_at(5000);
        assert_eq!(rx.borrow().generation, 0);
        hub.grace_expired();
        assert_eq!(rx.borrow().generation, 1);
        // A stale timer changes nothing.
        hub.grace_expired();
        hub.publish_start();
        hub.grace_expired();
        assert_eq!(rx.borrow().generation, 1);
    }

    #[test]
    fn keyint_observed() {
        let (mut hub, rx) = hub();
        hub.publish_start();
        video(&mut hub, 0, KEY);
        assert_eq!(rx.borrow().info.keyint_s, None);
        video(&mut hub, 2000, KEY);
        assert_eq!(rx.borrow().info.keyint_s, Some(2.0));
    }

    #[test]
    fn metadata_parsed_into_stream_info() {
        let (mut hub, rx) = hub();
        hub.publish_start();
        metadata(&mut hub);
        let info = rx.borrow().info.clone();
        assert_eq!(info.framerate, Some(30.0));
        assert_eq!(info.video_kbps, Some(6000.0));
        assert_eq!(info.audio_kbps, Some(160.0));
    }

    /// Forwarding it would panic in the chunk encoder of every RTMP output.
    #[test]
    fn metadata_too_large_once_reencoded_is_dropped() {
        let (mut hub, rx) = hub();
        let q = output(&mut hub, "a");
        hub.publish_start();
        let values = |len| {
            let props = vec![
                ("framerate".into(), Amf0Value::Number(30.0)),
                ("x".into(), Amf0Value::String("x".repeat(len))),
            ];
            [
                Amf0Value::String("onMetaData".into()),
                Amf0Value::Object(props),
            ]
        };
        // What precedes it when forwarded.
        let prefix = amf0::encode(&[Amf0Value::String("@setDataFrame".into())]).len();
        // The longest message has a length of 24 bits.
        let longest = (1 << 24) - 1;
        let spare = longest - amf0::encode(&values(1 << 20)).len();
        let as_sent = values((1 << 20) + spare);
        assert_eq!(amf0::encode(&as_sent).len(), longest);
        hub.on_metadata(&as_sent);
        assert!(drain(&q).is_empty());
        assert!(hub.startup_burst().is_empty());
        assert_eq!(rx.borrow().info.framerate, None);

        hub.on_metadata(&values((1 << 20) + spare - prefix));
        assert_eq!(drain(&q)[0].payload.len(), longest);
    }

    #[test]
    fn multitrack_video_errors() {
        let (mut hub, _rx) = hub();
        hub.publish_start();
        let payload = Bytes::from_static(&[0x96, b'h', b'v', b'c', b'1']);
        assert_eq!(hub.on_video(0, payload), Err(FlvError::Multitrack));
        assert!(hub.startup_burst().is_empty());
    }
}
