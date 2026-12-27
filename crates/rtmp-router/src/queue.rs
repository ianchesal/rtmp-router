//! Per-output frame queue which drops to the next keyframe on overflow.

use std::collections::VecDeque;

use crate::media::{FrameKind, MediaFrame};

pub struct QueueLimits {
    pub max_ms: u32,
    pub max_bytes: usize,
}

pub struct OutputQueue {
    limits: QueueLimits,
    frames: VecDeque<MediaFrame>,
    bytes: usize,
    skipping: bool,
}

impl OutputQueue {
    pub fn new(l: QueueLimits) -> Self {
        Self {
            limits: l,
            frames: VecDeque::new(),
            bytes: 0,
            skipping: false,
        }
    }

    /// Queues a frame and returns how many frames this push dropped.
    ///
    /// Queued video spanning more than `max_ms`, or more than `max_bytes`
    /// queued in total, starts skip mode. That discards incoming inter
    /// frames until the next video keyframe replaces the queued video. Audio
    /// older than `max_ms` is purged. Data and sequence headers always stay.
    pub fn push(&mut self, f: MediaFrame) -> u32 {
        let mut dropped = 0;
        if self.skipping && is_droppable_video(&f) {
            if !f.is_keyframe {
                return 1;
            }
            dropped += self.purge(is_droppable_video);
            self.skipping = false;
        }

        let new_audio = is_droppable_audio(&f).then_some(f.timestamp);
        self.bytes += f.payload.len();
        self.frames.push_back(f);

        if let Some(newest) = new_audio {
            let max_ms = self.limits.max_ms;
            dropped += self
                .purge(|q| is_droppable_audio(q) && newest.saturating_sub(q.timestamp) > max_ms);
        }

        // Video only: the audio purge keeps up to `max_ms` of audio, so timing
        // from the oldest audio would restart skipping right after a keyframe.
        if self.span_of(is_droppable_video) > self.limits.max_ms
            || self.bytes > self.limits.max_bytes
        {
            self.skipping = true;
        }
        dropped
    }

    pub fn pop(&mut self) -> Option<MediaFrame> {
        let f = self.frames.pop_front()?;
        self.bytes -= f.payload.len();
        Some(f)
    }

    /// Media time from the oldest to the newest queued audio or video frame.
    ///
    /// Sequence headers and data don't count: they are never dropped and often
    /// carry a zero timestamp. Zero if the newest is behind the oldest.
    pub fn span_ms(&self) -> u32 {
        self.span_of(|f| is_droppable_audio(f) || is_droppable_video(f))
    }

    /// Time from the oldest to the newest queued frame matching `counted`.
    fn span_of(&self, counted: impl Fn(&MediaFrame) -> bool) -> u32 {
        let mut media = self.frames.iter().filter(|f| counted(f));
        let Some(oldest) = media.next() else {
            return 0;
        };
        let newest = media.next_back().unwrap_or(oldest);
        newest.timestamp.saturating_sub(oldest.timestamp)
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    pub fn len(&self) -> usize {
        self.frames.len()
    }

    pub fn is_empty(&self) -> bool {
        self.frames.is_empty()
    }

    /// Enters skip mode, for a stream joined between keyframes.
    pub fn start_skipping(&mut self) {
        self.skipping = true;
    }

    /// Empties the queue and leaves skip mode.
    pub fn clear(&mut self) {
        self.frames.clear();
        self.bytes = 0;
        self.skipping = false;
    }

    /// Removes every queued frame matching `stale` and returns how many.
    fn purge(&mut self, stale: impl Fn(&MediaFrame) -> bool) -> u32 {
        let before = self.frames.len();
        let bytes = &mut self.bytes;
        self.frames.retain(|f| {
            let drop = stale(f);
            if drop {
                *bytes -= f.payload.len();
            }
            !drop
        });
        (before - self.frames.len()) as u32
    }
}

fn is_droppable_video(f: &MediaFrame) -> bool {
    matches!(f.kind, FrameKind::Video) && !f.is_sequence_header
}

fn is_droppable_audio(f: &MediaFrame) -> bool {
    matches!(f.kind, FrameKind::Audio) && !f.is_sequence_header
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    const MAX_MS: u32 = 3000;

    fn queue(max_bytes: usize) -> OutputQueue {
        OutputQueue::new(QueueLimits {
            max_ms: MAX_MS,
            max_bytes,
        })
    }

    fn frame(kind: FrameKind, timestamp: u32, len: usize) -> MediaFrame {
        MediaFrame {
            kind,
            timestamp,
            is_keyframe: false,
            is_sequence_header: false,
            payload: Bytes::from(vec![0; len]),
        }
    }

    fn video(timestamp: u32, keyframe: bool) -> MediaFrame {
        MediaFrame {
            is_keyframe: keyframe,
            ..frame(FrameKind::Video, timestamp, 10)
        }
    }

    fn audio(timestamp: u32) -> MediaFrame {
        frame(FrameKind::Audio, timestamp, 10)
    }

    fn header(kind: FrameKind) -> MediaFrame {
        MediaFrame {
            is_sequence_header: true,
            is_keyframe: matches!(kind, FrameKind::Video),
            ..frame(kind, 0, 10)
        }
    }

    /// Frame `i` of 30 fps video with a keyframe every 60 frames.
    fn gop_frame(i: u32) -> MediaFrame {
        video(i * 100 / 3, i.is_multiple_of(60))
    }

    fn drain(q: &mut OutputQueue) -> Vec<MediaFrame> {
        std::iter::from_fn(|| q.pop()).collect()
    }

    #[test]
    fn under_limits_nothing_dropped() {
        let mut q = queue(1 << 20);
        for i in 0..60 {
            assert_eq!(q.push(gop_frame(i)), 0);
        }
        assert_eq!(q.len(), 60);
        assert_eq!(q.bytes(), 600);
        assert_eq!(q.span_ms(), 1966);
        let out = drain(&mut q);
        assert_eq!(out.len(), 60);
        assert!(out.windows(2).all(|w| w[0].timestamp <= w[1].timestamp));
        assert_eq!(q.bytes(), 0);
        assert!(q.is_empty());
    }

    #[test]
    fn overflow_skips_to_next_keyframe() {
        // Keyframes every 120 frames (4 s), so the overflow lands mid-GOP.
        let mut q = queue(1 << 20);
        let f = |i: u32| video(i * 100 / 3, i.is_multiple_of(120));
        // Frame 91 is at 3033 ms: it is queued, and trips the limit.
        for i in 0..=91 {
            assert_eq!(q.push(f(i)), 0);
        }
        for i in 92..120 {
            assert_eq!(q.push(f(i)), 1, "inter frame {i} should be skipped");
        }
        assert_eq!(q.len(), 92);
        assert_eq!(q.push(f(120)), 92);
        assert_eq!(q.push(f(121)), 0, "skip mode should have ended");
        let first = q.pop().unwrap();
        assert!(first.is_keyframe);
        assert_eq!(first.timestamp, 4000);
    }

    #[test]
    fn audio_kept_during_skip() {
        let mut q = queue(1 << 20);
        for i in 0..=91 {
            q.push(video(i * 100 / 3, i == 0));
        }
        assert_eq!(q.push(video(3066, false)), 1);
        assert_eq!(q.push(audio(3070)), 0);
        assert_eq!(q.push(audio(3090)), 0);
        q.push(video(3100, true));
        let out = drain(&mut q);
        let times: Vec<u32> = out.iter().map(|f| f.timestamp).collect();
        assert_eq!(times, [3070, 3090, 3100]);
    }

    #[test]
    fn stale_audio_purged() {
        let mut q = queue(1 << 20);
        let dropped: u32 = (0..=50).map(|i| q.push(audio(i * 100))).sum();
        assert_eq!(dropped, 20);
        assert_eq!(q.span_ms(), MAX_MS);
        assert_eq!(q.bytes(), 310);
        assert_eq!(q.pop().unwrap().timestamp, 5000 - MAX_MS);
    }

    #[test]
    fn sequence_headers_never_dropped() {
        let mut q = queue(100);
        q.push(header(FrameKind::Video));
        q.push(header(FrameKind::Audio));
        q.push(frame(FrameKind::Data, 0, 10));
        for i in 0..20 {
            q.push(video(10_000 + i * 33, i == 0));
        }
        // Skipping now: late headers and data still get in.
        assert_eq!(q.push(header(FrameKind::Video)), 0);
        assert_eq!(q.push(frame(FrameKind::Data, 0, 10)), 0);
        q.push(video(20_000, true));
        q.push(audio(30_000));
        q.push(audio(40_000));
        let out = drain(&mut q);
        assert_eq!(out.iter().filter(|f| f.is_sequence_header).count(), 3);
        let data = out.iter().filter(|f| matches!(f.kind, FrameKind::Data));
        assert_eq!(data.count(), 2);
    }

    #[test]
    fn zero_timestamp_headers_do_not_count_towards_span() {
        let mut q = queue(1 << 20);
        q.push(header(FrameKind::Video));
        q.push(frame(FrameKind::Data, 0, 10));
        q.push(video(100_000, true));
        assert_eq!(q.span_ms(), 0);
        assert_eq!(q.push(video(100_033, false)), 0);
        assert_eq!(q.push(video(100_066, false)), 0);
    }

    #[test]
    fn byte_cap_triggers_skip() {
        let mut q = queue(1000);
        let f = |keyframe| MediaFrame {
            is_keyframe: keyframe,
            ..frame(FrameKind::Video, 500, 300)
        };
        assert_eq!(q.push(f(true)), 0);
        for _ in 0..3 {
            assert_eq!(q.push(f(false)), 0);
        }
        assert_eq!(q.bytes(), 1200);
        assert_eq!(q.push(f(false)), 1);
        assert_eq!(q.push(f(true)), 4);
        assert_eq!(q.bytes(), 300);
    }

    #[test]
    fn out_of_order_timestamps_do_not_panic() {
        let times = [1000, 990, 1010, 0, u32::MAX];
        let mut q = queue(1 << 20);
        for t in times {
            q.push(audio(t));
            assert!(q.span_ms() <= MAX_MS);
        }
        // Video that steps backwards reports no span.
        let mut q = queue(1 << 20);
        for t in [1000, 990, 0] {
            q.push(video(t, false));
            assert_eq!(q.span_ms(), 0);
        }
        let mut q = queue(1 << 20);
        for t in times {
            q.push(video(t, true));
            q.push(video(t, false));
        }
        assert!(!drain(&mut q).is_empty());
    }

    #[test]
    fn resumes_after_stall_with_interleaved_av() {
        // 10 s of 30 fps video (2 s GOP) and 23 ms audio, never popped.
        let mut frames: Vec<MediaFrame> = (0..300).map(gop_frame).collect();
        frames.extend((0..=10_000 / 23).map(|i| audio(i * 23)));
        frames.sort_by_key(|f| f.timestamp);

        let mut q = queue(1 << 20);
        let mut resumes = 0;
        // Inter frames still to check after a resuming keyframe (1 s of them).
        let mut following = 0;
        for f in frames {
            let (t, keyframe) = (f.timestamp, f.is_keyframe);
            let is_video = matches!(f.kind, FrameKind::Video);
            let was_skipping = q.skipping;
            let len = q.len();
            let dropped = q.push(f);
            if is_video && keyframe && was_skipping {
                resumes += 1;
                following = 30;
                assert!(!q.skipping, "still skipping after keyframe at {t}");
            } else if is_video && following > 0 {
                following -= 1;
                assert_eq!(dropped, 0, "inter frame at {t} dropped");
                assert_eq!(q.len(), len + 1, "inter frame at {t} not queued");
                assert!(!q.skipping, "skipping again at {t}");
            }
        }
        assert_eq!(resumes, 2);
        assert!(!q.skipping);
    }

    #[test]
    fn dropped_count_returned() {
        let mut q = queue(25);
        assert_eq!(q.push(video(0, true)), 0);
        assert_eq!(q.push(video(33, false)), 0);
        assert_eq!(q.push(video(66, false)), 0);
        assert_eq!(q.push(video(99, false)), 1);
        // One push can purge both queued video and stale audio.
        assert_eq!(q.push(audio(100)), 0);
        assert_eq!(q.push(video(132, true)), 3);
        assert_eq!(q.push(audio(100 + MAX_MS + 1)), 1);
    }

    #[test]
    fn start_skipping_holds_video_until_a_keyframe() {
        let mut q = queue(1 << 20);
        q.start_skipping();
        assert_eq!(q.push(header(FrameKind::Video)), 0);
        assert_eq!(q.push(video(0, false)), 1);
        assert_eq!(q.push(audio(10)), 0);
        assert_eq!(q.push(video(33, true)), 0);
        assert_eq!(q.push(video(66, false)), 0);
        let times: Vec<u32> = drain(&mut q).iter().map(|f| f.timestamp).collect();
        assert_eq!(times, [0, 10, 33, 66]);
    }

    #[test]
    fn clear_empties_and_ends_skip_mode() {
        let mut q = queue(15);
        q.push(video(0, true));
        q.push(video(33, false));
        assert_eq!(q.push(video(66, false)), 1);
        q.clear();
        assert!(q.is_empty());
        assert_eq!(q.bytes(), 0);
        assert_eq!(q.push(video(99, false)), 0);
        assert_eq!(q.len(), 1);
    }
}
