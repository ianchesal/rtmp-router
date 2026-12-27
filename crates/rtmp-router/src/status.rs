//! What the router reports about itself, shared by the ingest, the outputs and the API.

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::{Duration, Instant};

use serde::Serialize;

use crate::config::Destination;
use crate::metrics::Metrics;
use crate::stream_info::StreamInfo;
use crate::verdict::Verdict;

/// Twitch's video limit. Without transcoding it holds for every destination.
const TWITCH_CAP_KBPS: u32 = 6000;
const BITRATE_WINDOW: Duration = Duration::from_secs(10);
const FPS_WINDOW: Duration = Duration::from_secs(1);

/// How often the ingest and the outputs refresh what they report.
pub(crate) const REFRESH_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Serialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum DestState {
    Idle,
    Connecting,
    Publishing,
    Reconnecting,
    Disabled,
    Refused,
    Failed,
}

#[derive(Serialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum VerdictLevel {
    Ok,
    Warn,
    Refused,
}

#[derive(Serialize, Clone, Debug, PartialEq)]
pub struct VerdictView {
    pub level: VerdictLevel,
    pub messages: Vec<String>,
}

/// The stream as an output sees it.
#[derive(Serialize, Clone, Debug, PartialEq)]
pub struct StreamInfoView {
    pub video: Option<&'static str>,
    pub audio: Option<&'static str>,
    pub framerate: Option<f64>,
    /// Bitrates the publisher announced, not measured ones.
    pub video_kbps: Option<f64>,
    pub audio_kbps: Option<f64>,
    pub keyint_s: Option<f64>,
}

impl From<&StreamInfo> for StreamInfoView {
    fn from(info: &StreamInfo) -> StreamInfoView {
        StreamInfoView {
            video: info.video.map(|codec| codec.name()),
            audio: info.audio.map(|codec| codec.name()),
            framerate: info.framerate,
            video_kbps: info.video_kbps,
            audio_kbps: info.audio_kbps,
            keyint_s: info.keyint_s,
        }
    }
}

#[derive(Serialize, Clone, Debug)]
pub struct DestStatus {
    pub name: String,
    pub preset: String,
    pub state: DestState,
    pub video_kbps: f64,
    pub audio_kbps: f64,
    pub fps: f64,
    pub queue_ms: u32,
    pub queue_bytes: usize,
    pub dropped_frames: u64,
    pub reconnects: u64,
    pub bytes_sent: u64,
    pub last_error: Option<String>,
    pub verdict: Option<VerdictView>,
    /// Null destinations only: how each preset would judge the stream.
    pub preset_verdicts: Option<Vec<(String, VerdictView)>>,
    pub detected: Option<StreamInfoView>,
    /// The stream of `verdict` is over Twitch's cap.
    #[serde(skip)]
    over_cap: bool,
}

impl DestStatus {
    fn new(dest: &Destination) -> DestStatus {
        DestStatus {
            name: dest.name.clone(),
            preset: dest.preset.clone(),
            state: if dest.enabled {
                DestState::Idle
            } else {
                DestState::Disabled
            },
            video_kbps: 0.0,
            audio_kbps: 0.0,
            fps: 0.0,
            queue_ms: 0,
            queue_bytes: 0,
            dropped_frames: 0,
            reconnects: 0,
            bytes_sent: 0,
            last_error: None,
            verdict: None,
            preset_verdicts: None,
            detected: None,
            over_cap: false,
        }
    }

    /// Shows a state without a stream, for which there is nothing to measure.
    pub(crate) fn go_offline(&mut self, state: DestState) {
        self.state = state;
        self.video_kbps = 0.0;
        self.audio_kbps = 0.0;
        self.fps = 0.0;
        self.queue_ms = 0;
        self.queue_bytes = 0;
        self.detected = None;
    }
}

#[derive(Serialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum IngestState {
    Idle,
    Live,
    Grace,
}

#[derive(Serialize, Clone, Debug)]
pub struct IngestStatus {
    pub state: IngestState,
    /// The publisher's address while live.
    pub remote: Option<String>,
    pub video_kbps: f64,
    pub audio_kbps: f64,
}

impl IngestStatus {
    /// With no publisher connected.
    pub fn without_publisher(state: IngestState) -> IngestStatus {
        IngestStatus {
            state,
            remote: None,
            video_kbps: 0.0,
            audio_kbps: 0.0,
        }
    }
}

#[derive(Serialize, Clone, Debug)]
pub struct StatusReport {
    pub ingest: IngestStatus,
    pub destinations: Vec<DestStatus>,
}

/// The current status. Clones share it.
#[derive(Clone)]
pub struct StatusBoard {
    report: Arc<RwLock<StatusReport>>,
    /// Written only while `report` is locked for writing.
    metrics: Arc<Metrics>,
}

impl StatusBoard {
    pub fn new(destinations: &[Destination]) -> StatusBoard {
        let report = StatusReport {
            ingest: IngestStatus::without_publisher(IngestState::Idle),
            destinations: destinations.iter().map(DestStatus::new).collect(),
        };
        let metrics = Metrics::new();
        metrics.record_ingest(&report.ingest);
        for dest in &report.destinations {
            metrics.record_destination(dest);
        }
        StatusBoard {
            report: Arc::new(RwLock::new(report)),
            metrics: Arc::new(metrics),
        }
    }

    /// A copy of the current status. While a twitch destination is enabled, the
    /// verdicts of the others note its cap.
    pub fn report(&self) -> StatusReport {
        let mut report = self
            .report
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let to_twitch = report
            .destinations
            .iter()
            .any(|d| d.preset == "twitch" && d.state != DestState::Disabled);
        if to_twitch {
            for dest in &mut report.destinations {
                if dest.over_cap
                    && dest.preset != "twitch"
                    && let Some(view) = &mut dest.verdict
                {
                    view.messages.push(format!(
                        "stream capped by twitch at {TWITCH_CAP_KBPS} kbps (no transcoding)"
                    ));
                    if view.level == VerdictLevel::Ok {
                        view.level = VerdictLevel::Warn;
                    }
                }
            }
        }
        report
    }

    /// Lists `destinations`, in their order. Those which are new or in `fresh`
    /// start over; the rest keep their status.
    pub fn set_destinations(&self, destinations: &[Destination], fresh: &HashSet<String>) {
        let mut report = self.report.write().unwrap_or_else(PoisonError::into_inner);
        let old = std::mem::take(&mut report.destinations);
        report.destinations = destinations
            .iter()
            .map(|dest| {
                old.iter()
                    .find(|d| d.name == dest.name && !fresh.contains(&d.name))
                    .cloned()
                    .unwrap_or_else(|| DestStatus::new(dest))
            })
            .collect();
        self.metrics.clear_destinations();
        for dest in &report.destinations {
            self.metrics.record_destination(dest);
        }
    }

    /// Does nothing if there is no destination called `name`.
    pub fn update(&self, name: &str, change: impl FnOnce(&mut DestStatus)) {
        let mut report = self.report.write().unwrap_or_else(PoisonError::into_inner);
        if let Some(dest) = report.destinations.iter_mut().find(|d| d.name == name) {
            change(dest);
            self.metrics.record_destination(dest);
        }
    }

    /// Shows how the destination called `name` judges the stream.
    pub fn set_verdict(&self, name: &str, verdict: Verdict, info: &StreamInfo) {
        let over_cap = info
            .video_kbps
            .is_some_and(|kbps| kbps > f64::from(TWITCH_CAP_KBPS));
        self.update(name, |dest| {
            dest.verdict = Some(verdict.view());
            dest.over_cap = over_cap;
        });
    }

    pub fn update_ingest(&self, change: impl FnOnce(&mut IngestStatus)) {
        let mut report = self.report.write().unwrap_or_else(PoisonError::into_inner);
        change(&mut report.ingest);
        self.metrics.record_ingest(&report.ingest);
    }

    /// Counted apart from the status, which has no total for the ingest.
    pub(crate) fn record_ingest_bytes(&self, bytes: usize) {
        self.metrics.record_ingest_bytes(bytes);
    }

    /// The metrics in the OpenMetrics text format.
    pub(crate) fn metrics_text(&self) -> String {
        // Not while the destinations are part way through being replaced.
        let _report = self.report.read().unwrap_or_else(PoisonError::into_inner);
        self.metrics.encode()
    }
}

/// Bitrate over the last ten seconds and frame rate over the last one.
///
/// Keyframes are many times the size of other frames and come about every two seconds, so a bitrate over one
/// second swings with them.
#[derive(Default)]
pub struct RateMeter {
    frames: VecDeque<(Instant, usize)>,
    bytes: usize,
    /// When frames began to arrive, after none for a whole window.
    since: Option<Instant>,
}

impl RateMeter {
    pub fn add(&mut self, now: Instant, bytes: usize) {
        self.expire(now);
        self.since.get_or_insert(now);
        self.frames.push_back((now, bytes));
        self.bytes += bytes;
    }

    pub fn kbps(&mut self, now: Instant) -> f64 {
        self.expire(now);
        let Some(since) = self.since else {
            return 0.0;
        };
        // Until the window fills, only the time covered so far counts.
        let covered = now.duration_since(since).clamp(FPS_WINDOW, BITRATE_WINDOW);
        self.bytes as f64 * 8.0 / 1000.0 / covered.as_secs_f64()
    }

    pub fn fps(&mut self, now: Instant) -> f64 {
        self.expire(now);
        let recent = self
            .frames
            .iter()
            .rev()
            .take_while(|(at, _)| now.duration_since(*at) < FPS_WINDOW)
            .count();
        recent as f64 / FPS_WINDOW.as_secs_f64()
    }

    fn expire(&mut self, now: Instant) {
        while let Some(&(at, bytes)) = self.frames.front()
            && now.duration_since(at) >= BITRATE_WINDOW
        {
            self.frames.pop_front();
            self.bytes -= bytes;
        }
        if self.frames.is_empty() {
            self.since = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::verdict::Verdict;

    #[test]
    fn frame_rate_covers_the_last_second() {
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        let mut meter = RateMeter::default();
        assert_eq!(meter.fps(at(0)), 0.0);
        // 25 fps for two seconds.
        for i in 0..50 {
            meter.add(at(i * 40), 1000);
        }
        assert_eq!(meter.fps(at(1960)), 25.0);
        // Falls to nothing once frames stop.
        assert_eq!(meter.fps(at(2480)), 12.0);
        assert_eq!(meter.fps(at(3000)), 0.0);
    }

    #[test]
    fn bitrate_is_steady_across_keyframes() {
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        let mut meter = RateMeter::default();
        // 25 fps with a keyframe ten times the size every two seconds: 236 kbps.
        for i in 0..750 {
            meter.add(at(i * 40), if i % 50 == 0 { 10_000 } else { 1000 });
            if i >= 250 {
                let kbps = meter.kbps(at(i * 40));
                assert!((235.0..=237.0).contains(&kbps), "{kbps} at frame {i}");
            }
        }
    }

    #[test]
    fn bitrate_is_right_before_the_window_fills_and_after_a_gap() {
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        let mut meter = RateMeter::default();
        assert_eq!(meter.kbps(at(0)), 0.0);
        // A lone frame is not divided by next to no time.
        meter.add(at(0), 1000);
        assert_eq!(meter.kbps(at(0)), 8.0);
        for i in 1..50 {
            meter.add(at(i * 40), 1000);
        }
        assert_eq!(meter.kbps(at(2000)), 200.0);
        // Falls to nothing once frames stop.
        assert_eq!(meter.kbps(at(12_000)), 0.0);
        // Starts over, rather than counting the gap.
        for i in 0..50 {
            meter.add(at(60_000 + i * 40), 1000);
        }
        assert_eq!(meter.kbps(at(62_000)), 200.0);
    }

    #[test]
    fn an_enabled_twitch_destination_caps_the_others() {
        let toml = |twitch_enabled| {
            format!(
                "[ingest]\nkey_env = \"K\"\n\
                 [[destination]]\nname = \"tv\"\npreset = \"twitch\"\n\
                 server = \"us-east-ohio\"\nkey_env = \"K\"\nenabled = {twitch_enabled}\n\
                 [[destination]]\nname = \"test\"\npreset = \"null\"\n"
            )
        };
        let messages = |twitch_enabled, name: &str, video_kbps| {
            let env = |_: &str| Some("test-key".into());
            let config = Config::from_toml_str(&toml(twitch_enabled), &env).unwrap();
            let status = StatusBoard::new(&config.destinations);
            let info = StreamInfo {
                video_kbps: Some(video_kbps),
                ..StreamInfo::default()
            };
            status.set_verdict(name, Verdict::Ok, &info);
            let report = status.report();
            let dest = report.destinations.into_iter().find(|d| d.name == name);
            dest.unwrap().verdict.unwrap()
        };
        let capped = messages(true, "test", 6001.0);
        assert_eq!(capped.level, VerdictLevel::Warn);
        assert_eq!(
            capped.messages,
            ["stream capped by twitch at 6000 kbps (no transcoding)"]
        );
        for untouched in [
            messages(true, "test", 6000.0),
            messages(true, "tv", 9000.0),
            messages(false, "test", 9000.0),
        ] {
            assert_eq!(untouched, Verdict::Ok.view());
        }
    }

    #[test]
    fn the_twitch_cap_note_follows_the_enabled_set() {
        let toml = "[ingest]\nkey_env = \"K\"\n\
                    [[destination]]\nname = \"tv\"\npreset = \"twitch\"\n\
                    server = \"us-east-ohio\"\nkey_env = \"K\"\n\
                    [[destination]]\nname = \"test\"\npreset = \"null\"\n";
        let config = Config::from_toml_str(toml, &|_| Some("test-key".into())).unwrap();
        let mut destinations = config.destinations;
        let status = StatusBoard::new(&destinations);
        let info = StreamInfo {
            video_kbps: Some(9000.0),
            ..StreamInfo::default()
        };
        status.set_verdict("test", Verdict::Ok, &info);
        let level = || {
            status.report().destinations[1]
                .verdict
                .clone()
                .unwrap()
                .level
        };
        assert_eq!(level(), VerdictLevel::Warn);
        // Toggled off, then on: the verdict already shown follows.
        let fresh = HashSet::from(["tv".to_owned()]);
        for (enabled, expected) in [(false, VerdictLevel::Ok), (true, VerdictLevel::Warn)] {
            destinations[0].enabled = enabled;
            status.set_destinations(&destinations, &fresh);
            assert_eq!(level(), expected);
        }
        // Removed altogether.
        status.set_destinations(&destinations[1..], &HashSet::new());
        let dest = status.report().destinations.remove(0);
        assert_eq!(dest.verdict.unwrap(), Verdict::Ok.view());
    }

    #[test]
    fn metrics_follow_the_destinations() {
        let toml = "[ingest]\nkey_env = \"K\"\n\
                    [[destination]]\nname = \"one\"\npreset = \"null\"\n\
                    [[destination]]\nname = \"two\"\npreset = \"null\"\n";
        let config = Config::from_toml_str(toml, &|_| Some("test-key".into())).unwrap();
        let status = StatusBoard::new(&config.destinations);
        let bytes = |name| format!("rtmp_router_output_bytes_total{{destination=\"{name}\"}}");
        assert!(
            status
                .metrics_text()
                .contains(&format!("{} 0\n", bytes("one")))
        );
        status.update("one", |s| s.bytes_sent = 7);
        assert!(
            status
                .metrics_text()
                .contains(&format!("{} 7\n", bytes("one")))
        );
        // Removed destinations leave no series behind.
        status.set_destinations(&config.destinations[1..], &HashSet::new());
        let text = status.metrics_text();
        assert!(!text.contains("destination=\"one\""), "{text}");
        assert!(text.contains(&bytes("two")), "{text}");
    }

    #[test]
    fn states_serialize_in_lowercase() {
        let json = |state| serde_json::to_value(state).unwrap();
        assert_eq!(json(DestState::Reconnecting), "reconnecting");
        assert_eq!(serde_json::to_value(IngestState::Grace).unwrap(), "grace");
        assert_eq!(serde_json::to_value(VerdictLevel::Warn).unwrap(), "warn");
    }
}
