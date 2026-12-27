//! What the router reports about itself, shared by the ingest, the outputs and the API.

use std::collections::VecDeque;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::{Duration, Instant};

use serde::Serialize;

use crate::config::Destination;
use crate::stream_info::StreamInfo;
use crate::verdict::Verdict;

/// Twitch's video limit. Without transcoding it holds for every destination.
const TWITCH_CAP_KBPS: u32 = 6000;
const RATE_WINDOW: Duration = Duration::from_secs(1);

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
        }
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
    /// An enabled destination uses the twitch preset.
    to_twitch: bool,
}

impl StatusBoard {
    pub fn new(destinations: &[Destination]) -> StatusBoard {
        let report = StatusReport {
            ingest: IngestStatus::without_publisher(IngestState::Idle),
            destinations: destinations.iter().map(DestStatus::new).collect(),
        };
        StatusBoard {
            report: Arc::new(RwLock::new(report)),
            to_twitch: destinations
                .iter()
                .any(|d| d.enabled && d.preset == "twitch"),
        }
    }

    pub fn report(&self) -> StatusReport {
        self.report
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Does nothing if there is no destination called `name`.
    pub fn update(&self, name: &str, change: impl FnOnce(&mut DestStatus)) {
        let mut report = self.report.write().unwrap_or_else(PoisonError::into_inner);
        if let Some(dest) = report.destinations.iter_mut().find(|d| d.name == name) {
            change(dest);
        }
    }

    /// Shows how the destination called `name` judges the stream, noting Twitch's
    /// cap on those which don't go to Twitch.
    pub fn set_verdict(&self, name: &str, verdict: Verdict, info: &StreamInfo) {
        let over_cap = self.to_twitch
            && info
                .video_kbps
                .is_some_and(|kbps| kbps > f64::from(TWITCH_CAP_KBPS));
        self.update(name, |dest| {
            let mut view = verdict.view();
            if over_cap && dest.preset != "twitch" {
                view.messages.push(format!(
                    "stream capped by twitch at {TWITCH_CAP_KBPS} kbps (no transcoding)"
                ));
                if view.level == VerdictLevel::Ok {
                    view.level = VerdictLevel::Warn;
                }
            }
            dest.verdict = Some(view);
        });
    }

    pub fn update_ingest(&self, change: impl FnOnce(&mut IngestStatus)) {
        let mut report = self.report.write().unwrap_or_else(PoisonError::into_inner);
        change(&mut report.ingest);
    }
}

/// Bitrate and frame rate over the last second.
#[derive(Default)]
pub struct RateMeter {
    frames: VecDeque<(Instant, usize)>,
    bytes: usize,
}

impl RateMeter {
    pub fn add(&mut self, now: Instant, bytes: usize) {
        self.frames.push_back((now, bytes));
        self.bytes += bytes;
        self.expire(now);
    }

    pub fn kbps(&mut self, now: Instant) -> f64 {
        self.expire(now);
        self.bytes as f64 * 8.0 / 1000.0 / RATE_WINDOW.as_secs_f64()
    }

    pub fn fps(&mut self, now: Instant) -> f64 {
        self.expire(now);
        self.frames.len() as f64 / RATE_WINDOW.as_secs_f64()
    }

    fn expire(&mut self, now: Instant) {
        while let Some(&(at, bytes)) = self.frames.front()
            && now.duration_since(at) >= RATE_WINDOW
        {
            self.frames.pop_front();
            self.bytes -= bytes;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::verdict::Verdict;

    #[test]
    fn rate_meter_covers_the_last_second() {
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        let mut meter = RateMeter::default();
        assert_eq!((meter.kbps(at(0)), meter.fps(at(0))), (0.0, 0.0));
        // 25 fps of 1000 byte frames for two seconds.
        for i in 0..50 {
            meter.add(at(i * 40), 1000);
        }
        assert_eq!(meter.fps(at(1960)), 25.0);
        assert_eq!(meter.kbps(at(1960)), 200.0);
        // Falls to nothing once frames stop.
        assert_eq!(meter.fps(at(2480)), 12.0);
        assert_eq!((meter.kbps(at(3000)), meter.fps(at(3000))), (0.0, 0.0));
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
    fn states_serialize_in_lowercase() {
        let json = |state| serde_json::to_value(state).unwrap();
        assert_eq!(json(DestState::Reconnecting), "reconnecting");
        assert_eq!(serde_json::to_value(IngestState::Grace).unwrap(), "grace");
        assert_eq!(serde_json::to_value(VerdictLevel::Warn).unwrap(), "warn");
    }
}
