//! How a destination judges the stream: by its codecs, bitrates and keyframe interval.
//!
//! Messages name destinations, never their URLs or keys.

use crate::presets::CodecRules;
use crate::status::{VerdictLevel, VerdictView};
use crate::stream_info::StreamInfo;

/// How far the observed keyframe interval may be from the expected one.
const KEYINT_TOLERANCE_S: f64 = 0.5;

#[derive(Clone, Debug, PartialEq)]
pub enum Verdict {
    Ok,
    /// The destination takes the stream, but may not like it.
    Warn(Vec<String>),
    /// The destination can't take the stream, so is not connected to.
    Refused(String),
}

impl Verdict {
    pub fn view(self) -> VerdictView {
        let (level, messages) = match self {
            Verdict::Ok => (VerdictLevel::Ok, Vec::new()),
            Verdict::Warn(messages) => (VerdictLevel::Warn, messages),
            Verdict::Refused(message) => (VerdictLevel::Refused, vec![message]),
        };
        VerdictView { level, messages }
    }
}

/// What is not yet known about the stream is taken to be acceptable.
pub fn evaluate(info: &StreamInfo, rules: &CodecRules, dest_name: &str) -> Verdict {
    let video = info.video.filter(|codec| {
        let accepted = rules.video_codecs.as_ref();
        accepted.is_some_and(|accepted| !accepted.contains(codec))
    });
    let audio = info.audio.filter(|codec| {
        let accepted = rules.audio_codecs.as_ref();
        accepted.is_some_and(|accepted| !accepted.contains(codec))
    });
    let refused = video
        .map(|codec| codec.name())
        .or_else(|| audio.map(|codec| codec.name()));
    if let Some(codec) = refused {
        return Verdict::Refused(format!("codec {codec} not accepted by {dest_name}"));
    }

    let mut warnings = Vec::new();
    for (kind, kbps, max) in [
        ("video", info.video_kbps, rules.max_video_kbps),
        ("audio", info.audio_kbps, rules.max_audio_kbps),
    ] {
        if let (Some(kbps), Some(max)) = (kbps, max)
            && kbps > f64::from(max)
        {
            warnings.push(format!(
                "{kind} bitrate {kbps:.0} kbps over {dest_name} limit {max}"
            ));
        }
    }
    if let (Some(seen), Some(expected)) = (info.keyint_s, rules.keyint_s)
        && (seen - expected).abs() > KEYINT_TOLERANCE_S
    {
        warnings.push(format!(
            "keyframe interval {seen:.1}s, {dest_name} expects {expected:.1}s"
        ));
    }
    if warnings.is_empty() {
        Verdict::Ok
    } else {
        Verdict::Warn(warnings)
    }
}

#[cfg(test)]
mod tests {
    use rtmp_core::{AudioCodec, VideoCodec};

    use super::*;
    use crate::presets::preset;

    fn soop(info: &StreamInfo) -> Verdict {
        evaluate(info, &(preset("soop").unwrap().rules)(), "soop")
    }

    /// A stream which suits every preset.
    fn good() -> StreamInfo {
        StreamInfo {
            video: Some(VideoCodec::H264),
            audio: Some(AudioCodec::Aac),
            video_kbps: Some(6000.0),
            audio_kbps: Some(160.0),
            keyint_s: Some(2.0),
            ..StreamInfo::default()
        }
    }

    fn warning(message: &str) -> Verdict {
        Verdict::Warn(vec![message.into()])
    }

    #[test]
    fn h264_ok_for_soop() {
        assert_eq!(soop(&good()), Verdict::Ok);
    }

    #[test]
    fn hevc_refused_for_soop() {
        let info = StreamInfo {
            video: Some(VideoCodec::Hevc),
            ..good()
        };
        let refused = Verdict::Refused("codec hevc not accepted by soop".into());
        assert_eq!(soop(&info), refused);
    }

    #[test]
    fn audio_codec_outside_the_list_is_refused() {
        let info = StreamInfo {
            audio: Some(AudioCodec::Other(2)),
            ..good()
        };
        let refused = Verdict::Refused("codec unknown not accepted by soop".into());
        assert_eq!(soop(&info), refused);
    }

    #[test]
    fn bitrate_over_warns() {
        let info = StreamInfo {
            video_kbps: Some(9000.0),
            ..good()
        };
        assert_eq!(
            soop(&info),
            warning("video bitrate 9000 kbps over soop limit 8000")
        );
        let info = StreamInfo {
            audio_kbps: Some(320.0),
            ..good()
        };
        assert_eq!(
            soop(&info),
            warning("audio bitrate 320 kbps over soop limit 192")
        );
    }

    #[test]
    fn keyint_within_tolerance_ok() {
        for keyint_s in [1.5, 2.4, 2.5] {
            let info = StreamInfo {
                keyint_s: Some(keyint_s),
                ..good()
            };
            assert_eq!(soop(&info), Verdict::Ok, "{keyint_s}");
        }
    }

    #[test]
    fn keyint_outside_warns() {
        for (keyint_s, shown) in [(3.0, "3.0"), (1.0, "1.0")] {
            let info = StreamInfo {
                keyint_s: Some(keyint_s),
                ..good()
            };
            let message = format!("keyframe interval {shown}s, soop expects 2.0s");
            assert_eq!(soop(&info), warning(&message));
        }
    }

    #[test]
    fn unknown_info_is_ok() {
        assert_eq!(soop(&StreamInfo::default()), Verdict::Ok);
    }

    #[test]
    fn null_rules_accept_anything() {
        let info = StreamInfo {
            video: Some(VideoCodec::Other(2)),
            audio: Some(AudioCodec::Other(2)),
            video_kbps: Some(1e6),
            audio_kbps: Some(1e6),
            keyint_s: Some(60.0),
            ..StreamInfo::default()
        };
        let rules = (preset("null").unwrap().rules)();
        assert_eq!(evaluate(&info, &rules, "test"), Verdict::Ok);
    }
}
