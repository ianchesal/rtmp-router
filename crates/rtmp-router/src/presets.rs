//! Built-in destination presets: server URLs and what each service accepts.

use rtmp_core::{AudioCodec, VideoCodec};

/// What a destination accepts. `None` means no restriction.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct CodecRules {
    pub video_codecs: Option<Vec<VideoCodec>>,
    pub audio_codecs: Option<Vec<AudioCodec>>,
    pub max_video_kbps: Option<u32>,
    pub max_audio_kbps: Option<u32>,
    pub keyint_s: Option<f64>,
}

#[derive(Debug)]
pub struct Preset {
    pub name: &'static str,
    /// `server` key and URL.
    pub servers: &'static [(&'static str, &'static str)],
    pub default_server: Option<&'static str>,
    pub rules: fn() -> CodecRules,
}

// Twitch ingest servers, copied on 2026-12-26 from
// https://raw.githubusercontent.com/obsproject/obs-studio/master/plugins/rtmp-services/data/services.json
// Each key is a slug of the OBS server name.
const TWITCH_SERVERS: &[(&str, &str)] = &[
    (
        "asia-pacific-mumbai",
        "rtmp://aps30.contribute.live-video.net/app/",
    ),
    (
        "asia-pacific-seoul",
        "rtmp://apn20.contribute.live-video.net/app/",
    ),
    (
        "asia-pacific-singapore",
        "rtmp://aps10.contribute.live-video.net/app/",
    ),
    (
        "asia-pacific-sydney",
        "rtmp://aps20.contribute.live-video.net/app/",
    ),
    (
        "asia-pacific-tokyo",
        "rtmp://apn10.contribute.live-video.net/app/",
    ),
    (
        "europe-frankfurt",
        "rtmp://euc10.contribute.live-video.net/app/",
    ),
    (
        "europe-ireland",
        "rtmp://euw10.contribute.live-video.net/app/",
    ),
    (
        "europe-paris",
        "rtmp://euw30.contribute.live-video.net/app/",
    ),
    (
        "europe-stockholm",
        "rtmp://eun10.contribute.live-video.net/app/",
    ),
    (
        "south-america-sao-paulo",
        "rtmp://sae10.contribute.live-video.net/app/",
    ),
    (
        "us-east-n-virginia",
        "rtmp://use10.contribute.live-video.net/app/",
    ),
    (
        "us-east-ohio",
        "rtmp://use20.contribute.live-video.net/app/",
    ),
    (
        "us-west-oregon",
        "rtmp://usw20.contribute.live-video.net/app/",
    ),
];

const YOUTUBE_SERVERS: &[(&str, &str)] = &[
    ("primary", "rtmps://a.rtmps.youtube.com:443/live2"),
    ("backup", "rtmps://b.rtmps.youtube.com:443/live2?backup=1"),
    ("primary-rtmp", "rtmp://a.rtmp.youtube.com/live2"),
    ("backup-rtmp", "rtmp://b.rtmp.youtube.com/live2?backup=1"),
];

/// The network presets come first: [`network_presets`] relies on it.
static PRESETS: [Preset; 5] = [
    Preset {
        name: "soop",
        servers: &[("default", "rtmp://stream.soop.live/app/")],
        default_server: Some("default"),
        rules: || network_rules(&[VideoCodec::H264], 8000, 192),
    },
    Preset {
        name: "twitch",
        servers: TWITCH_SERVERS,
        default_server: None,
        rules: || network_rules(&[VideoCodec::H264], 6000, 320),
    },
    Preset {
        name: "youtube",
        servers: YOUTUBE_SERVERS,
        default_server: Some("primary"),
        rules: || {
            let video = [VideoCodec::H264, VideoCodec::Hevc, VideoCodec::Av1];
            network_rules(&video, 51000, 160)
        },
    },
    Preset {
        name: "null",
        servers: &[],
        default_server: None,
        rules: CodecRules::default,
    },
    Preset {
        name: "custom",
        servers: &[],
        default_server: None,
        rules: CodecRules::default,
    },
];

fn network_rules(video: &[VideoCodec], video_kbps: u32, audio_kbps: u32) -> CodecRules {
    CodecRules {
        video_codecs: Some(video.to_vec()),
        audio_codecs: Some(vec![AudioCodec::Aac]),
        max_video_kbps: Some(video_kbps),
        max_audio_kbps: Some(audio_kbps),
        keyint_s: Some(2.0),
    }
}

/// Looks up `soop`, `twitch`, `youtube`, `null` or `custom`.
pub fn preset(name: &str) -> Option<&'static Preset> {
    PRESETS.iter().find(|p| p.name == name)
}

/// soop, twitch and youtube.
pub fn network_presets() -> &'static [Preset] {
    &PRESETS[..3]
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtmp_core::url::RtmpTarget;

    fn rules(name: &str) -> CodecRules {
        (preset(name).unwrap().rules)()
    }

    fn expected(video: &[VideoCodec], video_kbps: u32, audio_kbps: u32) -> CodecRules {
        CodecRules {
            video_codecs: Some(video.to_vec()),
            audio_codecs: Some(vec![AudioCodec::Aac]),
            max_video_kbps: Some(video_kbps),
            max_audio_kbps: Some(audio_kbps),
            keyint_s: Some(2.0),
        }
    }

    #[test]
    fn soop_rules_match_spec() {
        assert_eq!(rules("soop"), expected(&[VideoCodec::H264], 8000, 192));
        let soop = preset("soop").unwrap();
        assert_eq!(soop.default_server, Some("default"));
        assert_eq!(soop.servers, [("default", "rtmp://stream.soop.live/app/")]);
    }

    #[test]
    fn twitch_rules_match_spec() {
        assert_eq!(rules("twitch"), expected(&[VideoCodec::H264], 6000, 320));
        let twitch = preset("twitch").unwrap();
        assert_eq!(twitch.servers.len(), 13);
        assert_eq!(twitch.default_server, None);
    }

    #[test]
    fn youtube_rules_match_spec() {
        use VideoCodec::{Av1, H264, Hevc};
        assert_eq!(rules("youtube"), expected(&[H264, Hevc, Av1], 51000, 160));
        let youtube = preset("youtube").unwrap();
        assert_eq!(youtube.default_server, Some("primary"));
        assert_eq!(
            youtube.servers,
            [
                ("primary", "rtmps://a.rtmps.youtube.com:443/live2"),
                ("backup", "rtmps://b.rtmps.youtube.com:443/live2?backup=1"),
                ("primary-rtmp", "rtmp://a.rtmp.youtube.com/live2"),
                ("backup-rtmp", "rtmp://b.rtmp.youtube.com/live2?backup=1"),
            ]
        );
    }

    #[test]
    fn null_and_custom_accept_anything() {
        for name in ["null", "custom"] {
            assert_eq!(rules(name), CodecRules::default(), "{name}");
        }
        assert!(preset("kick").is_none());
    }

    #[test]
    fn network_presets_are_soop_twitch_youtube() {
        let names: Vec<_> = network_presets().iter().map(|p| p.name).collect();
        assert_eq!(names, ["soop", "twitch", "youtube"]);
    }

    #[test]
    fn twitch_server_keys_are_slugs() {
        for (key, _) in preset("twitch").unwrap().servers {
            let ok = key.split('-').all(|part| {
                !part.is_empty()
                    && part
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
            });
            assert!(ok, "{key}");
        }
    }

    #[test]
    fn every_preset_url_parses() {
        for p in network_presets() {
            for (key, url) in p.servers {
                assert!(RtmpTarget::parse(url).is_ok(), "{} {key}", p.name);
            }
        }
    }
}
