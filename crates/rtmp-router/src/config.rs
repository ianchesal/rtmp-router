//! The TOML configuration: schema, preset merge, key resolution and validation.
//!
//! No error here carries a key: values that could be a misplaced key are never echoed.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use rtmp_core::url::RtmpTarget;
use rtmp_core::{AudioCodec, VideoCodec};
use serde::Deserialize;

use crate::presets::{CodecRules, Preset, preset};
use crate::secret::Secret;

const DEFAULT_GOP_CACHE_MAX_BYTES: usize = 16 * 1024 * 1024;

type Env<'a> = dyn Fn(&str) -> Option<String> + 'a;

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("cannot read config file {}: {source}", path.display())]
    Read {
        path: PathBuf,
        source: std::io::Error,
    },
    /// The TOML itself is wrong. The source line is left out, as it may hold a key.
    #[error("config line {line}: {message}")]
    Parse { line: usize, message: String },
    #[error("{0}")]
    Invalid(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct OutputLimits {
    pub queue_max_ms: u32,
    pub queue_max_bytes: usize,
    pub stall_reconnect_ms: u64,
    pub backoff_initial_ms: u64,
    pub backoff_max_ms: u64,
    pub max_publish_failures: u32,
}

impl Default for OutputLimits {
    fn default() -> OutputLimits {
        OutputLimits {
            queue_max_ms: 3000,
            queue_max_bytes: 8 * 1024 * 1024,
            stall_reconnect_ms: 10_000,
            backoff_initial_ms: 1000,
            backoff_max_ms: 30_000,
            max_publish_failures: 5,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum DestinationKind {
    Null { record_path: Option<PathBuf> },
    Rtmp { target: RtmpTarget, key: Secret },
}

#[derive(Debug, Clone, PartialEq)]
pub struct Destination {
    pub name: String,
    pub preset: String,
    pub kind: DestinationKind,
    pub enabled: bool,
    pub rules: CodecRules,
    pub limits: OutputLimits,
}

#[derive(Debug, Clone, PartialEq)]
pub struct IngestConfig {
    pub listen: SocketAddr,
    pub app: String,
    pub key: Secret,
    pub grace_ms: u64,
    pub idle_timeout_ms: u64,
    pub seq_header_wait_ms: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ApiConfig {
    pub listen: SocketAddr,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Config {
    pub ingest: IngestConfig,
    pub api: ApiConfig,
    pub gop_cache_max_bytes: usize,
    pub destinations: Vec<Destination>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConfig {
    ingest: RawIngest,
    #[serde(default)]
    api: RawApi,
    gop_cache_max_bytes: Option<usize>,
    #[serde(default)]
    defaults: RawLimits,
    #[serde(default)]
    destination: Vec<RawDestination>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawIngest {
    listen: Option<SocketAddr>,
    app: Option<String>,
    key_env: Option<String>,
    key_file: Option<PathBuf>,
    grace_ms: Option<u64>,
    idle_timeout_ms: Option<u64>,
    seq_header_wait_ms: Option<u64>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawApi {
    listen: Option<SocketAddr>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawLimits {
    queue_max_ms: Option<u32>,
    queue_max_bytes: Option<usize>,
    stall_reconnect_ms: Option<u64>,
    backoff_initial_ms: Option<u64>,
    backoff_max_ms: Option<u64>,
    max_publish_failures: Option<u32>,
}

impl RawLimits {
    fn over(&self, base: &OutputLimits) -> OutputLimits {
        OutputLimits {
            queue_max_ms: self.queue_max_ms.unwrap_or(base.queue_max_ms),
            queue_max_bytes: self.queue_max_bytes.unwrap_or(base.queue_max_bytes),
            stall_reconnect_ms: self.stall_reconnect_ms.unwrap_or(base.stall_reconnect_ms),
            backoff_initial_ms: self.backoff_initial_ms.unwrap_or(base.backoff_initial_ms),
            backoff_max_ms: self.backoff_max_ms.unwrap_or(base.backoff_max_ms),
            max_publish_failures: self
                .max_publish_failures
                .unwrap_or(base.max_publish_failures),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDestination {
    name: String,
    preset: String,
    server: Option<String>,
    url: Option<String>,
    key_env: Option<String>,
    key_file: Option<PathBuf>,
    enabled: Option<bool>,
    record_path: Option<PathBuf>,
    video_codecs: Option<Vec<String>>,
    audio_codecs: Option<Vec<String>>,
    max_video_kbps: Option<u32>,
    max_audio_kbps: Option<u32>,
    keyint_s: Option<f64>,
    // Listed here, not flattened from `RawLimits`: serde cannot flatten and deny unknown fields.
    queue_max_ms: Option<u32>,
    queue_max_bytes: Option<usize>,
    stall_reconnect_ms: Option<u64>,
    backoff_initial_ms: Option<u64>,
    backoff_max_ms: Option<u64>,
    max_publish_failures: Option<u32>,
}

impl Config {
    pub fn load(path: &Path) -> Result<Config, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_owned(),
            source,
        })?;
        Config::from_toml_str(&text, &|name| std::env::var(name).ok())
    }

    pub fn from_toml_str(s: &str, env: &Env) -> Result<Config, ConfigError> {
        let raw: RawConfig = toml::from_str(s).map_err(|e| parse_error(s, &e))?;
        resolve(raw, env)
    }
}

fn parse_error(source: &str, error: &toml::de::Error) -> ConfigError {
    let start = error.span().map_or(0, |span| span.start);
    let before = &source.as_bytes()[..start.min(source.len())];
    let message = error.message();
    // These two quote the offending value, which may be a key.
    let message = if message.starts_with("invalid type") || message.starts_with("invalid value") {
        "a value has the wrong type or is out of range".to_owned()
    } else {
        message.to_owned()
    };
    ConfigError::Parse {
        line: before.iter().filter(|&&b| b == b'\n').count() + 1,
        message,
    }
}

fn resolve(raw: RawConfig, env: &Env) -> Result<Config, ConfigError> {
    let ingest = raw.ingest;
    let key_field = match ingest.key_file {
        Some(_) => "key_file",
        None => "key_env",
    };
    let key = resolve_key(ingest.key_env, ingest.key_file, env).map_err(|e| {
        ConfigError::Invalid(match e.field {
            Some(field) => format!("ingest.{field}: {}", e.reason),
            None => format!("ingest.key_env: {}", e.reason),
        })
    })?;
    let ingest = IngestConfig {
        listen: ingest
            .listen
            .unwrap_or_else(|| SocketAddr::from(([0, 0, 0, 0], 1935))),
        app: ingest.app.unwrap_or_else(|| "live".to_owned()),
        key,
        grace_ms: ingest.grace_ms.unwrap_or(10_000),
        idle_timeout_ms: ingest.idle_timeout_ms.unwrap_or(5000),
        seq_header_wait_ms: ingest.seq_header_wait_ms.unwrap_or(3000),
    };
    check_ingest(&ingest, key_field)?;
    let api = ApiConfig {
        listen: raw
            .api
            .listen
            .unwrap_or_else(|| SocketAddr::from(([0, 0, 0, 0], 8080))),
    };

    let defaults = raw.defaults.over(&OutputLimits::default());
    let mut names = HashSet::new();
    let mut destinations = Vec::with_capacity(raw.destination.len());
    for dest in raw.destination {
        let name = dest.name.clone();
        let invalid =
            |reason: String| ConfigError::Invalid(format!("destination {name:?}: {reason}"));
        if !names.insert(name.clone()) {
            return Err(invalid("name is used more than once".into()));
        }
        destinations.push(resolve_destination(dest, &defaults, env).map_err(invalid)?);
    }

    Ok(Config {
        ingest,
        api,
        gop_cache_max_bytes: raw
            .gop_cache_max_bytes
            .unwrap_or(DEFAULT_GOP_CACHE_MAX_BYTES),
        destinations,
    })
}

/// Rejects settings under which no publisher could ever be accepted, or stay.
fn check_ingest(ingest: &IngestConfig, key_field: &str) -> Result<(), ConfigError> {
    let invalid = |reason: String| Err(ConfigError::Invalid(format!("ingest.{reason}")));
    // The session cuts the publisher's key at the query, and slashes off its app.
    if ingest.key.expose().contains('?') {
        return invalid(format!("{key_field}: the key must not contain '?'"));
    }
    if ingest.app.starts_with('/') || ingest.app.ends_with('/') {
        return invalid("app: must not start or end with '/'".into());
    }
    if ingest.idle_timeout_ms == 0 {
        return invalid("idle_timeout_ms: must be more than 0".into());
    }
    Ok(())
}

/// The error is the reason only; the caller adds the destination name.
fn resolve_destination(
    raw: RawDestination,
    defaults: &OutputLimits,
    env: &Env,
) -> Result<Destination, String> {
    let preset = preset(&raw.preset)
        .ok_or("unknown preset (expected soop, twitch, youtube, null or custom)")?;

    let limits = RawLimits {
        queue_max_ms: raw.queue_max_ms,
        queue_max_bytes: raw.queue_max_bytes,
        stall_reconnect_ms: raw.stall_reconnect_ms,
        backoff_initial_ms: raw.backoff_initial_ms,
        backoff_max_ms: raw.backoff_max_ms,
        max_publish_failures: raw.max_publish_failures,
    }
    .over(defaults);

    let mut rules = (preset.rules)();
    if let Some(list) = raw.video_codecs {
        rules.video_codecs = Some(parse_list("video_codecs", &list, video_codec)?);
    }
    if let Some(list) = raw.audio_codecs {
        rules.audio_codecs = Some(parse_list("audio_codecs", &list, audio_codec)?);
    }
    rules.max_video_kbps = raw.max_video_kbps.or(rules.max_video_kbps);
    rules.max_audio_kbps = raw.max_audio_kbps.or(rules.max_audio_kbps);
    rules.keyint_s = raw.keyint_s.or(rules.keyint_s);

    let kind = if preset.name == "null" {
        let forbidden = [
            ("server", raw.server.is_some()),
            ("url", raw.url.is_some()),
            ("key_env", raw.key_env.is_some()),
            ("key_file", raw.key_file.is_some()),
        ];
        if let Some((field, _)) = forbidden.iter().find(|(_, set)| *set) {
            return Err(format!("preset null does not take {field}"));
        }
        DestinationKind::Null {
            record_path: raw.record_path,
        }
    } else {
        if raw.record_path.is_some() {
            return Err("record_path is only allowed with preset null".into());
        }
        let target = resolve_target(preset, raw.server.as_deref(), raw.url.as_deref())?;
        let key = resolve_key(raw.key_env, raw.key_file, env).map_err(|e| match e.field {
            Some(field) => format!("{field}: {}", e.reason),
            None => e.reason,
        })?;
        DestinationKind::Rtmp { target, key }
    };

    Ok(Destination {
        name: raw.name,
        preset: raw.preset,
        kind,
        enabled: raw.enabled.unwrap_or(true),
        rules,
        limits,
    })
}

fn resolve_target(
    preset: &Preset,
    server: Option<&str>,
    url: Option<&str>,
) -> Result<RtmpTarget, String> {
    let (field, url) = match (url, server) {
        (Some(_), Some(_)) => return Err("url and server cannot both be set".into()),
        (Some(url), None) => ("url", url),
        (None, server) => {
            if preset.servers.is_empty() {
                return Err(match server {
                    Some(_) => format!("preset {} has no named server; use url", preset.name),
                    None => format!("preset {} requires url", preset.name),
                });
            }
            let keys = || {
                let keys: Vec<_> = preset.servers.iter().map(|(key, _)| *key).collect();
                keys.join(", ")
            };
            let wanted = server.or(preset.default_server).ok_or_else(|| {
                format!(
                    "preset {} requires server (one of: {})",
                    preset.name,
                    keys()
                )
            })?;
            // The configured value is not echoed: it may be a misplaced key.
            let (_, url) = preset
                .servers
                .iter()
                .find(|(key, _)| *key == wanted)
                .ok_or_else(|| format!("unknown server (one of: {})", keys()))?;
            ("server", *url)
        }
    };
    RtmpTarget::parse(url).map_err(|e| format!("{field}: {e}"))
}

struct KeyError {
    /// `None` when neither or both sources are set.
    field: Option<&'static str>,
    reason: String,
}

fn resolve_key(
    key_env: Option<String>,
    key_file: Option<PathBuf>,
    env: &Env,
) -> Result<Secret, KeyError> {
    let (field, value) = match (key_env, key_file) {
        (Some(name), None) => {
            let value = env(&name).ok_or_else(|| {
                // Echo only what looks like a variable name, never a pasted key.
                let looks_like_name = name
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_');
                let shown = if looks_like_name { &name } else { "named" };
                KeyError {
                    field: Some("key_env"),
                    reason: format!("environment variable {shown} is not set"),
                }
            })?;
            ("key_env", value)
        }
        (None, Some(path)) => {
            // The path is not echoed: it may be a misplaced key.
            let value = std::fs::read_to_string(path).map_err(|e| KeyError {
                field: Some("key_file"),
                reason: format!("cannot read the file: {e}"),
            })?;
            ("key_file", value)
        }
        _ => {
            return Err(KeyError {
                field: None,
                reason: "exactly one of key_env or key_file is required".into(),
            });
        }
    };
    let trimmed = value.trim_ascii_end();
    if trimmed.is_empty() {
        return Err(KeyError {
            field: Some(field),
            reason: "the key is empty".into(),
        });
    }
    Ok(Secret::new(trimmed.to_owned()))
}

fn parse_list<T>(
    field: &str,
    names: &[String],
    parse: fn(&str) -> Option<T>,
) -> Result<Vec<T>, String> {
    names
        .iter()
        .map(|name| parse(name).ok_or_else(|| format!("{field}: unknown codec")))
        .collect()
}

fn video_codec(name: &str) -> Option<VideoCodec> {
    [VideoCodec::H264, VideoCodec::Hevc, VideoCodec::Av1]
        .into_iter()
        .find(|codec| codec.name() == name)
}

fn audio_codec(name: &str) -> Option<AudioCodec> {
    Some(AudioCodec::Aac).filter(|codec| codec.name() == name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtmp_core::VideoCodec;

    const INGEST: &str = "[ingest]\nkey_env = \"INGEST\"\n";

    fn env(name: &str) -> Option<String> {
        match name {
            "INGEST" | "RTMP_ROUTER_INGEST_KEY" => Some("test-ingest-key".into()),
            "K" | "SOOP_STREAM_KEY" => Some("test-soop-key".into()),
            "TWITCH_STREAM_KEY" => Some("test-twitch-key".into()),
            "YOUTUBE_STREAM_KEY" => Some("test-youtube-key".into()),
            "EMPTY" => Some(String::new()),
            "BLANK" => Some(" \r\n".into()),
            _ => None,
        }
    }

    fn load(toml: &str) -> Result<Config, ConfigError> {
        Config::from_toml_str(toml, &env)
    }

    /// Loads one `[[destination]]` after a valid `[ingest]`.
    fn dest(fields: &str) -> Result<Destination, ConfigError> {
        load(&format!("{INGEST}[[destination]]\n{fields}")).map(|mut c| c.destinations.remove(0))
    }

    fn error(result: Result<impl std::fmt::Debug, ConfigError>) -> String {
        result.unwrap_err().to_string()
    }

    fn target(d: &Destination) -> (&RtmpTarget, &Secret) {
        match &d.kind {
            DestinationKind::Rtmp { target, key } => (target, key),
            other => panic!("not an RTMP destination: {other:?}"),
        }
    }

    /// A temp file removed on drop.
    struct TempFile(PathBuf);

    impl TempFile {
        fn new(name: &str, contents: &str) -> TempFile {
            let path = std::env::temp_dir()
                .join(format!("rtmp-router-test-{}-{name}", std::process::id()));
            std::fs::write(&path, contents).unwrap();
            TempFile(path)
        }
    }

    impl Drop for TempFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    #[test]
    fn example_config_parses() {
        let config = load(include_str!("../config.example.toml")).unwrap();
        assert_eq!(config.ingest.listen, "0.0.0.0:1935".parse().unwrap());
        assert_eq!(config.ingest.app, "live");
        assert_eq!(config.api.listen, "0.0.0.0:8080".parse().unwrap());
        let names: Vec<_> = config.destinations.iter().map(|d| &d.name).collect();
        assert_eq!(names, ["test", "soop", "twitch", "youtube"]);
        assert_eq!(
            config.destinations[0].kind,
            DestinationKind::Null { record_path: None }
        );
        assert!(!config.destinations[3].enabled);
        let (twitch, key) = target(&config.destinations[2]);
        assert_eq!(twitch.host, "usw20.contribute.live-video.net");
        assert_eq!(key.expose(), "test-twitch-key");
    }

    #[test]
    fn built_in_defaults() {
        let config = load(&format!(
            "{INGEST}[[destination]]\nname = \"a\"\npreset = \"null\"\n"
        ))
        .unwrap();
        let i = &config.ingest;
        assert_eq!(
            (i.grace_ms, i.idle_timeout_ms, i.seq_header_wait_ms),
            (10000, 5000, 3000)
        );
        assert_eq!(config.gop_cache_max_bytes, 16_777_216);
        assert!(config.destinations[0].enabled);
        assert_eq!(
            config.destinations[0].limits,
            OutputLimits {
                queue_max_ms: 3000,
                queue_max_bytes: 8_388_608,
                stall_reconnect_ms: 10000,
                backoff_initial_ms: 1000,
                backoff_max_ms: 30000,
                max_publish_failures: 5,
            }
        );
    }

    #[test]
    fn secret_debug_redacted() {
        let config = load(include_str!("../config.example.toml")).unwrap();
        let debug = format!("{config:?} {config:#?}");
        for key in ["ingest", "soop", "twitch", "youtube"] {
            assert!(!debug.contains(&format!("test-{key}-key")), "{key}");
        }
        assert!(debug.contains("[redacted]"));
    }

    #[test]
    fn key_file_trailing_newline_is_trimmed() {
        let file = TempFile::new("trim", "abc\n");
        let d = dest(&format!(
            "name = \"a\"\npreset = \"soop\"\nkey_file = {:?}\n",
            file.0
        ))
        .unwrap();
        assert_eq!(target(&d).1.expose(), "abc");
    }

    #[test]
    fn unreadable_and_empty_key_files_rejected() {
        let soop = "name = \"a\"\npreset = \"soop\"\nkey_file = ";
        let msg = error(dest(&format!("{soop}\"/nonexistent/key\"\n")));
        assert!(msg.contains("\"a\"") && msg.contains("key_file"), "{msg}");
        let file = TempFile::new("empty", "\n");
        let msg = error(dest(&format!("{soop}{:?}\n", file.0)));
        assert!(msg.contains("key_file") && msg.contains("empty"), "{msg}");
    }

    #[test]
    fn empty_ingest_key_rejected() {
        for name in ["EMPTY", "BLANK"] {
            let msg = error(load(&format!("[ingest]\nkey_env = \"{name}\"\n")));
            assert!(msg.contains("ingest.key_env"), "{msg}");
            assert!(msg.contains("empty"), "{msg}");
        }
        let msg = error(load("[ingest]\n"));
        assert!(msg.contains("ingest.key_env"), "{msg}");
    }

    /// The session cuts what a publisher sends at the `?`.
    #[test]
    fn ingest_key_with_a_query_rejected() {
        let env = |_: &str| Some("s3cret?x=1".to_owned());
        let msg = error(Config::from_toml_str(INGEST, &env));
        assert!(msg.contains("ingest.key_env") && msg.contains('?'), "{msg}");
        assert!(!msg.contains("s3cret"), "{msg}");
        let file = TempFile::new("query", "s3cret?x=1\n");
        let msg = error(load(&format!("[ingest]\nkey_file = {:?}\n", file.0)));
        assert!(msg.contains("ingest.key_file"), "{msg}");
        // A destination's key may carry one.
        let toml =
            format!("{INGEST}[[destination]]\nname = \"a\"\npreset = \"soop\"\nkey_env = \"Q\"\n");
        let env = |name: &str| Some(if name == "Q" { "a?b=1" } else { "k" }.to_owned());
        assert!(Config::from_toml_str(&toml, &env).is_ok());
    }

    #[test]
    fn ingest_app_with_an_outer_slash_rejected() {
        for app in ["live/", "/live", "/"] {
            let msg = error(load(&format!("{INGEST}app = \"{app}\"\n")));
            assert!(msg.contains("ingest.app"), "{msg}");
        }
        let config = load(&format!("{INGEST}app = \"live/one\"\n")).unwrap();
        assert_eq!(config.ingest.app, "live/one");
    }

    #[test]
    fn zero_idle_timeout_rejected() {
        let msg = error(load(&format!("{INGEST}idle_timeout_ms = 0\n")));
        assert!(msg.contains("ingest.idle_timeout_ms"), "{msg}");
    }

    #[test]
    fn missing_env_var_rejected() {
        let msg = error(dest(
            "name = \"a\"\npreset = \"soop\"\nkey_env = \"NOPE\"\n",
        ));
        assert!(msg.contains("\"a\"") && msg.contains("key_env"), "{msg}");
        assert!(msg.contains("NOPE"), "{msg}");
        let msg = error(load("[ingest]\nkey_env = \"NOPE\"\n"));
        assert!(msg.contains("ingest.key_env"), "{msg}");
    }

    #[test]
    fn network_preset_needs_exactly_one_key_source() {
        for extra in ["", "key_env = \"K\"\nkey_file = \"/k\"\n"] {
            let msg = error(dest(&format!("name = \"a\"\npreset = \"soop\"\n{extra}")));
            assert!(msg.contains("exactly one of key_env or key_file"), "{msg}");
        }
    }

    #[test]
    fn keys_pasted_into_the_config_are_not_echoed() {
        const PASTED: &str = "live_123_pastedsecret";
        let soop = "name = \"a\"\npreset = \"soop\"\n";
        for fields in [
            format!("{soop}key_env = \"{PASTED}\"\n"),
            format!("{soop}key_file = \"{PASTED}\"\n"),
            format!("{soop}key = \"{PASTED}\"\n"),
            format!("{soop}key_env = \"K\"\nenabled = \"{PASTED}\"\n"),
            format!("{soop}key_env = \"K\"\nqueue_max_ms = \"{PASTED}\"\n"),
            format!("{soop}key_env = {PASTED}\n"),
        ] {
            let e = dest(&fields).unwrap_err();
            let msg = format!("{e} {e:?}");
            assert!(!msg.contains("pastedsecret"), "{msg}");
        }
    }

    #[test]
    fn toml_errors_give_the_line() {
        let msg = error(load("[ingest]\nkey_env = \"INGEST\"\nbogus = 1\n"));
        assert!(msg.contains("line 3") && msg.contains("bogus"), "{msg}");
    }

    #[test]
    fn twitch_requires_server() {
        let msg = error(dest("name = \"t\"\npreset = \"twitch\"\nkey_env = \"K\"\n"));
        assert!(
            msg.starts_with("destination \"t\": preset twitch requires server (one of: "),
            "{msg}"
        );
        assert!(
            msg.contains("us-west-oregon") && msg.ends_with(')'),
            "{msg}"
        );
    }

    #[test]
    fn url_and_server_conflict() {
        let msg = error(dest(
            "name = \"a\"\npreset = \"youtube\"\nkey_env = \"K\"\nserver = \"backup\"\n\
             url = \"rtmp://h/app\"\n",
        ));
        assert!(msg.contains("url") && msg.contains("server"), "{msg}");
    }

    #[test]
    fn url_overrides_preset_server() {
        let d = dest("name = \"a\"\npreset = \"twitch\"\nkey_env = \"K\"\nurl = \"rtmp://h/x\"\n")
            .unwrap();
        assert_eq!(target(&d).0.host, "h");
    }

    #[test]
    fn unknown_server_rejected() {
        for preset in ["soop", "custom", "null"] {
            let msg = error(dest(&format!(
                "name = \"a\"\npreset = \"{preset}\"\nserver = \"mars\"\n"
            )));
            assert!(msg.contains("\"a\"") && msg.contains("server"), "{msg}");
        }
    }

    #[test]
    fn unknown_preset_rejected() {
        let msg = error(dest("name = \"a\"\npreset = \"kick\"\n"));
        assert!(msg.contains("\"a\"") && msg.contains("preset"), "{msg}");
    }

    #[test]
    fn custom_requires_url() {
        let msg = error(dest("name = \"a\"\npreset = \"custom\"\nkey_env = \"K\"\n"));
        assert!(msg.contains("requires url"), "{msg}");
    }

    #[test]
    fn bad_url_rejected() {
        let msg = error(dest(
            "name = \"a\"\npreset = \"custom\"\nkey_env = \"K\"\nurl = \"http://h/x\"\n",
        ));
        assert!(msg.contains("\"a\": url"), "{msg}");
    }

    #[test]
    fn key_placeholder_never_holds_the_key() {
        let url =
            |url| format!("name = \"a\"\npreset = \"custom\"\nkey_env = \"K\"\nurl = \"{url}\"\n");
        let d = dest(&url("rtmp://h/obs?user=obs&pass={key}")).unwrap();
        assert_eq!(target(&d).0.app, "obs?user=obs&pass={key}");
        assert!(!format!("{d:?}").contains(target(&d).1.expose()));
        let msg = error(dest(&url("rtmp://h/obs/{key}")));
        assert!(msg.contains("\"a\": url: {key} is only"), "{msg}");
    }

    #[test]
    fn null_with_key_rejected() {
        for field in [
            "key_env = \"K\"",
            "key_file = \"/k\"",
            "url = \"rtmp://h/x\"",
        ] {
            let msg = error(dest(&format!("name = \"a\"\npreset = \"null\"\n{field}\n")));
            assert!(msg.contains("\"a\"") && msg.contains("null"), "{msg}");
        }
    }

    #[test]
    fn record_path_on_null() {
        let d = dest("name = \"a\"\npreset = \"null\"\nrecord_path = \"/tmp/x.flv\"\n").unwrap();
        assert_eq!(
            d.kind,
            DestinationKind::Null {
                record_path: Some("/tmp/x.flv".into())
            }
        );
    }

    #[test]
    fn record_path_on_network_preset_rejected() {
        let msg = error(dest(
            "name = \"a\"\npreset = \"soop\"\nkey_env = \"K\"\nrecord_path = \"/tmp/x.flv\"\n",
        ));
        assert!(msg.contains("record_path"), "{msg}");
    }

    #[test]
    fn duplicate_names_rejected() {
        let one = "[[destination]]\nname = \"a\"\npreset = \"null\"\n";
        let msg = error(load(&format!("{INGEST}{one}{one}")));
        assert!(msg.contains("\"a\"") && msg.contains("name"), "{msg}");
    }

    #[test]
    fn limits_precedence() {
        let config = load(&format!(
            "{INGEST}[defaults]\nqueue_max_ms = 100\nqueue_max_bytes = 200\n\
             [[destination]]\nname = \"a\"\npreset = \"null\"\nqueue_max_ms = 1\n"
        ))
        .unwrap();
        let limits = &config.destinations[0].limits;
        assert_eq!(limits.queue_max_ms, 1);
        assert_eq!(limits.queue_max_bytes, 200);
        assert_eq!(limits.stall_reconnect_ms, 10000);
    }

    #[test]
    fn youtube_backup_server_resolves() {
        let d = dest("name = \"y\"\npreset = \"youtube\"\nkey_env = \"K\"\nserver = \"backup\"\n")
            .unwrap();
        assert_eq!(target(&d).0.app, "live2?backup=1");
    }

    #[test]
    fn rule_override_replaces_preset_field() {
        let d = dest("name = \"s\"\npreset = \"soop\"\nkey_env = \"K\"\nmax_video_kbps = 6000\n")
            .unwrap();
        assert_eq!(d.rules.max_video_kbps, Some(6000));
        assert_eq!(d.rules.video_codecs, Some(vec![VideoCodec::H264]));
        assert_eq!(d.rules.max_audio_kbps, Some(192));
    }

    #[test]
    fn codec_lists_parse() {
        let d = dest(
            "name = \"a\"\npreset = \"null\"\nvideo_codecs = [\"hevc\", \"av1\"]\n\
             audio_codecs = [\"aac\"]\nkeyint_s = 4.0\n",
        )
        .unwrap();
        assert_eq!(
            d.rules.video_codecs,
            Some(vec![VideoCodec::Hevc, VideoCodec::Av1])
        );
        assert_eq!(d.rules.audio_codecs, Some(vec![AudioCodec::Aac]));
        assert_eq!(d.rules.keyint_s, Some(4.0));
        let msg = error(dest(
            "name = \"a\"\npreset = \"null\"\nvideo_codecs = [\"vp9\"]\n",
        ));
        assert!(msg.contains("\"a\": video_codecs"), "{msg}");
    }

    #[test]
    fn destination_equality_covers_resolved_key() {
        let with_key = |key: &'static str| {
            let toml = format!(
                "{INGEST}[[destination]]\nname = \"a\"\npreset = \"soop\"\nkey_env = \"X\"\n"
            );
            let lookup = move |name: &str| match name {
                "X" => Some(key.to_owned()),
                other => env(other),
            };
            Config::from_toml_str(&toml, &lookup).unwrap()
        };
        assert_eq!(with_key("one").destinations, with_key("one").destinations);
        assert_ne!(with_key("one").destinations, with_key("two").destinations);
    }

    #[test]
    fn load_reads_a_file() {
        let msg = error(Config::load(Path::new("/nonexistent/config.toml")));
        assert!(msg.contains("/nonexistent/config.toml"), "{msg}");
        let file = TempFile::new("config", "[ingest]\n");
        assert!(error(Config::load(&file.0)).contains("ingest.key_env"));
    }
}
