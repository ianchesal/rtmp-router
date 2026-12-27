//! The status page, the runtime toggles and config reload.

mod common;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::time::Duration;

use common::sinks::*;
use common::*;
use rtmp_core::amf0::{self, Amf0Value};
use rtmp_router::app::{self, RouterHandle, StartOptions};
use rtmp_router::config::Config;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const DEST_KEY: &str = "test-destination-key";
const FAST_BACKOFF: &str = "backoff_initial_ms = 50\nbackoff_max_ms = 200";

/// The status code and body of the reply.
async fn http(addr: SocketAddr, method: &str, path: &str) -> (u16, String) {
    http_with(addr, method, path, "").await
}

/// `headers` are more header lines, each ending with CRLF.
async fn http_with(addr: SocketAddr, method: &str, path: &str, headers: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.expect("API accepts");
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 0\r\nConnection: close\r\n{headers}\r\n"
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    let (head, body) = response.split_once("\r\n\r\n").expect("an HTTP response");
    let code = head.split(' ').nth(1).unwrap().parse().unwrap();
    (code, body.to_owned())
}

async fn toggle(router: &RouterHandle, name: &str, action: &str) {
    let path = format!("/api/destinations/{name}/{action}");
    let (code, body) = http(router.api_addr, "POST", &path).await;
    assert_eq!((code, body.as_str()), (204, ""));
}

async fn reload(router: &RouterHandle) -> (u16, Value) {
    let (code, body) = http(router.api_addr, "POST", "/api/reload").await;
    (code, serde_json::from_str(&body).expect("a JSON body"))
}

fn dest<'a>(status: &'a Value, name: &str) -> &'a Value {
    let all = status["destinations"].as_array().unwrap();
    all.iter().find(|d| d["name"] == name).unwrap()
}

async fn wait_state(router: &RouterHandle, name: &str, state: &str) -> Value {
    let pred = |s: &Value| dest(s, name)["state"] == state;
    let status = wait_for(router.api_addr, pred, TIMEOUT).await;
    dest(&status, name).clone()
}

/// A config file, and the key files it names, in a directory of its own.
struct ConfigFile {
    path: PathBuf,
    ingest_key: PathBuf,
    dest_key: PathBuf,
}

impl ConfigFile {
    fn new(test: &str) -> ConfigFile {
        let dir = tmp_path(test);
        std::fs::create_dir_all(&dir).unwrap();
        let file = ConfigFile {
            path: dir.join("config.toml"),
            ingest_key: dir.join("ingest.key"),
            dest_key: dir.join("dest.key"),
        };
        std::fs::write(&file.ingest_key, INGEST_KEY).unwrap();
        std::fs::write(&file.dest_key, DEST_KEY).unwrap();
        file
    }

    fn write(&self, ingest_fields: &str, destinations: &[String]) {
        let toml = format!(
            "[ingest]\nlisten = \"127.0.0.1:0\"\nkey_file = {:?}\n\
             idle_timeout_ms = 60000\n{ingest_fields}\n\
             [api]\nlisten = \"127.0.0.1:0\"\n{}",
            self.ingest_key,
            destinations.concat()
        );
        std::fs::write(&self.path, toml).unwrap();
    }

    /// A destination which publishes to `sink`.
    fn destination(&self, name: &str, preset: &str, sink: &Sink, fields: &str) -> String {
        format!(
            "[[destination]]\nname = \"{name}\"\npreset = \"{preset}\"\n\
             url = \"{}\"\nkey_file = {:?}\n{FAST_BACKOFF}\n{fields}\n",
            sink.url(),
            self.dest_key
        )
    }

    async fn start(&self) -> RouterHandle {
        start_from(&self.path).await
    }
}

async fn start_from(path: &Path) -> RouterHandle {
    let opts = StartOptions {
        config_path: Some(path.to_owned()),
        ..StartOptions::default()
    };
    let config = Config::load(path).expect("test config is valid");
    app::start(config, opts).await.expect("router starts")
}

const NULL: &str = "[[destination]]\nname = \"test\"\npreset = \"null\"\n";

/// Publishes the headers and one keyframe, and stays connected.
async fn publish(router: &RouterHandle) -> Publisher {
    let mut publisher = Publisher::connect(router.ingest_addr, "live", INGEST_KEY)
        .await
        .unwrap();
    publisher.send_headers().await;
    publisher
}

fn has_video(connection: &[Seen]) -> bool {
    connection.iter().any(|s| matches!(s, Seen::Video(..)))
}

#[tokio::test]
async fn disable_then_enable_reconnects() {
    let sink = RecordingSink::start().await;
    let file = ConfigFile::new("api_toggle");
    file.write("", &[file.destination("a", "custom", &sink, "")]);
    let router = file.start().await;
    let _publisher = publish(&router).await;
    sink.wait_seen(|c| c.len() == 1 && has_video(&c[0])).await;
    // Already enabled, so left alone.
    toggle(&router, "a", "enable").await;

    toggle(&router, "a", "disable").await;
    assert_eq!(
        dest(&status(router.api_addr).await, "a")["state"],
        "disabled"
    );
    let seen = sink.wait_seen(|c| c[0].contains(&Seen::Closed)).await;
    assert!(seen[0].contains(&Seen::Unpublished), "{:?}", seen[0]);
    assert_eq!(sink.connections.load(Ordering::SeqCst), 1);

    toggle(&router, "a", "enable").await;
    sink.wait_seen(|c| c.len() == 2 && has_video(&c[1])).await;
    wait_state(&router, "a", "publishing").await;
    router.shutdown().await;
}

#[tokio::test]
async fn enable_clears_failed() {
    let sink = RejectingSink::start().await;
    let file = ConfigFile::new("api_failed");
    let fields = "max_publish_failures = 2";
    file.write("", &[file.destination("a", "custom", &sink, fields)]);
    let router = file.start().await;
    let _publisher = publish(&router).await;
    wait_state(&router, "a", "failed").await;
    assert_eq!(sink.attempts(), 2);

    toggle(&router, "a", "enable").await;
    // The count starts over, so two more attempts.
    wait_for(
        router.api_addr,
        |s| sink.attempts() == 4 && dest(s, "a")["state"] == "failed",
        TIMEOUT,
    )
    .await;

    // A reload retries it too, unchanged as it is.
    let (code, plan) = reload(&router).await;
    assert_eq!(code, 200);
    assert_eq!(plan["retried"], json!(["a"]));
    assert_eq!(plan["unchanged"], json!([]));
    wait_for(router.api_addr, |_| sink.attempts() == 6, TIMEOUT).await;
    router.shutdown().await;
}

#[tokio::test]
async fn reload_adds_destination_without_touching_existing() {
    let (first, second) = (RecordingSink::start().await, RecordingSink::start().await);
    let file = ConfigFile::new("api_reload_add");
    let a = file.destination("a", "custom", &first, "");
    file.write("", std::slice::from_ref(&a));
    let router = file.start().await;
    let _publisher = publish(&router).await;
    wait_state(&router, "a", "publishing").await;

    let b = file.destination("b", "custom", &second, "");
    file.write("", &[a.clone(), b]);
    let (code, plan) = reload(&router).await;
    assert_eq!(code, 200);
    assert_eq!(
        plan,
        json!({"added": ["b"], "removed": [], "changed": [], "retried": [],
               "unchanged": ["a"], "restart_required": []})
    );
    second.wait_seen(|c| c.len() == 1 && has_video(&c[0])).await;
    let status = status(router.api_addr).await;
    assert_eq!(dest(&status, "a")["reconnects"], 0);
    assert_eq!(dest(&status, "a")["state"], "publishing");
    assert_eq!(first.connections.load(Ordering::SeqCst), 1);

    // A rotated key file is a change, and a missing destination a removal.
    std::fs::write(&file.dest_key, "another-test-key\n").unwrap();
    file.write("grace_ms = 1", &[a]);
    let (code, plan) = reload(&router).await;
    assert_eq!(code, 200);
    assert_eq!(plan["changed"], json!(["a"]));
    assert_eq!(plan["removed"], json!(["b"]));
    assert_eq!(plan["restart_required"], json!(["ingest"]));
    second.wait_seen(|c| c[0].contains(&Seen::Closed)).await;
    let seen = first.wait_seen(|c| c.len() == 2 && has_video(&c[1])).await;
    assert!(seen[1].contains(&Seen::Publish {
        app: "live".into(),
        key: "another-test-key".into()
    }));
    let status = common::status(router.api_addr).await;
    assert_eq!(status["destinations"].as_array().unwrap().len(), 1);
    router.shutdown().await;
}

#[tokio::test]
async fn reload_keeps_a_toggle_until_the_file_changes_enabled() {
    let file = ConfigFile::new("api_reload_toggle");
    file.write("", &[NULL.into()]);
    let router = file.start().await;
    toggle(&router, "test", "disable").await;
    reload(&router).await;
    wait_state(&router, "test", "disabled").await;

    file.write("", &[format!("{NULL}enabled = false\n")]);
    reload(&router).await;
    toggle(&router, "test", "enable").await;
    reload(&router).await;
    wait_state(&router, "test", "idle").await;

    // The file changes `enabled`, so it wins, both ways.
    file.write("", &[NULL.into()]);
    reload(&router).await;
    file.write("", &[format!("{NULL}enabled = false\n")]);
    reload(&router).await;
    wait_state(&router, "test", "disabled").await;
    file.write("", &[NULL.into()]);
    reload(&router).await;
    wait_state(&router, "test", "idle").await;
    let _publisher = publish(&router).await;
    wait_state(&router, "test", "publishing").await;
    router.shutdown().await;
}

#[tokio::test]
async fn reload_leaves_alone_an_output_the_file_catches_up_with() {
    let sink = RecordingSink::start().await;
    let file = ConfigFile::new("api_reload_catch_up");
    file.write(
        "",
        &[file.destination("a", "custom", &sink, "enabled = false")],
    );
    let router = file.start().await;
    let _publisher = publish(&router).await;
    toggle(&router, "a", "enable").await;
    sink.wait_seen(|c| c.len() == 1 && has_video(&c[0])).await;
    wait_state(&router, "a", "publishing").await;

    file.write(
        "",
        &[file.destination("a", "custom", &sink, "enabled = true")],
    );
    let (code, plan) = reload(&router).await;
    assert_eq!(code, 200);
    assert_eq!(plan["unchanged"], json!(["a"]));
    assert_eq!(
        dest(&status(router.api_addr).await, "a")["state"],
        "publishing"
    );
    // Time for a replacement to connect, were there one.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(sink.connections.load(Ordering::SeqCst), 1);
    router.shutdown().await;
}

#[tokio::test]
async fn posts_from_another_origin_are_refused() {
    let file = ConfigFile::new("api_origin");
    file.write("", &[NULL.into()]);
    let router = file.start().await;
    let addr = router.api_addr;
    let disable = "/api/destinations/test/disable";
    let before = status(addr).await;
    // A reload which was let through would add `other`.
    let other = NULL.replace("\"test\"", "\"other\"");
    file.write("", &[NULL.into(), other]);

    let foreign = [
        "Origin: http://evil.example\r\n".to_owned(),
        // The same host on another port.
        "Origin: http://127.0.0.1:1\r\n".to_owned(),
        "Origin: null\r\n".to_owned(),
        format!("Origin: http://{addr}\r\nOrigin: http://evil.example\r\n"),
    ];
    for headers in &foreign {
        for path in [disable, "/api/destinations/test/enable", "/api/reload"] {
            let (code, _) = http_with(addr, "POST", path, headers).await;
            assert_eq!(code, 403, "{path} {headers:?}");
        }
    }
    assert_eq!(status(addr).await, before);

    // The page's own requests, and reads from anywhere.
    let own = format!("Origin: http://{addr}\r\n");
    assert_eq!(http_with(addr, "POST", disable, &own).await.0, 204);
    assert_eq!(http(addr, "POST", disable).await.0, 204);
    assert_eq!(http_with(addr, "POST", "/api/reload", &own).await.0, 200);
    let (code, _) = http_with(addr, "GET", "/api/status", &foreign[0]).await;
    assert_eq!(code, 200);
    router.shutdown().await;
}

#[tokio::test]
async fn reload_bad_config_keeps_running() {
    let file = ConfigFile::new("api_reload_bad");
    file.write("", &[NULL.into()]);
    let router = file.start().await;
    let before = status(router.api_addr).await;

    file.write("", &[format!("{NULL}nonsense = 1\n")]);
    let (code, body) = reload(&router).await;
    assert_eq!(code, 400);
    let error = body["error"].as_str().unwrap();
    assert!(error.starts_with("config line "), "{error}");
    assert_eq!(status(router.api_addr).await, before);
    router.shutdown().await;
}

#[tokio::test]
async fn status_page_served() {
    let router = start_null_router("", "").await;
    let (code, body) = http(router.api_addr, "GET", "/").await;
    assert_eq!(code, 200);
    assert!(body.contains("<title>rtmp-router</title>"));
    // Self-contained.
    for external in ["http://", "https://", "<link", " src="] {
        assert!(!body.contains(external), "{external}");
    }
    router.shutdown().await;
}

#[tokio::test]
async fn unknown_destination_404() {
    let router = start_null_router("", "").await;
    for action in ["enable", "disable"] {
        let path = format!("/api/destinations/nope/{action}");
        assert_eq!(http(router.api_addr, "POST", &path).await.0, 404);
    }
    router.shutdown().await;
}

#[tokio::test]
async fn twitch_cap_note_follows_toggles_and_reloads() {
    // A twitch preset, pointed at this machine.
    let sink = RecordingSink::start().await;
    let file = ConfigFile::new("api_twitch_cap");
    let tv = file.destination("tv", "twitch", &sink, "");
    file.write("", &[tv.clone(), NULL.into()]);
    let router = file.start().await;
    let mut publisher = publish(&router).await;
    let metadata = amf0::encode(&[
        Amf0Value::String("@setDataFrame".into()),
        Amf0Value::String("onMetaData".into()),
        Amf0Value::Object(vec![("videodatarate".into(), Amf0Value::Number(9000.0))]),
    ]);
    publisher.session.send_data(0, metadata);
    publisher.flush().await;

    let capped = |s: &Value| {
        let messages = &dest(s, "test")["verdict"]["messages"];
        messages.as_array().map(|m| {
            m.iter()
                .any(|m| m.as_str().unwrap().contains("capped by twitch"))
        })
    };
    let wait_capped = async |expected| {
        let pred = |s: &Value| capped(s) == Some(expected);
        wait_for(router.api_addr, pred, TIMEOUT).await;
    };
    wait_capped(true).await;
    toggle(&router, "tv", "disable").await;
    wait_capped(false).await;
    toggle(&router, "tv", "enable").await;
    wait_capped(true).await;
    file.write("", &[format!("{tv}enabled = false\n"), NULL.into()]);
    reload(&router).await;
    wait_capped(false).await;
    file.write("", &[NULL.into()]);
    reload(&router).await;
    wait_capped(false).await;
    router.shutdown().await;
}

/// The value of the sample written exactly as `series`.
fn sample(body: &str, series: &str) -> Option<f64> {
    body.lines()
        .find_map(|line| line.strip_prefix(series)?.strip_prefix(' '))
        .map(|value| value.parse().expect("a number"))
}

#[tokio::test(flavor = "multi_thread")]
async fn metrics_exposed_during_stream() {
    if !require_ffmpeg() {
        return;
    }
    let router = start_null_router("", "").await;
    let ffmpeg = ffmpeg_publish(&ingest_url(&router, "live", INGEST_KEY), 5, "libx264");
    tokio::time::sleep(Duration::from_secs(3)).await;

    let (code, body) = http(router.api_addr, "GET", "/metrics").await;
    assert_eq!(code, 200);
    let value =
        |series: &str| sample(&body, series).unwrap_or_else(|| panic!("no {series} in:\n{body}"));
    assert!(value("rtmp_router_output_bytes_total{destination=\"test\"}") > 0.0);
    assert!(value("rtmp_router_ingest_bytes_total") > 0.0);
    assert_eq!(value("rtmp_router_ingest_state{state=\"live\"}"), 1.0);
    assert_eq!(value("rtmp_router_ingest_state{state=\"idle\"}"), 0.0);
    let state = "rtmp_router_output_state{destination=\"test\",state=\"publishing\"}";
    assert_eq!(value(state), 1.0);
    for name in ["dropped_frames_total", "reconnects_total", "queue_ms"] {
        value(&format!(
            "rtmp_router_output_{name}{{destination=\"test\"}}"
        ));
    }
    assert!(body.ends_with("# EOF\n"), "{body}");
    assert!(!body.contains(INGEST_KEY));

    assert!(wait_child(ffmpeg).await.success());
    router.shutdown().await;
}

/// The type and body of each tag of an FLV file.
fn flv_tags(path: &Path) -> Vec<(u8, Vec<u8>)> {
    let file = std::fs::read(path).unwrap();
    // After the file header and the first previous-tag size.
    let mut rest = &file[13..];
    let mut tags = Vec::new();
    while !rest.is_empty() {
        let len = u32::from_be_bytes([0, rest[1], rest[2], rest[3]]) as usize;
        tags.push((rest[0], rest[11..11 + len].to_vec()));
        rest = &rest[11 + len + 4..];
    }
    tags
}

/// With the GOP cache over its cap there is no keyframe to start from.
#[tokio::test(flavor = "multi_thread")]
async fn output_enabled_mid_gop_waits_for_a_keyframe() {
    let sink = RecordingSink::start().await;
    let recording = tmp_path("mid_gop.flv");
    let toml = format!(
        "gop_cache_max_bytes = 1000\n{}enabled = false\n\
         [[destination]]\nname = \"d\"\npreset = \"custom\"\nurl = \"{}\"\n\
         key_env = \"DEST\"\nenabled = false\n",
        null_config(
            "idle_timeout_ms = 60000",
            &format!("record_path = {recording:?}")
        ),
        sink.url()
    );
    let router = start_router(&toml, &[("INGEST", INGEST_KEY), ("DEST", DEST_KEY)]).await;
    let mut publisher = publish(&router).await;
    let video = |first_byte: u8, id: u8| {
        let mut payload = vec![id; 600];
        payload[..5].copy_from_slice(&[first_byte, 1, 0, 0, 0]);
        payload
    };
    let sound = vec![0xaf, 1, 0x21];
    for id in 0..3 {
        publisher.session.send_video(33, video(0x27, id).into());
    }
    publisher.flush().await;
    // All of it has been measured, so it has gone through the hub too.
    wait_for(
        router.api_addr,
        |s| s["ingest"]["video_kbps"].as_f64().unwrap() > 14.4,
        TIMEOUT,
    )
    .await;
    for name in ["test", "d"] {
        toggle(&router, name, "enable").await;
        wait_state(&router, name, "publishing").await;
    }

    let session = &mut publisher.session;
    session.send_video(66, video(0x27, 3).into());
    session.send_audio(70, sound.clone().into());
    session.send_video(100, video(0x17, 4).into());
    session.send_video(133, video(0x27, 5).into());
    publisher.flush().await;

    let expected = [
        (9, AVC_HEADER.to_vec()),
        (8, AAC_HEADER.to_vec()),
        (8, sound),
        (9, video(0x17, 4)),
        (9, video(0x27, 5)),
    ];
    let is_last = |s: &Seen| matches!(s, Seen::Video(133, _));
    let seen = sink.wait_seen(|s| s[0].iter().any(is_last)).await;
    let received: Vec<_> = seen[0]
        .iter()
        .filter_map(|s| match s {
            Seen::Audio(_, payload) => Some((8, payload.clone())),
            Seen::Video(_, payload) => Some((9, payload.clone())),
            _ => None,
        })
        .collect();
    let summary = |tags: &[(u8, Vec<u8>)]| -> Vec<_> {
        tags.iter()
            .map(|(kind, payload)| (*kind, payload[..payload.len().min(6)].to_vec()))
            .collect()
    };
    assert_eq!(summary(&received), summary(&expected), "rtmp output");
    wait_for(
        router.api_addr,
        |s| {
            let dropped = |name| dest(s, name)["dropped_frames"].as_u64();
            dropped("test") == Some(1) && dropped("d") == Some(1)
        },
        TIMEOUT,
    )
    .await;
    router.shutdown().await;
    assert_eq!(flv_tags(&recording), expected, "null output");
}
