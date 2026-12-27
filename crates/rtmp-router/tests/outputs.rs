//! RTMP destinations, against sinks on this machine.

mod common;

use std::io::Write;
use std::process::Command;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use common::sinks::*;
use common::*;
use rtmp_core::amf0::{self, Amf0Value};
use rtmp_router::app::RouterHandle;
use serde_json::Value;
use tokio::task::JoinHandle;

const DEST_KEY: &str = "test-destination-key";
/// So that a test doesn't wait long for a retry.
const FAST_BACKOFF: &str = "backoff_initial_ms = 50\nbackoff_max_ms = 200";

/// A custom destination's part of the config.
fn destination(name: &str, url: &str, fields: &str) -> String {
    format!(
        "[[destination]]\nname = \"{name}\"\npreset = \"custom\"\n\
         url = \"{url}\"\nkey_env = \"DEST\"\n{fields}\n"
    )
}

async fn start_with(ingest_fields: &str, destinations: &[String], key: &str) -> RouterHandle {
    let toml = format!(
        "[ingest]\nlisten = \"127.0.0.1:0\"\nkey_env = \"INGEST\"\n{ingest_fields}\n\
         [api]\nlisten = \"127.0.0.1:0\"\n{}",
        destinations.concat()
    );
    start_router(&toml, &[("INGEST", INGEST_KEY), ("DEST", key)]).await
}

/// The router under test.
async fn start_outer(ingest_fields: &str, destinations: &[String]) -> RouterHandle {
    start_with(ingest_fields, destinations, DEST_KEY).await
}

/// Another router, serving as a sink which takes `DEST_KEY`.
async fn self_sink(ingest_fields: &str, null_fields: &str) -> RouterHandle {
    let toml = null_config(ingest_fields, null_fields);
    start_router(&toml, &[("INGEST", DEST_KEY)]).await
}

fn sink_url(sink: &RouterHandle) -> String {
    format!("rtmp://{}/live", sink.ingest_addr)
}

fn dest<'a>(status: &'a Value, name: &str) -> &'a Value {
    let all = status["destinations"].as_array().unwrap();
    all.iter().find(|d| d["name"] == name).unwrap()
}

fn is_publishing_at_30_fps(dest: &Value) -> bool {
    let fps = dest["fps"].as_f64().unwrap();
    dest["state"] == "publishing" && (25.0..=35.0).contains(&fps)
}

async fn wait_state(router: &RouterHandle, name: &str, state: &str) -> Value {
    let status = wait_for(
        router.api_addr,
        |s| dest(s, name)["state"] == state,
        TIMEOUT,
    )
    .await;
    dest(&status, name).clone()
}

/// Publishes until dropped.
struct Stream(JoinHandle<()>);

impl Drop for Stream {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// 30 fps video with a keyframe each second, and audio, without ffmpeg.
async fn stream(router: &RouterHandle, frame_len: usize) -> Stream {
    let mut publisher = Publisher::connect(router.ingest_addr, "live", INGEST_KEY)
        .await
        .unwrap();
    Stream(tokio::spawn(async move {
        publisher.send_headers().await;
        let mut frames = tokio::time::interval(Duration::from_micros(33_333));
        let mut i = 0u32;
        loop {
            i += 1;
            frames.tick().await;
            let ts = i * 100 / 3;
            let mut video = vec![0; frame_len.max(5)];
            video[0] = if i.is_multiple_of(30) { 0x17 } else { 0x27 };
            video[1] = 1;
            publisher.session.send_video(ts, video.into());
            let audio = Bytes::from_static(&[0xaf, 1, 0x21]);
            publisher.session.send_audio(ts, audio);
            publisher.flush().await;
        }
    }))
}

#[tokio::test(flavor = "multi_thread")]
async fn fans_out_to_two_self_sinks() {
    if !require_ffmpeg() {
        return;
    }
    let paths = [tmp_path("fan_out_a.flv"), tmp_path("fan_out_b.flv")];
    let mut sinks = Vec::new();
    for path in &paths {
        sinks.push(self_sink("grace_ms = 0", &format!("record_path = {path:?}")).await);
    }
    let router = start_outer(
        "grace_ms = 0",
        &[
            destination("a", &sink_url(&sinks[0]), ""),
            destination("b", &sink_url(&sinks[1]), ""),
        ],
    )
    .await;
    let ffmpeg = ffmpeg_publish(&ingest_url(&router, "live", INGEST_KEY), 5, "libx264");
    for sink in &sinks {
        wait_for(
            sink.api_addr,
            |s| is_publishing_at_30_fps(&s["destinations"][0]),
            TIMEOUT,
        )
        .await;
    }
    let status = wait_for(
        router.api_addr,
        |s| {
            ["a", "b"]
                .iter()
                .all(|d| is_publishing_at_30_fps(dest(s, d)))
        },
        TIMEOUT,
    )
    .await;
    for name in ["a", "b"] {
        let dest = dest(&status, name);
        assert!(dest["video_kbps"].as_f64().unwrap() > 0.0);
        assert!(dest["audio_kbps"].as_f64().unwrap() > 0.0);
        assert!(dest["bytes_sent"].as_u64().unwrap() > 0);
        assert_eq!(dest["detected"]["video"], "h264");
        assert_eq!(dest["reconnects"], 0);
        assert!(dest["last_error"].is_null());
    }

    assert!(wait_child(ffmpeg).await.success());
    for sink in &sinks {
        wait_state(sink, "test", "idle").await;
    }
    let counts = paths.map(|path| {
        let (_, packets) = probe(&path);
        packets.iter().map(Vec::len).sum::<usize>() as f64
    });
    assert!(counts[0] > 100.0, "{counts:?}");
    let difference = (counts[0] - counts[1]).abs() / counts[0];
    assert!(difference <= 0.05, "{counts:?}");
    router.shutdown().await;
    for sink in sinks {
        sink.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn independent_ffmpeg_sink_receives_valid_stream() {
    if !require_ffmpeg() {
        return;
    }
    let path = tmp_path("independent.flv");
    let port = free_port().await;
    let sink = ffmpeg_listen_sink(port, &path);
    let url = format!("rtmp://127.0.0.1:{port}/app");
    let fields = format!("key_env = \"SINK\"\n{FAST_BACKOFF}");
    let toml = null_config("grace_ms = 0", "")
        + &destination("ffmpeg", &url, &fields).replace("key_env = \"DEST\"\n", "");
    let router = start_router(&toml, &[("INGEST", INGEST_KEY), ("SINK", "key")]).await;
    let ffmpeg = ffmpeg_publish(&ingest_url(&router, "live", INGEST_KEY), 5, "libx264");
    wait_state(&router, "ffmpeg", "publishing").await;
    assert!(wait_child(ffmpeg).await.success());
    // It stops because the router ends the publish.
    assert!(wait_child(sink).await.success());

    let (codecs, packets) = probe(&path);
    let mut codecs: Vec<&str> = codecs.lines().collect();
    codecs.sort_unstable();
    assert_eq!(codecs, ["aac", "h264"]);
    for dts in packets {
        assert!(dts.len() > 100, "only {} packets", dts.len());
        assert!(dts.windows(2).all(|w| w[0] <= w[1]), "{dts:?}");
    }
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn stalled_sink_does_not_affect_others() {
    let stalling = StallingSink::start().await;
    let sink = self_sink("", "").await;
    let fields = format!("stall_reconnect_ms = 2000\nqueue_max_ms = 500\n{FAST_BACKOFF}");
    let router = start_outer(
        "",
        &[
            destination("stalled", &stalling.url(), &fields),
            destination("good", &sink_url(&sink), ""),
        ],
    )
    .await;
    // Large frames, to fill the socket buffers quickly.
    let _stream = stream(&router, 100_000).await;

    let status = wait_for(
        router.api_addr,
        |s| dest(s, "stalled")["dropped_frames"].as_u64().unwrap() > 0,
        TIMEOUT,
    )
    .await;
    // Frames are dropped once the queue holds 500 ms, so the stall has begun.
    assert_eq!(dest(&status, "stalled")["reconnects"], 0);
    let deadline = Instant::now() + Duration::from_millis(2000 + 3000);
    loop {
        let status = common::status(router.api_addr).await;
        let good = dest(&status, "good");
        assert!(is_publishing_at_30_fps(good), "{good:#}");
        assert_eq!(good["dropped_frames"], 0);
        if dest(&status, "stalled")["reconnects"].as_u64().unwrap() >= 1 {
            break;
        }
        assert!(Instant::now() < deadline, "no reconnect: {status:#}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let received = common::status(sink.api_addr).await;
    let received = &received["destinations"][0];
    assert!(is_publishing_at_30_fps(received), "{received:#}");
    assert_eq!(received["dropped_frames"], 0);
    router.shutdown().await;
    sink.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn unreachable_destination_does_not_affect_others() {
    let sink = self_sink("", "").await;
    let fields = format!("max_publish_failures = 1\n{FAST_BACKOFF}");
    let router = start_outer(
        "",
        &[
            destination("refused", "rtmp://127.0.0.1:1/live", &fields),
            destination("unknown", "rtmp://nonexistent.invalid/live", &fields),
            destination("good", &sink_url(&sink), ""),
        ],
    )
    .await;
    let _stream = stream(&router, 1000).await;
    wait_for(
        sink.api_addr,
        |s| s["destinations"][0]["state"] == "publishing",
        Duration::from_secs(3),
    )
    .await;
    for name in ["refused", "unknown"] {
        let bad = wait_state(&router, name, "reconnecting").await;
        assert!(bad["last_error"].is_string());
    }
    // It stays that way over several attempts.
    let status = wait_for(
        router.api_addr,
        |s| {
            for name in ["refused", "unknown"] {
                assert_eq!(dest(s, name)["state"], "reconnecting");
            }
            dest(s, "refused")["reconnects"].as_u64().unwrap() > 5
        },
        TIMEOUT,
    )
    .await;
    assert_eq!(dest(&status, "good")["state"], "publishing");
    assert_eq!(dest(&status, "good")["reconnects"], 0);
    router.shutdown().await;
    sink.shutdown().await;
}

/// Runs a closing sink until its destination has failed. Returns its status.
async fn fail_against_closing_sink(name: &str, url_suffix: &str, key: &str) -> Value {
    let sink = ClosingSink::start().await;
    let url = sink.url() + url_suffix;
    let router = start_with("", &[destination(name, &url, FAST_BACKOFF)], key).await;
    let _stream = stream(&router, 1000).await;
    let failed = wait_state(&router, name, "failed").await;
    assert_eq!(sink.attempts(), 5);
    // More than the longest backoff: it has given up.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(sink.attempts(), 5);
    wait_state(&router, name, "failed").await;
    router.shutdown().await;
    failed
}

#[tokio::test(flavor = "multi_thread")]
async fn closing_sink_fails_after_five() {
    let failed = fail_against_closing_sink("closing", "", DEST_KEY).await;
    assert_eq!(failed["last_error"], "closed before publish start");
    assert_eq!(failed["reconnects"], 4);
}

#[tokio::test(flavor = "multi_thread")]
async fn rejecting_sink_fails_with_badname_code() {
    let sink = RejectingSink::start().await;
    let fields = format!("max_publish_failures = 2\n{FAST_BACKOFF}");
    let router = start_outer("", &[destination("rejected", &sink.url(), &fields)]).await;
    let _stream = stream(&router, 1000).await;
    let failed = wait_state(&router, "rejected", "failed").await;
    assert_eq!(failed["last_error"], "NetStream.Publish.BadName");
    assert_eq!(sink.attempts(), 2);
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn no_answer_counts_only_after_the_handshake() {
    let (ignoring, mute) = (IgnoringSink::start().await, MuteSink::start().await);
    let fields = format!("max_publish_failures = 1\n{FAST_BACKOFF}");
    let router = start_outer(
        "",
        &[
            destination("ignoring", &ignoring.url(), &fields),
            destination("mute", &mute.url(), &fields),
        ],
    )
    .await;
    let _stream = stream(&router, 1000).await;
    let failed = wait_state(&router, "ignoring", "failed").await;
    assert_eq!(failed["last_error"], "publish start timed out");
    wait_state(&router, "mute", "reconnecting").await;
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn disabled_destination_never_connects() {
    let (disabled, enabled) = (ClosingSink::start().await, RecordingSink::start().await);
    let router = start_outer(
        "",
        &[
            destination("off", &disabled.url(), "enabled = false"),
            destination("on", &enabled.url(), ""),
        ],
    )
    .await;
    let _stream = stream(&router, 1000).await;
    wait_state(&router, "on", "publishing").await;
    let off = wait_state(&router, "off", "disabled").await;
    assert_eq!(off["reconnects"], 0);
    assert_eq!(disabled.connections.load(Ordering::SeqCst), 0);
    assert_eq!(disabled.attempts(), 0);
    router.shutdown().await;
}

/// Whether this ffmpeg can encode HEVC.
fn has_libx265() -> bool {
    let output = Command::new("ffmpeg")
        .args(["-hide_banner", "-encoders"])
        .output()
        .expect("ffmpeg runs");
    let found = String::from_utf8_lossy(&output.stdout).contains("libx265");
    if !found {
        println!("skipping: ffmpeg lacks libx265");
    }
    found
}

#[tokio::test(flavor = "multi_thread")]
async fn hevc_refused_for_soop_destination() {
    if !require_ffmpeg() || !has_libx265() {
        return;
    }
    let sink = ClosingSink::start().await;
    let rules = "video_codecs = [\"h264\"]";
    let router = start_outer("", &[destination("soop", &sink.url(), rules)]).await;
    let mut ffmpeg = ffmpeg_publish(&ingest_url(&router, "live", INGEST_KEY), 3, "libx265");
    let soop = wait_state(&router, "soop", "refused").await;
    assert_eq!(soop["verdict"]["level"], "refused");
    assert_eq!(
        soop["verdict"]["messages"],
        serde_json::json!(["codec hevc not accepted by soop"])
    );
    // Still refused after the rest of the stream.
    let exit = tokio::task::spawn_blocking(move || ffmpeg.wait());
    assert!(exit.await.unwrap().unwrap().success());
    wait_state(&router, "soop", "refused").await;
    assert_eq!(sink.connections.load(Ordering::SeqCst), 0);
    assert_eq!(sink.attempts(), 0);
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn late_rejected_codec_is_refused_and_unpublished() {
    let sink = RecordingSink::start().await;
    let rules = "video_codecs = [\"h264\"]";
    let router = start_outer(
        "seq_header_wait_ms = 100",
        &[destination("soop", &sink.url(), rules)],
    )
    .await;
    let mut publisher = publisher(&router).await;
    publisher
        .session
        .send_audio(0, Bytes::from_static(AAC_HEADER));
    publisher.flush().await;
    wait_state(&router, "soop", "publishing").await;
    // An HEVC sequence header, then a keyframe.
    publisher
        .session
        .send_video(0, Bytes::from_static(b"\x90hvc1\x01"));
    publisher
        .session
        .send_video(33, Bytes::from_static(b"\x91hvc1\0\0\0\x01"));
    publisher.flush().await;
    let soop = wait_state(&router, "soop", "refused").await;
    assert_eq!(
        soop["verdict"]["messages"],
        serde_json::json!(["codec hevc not accepted by soop"])
    );
    let seen = sink.wait_seen(|seen| seen[0].contains(&Seen::Closed)).await;
    assert!(seen[0].contains(&Seen::Unpublished), "{seen:?}");
    assert!(
        !seen[0].iter().any(|s| matches!(s, Seen::Video(..))),
        "{seen:?}"
    );
    assert_eq!(sink.connections.load(Ordering::SeqCst), 1);
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn verdict_follows_the_stream_while_publishing() {
    let sink = RecordingSink::start().await;
    let router = start_outer("", &[destination("soop", &sink.url(), "keyint_s = 2.0")]).await;
    // Its keyframe interval of a second shows only after the publish starts.
    let _stream = stream(&router, 1000).await;
    let status = wait_for(
        router.api_addr,
        |s| dest(s, "soop")["verdict"]["level"] == "warn",
        TIMEOUT,
    )
    .await;
    let soop = dest(&status, "soop");
    assert_eq!(soop["state"], "publishing");
    assert_eq!(
        soop["verdict"]["messages"],
        serde_json::json!(["keyframe interval 1.0s, soop expects 2.0s"])
    );
    assert_eq!(sink.attempts(), 1);
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn null_shows_preset_verdicts() {
    let router = start_null_router("grace_ms = 0", "").await;
    let mut publisher = publisher(&router).await;
    let metadata = Amf0Value::Object(vec![("videodatarate".into(), Amf0Value::Number(7000.0))]);
    let values = [Amf0Value::String("onMetaData".into()), metadata];
    send_stream(&mut publisher, 1, 0).await;
    publisher.session.send_data(0, amf0::encode(&values));
    publisher.flush().await;
    let status = wait_for(
        router.api_addr,
        |s| s["destinations"][0]["preset_verdicts"][1][1]["level"] == "warn",
        TIMEOUT,
    )
    .await;
    let test = &status["destinations"][0];
    assert_eq!(
        test["preset_verdicts"],
        serde_json::json!([
            ["soop", {"level": "ok", "messages": []}],
            ["twitch", {"level": "warn", "messages":
                ["video bitrate 7000 kbps over twitch limit 6000"]}],
            ["youtube", {"level": "ok", "messages": []}],
        ])
    );
    assert_eq!(
        test["verdict"],
        serde_json::json!({"level": "ok", "messages": []})
    );
    drop(publisher);
    let idle = wait_state(&router, "test", "idle").await;
    assert_eq!(idle["preset_verdicts"], Value::Null);
    assert_eq!(idle["verdict"], Value::Null);
    router.shutdown().await;
}

/// Metadata, headers and a keyframe marked with `id`.
async fn send_stream(publisher: &mut Publisher, id: u8, ts: u32) {
    let framerate = ("framerate".into(), Amf0Value::Number(30.0));
    let metadata = amf0::encode(&[
        Amf0Value::String("onMetaData".into()),
        Amf0Value::Object(vec![framerate]),
    ]);
    let session = &mut publisher.session;
    session.send_data(0, metadata);
    session.send_video(0, vec![0x17, 0, 0, 0, 0, id].into());
    session.send_audio(0, Bytes::from_static(AAC_HEADER));
    session.send_video(ts, vec![0x17, 1, 0, 0, 0, id].into());
    publisher.flush().await;
}

/// What a connection sees of `send_stream`, before anything later.
fn startup(id: u8, ts: u32) -> Vec<Seen> {
    vec![
        Seen::Publish {
            app: "live".into(),
            key: DEST_KEY.into(),
        },
        Seen::Metadata,
        Seen::Video(0, vec![0x17, 0, 0, 0, 0, id]),
        Seen::Audio(0, AAC_HEADER.to_vec()),
        Seen::Video(ts, vec![0x17, 1, 0, 0, 0, id]),
    ]
}

async fn publisher(router: &RouterHandle) -> Publisher {
    Publisher::connect(router.ingest_addr, "live", INGEST_KEY)
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn key_placeholder_puts_the_key_in_the_url() {
    let sink = RecordingSink::start().await;
    let url = sink.url() + "?user=obs&pass={key}";
    let router = start_with("", &[destination("d", &url, "")], "p&ss").await;
    let mut publisher = publisher(&router).await;
    send_stream(&mut publisher, 1, 40).await;
    let seen = sink.wait_seen(|s| s.first().is_some_and(|c| !c.is_empty()));
    let expected = Seen::Publish {
        app: "live?user=obs&pass=p%26ss".into(),
        key: String::new(),
    };
    assert_eq!(seen.await[0][0], expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn new_generation_reconnects_with_a_new_burst() {
    let sink = RecordingSink::start().await;
    let router = start_outer("", &[destination("d", &sink.url(), "")]).await;
    let mut first = publisher(&router).await;
    send_stream(&mut first, 1, 40).await;
    sink.wait_seen(|s| s.first().is_some_and(|c| c.len() >= 5))
        .await;
    drop(first);
    wait_ingest(router.api_addr, "grace").await;
    // Different headers, so a different stream.
    let mut second = publisher(&router).await;
    send_stream(&mut second, 2, 80).await;
    let seen = sink
        .wait_seen(|s| s.get(1).is_some_and(|c| c.len() >= 5) && s[0].contains(&Seen::Closed))
        .await;
    assert_eq!(seen[1], startup(2, 80));
    // The first stream ended cleanly. The new publish's metadata may reach it,
    // as that comes before the headers which tell the two apart.
    let mut old = seen[0].clone();
    assert_eq!(
        old.split_off(old.len() - 2),
        [Seen::Unpublished, Seen::Closed]
    );
    assert_eq!(old[..5], startup(1, 40));
    let rest = &old[5..];
    assert!(
        rest.iter().all(|s| match s {
            Seen::Metadata => true,
            Seen::Video(_, payload) => payload[5] == 1,
            _ => false,
        }),
        "{rest:?}"
    );
    wait_state(&router, "d", "publishing").await;
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn resume_in_grace_keeps_the_connection() {
    let sink = RecordingSink::start().await;
    let router = start_outer("", &[destination("d", &sink.url(), "")]).await;
    let mut first = publisher(&router).await;
    send_stream(&mut first, 1, 40).await;
    sink.wait_seen(|s| s.first().is_some_and(|c| c.len() >= 5))
        .await;
    drop(first);
    wait_ingest(router.api_addr, "grace").await;
    wait_state(&router, "d", "publishing").await;
    let mut second = publisher(&router).await;
    send_stream(&mut second, 1, 40).await;
    let seen = sink.wait_seen(|s| s[0].len() >= 9).await;
    assert_eq!(seen.len(), 1);
    // One frame interval after the last frame, plus the 40 ms it was sent at.
    let resumed = Seen::Video(40 + 33 + 40, vec![0x17, 1, 0, 0, 0, 1]);
    assert_eq!(seen[0].last(), Some(&resumed));
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn unpublishes_and_goes_idle_when_grace_expires() {
    let sink = RecordingSink::start().await;
    let router = start_outer("grace_ms = 300", &[destination("d", &sink.url(), "")]).await;
    for connection in 0..2 {
        let mut publisher = publisher(&router).await;
        send_stream(&mut publisher, 1, 40).await;
        wait_state(&router, "d", "publishing").await;
        drop(publisher);
        let idle = wait_state(&router, "d", "idle").await;
        assert_eq!(idle["fps"], 0.0);
        assert!(idle["detected"].is_null());
        let seen = sink
            .wait_seen(|s| s[connection].contains(&Seen::Closed))
            .await;
        let mut expected = startup(1, 40);
        expected.extend([Seen::Unpublished, Seen::Closed]);
        assert_eq!(seen[connection], expected);
    }
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_unpublishes() {
    let sink = RecordingSink::start().await;
    let router = start_outer("", &[destination("d", &sink.url(), "")]).await;
    let _stream = stream(&router, 1000).await;
    wait_state(&router, "d", "publishing").await;
    router.shutdown().await;
    let seen = sink.wait_seen(|s| s[0].contains(&Seen::Closed)).await;
    let end = &seen[0][seen[0].len() - 2..];
    assert_eq!(end, [Seen::Unpublished, Seen::Closed]);
}

/// Media must stop at once: sending it after the rejection panics in debug builds.
#[tokio::test(flavor = "multi_thread")]
async fn rejection_mid_publish_reconnects() {
    let sink = MidPublishRejectingSink::start().await;
    let router = start_outer("", &[destination("d", &sink.url(), FAST_BACKOFF)]).await;
    let _stream = stream(&router, 1000).await;
    let seen = sink
        .wait_seen(|s| s.get(1).is_some_and(|c| c.len() > 20))
        .await;
    assert_eq!(seen[0].last(), Some(&Seen::Closed));
    let back = wait_state(&router, "d", "publishing").await;
    assert_eq!(back["reconnects"], 1);
    assert!(back["last_error"].is_null(), "cleared by the new publish");
    router.shutdown().await;
}

/// A rejection soon after the start counts like one instead of it.
#[tokio::test(flavor = "multi_thread")]
async fn rejection_mid_publish_is_a_publish_failure() {
    let sink = MidPublishRejectingSink::start().await;
    let fields = "max_publish_failures = 1";
    let router = start_outer("", &[destination("d", &sink.url(), fields)]).await;
    let _stream = stream(&router, 1000).await;
    let failed = wait_state(&router, "d", "failed").await;
    assert_eq!(failed["last_error"], "NetStream.Publish.Denied");
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn accept_then_reject_reaches_failed_with_default_limit() {
    let sink = AcceptThenRejectSink::start().await;
    let router = start_outer("", &[destination("d", &sink.url(), FAST_BACKOFF)]).await;
    let _stream = stream(&router, 1000).await;
    let failed = wait_state(&router, "d", "failed").await;
    assert_eq!(failed["last_error"], "NetStream.Publish.Denied");
    // More than the longest backoff: it has given up.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(sink.attempts(), 5);
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn accept_then_close_backoff_grows() {
    let sink = AcceptThenCloseSink::start().await;
    let fields = "backoff_initial_ms = 20\nmax_publish_failures = 10";
    let router = start_outer("", &[destination("d", &sink.url(), fields)]).await;
    let _stream = stream(&router, 1000).await;
    wait_state(&router, "d", "failed").await;
    let delays = sink.delays();
    assert_eq!(delays.len(), 9);
    // Jitter makes any one delay unpredictable, but not its ceiling. Allow for
    // the time to connect and send a frame.
    for (n, delay) in delays.iter().enumerate() {
        let ceiling = Duration::from_millis(20 << n);
        assert!(*delay <= ceiling + Duration::from_secs(1), "{delays:?}");
    }
    // Ceilings reach 5 s, so that all stay this short has odds of 1 in 50,000.
    let longest = delays.iter().max().unwrap();
    assert!(*longest > Duration::from_millis(150), "{delays:?}");
    router.shutdown().await;
}

/// Failures before a publish which lasted don't add to those after it.
#[tokio::test(flavor = "multi_thread")]
async fn stable_publish_resets_the_failure_count() {
    let lasting = Duration::from_millis(10_500);
    let sink = AcceptThenCloseSink::keeping_the_second_for(lasting).await;
    let fields = format!("max_publish_failures = 2\n{FAST_BACKOFF}");
    let router = start_outer("", &[destination("d", &sink.url(), &fields)]).await;
    let _stream = stream(&router, 1000).await;
    wait_state(&router, "d", "failed").await;
    // One failure, the publish which lasted, then two failures in a row.
    assert_eq!(sink.attempts(), 4);
    router.shutdown().await;
}

#[derive(Clone, Default)]
struct LogBuffer(Arc<Mutex<Vec<u8>>>);

impl Write for LogBuffer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The subscriber serves every test in this process. One for this thread alone could
/// miss events: `tracing` would cache a log site as disabled if another test used it first.
#[tokio::test(flavor = "multi_thread")]
async fn keys_never_logged() {
    let logs = LogBuffer::default();
    let writer = logs.clone();
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .init();
    tracing::callsite::rebuild_interest_cache();
    // A server URL can hold a token too.
    let (suffix, key) = ("?auth=SECRETTOKEN456", "SUPERSECRETKEY123");
    let failed = fail_against_closing_sink("logged", suffix, key).await;
    let in_url = fail_against_closing_sink("inurl", "?pass={key}", "URLSECRETKEY789").await;
    let logs = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    let failures = logs
        .lines()
        .filter(|l| l.contains("destination=logged") && l.contains("closed before publish start"));
    assert_eq!(failures.count(), 5, "{logs}");
    assert!(logs.contains("destination=inurl"), "{logs}");
    for text in [logs, failed.to_string(), in_url.to_string()] {
        for secret in ["SUPERSECRETKEY123", "SECRETTOKEN456", "URLSECRETKEY789"] {
            assert!(!text.contains(secret), "{text}");
        }
    }
}
