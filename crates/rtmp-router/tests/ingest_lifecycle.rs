//! One publisher replacing, outliving or resuming another.

mod common;

use std::io::Write;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use common::sinks::*;
use common::*;
use rtmp_router::app::RouterHandle;
use serde_json::Value;

const DEST_KEY: &str = "test-destination-key";

/// A router whose one destination, `test`, is the server at `url`.
async fn start_outer(ingest_fields: &str, url: &str) -> RouterHandle {
    let toml = format!(
        "[ingest]\nlisten = \"127.0.0.1:0\"\nkey_env = \"INGEST\"\n{ingest_fields}\n\
         [api]\nlisten = \"127.0.0.1:0\"\n\
         [[destination]]\nname = \"test\"\npreset = \"custom\"\n\
         url = \"{url}\"\nkey_env = \"DEST\"\n"
    );
    start_router(&toml, &[("INGEST", INGEST_KEY), ("DEST", DEST_KEY)]).await
}

async fn publisher(router: &RouterHandle) -> Publisher {
    Publisher::connect(router.ingest_addr, "live", INGEST_KEY)
        .await
        .unwrap()
}

fn publishing(status: &Value) -> bool {
    status["destinations"][0]["state"] == "publishing"
}

fn ffmpeg_to(router: &RouterHandle, secs: u32) -> Child {
    ffmpeg_publish(&ingest_url(router, "live", INGEST_KEY), secs, "libx264")
}

/// Publishes a picture of the given size, unlike `ffmpeg_publish`'s 640x360.
fn ffmpeg_sized(router: &RouterHandle, secs: u32, size: &str) -> Child {
    Command::new("ffmpeg")
        .args(["-nostdin", "-loglevel", "error", "-re", "-f", "lavfi"])
        .args(["-i", &format!("testsrc2=size={size}:rate=30")])
        .args(["-f", "lavfi", "-i", "sine"])
        .args(["-c:v", "libx264", "-g", "60", "-c:a", "aac"])
        .args(["-t", &secs.to_string(), "-f", "flv"])
        .arg(ingest_url(router, "live", INGEST_KEY))
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("ffmpeg starts")
}

/// Streams for a while, then dies without unpublishing.
async fn stream_then_kill(router: &RouterHandle) {
    let mut ffmpeg = ffmpeg_to(router, 30);
    wait_for(router.api_addr, publishing, TIMEOUT).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    ffmpeg.kill().unwrap();
    ffmpeg.wait().unwrap();
    wait_ingest(router.api_addr, "grace").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn takeover_replaces_stale_publisher() {
    if !require_ffmpeg() {
        return;
    }
    let toml = null_config("grace_ms = 0", "");
    let sink = start_router(&toml, &[("INGEST", DEST_KEY)]).await;
    let url = format!("rtmp://{}/live", sink.ingest_addr);
    // Long enough that only a takeover can remove the silent publisher.
    let router = start_outer("grace_ms = 0\nidle_timeout_ms = 60000", &url).await;
    let mut stale = publisher(&router).await;
    let stale_remote = stale.stream.local_addr().unwrap().to_string();
    let status = wait_ingest(router.api_addr, "live").await;
    assert_eq!(status["ingest"]["remote"], stale_remote);

    let ffmpeg = ffmpeg_to(&router, 5);
    stale.closed().await;
    let status = wait_for(
        router.api_addr,
        |s| publishing(s) && s["ingest"]["remote"] != stale_remote,
        TIMEOUT,
    )
    .await;
    assert_eq!(status["ingest"]["state"], "live");
    assert!(status["ingest"]["remote"].is_string());
    wait_for(sink.api_addr, publishing, TIMEOUT).await;
    // With no grace period, a replaced publish which still ended the stream
    // would have left the router idle by now.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let status = common::status(router.api_addr).await;
    assert_eq!(status["ingest"]["state"], "live");
    assert!(publishing(&status), "{status:#}");

    assert!(wait_child(ffmpeg).await.success());
    router.shutdown().await;
    sink.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn idle_timeout_starts_grace() {
    let router = start_null_router("idle_timeout_ms = 1000", "").await;
    let mut silent = publisher(&router).await;
    let status = wait_for(
        router.api_addr,
        |s| s["ingest"]["state"] == "grace",
        Duration::from_secs(2),
    )
    .await;
    assert!(status["ingest"]["remote"].is_null());
    silent.closed().await;
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn media_holds_off_the_idle_timeout() {
    let router = start_null_router("idle_timeout_ms = 1000", "").await;
    let mut publisher = publisher(&router).await;
    for i in 0..10 {
        let audio = Bytes::from_static(&[0xaf, 1, 0x21]);
        publisher.session.send_audio(i * 250, audio);
        publisher.flush().await;
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert_eq!(status(router.api_addr).await["ingest"]["state"], "live");
    wait_ingest(router.api_addr, "grace").await;
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn grace_resume_keeps_upstream_and_timestamps_increase() {
    if !require_ffmpeg() {
        return;
    }
    let path = tmp_path("grace_resume.flv");
    let port = free_port().await;
    let sink = ffmpeg_listen_sink(port, &path);
    let url = format!("rtmp://127.0.0.1:{port}/app");
    // The sink's ffmpeg takes `key`, and one connection only.
    let toml = null_config("grace_ms = 10000", "")
        + &format!(
            "[[destination]]\nname = \"ffmpeg\"\npreset = \"custom\"\n\
             url = \"{url}\"\nkey_env = \"SINK\"\nbackoff_initial_ms = 50\n"
        );
    let router = start_router(&toml, &[("INGEST", INGEST_KEY), ("SINK", "key")]).await;
    let mut first = ffmpeg_to(&router, 30);
    wait_for(
        router.api_addr,
        |s| s["destinations"][1]["state"] == "publishing",
        TIMEOUT,
    )
    .await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    first.kill().unwrap();
    first.wait().unwrap();
    wait_ingest(router.api_addr, "grace").await;
    tokio::time::sleep(Duration::from_secs(2)).await;

    assert!(wait_child(ffmpeg_to(&router, 3)).await.success());
    let status = common::status(router.api_addr).await;
    assert_eq!(status["destinations"][1]["state"], "publishing");
    assert_eq!(status["destinations"][1]["reconnects"], 0);
    // It stops when the grace period ends and the router ends the publish.
    assert!(wait_child(sink).await.success());

    let (_, packets) = probe(&path);
    assert_eq!(packets.len(), 2);
    for dts in packets {
        // Longer than the second publish alone. The killed one lost whatever
        // its encoder had yet to put out.
        assert!(dts.last().unwrap() - dts[0] > 4000, "{dts:?}");
        assert!(dts.windows(2).all(|w| w[0] <= w[1]), "{dts:?}");
    }
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn grace_resume_changed_codec_restarts_upstream() {
    if !require_ffmpeg() {
        return;
    }
    let sink = RecordingSink::start().await;
    let router = start_outer("grace_ms = 10000", &sink.url()).await;
    stream_then_kill(&router).await;
    assert_eq!(sink.attempts(), 1);

    let ffmpeg = ffmpeg_sized(&router, 3, "320x240");
    let seen = sink
        .wait_seen(|c| c.len() == 2 && c[1].iter().any(|s| matches!(s, Seen::Video(..))))
        .await;
    assert_eq!(seen[0].last(), Some(&Seen::Closed));
    assert!(wait_child(ffmpeg).await.success());
    assert_eq!(sink.attempts(), 2);
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn grace_zero_ends_upstream_immediately() {
    let sink = RecordingSink::start().await;
    let router = start_outer("grace_ms = 0", &sink.url()).await;
    let mut publisher = publisher(&router).await;
    publisher.send_headers().await;
    wait_for(router.api_addr, publishing, TIMEOUT).await;
    drop(publisher);
    let ended = tokio::time::timeout(
        Duration::from_secs(2),
        sink.wait_seen(|c| c[0].last() == Some(&Seen::Closed)),
    );
    ended.await.expect("upstream ends at once");
    wait_ingest(router.api_addr, "idle").await;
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

/// The subscriber serves every test in this process. One for this thread alone
/// would miss what the router logs from its own tasks.
#[tokio::test(flavor = "multi_thread")]
async fn logs_name_addresses_and_never_keys_or_unknown_apps() {
    let logs = LogBuffer::default();
    let writer = logs.clone();
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .init();
    tracing::callsite::rebuild_interest_cache();
    let router = start_null_router("", "").await;
    // A key pasted into the server URL arrives as part of the app.
    let app = "live/MISPLACEDKEY789";
    let rejected = Publisher::connect(router.ingest_addr, app, "other").await;
    assert!(rejected.is_err());
    let mut first = publisher(&router).await;
    let second = publisher(&router).await;
    first.closed().await;

    let logs = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    assert!(logs.contains("unknown app"), "{logs}");
    assert!(!logs.contains("MISPLACEDKEY789"), "{logs}");
    assert!(!logs.contains(INGEST_KEY), "{logs}");
    let takeover = format!(
        "ingest takeover from {} by {}",
        first.stream.local_addr().unwrap(),
        second.stream.local_addr().unwrap()
    );
    assert!(logs.contains(&takeover), "{logs}");
    router.shutdown().await;
}
