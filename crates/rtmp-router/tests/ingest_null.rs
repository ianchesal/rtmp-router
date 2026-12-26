//! Ingest to null destination, through the status API.

mod common;

use std::process::Command;
use std::time::Duration;

use bytes::Bytes;
use common::*;
use rtmp_core::amf0::{self, Amf0Value};
use rtmp_core::chunk::ChunkEncoder;
use rtmp_core::handshake::ClientHandshake;
use rtmp_core::message::{Command as RtmpCommand, Message};
use rtmp_router::app::{self, StartOptions};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[tokio::test(flavor = "multi_thread")]
async fn ffmpeg_to_null_destination() {
    if !require_ffmpeg() {
        return;
    }
    let router = start_null_router("", "").await;
    let ffmpeg = ffmpeg_publish(&ingest_url(&router, "live", INGEST_KEY), 4, "libx264");

    let status = wait_for(
        router.api_addr,
        |s| {
            let dest = &s["destinations"][0];
            let fps = dest["fps"].as_f64().unwrap();
            dest["state"] == "publishing" && (25.0..35.0).contains(&fps)
        },
        TIMEOUT,
    )
    .await;
    assert_eq!(status["ingest"]["state"], "live");
    assert!(status["ingest"]["remote"].is_string());
    assert!(status["ingest"]["video_kbps"].as_f64().unwrap() > 0.0);
    let dest = &status["destinations"][0];
    assert_eq!(dest["name"], "test");
    assert_eq!(dest["detected"]["video"], "h264");
    assert_eq!(dest["detected"]["audio"], "aac");
    assert!(dest["video_kbps"].as_f64().unwrap() > 0.0);
    assert!(dest["audio_kbps"].as_f64().unwrap() > 0.0);

    assert!(wait_child(ffmpeg).await.success());
    let status = wait_ingest(router.api_addr, "grace").await;
    let dest = &status["destinations"][0];
    assert_eq!(dest["dropped_frames"], 0);
    assert!(dest["bytes_sent"].as_u64().unwrap() > 0);
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn wrong_ingest_key_rejected() {
    if !require_ffmpeg() {
        return;
    }
    let router = start_null_router("", "").await;
    let ffmpeg = ffmpeg_publish(&ingest_url(&router, "live", "wrong"), 2, "libx264");
    assert!(!wait_child(ffmpeg).await.success());
    assert_eq!(status(router.api_addr).await["ingest"]["state"], "idle");
    let rejection = Publisher::connect(router.ingest_addr, "live", "wrong").await;
    assert_eq!(rejection.err().unwrap(), "NetStream.Publish.BadName");
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn wrong_app_rejected() {
    if !require_ffmpeg() {
        return;
    }
    let router = start_null_router("", "").await;
    let ffmpeg = ffmpeg_publish(&ingest_url(&router, "other", INGEST_KEY), 2, "libx264");
    assert!(!wait_child(ffmpeg).await.success());
    assert_eq!(status(router.api_addr).await["ingest"]["state"], "idle");
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn null_record_path_writes_valid_flv() {
    if !require_ffmpeg() {
        return;
    }
    let path = tmp_path("null_record.flv");
    let router = start_null_router("grace_ms = 0", &format!("record_path = {path:?}")).await;
    let ffmpeg = ffmpeg_publish(&ingest_url(&router, "live", INGEST_KEY), 2, "libx264");
    wait_for(
        router.api_addr,
        |s| s["destinations"][0]["state"] == "publishing",
        TIMEOUT,
    )
    .await;
    assert!(wait_child(ffmpeg).await.success());
    wait_for(
        router.api_addr,
        |s| s["destinations"][0]["state"] == "idle",
        TIMEOUT,
    )
    .await;

    let probe = Command::new("ffprobe")
        .args(["-v", "error", "-show_streams"])
        .arg(&path)
        .output()
        .unwrap();
    let streams = String::from_utf8(probe.stdout).unwrap();
    let errors = String::from_utf8(probe.stderr).unwrap();
    assert!(probe.status.success(), "ffprobe failed: {errors}");
    assert_eq!(errors, "");
    assert!(streams.contains("codec_name=h264"), "{streams}");
    assert!(streams.contains("codec_name=aac"), "{streams}");
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn healthcheck_subcommand() {
    let router = start_null_router("", "").await;
    let healthcheck = |url: String| {
        let child = Command::new(env!("CARGO_BIN_EXE_rtmp-router"))
            .args(["healthcheck", "--url", &url])
            .spawn()
            .unwrap();
        wait_child(child)
    };
    let api = router.api_addr;
    let code = healthcheck(format!("http://{api}/api/status")).await.code();
    assert_eq!(code, Some(0));
    let code = healthcheck(format!("http://{api}/missing")).await.code();
    assert_eq!(code, Some(1), "a 404 is unhealthy");
    let code = healthcheck(format!("https://{api}/api/status"))
        .await
        .code();
    assert_eq!(code, Some(1), "only plain http is supported");
    router.shutdown().await;
    let code = healthcheck(format!("http://{api}/api/status")).await.code();
    assert_eq!(code, Some(1), "a stopped router is unhealthy");
}

#[tokio::test(flavor = "multi_thread")]
async fn grace_expires_to_idle() {
    if !require_ffmpeg() {
        return;
    }
    let router = start_null_router("grace_ms = 1000", "").await;
    let ffmpeg = ffmpeg_publish(&ingest_url(&router, "live", INGEST_KEY), 2, "libx264");
    wait_ingest(router.api_addr, "live").await;
    wait_ingest(router.api_addr, "grace").await;
    wait_ingest(router.api_addr, "idle").await;
    assert!(wait_child(ffmpeg).await.success());
    wait_for(
        router.api_addr,
        |s| s["destinations"][0]["state"] == "idle",
        TIMEOUT,
    )
    .await;
    router.shutdown().await;
}

/// The timer of an earlier drop must not cut a later grace period short.
#[tokio::test(flavor = "multi_thread")]
async fn each_drop_gets_a_full_grace_period() {
    let router = start_null_router("grace_ms = 2000", "").await;
    for _ in 0..2 {
        let publisher = Publisher::connect(router.ingest_addr, "live", INGEST_KEY).await;
        drop(publisher.unwrap());
        wait_ingest(router.api_addr, "grace").await;
        tokio::time::sleep(Duration::from_millis(1200)).await;
    }
    // 2.4 s after the first drop, but only 1.2 s after the second.
    assert_eq!(status(router.api_addr).await["ingest"]["state"], "grace");
    wait_ingest(router.api_addr, "idle").await;
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn protocol_error_starts_grace() {
    let router = start_null_router("", "").await;
    let mut publisher = Publisher::connect(router.ingest_addr, "live", INGEST_KEY)
        .await
        .unwrap();
    wait_ingest(router.api_addr, "live").await;
    // A compressed chunk header on a chunk stream never used before.
    publisher.stream.write_all(&[0xc0 | 50]).await.unwrap();
    publisher.closed().await;
    let status = wait_ingest(router.api_addr, "grace").await;
    assert!(status["ingest"]["remote"].is_null());
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn multitrack_closes_the_session() {
    let router = start_null_router("", "").await;
    let mut publisher = Publisher::connect(router.ingest_addr, "live", INGEST_KEY)
        .await
        .unwrap();
    let multitrack = Bytes::from_static(&[0x96, 0, b'h', b'v', b'c', b'1']);
    publisher.session.send_video(0, multitrack);
    publisher.flush().await;
    publisher.closed().await;
    wait_ingest(router.api_addr, "grace").await;
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn video_only_stream_starts_after_the_header_wait() {
    let router = start_null_router("seq_header_wait_ms = 500", "").await;
    let mut publisher = Publisher::connect(router.ingest_addr, "live", INGEST_KEY)
        .await
        .unwrap();
    let header = Bytes::from_static(AVC_HEADER);
    publisher.session.send_video(0, header);
    publisher.flush().await;
    let status = wait_for(
        router.api_addr,
        |s| s["destinations"][0]["state"] == "publishing",
        TIMEOUT,
    )
    .await;
    assert_eq!(status["destinations"][0]["detected"]["video"], "h264");
    assert!(status["destinations"][0]["detected"]["audio"].is_null());
    router.shutdown().await;
}

/// The session reports metadata from peers which have not shown a key.
#[tokio::test(flavor = "multi_thread")]
async fn unauthenticated_metadata_is_ignored() {
    let router = start_null_router("", "").await;
    let mut publisher = Publisher::connect(router.ingest_addr, "live", INGEST_KEY)
        .await
        .unwrap();
    publisher.send_headers().await;
    wait_for(
        router.api_addr,
        |s| s["destinations"][0]["state"] == "publishing",
        TIMEOUT,
    )
    .await;

    let mut stranger = TcpStream::connect(router.ingest_addr).await.unwrap();
    let (mut handshake, c0c1) = ClientHandshake::start();
    stranger.write_all(&c0c1).await.unwrap();
    let mut reply = vec![0; 1 + 1536 * 2];
    stranger.read_exact(&mut reply).await.unwrap();
    let step = handshake.feed(&reply).unwrap();
    assert!(step.done);
    stranger.write_all(&step.send).await.unwrap();
    let metadata = Message::Data {
        stream_id: 1,
        timestamp: 0,
        payload: amf0::encode(&[
            Amf0Value::String("onMetaData".into()),
            Amf0Value::Object(vec![("framerate".into(), Amf0Value::Number(1.0))]),
        ]),
    };
    for chunk in ChunkEncoder::new().encode(&metadata.into_raw()) {
        stranger.write_all(&chunk).await.unwrap();
    }
    // End of input: once the router closes too, it has read everything.
    stranger.shutdown().await.unwrap();
    stranger.read_to_end(&mut reply).await.unwrap();
    // Longer than the interval at which the output refreshes its status.
    tokio::time::sleep(Duration::from_millis(600)).await;

    let status = status(router.api_addr).await;
    assert_eq!(status["ingest"]["state"], "live");
    assert!(status["destinations"][0]["detected"]["framerate"].is_null());
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn second_publisher_is_rejected_while_live() {
    let router = start_null_router("", "").await;
    let first = Publisher::connect(router.ingest_addr, "live", INGEST_KEY)
        .await
        .unwrap();
    let second = Publisher::connect(router.ingest_addr, "live", INGEST_KEY).await;
    assert_eq!(second.err().unwrap(), "NetStream.Publish.BadName");
    let status = status(router.api_addr).await;
    assert_eq!(status["ingest"]["state"], "live");
    let remote = first.stream.local_addr().unwrap().to_string();
    assert_eq!(status["ingest"]["remote"], remote);
    router.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn capture_holds_the_inbound_bytes() {
    let dir = tmp_path("capture");
    let toml = null_config("", "");
    let opts = StartOptions {
        capture_dir: Some(dir.clone()),
        ..StartOptions::default()
    };
    let router = app::start(config(&toml, &[("INGEST", INGEST_KEY)]), opts)
        .await
        .unwrap();
    let publisher = Publisher::connect(router.ingest_addr, "live", INGEST_KEY).await;
    drop(publisher.unwrap());
    wait_ingest(router.api_addr, "grace").await;
    router.shutdown().await;

    let files: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(files.len(), 1);
    let name = files[0].file_name().into_string().unwrap();
    let millis = name
        .strip_prefix("ingest-")
        .and_then(|n| n.strip_suffix(".bin"));
    assert!(millis.unwrap().parse::<u64>().is_ok(), "{name}");
    let bytes = std::fs::read(files[0].path()).unwrap();
    assert_eq!(bytes[0], 3, "starts with C0");
    assert!(bytes.len() > 1 + 1536 * 2, "holds C0, C1, C2 and commands");
}

#[tokio::test(flavor = "multi_thread")]
async fn disabled_destination_stays_disabled() {
    let router = start_null_router("", "enabled = false").await;
    let mut publisher = Publisher::connect(router.ingest_addr, "live", INGEST_KEY)
        .await
        .unwrap();
    publisher.send_headers().await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let status = status(router.api_addr).await;
    assert_eq!(status["destinations"][0]["state"], "disabled");
    router.shutdown().await;
}

/// A publisher which does not wait to be told to start, and then goes quiet.
#[tokio::test(flavor = "multi_thread")]
async fn media_sent_along_with_the_publish_is_not_stranded() {
    let router = start_null_router("", "").await;
    let mut stream = TcpStream::connect(router.ingest_addr).await.unwrap();
    let (mut handshake, c0c1) = ClientHandshake::start();
    stream.write_all(&c0c1).await.unwrap();
    let mut reply = vec![0; 1 + 1536 * 2];
    stream.read_exact(&mut reply).await.unwrap();
    let step = handshake.feed(&reply).unwrap();
    stream.write_all(&step.send).await.unwrap();

    let command = |name: &str, object, args| Message::Command {
        stream_id: 0,
        cmd: RtmpCommand {
            name: name.into(),
            transaction_id: 1.0,
            command_object: object,
            args,
        },
    };
    let app = Amf0Value::Object(vec![("app".into(), Amf0Value::String("live".into()))]);
    let messages = [
        command("connect", app, vec![]),
        command(
            "publish",
            Amf0Value::Null,
            vec![Amf0Value::String(INGEST_KEY.into())],
        ),
        Message::Video {
            stream_id: 1,
            timestamp: 0,
            payload: Bytes::from_static(AVC_HEADER),
        },
        Message::Audio {
            stream_id: 1,
            timestamp: 0,
            payload: Bytes::from_static(AAC_HEADER),
        },
        Message::Video {
            stream_id: 1,
            timestamp: 0,
            payload: Bytes::from_static(AVC_KEYFRAME),
        },
    ];
    let mut encoder = ChunkEncoder::new();
    let wire: Vec<u8> = messages
        .into_iter()
        .flat_map(|message| encoder.encode(&message.into_raw()).concat())
        .collect();
    stream.write_all(&wire).await.unwrap();

    let media = AVC_HEADER.len() + AAC_HEADER.len() + AVC_KEYFRAME.len();
    wait_for(
        router.api_addr,
        |s| s["destinations"][0]["bytes_sent"] == media,
        Duration::from_secs(5),
    )
    .await;
    router.shutdown().await;
}
