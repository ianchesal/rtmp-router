//! Shared by the integration tests, each of which uses only part of it.
#![allow(dead_code)]

pub mod sinks;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use bytes::Bytes;
use rtmp_core::session::{ClientConfig, ClientEvent, ClientSession};
use rtmp_router::app::{self, RouterHandle, StartOptions};
use rtmp_router::config::Config;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

pub const INGEST_KEY: &str = "test-ingest-key";
pub const TIMEOUT: Duration = Duration::from_secs(15);

/// False, with a message, when a test has to be skipped.
pub fn require_ffmpeg() -> bool {
    let found = ["ffmpeg", "ffprobe"].iter().all(|tool| {
        Command::new(tool)
            .arg("-version")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|status| status.success())
    });
    if !found {
        println!("skipping: ffmpeg not on PATH");
    }
    found
}

pub fn config(toml: &str, env: &[(&str, &str)]) -> Config {
    Config::from_toml_str(toml, &|name| {
        env.iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| (*value).to_owned())
    })
    .expect("test config is valid")
}

pub async fn start_router(toml: &str, env: &[(&str, &str)]) -> RouterHandle {
    app::start(config(toml, env), StartOptions::default())
        .await
        .expect("router starts")
}

/// A config on free ports with one null destination named `test`.
pub fn null_config(ingest_fields: &str, destination_fields: &str) -> String {
    format!(
        "[ingest]\nlisten = \"127.0.0.1:0\"\nkey_env = \"INGEST\"\n{ingest_fields}\n\
         [api]\nlisten = \"127.0.0.1:0\"\n\
         [[destination]]\nname = \"test\"\npreset = \"null\"\n{destination_fields}\n"
    )
}

pub async fn start_null_router(ingest_fields: &str, destination_fields: &str) -> RouterHandle {
    let toml = null_config(ingest_fields, destination_fields);
    start_router(&toml, &[("INGEST", INGEST_KEY)]).await
}

pub fn ingest_url(router: &RouterHandle, app: &str, key: &str) -> String {
    format!("rtmp://{}/{app}/{key}", router.ingest_addr)
}

/// `codec` is `libx264` or `libx265`.
pub fn ffmpeg_publish(url: &str, secs: u32, codec: &str) -> Child {
    Command::new("ffmpeg")
        .args(["-nostdin", "-loglevel", "error"])
        .args(["-re", "-f", "lavfi", "-i", "testsrc2=size=640x360:rate=30"])
        .args(["-f", "lavfi", "-i", "sine"])
        .args(["-c:v", codec, "-g", "60", "-c:a", "aac"])
        .args(["-t", &secs.to_string(), "-f", "flv", url])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("ffmpeg starts")
}

/// Waits for a child without blocking the runtime.
pub async fn wait_child(mut child: Child) -> ExitStatus {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if let Some(status) = child.try_wait().expect("child can be waited for") {
            return status;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("child did not exit within {TIMEOUT:?}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub async fn status(api: SocketAddr) -> Value {
    let mut stream = TcpStream::connect(api).await.expect("API accepts");
    let request = format!("GET /api/status HTTP/1.1\r\nHost: {api}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    let (head, body) = response.split_once("\r\n\r\n").expect("an HTTP response");
    assert!(
        head.starts_with("HTTP/1.1 200 "),
        "unexpected reply: {head}"
    );
    serde_json::from_str(body).expect("a JSON body")
}

/// Polls the status until `pred` holds. Panics with the last one on timeout.
pub async fn wait_for(api: SocketAddr, pred: impl Fn(&Value) -> bool, timeout: Duration) -> Value {
    let deadline = Instant::now() + timeout;
    loop {
        let last = status(api).await;
        if pred(&last) {
            return last;
        }
        assert!(
            Instant::now() < deadline,
            "condition not met within {timeout:?}; last status: {last:#}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub async fn wait_ingest(api: SocketAddr, state: &str) -> Value {
    wait_for(api, |s| s["ingest"]["state"] == state, TIMEOUT).await
}

/// A path for test output, with anything left there by an earlier run removed.
pub fn tmp_path(name: &str) -> PathBuf {
    let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_dir_all(&path);
    path
}

pub const AVC_HEADER: &[u8] = &[0x17, 0, 0, 0, 0, 1];
pub const AVC_KEYFRAME: &[u8] = &[0x17, 1, 0, 0, 0, 0xaa];
pub const AAC_HEADER: &[u8] = &[0xaf, 0, 0x12, 0x10];

/// A scripted publisher, for what ffmpeg can't be made to do.
pub struct Publisher {
    pub session: ClientSession,
    pub stream: TcpStream,
}

impl Publisher {
    /// Publishes, or returns the code of the rejection.
    pub async fn connect(addr: SocketAddr, app: &str, key: &str) -> Result<Publisher, String> {
        let mut publisher = Publisher {
            session: ClientSession::new(ClientConfig {
                app: app.into(),
                tc_url: format!("rtmp://{addr}/{app}"),
                stream_name: key.into(),
                secrets: vec![],
                fourcc_list: None,
                chunk_size: 4096,
            }),
            stream: TcpStream::connect(addr).await.expect("ingest accepts"),
        };
        let mut buf = [0; 4096];
        loop {
            publisher.flush().await;
            let read = tokio::time::timeout(TIMEOUT, publisher.stream.read(&mut buf));
            let n = read.await.expect("ingest answers").unwrap();
            assert_ne!(n, 0, "closed before the publish was answered");
            match publisher.session.feed(&buf[..n]).unwrap().pop() {
                Some(ClientEvent::PublishStarted) => return Ok(publisher),
                Some(ClientEvent::PublishRejected { code, .. }) => return Err(code),
                None => {}
            }
        }
    }

    pub async fn flush(&mut self) {
        for chunk in self.session.drain_output() {
            self.stream.write_all(&chunk).await.unwrap();
        }
    }

    pub async fn send_headers(&mut self) {
        self.session.send_video(0, Bytes::from_static(AVC_HEADER));
        self.session.send_audio(0, Bytes::from_static(AAC_HEADER));
        self.session.send_video(0, Bytes::from_static(AVC_KEYFRAME));
        self.flush().await;
    }

    /// Waits for the router to close the connection.
    pub async fn closed(&mut self) {
        let mut buf = [0; 4096];
        let drain = async { while matches!(self.stream.read(&mut buf).await, Ok(n) if n > 0) {} };
        tokio::time::timeout(TIMEOUT, drain)
            .await
            .expect("router closes the connection");
    }
}
