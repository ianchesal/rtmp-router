//! Servers for the router to publish to.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rtmp_core::amf0::Amf0Value;
use rtmp_core::chunk::ChunkEncoder;
use rtmp_core::message::{Command as RtmpCommand, Message};
use rtmp_core::session::{ServerEvent, ServerSession};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::{JoinHandle, JoinSet};

/// How much a stalling sink reads before it stops.
const STALL_AFTER: usize = 64 * 1024;

/// A port which was free a moment ago.
pub async fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap().port()
}

/// An independent RTMP server: ffmpeg, writing the one stream it accepts to `out`.
/// It gives up after 30 seconds without a publisher, should the test fail first.
/// Publish to `rtmp://127.0.0.1:<port>/app` with the key `key`.
pub fn ffmpeg_listen_sink(port: u16, out: &Path) -> Child {
    let url = format!("rtmp://127.0.0.1:{port}/app/key");
    Command::new("ffmpeg")
        .args([
            "-nostdin",
            "-loglevel",
            "error",
            "-timeout",
            "30",
            "-listen",
            "1",
            "-i",
            &url,
        ])
        .args(["-c", "copy", "-y", "-f", "flv"])
        .arg(out)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("ffmpeg starts")
}

/// The codecs of a file, and the decode time of each packet by stream index.
pub fn probe(path: &PathBuf) -> (String, Vec<Vec<i64>>) {
    let ffprobe = |args: &[&str]| {
        let output = Command::new("ffprobe")
            .args(["-v", "error", "-of", "csv=p=0"])
            .args(args)
            .arg(path)
            .output()
            .unwrap();
        let errors = String::from_utf8(output.stderr).unwrap();
        assert!(output.status.success(), "ffprobe failed: {errors}");
        assert_eq!(errors, "");
        String::from_utf8(output.stdout).unwrap()
    };
    let codecs = ffprobe(&["-show_entries", "stream=codec_name"]);
    let mut streams = vec![Vec::new(); codecs.lines().count()];
    for line in ffprobe(&["-show_packets", "-show_entries", "packet=stream_index,dts"]).lines() {
        let mut fields = line.split(',');
        let stream: usize = fields.next().unwrap().parse().unwrap();
        streams[stream].push(fields.next().unwrap().parse().unwrap());
    }
    (codecs, streams)
}

#[derive(Clone, Copy, PartialEq)]
enum Behavior {
    Record,
    /// Accepts the publish, then stops reading.
    Stall,
    /// Closes the connection when asked to publish.
    Close,
    /// Answers the publish with `BadName`.
    Reject,
    /// Accepts the first publish, then ends it with an error after some media.
    RejectMidPublish,
    /// Never answers the publish.
    IgnorePublish,
    /// Never says anything at all.
    Mute,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Seen {
    Publish { app: String, key: String },
    Metadata,
    Audio(u32, Vec<u8>),
    Video(u32, Vec<u8>),
    Unpublished,
    Closed,
}

/// A scripted server which counts what reaches it.
pub struct Sink {
    pub addr: SocketAddr,
    pub connections: Arc<AtomicUsize>,
    /// Publish requests.
    pub attempts: Arc<AtomicUsize>,
    /// What each connection received, in order of connection.
    seen: Arc<Mutex<Vec<Vec<Seen>>>>,
    task: JoinHandle<()>,
}

impl Drop for Sink {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub struct StallingSink;
pub struct ClosingSink;
pub struct RejectingSink;
pub struct RecordingSink;
pub struct MidPublishRejectingSink;
pub struct IgnoringSink;
pub struct MuteSink;

impl StallingSink {
    pub async fn start() -> Sink {
        Sink::start(Behavior::Stall).await
    }
}

impl ClosingSink {
    pub async fn start() -> Sink {
        Sink::start(Behavior::Close).await
    }
}

impl RejectingSink {
    pub async fn start() -> Sink {
        Sink::start(Behavior::Reject).await
    }
}

impl RecordingSink {
    pub async fn start() -> Sink {
        Sink::start(Behavior::Record).await
    }
}

impl MidPublishRejectingSink {
    pub async fn start() -> Sink {
        Sink::start(Behavior::RejectMidPublish).await
    }
}

impl IgnoringSink {
    pub async fn start() -> Sink {
        Sink::start(Behavior::IgnorePublish).await
    }
}

impl MuteSink {
    pub async fn start() -> Sink {
        Sink::start(Behavior::Mute).await
    }
}

impl Sink {
    async fn start(behavior: Behavior) -> Sink {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let connections = Arc::new(AtomicUsize::new(0));
        let attempts = Arc::new(AtomicUsize::new(0));
        let seen = Arc::new(Mutex::new(Vec::new()));
        let accept = {
            let (connections, attempts) = (Arc::clone(&connections), Arc::clone(&attempts));
            let seen = Arc::clone(&seen);
            async move {
                // Dropped, and so stopped, along with this task.
                let mut open = JoinSet::new();
                loop {
                    let (stream, _) = listener.accept().await.unwrap();
                    let index = connections.fetch_add(1, Ordering::SeqCst);
                    seen.lock().unwrap().push(Vec::new());
                    let conn = SinkConnection {
                        behavior,
                        index,
                        attempts: Arc::clone(&attempts),
                        seen: Arc::clone(&seen),
                    };
                    open.spawn(conn.run(stream));
                }
            }
        };
        Sink {
            addr,
            connections,
            attempts,
            seen,
            task: tokio::spawn(accept),
        }
    }

    pub fn url(&self) -> String {
        format!("rtmp://{}/live", self.addr)
    }

    pub fn attempts(&self) -> usize {
        self.attempts.load(Ordering::SeqCst)
    }

    /// Waits until `pred` holds for what the connections have received.
    pub async fn wait_seen(&self, pred: impl Fn(&[Vec<Seen>]) -> bool) -> Vec<Vec<Seen>> {
        let reached = async {
            loop {
                let seen = self.seen.lock().unwrap().clone();
                if pred(&seen) {
                    return seen;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        match tokio::time::timeout(super::TIMEOUT, reached).await {
            Ok(seen) => seen,
            Err(_) => panic!("sink saw only {:?}", self.seen.lock().unwrap()),
        }
    }
}

struct SinkConnection {
    behavior: Behavior,
    index: usize,
    attempts: Arc<AtomicUsize>,
    seen: Arc<Mutex<Vec<Vec<Seen>>>>,
}

impl SinkConnection {
    async fn run(self, mut stream: TcpStream) {
        if self.behavior == Behavior::Mute {
            std::future::pending::<()>().await;
        }
        let mut session = ServerSession::new(4096);
        let mut buf = vec![0; 16 * 1024];
        let mut received = 0;
        loop {
            let n = stream.read(&mut buf).await.unwrap_or(0);
            if n == 0 {
                self.record(Seen::Closed);
                return;
            }
            received += n;
            let mut events = session.feed(&buf[..n]).unwrap();
            loop {
                let mut requested = false;
                for event in events {
                    requested |= matches!(event, ServerEvent::PublishRequested { .. });
                    if !self.handle(event, &mut session) {
                        return;
                    }
                }
                if !requested {
                    break;
                }
                events = session.feed(&[]).unwrap();
            }
            for chunk in session.drain_output() {
                if stream.write_all(&chunk).await.is_err() {
                    self.record(Seen::Closed);
                    return;
                }
            }
            if self.behavior == Behavior::Stall && received > STALL_AFTER {
                std::future::pending::<()>().await;
            }
            if self.behavior == Behavior::RejectMidPublish && self.index == 0 && self.has_video() {
                let _ = stream.write_all(&mid_publish_error()).await;
                // Stays open: ending the connection is up to the publisher.
                while matches!(stream.read(&mut buf).await, Ok(n) if n > 0) {}
                self.record(Seen::Closed);
                return;
            }
        }
    }

    /// False to close the connection.
    fn handle(&self, event: ServerEvent, session: &mut ServerSession) -> bool {
        match event {
            ServerEvent::PublishRequested { app, stream_key } => {
                self.attempts.fetch_add(1, Ordering::SeqCst);
                self.record(Seen::Publish {
                    app,
                    key: stream_key,
                });
                match self.behavior {
                    Behavior::Close => return false,
                    Behavior::Reject => session.reject_publish("NetStream.Publish.BadName", "no"),
                    Behavior::IgnorePublish => {}
                    _ => session.accept_publish(),
                }
            }
            ServerEvent::Metadata { .. } => self.record(Seen::Metadata),
            ServerEvent::Audio { timestamp, payload } => {
                self.record(Seen::Audio(timestamp, payload.to_vec()));
            }
            ServerEvent::Video { timestamp, payload } => {
                self.record(Seen::Video(timestamp, payload.to_vec()));
            }
            ServerEvent::Unpublished => self.record(Seen::Unpublished),
        }
        true
    }

    fn record(&self, seen: Seen) {
        self.seen.lock().unwrap()[self.index].push(seen);
    }

    fn has_video(&self) -> bool {
        let seen = self.seen.lock().unwrap();
        seen[self.index]
            .iter()
            .any(|s| matches!(s, Seen::Video(..)))
    }
}

/// An error status, which `ServerSession` can't send once it has accepted.
fn mid_publish_error() -> Vec<u8> {
    let text = |s: &str| Amf0Value::String(s.into());
    let mut encoder = ChunkEncoder::new();
    encoder.set_chunk_size(4096);
    let status = Message::Command {
        stream_id: 1,
        cmd: RtmpCommand {
            name: "onStatus".into(),
            transaction_id: 0.0,
            command_object: Amf0Value::Null,
            args: vec![Amf0Value::Object(vec![
                ("level".into(), text("error")),
                ("code".into(), text("NetStream.Publish.Denied")),
                ("description".into(), text("stream ended")),
            ])],
        },
    };
    encoder.encode(&status.into_raw()).concat()
}
