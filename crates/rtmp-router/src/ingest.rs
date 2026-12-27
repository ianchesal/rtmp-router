//! The RTMP server a publisher such as OBS connects to.
//!
//! Nothing here may log a command or a `PublishRequested` event: both hold the stream key.

use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, bail};
use rtmp_core::flv::FlvError;
use rtmp_core::session::{ServerEvent, ServerSession};
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Handle;
use tokio::sync::Semaphore;
use tokio::time::{Instant, MissedTickBehavior, interval, sleep, sleep_until, timeout};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::config::IngestConfig;
use crate::hub::{Hub, SharedHub, lock};
use crate::secret::Secret;
use crate::status::{IngestState, IngestStatus, REFRESH_INTERVAL, RateMeter, StatusBoard};

const OUT_CHUNK_SIZE: u32 = 4096;
const READ_BUFFER: usize = 64 * 1024;
/// Pause after a failed accept, which is likely to fail again at once.
const ACCEPT_RETRY: Duration = Duration::from_millis(100);
const REJECT_CODE: &str = "NetStream.Publish.BadName";

/// What a peer may use up before it has shown the key.
pub struct IngestLimits {
    /// How long a connection may go without an accepted publish.
    pub publish_timeout: Duration,
    /// For writing the replies to what one read brought in.
    pub reply_timeout: Duration,
    pub max_connections: usize,
}

impl Default for IngestLimits {
    fn default() -> IngestLimits {
        IngestLimits {
            publish_timeout: Duration::from_secs(10),
            reply_timeout: Duration::from_secs(5),
            max_connections: 16,
        }
    }
}

pub struct Ingest {
    pub cfg: IngestConfig,
    pub limits: IngestLimits,
    pub hub: SharedHub,
    pub status: StatusBoard,
    /// Where to write the raw inbound bytes of each connection.
    pub capture_dir: Option<PathBuf>,
    pub cancel: CancellationToken,
    /// Holds the connections and the grace timers.
    pub tasks: TaskTracker,
    /// Publishes started, counted under the hub's lock. Lets a grace timer, or
    /// a publish which has been taken over, tell that it is out of date.
    pub publishes: AtomicU64,
    /// The live publisher, if any. Locked only while holding the hub.
    pub live: Mutex<Option<LivePublisher>>,
}

/// What it takes to replace a publisher.
pub struct LivePublisher {
    remote: SocketAddr,
    /// Closes its connection.
    cancel: CancellationToken,
}

impl Ingest {
    /// Accepts connections until cancelled.
    pub async fn serve(self: Arc<Self>, listener: TcpListener) {
        let slots = Arc::new(Semaphore::new(self.limits.max_connections));
        loop {
            let accepted = tokio::select! {
                () = self.cancel.cancelled() => return,
                accepted = listener.accept() => accepted,
            };
            match accepted {
                Ok((stream, remote)) => {
                    let Ok(slot) = Arc::clone(&slots).try_acquire_owned() else {
                        tracing::warn!(%remote, "too many ingest connections, closing this one");
                        continue;
                    };
                    let connection = Arc::clone(&self).connection(stream, remote);
                    self.tasks.spawn(async move {
                        connection.await;
                        drop(slot);
                    });
                }
                Err(error) => {
                    tracing::warn!(%error, "ingest accept failed");
                    sleep(ACCEPT_RETRY).await;
                }
            }
        }
    }

    async fn connection(self: Arc<Self>, stream: TcpStream, remote: SocketAddr) {
        tracing::info!(%remote, "ingest connection opened");
        let taken_over = CancellationToken::new();
        let connection = Connection {
            session: ServerSession::new(OUT_CHUNK_SIZE),
            remote,
            taken_over: taken_over.clone(),
            publish: None,
            unpublished_since: Instant::now(),
            ingest: self,
        };
        // Dropping the run closes the socket, however it is blocked.
        let outcome = tokio::select! {
            () = taken_over.cancelled() => Ok(()),
            outcome = connection.run(stream) => outcome,
        };
        match outcome {
            Ok(()) => tracing::info!(%remote, "ingest connection closed"),
            Err(error) => {
                tracing::warn!(%remote, error = format!("{error:#}"), "ingest connection failed");
            }
        }
    }

    /// Takes over from the live publisher, if there is one.
    fn start_publish(
        self: &Arc<Self>,
        remote: SocketAddr,
        taken_over: CancellationToken,
    ) -> Publish {
        let mut hub = lock(&self.hub);
        let new = LivePublisher {
            remote,
            cancel: taken_over,
        };
        if let Some(old) = lock(&self.live).replace(new) {
            tracing::info!("ingest takeover from {} by {remote}", old.remote);
            old.cancel.cancel();
            // To the hub it is a reconnect within the grace period.
            hub.publish_end();
        }
        let id = self.publishes.fetch_add(1, Ordering::Relaxed) + 1;
        hub.publish_start();
        self.status.update_ingest(|s| {
            *s = IngestStatus::without_publisher(IngestState::Live);
            s.remote = Some(remote.to_string());
        });
        Publish {
            ingest: Arc::clone(self),
            id,
            runtime: Handle::current(),
            last_media: Instant::now(),
            wait: HeaderWait::NoMedia,
            video: RateMeter::default(),
            audio: RateMeter::default(),
        }
    }

    async fn expire_grace(self: Arc<Self>, publish: u64) {
        tokio::select! {
            () = self.cancel.cancelled() => return,
            () = sleep(Duration::from_millis(self.cfg.grace_ms)) => {}
        }
        let mut hub = lock(&self.hub);
        // A later publish has a grace period of its own.
        if self.publishes.load(Ordering::Relaxed) != publish {
            return;
        }
        hub.grace_expired();
        self.status
            .update_ingest(|s| *s = IngestStatus::without_publisher(IngestState::Idle));
        tracing::info!("ingest grace period expired");
    }
}

/// The wait for sequence headers, timed from the first media frame.
enum HeaderWait {
    NoMedia,
    Until(Instant),
    Over,
}

/// An accepted publish. Dropping it, even in a panic, starts the grace period,
/// unless another has taken over.
struct Publish {
    ingest: Arc<Ingest>,
    /// Its number in `Ingest::publishes`.
    id: u64,
    /// Kept because a drop may happen outside the runtime's context.
    runtime: Handle,
    /// When audio or video last arrived, or else when the publish started.
    last_media: Instant,
    wait: HeaderWait,
    video: RateMeter,
    audio: RateMeter,
}

impl Publish {
    /// `None` once another publisher has taken over: the stream is no longer
    /// this one's to touch.
    fn hub(&self) -> Option<MutexGuard<'_, Hub>> {
        let hub = lock(&self.ingest.hub);
        (self.ingest.publishes.load(Ordering::Relaxed) == self.id).then_some(hub)
    }

    fn idle_deadline(&self) -> Instant {
        self.last_media + Duration::from_millis(self.ingest.cfg.idle_timeout_ms)
    }

    fn on_media(&mut self) {
        self.last_media = Instant::now();
        if matches!(self.wait, HeaderWait::NoMedia) {
            let wait = Duration::from_millis(self.ingest.cfg.seq_header_wait_ms);
            self.wait = HeaderWait::Until(Instant::now() + wait);
        }
    }

    fn header_deadline(&self) -> Option<Instant> {
        match self.wait {
            HeaderWait::Until(deadline) => Some(deadline),
            HeaderWait::NoMedia | HeaderWait::Over => None,
        }
    }

    fn end_header_wait(&mut self) {
        self.wait = HeaderWait::Over;
        if let Some(mut hub) = self.hub() {
            hub.mark_ready();
        }
    }

    fn refresh_status(&mut self) {
        let now = std::time::Instant::now();
        let (video_kbps, audio_kbps) = (self.video.kbps(now), self.audio.kbps(now));
        if let Some(_hub) = self.hub() {
            self.ingest.status.update_ingest(|s| {
                s.video_kbps = video_kbps;
                s.audio_kbps = audio_kbps;
            });
        }
    }
}

impl Drop for Publish {
    fn drop(&mut self) {
        let Some(mut hub) = self.hub() else {
            return;
        };
        let ingest = &self.ingest;
        lock(&ingest.live).take();
        hub.publish_end();
        ingest
            .status
            .update_ingest(|s| *s = IngestStatus::without_publisher(IngestState::Grace));
        let timer = Arc::clone(ingest).expire_grace(self.id);
        ingest.tasks.spawn_on(timer, &self.runtime);
        tracing::info!(grace_ms = ingest.cfg.grace_ms, "ingest publish ended");
    }
}

enum Next {
    Continue,
    Close,
}

struct Connection {
    ingest: Arc<Ingest>,
    session: ServerSession,
    remote: SocketAddr,
    /// Cancelled when another publisher takes over from this one.
    taken_over: CancellationToken,
    publish: Option<Publish>,
    /// When the connection opened, or its last publish ended.
    unpublished_since: Instant,
}

impl Connection {
    /// Returns when the connection should close. Dropping `self` ends its publish.
    async fn run(mut self, mut stream: TcpStream) -> anyhow::Result<()> {
        let mut capture = match &self.ingest.capture_dir {
            Some(dir) => Some(create_capture(dir).await.context("cannot create capture")?),
            None => None,
        };
        let mut buf = vec![0; READ_BUFFER];
        let mut refresh = interval(REFRESH_INTERVAL);
        refresh.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            let deadline = self.publish.as_ref().and_then(Publish::header_deadline);
            let idle = self.publish.as_ref().map(Publish::idle_deadline);
            let publish_by = self.unpublished_since + self.ingest.limits.publish_timeout;
            let n = tokio::select! {
                () = self.ingest.cancel.cancelled() => return Ok(()),
                read = stream.read(&mut buf) => read.context("read failed")?,
                () = sleep_until(deadline.unwrap_or_else(Instant::now)), if deadline.is_some() => {
                    if let Some(publish) = &mut self.publish {
                        publish.end_header_wait();
                    }
                    continue;
                }
                () = sleep_until(idle.unwrap_or_else(Instant::now)), if idle.is_some() => {
                    tracing::warn!(remote = %self.remote, "ingest idle timeout");
                    return Ok(());
                }
                () = sleep_until(publish_by), if self.publish.is_none() => {
                    tracing::warn!(remote = %self.remote, "no publish in time");
                    return Ok(());
                }
                _ = refresh.tick() => {
                    if let Some(publish) = &mut self.publish {
                        publish.refresh_status();
                    }
                    continue;
                }
            };
            if n == 0 {
                return Ok(());
            }
            if let Some(file) = &mut capture {
                file.write_all(&buf[..n]).await.context("capture failed")?;
                file.flush().await.context("capture failed")?;
            }
            // An error may have discarded events, an unpublish among them. It
            // closes the connection, which ends the publish in any case.
            let mut events = self.session.feed(&buf[..n])?;
            let mut next = Next::Continue;
            loop {
                let mut requested = false;
                for event in events {
                    requested |= matches!(event, ServerEvent::PublishRequested { .. });
                    next = self.handle(event)?;
                    if matches!(next, Next::Close) {
                        break;
                    }
                }
                if !requested || matches!(next, Next::Close) {
                    break;
                }
                // The session stopped at the request. Now that it is answered,
                // handle what was read along with it.
                events = self.session.feed(&[])?;
            }
            let replies = async {
                for chunk in self.session.drain_output() {
                    stream.write_all(&chunk).await?;
                }
                io::Result::Ok(())
            };
            // No other deadline is watched meanwhile.
            timeout(self.ingest.limits.reply_timeout, replies)
                .await
                .context("the peer does not read its replies")?
                .context("write failed")?;
            if matches!(next, Next::Close) {
                // Best effort: the publisher may have closed already.
                let _ = stream.shutdown().await;
                return Ok(());
            }
        }
    }

    fn handle(&mut self, event: ServerEvent) -> anyhow::Result<Next> {
        if let ServerEvent::PublishRequested { app, stream_key } = event {
            return Ok(self.publish_requested(&app, stream_key));
        }
        let Some(publish) = &mut self.publish else {
            return Ok(Next::Continue);
        };
        if matches!(event, ServerEvent::Unpublished) {
            self.publish = None;
            self.unpublished_since = Instant::now();
            return Ok(Next::Continue);
        }
        if matches!(event, ServerEvent::Audio { .. } | ServerEvent::Video { .. }) {
            publish.on_media();
        }
        let Some(mut hub) = publish.hub() else {
            return Ok(Next::Continue);
        };
        let now = std::time::Instant::now();
        match event {
            // Both handled above.
            ServerEvent::PublishRequested { .. } | ServerEvent::Unpublished => {}
            ServerEvent::Metadata { values } => hub.on_metadata(&values),
            ServerEvent::Audio { timestamp, payload } => {
                let len = payload.len();
                hub.on_audio(timestamp, payload);
                drop(hub);
                publish.audio.add(now, len);
                publish.ingest.status.record_ingest_bytes(len);
            }
            ServerEvent::Video { timestamp, payload } => {
                let len = payload.len();
                let result = hub.on_video(timestamp, payload);
                drop(hub);
                publish.video.add(now, len);
                publish.ingest.status.record_ingest_bytes(len);
                match result {
                    Ok(()) => {}
                    Err(FlvError::Multitrack) => bail!(
                        "multitrack (Enhanced Broadcasting) is not supported; disable it in OBS"
                    ),
                    // Too short to have a header. Not worth ending the stream for.
                    Err(FlvError::Empty | FlvError::Truncated) => {}
                }
            }
        }
        Ok(Next::Continue)
    }

    fn publish_requested(&mut self, app: &str, stream_key: String) -> Next {
        let remote = self.remote;
        let cfg = &self.ingest.cfg;
        // Never logged: a key pasted into the server URL arrives as part of it.
        let refusal = if app != cfg.app {
            "unknown app"
        } else if Secret::new(stream_key) != cfg.key {
            "wrong stream key"
        } else {
            // A second publish on one connection replaces the first.
            self.publish = None;
            let taken_over = self.taken_over.clone();
            self.publish = Some(self.ingest.start_publish(remote, taken_over));
            self.session.accept_publish();
            tracing::info!(%remote, app = ?cfg.app, "ingest publish started");
            return Next::Continue;
        };
        tracing::warn!(%remote, reason = refusal, "ingest publish rejected");
        self.session.reject_publish(REJECT_CODE, refusal);
        Next::Close
    }
}

/// Creates `ingest-<unix_ms>.bin`, readable only by its owner: it will hold the stream key.
async fn create_capture(dir: &Path) -> io::Result<File> {
    let mut millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    loop {
        let path = dir.join(format!("ingest-{millis}.bin"));
        let mut options = OpenOptions::new();
        options.write(true).create_new(true).mode(0o600);
        match options.open(path).await {
            // Another connection opened in the same millisecond.
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => millis += 1,
            result => return result,
        }
    }
}

#[cfg(test)]
mod tests {
    use rtmp_core::amf0::Amf0Value;
    use rtmp_core::chunk::ChunkEncoder;
    use rtmp_core::handshake::ClientHandshake;
    use rtmp_core::message::{Command, Message};
    use rtmp_core::session::{ClientConfig, ClientEvent, ClientSession};

    use super::*;
    use crate::config::Config;

    const PATIENCE: Duration = Duration::from_secs(5);

    async fn start(limits: IngestLimits) -> SocketAddr {
        let toml = "[ingest]\nkey_env = \"K\"\nidle_timeout_ms = 60000\n";
        let config = Config::from_toml_str(toml, &|_| Some("test-key".into())).unwrap();
        let (hub, _) = Hub::new(1 << 20);
        let ingest = Ingest {
            cfg: config.ingest,
            limits,
            hub: Arc::new(Mutex::new(hub)),
            status: StatusBoard::new(&[]),
            capture_dir: None,
            cancel: CancellationToken::new(),
            tasks: TaskTracker::new(),
            publishes: AtomicU64::new(0),
            live: Mutex::default(),
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(Arc::new(ingest).serve(listener));
        addr
    }

    async fn connect(addr: SocketAddr) -> TcpStream {
        TcpStream::connect(addr).await.unwrap()
    }

    async fn shake_hands(addr: SocketAddr) -> TcpStream {
        let mut stream = connect(addr).await;
        let (mut handshake, c0c1) = ClientHandshake::start();
        stream.write_all(&c0c1).await.unwrap();
        let mut reply = [0; 1 + 1536 * 2];
        stream.read_exact(&mut reply).await.unwrap();
        let step = handshake.feed(&reply).unwrap();
        stream.write_all(&step.send).await.unwrap();
        stream
    }

    async fn publish(addr: SocketAddr) -> (TcpStream, ClientSession) {
        let mut stream = connect(addr).await;
        let mut session = ClientSession::new(ClientConfig {
            app: "live".into(),
            tc_url: format!("rtmp://{addr}/live"),
            stream_name: "test-key".into(),
            secrets: vec![],
            fourcc_list: None,
            chunk_size: 4096,
        });
        let mut buf = [0; 4096];
        loop {
            for chunk in session.drain_output() {
                stream.write_all(&chunk).await.unwrap();
            }
            let n = stream.read(&mut buf).await.unwrap();
            let events = session.feed(&buf[..n]).unwrap();
            if events.contains(&ClientEvent::PublishStarted) {
                return (stream, session);
            }
        }
    }

    /// Whether the ingest closes the connection within `time`.
    async fn closes_within(stream: &mut TcpStream, time: Duration) -> bool {
        let mut buf = [0; 4096];
        let closed = async { while matches!(stream.read(&mut buf).await, Ok(n) if n > 0) {} };
        timeout(time, closed).await.is_ok()
    }

    #[tokio::test]
    async fn connections_which_do_not_publish_are_closed() {
        let addr = start(IngestLimits {
            publish_timeout: Duration::from_millis(500),
            ..IngestLimits::default()
        })
        .await;
        let (mut publisher, mut session) = publish(addr).await;
        let (mut silent, mut shaken) = (connect(addr).await, shake_hands(addr).await);
        assert!(!closes_within(&mut silent, Duration::from_millis(100)).await);
        assert!(closes_within(&mut silent, PATIENCE).await, "silent");
        assert!(closes_within(&mut shaken, PATIENCE).await, "handshake only");
        assert!(!closes_within(&mut publisher, Duration::from_millis(700)).await);
        // Nor may it stay for good once its publish is over.
        session.unpublish();
        for chunk in session.drain_output() {
            publisher.write_all(&chunk).await.unwrap();
        }
        assert!(!closes_within(&mut publisher, Duration::from_millis(100)).await);
        assert!(closes_within(&mut publisher, PATIENCE).await, "unpublished");
    }

    #[tokio::test]
    async fn connections_are_limited_in_number() {
        let addr = start(IngestLimits::default()).await;
        let mut open = Vec::new();
        for _ in 0..16 {
            open.push(connect(addr).await);
        }
        // Well before the time allowed for a publish.
        let mut extra = connect(addr).await;
        assert!(closes_within(&mut extra, Duration::from_secs(2)).await);
        for stream in &mut open {
            assert!(!closes_within(stream, Duration::from_millis(10)).await);
        }
        // One which leaves makes room.
        open.pop();
        let retried = async {
            while closes_within(&mut connect(addr).await, Duration::from_millis(100)).await {}
        };
        timeout(PATIENCE, retried).await.unwrap();
    }

    #[tokio::test]
    async fn a_peer_which_does_not_read_its_replies_is_cut_off() {
        let addr = start(IngestLimits {
            publish_timeout: Duration::from_secs(60),
            reply_timeout: Duration::from_millis(200),
            ..IngestLimits::default()
        })
        .await;
        let mut stream = shake_hands(addr).await;
        let unknown = Message::Command {
            stream_id: 0,
            cmd: Command {
                name: "x".into(),
                transaction_id: 1.0,
                command_object: Amf0Value::Null,
                args: vec![],
            },
        };
        let raw = unknown.into_raw();
        let mut encoder = ChunkEncoder::new();
        let wire: Vec<u8> = (0..1000)
            .flat_map(|_| encoder.encode(&raw).concat())
            .collect();
        // Fails once the connection is closed.
        let flood = async { while stream.write_all(&wire).await.is_ok() {} };
        timeout(PATIENCE, flood).await.expect("the peer is cut off");
    }
}
