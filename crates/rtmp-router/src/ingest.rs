//! The RTMP server a publisher such as OBS connects to.
//!
//! Nothing here may log a command or a `PublishRequested` event: both hold the stream key.

use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, bail};
use rtmp_core::flv::FlvError;
use rtmp_core::session::{ServerEvent, ServerSession};
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Handle;
use tokio::sync::watch;
use tokio::time::{Instant, MissedTickBehavior, interval, sleep, sleep_until};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::config::IngestConfig;
use crate::hub::{HubState, Phase, SharedHub, lock};
use crate::secret::Secret;
use crate::status::{IngestState, IngestStatus, REFRESH_INTERVAL, RateMeter, StatusBoard};

const OUT_CHUNK_SIZE: u32 = 4096;
const READ_BUFFER: usize = 64 * 1024;
/// Pause after a failed accept, which is likely to fail again at once.
const ACCEPT_RETRY: Duration = Duration::from_millis(100);
const REJECT_CODE: &str = "NetStream.Publish.BadName";

pub struct Ingest {
    pub cfg: IngestConfig,
    pub hub: SharedHub,
    pub hub_rx: watch::Receiver<HubState>,
    pub status: StatusBoard,
    /// Where to write the raw inbound bytes of each connection.
    pub capture_dir: Option<PathBuf>,
    pub cancel: CancellationToken,
    /// Holds the connections and the grace timers.
    pub tasks: TaskTracker,
    /// Publishes started. Lets a grace timer tell whether it is out of date.
    pub publishes: AtomicU64,
}

impl Ingest {
    /// Accepts connections until cancelled.
    pub async fn serve(self: Arc<Self>, listener: TcpListener) {
        loop {
            let accepted = tokio::select! {
                () = self.cancel.cancelled() => return,
                accepted = listener.accept() => accepted,
            };
            match accepted {
                Ok((stream, remote)) => {
                    self.tasks
                        .spawn(Arc::clone(&self).connection(stream, remote));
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
        let connection = Connection {
            session: ServerSession::new(OUT_CHUNK_SIZE),
            remote,
            publish: None,
            ingest: self,
        };
        match connection.run(stream).await {
            Ok(()) => tracing::info!(%remote, "ingest connection closed"),
            Err(error) => {
                tracing::warn!(%remote, error = format!("{error:#}"), "ingest connection failed");
            }
        }
    }

    /// `None` if there is a live publisher already.
    fn start_publish(self: &Arc<Self>, remote: SocketAddr) -> Option<Publish> {
        let mut hub = lock(&self.hub);
        if self.hub_rx.borrow().phase == Phase::Live {
            return None;
        }
        self.publishes.fetch_add(1, Ordering::Relaxed);
        hub.publish_start();
        self.status.update_ingest(|s| {
            s.state = IngestState::Live;
            s.remote = Some(remote.to_string());
        });
        Some(Publish {
            ingest: Arc::clone(self),
            runtime: Handle::current(),
            wait: HeaderWait::NoMedia,
            video: RateMeter::default(),
            audio: RateMeter::default(),
        })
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

/// An accepted publish. Dropping it, even in a panic, starts the grace period.
struct Publish {
    ingest: Arc<Ingest>,
    /// Kept because a drop may happen outside the runtime's context.
    runtime: Handle,
    wait: HeaderWait,
    video: RateMeter,
    audio: RateMeter,
}

impl Publish {
    fn on_media(&mut self) {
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
        lock(&self.ingest.hub).mark_ready();
    }

    fn refresh_status(&mut self) {
        let now = std::time::Instant::now();
        let (video_kbps, audio_kbps) = (self.video.kbps(now), self.audio.kbps(now));
        self.ingest.status.update_ingest(|s| {
            s.video_kbps = video_kbps;
            s.audio_kbps = audio_kbps;
        });
    }
}

impl Drop for Publish {
    fn drop(&mut self) {
        let ingest = &self.ingest;
        let mut hub = lock(&ingest.hub);
        hub.publish_end();
        ingest
            .status
            .update_ingest(|s| *s = IngestStatus::without_publisher(IngestState::Grace));
        let publish = ingest.publishes.load(Ordering::Relaxed);
        let timer = Arc::clone(ingest).expire_grace(publish);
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
    publish: Option<Publish>,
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
            let n = tokio::select! {
                () = self.ingest.cancel.cancelled() => return Ok(()),
                read = stream.read(&mut buf) => read.context("read failed")?,
                () = sleep_until(deadline.unwrap_or_else(Instant::now)), if deadline.is_some() => {
                    if let Some(publish) = &mut self.publish {
                        publish.end_header_wait();
                    }
                    continue;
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
            for chunk in self.session.drain_output() {
                stream.write_all(&chunk).await.context("write failed")?;
            }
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
        // The session reports metadata even from a peer that is not publishing.
        let Some(publish) = &mut self.publish else {
            return Ok(Next::Continue);
        };
        let hub = &self.ingest.hub;
        let now = std::time::Instant::now();
        match event {
            ServerEvent::PublishRequested { .. } => {}
            ServerEvent::Metadata { values } => lock(hub).on_metadata(&values),
            ServerEvent::Audio { timestamp, payload } => {
                publish.on_media();
                publish.audio.add(now, payload.len());
                lock(hub).on_audio(timestamp, payload);
            }
            ServerEvent::Video { timestamp, payload } => {
                publish.on_media();
                publish.video.add(now, payload.len());
                match lock(hub).on_video(timestamp, payload) {
                    Ok(()) => {}
                    Err(FlvError::Multitrack) => bail!(
                        "multitrack (Enhanced Broadcasting) is not supported; disable it in OBS"
                    ),
                    // Too short to have a header. Not worth ending the stream for.
                    Err(FlvError::Empty | FlvError::Truncated) => {}
                }
            }
            ServerEvent::Unpublished => self.publish = None,
        }
        Ok(Next::Continue)
    }

    fn publish_requested(&mut self, app: &str, stream_key: String) -> Next {
        let remote = self.remote;
        let cfg = &self.ingest.cfg;
        // A key pasted into the server URL would arrive as part of the app.
        let shown_app = app.replace(cfg.key.expose(), "[redacted]");
        let refusal = if app != cfg.app {
            "unknown app"
        } else if Secret::new(stream_key) != cfg.key {
            "wrong stream key"
        } else {
            self.publish = self.ingest.start_publish(remote);
            if self.publish.is_some() {
                self.session.accept_publish();
                tracing::info!(%remote, app = ?shown_app, "ingest publish started");
                return Next::Continue;
            }
            "another publisher is live"
        };
        tracing::warn!(%remote, app = ?shown_app, reason = refusal, "ingest publish rejected");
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
