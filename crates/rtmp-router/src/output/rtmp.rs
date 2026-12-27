//! RTMP and RTMPS destinations: publishes the stream to another server.
//!
//! Nothing here may log the stream key, or the target's `app` and `tc_url`, which can hold
//! tokens. Name a destination by its name, host and port.

use std::collections::VecDeque;
use std::future::Future;
use std::io::{self, IoSlice};
use std::pin::pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::{Buf, Bytes};
use rtmp_core::VideoCodec;
use rtmp_core::session::{ClientConfig, ClientEvent, ClientSession, SessionError};
use rtmp_core::url::RtmpTarget;
use rustls::pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpStream, lookup_host};
use tokio::sync::{Notify, watch};
use tokio::time::{Instant, MissedTickBehavior, interval, sleep, timeout, timeout_at};
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;
use tokio_util::sync::CancellationToken;

use super::{OutputTask, Supervisor};
use crate::backoff::Backoff;
use crate::config::{Destination, DestinationKind};
use crate::hub::{HubState, Phase, SharedHub, SharedQueue, lock};
use crate::media::{FrameKind, MediaFrame};
use crate::presets::CodecRules;
use crate::queue::QueueLimits;
use crate::secret::Secret;
use crate::status::{DestState, REFRESH_INTERVAL, RateMeter, StatusBoard, StreamInfoView};
use crate::stream_info::StreamInfo;
use crate::tls;
use crate::verdict::{Verdict, evaluate};

const OUT_CHUNK_SIZE: u32 = 4096;
const READ_BUFFER: usize = 16 * 1024;
/// For the name lookup and TCP connect, and again for the TLS handshake.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// From being connected to `PublishStarted`.
const PUBLISH_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a publish must last to clear the failures before it. Some servers
/// accept a bad key and only then drop the stream, so a start proves nothing.
const STABLE_PUBLISH: Duration = Duration::from_secs(10);
/// For ending the publish cleanly. A server which takes longer is cut off.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);
/// How often to look again at a blocked write which had nothing queued behind it.
const STALL_RECHECK: Duration = Duration::from_millis(100);
/// Most segments passed to one vectored write.
const MAX_SLICES: usize = 64;

/// Panics unless `dest` is an RTMP destination.
pub fn spawn_rtmp(
    dest: &Destination,
    hub: SharedHub,
    hub_rx: watch::Receiver<HubState>,
    status: StatusBoard,
) -> OutputTask {
    spawn_with(dest, hub, hub_rx, status, tls::connector)
}

fn spawn_with(
    dest: &Destination,
    hub: SharedHub,
    hub_rx: watch::Receiver<HubState>,
    status: StatusBoard,
    connector: impl FnOnce() -> TlsConnector,
) -> OutputTask {
    let DestinationKind::Rtmp { target, key } = &dest.kind else {
        panic!("{} is not an RTMP destination", dest.name);
    };
    let limits = QueueLimits {
        max_ms: dest.limits.queue_max_ms,
        max_bytes: dest.limits.queue_max_bytes,
    };
    let queue = lock(&hub).subscribe(&dest.name, limits);
    let bytes_sent = Arc::new(AtomicU64::new(0));
    let supervisor = Supervisor::new(dest, Arc::clone(&hub), Arc::clone(&queue), status.clone());
    let (name, rules, limits) = (dest.name.clone(), dest.rules.clone(), dest.limits.clone());
    let (target, key) = (target.clone(), key.clone());
    let tls = target.tls.then(connector);
    supervisor.spawn(move |cancel, after_panic| {
        let output = RtmpOutput {
            name: name.clone(),
            tls: tls.clone(),
            target: target.clone(),
            key: key.clone(),
            rules: rules.clone(),
            stall_limit: Duration::from_millis(limits.stall_reconnect_ms),
            max_publish_failures: limits.max_publish_failures,
            hub: Arc::clone(&hub),
            hub_rx: hub_rx.clone(),
            queue: Arc::clone(&queue),
            status: status.clone(),
            backoff: Backoff::new(limits.backoff_initial_ms, limits.backoff_max_ms),
            publish_failures: 0,
            retrying: after_panic,
            bytes_sent: Arc::clone(&bytes_sent),
        };
        output.run(cancel)
    })
}

/// Why an attempt failed. None of these may carry a secret.
#[derive(Debug, thiserror::Error)]
enum Fault {
    #[error("DNS lookup failed")]
    Lookup,
    #[error("connect failed: {0}")]
    Connect(io::ErrorKind),
    #[error("connect timed out")]
    ConnectTimeout,
    /// The text comes from rustls, which knows only the host name.
    #[error("TLS failed: {0}")]
    Tls(String),
    #[error("closed before publish start")]
    ClosedBeforeStart,
    #[error("connection closed by the server")]
    Closed,
    #[error("connection lost: {0}")]
    Lost(io::ErrorKind),
    #[error(transparent)]
    Session(#[from] SessionError),
    /// The server's code, from which the session has redacted the key.
    #[error("{0}")]
    Rejected(String),
    #[error("publish start timed out")]
    PublishTimeout,
    #[error("the server stopped reading")]
    Stalled,
}

/// How an attempt ended.
enum End {
    Cancelled,
    /// The hub went idle or started a new generation, or the stream turned out
    /// to be one the destination refuses.
    StreamOver,
    Failed {
        fault: Fault,
        /// Counts towards `max_publish_failures`.
        is_publish_failure: bool,
    },
}

/// What ends a connection from within: `None` if there is no more to send.
type Stop = Option<Fault>;

/// The session, shared between a connection's reader and writer.
struct Link {
    live: Mutex<Live>,
    /// The reader may have queued output.
    wake: Notify,
}

struct Live {
    session: ClientSession,
    /// When the publish started. Stays set after a rejection.
    started: Option<Instant>,
    video: RateMeter,
    audio: RateMeter,
}

impl Live {
    /// Must only be called while the session is publishing.
    fn send(&mut self, frame: MediaFrame) {
        let MediaFrame {
            timestamp, payload, ..
        } = frame;
        #[cfg(test)]
        assert_ne!(payload, super::PANIC_FRAME);
        match frame.kind {
            FrameKind::Audio => self.session.send_audio(timestamp, payload),
            FrameKind::Video => self.session.send_video(timestamp, payload),
            FrameKind::Data => self.session.send_data(timestamp, payload),
        }
    }

    fn measure(&mut self, frame: &MediaFrame) {
        if frame.is_sequence_header {
            return;
        }
        let (now, len) = (std::time::Instant::now(), frame.payload.len());
        match frame.kind {
            FrameKind::Video => self.video.add(now, len),
            FrameKind::Audio => self.audio.add(now, len),
            FrameKind::Data => {}
        }
    }
}

struct RtmpOutput {
    name: String,
    target: RtmpTarget,
    key: Secret,
    rules: CodecRules,
    /// Set for RTMPS.
    tls: Option<TlsConnector>,
    stall_limit: Duration,
    max_publish_failures: u32,
    hub: SharedHub,
    hub_rx: watch::Receiver<HubState>,
    queue: Arc<SharedQueue>,
    status: StatusBoard,
    backoff: Backoff,
    /// Since the last publish which lasted for `STABLE_PUBLISH`.
    publish_failures: u32,
    /// The last attempt failed.
    retrying: bool,
    /// Outlives a panic, as do the totals in the queue.
    bytes_sent: Arc<AtomicU64>,
}

impl RtmpOutput {
    async fn run(mut self, cancel: CancellationToken) {
        loop {
            let stream = tokio::select! {
                biased;
                () = cancel.cancelled() => None,
                stream = self.next_stream() => stream,
            };
            let Some((generation, info)) = stream else {
                break;
            };
            if let Verdict::Refused(reason) = self.judge(&info) {
                tracing::warn!(destination = %self.name, %reason, "output refused");
                self.retrying = false;
                self.show_offline(DestState::Refused, None);
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => break,
                    () = stream_over(self.hub_rx.clone(), generation) => {}
                }
                self.show_offline(DestState::Connecting, None);
                continue;
            }
            self.show_attempt();
            match self.attempt(generation, &info, &cancel).await {
                End::Cancelled => break,
                End::StreamOver => {
                    self.retrying = false;
                    self.show_offline(DestState::Connecting, None);
                }
                End::Failed {
                    fault,
                    is_publish_failure,
                } => {
                    if self.fail(&fault, is_publish_failure) {
                        cancel.cancelled().await;
                        lock(&self.hub).unsubscribe(&self.name);
                        return;
                    }
                    let delay = self.backoff.next();
                    tokio::select! {
                        biased;
                        () = cancel.cancelled() => break,
                        () = stream_over(self.hub_rx.clone(), generation) => {
                            self.retrying = false;
                        }
                        () = sleep(delay) => {}
                    }
                }
            }
        }
        lock(&self.hub).unsubscribe(&self.name);
        self.show_offline(DestState::Idle, None);
    }

    /// Waits for a stream to publish: its generation, and what is known of it.
    /// `None` once the hub is gone.
    async fn next_stream(&mut self) -> Option<(u64, StreamInfo)> {
        loop {
            let phase = {
                let state = self.hub_rx.borrow_and_update();
                if state.phase != Phase::Idle && state.ready {
                    return Some((state.generation, state.info.clone()));
                }
                state.phase
            };
            if phase == Phase::Idle {
                self.retrying = false;
                self.backoff.reset();
                self.show_offline(DestState::Idle, None);
            }
            self.hub_rx.changed().await.ok()?;
        }
    }

    /// Judges the stream, and shows the verdict.
    fn judge(&self, info: &StreamInfo) -> Verdict {
        let verdict = evaluate(info, &self.rules, &self.name);
        self.status.set_verdict(&self.name, verdict.clone(), info);
        verdict
    }

    /// Connects and publishes until something ends it.
    async fn attempt(
        &mut self,
        generation: u64,
        info: &StreamInfo,
        cancel: &CancellationToken,
    ) -> End {
        let socket = tokio::select! {
            biased;
            () = cancel.cancelled() => return End::Cancelled,
            () = self.withdrawn(generation) => return End::StreamOver,
            socket = self.connect() => socket,
        };
        let session = ClientSession::new(ClientConfig {
            app: self.target.app.clone(),
            tc_url: self.target.tc_url.clone(),
            stream_name: self.key.expose().to_owned(),
            fourcc_list: fourcc_list(info),
            chunk_size: OUT_CHUNK_SIZE,
        });
        match socket {
            Ok(Socket::Plain(stream)) => {
                let (reader, writer) = stream.into_split();
                let writer = SocketWriter::new(writer, true);
                self.publish(session, reader, writer, generation, cancel)
                    .await
            }
            Ok(Socket::Tls(stream)) => {
                let (reader, writer) = tokio::io::split(stream);
                let writer = SocketWriter::new(writer, false);
                self.publish(session, reader, writer, generation, cancel)
                    .await
            }
            Err(fault) => End::Failed {
                fault,
                is_publish_failure: false,
            },
        }
    }

    async fn connect(&self) -> Result<Socket, Fault> {
        let RtmpTarget { host, port, .. } = &self.target;
        let connecting = async {
            let addrs = lookup_host((host.as_str(), *port))
                .await
                .map_err(|_| Fault::Lookup)?
                .collect::<Vec<_>>();
            let stream = TcpStream::connect(&addrs[..]).await;
            stream.map_err(|error| Fault::Connect(error.kind()))
        };
        let stream = timeout(CONNECT_TIMEOUT, connecting)
            .await
            .map_err(|_| Fault::ConnectTimeout)??;
        // Frames are written whole, so there is nothing to gain by delaying them.
        stream
            .set_nodelay(true)
            .map_err(|error| Fault::Connect(error.kind()))?;
        let Some(tls) = &self.tls else {
            return Ok(Socket::Plain(stream));
        };
        let host = ServerName::try_from(host.clone())
            .map_err(|_| Fault::Tls("invalid server name".into()))?;
        let stream = timeout(CONNECT_TIMEOUT, tls.connect(host, stream))
            .await
            .map_err(|_| Fault::Tls("handshake timed out".into()))?
            .map_err(|error| Fault::Tls(error.to_string()))?;
        Ok(Socket::Tls(Box::new(stream)))
    }

    async fn publish(
        &mut self,
        session: ClientSession,
        mut reader: impl AsyncRead + Unpin,
        mut writer: SocketWriter<impl AsyncWrite + Unpin>,
        generation: u64,
        cancel: &CancellationToken,
    ) -> End {
        let link = Link {
            live: Mutex::new(Live {
                session,
                started: None,
                video: RateMeter::default(),
                audio: RateMeter::default(),
            }),
            wake: Notify::new(),
        };
        // The reader and the writer run side by side, so a blocked write does not
        // stop the reading.
        let stop: Result<Stop, End> = tokio::select! {
            biased;
            () = cancel.cancelled() => Err(End::Cancelled),
            () = self.withdrawn(generation) => Err(End::StreamOver),
            stop = self.read(&mut reader, &link, generation) => Ok(stop),
            stop = self.write(&mut writer, &link, generation) => Ok(stop),
            () = self.report(&link) => unreachable!("reports until dropped"),
        };
        self.queue.leave(&self.hub);

        let mut live = link.live.into_inner().unwrap_or_else(|e| e.into_inner());
        let was_stable = live
            .started
            .is_some_and(|started| started.elapsed() >= STABLE_PUBLISH);
        if was_stable {
            self.backoff.reset();
            self.publish_failures = 0;
        }
        let end = match stop {
            Ok(Some(fault)) => {
                let is_publish_failure = match fault {
                    Fault::Rejected(_) => true,
                    Fault::Closed | Fault::Lost(_) if live.started.is_some() => !was_stable,
                    _ => live.session.is_handshake_complete() && live.started.is_none(),
                };
                return End::Failed {
                    fault,
                    is_publish_failure,
                };
            }
            Ok(None) => End::StreamOver,
            Err(end) => end,
        };
        live.session.unpublish();
        writer.pending.extend(live.session.drain_output());
        let closing = async {
            writer.finish().await?;
            // Closing with unread input would reset the connection, and the
            // server could lose the unpublish. So wait for it to close.
            let mut buf = [0; 1024];
            while reader.read(&mut buf).await? > 0 {}
            io::Result::Ok(())
        };
        // Best effort: the connection is going away regardless.
        let _ = timeout(CLOSE_TIMEOUT, closing).await;
        end
    }

    /// Feeds the session everything the server sends.
    async fn read(
        &self,
        reader: &mut (impl AsyncRead + Unpin),
        link: &Link,
        generation: u64,
    ) -> Stop {
        let deadline = Instant::now() + PUBLISH_TIMEOUT;
        let mut buf = vec![0; READ_BUFFER];
        loop {
            let started = lock(&link.live).started.is_some();
            let read = if started {
                reader.read(&mut buf).await
            } else {
                match timeout_at(deadline, reader.read(&mut buf)).await {
                    Ok(read) => read,
                    Err(_) => return Some(Fault::PublishTimeout),
                }
            };
            match read {
                Ok(0) => return Some(lost(link, None)),
                Ok(n) => {
                    if let Err(stop) = self.on_input(&buf[..n], link, generation) {
                        return stop;
                    }
                }
                Err(error) => return Some(lost(link, Some(&error))),
            }
            link.wake.notify_one();
        }
    }

    fn on_input(&self, input: &[u8], link: &Link, generation: u64) -> Result<(), Stop> {
        let mut live = lock(&link.live);
        let events = live.session.feed(input).map_err(|e| Some(e.into()))?;
        for event in events {
            match event {
                // The rejection may have been read along with the start.
                ClientEvent::PublishStarted if !live.session.is_publishing() => {}
                ClientEvent::PublishStarted => {
                    live.started = Some(Instant::now());
                    if !self.join_stream(&mut live, generation) {
                        return Err(None);
                    }
                }
                ClientEvent::PublishRejected { code, .. } => {
                    let code = if code.is_empty() {
                        "publish rejected".into()
                    } else {
                        code
                    };
                    return Err(Some(Fault::Rejected(code)));
                }
            }
        }
        Ok(())
    }

    /// Sends the startup burst and has the hub queue what follows it. False if
    /// the stream is over.
    fn join_stream(&self, live: &mut Live, generation: u64) -> bool {
        let burst = {
            // Holding the hub, no frame can fall between the burst and the queue.
            let hub = lock(&self.hub);
            if !self.may_send(&self.hub_rx.borrow(), generation) {
                return false;
            }
            lock(&self.queue.queue).clear();
            self.queue.accepting.store(true, Ordering::Release);
            hub.startup_burst()
        };
        for frame in burst {
            live.send(frame);
        }
        self.status.update(&self.name, |s| {
            s.state = DestState::Publishing;
            s.last_error = None;
        });
        tracing::info!(
            destination = %self.name,
            host = %self.target.host,
            port = self.target.port,
            "publishing"
        );
        true
    }

    /// Writes the session's output and the queued frames.
    async fn write(
        &self,
        writer: &mut SocketWriter<impl AsyncWrite + Unpin>,
        link: &Link,
        generation: u64,
    ) -> Stop {
        loop {
            // Frames stay in the queue until there is room for them on the
            // socket: only there does the drop policy apply to them.
            // Nothing more to write means the stream is over.
            let output = self.next_output(link, generation)?;
            writer.pending.extend(output);
            if writer.pending.is_empty() {
                tokio::select! {
                    () = self.queue.notify.notified() => {}
                    () = link.wake.notified() => {}
                }
                continue;
            }
            while !writer.pending.is_empty() {
                match self.unless_stalled(link, writer.write_some()).await {
                    Ok(n) => self.bytes_sent.fetch_add(n as u64, Ordering::Relaxed),
                    Err(fault) => return Some(fault),
                };
            }
            if let Err(fault) = self.unless_stalled(link, writer.io.flush()).await {
                return Some(fault);
            }
        }
    }

    /// What to write next: the session's output, with at most one queued frame.
    /// `None` if the stream is over.
    fn next_output(&self, link: &Link, generation: u64) -> Option<Vec<Bytes>> {
        let mut live = lock(&link.live);
        if live.session.is_publishing()
            && let Some(frame) = self.pop()
        {
            // Checked after the pop: the hub announces a new generation, or a
            // new codec, before queueing its first frame.
            if !self.may_send(&self.hub_rx.borrow(), generation) {
                return None;
            }
            live.measure(&frame);
            live.send(frame);
        }
        Some(live.session.drain_output())
    }

    /// Runs one socket write. It fails once it has taken `stall_limit` with
    /// frames queued behind it.
    async fn unless_stalled<T>(
        &self,
        link: &Link,
        write: impl Future<Output = io::Result<T>>,
    ) -> Result<T, Fault> {
        let mut write = pin!(write);
        let mut wait = self.stall_limit;
        loop {
            tokio::select! {
                biased;
                result = &mut write => return result.map_err(|e| lost(link, Some(&e))),
                () = sleep(wait) => {
                    if !lock(&self.queue.queue).is_empty() {
                        return Err(Fault::Stalled);
                    }
                    wait = STALL_RECHECK;
                }
            }
        }
    }

    /// Keeps the status up to date while publishing. Never returns.
    async fn report(&self, link: &Link) {
        let mut refresh = interval(REFRESH_INTERVAL);
        refresh.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            refresh.tick().await;
            let (video_kbps, audio_kbps, fps) = {
                let mut live = lock(&link.live);
                if live.started.is_none() {
                    continue;
                }
                let now = std::time::Instant::now();
                (
                    live.video.kbps(now),
                    live.audio.kbps(now),
                    live.video.fps(now),
                )
            };
            let (queue_ms, queue_bytes) = {
                let queue = lock(&self.queue.queue);
                (queue.span_ms(), queue.bytes())
            };
            let info = self.hub_rx.borrow().info.clone();
            self.judge(&info);
            let detected = StreamInfoView::from(&info);
            self.status.update(&self.name, |s| {
                s.video_kbps = video_kbps;
                s.audio_kbps = audio_kbps;
                s.fps = fps;
                s.queue_ms = queue_ms;
                s.queue_bytes = queue_bytes;
                s.dropped_frames = self.queue.dropped.load(Ordering::Relaxed);
                s.bytes_sent = self.bytes_sent.load(Ordering::Relaxed);
                s.detected = Some(detected);
            });
        }
    }

    /// A retry stays `reconnecting` until it publishes.
    fn show_attempt(&self) {
        self.status.update(&self.name, |s| {
            if self.retrying {
                s.state = DestState::Reconnecting;
                s.reconnects += 1;
            } else {
                s.state = DestState::Connecting;
            }
        });
    }

    /// Notes a failed attempt. True if the output has to give up.
    fn fail(&mut self, fault: &Fault, is_publish_failure: bool) -> bool {
        self.retrying = true;
        if is_publish_failure {
            self.publish_failures += 1;
        }
        let gives_up = is_publish_failure && self.publish_failures >= self.max_publish_failures;
        let state = if gives_up {
            DestState::Failed
        } else {
            DestState::Reconnecting
        };
        self.show_offline(state, Some(fault.to_string()));
        tracing::warn!(
            destination = %self.name,
            host = %self.target.host,
            port = self.target.port,
            error = %fault,
            gives_up,
            "output failed"
        );
        gives_up
    }

    /// Reports a state without a connection. Keeps the last error unless given
    /// a new one.
    fn show_offline(&self, state: DestState, error: Option<String>) {
        self.status.update(&self.name, |s| {
            s.go_offline(state);
            s.dropped_frames = self.queue.dropped.load(Ordering::Relaxed);
            s.bytes_sent = self.bytes_sent.load(Ordering::Relaxed);
            // There is no stream to have a verdict on.
            if matches!(state, DestState::Idle | DestState::Connecting) {
                s.verdict = None;
            }
            if error.is_some() {
                s.last_error = error;
            }
        });
    }

    fn pop(&self) -> Option<MediaFrame> {
        lock(&self.queue.queue).pop()
    }

    /// Whether the stream of this generation is still one to send. A codec can
    /// show up late, and be one the destination refuses.
    fn may_send(&self, state: &HubState, generation: u64) -> bool {
        is_current(state, generation)
            && !matches!(
                evaluate(&state.info, &self.rules, &self.name),
                Verdict::Refused(_)
            )
    }

    /// Returns once nothing more may be sent, or the hub is gone.
    async fn withdrawn(&self, generation: u64) {
        let mut hub_rx = self.hub_rx.clone();
        let _ = hub_rx.wait_for(|s| !self.may_send(s, generation)).await;
    }
}

fn is_current(state: &HubState, generation: u64) -> bool {
    state.phase != Phase::Idle && state.generation == generation
}

/// Returns when the hub goes idle, starts a new generation or is gone.
async fn stream_over(mut hub_rx: watch::Receiver<HubState>, generation: u64) {
    let _ = hub_rx.wait_for(|s| !is_current(s, generation)).await;
}

/// The fault for a connection which has ended, with an error or without.
fn lost(link: &Link, error: Option<&io::Error>) -> Fault {
    let live = lock(&link.live);
    if live.session.is_handshake_complete() && live.started.is_none() {
        return Fault::ClosedBeforeStart;
    }
    error.map_or(Fault::Closed, |error| Fault::Lost(error.kind()))
}

/// Announced only for Enhanced RTMP video, as some servers reject it.
fn fourcc_list(info: &StreamInfo) -> Option<Vec<String>> {
    if !info.ex_video {
        return None;
    }
    let fourcc = match info.video? {
        VideoCodec::H264 => "avc1",
        VideoCodec::Hevc => "hvc1",
        VideoCodec::Av1 => "av01",
        VideoCodec::Other(_) => return None,
    };
    Some(vec![fourcc.into()])
}

enum Socket {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

/// Keeps what is still to be written outside of any future, so that a write
/// can be abandoned and the connection still be ended in good order.
struct SocketWriter<W> {
    io: W,
    vectored: bool,
    pending: VecDeque<Bytes>,
}

impl<W: AsyncWrite + Unpin> SocketWriter<W> {
    fn new(io: W, vectored: bool) -> SocketWriter<W> {
        SocketWriter {
            io,
            vectored,
            pending: VecDeque::new(),
        }
    }

    /// Makes one write and returns its length. If dropped, nothing was written.
    async fn write_some(&mut self) -> io::Result<usize> {
        self.pending.retain(|segment| !segment.is_empty());
        let Some(first) = self.pending.front() else {
            return Ok(0);
        };
        let written = if self.vectored {
            let slices: Vec<IoSlice> = self
                .pending
                .iter()
                .take(MAX_SLICES)
                .map(|segment| IoSlice::new(segment))
                .collect();
            self.io.write_vectored(&slices).await?
        } else {
            self.io.write(first).await?
        };
        if written == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        let mut left = written;
        while let Some(segment) = self.pending.front_mut()
            && left > 0
        {
            let n = left.min(segment.len());
            segment.advance(n);
            left -= n;
            if segment.is_empty() {
                self.pending.pop_front();
            }
        }
        Ok(written)
    }

    /// Writes all that is pending and closes the sending side.
    async fn finish(&mut self) -> io::Result<()> {
        while !self.pending.is_empty() {
            self.write_some().await?;
        }
        self.io.shutdown().await
    }
}

#[cfg(test)]
mod tests {
    use rcgen::{CertifiedKey, generate_simple_self_signed};
    use rtmp_core::session::{ServerEvent, ServerSession};
    use rustls::pki_types::PrivateKeyDer;
    use rustls::{RootCertStore, ServerConfig};
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;
    use tokio_rustls::TlsAcceptor;

    use super::*;
    use crate::config::Config;
    use crate::hub::Hub;

    #[test]
    fn fourcc_list_only_for_enhanced_video() {
        let list = |video, ex_video| {
            fourcc_list(&StreamInfo {
                video,
                ex_video,
                ..StreamInfo::default()
            })
        };
        for (codec, fourcc) in [
            (VideoCodec::H264, "avc1"),
            (VideoCodec::Hevc, "hvc1"),
            (VideoCodec::Av1, "av01"),
        ] {
            assert_eq!(list(Some(codec), true), Some(vec![fourcc.to_owned()]));
            assert_eq!(list(Some(codec), false), None);
        }
        assert_eq!(list(None, true), None);
    }

    /// Takes a few bytes at a time, across segments.
    struct Dribble(Vec<u8>);

    impl AsyncWrite for Dribble {
        fn poll_write(
            mut self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<io::Result<usize>> {
            let n = buf.len().min(3);
            self.0.extend(&buf[..n]);
            std::task::Poll::Ready(Ok(n))
        }

        fn poll_write_vectored(
            mut self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            bufs: &[IoSlice<'_>],
        ) -> std::task::Poll<io::Result<usize>> {
            let all = bufs.iter().flat_map(|b| b.iter().copied());
            let before = self.0.len();
            self.0.extend(all.take(7));
            std::task::Poll::Ready(Ok(self.0.len() - before))
        }

        fn is_write_vectored(&self) -> bool {
            true
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn partial_writes_lose_nothing() {
        for vectored in [true, false] {
            let mut writer = SocketWriter::new(Dribble(Vec::new()), vectored);
            let segments = ["ab", "", "cdefghijk", "l", "mnopqrstuvw", ""];
            writer.pending.extend(segments.map(Bytes::from));
            writer.finish().await.unwrap();
            assert_eq!(writer.io.0, b"abcdefghijklmnopqrstuvw");
        }
    }

    /// An RTMPS server for `localhost` with a certificate of its own.
    struct TlsSink {
        url: String,
        roots: RootCertStore,
        events: mpsc::UnboundedReceiver<ServerEvent>,
    }

    async fn tls_sink() -> TlsSink {
        let CertifiedKey { cert, signing_key } =
            generate_simple_self_signed(["localhost".to_owned()]).unwrap();
        let mut roots = RootCertStore::empty();
        roots.add(cert.der().clone()).unwrap();
        let provider = tls::provider();
        let key = PrivateKeyDer::try_from(signing_key.serialize_der()).unwrap();
        let config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert.der().clone()], key)
            .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (tx, events) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                // Fails if the client does not trust the certificate.
                let Ok(mut stream) = acceptor.accept(stream).await else {
                    continue;
                };
                let mut session = ServerSession::new(4096);
                let mut buf = vec![0; 4096];
                while let Ok(n) = stream.read(&mut buf).await
                    && n > 0
                {
                    for event in session.feed(&buf[..n]).unwrap() {
                        if matches!(event, ServerEvent::PublishRequested { .. }) {
                            session.accept_publish();
                        }
                        let _ = tx.send(event);
                    }
                    for chunk in session.drain_output() {
                        let _ = stream.write_all(&chunk).await;
                    }
                    let _ = stream.flush().await;
                }
            }
        });
        TlsSink {
            url: format!("rtmps://localhost:{port}/live"),
            roots,
            events,
        }
    }

    struct Setup {
        hub: SharedHub,
        status: StatusBoard,
        task: OutputTask,
    }

    /// An output to `url`, with a stream of one 50 KB keyframe under way.
    fn publish_to(url: &str, connector: impl FnOnce() -> TlsConnector) -> Setup {
        let toml = format!(
            "[ingest]\nkey_env = \"K\"\n[[destination]]\nname = \"test\"\n\
             preset = \"custom\"\nurl = \"{url}\"\nkey_env = \"K\"\nmax_publish_failures = 1\n"
        );
        let config = Config::from_toml_str(&toml, &|_| Some("test-key".into())).unwrap();
        let (hub, hub_rx) = Hub::new(1 << 20);
        let hub = Arc::new(Mutex::new(hub));
        let status = StatusBoard::new(&config.destinations);
        let dest = &config.destinations[0];
        let task = spawn_with(dest, Arc::clone(&hub), hub_rx, status.clone(), connector);
        {
            let mut hub = lock(&hub);
            hub.publish_start();
            hub.on_video(0, Bytes::from_static(&[0x17, 0, 0, 0, 0, 1]))
                .unwrap();
            hub.on_audio(0, Bytes::from_static(&[0xaf, 0, 0x12, 0x10]));
            let mut keyframe = vec![7; 50_000];
            keyframe[..2].copy_from_slice(&[0x17, 1]);
            hub.on_video(0, keyframe.into()).unwrap();
        }
        Setup { hub, status, task }
    }

    #[tokio::test]
    async fn publishes_over_tls() {
        let mut sink = tls_sink().await;
        let roots = sink.roots.clone();
        let output = publish_to(&sink.url, || tls::connector_trusting(roots));
        let mut next = async || {
            let next = timeout(Duration::from_secs(5), sink.events.recv());
            next.await.expect("the sink receives more").unwrap()
        };
        assert!(matches!(
            next().await,
            ServerEvent::PublishRequested { app, stream_key }
                if app == "live" && stream_key == "test-key"
        ));
        let mut lengths = Vec::new();
        for _ in 0..3 {
            match next().await {
                ServerEvent::Video { payload, .. } | ServerEvent::Audio { payload, .. } => {
                    lengths.push(payload.len());
                }
                other => panic!("unexpected {other:?}"),
            }
        }
        assert_eq!(lengths, [6, 4, 50_000]);
        // A live frame must not wait in a buffer for the next one.
        lock(&output.hub).on_audio(20, Bytes::from_static(&[0xaf, 1, 9]));
        assert!(matches!(
            next().await,
            ServerEvent::Audio { timestamp: 20, .. }
        ));
        output.task.stop().await;
        assert!(matches!(next().await, ServerEvent::Unpublished));
    }

    #[tokio::test]
    async fn untrusted_certificate_is_retried_and_never_fails() {
        let sink = tls_sink().await;
        let output = publish_to(&sink.url, tls::connector);
        let wait = async {
            loop {
                let dest = output.status.report().destinations.remove(0);
                if dest.reconnects > 0 {
                    return dest;
                }
                sleep(Duration::from_millis(10)).await;
            }
        };
        let dest = timeout(Duration::from_secs(5), wait).await.unwrap();
        assert_eq!(dest.state, DestState::Reconnecting);
        let error = dest.last_error.unwrap();
        assert!(error.starts_with("TLS failed: "), "{error}");
        assert!(error.contains("certificate"), "{error}");
        output.task.stop().await;
    }
}
