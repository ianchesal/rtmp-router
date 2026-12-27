//! The destination-facing side of an RTMP connection: we connect and publish.

use bytes::Bytes;

use super::{Link, SessionError, object, protocol, string};
use crate::amf0::Amf0Value;
use crate::handshake::ClientHandshake;
use crate::message::{Command, Message};

const CONNECT: f64 = 1.0;
const RELEASE_STREAM: f64 = 2.0;
const FC_PUBLISH: f64 = 3.0;
const CREATE_STREAM: f64 = 4.0;
const PUBLISH: f64 = 5.0;
const FC_UNPUBLISH: f64 = 6.0;
const DELETE_STREAM: f64 = 7.0;

/// Deliberately not `Debug`: `stream_name` is the stream key, unless `app` and `tc_url` hold it.
#[derive(Clone)]
pub struct ClientConfig {
    pub app: String,
    pub tc_url: String,
    pub stream_name: String,
    /// Redacted, like `stream_name`, from what the server says.
    pub secrets: Vec<String>,
    /// Enhanced RTMP codecs to announce, such as `hvc1`.
    pub fourcc_list: Option<Vec<String>>,
    pub chunk_size: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientEvent {
    PublishStarted,
    /// The stream key is redacted from both fields.
    PublishRejected {
        code: String,
        description: String,
    },
}

enum State {
    /// The handshake is running, or `connect` is unanswered.
    Connecting,
    /// `createStream` is unanswered.
    CreatingStream,
    /// `publish` is unanswered.
    Requested {
        stream_id: u32,
    },
    Publishing {
        stream_id: u32,
    },
    /// Rejected or unpublished.
    Closed,
}

/// Feed it what the socket reads, then write out [`drain_output`](Self::drain_output).
pub struct ClientSession {
    cfg: ClientConfig,
    /// `None` once complete.
    handshake: Option<ClientHandshake>,
    state: State,
    link: Link,
}

impl ClientSession {
    /// Queues the first bytes of the handshake.
    pub fn new(cfg: ClientConfig) -> Self {
        let (handshake, c0c1) = ClientHandshake::start();
        let mut link = Link::new();
        link.output.push(c0c1.into());
        Self {
            cfg,
            handshake: Some(handshake),
            state: State::Connecting,
            link,
        }
    }

    /// Consumes bytes from the peer. An error is fatal to the connection.
    pub fn feed(&mut self, input: &[u8]) -> Result<Vec<ClientEvent>, SessionError> {
        if let Some(handshake) = &mut self.handshake {
            let step = handshake.feed(input)?;
            if !step.send.is_empty() {
                self.link.output.push(step.send.into());
            }
            if step.done {
                self.handshake = None;
                if !matches!(self.state, State::Closed) {
                    self.connect();
                }
                self.link.decoder.push(&step.leftover);
            }
        } else {
            self.link.decoder.push(input);
        }

        let mut events = Vec::new();
        while let Some(msg) = self.link.next_message()? {
            if let Message::Command { cmd, .. } = msg {
                self.command(cmd, &mut events)?;
            }
        }
        self.link.acknowledge();
        Ok(events)
    }

    /// Takes the bytes to write to the peer, in order.
    pub fn drain_output(&mut self) -> Vec<Bytes> {
        std::mem::take(&mut self.link.output)
    }

    /// The peer has shown that it speaks RTMP.
    pub fn is_handshake_complete(&self) -> bool {
        self.handshake.is_none()
    }

    pub fn is_publishing(&self) -> bool {
        matches!(self.state, State::Publishing { .. })
    }

    /// Queues a data message such as `@setDataFrame`.
    pub fn send_data(&mut self, timestamp: u32, payload: Bytes) {
        self.send_media(|stream_id| Message::Data {
            stream_id,
            timestamp,
            payload,
        });
    }

    pub fn send_audio(&mut self, timestamp: u32, payload: Bytes) {
        self.send_media(|stream_id| Message::Audio {
            stream_id,
            timestamp,
            payload,
        });
    }

    pub fn send_video(&mut self, timestamp: u32, payload: Bytes) {
        self.send_media(|stream_id| Message::Video {
            stream_id,
            timestamp,
            payload,
        });
    }

    /// Ends the publish, or abandons one that has not started yet.
    pub fn unpublish(&mut self) {
        if let State::Requested { stream_id } | State::Publishing { stream_id } = self.state {
            let name = string(&self.cfg.stream_name);
            self.command_out(0, "FCUnpublish", FC_UNPUBLISH, vec![name]);
            let id = Amf0Value::Number(stream_id.into());
            self.command_out(0, "deleteStream", DELETE_STREAM, vec![id]);
        }
        self.state = State::Closed;
    }

    /// Dropped in release builds if nothing is being published.
    fn send_media(&mut self, message: impl FnOnce(u32) -> Message) {
        if let State::Publishing { stream_id } = self.state {
            self.link.send(message(stream_id));
        } else {
            debug_assert!(false, "media sent before PublishStarted");
        }
    }

    fn connect(&mut self) {
        self.link.set_out_chunk_size(self.cfg.chunk_size);
        let mut props = vec![
            ("app", string(&self.cfg.app)),
            ("tcUrl", string(&self.cfg.tc_url)),
            ("type", string("nonprivate")),
            ("flashVer", string("FMLE/3.0")),
        ];
        if let Some(list) = &self.cfg.fourcc_list {
            let list = list.iter().map(|s| string(s)).collect();
            props.push(("fourCcList", Amf0Value::StrictArray(list)));
        }
        self.link
            .send(command(0, "connect", CONNECT, object(props), vec![]));
    }

    /// Errors here must not include the command's arguments.
    fn command(&mut self, cmd: Command, events: &mut Vec<ClientEvent>) -> Result<(), SessionError> {
        if matches!(self.state, State::Closed) {
            return Ok(());
        }
        let tid = cmd.transaction_id;
        match cmd.name.as_str() {
            "_result" if tid == CONNECT && matches!(self.state, State::Connecting) => {
                let name = string(&self.cfg.stream_name);
                self.command_out(0, "releaseStream", RELEASE_STREAM, vec![name.clone()]);
                self.command_out(0, "FCPublish", FC_PUBLISH, vec![name]);
                self.command_out(0, "createStream", CREATE_STREAM, vec![]);
                self.state = State::CreatingStream;
            }
            "_result" if tid == CREATE_STREAM && matches!(self.state, State::CreatingStream) => {
                let Some(id) = cmd.args.first().and_then(Amf0Value::as_f64) else {
                    return Err(protocol("createStream result without a stream id"));
                };
                let stream_id = id as u32;
                let args = vec![string(&self.cfg.stream_name), string("live")];
                self.command_out(stream_id, "publish", PUBLISH, args);
                self.state = State::Requested { stream_id };
            }
            // Servers are free not to know releaseStream and FCPublish.
            "_error" if [CONNECT, CREATE_STREAM, PUBLISH].contains(&tid) => {
                self.reject(&cmd, events);
            }
            "onStatus" => {
                let status = |key| cmd.args.first()?.get(key)?.as_str();
                if status("level") == Some("error") {
                    self.reject(&cmd, events);
                } else if status("code") == Some("NetStream.Publish.Start")
                    && let State::Requested { stream_id } = self.state
                {
                    self.state = State::Publishing { stream_id };
                    events.push(ClientEvent::PublishStarted);
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn reject(&mut self, cmd: &Command, events: &mut Vec<ClientEvent>) {
        self.state = State::Closed;
        events.push(ClientEvent::PublishRejected {
            code: self.server_text(cmd, "code"),
            description: self.server_text(cmd, "description"),
        });
    }

    /// A string from the information object, safe to log: servers may quote
    /// the stream key back.
    fn server_text(&self, cmd: &Command, key: &str) -> String {
        let text = cmd.args.first().and_then(|info| info.get(key)?.as_str());
        let text = text.unwrap_or_default();
        let name = &self.cfg.stream_name;
        // The bare key too, for names that carry a query string.
        let bare = name.split_once('?').map_or(name.as_str(), |(key, _)| key);
        [name.as_str(), bare]
            .into_iter()
            .chain(self.cfg.secrets.iter().map(String::as_str))
            .filter(|secret| !secret.is_empty())
            .fold(text.to_owned(), |text, secret| {
                text.replace(secret, "[redacted]")
            })
    }

    fn command_out(&mut self, stream_id: u32, name: &str, tid: f64, args: Vec<Amf0Value>) {
        self.link
            .send(command(stream_id, name, tid, Amf0Value::Null, args));
    }
}

fn command(
    stream_id: u32,
    name: &str,
    transaction_id: f64,
    command_object: Amf0Value,
    args: Vec<Amf0Value>,
) -> Message {
    Message::Command {
        stream_id,
        cmd: Command {
            name: name.into(),
            transaction_id,
            command_object,
            args,
        },
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use rand::RngExt;

    use super::*;
    use crate::amf0::{self, Amf0Value};
    use crate::chunk::{ChunkDecoder, ChunkEncoder};
    use crate::handshake::ServerHandshake;
    use crate::message::{Command, Message, UserControl};
    use crate::session::{ServerEvent, ServerSession, SessionError, string};

    fn config() -> ClientConfig {
        ClientConfig {
            app: "live".into(),
            tc_url: "rtmp://example.invalid/live".into(),
            stream_name: "s3cret".into(),
            secrets: vec![],
            fourcc_list: None,
            chunk_size: 4096,
        }
    }

    /// A client and a server session piped together in memory.
    struct Pipe {
        client: ClientSession,
        server: ServerSession,
        client_events: Vec<ClientEvent>,
        server_events: Vec<ServerEvent>,
    }

    impl Pipe {
        /// Runs until neither side has anything left to say.
        fn new(cfg: ClientConfig) -> Self {
            let mut pipe = Self {
                client: ClientSession::new(cfg),
                server: ServerSession::new(4096),
                client_events: Vec::new(),
                server_events: Vec::new(),
            };
            pipe.run();
            pipe
        }

        fn run(&mut self) {
            loop {
                let up = self.client.drain_output().concat();
                let events = self.server.feed(&up).unwrap();
                self.server_events.extend(events);
                let down = self.server.drain_output().concat();
                let events = self.client.feed(&down).unwrap();
                self.client_events.extend(events);
                if up.is_empty() && down.is_empty() {
                    break;
                }
            }
        }

        fn publishing() -> Self {
            let mut pipe = Self::new(config());
            pipe.server.accept_publish();
            pipe.run();
            assert!(pipe.client.is_publishing());
            pipe.server_events.clear();
            pipe.client_events.clear();
            pipe
        }
    }

    /// A scripted server, for what `ServerSession` never sends.
    struct Peer {
        client: ClientSession,
        encoder: ChunkEncoder,
        decoder: ChunkDecoder,
    }

    impl Peer {
        /// A peer that has completed the handshake and received `connect`.
        fn new() -> Self {
            let mut client = ClientSession::new(config());
            let mut handshake = ServerHandshake::new();
            let step = handshake.feed(&client.drain_output().concat()).unwrap();
            assert!(client.feed(&step.send).unwrap().is_empty());
            let step = handshake.feed(&client.drain_output().concat()).unwrap();
            assert!(step.done);
            let mut peer = Self {
                client,
                encoder: ChunkEncoder::new(),
                decoder: ChunkDecoder::new(),
            };
            peer.decoder.push(&step.leftover);
            let sent = peer.received();
            assert_eq!(sent[0], Message::SetChunkSize(4096));
            assert_eq!(names(&sent), ["connect"]);
            peer
        }

        fn wire(&mut self, msg: Message) -> Vec<u8> {
            self.encoder.encode(&msg.into_raw()).concat()
        }

        fn send(&mut self, msg: Message) -> Vec<ClientEvent> {
            let wire = self.wire(msg);
            self.client.feed(&wire).unwrap()
        }

        /// Decodes everything the client has queued.
        fn received(&mut self) -> Vec<Message> {
            self.decoder.push(&self.client.drain_output().concat());
            let mut messages = Vec::new();
            while let Some(raw) = self.decoder.next_message().unwrap() {
                let msg = Message::decode(raw).unwrap();
                if let Message::SetChunkSize(n) = msg {
                    self.decoder.set_chunk_size(n);
                }
                messages.push(msg);
            }
            messages
        }

        /// Answers everything up to and including `publish`, on stream 7.
        fn publish_requested(&mut self) {
            assert!(self.send(reply("_result", 1.0, vec![])).is_empty());
            assert_eq!(
                names(&self.received()),
                ["releaseStream", "FCPublish", "createStream"]
            );
            let id = vec![Amf0Value::Number(7.0)];
            assert!(self.send(reply("_result", 4.0, id)).is_empty());
            let sent = self.received();
            assert_eq!(names(&sent), ["publish"]);
            assert!(matches!(sent[0], Message::Command { stream_id: 7, .. }));
        }
    }

    fn reply(name: &str, tid: f64, args: Vec<Amf0Value>) -> Message {
        Message::Command {
            stream_id: 0,
            cmd: Command {
                name: name.into(),
                transaction_id: tid,
                command_object: Amf0Value::Null,
                args,
            },
        }
    }

    fn info(level: &str, code: &str, description: &str) -> Vec<Amf0Value> {
        vec![Amf0Value::Object(vec![
            ("level".into(), string(level)),
            ("code".into(), string(code)),
            ("description".into(), string(description)),
        ])]
    }

    fn names(messages: &[Message]) -> Vec<&str> {
        messages
            .iter()
            .filter_map(|m| match m {
                Message::Command { cmd, .. } => Some(cmd.name.as_str()),
                _ => None,
            })
            .collect()
    }

    fn rejected(code: &str, description: &str) -> ClientEvent {
        ClientEvent::PublishRejected {
            code: code.into(),
            description: description.into(),
        }
    }

    #[test]
    fn publishes_against_server_session() {
        let mut pipe = Pipe::new(config());
        assert_eq!(
            pipe.server_events,
            [ServerEvent::PublishRequested {
                app: "live".into(),
                stream_key: "s3cret".into(),
            }]
        );
        assert!(pipe.client_events.is_empty());
        assert!(!pipe.client.is_publishing());

        pipe.server.accept_publish();
        pipe.run();
        assert_eq!(pipe.client_events, [ClientEvent::PublishStarted]);
        assert!(pipe.client.is_publishing());
    }

    #[test]
    fn handshake_completion_reported() {
        let mut client = ClientSession::new(config());
        let mut handshake = ServerHandshake::new();
        let step = handshake.feed(&client.drain_output().concat()).unwrap();
        let (last, rest) = step.send.split_last().unwrap();
        client.feed(rest).unwrap();
        assert!(!client.is_handshake_complete());
        client.feed(&[*last]).unwrap();
        assert!(client.is_handshake_complete());
    }

    #[test]
    fn media_arrives_byte_identical() {
        let mut pipe = Pipe::publishing();
        let mut rng = rand::rng();
        let mut sent = Vec::new();
        for i in 0..50 {
            let mut payload = vec![0; rng.random_range(1..=30_000)];
            rng.fill(&mut payload[..]);
            let (timestamp, payload) = (i * 33, Bytes::from(payload));
            pipe.client.send_video(timestamp, payload.clone());
            sent.push(ServerEvent::Video { timestamp, payload });
        }
        let audio = Bytes::from_static(&[0xaf, 1, 2]);
        pipe.client.send_audio(9, audio.clone());
        sent.push(ServerEvent::Audio {
            timestamp: 9,
            payload: audio,
        });
        pipe.run();
        assert!(pipe.server_events == sent);
    }

    #[test]
    fn payload_is_queued_without_copying() {
        let mut pipe = Pipe::publishing();
        let payload = Bytes::from(vec![1; 10_000]);
        pipe.client.send_video(0, payload.clone());
        let segments = pipe.client.drain_output();
        assert!(segments.iter().any(|s| s.as_ptr() == payload.as_ptr()));
    }

    #[test]
    fn metadata_arrives() {
        let mut pipe = Pipe::publishing();
        let framerate = Amf0Value::Object(vec![("framerate".into(), Amf0Value::Number(30.0))]);
        let payload = amf0::encode(&[
            string("@setDataFrame"),
            string("onMetaData"),
            framerate.clone(),
        ]);
        pipe.client.send_data(0, payload);
        pipe.run();
        assert_eq!(
            pipe.server_events,
            [ServerEvent::Metadata {
                values: vec![framerate]
            }]
        );
    }

    #[test]
    fn rejected_publish_reported() {
        let mut pipe = Pipe::new(config());
        pipe.server
            .reject_publish("NetStream.Publish.BadName", "bad key");
        pipe.run();
        assert_eq!(
            pipe.client_events,
            [rejected("NetStream.Publish.BadName", "bad key")]
        );
        assert!(!pipe.client.is_publishing());
    }

    #[test]
    fn fourcc_list_sent_when_configured() {
        let pipe = Pipe::new(ClientConfig {
            fourcc_list: Some(vec!["hvc1".into()]),
            ..config()
        });
        let connect = pipe.server.last_connect_object().unwrap();
        assert_eq!(
            connect.get("fourCcList"),
            Some(&Amf0Value::StrictArray(vec![string("hvc1")]))
        );
    }

    #[test]
    fn fourcc_list_absent_by_default() {
        let pipe = Pipe::new(config());
        let connect = pipe.server.last_connect_object().unwrap();
        assert_eq!(connect.get("fourCcList"), None);
        for (key, value) in [
            ("app", "live"),
            ("tcUrl", "rtmp://example.invalid/live"),
            ("type", "nonprivate"),
            ("flashVer", "FMLE/3.0"),
        ] {
            assert_eq!(connect.get(key), Some(&string(value)), "{key}");
        }
    }

    #[test]
    fn server_ping_answered() {
        let mut peer = Peer::new();
        peer.send(Message::UserControl(UserControl::PingRequest(7)));
        assert_eq!(
            peer.received(),
            [Message::UserControl(UserControl::PingResponse(7))]
        );
    }

    #[test]
    fn peer_chunk_size_and_window_honored() {
        let mut peer = Peer::new();
        peer.send(Message::WindowAckSize(100));
        peer.received();
        peer.send(Message::SetChunkSize(8192));
        peer.encoder.set_chunk_size(8192);
        let long = "x".repeat(5000);
        let status = info("error", "Some.Code", &long);
        assert_eq!(
            peer.send(reply("onStatus", 0.0, status)),
            [rejected("Some.Code", &long)]
        );
        assert!(matches!(peer.received()[..], [Message::Ack(n)] if n > 5000));
    }

    #[test]
    fn set_peer_bandwidth_replies_with_window_ack_size() {
        let mut peer = Peer::new();
        // Initial Dynamic limit acts as Hard and sends WindowAckSize.
        peer.send(Message::SetPeerBandwidth(2_500_000, 2));
        assert_eq!(peer.received(), [Message::WindowAckSize(2_500_000)]);

        // Same value again produces no redundant reply.
        peer.send(Message::SetPeerBandwidth(2_500_000, 2));
        assert!(peer.received().is_empty());

        // Soft lowers the limit and sends WindowAckSize.
        peer.send(Message::SetPeerBandwidth(1_000_000, 1));
        assert_eq!(peer.received(), [Message::WindowAckSize(1_000_000)]);

        // Soft cannot raise the limit.
        peer.send(Message::SetPeerBandwidth(2_000_000, 1));
        assert!(peer.received().is_empty());

        // Dynamic after Soft is ignored.
        peer.send(Message::SetPeerBandwidth(2_000_000, 2));
        assert!(peer.received().is_empty());

        // Hard overrides regardless of prior limit.
        peer.send(Message::SetPeerBandwidth(3_000_000, 0));
        assert_eq!(peer.received(), [Message::WindowAckSize(3_000_000)]);
    }

    #[test]
    fn publish_start_uses_the_created_stream() {
        let mut peer = Peer::new();
        peer.publish_requested();
        let status = info("status", "NetStream.Publish.Start", "publishing");
        assert_eq!(
            peer.send(reply("onStatus", 0.0, status)),
            [ClientEvent::PublishStarted]
        );
        peer.client.send_audio(0, Bytes::from_static(&[0xaf]));
        assert!(matches!(
            peer.received()[..],
            [Message::Audio { stream_id: 7, .. }]
        ));
    }

    #[test]
    fn error_reply_rejects_once() {
        for tid in [1.0, 4.0, 5.0] {
            let mut peer = Peer::new();
            if tid > 1.0 {
                peer.send(reply("_result", 1.0, vec![]));
            }
            if tid > 4.0 {
                let id = vec![Amf0Value::Number(1.0)];
                peer.send(reply("_result", 4.0, id));
            }
            let args = info("error", "NetConnection.Connect.Rejected", "no");
            assert_eq!(
                peer.send(reply("_error", tid, args.clone())),
                [rejected("NetConnection.Connect.Rejected", "no")]
            );
            assert!(peer.send(reply("_error", tid, args)).is_empty());
        }
    }

    #[test]
    fn errors_for_optional_commands_ignored() {
        let mut peer = Peer::new();
        peer.send(reply("_result", 1.0, vec![]));
        for tid in [2.0, 3.0] {
            let args = info("error", "NetConnection.Call.Failed", "unknown");
            assert!(peer.send(reply("_error", tid, args)).is_empty());
        }
        let id = vec![Amf0Value::Number(1.0)];
        peer.send(reply("_result", 4.0, id));
        assert_eq!(names(&peer.received()).last(), Some(&"publish"));
    }

    #[test]
    fn rejection_never_echoes_the_stream_key() {
        let mut peer = Peer::new();
        peer.publish_requested();
        let status = info("error", "bad.s3cret", "key s3cret is unknown");
        let events = peer.send(reply("onStatus", 0.0, status));
        assert_eq!(
            events,
            [rejected("bad.[redacted]", "key [redacted] is unknown")]
        );
    }

    #[test]
    fn create_stream_without_an_id_is_an_error() {
        let mut peer = Peer::new();
        peer.send(reply("_result", 1.0, vec![]));
        let wire = peer.wire(reply("_result", 4.0, vec![]));
        let err = peer.client.feed(&wire).unwrap_err();
        assert!(matches!(err, SessionError::Protocol(_)));
    }

    #[test]
    fn unpublish_sends_fcunpublish_and_delete_stream() {
        let mut peer = Peer::new();
        peer.publish_requested();
        let status = info("status", "NetStream.Publish.Start", "publishing");
        peer.send(reply("onStatus", 0.0, status));
        peer.client.unpublish();
        assert!(!peer.client.is_publishing());
        let sent = peer.received();
        assert_eq!(names(&sent), ["FCUnpublish", "deleteStream"]);
        peer.client.unpublish();
        assert!(peer.received().is_empty());
    }

    #[test]
    fn unpublish_is_seen_by_server_session() {
        let mut pipe = Pipe::publishing();
        pipe.client.unpublish();
        pipe.run();
        assert_eq!(pipe.server_events, [ServerEvent::Unpublished]);
    }

    #[test]
    fn unpublish_before_publish_stops_the_sequence() {
        let mut peer = Peer::new();
        peer.client.unpublish();
        assert!(peer.send(reply("_result", 1.0, vec![])).is_empty());
        assert!(peer.received().is_empty());
    }

    #[test]
    fn unpublish_during_handshake_is_harmless() {
        let mut client = ClientSession::new(config());
        let mut handshake = ServerHandshake::new();
        let step = handshake.feed(&client.drain_output().concat()).unwrap();
        client.unpublish();
        assert!(client.feed(&step.send).unwrap().is_empty());
        let step = handshake.feed(&client.drain_output().concat()).unwrap();
        assert!(step.done);
        assert!(step.leftover.is_empty(), "nothing to publish");
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "before PublishStarted")]
    fn send_before_publish_panics() {
        ClientSession::new(config()).send_video(0, Bytes::new());
    }

    #[test]
    fn secrets_in_the_url_are_redacted_from_rejections() {
        let client = ClientSession::new(ClientConfig {
            stream_name: String::new(),
            secrets: vec!["p&ss".into(), "p%26ss".into()],
            ..config()
        });
        let info = [(
            "description",
            string("bad app live?pass=p%26ss (password p&ss)"),
        )];
        let status = Command {
            name: "onStatus".into(),
            transaction_id: 0.0,
            command_object: Amf0Value::Null,
            args: vec![object(info.into())],
        };
        assert_eq!(
            client.server_text(&status, "description"),
            "bad app live?pass=[redacted] (password [redacted])"
        );
    }
}
