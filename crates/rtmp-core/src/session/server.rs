//! The publisher-facing side of an RTMP connection: OBS connects and publishes.

use std::fmt;

use bytes::Bytes;

use super::{Link, SessionError, WINDOW, object, protocol, string};
use crate::amf0::{self, Amf0Value};
use crate::chunk::MAX_MESSAGE_LEN;
use crate::handshake::ServerHandshake;
use crate::message::{Command, Message, UserControl};

const LIMIT_DYNAMIC: u8 = 2;
/// The only message stream handed out by `createStream`.
const STREAM_ID: u32 = 1;
/// Longest message to accept until a publish is, by when the peer has sent only
/// commands.
const MAX_LEN_BEFORE_PUBLISH: u32 = 64 * 1024;

#[derive(Clone, PartialEq)]
pub enum ServerEvent {
    /// Answer with [`ServerSession::accept_publish`] or
    /// [`ServerSession::reject_publish`].
    PublishRequested {
        app: String,
        stream_key: String,
    },
    /// The `onMetaData` arguments.
    Metadata {
        values: Vec<Amf0Value>,
    },
    Audio {
        timestamp: u32,
        payload: Bytes,
    },
    Video {
        timestamp: u32,
        payload: Bytes,
    },
    Unpublished,
}

/// Written by hand so that the stream key cannot reach a log line.
impl fmt::Debug for ServerEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PublishRequested { app, .. } => f
                .debug_struct("PublishRequested")
                .field("app", app)
                .field("stream_key", &format_args!("[redacted]"))
                .finish(),
            Self::Metadata { values } => {
                f.debug_struct("Metadata").field("values", values).finish()
            }
            Self::Audio { timestamp, payload } => f
                .debug_struct("Audio")
                .field("timestamp", timestamp)
                .field("len", &payload.len())
                .finish(),
            Self::Video { timestamp, payload } => f
                .debug_struct("Video")
                .field("timestamp", timestamp)
                .field("len", &payload.len())
                .finish(),
            Self::Unpublished => f.write_str("Unpublished"),
        }
    }
}

enum State {
    Handshake(ServerHandshake),
    Connected,
    /// `publish` was received and awaits the caller's decision.
    PublishPending {
        stream_id: u32,
    },
    Publishing,
}

/// Feed it what the socket reads, then write out [`drain_output`](Self::drain_output).
pub struct ServerSession {
    state: State,
    link: Link,
    out_chunk_size: u32,
    /// Set by `connect`.
    app: Option<String>,
    #[cfg(test)]
    connect_object: Option<Amf0Value>,
}

impl ServerSession {
    pub fn new(out_chunk_size: u32) -> Self {
        let mut link = Link::new();
        link.decoder.set_max_message_len(MAX_LEN_BEFORE_PUBLISH);
        Self {
            state: State::Handshake(ServerHandshake::new()),
            link,
            out_chunk_size,
            app: None,
            #[cfg(test)]
            connect_object: None,
        }
    }

    /// Consumes bytes from the peer. An error is fatal to the connection.
    ///
    /// Returns early after [`ServerEvent::PublishRequested`], so that media read
    /// along with the request is not dropped for want of an answer. The rest is
    /// handled by the next call, which may pass no input.
    pub fn feed(&mut self, input: &[u8]) -> Result<Vec<ServerEvent>, SessionError> {
        if let State::Handshake(handshake) = &mut self.state {
            let step = handshake.feed(input)?;
            if !step.send.is_empty() {
                self.link.output.push(step.send.into());
            }
            if step.done {
                self.state = State::Connected;
                self.link.decoder.push(&step.leftover);
            }
        } else {
            self.link.decoder.push(input);
        }

        let mut events = Vec::new();
        while let Some(msg) = self.link.next_message()? {
            self.handle(msg, &mut events)?;
            if matches!(events.last(), Some(ServerEvent::PublishRequested { .. })) {
                break;
            }
        }
        self.link.acknowledge();
        Ok(events)
    }

    /// Takes the bytes to write to the peer, in order.
    pub fn drain_output(&mut self) -> Vec<Bytes> {
        std::mem::take(&mut self.link.output)
    }

    /// The command object of the peer's `connect`.
    #[cfg(test)]
    pub(crate) fn last_connect_object(&self) -> Option<&Amf0Value> {
        self.connect_object.as_ref()
    }

    /// Does nothing unless a publish request is pending.
    pub fn accept_publish(&mut self) {
        let State::PublishPending { stream_id } = self.state else {
            return;
        };
        self.state = State::Publishing;
        self.link.decoder.set_max_message_len(MAX_MESSAGE_LEN);
        self.link
            .send(Message::UserControl(UserControl::StreamBegin(stream_id)));
        self.send_status(stream_id, "status", "NetStream.Publish.Start", "publishing");
    }

    /// Does nothing unless a publish request is pending.
    pub fn reject_publish(&mut self, code: &str, description: &str) {
        let State::PublishPending { stream_id } = self.state else {
            return;
        };
        self.state = State::Connected;
        self.send_status(stream_id, "error", code, description);
    }

    fn handle(&mut self, msg: Message, events: &mut Vec<ServerEvent>) -> Result<(), SessionError> {
        let publishing = matches!(self.state, State::Publishing);
        match msg {
            Message::Command { stream_id, cmd } => self.command(stream_id, cmd, events)?,
            // Metadata the peer sent in a form we cannot read is not worth
            // dropping the stream over. Decoded only for a publisher, as it can
            // take up many times its size.
            Message::Data { payload, .. } if publishing => {
                if let Ok(values) = amf0::decode_all(&payload) {
                    events.extend(metadata(values));
                }
            }
            Message::Audio {
                timestamp, payload, ..
            } if publishing => events.push(ServerEvent::Audio { timestamp, payload }),
            Message::Video {
                timestamp, payload, ..
            } if publishing => events.push(ServerEvent::Video { timestamp, payload }),
            _ => {}
        }
        Ok(())
    }

    /// Errors here must not include the command's arguments.
    fn command(
        &mut self,
        stream_id: u32,
        cmd: Command,
        events: &mut Vec<ServerEvent>,
    ) -> Result<(), SessionError> {
        let tid = cmd.transaction_id;
        match cmd.name.as_str() {
            "connect" => self.connect(&cmd)?,
            "releaseStream" | "FCPublish" => {
                self.send_result("_result", tid, Amf0Value::Null, vec![]);
            }
            "createStream" => {
                let id = Amf0Value::Number(STREAM_ID.into());
                self.send_result("_result", tid, Amf0Value::Null, vec![id]);
            }
            "publish" => {
                let Some(app) = &self.app else {
                    return Err(protocol("publish before connect"));
                };
                let Some(name) = cmd.args.first().and_then(Amf0Value::as_str) else {
                    return Err(protocol("publish without a stream name"));
                };
                if matches!(self.state, State::Connected) {
                    let stream_key = name.split_once('?').map_or(name, |(key, _)| key);
                    events.push(ServerEvent::PublishRequested {
                        app: app.clone(),
                        stream_key: stream_key.to_owned(),
                    });
                    self.state = State::PublishPending { stream_id };
                }
            }
            "FCUnpublish" | "deleteStream" => {
                if matches!(self.state, State::PublishPending { .. } | State::Publishing) {
                    self.state = State::Connected;
                    events.push(ServerEvent::Unpublished);
                }
            }
            _ if tid != 0.0 => {
                let info = info("error", "NetConnection.Call.Failed", "unknown command");
                self.send_result("_error", tid, Amf0Value::Null, vec![info]);
            }
            _ => {}
        }
        Ok(())
    }

    fn connect(&mut self, cmd: &Command) -> Result<(), SessionError> {
        let Some(app) = cmd.command_object.get("app").and_then(Amf0Value::as_str) else {
            return Err(protocol("connect without an app"));
        };
        self.app = Some(app.trim_end_matches('/').to_owned());

        self.link.send(Message::WindowAckSize(WINDOW));
        self.link
            .send(Message::SetPeerBandwidth(WINDOW, LIMIT_DYNAMIC));
        self.link.set_out_chunk_size(self.out_chunk_size);
        #[cfg(test)]
        {
            self.connect_object = Some(cmd.command_object.clone());
        }

        let properties = object(vec![
            ("fmsVer", string("FMS/3,0,1,123")),
            ("capabilities", Amf0Value::Number(31.0)),
        ]);
        let mut info = info(
            "status",
            "NetConnection.Connect.Success",
            "connection succeeded",
        );
        if let Amf0Value::Object(props) = &mut info {
            props.push(("objectEncoding".into(), Amf0Value::Number(0.0)));
        }
        self.send_result("_result", cmd.transaction_id, properties, vec![info]);
        Ok(())
    }

    fn send_result(&mut self, name: &str, tid: f64, object: Amf0Value, args: Vec<Amf0Value>) {
        self.link.send(Message::Command {
            stream_id: 0,
            cmd: Command {
                name: name.into(),
                transaction_id: tid,
                command_object: object,
                args,
            },
        });
    }

    fn send_status(&mut self, stream_id: u32, level: &str, code: &str, description: &str) {
        self.link.send(Message::Command {
            stream_id,
            cmd: Command {
                name: "onStatus".into(),
                transaction_id: 0.0,
                command_object: Amf0Value::Null,
                args: vec![info(level, code, description)],
            },
        });
    }
}

/// Recognizes `onMetaData`, with or without `@setDataFrame` in front.
fn metadata(values: Vec<Amf0Value>) -> Option<ServerEvent> {
    let mut values = values.into_iter().peekable();
    values.next_if(|v| v.as_str() == Some("@setDataFrame"));
    values.next_if(|v| v.as_str() == Some("onMetaData"))?;
    Some(ServerEvent::Metadata {
        values: values.collect(),
    })
}

/// The information object of `onStatus`, `_result` and `_error`.
fn info(level: &str, code: &str, description: &str) -> Amf0Value {
    object(vec![
        ("level", string(level)),
        ("code", string(code)),
        ("description", string(description)),
    ])
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::amf0::{self, Amf0Value};
    use crate::chunk::{ChunkDecoder, ChunkEncoder, ChunkError};
    use crate::handshake::ClientHandshake;
    use crate::message::{Command, Message, UserControl};
    use crate::session::SessionError;

    fn command(name: &str, tid: f64, object: Amf0Value, args: Vec<Amf0Value>) -> Message {
        Message::Command {
            stream_id: 0,
            cmd: Command {
                name: name.into(),
                transaction_id: tid,
                command_object: object,
                args,
            },
        }
    }

    fn connect(app: &str) -> Message {
        let object = Amf0Value::Object(vec![("app".into(), string(app))]);
        command("connect", 1.0, object, vec![])
    }

    fn publish(key: &str) -> Message {
        command(
            "publish",
            5.0,
            Amf0Value::Null,
            vec![string(key), string("live")],
        )
    }

    fn data(values: &[Amf0Value]) -> Message {
        Message::Data {
            stream_id: 1,
            timestamp: 0,
            payload: amf0::encode(values),
        }
    }

    fn video(timestamp: u32, len: usize) -> Message {
        Message::Video {
            stream_id: 1,
            timestamp,
            payload: Bytes::from(vec![0x17; len]),
        }
    }

    fn audio(timestamp: u32) -> Message {
        Message::Audio {
            stream_id: 1,
            timestamp,
            payload: Bytes::from_static(&[0xaf, 1, 2]),
        }
    }

    /// A scripted publisher talking to a session.
    struct Client {
        session: ServerSession,
        encoder: ChunkEncoder,
        decoder: ChunkDecoder,
    }

    impl Client {
        /// A client whose handshake is complete.
        fn new() -> Self {
            let mut session = ServerSession::new(4096);
            let (mut handshake, c0c1) = ClientHandshake::start();
            assert!(session.feed(&c0c1).unwrap().is_empty());
            let step = handshake.feed(&session.drain_output().concat()).unwrap();
            assert!(step.done);
            assert!(session.feed(&step.send).unwrap().is_empty());
            Self {
                session,
                encoder: ChunkEncoder::new(),
                decoder: ChunkDecoder::new(),
            }
        }

        /// A client that has sent connect and createStream, with replies discarded.
        fn connected() -> Self {
            let mut client = Self::new();
            client.send(connect("live"));
            client.send(command("createStream", 2.0, Amf0Value::Null, vec![]));
            client.received();
            client
        }

        fn publishing() -> Self {
            let mut client = Self::connected();
            client.send(publish("abc"));
            client.session.accept_publish();
            client.received();
            client
        }

        fn wire(&mut self, msg: Message) -> Vec<u8> {
            self.encoder.encode(&msg.into_raw()).concat()
        }

        fn send(&mut self, msg: Message) -> Vec<ServerEvent> {
            let wire = self.wire(msg);
            self.session.feed(&wire).unwrap()
        }

        /// Decodes everything the session has queued.
        fn received(&mut self) -> Vec<Message> {
            self.decoder.push(&self.session.drain_output().concat());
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
    }

    fn commands(messages: &[Message]) -> Vec<&Command> {
        messages
            .iter()
            .filter_map(|m| match m {
                Message::Command { cmd, .. } => Some(cmd),
                _ => None,
            })
            .collect()
    }

    /// The `code` of every onStatus, `_result` or `_error` information object.
    fn codes(messages: &[Message]) -> Vec<&str> {
        commands(messages)
            .iter()
            .filter_map(|c| c.args.first()?.get("code")?.as_str())
            .collect()
    }

    #[test]
    fn full_obs_publish_sequence() {
        let mut client = Client::new();

        assert!(client.send(connect("live")).is_empty());
        let replies = client.received();
        assert_eq!(
            replies[..3],
            [
                Message::WindowAckSize(2_500_000),
                Message::SetPeerBandwidth(2_500_000, 2),
                Message::SetChunkSize(4096),
            ]
        );
        assert_eq!(commands(&replies)[0].name, "_result");
        assert_eq!(commands(&replies)[0].transaction_id, 1.0);
        assert_eq!(codes(&replies), ["NetConnection.Connect.Success"]);

        for (name, tid) in [("releaseStream", 2.0), ("FCPublish", 3.0)] {
            let msg = command(name, tid, Amf0Value::Null, vec![string("abc")]);
            assert!(client.send(msg).is_empty());
            let replies = client.received();
            assert_eq!(commands(&replies)[0].name, "_result");
            assert_eq!(commands(&replies)[0].transaction_id, tid);
        }

        client.send(command("createStream", 4.0, Amf0Value::Null, vec![]));
        let replies = client.received();
        assert_eq!(commands(&replies)[0].name, "_result");
        assert_eq!(commands(&replies)[0].args, [Amf0Value::Number(1.0)]);

        let mut msg = publish("abc");
        if let Message::Command { stream_id, .. } = &mut msg {
            *stream_id = 1;
        }
        assert_eq!(
            client.send(msg),
            [ServerEvent::PublishRequested {
                app: "live".into(),
                stream_key: "abc".into(),
            }]
        );
        assert!(client.received().is_empty());

        client.session.accept_publish();
        let replies = client.received();
        assert_eq!(
            replies[0],
            Message::UserControl(UserControl::StreamBegin(1))
        );
        assert!(matches!(replies[1], Message::Command { stream_id: 1, .. }));
        assert_eq!(commands(&replies)[0].name, "onStatus");
        assert_eq!(codes(&replies), ["NetStream.Publish.Start"]);

        assert_eq!(
            client.send(audio(10)),
            [ServerEvent::Audio {
                timestamp: 10,
                payload: Bytes::from_static(&[0xaf, 1, 2]),
            }]
        );
        assert_eq!(
            client.send(video(20, 3)),
            [ServerEvent::Video {
                timestamp: 20,
                payload: Bytes::from_static(&[0x17; 3]),
            }]
        );
    }

    #[test]
    fn handshake_leftover_is_decoded() {
        let mut session = ServerSession::new(4096);
        let (mut handshake, c0c1) = ClientHandshake::start();
        session.feed(&c0c1).unwrap();
        let mut wire = handshake
            .feed(&session.drain_output().concat())
            .unwrap()
            .send;
        wire.extend(
            ChunkEncoder::new()
                .encode(&connect("live").into_raw())
                .concat(),
        );
        session.feed(&wire).unwrap();
        assert!(!session.drain_output().is_empty());
    }

    #[test]
    fn connect_app_trailing_slash_normalized() {
        let mut client = Client::new();
        client.send(connect("live/"));
        let events = client.send(publish("abc"));
        assert_eq!(
            events,
            [ServerEvent::PublishRequested {
                app: "live".into(),
                stream_key: "abc".into(),
            }]
        );
    }

    #[test]
    fn stream_key_query_stripped() {
        let events = Client::connected().send(publish("abc?foo=1"));
        assert_eq!(
            events,
            [ServerEvent::PublishRequested {
                app: "live".into(),
                stream_key: "abc".into(),
            }]
        );
    }

    #[test]
    fn publish_before_connect_is_an_error_without_the_key() {
        let mut client = Client::new();
        let wire = client.wire(publish("s3cret"));
        let err = client.session.feed(&wire).unwrap_err();
        assert!(matches!(err, SessionError::Protocol(_)));
        assert!(!format!("{err} {err:?}").contains("s3cret"));
    }

    #[test]
    fn event_debug_redacts_stream_key() {
        let events = Client::connected().send(publish("s3cret"));
        let debug = format!("{events:?}");
        assert!(debug.contains("[redacted]"));
        assert!(!debug.contains("s3cret"));
    }

    fn metadata_from(values: &[Amf0Value]) {
        let framerate = Amf0Value::EcmaArray(vec![("framerate".into(), Amf0Value::Number(30.0))]);
        let mut sent = values.to_vec();
        sent.push(framerate.clone());
        assert_eq!(
            Client::publishing().send(data(&sent)),
            [ServerEvent::Metadata {
                values: vec![framerate]
            }]
        );
    }

    #[test]
    fn set_data_frame_metadata() {
        metadata_from(&[string("@setDataFrame"), string("onMetaData")]);
    }

    #[test]
    fn bare_onmetadata_also_accepted() {
        metadata_from(&[string("onMetaData")]);
    }

    #[test]
    fn other_data_messages_ignored() {
        let mut client = Client::publishing();
        assert!(client.send(data(&[string("onTextData")])).is_empty());
        let garbage = Message::Data {
            stream_id: 1,
            timestamp: 0,
            payload: Bytes::from_static(&[0xff]),
        };
        assert!(client.send(garbage).is_empty());
    }

    #[test]
    fn data_before_accept_ignored() {
        let mut client = Client::connected();
        let metadata = [string("onMetaData"), Amf0Value::Object(vec![])];
        assert!(client.send(data(&metadata)).is_empty());
        client.send(publish("abc"));
        assert!(client.send(data(&metadata)).is_empty());
        client.session.accept_publish();
        assert_eq!(client.send(data(&metadata)).len(), 1);
    }

    #[test]
    fn long_messages_need_an_accepted_publish() {
        let mut client = Client::connected();
        assert!(client.send(video(0, 64 * 1024)).is_empty());
        let wire = client.wire(video(0, 64 * 1024 + 1));
        assert_eq!(
            client.session.feed(&wire).unwrap_err(),
            SessionError::Chunk(ChunkError::MessageTooLarge(64 * 1024 + 1))
        );
        let mut client = Client::publishing();
        assert_eq!(client.send(video(0, 10 << 20)).len(), 1);
    }

    #[test]
    fn ping_answered() {
        let mut client = Client::connected();
        client.send(Message::UserControl(UserControl::PingRequest(7)));
        assert_eq!(
            client.received(),
            [Message::UserControl(UserControl::PingResponse(7))]
        );
    }

    #[test]
    fn ack_sent_after_window() {
        let mut client = Client::publishing();
        client.send(Message::WindowAckSize(1000));
        client.received();

        client.send(video(0, 1500));
        let replies = client.received();
        let [Message::Ack(first)] = replies[..] else {
            panic!("expected one Ack, got {replies:?}");
        };
        assert!(first > 1500, "Ack carries the total received");

        client.send(audio(1));
        assert!(client.received().is_empty(), "window not crossed again");
        client.send(video(2, 1500));
        assert!(matches!(client.received()[..], [Message::Ack(n)] if n > first + 1500));
    }

    #[test]
    fn client_set_chunk_size_honored() {
        let mut client = Client::publishing();
        client.send(Message::SetChunkSize(8192));
        client.encoder.set_chunk_size(8192);
        let events = client.send(video(5, 20_000));
        assert_eq!(
            events,
            [ServerEvent::Video {
                timestamp: 5,
                payload: Bytes::from(vec![0x17; 20_000]),
            }]
        );
    }

    #[test]
    fn invalid_chunk_size_is_an_error() {
        let mut client = Client::connected();
        let wire = client.wire(Message::SetChunkSize(0));
        assert_eq!(
            client.session.feed(&wire).unwrap_err(),
            SessionError::Chunk(ChunkError::InvalidChunkSize(0))
        );
    }

    #[test]
    fn abort_discards_partial_message() {
        let mut client = Client::publishing();
        let segments = ChunkEncoder::new().encode(&video(0, 300).into_raw());
        // The first chunk (header and payload), then the other two after Abort.
        let (first, rest) = segments.split_at(2);
        assert!(client.session.feed(&first.concat()).unwrap().is_empty());
        client.send(Message::Abort(6));
        // Without the abort these would complete the message.
        assert!(client.session.feed(&rest.concat()).unwrap().is_empty());
    }

    #[test]
    fn reject_publish_sends_badname() {
        let mut client = Client::connected();
        client.send(publish("abc"));
        client
            .session
            .reject_publish("NetStream.Publish.BadName", "bad stream key");
        let replies = client.received();
        assert_eq!(commands(&replies)[0].name, "onStatus");
        assert_eq!(codes(&replies), ["NetStream.Publish.BadName"]);
        let info = &commands(&replies)[0].args[0];
        assert_eq!(info.get("level").unwrap().as_str(), Some("error"));
        assert_eq!(
            info.get("description").unwrap().as_str(),
            Some("bad stream key")
        );

        client.session.accept_publish();
        assert!(client.received().is_empty(), "nothing left to accept");
        assert!(client.send(video(0, 3)).is_empty());
    }

    #[test]
    fn media_before_accept_ignored() {
        let mut client = Client::connected();
        client.send(publish("abc"));
        assert!(client.send(video(0, 3)).is_empty());
        assert!(client.send(audio(0)).is_empty());
    }

    #[test]
    fn media_read_with_the_publish_waits_for_the_answer() {
        let mut client = Client::connected();
        let mut wire = client.wire(publish("abc"));
        wire.extend(client.wire(video(0, 3)));
        assert!(matches!(
            client.session.feed(&wire).unwrap()[..],
            [ServerEvent::PublishRequested { .. }]
        ));
        client.session.accept_publish();
        assert_eq!(
            client.session.feed(&[]).unwrap(),
            [ServerEvent::Video {
                timestamp: 0,
                payload: Bytes::from_static(&[0x17; 3]),
            }]
        );
    }

    #[test]
    fn unpublish_reported_once() {
        for name in ["FCUnpublish", "deleteStream"] {
            let mut client = Client::publishing();
            let msg = command(name, 6.0, Amf0Value::Null, vec![string("abc")]);
            assert_eq!(client.send(msg), [ServerEvent::Unpublished]);
            let msg = command("deleteStream", 7.0, Amf0Value::Null, vec![]);
            assert!(client.send(msg).is_empty());
            assert!(client.send(video(0, 3)).is_empty());
            assert!(client.received().is_empty());
        }
    }

    #[test]
    fn unknown_command_gets_error_and_session_continues() {
        let mut client = Client::connected();
        client.send(command("_checkbw", 9.0, Amf0Value::Null, vec![]));
        let replies = client.received();
        assert_eq!(commands(&replies)[0].name, "_error");
        assert_eq!(commands(&replies)[0].transaction_id, 9.0);

        client.send(command("whatever", 0.0, Amf0Value::Null, vec![]));
        assert!(client.received().is_empty());

        assert_eq!(client.send(publish("abc")).len(), 1);
    }
}
