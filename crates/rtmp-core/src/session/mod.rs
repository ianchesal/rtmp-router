//! Sans-IO RTMP sessions: feed them socket bytes, write back what they queue.

pub mod client;
pub mod server;

pub use client::{ClientConfig, ClientEvent, ClientSession};
pub use server::{ServerEvent, ServerSession};

use bytes::Bytes;

use crate::amf0::Amf0Value;
use crate::chunk::{ChunkDecoder, ChunkEncoder, ChunkError};
use crate::handshake::HandshakeError;
use crate::message::{Message, MessageError, UserControl};

/// Window we advertise, and assume for the peer until it names its own.
const WINDOW: u32 = 2_500_000;
const LIMIT_HARD: u8 = 0;
const LIMIT_SOFT: u8 = 1;
const LIMIT_DYNAMIC: u8 = 2;

/// Fatal to the connection.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SessionError {
    #[error("handshake failed: {0}")]
    Handshake(#[from] HandshakeError),
    #[error("chunk stream error: {0}")]
    Chunk(#[from] ChunkError),
    #[error("bad message: {0}")]
    Message(#[from] MessageError),
    /// Must never carry command arguments: they can hold the stream key.
    #[error("protocol error: {0}")]
    Protocol(String),
}

/// The chunk stream half of a session, the same for both roles.
struct Link {
    decoder: ChunkDecoder,
    encoder: ChunkEncoder,
    output: Vec<Bytes>,
    peer_window: u32,
    /// `bytes_received` as of the last Ack.
    acked: u64,
    /// Effective output bandwidth from the peer's Set Peer Bandwidth, and whether
    /// the last applied limit was Hard (so Dynamic updates still take effect).
    out_bandwidth: Option<(u32, bool)>,
}

impl Link {
    fn new() -> Self {
        Self {
            decoder: ChunkDecoder::new(),
            encoder: ChunkEncoder::new(),
            output: Vec::new(),
            peer_window: WINDOW,
            acked: 0,
            out_bandwidth: None,
        }
    }

    fn send(&mut self, msg: Message) {
        self.output.extend(self.encoder.encode(&msg.into_raw()));
    }

    /// Announces the new size to the peer and uses it from then on.
    fn set_out_chunk_size(&mut self, n: u32) {
        self.send(Message::SetChunkSize(n));
        self.encoder.set_chunk_size(n);
    }

    /// The next buffered message for the session to act on. Protocol control
    /// and pings are dealt with here.
    fn next_message(&mut self) -> Result<Option<Message>, SessionError> {
        while let Some(raw) = self.decoder.next_message()? {
            match Message::decode(raw)? {
                Message::SetChunkSize(n) => self.decoder.set_chunk_size(n),
                Message::Abort(csid) => self.decoder.abort(csid),
                Message::WindowAckSize(n) => self.peer_window = n,
                Message::SetPeerBandwidth(size, limit) => self.set_peer_bandwidth(size, limit),
                Message::UserControl(UserControl::PingRequest(n)) => {
                    self.send(Message::UserControl(UserControl::PingResponse(n)));
                }
                msg => return Ok(Some(msg)),
            }
        }
        Ok(None)
    }

    /// Applies Set Peer Bandwidth (RTMP 1.0 §5.4.5) and replies with Window Ack
    /// Size when the effective limit changes.
    fn set_peer_bandwidth(&mut self, size: u32, limit_type: u8) {
        let next = match (limit_type, self.out_bandwidth) {
            (LIMIT_HARD, _) => (size, true),
            (LIMIT_SOFT, Some((current, _))) => (current.min(size), false),
            (LIMIT_SOFT, None) => (size, false),
            (LIMIT_DYNAMIC, None | Some((_, true))) => (size, true),
            _ => return,
        };
        if self.out_bandwidth.map(|(w, _)| w) != Some(next.0) {
            self.send(Message::WindowAckSize(next.0));
        }
        self.out_bandwidth = Some(next);
    }

    /// Sends an Ack if the peer's window has been received since the last one.
    fn acknowledge(&mut self) {
        let received = self.decoder.bytes_received();
        if self.peer_window > 0 && received - self.acked >= u64::from(self.peer_window) {
            self.acked = received;
            // The sequence number wraps at 32 bits.
            self.send(Message::Ack(received as u32));
        }
    }
}

fn protocol(reason: &str) -> SessionError {
    SessionError::Protocol(reason.into())
}

fn string(s: &str) -> Amf0Value {
    Amf0Value::String(s.into())
}

fn object(props: Vec<(&str, Amf0Value)>) -> Amf0Value {
    Amf0Value::Object(props.into_iter().map(|(k, v)| (k.into(), v)).collect())
}
