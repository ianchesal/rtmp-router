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
}

impl Link {
    fn new() -> Self {
        Self {
            decoder: ChunkDecoder::new(),
            encoder: ChunkEncoder::new(),
            output: Vec::new(),
            peer_window: WINDOW,
            acked: 0,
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
                Message::UserControl(UserControl::PingRequest(n)) => {
                    self.send(Message::UserControl(UserControl::PingResponse(n)));
                }
                msg => return Ok(Some(msg)),
            }
        }
        Ok(None)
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
