//! Sans-IO RTMP sessions: feed them socket bytes, write back what they queue.

pub mod server;

pub use server::{ServerEvent, ServerSession};

use crate::chunk::ChunkError;
use crate::handshake::HandshakeError;
use crate::message::MessageError;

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
