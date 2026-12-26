//! Sans-IO RTMP protocol building blocks.
#![forbid(unsafe_code)]

pub mod amf0;
pub mod chunk;
pub mod flv;
pub mod handshake;
pub mod message;
pub mod url;

pub use flv::{AudioCodec, VideoCodec};
