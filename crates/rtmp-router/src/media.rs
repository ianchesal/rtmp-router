//! Media frames as the router passes them from the ingest to the outputs.

use bytes::Bytes;

#[derive(Clone, Debug)]
pub enum FrameKind {
    Audio,
    Video,
    Data,
}

#[derive(Clone, Debug)]
pub struct MediaFrame {
    pub kind: FrameKind,
    /// Media time in milliseconds. May wrap or step backwards.
    pub timestamp: u32,
    pub is_keyframe: bool,
    pub is_sequence_header: bool,
    pub payload: Bytes,
}
