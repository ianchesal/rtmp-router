//! What the hub knows about the stream being ingested.

use rtmp_core::{AudioCodec, VideoCodec};

#[derive(Clone, Debug, Default, PartialEq)]
pub struct StreamInfo {
    pub video: Option<VideoCodec>,
    pub audio: Option<AudioCodec>,
    /// The video uses the Enhanced RTMP header.
    pub ex_video: bool,
    pub framerate: Option<f64>,
    /// `onMetaData.videodatarate`.
    pub video_kbps: Option<f64>,
    /// `onMetaData.audiodatarate`.
    pub audio_kbps: Option<f64>,
    /// Observed gap between the last two keyframes.
    pub keyint_s: Option<f64>,
}
