//! The RTMP fan-out router: configuration, presets, secrets, the per-route hub and
//! output queueing.
#![forbid(unsafe_code)]

pub mod config;
pub mod hub;
pub mod media;
pub mod presets;
pub mod queue;
pub mod secret;
pub mod stream_info;
