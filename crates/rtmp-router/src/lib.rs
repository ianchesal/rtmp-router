//! The RTMP fan-out router: configuration, presets, secrets, the ingest server, the
//! per-route hub, outputs and the status API.
#![forbid(unsafe_code)]

pub mod api;
pub mod app;
mod backoff;
pub mod config;
pub mod hub;
pub mod ingest;
pub mod media;
mod metrics;
pub mod output;
pub mod presets;
pub mod queue;
pub mod reload;
pub mod secret;
pub mod status;
pub mod stream_info;
mod tls;
pub mod verdict;
