//! The Prometheus metrics, mirrored from what the status board is told.
//!
//! The only label values are destination names and states.

use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

use prometheus_client::encoding::text;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::registry::Registry;

use crate::status::{DestState, DestStatus, IngestState, IngestStatus};

const INGEST_STATES: [(IngestState, &str); 3] = [
    (IngestState::Idle, "idle"),
    (IngestState::Live, "live"),
    (IngestState::Grace, "grace"),
];

const DEST_STATES: [(DestState, &str); 7] = [
    (DestState::Idle, "idle"),
    (DestState::Connecting, "connecting"),
    (DestState::Publishing, "publishing"),
    (DestState::Reconnecting, "reconnecting"),
    (DestState::Disabled, "disabled"),
    (DestState::Refused, "refused"),
    (DestState::Failed, "failed"),
];

type Labels = Vec<(&'static str, String)>;

fn destination(name: &str) -> Labels {
    vec![("destination", name.to_owned())]
}

fn destination_state(name: &str, state: &str) -> Labels {
    vec![
        ("destination", name.to_owned()),
        ("state", state.to_owned()),
    ]
}

#[derive(Default)]
pub(crate) struct Metrics {
    registry: Registry,
    ingest_state: Family<Labels, Gauge>,
    ingest_bytes: Counter,
    bytes: Family<Labels, Counter>,
    dropped_frames: Family<Labels, Counter>,
    reconnects: Family<Labels, Counter>,
    queue_ms: Family<Labels, Gauge>,
    state: Family<Labels, Gauge>,
}

impl Metrics {
    pub(crate) fn new() -> Metrics {
        let mut metrics = Metrics::default();
        // The encoder appends `_total` to the names of counters.
        let registry = &mut metrics.registry;
        registry.register(
            "rtmp_router_ingest_state",
            "1 for the current state of the ingest",
            metrics.ingest_state.clone(),
        );
        registry.register(
            "rtmp_router_ingest_bytes",
            "Audio and video bytes received from publishers",
            metrics.ingest_bytes.clone(),
        );
        registry.register(
            "rtmp_router_output_bytes",
            "Bytes sent to the destination",
            metrics.bytes.clone(),
        );
        registry.register(
            "rtmp_router_output_dropped_frames",
            "Frames dropped because the destination fell behind",
            metrics.dropped_frames.clone(),
        );
        registry.register(
            "rtmp_router_output_reconnects",
            "Attempts to reconnect to the destination",
            metrics.reconnects.clone(),
        );
        registry.register(
            "rtmp_router_output_queue_ms",
            "Milliseconds of stream waiting to be sent",
            metrics.queue_ms.clone(),
        );
        registry.register(
            "rtmp_router_output_state",
            "1 for the current state of the destination",
            metrics.state.clone(),
        );
        metrics
    }

    pub(crate) fn record_ingest(&self, ingest: &IngestStatus) {
        for (state, name) in INGEST_STATES {
            self.ingest_state
                .get_or_create(&vec![("state", name.to_owned())])
                .set(i64::from(ingest.state == state));
        }
    }

    pub(crate) fn record_ingest_bytes(&self, bytes: usize) {
        self.ingest_bytes.inc_by(bytes as u64);
    }

    /// The counters take the status's totals, which start over when an output
    /// is replaced. Prometheus reads that as a counter reset.
    pub(crate) fn record_destination(&self, dest: &DestStatus) {
        let labels = destination(&dest.name);
        let store = |family: &Family<Labels, Counter>, total: u64| {
            let counter = family.get_or_create(&labels);
            AtomicU64::store(counter.inner(), total, Ordering::Relaxed);
        };
        store(&self.bytes, dest.bytes_sent);
        store(&self.dropped_frames, dest.dropped_frames);
        store(&self.reconnects, dest.reconnects);
        let queue_ms = self.queue_ms.get_or_create(&labels);
        AtomicI64::store(queue_ms.inner(), dest.queue_ms.into(), Ordering::Relaxed);
        for (state, name) in DEST_STATES {
            self.state
                .get_or_create(&destination_state(&dest.name, name))
                .set(i64::from(dest.state == state));
        }
    }

    /// Drops every destination's series.
    pub(crate) fn clear_destinations(&self) {
        for family in [&self.bytes, &self.dropped_frames, &self.reconnects] {
            family.clear();
        }
        self.queue_ms.clear();
        self.state.clear();
    }

    /// In the OpenMetrics text format.
    pub(crate) fn encode(&self) -> String {
        let mut text = String::new();
        text::encode(&mut text, &self.registry).expect("writing to a String cannot fail");
        text
    }
}
