//! Tasks which each take the hub's stream to one destination.

mod null;
mod rtmp;

pub use null::spawn_null;
pub use rtmp::spawn_rtmp;

use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::config::{Destination, DestinationKind};
use crate::hub::{HubState, SharedHub};
use crate::status::StatusBoard;

/// Starts the output for a destination, whether or not it is enabled.
pub fn spawn(
    dest: &Destination,
    hub: SharedHub,
    hub_rx: watch::Receiver<HubState>,
    status: StatusBoard,
) -> OutputTask {
    match dest.kind {
        DestinationKind::Null { .. } => spawn_null(dest, hub, hub_rx, status),
        DestinationKind::Rtmp { .. } => spawn_rtmp(dest, hub, hub_rx, status),
    }
}

/// A running output.
pub struct OutputTask {
    pub name: String,
    cancel: CancellationToken,
    join: JoinHandle<()>,
}

impl OutputTask {
    /// Ends the output and waits until it has cleaned up.
    pub async fn stop(self) {
        self.cancel.cancel();
        if let Err(error) = self.join.await {
            tracing::error!(destination = %self.name, %error, "output task failed");
        }
    }
}
