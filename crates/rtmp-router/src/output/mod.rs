//! Tasks which each take the hub's stream to one destination.

mod null;

pub use null::spawn_null;

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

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
