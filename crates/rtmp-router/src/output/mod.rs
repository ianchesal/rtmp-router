//! Tasks which each take the hub's stream to one destination.

mod null;
mod rtmp;

pub use null::spawn_null;
pub use rtmp::spawn_rtmp;

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep};
use tokio_util::sync::CancellationToken;

use crate::backoff::Backoff;
use crate::config::{Destination, DestinationKind};
use crate::hub::{HubState, SharedHub, SharedQueue, lock};
use crate::status::{DestState, StatusBoard};

/// An output which ran this long before it panicked starts the backoff over.
const STABLE_RUN: Duration = Duration::from_secs(10);

/// Stands in for a bug: an output panics when it comes to send this audio frame.
#[cfg(test)]
pub(crate) const PANIC_FRAME: &[u8] = b"\xaf\x01panic";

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

/// Keeps an output running: one which panics is started again.
struct Supervisor {
    name: String,
    hub: SharedHub,
    queue: Arc<SharedQueue>,
    status: StatusBoard,
    backoff: Backoff,
}

impl Supervisor {
    fn new(
        dest: &Destination,
        hub: SharedHub,
        queue: Arc<SharedQueue>,
        status: StatusBoard,
    ) -> Supervisor {
        Supervisor {
            name: dest.name.clone(),
            hub,
            queue,
            status,
            backoff: Backoff::new(dest.limits.backoff_initial_ms, dest.limits.backoff_max_ms),
        }
    }

    /// `start` makes the output's future. It is told whether the one before
    /// panicked.
    fn spawn<F>(self, start: impl Fn(CancellationToken, bool) -> F + Send + 'static) -> OutputTask
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let cancel = CancellationToken::new();
        OutputTask {
            name: self.name.clone(),
            cancel: cancel.clone(),
            join: tokio::spawn(self.run(cancel, start)),
        }
    }

    async fn run<F>(
        mut self,
        cancel: CancellationToken,
        start: impl Fn(CancellationToken, bool) -> F + Send + 'static,
    ) where
        F: Future<Output = ()> + Send + 'static,
    {
        let mut after_panic = false;
        loop {
            let started = Instant::now();
            // A task of its own, as that is what contains a panic.
            let ended = tokio::spawn(start(cancel.clone(), after_panic)).await;
            if !ended.is_err_and(|error| error.is_panic()) {
                return;
            }
            // Without the panic's message, which could quote anything.
            tracing::error!(destination = %self.name, "output task panicked");
            self.queue.leave(&self.hub);
            self.show_offline(DestState::Reconnecting, Some("output task panicked"));
            if started.elapsed() >= STABLE_RUN {
                self.backoff.reset();
            }
            let delay = self.backoff.next();
            tokio::select! {
                biased;
                () = cancel.cancelled() => {
                    lock(&self.hub).unsubscribe(&self.name);
                    self.show_offline(DestState::Idle, None);
                    return;
                }
                () = sleep(delay) => after_panic = true,
            }
        }
    }

    /// Keeps the last error unless given a new one.
    fn show_offline(&self, state: DestState, error: Option<&str>) {
        self.status.update(&self.name, |s| {
            s.go_offline(state);
            if let Some(error) = error {
                s.last_error = Some(error.to_owned());
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::Ordering;

    use bytes::Bytes;

    use super::*;
    use crate::config::Config;
    use crate::hub::Hub;
    use crate::queue::QueueLimits;

    #[tokio::test]
    async fn a_panicked_output_queues_nothing_while_it_waits() {
        let toml = "[ingest]\nkey_env = \"K\"\n[[destination]]\nname = \"test\"\n\
                    preset = \"null\"\nbackoff_initial_ms = 3600000\nbackoff_max_ms = 3600000\n";
        let config = Config::from_toml_str(toml, &|_| Some("test-key".into())).unwrap();
        let hub = Arc::new(Mutex::new(Hub::new(1 << 20).0));
        let limits = QueueLimits {
            max_ms: 3000,
            max_bytes: 1 << 20,
        };
        let queue = lock(&hub).subscribe("test", limits);
        queue.accepting.store(true, Ordering::Release);
        lock(&hub).publish_start();
        let sound = || Bytes::from_static(&[0xaf, 1, 0x21]);
        lock(&hub).on_audio(0, sound());
        assert_eq!(lock(&queue.queue).len(), 1);

        let status = StatusBoard::new(&config.destinations);
        let dest = &config.destinations[0];
        let supervisor =
            Supervisor::new(dest, Arc::clone(&hub), Arc::clone(&queue), status.clone());
        let task = supervisor.spawn(|_, _| async { panic!("injected") });
        while status.report().destinations[0].state != DestState::Reconnecting {
            sleep(Duration::from_millis(5)).await;
        }
        assert!(lock(&queue.queue).is_empty());
        lock(&hub).on_audio(20, sound());
        assert!(lock(&queue.queue).is_empty());

        // Stopping it does not wait for the backoff.
        let stopped = tokio::time::timeout(Duration::from_secs(5), task.stop());
        stopped.await.unwrap();
        assert_eq!(status.report().destinations[0].state, DestState::Idle);
    }
}
