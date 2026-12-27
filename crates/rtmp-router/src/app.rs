//! Puts the router together: ingest, hub, outputs and API.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::api;
use crate::config::{Config, Destination};
use crate::hub::{Hub, HubState, SharedHub};
use crate::ingest::{Ingest, IngestLimits};
use crate::output::{self, OutputTask};
use crate::reload::{self, ReloadPlan};
use crate::status::{DestState, StatusBoard};

/// How long shutdown waits for connections to finish.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Default)]
pub struct StartOptions {
    pub config_path: Option<PathBuf>,
    pub capture_dir: Option<PathBuf>,
}

/// A running router.
pub struct RouterHandle {
    pub ingest_addr: SocketAddr,
    pub api_addr: SocketAddr,
    cancel: CancellationToken,
    tasks: TaskTracker,
    control: Arc<Control>,
}

impl RouterHandle {
    pub async fn shutdown(self) {
        self.cancel.cancel();
        self.control.close().await;
        self.tasks.close();
        if tokio::time::timeout(SHUTDOWN_TIMEOUT, self.tasks.wait())
            .await
            .is_err()
        {
            tracing::warn!("some connections did not finish in time");
        }
    }
}

/// Binds the listeners and starts everything in the background.
pub async fn start(cfg: Config, opts: StartOptions) -> anyhow::Result<RouterHandle> {
    if let Some(dir) = &opts.capture_dir {
        std::fs::create_dir_all(dir).context("cannot create the capture directory")?;
        tracing::warn!("capturing ingest connections: the files will contain the stream key");
    }
    let (ingest_listener, ingest_addr) = bind(cfg.ingest.listen, "ingest").await?;
    let (api_listener, api_addr) = bind(cfg.api.listen, "API").await?;

    let (hub, hub_rx) = Hub::new(cfg.gop_cache_max_bytes);
    let hub = Arc::new(Mutex::new(hub));
    let status = StatusBoard::new(&cfg.destinations);
    let cancel = CancellationToken::new();
    let tasks = TaskTracker::new();

    let control = Arc::new(Control {
        hub: Arc::clone(&hub),
        hub_rx,
        status: status.clone(),
        config_path: opts.config_path,
        state: tokio::sync::Mutex::new(State {
            config: cfg.clone(),
            overrides: HashMap::new(),
            outputs: Vec::new(),
            closed: false,
        }),
    });
    control
        .apply(&mut *control.state.lock().await, &HashSet::new())
        .await;

    let ingest = Arc::new(Ingest {
        cfg: cfg.ingest,
        limits: IngestLimits::default(),
        hub,
        status: status.clone(),
        capture_dir: opts.capture_dir,
        cancel: cancel.clone(),
        tasks: tasks.clone(),
        publishes: AtomicU64::new(0),
        live: Mutex::default(),
    });
    tasks.spawn(ingest.serve(ingest_listener));

    let stopped = cancel.clone().cancelled_owned();
    let router = api::router(Arc::clone(&control));
    tasks.spawn(async move {
        let server = axum::serve(api_listener, router);
        if let Err(error) = server.with_graceful_shutdown(stopped).await {
            tracing::error!(%error, "API server failed");
        }
    });

    tracing::info!(%ingest_addr, %api_addr, "router started");
    Ok(RouterHandle {
        ingest_addr,
        api_addr,
        cancel,
        tasks,
        control,
    })
}

/// What the API can change while the router runs.
pub(crate) struct Control {
    pub(crate) status: StatusBoard,
    hub: SharedHub,
    hub_rx: watch::Receiver<HubState>,
    config_path: Option<PathBuf>,
    /// Held for the whole of a change, so that changes happen one at a time.
    state: tokio::sync::Mutex<State>,
}

struct State {
    /// As started, with the destinations of the last reload.
    config: Config,
    /// Runtime toggles: they replace `enabled` of the destination named.
    overrides: HashMap<String, bool>,
    outputs: Vec<OutputTask>,
    /// The router is shutting down, so nothing more may start.
    closed: bool,
}

impl State {
    /// The destinations with the runtime toggles applied.
    fn destinations(&self) -> Vec<Destination> {
        let mut destinations = self.config.destinations.clone();
        for dest in &mut destinations {
            if let Some(&enabled) = self.overrides.get(&dest.name) {
                dest.enabled = enabled;
            }
        }
        destinations
    }
}

impl Control {
    /// Enables or disables a destination until the router stops or a reload
    /// changes `enabled` in the file. False if there is none called `name`.
    ///
    /// Must not be dropped part way, or outputs are left stopped.
    pub(crate) async fn set_enabled(&self, name: &str, enabled: bool) -> bool {
        let mut state = self.state.lock().await;
        if !state.config.destinations.iter().any(|d| d.name == name) {
            return false;
        }
        state.overrides.insert(name.to_owned(), enabled);
        let current = self.status.report().destinations;
        let current = current.iter().find(|d| d.name == name).map(|d| d.state);
        // A failed output only starts again when replaced.
        let restart = match current {
            Some(DestState::Failed) => true,
            Some(current) => (current == DestState::Disabled) == enabled,
            None => true,
        };
        let restart = restart.then(|| name.to_owned()).into_iter().collect();
        self.apply(&mut state, &restart).await;
        true
    }

    /// Rereads the config file and applies what changed in its destinations.
    /// On an error nothing changes.
    ///
    /// Must not be dropped part way, or outputs are left stopped.
    pub(crate) async fn reload(&self) -> Result<ReloadPlan, String> {
        let mut state = self.state.lock().await;
        let path = self
            .config_path
            .as_ref()
            .ok_or("no config file to reload")?;
        let new = Config::load(path).map_err(|error| error.to_string())?;

        let mut plan = reload::diff(&state.config.destinations, &new.destinations);
        plan.restart_required = reload::restart_required(&state.config, &new);
        let current = self.status.report().destinations;
        plan.retry_failed(|name| {
            current
                .iter()
                .any(|d| d.name == name && d.state == DestState::Failed)
        });
        // What is running now, toggles included.
        let before = state.destinations();
        for name in plan.enabled_changed.iter().chain(&plan.removed) {
            state.overrides.remove(name);
        }
        state.config.destinations = new.destinations;

        let mut restart: HashSet<String> =
            plan.changed.iter().chain(&plan.retried).cloned().collect();
        for dest in state.destinations() {
            if before
                .iter()
                .any(|d| d.name == dest.name && d.enabled != dest.enabled)
            {
                restart.insert(dest.name);
            }
        }
        self.apply(&mut state, &restart).await;
        tracing::info!(?plan, "config reloaded");
        Ok(plan)
    }

    /// Makes the outputs and the status match the config, replacing those named
    /// in `restart`.
    async fn apply(&self, state: &mut State, restart: &HashSet<String>) {
        if state.closed {
            return;
        }
        let destinations = state.destinations();
        let (keep, stop): (Vec<_>, Vec<_>) = std::mem::take(&mut state.outputs)
            .into_iter()
            .partition(|output| {
                !restart.contains(&output.name)
                    && destinations
                        .iter()
                        .any(|d| d.enabled && d.name == output.name)
            });
        state.outputs = keep;
        // Each is gone before the status is reset and its successor subscribes.
        for output in stop {
            output.stop().await;
        }
        self.status.set_destinations(&destinations, restart);
        for dest in destinations.iter().filter(|d| d.enabled) {
            if state.outputs.iter().all(|o| o.name != dest.name) {
                let hub = Arc::clone(&self.hub);
                let output = output::spawn(dest, hub, self.hub_rx.clone(), self.status.clone());
                state.outputs.push(output);
            }
        }
    }

    /// Stops every output, for good.
    async fn close(&self) {
        let mut state = self.state.lock().await;
        state.closed = true;
        for output in std::mem::take(&mut state.outputs) {
            output.stop().await;
        }
    }
}

async fn bind(addr: SocketAddr, what: &str) -> anyhow::Result<(TcpListener, SocketAddr)> {
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("cannot listen on {addr} for the {what}"))?;
    let addr = listener.local_addr()?;
    Ok((listener, addr))
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::hub::lock;
    use crate::output::PANIC_FRAME;
    use crate::status::DestStatus;

    /// A router with one destination, `test`. Its hub is fed directly.
    async fn start_with(destination: &str) -> RouterHandle {
        let toml = format!(
            "[ingest]\nlisten = \"127.0.0.1:0\"\nkey_env = \"K\"\nidle_timeout_ms = 60000\n\
             [api]\nlisten = \"127.0.0.1:0\"\n\
             [[destination]]\nname = \"test\"\n{destination}\n"
        );
        let config = Config::from_toml_str(&toml, &|_| Some("test-key".into())).unwrap();
        start(config, StartOptions::default()).await.unwrap()
    }

    async fn wait(router: &RouterHandle, pred: impl Fn(&DestStatus) -> bool) -> DestStatus {
        let reached = async {
            loop {
                let dest = router.control.status.report().destinations.remove(0);
                if pred(&dest) {
                    return dest;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        match tokio::time::timeout(Duration::from_secs(10), reached).await {
            Ok(dest) => dest,
            Err(_) => panic!("status is {:?}", router.control.status.report()),
        }
    }

    fn send_keyframe(router: &RouterHandle, ts: u32) {
        let keyframe = Bytes::from_static(&[0x17, 1, 0, 0, 0, 1]);
        lock(&router.control.hub).on_video(ts, keyframe).unwrap();
    }

    async fn recovers_from_a_panic(router: &RouterHandle) {
        {
            let mut hub = lock(&router.control.hub);
            hub.publish_start();
            let header = Bytes::from_static(&[0x17, 0, 0, 0, 0, 1]);
            hub.on_video(0, header).unwrap();
            hub.on_audio(0, Bytes::from_static(&[0xaf, 0, 0x12, 0x10]));
        }
        send_keyframe(router, 0);
        let is_publishing = |d: &DestStatus| d.state == DestState::Publishing;
        let before = wait(router, |d| is_publishing(d) && d.bytes_sent > 0).await;

        // It stays in the GOP cache, so each new start panics too.
        lock(&router.control.hub).on_audio(10, Bytes::from_static(PANIC_FRAME));
        let is_down = |d: &DestStatus| {
            d.state == DestState::Reconnecting
                && d.last_error.as_deref() == Some("output task panicked")
        };
        wait(router, is_down).await;
        assert!(router.control.set_enabled("test", true).await);
        wait(router, is_down).await;
        // This one clears the cache.
        send_keyframe(router, 2000);
        let after = wait(router, is_publishing).await;
        assert_eq!(after.last_error, None);
        assert!(after.bytes_sent >= before.bytes_sent, "{after:?}");

        for enabled in [false, true] {
            assert!(router.control.set_enabled("test", enabled).await);
        }
        wait(router, is_publishing).await;
    }

    const FAST_BACKOFF: &str = "backoff_initial_ms = 5\nbackoff_max_ms = 20";

    #[tokio::test]
    async fn rtmp_output_recovers_from_a_panic() {
        let sink = start_with("preset = \"null\"").await;
        let router = start_with(&format!(
            "preset = \"custom\"\nurl = \"rtmp://{}/live\"\nkey_env = \"K\"\n{FAST_BACKOFF}",
            sink.ingest_addr
        ))
        .await;
        recovers_from_a_panic(&router).await;
        wait(&sink, |d| d.state == DestState::Publishing).await;
        router.shutdown().await;
        sink.shutdown().await;
    }

    #[tokio::test]
    async fn null_output_recovers_from_a_panic() {
        let router = start_with(&format!("preset = \"null\"\n{FAST_BACKOFF}")).await;
        recovers_from_a_panic(&router).await;
        router.shutdown().await;
    }

    /// The stream can end while a panicked output waits to start again.
    #[tokio::test]
    async fn panicked_output_goes_idle_with_the_stream() {
        let router = start_with(&format!("preset = \"null\"\n{FAST_BACKOFF}")).await;
        lock(&router.control.hub).publish_start();
        send_keyframe(&router, 0);
        lock(&router.control.hub).on_audio(10, Bytes::from_static(PANIC_FRAME));
        lock(&router.control.hub).mark_ready();
        wait(&router, |d| d.state == DestState::Reconnecting).await;
        lock(&router.control.hub).publish_end();
        lock(&router.control.hub).grace_expired();
        wait(&router, |d| d.state == DestState::Idle).await;
        router.shutdown().await;
    }
}
