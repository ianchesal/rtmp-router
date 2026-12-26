//! Puts the router together: ingest, hub, outputs and API.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::api;
use crate::config::{Config, DestinationKind};
use crate::hub::Hub;
use crate::ingest::Ingest;
use crate::output::{self, OutputTask};
use crate::status::StatusBoard;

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
    outputs: Vec<OutputTask>,
}

impl RouterHandle {
    pub async fn shutdown(self) {
        self.cancel.cancel();
        for output in self.outputs {
            output.stop().await;
        }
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

    let mut outputs = Vec::new();
    for dest in cfg.destinations.iter().filter(|dest| dest.enabled) {
        match dest.kind {
            DestinationKind::Null { .. } => outputs.push(output::spawn_null(
                dest,
                Arc::clone(&hub),
                hub_rx.clone(),
                status.clone(),
            )),
            DestinationKind::Rtmp { .. } => {
                tracing::warn!(destination = %dest.name, "RTMP destinations are not supported yet");
            }
        }
    }

    let ingest = Arc::new(Ingest {
        cfg: cfg.ingest,
        hub,
        hub_rx,
        status: status.clone(),
        capture_dir: opts.capture_dir,
        cancel: cancel.clone(),
        tasks: tasks.clone(),
        publishes: AtomicU64::new(0),
    });
    tasks.spawn(ingest.serve(ingest_listener));

    let stopped = cancel.clone().cancelled_owned();
    tasks.spawn(async move {
        let server = axum::serve(api_listener, api::router(status));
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
        outputs,
    })
}

async fn bind(addr: SocketAddr, what: &str) -> anyhow::Result<(TcpListener, SocketAddr)> {
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("cannot listen on {addr} for the {what}"))?;
    let addr = listener.local_addr()?;
    Ok((listener, addr))
}
