//! Executable-owned listeners and shutdown lifecycle.

use core::{future, net::SocketAddr, num::NonZeroUsize, pin::pin, time::Duration};
use std::{collections::BTreeMap, path::PathBuf, sync::Arc};

use axylph::{Limits, Observation, Receiver, RefreshFailure, Server};
use color_eyre::eyre::{Result, WrapErr, eyre};
use futures_util::{Stream, StreamExt, stream};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    server::conn::auto::Builder,
    service::TowerToHyperService,
};
use sylph::{
    profile::{ProfileOptions, Profiler},
    read_sketch::{ReadSketcher, SketchParams},
};
use tokio::{net::TcpListener, task::JoinSet};

use crate::display::{Display, ServerPhase, ServerStatus};

enum Owner {
    Receiver(Receiver),
    Server(Server),
}

struct Monitor<'a> {
    display: &'a mut Display,
    ingestion: Option<Arc<axylph::Error>>,
    refresh: Option<Arc<RefreshFailure>>,
}

impl Monitor<'_> {
    fn report(
        &mut self,
        ingestion: Option<&Arc<axylph::Error>>,
        refresh: Option<&Arc<RefreshFailure>>,
    ) {
        if let Some(error) = ingestion
            && self
                .ingestion
                .as_ref()
                .is_none_or(|old| !Arc::ptr_eq(old, error))
        {
            self.display
                .message(&format!("warning: ingestion failed: {error}"));
            self.ingestion = Some(Arc::clone(error));
        }

        let Some(error) = refresh else {
            self.refresh = None;
            return;
        };
        if self
            .refresh
            .as_ref()
            .is_none_or(|old| !Arc::ptr_eq(old, error))
        {
            self.display.message(&format!(
                "warning: profile refresh failed: {}",
                error.error()
            ));
            self.refresh = Some(Arc::clone(error));
        }
    }

    // A handoff can change the profile without advancing the checkpoint.
    // Read both from the same observation.
    fn show(&mut self, owner: &Owner, phase: ServerPhase) {
        let (processed, error, observation) = match owner {
            Owner::Receiver(receiver) => {
                let status = receiver.ingestion_status();
                (status.processed, status.ingestion_error, None)
            },
            Owner::Server(server) => {
                let view = server.current();
                (
                    view.processed(),
                    view.ingestion_error().cloned(),
                    Some(view),
                )
            },
        };

        let observation = observation.as_deref();
        self.report(
            error.as_ref(),
            observation.and_then(Observation::refresh_error),
        );
        let final_update = phase == ServerPhase::Stopped;
        if final_update || self.display.active() {
            let status = ServerStatus {
                reads: processed.reads(),
                bases: processed.bases(),
                observation,
                ingestion_failed: error.is_some(),
                phase,
            };
            self.display.update(status.lines(), final_update);
        }
    }
}

impl Owner {
    async fn new(settings: &Settings) -> Result<Self> {
        let Some(profiling) = &settings.profiling else {
            let sketcher = ReadSketcher::new(
                settings.params,
                "axylph".to_owned(),
                Some(settings.sample.clone()),
            )?;
            return Ok(Self::Receiver(Receiver::new(settings.limits, sketcher)));
        };
        let server = Server::builder()
            .sample_name(&settings.sample)
            .limits(settings.limits)
            .sketch_params(settings.params)
            .refresh_interval(profiling.interval);
        let profiler = profiling.load().await?;
        let server = match profiler {
            Some(profiler) => server.profiler(profiler),
            None => server,
        };

        Ok(Self::Server(server.start()?))
    }

    fn observations(&self) -> impl Stream<Item = Arc<Observation>> + use<> {
        match self {
            Self::Receiver(_) => stream::pending().left_stream(),
            Self::Server(server) => server.observe().right_stream(),
        }
    }

    fn router(&self, settings: &Settings) -> axum::Router {
        match (self, &settings.profiling) {
            (Self::Receiver(receiver), _) => receiver.clone().router(),
            (Self::Server(server), Some(p)) if !p.references.is_empty() => {
                server.router_with_references(p.references.clone(), p.workers)
            },
            (Self::Server(server), _) => server.router(),
        }
    }

    async fn drain(self, monitor: &mut Monitor<'_>) -> Result<()> {
        let mut observations = pin!(self.observations().fuse());
        let mut tick = tokio::time::interval(Duration::from_millis(250));
        let mut shutdown = pin!(self.shutdown());

        let result = loop {
            tokio::select! {
                result = &mut shutdown => break result,
                Some(view) = observations.next() => {
                    monitor.report(view.ingestion_error(), view.refresh_error());
                }
                _ = tick.tick() => monitor.show(&self, ServerPhase::Draining),
            }
        };
        monitor.show(&self, ServerPhase::Stopped);
        result
    }

    async fn shutdown(&self) -> Result<()> {
        match self {
            Self::Receiver(receiver) => {
                receiver.close_and_drain().await;
                Ok(())
            },
            Self::Server(server) => server
                .shutdown()
                .await
                .map_err(|error| eyre!("session shutdown failed: {error}")),
        }
    }
}

#[cfg(unix)]
/// Shutdown signal listeners for the current platform.
pub struct Signals {
    interrupt: tokio::signal::unix::Signal,
    terminate: tokio::signal::unix::Signal,
}

#[cfg(unix)]
impl Signals {
    /// Install shutdown signal listeners.
    ///
    /// # Errors
    /// Returns an error if a listener cannot be installed.
    pub fn new() -> Result<Self> {
        Ok(Self {
            interrupt: tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?,
            terminate: tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?,
        })
    }
    /// Wait for a shutdown signal.
    ///
    /// # Errors
    /// Returns an error if signal handling fails.
    pub async fn wait(&mut self) -> Result<()> {
        tokio::select! {
            _ = self.interrupt.recv() => {
                Ok(())
            },
            _ = self.terminate.recv() => {
                Ok(())
            },
        }
    }
}

#[cfg(windows)]
/// Shutdown signal listener for the current platform.
pub struct Signals {
    interrupt: tokio::signal::windows::CtrlC,
}
#[cfg(windows)]
impl Signals {
    /// Install a shutdown signal listener.
    ///
    /// # Errors
    /// Returns an error if the listener cannot be installed.
    pub fn new() -> Result<Self> {
        Ok(Self {
            interrupt: tokio::signal::windows::ctrl_c()?,
        })
    }
    /// Wait for a shutdown signal.
    ///
    /// # Errors
    /// Returns an error if signal handling fails.
    pub async fn wait(&mut self) -> Result<()> {
        let _ = self.interrupt.recv().await;
        Ok(())
    }
}

#[cfg(not(any(unix, windows)))]
/// Placeholder for unsupported shutdown signal handling.
pub struct Signals;
#[cfg(not(any(unix, windows)))]
impl Signals {
    /// Attempt to install shutdown signal listeners.
    ///
    /// # Errors
    /// Always returns an error on unsupported platforms.
    pub fn new() -> Result<Self> {
        Err(eyre!("shutdown signals are unsupported on this platform"))
    }
    /// Wait for a shutdown signal.
    ///
    /// # Errors
    /// Always returns an error on unsupported platforms.
    pub async fn wait(&mut self) -> Result<()> {
        Err(eyre!("shutdown signals are unsupported on this platform"))
    }
}

/// Resolved settings for a server invocation.
pub struct Settings {
    /// Address on which to listen.
    pub(crate) listen: SocketAddr,
    /// Sample shared by uploads.
    pub(crate) sample: String,
    /// Parameters validated by the scientific sketching constructors.
    pub(crate) params: SketchParams,
    /// Ingestion batch limits.
    pub(crate) limits: Limits,
    /// Reference profiling, when enabled.
    pub(crate) profiling: Option<Profiling>,
    /// Loaded configuration file, if any.
    pub(crate) config_path: Option<PathBuf>,
}

/// Validated settings for reference profiling.
pub struct Profiling {
    reference: Option<PathBuf>,
    references: BTreeMap<String, PathBuf>,
    workers: NonZeroUsize,
    interval: Duration,
}

impl Profiling {
    async fn load(&self) -> Result<Option<Profiler>> {
        let Some(reference) = &self.reference else {
            return Ok(None);
        };
        let path = reference.clone();
        let workers = self.workers.get();
        tokio::task::spawn_blocking(move || {
            Profiler::open_syldb(path, ProfileOptions::default(), workers)
        })
        .await
        .wrap_err("reference loader task failed")?
        .map(Some)
        .wrap_err_with(|| format!("could not load reference {}", reference.display()))
    }

    /// Creates profiling settings with positive worker count and refresh interval.
    ///
    /// # Errors
    /// Returns an error if either the worker count or interval is zero.
    pub fn new(
        reference: Option<PathBuf>,
        references: BTreeMap<String, PathBuf>,
        workers: usize,
        interval: Duration,
    ) -> Result<Self> {
        if interval.is_zero() {
            return Err(eyre!(
                "profile workers and refresh interval must be positive"
            ));
        }
        let workers = NonZeroUsize::new(workers)
            .ok_or_else(|| eyre!("profile workers and refresh interval must be positive"))?;
        Ok(Self {
            reference,
            references,
            workers,
            interval,
        })
    }
}

/// Run the receiver until shutdown, then drain accepted work.
///
/// # Errors
/// Returns an error if initialization, serving, or shutdown fails.
pub async fn run(settings: Settings, display: &mut Display) -> Result<()> {
    let signals = Signals::new().wrap_err("install shutdown signals")?;
    let mut serving = Serving {
        drivers: JoinSet::new(),
        signals,
    };
    let (result, drain) = {
        let owner = Owner::new(&settings).await?;
        let mut monitor = Monitor {
            display,
            ingestion: None,
            refresh: None,
        };
        let result = serving.serve(&settings, &owner, &mut monitor).await;
        (result, owner.drain(&mut monitor).await)
    };
    serving.drivers.shutdown().await;

    match (result, drain) {
        (Err(error), Err(drain)) => Err(error.wrap_err(format!("drain also failed: {drain:#}"))),
        (Err(error), Ok(())) => Err(error),
        (Ok(()), result) => result,
    }
}

struct Serving {
    drivers: JoinSet<Result<(), String>>,
    signals: Signals,
}

impl Serving {
    async fn serve(
        &mut self,
        settings: &Settings,
        owner: &Owner,
        monitor: &mut Monitor<'_>,
    ) -> Result<()> {
        let listener = tokio::select! {
            biased;
            signal = self.signals.wait() => {
                signal?;
                return Ok(());
            },
            listener = TcpListener::bind(settings.listen) => {
                listener.wrap_err_with(|| format!("could not listen on {}", settings.listen))?
            },
        };
        tokio::select! {
            biased;
            signal = self.signals.wait() => {
                signal?;
                return Ok(());
            },
            () = future::ready(()) => {},
        };
        startup(settings, monitor.display, &listener)?;
        let router = owner.router(settings);
        let mut observations = pin!(owner.observations().fuse());
        let mut tick = tokio::time::interval(Duration::from_millis(250));
        loop {
            tokio::select! {
                biased;
                signal = self.signals.wait() => {
                    break signal;
                },
                Some(result) = self.drivers.join_next(), if !self.drivers.is_empty() => {
                    match result {
                        Ok(Ok(())) => {},
                        Ok(Err(error)) => monitor.display.message(&format!("connection error: {error}")),
                        Err(error) => monitor.display.message(&format!("connection task failed: {error}")),
                    }
                },
                Some(view) = observations.next() => {
                    monitor.report(view.ingestion_error(), view.refresh_error());
                }
                _ = tick.tick() => monitor.show(owner, ServerPhase::Listening),
                accepted = listener.accept() => {
                    let (stream, _) = accepted.wrap_err("accept failed")?;
                    let service = TowerToHyperService::new(router.clone());
                    self.drivers.spawn(async move {
                        let builder = Builder::new(TokioExecutor::new());
                        builder
                            .serve_connection(TokioIo::new(stream), service)
                            .await
                            .map_err(|error| error.to_string())
                    });
                },
            }
        }
    }
}

fn startup(settings: &Settings, display: &Display, listener: &TcpListener) -> Result<()> {
    #[cfg(feature = "hud")]
    if display.active() {
        let address = listener.local_addr()?.to_string();
        let reference = settings
            .profiling
            .as_ref()
            .and_then(|profiling| profiling.reference.as_ref())
            .map(|path| path.display().to_string());
        let config = settings
            .config_path
            .as_ref()
            .map(|path| path.display().to_string());
        let sketch = format!(
            "c={}, k={}, dedup={}",
            settings.params.c,
            settings.params.k,
            matches!(
                settings.params.deduplication,
                sylph::read_sketch::Deduplication::Exact
            )
        );
        display.startup(&crate::display::StartupBanner {
            address: &address,
            sample: &settings.sample,
            reference: reference.as_deref(),
            sketch: &sketch,
            config: config.as_deref(),
            profiling: settings
                .profiling
                .as_ref()
                .map(|profiling| (profiling.workers.get(), profiling.interval.as_millis())),
        });
    } else {
        plain_startup(settings, display, listener)?;
    }
    #[cfg(not(feature = "hud"))]
    plain_startup(settings, display, listener)?;
    Ok(())
}

fn plain_startup(settings: &Settings, display: &Display, listener: &TcpListener) -> Result<()> {
    let extra = settings.profiling.as_ref().map_or_else(
        || "no profiling or durable storage".to_owned(),
        |profiling| {
            format!(
                "reference={}, profile_workers={}, refresh_interval_ms={}; no durable storage",
                profiling
                    .reference
                    .as_ref()
                    .map_or_else(|| "none".into(), |p| p.display().to_string()),
                profiling.workers,
                profiling.interval.as_millis()
            )
        },
    );
    display.message(&format!(
        "Config     {}",
        settings.config_path.as_ref().map_or_else(
            || "defaults; no configuration file loaded".to_owned(),
            |path| path.display().to_string()
        )
    ));
    display.message(&format!(
        "Accumulating sample {:?} at http://{} (c={}, k={}, dedup={}); {}",
        settings.sample,
        listener.local_addr()?,
        settings.params.c,
        settings.params.k,
        matches!(
            settings.params.deduplication,
            sylph::read_sketch::Deduplication::Exact
        ),
        extra
    ));
    Ok(())
}

#[cfg(test)]
mod tests {
    use core::time::Duration;

    #[test]
    fn profiling_requires_positive_workers_and_interval() {
        assert!(
            super::Profiling::new(
                Some("reference".into()),
                std::collections::BTreeMap::new(),
                0,
                Duration::from_secs(1)
            )
            .is_err()
        );
        assert!(
            super::Profiling::new(
                Some("reference".into()),
                std::collections::BTreeMap::new(),
                1,
                Duration::ZERO
            )
            .is_err()
        );
        assert!(
            super::Profiling::new(
                Some("reference".into()),
                std::collections::BTreeMap::new(),
                1,
                Duration::from_millis(1)
            )
            .is_ok()
        );
    }
}
