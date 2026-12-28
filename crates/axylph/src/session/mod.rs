//! Public owners compose Flight, HTTP, and the sample worker.

mod http;
mod worker;

use core::{num::NonZeroUsize, time::Duration};
use std::{collections::BTreeMap, path::PathBuf, sync::Arc};

use futures_util::Stream;
use sylph::{
    profile::Profiler,
    read_sketch::{Deduplication, SketchParams},
};
use tokio::sync::watch;

use crate::{Error, Limits, Observation, ProfileSnapshot, Receiver, SessionId, SessionState};

pub use worker::ServerSettings;
use worker::{Change, Control};

/// Owner of one long-lived sample and at most one active profiling session.
/// A handoff does not replace the receiver or reset duplicate history.
pub struct Server {
    sample_name: Arc<str>,
    receiver: Receiver,
    control: Arc<Control>,
}

impl Server {
    /// Start sample ingestion on the current Tokio runtime.
    ///
    /// # Errors
    /// Rejects invalid settings, an incompatible profiler or a missing runtime.
    pub fn start(settings: ServerSettings) -> Result<Self, Error> {
        let sample_name = Arc::from(settings.sample_name.as_str());
        let (receiver, control) = Control::start(settings)?;
        Ok(Self {
            sample_name,
            receiver,
            control: Arc::new(control),
        })
    }

    /// A fixed Flight endpoint for every session on this sample.
    #[must_use]
    pub fn receiver(&self) -> Receiver {
        self.receiver.clone()
    }

    /// Read the current view without requesting another calculation.
    #[must_use]
    pub fn current(&self) -> Arc<Observation> {
        self.control.current()
    }

    /// Subscribe to coalesced, complete sample observations.
    pub fn observe(&self) -> impl Stream<Item = Arc<Observation>> + Send + use<> {
        observations(self.control.subscribe())
    }

    /// Serve Flight, observations and explicit finish without enabling remote changes.
    pub fn router(&self) -> axum::Router {
        self.receiver().router().merge(http::router(
            Arc::clone(&self.sample_name),
            Arc::clone(&self.control),
        ))
    }

    /// Opt into remote session management on a trusted listener. Only these
    /// operator-provided local databases can be selected by HTTP requests.
    ///
    /// Between uploads, send `{"reference":"name"}` to `POST /sessions` to start
    /// or `POST /sessions/{id}/handoff` to switch. Use the current `session.id`
    /// from `GET /profile`. `DELETE /sessions/{id}` ends profiling, not ingestion.
    ///
    /// Allow memory for both databases during a handoff. If the new profile
    /// fails, the previous session stays active.
    /// After a disconnect or a conflict (409), check `GET /profile` before retrying:
    /// an accepted change can complete without the client.
    pub fn router_with_references(
        &self,
        references: BTreeMap<String, PathBuf>,
        workers: NonZeroUsize,
    ) -> axum::Router {
        self.router().merge(http::sessions(
            Arc::clone(&self.sample_name),
            Arc::clone(&self.control),
            references,
            workers,
        ))
    }

    /// Begin profiling an idle sample and publish the first result.
    ///
    /// # Errors
    /// Rejects an existing session, closed sample, concurrent upload/change,
    /// or an incompatible or unsuccessful calculation.
    pub async fn start_session(&self, profiler: Profiler) -> Result<SessionId, Error> {
        self.control.profile(None, profiler).await
    }

    /// Explicitly retire `from` and start a distinct session on the same evidence.
    /// Only committed handoffs change the active session. Dropping the caller
    /// after admission does not cancel that operation.
    ///
    /// # Errors
    /// Rejects a stale identity, closed sample, concurrent upload/change,
    /// or a failed new analysis. The previous session is not modified on failure.
    /// Uploads are not blocked by the calculation. If the evidence has moved
    /// on at publication, the caller gets [`Error::SessionBusy`] instead.
    pub async fn handoff(&self, from: SessionId, profiler: Profiler) -> Result<SessionId, Error> {
        self.control.profile(Some(from), profiler).await
    }

    /// Retire this session between uploads, without closing the sample.
    ///
    /// # Errors
    /// Rejects a stale identity, a closed sample or a concurrent upload/change.
    pub async fn end_session(&self, id: SessionId) -> Result<(), Error> {
        self.control.change(Change::End(id)).await?;
        Ok(())
    }

    /// Finish the current session and permanently close the sample to changes.
    ///
    /// # Errors
    /// Without a session this fails without closing. Once accepted the result
    /// (including a calculation failure) is retained for repeated calls.
    pub async fn finish(&self) -> Result<Arc<ProfileSnapshot>, Arc<Error>> {
        self.control.finish().await
    }

    /// Close admission without initiating finish and wait for admitted work.
    ///
    /// # Errors
    /// Reports worker failures.
    pub async fn shutdown(&self) -> Result<(), Arc<Error>> {
        self.control.shutdown().await
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.control.request_shutdown();
    }
}

/// Owns one sample's fresh accumulator, periodic profiling, and worker lifetime.
///
/// Call [`Self::shutdown`] to close admission and await admitted work. Dropping
/// the owner requests stopping but cannot await or interrupt synchronous work.
/// Upload EOF does not stop the session. [`Self::finish`] explicitly requests a
/// profile of the terminal processed prefix; shutdown alone does not finalize it.
///
/// A profiler must already own compatible references and options. Start the
/// session on a Tokio runtime with its time driver enabled:
///
/// ```no_run
/// use std::sync::Arc;
/// use axylph::{Error, Session};
/// use sylph::profile::Profiler;
///
/// async fn analyze(profiler: Profiler) -> Result<(), Arc<Error>> {
///     let session = Session::builder()
///         .sample_name("sample")
///         .profiler(profiler)
///         .start()?;
///     let _router = session.router();
///     // Serve the router and upload reads before requesting finality.
///     let final_profile = session.finish().await?;
///     println!("processed {} reads", final_profile.checkpoint().reads());
///     session.shutdown().await?;
///     Ok(())
/// }
/// ```
pub struct Session {
    // The standalone owner never exposes the server's handoff capability.
    server: Server,
}

impl Session {
    /// Configure a fresh sample with sylph's defaults and one-second capture-start spacing.
    /// Supply a sample name and a profiler before starting.
    pub fn builder() -> SessionBuilder {
        SessionBuilder::default()
    }

    /// Obtain a Flight adapter sharing this session's accumulator and admission gate.
    #[must_use]
    pub fn receiver(&self) -> Receiver {
        self.server.receiver()
    }

    /// Serve Flight, `GET /profile`, live observations at `GET /events`, and `POST /finish`.
    /// Finish requires an empty JSON object and waits for the retained outcome.
    /// Each subscription starts with a complete snapshot, then receives coalesced
    /// snapshot or status replacements. Reconnection resynchronizes without replay.
    /// Retaining this router does not retain the session owner: dropping the owner
    /// still requests shutdown. A client disconnect does not stop the session.
    /// Authentication, TLS, and cross-origin access belong to the host application.
    pub fn router(&self) -> axum::Router {
        self.server.router()
    }

    /// Subscribe to current state and then coalesced changes until the worker stops.
    /// The owned stream does not keep the session owner alive. Slow observers may skip
    /// intermediate states; retaining old observations retains their shared profiles.
    pub fn observe(&self) -> impl Stream<Item = Arc<Observation>> + Send + use<> {
        self.server.observe()
    }

    /// Close admission and return a successful profile covering the terminal checkpoint.
    /// Reuses an exact successful snapshot or performs one required terminal calculation.
    /// Repeated calls observe the same outcome, including failure; they do not retry.
    /// Cancelling the wait does not cancel an accepted finish request.
    ///
    /// # Errors
    /// Rejects finish after shutdown won admission closure. A failed calculation leaves
    /// admission closed, preserves any older profile as non-final, and records the failure.
    pub async fn finish(&self) -> Result<Arc<ProfileSnapshot>, Arc<Error>> {
        self.server.finish().await
    }

    /// Close admission, stop periodic scheduling, and await admitted work.
    /// Does not wait for client EOF. Repeated/concurrent calls await the same worker.
    /// Cancelling this wait does not cancel draining or lose ownership of the worker.
    /// Does not request finalization, but honors an already accepted finish request.
    /// Scientific finish failures remain available through [`Observation::finish_outcome`].
    ///
    /// # Errors
    /// Returns a shared task/state failure if the worker could not complete normally.
    pub async fn shutdown(&self) -> Result<(), Arc<Error>> {
        self.server.shutdown().await
    }
}

/// Configuration only: no session work starts until [`Self::start`].
/// Whole-value and individual setters modify one configuration; later calls win.
#[must_use]
pub struct SessionBuilder {
    sample_name: Option<String>,
    profiler: Option<Profiler>,
    limits: Limits,
    sketch_params: SketchParams,
    refresh_interval: Duration,
}

impl Default for SessionBuilder {
    fn default() -> Self {
        Self {
            sample_name: None,
            profiler: None,
            limits: Limits::default(),
            sketch_params: SketchParams::default(),
            refresh_interval: Duration::from_secs(1),
        }
    }
}

impl SessionBuilder {
    /// Label the one sample accumulated by this session (required).
    pub fn sample_name(mut self, name: impl Into<String>) -> Self {
        self.sample_name = Some(name.into());
        self
    }
    /// Supply the session's fixed reference collection, scientific options and pool (required).
    pub fn profiler(mut self, profiler: Profiler) -> Self {
        self.profiler = Some(profiler);
        self
    }
    /// Replace decoded per-batch limits (default [`Limits::default`]).
    pub const fn limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self
    }
    /// Replace all scientific sketch parameters.
    pub const fn sketch_params(mut self, params: SketchParams) -> Self {
        self.sketch_params = params;
        self
    }
    /// Override sampling factor (default 200); must not exceed the minimum reference c.
    pub const fn c(mut self, c: usize) -> Self {
        self.sketch_params.c = c;
        self
    }
    /// Override k-mer length (default 31); must match the reference k.
    pub const fn k(mut self, k: usize) -> Self {
        self.sketch_params.k = k;
        self
    }
    /// Override single-end duplicate policy (default exact).
    pub const fn deduplication(mut self, policy: Deduplication) -> Self {
        self.sketch_params.deduplication = policy;
        self
    }
    /// Set minimum spacing between periodic input-capture starts (default one second).
    /// Long calculations can run back-to-back; this is not a completion cooldown
    /// or deadline. Idle input checks use the same interval. Finish bypasses this wait.
    pub const fn refresh_interval(mut self, interval: Duration) -> Self {
        self.refresh_interval = interval;
        self
    }
    /// Validate the final configuration and start a fresh session.
    ///
    /// # Errors
    /// Rejects a missing name or profiler, invalid or incompatible sketch
    /// settings, an invalid interval, or a missing Tokio runtime. The runtime
    /// must have its time driver enabled.
    pub fn start(self) -> Result<Session, Error> {
        let server = Server::start(ServerSettings {
            limits: self.limits,
            sample_name: self.sample_name.ok_or(Error::MissingSampleName)?,
            sketch_params: self.sketch_params,
            profiler: Some(self.profiler.ok_or(Error::MissingProfiler)?),
            refresh_interval: self.refresh_interval,
        })?;
        Ok(Session { server })
    }
}

/// Yield the current observation followed by coalesced updates through shutdown.
fn observations(
    mut updates: watch::Receiver<Arc<Observation>>,
) -> impl Stream<Item = Arc<Observation>> + Send {
    async_stream::stream! {
        loop {
            let observation = Arc::clone(&updates.borrow_and_update());
            let stopped = observation.state() == SessionState::Stopped;
            yield observation;
            if stopped || updates.changed().await.is_err() { break; }
        }
    }
}
