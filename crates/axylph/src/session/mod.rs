//! Public owners compose Flight, HTTP, and the sample worker.

mod http;
mod worker;

use core::{num::NonZeroUsize, time::Duration};
use std::{collections::BTreeMap, path::PathBuf, sync::Arc};

use futures_util::Stream;
use sylph::{
    profile::Profiler,
    read_sketch::{Deduplication, ReadSketcher, SketchParams},
};
use tokio::{sync::watch, time::Instant};

use crate::{
    Error, Limits, Observation, ProfileSnapshot, Receiver, SessionId, SessionState,
    ingestion::Ingestion,
};

use worker::{Change, Control};

/// Owner of one long-lived sample and at most one active profiling session.
/// A handoff does not replace the receiver or reset duplicate history.
///
/// Accumulate a sample before choosing a reference:
///
/// ```
/// use axylph::Server;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), std::sync::Arc<axylph::Error>> {
/// let server = Server::builder().sample_name("lake").start()?;
/// assert!(server.current().session_id().is_none());
/// server.shutdown().await?;
/// # Ok(())
/// # }
/// ```
pub struct Server {
    sample_name: Arc<str>,
    receiver: Receiver,
    control: Arc<Control>,
}

impl Server {
    /// Configure a new sample. A startup reference is optional.
    ///
    /// ```
    /// let sample = axylph::Server::builder().sample_name("lake").c(20);
    /// ```
    pub fn builder() -> ServerBuilder {
        ServerBuilder::default()
    }

    fn new(settings: SessionBuilder) -> Result<Self, Error> {
        let name = settings.sample_name.ok_or(Error::MissingSampleName)?;
        let interval = settings.refresh_interval;
        if interval.is_zero() || Instant::now().checked_add(interval).is_none() {
            return Err(Error::InvalidRefreshInterval);
        }

        let sample_name = Arc::from(name.as_str());
        let sketcher = ReadSketcher::new(settings.sketch_params, "axylph".into(), Some(name))?;
        let ingestion = Arc::new(Ingestion::new(sketcher));
        let receiver = Receiver::from_ingestion(settings.limits, Arc::clone(&ingestion));
        let control = Control::start(
            ingestion,
            settings.sketch_params,
            settings.profiler,
            interval,
        )?;

        Ok(Self {
            sample_name,
            receiver,
            control: Arc::new(control),
        })
    }

    /// A fixed Flight endpoint for every session on this sample.
    ///
    /// ```
    /// # fn status(server: &axylph::Server) {
    /// let status = server.receiver().ingestion_status();
    /// println!("{} reads", status.processed.reads());
    /// # }
    /// ```
    #[must_use]
    pub fn receiver(&self) -> Receiver {
        self.receiver.clone()
    }

    /// Read the current view without requesting another calculation.
    ///
    /// ```
    /// # fn show(server: &axylph::Server) {
    /// let view = server.current();
    /// if let Some(id) = view.session_id() {
    ///     println!("active session: {id}");
    /// }
    /// # }
    /// ```
    #[must_use]
    pub fn current(&self) -> Arc<Observation> {
        self.control.current()
    }

    /// Subscribe to coalesced, complete sample observations.
    ///
    /// ```no_run
    /// use futures_util::StreamExt;
    ///
    /// # async fn monitor(server: &axylph::Server) {
    /// let mut views = core::pin::pin!(server.observe());
    /// while let Some(view) = views.next().await {
    ///     println!("{:?}", view.state());
    /// }
    /// # }
    /// ```
    pub fn observe(&self) -> impl Stream<Item = Arc<Observation>> + Send + use<> {
        observations(self.control.subscribe())
    }

    /// Serve Flight, observations and explicit finish without enabling remote changes.
    ///
    /// ```no_run
    /// # use tokio::net::TcpListener;
    /// # async fn serve(server: &axylph::Server, listener: TcpListener) -> std::io::Result<()> {
    /// axum::serve(listener, server.router()).await?;
    /// # Ok(())
    /// # }
    /// ```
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
    ///
    /// ```
    /// use core::num::NonZeroUsize;
    /// use std::collections::BTreeMap;
    ///
    /// # fn routes(server: &axylph::Server) {
    /// let references = BTreeMap::from([("lake".into(), "data/lake.syldb".into())]);
    /// let app = server.router_with_references(references, NonZeroUsize::MIN);
    /// # }
    /// ```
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
    /// ```no_run
    /// # use axylph::{Error, Server};
    /// # use sylph::profile::Profiler;
    /// # async fn start(server: &Server, profiler: Profiler) -> Result<(), Error> {
    /// let id = server.start_session(profiler).await?;
    /// println!("started session {id}");
    /// # Ok(())
    /// # }
    /// ```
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
    /// ```no_run
    /// # use axylph::{Error, Server};
    /// # use sylph::profile::Profiler;
    /// # async fn switch(server: &Server, profiler: Profiler) -> Result<(), Error> {
    /// let current = server.current().session_id().ok_or(axylph::Error::NoSession)?;
    /// let next = server.handoff(current, profiler).await?;
    /// assert_ne!(current, next);
    /// # Ok(())
    /// # }
    /// ```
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
    /// ```no_run
    /// # async fn retire(server: &axylph::Server) -> Result<(), axylph::Error> {
    /// if let Some(id) = server.current().session_id() {
    ///     server.end_session(id).await?;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// Rejects a stale identity, a closed sample or a concurrent upload/change.
    pub async fn end_session(&self, id: SessionId) -> Result<(), Error> {
        self.control.change(Change::End(id)).await?;
        Ok(())
    }

    /// Finish the current session and permanently close the sample to changes.
    ///
    /// ```no_run
    /// # async fn finish(server: &axylph::Server) -> Result<(), std::sync::Arc<axylph::Error>> {
    /// let snapshot = server.finish().await?;
    /// assert_eq!(snapshot.checkpoint(), server.current().processed());
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// Without a session this fails without closing. Once accepted the result
    /// (including a calculation failure) is retained for repeated calls.
    pub async fn finish(&self) -> Result<Arc<ProfileSnapshot>, Arc<Error>> {
        self.control.finish().await
    }

    /// Close admission without initiating finish and wait for admitted work.
    ///
    /// ```no_run
    /// # async fn stop(server: &axylph::Server) -> Result<(), std::sync::Arc<axylph::Error>> {
    /// server.shutdown().await?;
    /// assert_eq!(server.current().state(), axylph::SessionState::Stopped);
    /// # Ok(())
    /// # }
    /// ```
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

/// Configure a sample that can change references between uploads.
/// Without an initial profiler the server starts in accumulation-only mode.
///
/// ```
/// let sample: axylph::ServerBuilder = axylph::Server::builder().sample_name("lake");
/// ```
#[derive(Default)]
#[must_use]
pub struct ServerBuilder(SessionBuilder);

impl ServerBuilder {
    /// Label the sample shared by all sessions (required).
    ///
    /// ```
    /// let sample = axylph::Server::builder().sample_name("lake");
    /// ```
    pub fn sample_name(self, name: impl Into<String>) -> Self {
        Self(self.0.sample_name(name))
    }

    /// Start profiling immediately instead of waiting for a reference.
    ///
    /// ```
    /// # fn configure(profiler: sylph::profile::Profiler) {
    /// let sample = axylph::Server::builder().sample_name("lake").profiler(profiler);
    /// # }
    /// ```
    pub fn profiler(self, profiler: Profiler) -> Self {
        Self(self.0.profiler(profiler))
    }

    /// Replace decoded per-batch limits (default [`Limits::default`]).
    ///
    /// ```
    /// let limits = axylph::Limits::new(65_536, 128)?;
    /// let sample = axylph::Server::builder().limits(limits);
    /// # Ok::<(), axylph::Error>(())
    /// ```
    pub fn limits(self, limits: Limits) -> Self {
        Self(self.0.limits(limits))
    }

    /// Replace all scientific sketch parameters.
    ///
    /// ```
    /// let params = sylph::read_sketch::SketchParams::default();
    /// let sample = axylph::Server::builder().sketch_params(params);
    /// ```
    pub fn sketch_params(self, params: SketchParams) -> Self {
        Self(self.0.sketch_params(params))
    }

    /// Override sampling factor (default 200); must not exceed the minimum reference c.
    ///
    /// ```
    /// let sample = axylph::Server::builder().c(20);
    /// ```
    pub fn c(self, c: usize) -> Self {
        Self(self.0.c(c))
    }

    /// Override k-mer length (default 31); must match the reference k.
    ///
    /// ```
    /// let sample = axylph::Server::builder().k(21);
    /// ```
    pub fn k(self, k: usize) -> Self {
        Self(self.0.k(k))
    }

    /// Override single-end duplicate policy (default exact).
    ///
    /// ```
    /// use sylph::read_sketch::Deduplication;
    ///
    /// let sample = axylph::Server::builder().deduplication(Deduplication::Disabled);
    /// ```
    pub fn deduplication(self, policy: Deduplication) -> Self {
        Self(self.0.deduplication(policy))
    }

    /// Set minimum spacing between periodic input-capture starts (default one second).
    /// Long calculations can run back-to-back; this is not a completion cooldown
    /// or deadline. Idle input checks use the same interval. Finish bypasses this wait.
    ///
    /// ```
    /// use core::time::Duration;
    ///
    /// let sample = axylph::Server::builder().refresh_interval(Duration::from_secs(5));
    /// ```
    pub fn refresh_interval(self, interval: Duration) -> Self {
        Self(self.0.refresh_interval(interval))
    }

    /// Validate the configuration and start on the current Tokio runtime.
    /// Enable its time driver for periodic profiling. If the worker fails,
    /// admission closes and the stopped observation reports the cause even
    /// when nobody is waiting for shutdown.
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), std::sync::Arc<axylph::Error>> {
    /// let server = axylph::Server::builder().sample_name("lake").start()?;
    /// assert_eq!(server.current().state(), axylph::SessionState::Open);
    /// server.shutdown().await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// Rejects a missing name, invalid sketch parameters or interval,
    /// an incompatible profiler or a missing runtime.
    pub fn start(self) -> Result<Server, Error> {
        Server::new(self.0)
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
    const fn new(server: Server) -> Self {
        Self { server }
    }

    /// Configure a fresh sample with sylph's defaults and one-second capture-start spacing.
    /// Supply a sample name and a profiler before starting.
    ///
    /// ```
    /// let builder = axylph::Session::builder().c(20).k(31);
    /// let sample = builder.sample_name("lake");
    /// ```
    pub fn builder() -> SessionBuilder {
        SessionBuilder::default()
    }

    /// Obtain a Flight adapter sharing this session's accumulator and admission gate.
    ///
    /// ```
    /// # fn guard(session: &axylph::Session, client: axylph::Client) -> Result<(), axylph::Error> {
    /// let id = session.receiver().ingestion_id()?;
    /// let guarded = client.expect_ingestion(id);
    /// # Ok(())
    /// # }
    /// ```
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
    ///
    /// ```no_run
    /// # use tokio::net::TcpListener;
    /// # async fn serve(session: &axylph::Session, listener: TcpListener) -> std::io::Result<()> {
    /// axum::serve(listener, session.router()).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn router(&self) -> axum::Router {
        self.server.router()
    }

    /// Subscribe to current state and then coalesced changes until the worker stops.
    /// The owned stream does not keep the session owner alive. Slow observers may skip
    /// intermediate states; retaining old observations retains their shared profiles.
    ///
    /// ```no_run
    /// use futures_util::StreamExt;
    ///
    /// # async fn monitor(session: &axylph::Session) {
    /// let mut updates = core::pin::pin!(session.observe());
    /// while let Some(view) = updates.next().await {
    ///     println!("{} reads processed", view.processed().reads());
    /// }
    /// # }
    /// ```
    pub fn observe(&self) -> impl Stream<Item = Arc<Observation>> + Send + use<> {
        self.server.observe()
    }

    /// Close admission and return a successful profile covering the terminal checkpoint.
    /// Reuses an exact successful snapshot or performs one required terminal calculation.
    /// Repeated calls observe the same outcome, including failure; they do not retry.
    /// Cancelling the wait does not cancel an accepted finish request.
    ///
    /// ```no_run
    /// # async fn finish(session: &axylph::Session) -> Result<(), std::sync::Arc<axylph::Error>> {
    /// let first = session.finish().await?;
    /// let again = session.finish().await?;
    /// assert!(std::sync::Arc::ptr_eq(&first, &again));
    /// # Ok(())
    /// # }
    /// ```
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
    /// ```no_run
    /// # async fn stop(session: &axylph::Session) -> Result<(), std::sync::Arc<axylph::Error>> {
    /// session.shutdown().await?;
    /// // Waiting again is safe and does not request a final profile.
    /// session.shutdown().await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// Returns a shared task/state failure if the worker could not complete normally.
    pub async fn shutdown(&self) -> Result<(), Arc<Error>> {
        self.server.shutdown().await
    }
}

/// Configuration only: no session work starts until [`Self::start`].
/// Whole-value and individual setters modify one configuration; later calls win.
///
/// ```
/// use axylph::{Session, SessionBuilder};
/// use sylph::read_sketch::SketchParams;
///
/// fn configured(params: SketchParams) -> SessionBuilder {
///     Session::builder().sketch_params(params).c(20)
/// }
/// ```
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
    ///
    /// ```
    /// let sample = axylph::Session::builder().sample_name("lake");
    /// assert!(matches!(sample.start(), Err(axylph::Error::MissingProfiler)));
    /// ```
    pub fn sample_name(mut self, name: impl Into<String>) -> Self {
        self.sample_name = Some(name.into());
        self
    }

    /// Supply the session's fixed reference collection, scientific options and pool (required).
    ///
    /// ```
    /// # use sylph::profile::Profiler;
    /// # fn configure(profiler: Profiler) {
    /// let sample = axylph::Session::builder().profiler(profiler);
    /// assert!(matches!(sample.start(), Err(axylph::Error::MissingSampleName)));
    /// # }
    /// ```
    pub fn profiler(mut self, profiler: Profiler) -> Self {
        self.profiler = Some(profiler);
        self
    }

    /// Replace decoded per-batch limits (default [`Limits::default`]).
    ///
    /// ```
    /// let limits = axylph::Limits::new(65_536, 128)?;
    /// let sample = axylph::Session::builder().limits(limits);
    /// # Ok::<(), axylph::Error>(())
    /// ```
    pub const fn limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self
    }

    /// Replace all scientific sketch parameters.
    ///
    /// ```
    /// let params = sylph::read_sketch::SketchParams::default();
    /// let sample = axylph::Session::builder().sketch_params(params);
    /// ```
    pub const fn sketch_params(mut self, params: SketchParams) -> Self {
        self.sketch_params = params;
        self
    }

    /// Override sampling factor (default 200); must not exceed the minimum reference c.
    ///
    /// ```
    /// let sample = axylph::Session::builder().c(20);
    /// ```
    pub const fn c(mut self, c: usize) -> Self {
        self.sketch_params.c = c;
        self
    }

    /// Override k-mer length (default 31); must match the reference k.
    ///
    /// ```
    /// let sample = axylph::Session::builder().k(21);
    /// ```
    pub const fn k(mut self, k: usize) -> Self {
        self.sketch_params.k = k;
        self
    }

    /// Override single-end duplicate policy (default exact).
    ///
    /// ```
    /// use sylph::read_sketch::Deduplication;
    ///
    /// let sample = axylph::Session::builder().deduplication(Deduplication::Disabled);
    /// ```
    pub const fn deduplication(mut self, policy: Deduplication) -> Self {
        self.sketch_params.deduplication = policy;
        self
    }

    /// Set minimum spacing between periodic input-capture starts (default one second).
    /// Long calculations can run back-to-back; this is not a completion cooldown
    /// or deadline. Idle input checks use the same interval. Finish bypasses this wait.
    ///
    /// ```
    /// use core::time::Duration;
    ///
    /// let sample = axylph::Session::builder().refresh_interval(Duration::from_secs(5));
    /// ```
    pub const fn refresh_interval(mut self, interval: Duration) -> Self {
        self.refresh_interval = interval;
        self
    }

    /// Validate the final configuration and start a fresh session.
    ///
    /// ```no_run
    /// use axylph::Session;
    ///
    /// # use axylph::Error;
    /// # use sylph::profile::Profiler;
    /// # async fn run(profiler: Profiler) -> Result<(), std::sync::Arc<Error>> {
    /// let session = Session::builder()
    ///     .sample_name("lake")
    ///     .profiler(profiler)
    ///     .start()?;
    /// session.shutdown().await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// Rejects a missing name or profiler, invalid or incompatible sketch
    /// settings, an invalid interval, or a missing Tokio runtime. The runtime
    /// must have its time driver enabled.
    pub fn start(self) -> Result<Session, Error> {
        if self.sample_name.is_none() {
            return Err(Error::MissingSampleName);
        }
        if self.profiler.is_none() {
            return Err(Error::MissingProfiler);
        }

        Server::new(self).map(Session::new)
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
