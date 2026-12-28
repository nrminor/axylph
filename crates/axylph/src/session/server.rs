//! A server owns one accumulator. Each analysis owns one immutable profiler.
use std::{collections::BTreeMap, num::NonZeroUsize, path::PathBuf, sync::Arc, time::Duration};

use futures_util::{
    FutureExt, Stream, TryFutureExt,
    future::{BoxFuture, Shared},
};
use sylph::{
    profile::{ProfileError, ProfileOptions, Profiler},
    read_sketch::{ReadSketcher, SketchParams},
};
use tokio::{
    runtime::Handle,
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch},
    time::Instant,
};

use super::{
    Error, Limits, Observation, ProcessedCheckpoint, ProfileSnapshot, Receiver, RefreshCadence,
    RefreshFailure, SessionId, SessionState, observations,
};
use crate::receiver::{CloseReason, Ingestion, ProfileCapture};

/// Configuration for one sample. The initial session is optional.
pub struct ServerSettings {
    /// Label for the sample, not a selector.
    pub sample_name: String,
    /// Per-batch limits.
    pub limits: Limits,
    /// Fixed for the whole ingestion lifetime.
    pub sketch_params: SketchParams,
    /// Minimum spacing of periodic captures within each session.
    pub refresh_interval: Duration,
    /// A fixed startup profiler, or none to start accumulating without a session.
    pub profiler: Option<Profiler>,
}

/// Owner of one long-lived sample and at most one active profiling session.
/// A handoff does not replace the receiver or reset duplicate history.
pub struct Server {
    receiver: Receiver,
    control: Arc<Control>,
}

impl Server {
    /// Start sample ingestion on the current Tokio runtime.
    ///
    /// # Errors
    /// Rejects invalid settings, an incompatible profiler or a missing runtime.
    pub fn start(settings: ServerSettings) -> Result<Self, Error> {
        let interval = settings.refresh_interval;
        if interval.is_zero() || Instant::now().checked_add(interval).is_none() {
            return Err(Error::InvalidRefreshInterval);
        }

        let sketcher = ReadSketcher::new(
            settings.sketch_params,
            "axylph".into(),
            Some(settings.sample_name.clone()),
        )?;
        let receiver = Receiver::new(settings.limits, sketcher);

        let control = Worker {
            ingestion: Arc::clone(&receiver.ingestion),
            params: settings.sketch_params,
            current: settings
                .profiler
                .map(|profiler| Analysis::new(profiler, settings.sketch_params))
                .transpose()?,
            cadence: RefreshCadence::new(interval),
        }
        .spawn(settings.sample_name)?;

        Ok(Self {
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
        self.receiver()
            .router()
            .merge(crate::http::router(Arc::clone(&self.control)))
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
        self.router().merge(crate::http::sessions(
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
        self.receiver.ingestion.close(CloseReason::Shutdown);
        self.control.worker.clone().await
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.receiver.ingestion.close(CloseReason::Shutdown);
    }
}

// HTTP handlers share the same operations as Rust callers, but retaining a
// router must not keep the Server owner alive or prevent its Drop from closing.
pub struct Control {
    pub(crate) sample_name: Arc<str>,
    ingestion: Arc<Ingestion>,
    changes: mpsc::Sender<Request>,
    slot: Arc<Semaphore>,
    worker: Shared<BoxFuture<'static, Result<(), Arc<Error>>>>,
}

// A missing `from` requires an idle sample. Ending a session always names it.
pub enum Change {
    Profile {
        from: Option<SessionId>,
        profiler: Profiler,
    },
    Open {
        from: Option<SessionId>,
        name: Arc<str>,
        path: PathBuf,
        workers: NonZeroUsize,
    },
    End(SessionId),
}

impl Change {
    const fn expected(&self) -> Option<SessionId> {
        match self {
            Self::Profile { from, .. } | Self::Open { from, .. } => *from,
            Self::End(id) => Some(*id),
        }
    }
}

struct Request {
    change: Change,
    reply: oneshot::Sender<Result<Arc<Observation>, Error>>,
    // A bounded inbox alone allows a second load to queue while the first
    // runs. Keep the slot through publication even if the caller disconnects.
    permit: OwnedSemaphorePermit,
}

impl Control {
    pub(crate) fn current(&self) -> Arc<Observation> {
        Arc::clone(&self.ingestion.observations.borrow())
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<Arc<Observation>> {
        self.ingestion.observations.subscribe()
    }

    pub(crate) async fn finish(&self) -> Result<Arc<ProfileSnapshot>, Arc<Error>> {
        match self.ingestion.close(CloseReason::Finish) {
            Some(CloseReason::Finish) => {},
            Some(CloseReason::Shutdown) => return Err(Arc::new(Error::SessionClosed)),
            None => return Err(Arc::new(Error::NoSession)),
        }
        self.worker.clone().await?;
        self.current()
            .finish_outcome
            .clone()
            .ok_or_else(|| Arc::new(Error::SessionClosed))?
    }

    async fn profile(
        &self,
        from: Option<SessionId>,
        profiler: Profiler,
    ) -> Result<SessionId, Error> {
        self.change(Change::Profile { from, profiler })
            .await?
            .session_id()
            .ok_or(Error::NoSession)
    }

    pub(crate) async fn change(&self, change: Change) -> Result<Arc<Observation>, Error> {
        let permit = Arc::clone(&self.slot)
            .try_acquire_owned()
            .map_err(|_| Error::SessionBusy)?;
        // Reject a busy request here, not at some later gap between files.
        self.ingestion.check_change(change.expected())?;
        let (reply, done) = oneshot::channel();
        self.changes
            .try_send(Request {
                change,
                reply,
                permit,
            })
            .map_err(|_| Error::SessionClosed)?;
        done.await.map_err(|_| Error::SessionClosed)?
    }
}

impl Ingestion {
    // Publishing a new session and retiring one use the same commit point.
    // Capture and profiling did not block uploads: check both the upload
    // permit and the exact prefix again before exposing any of the new state.
    fn publish_session(
        &self,
        expected: Option<SessionId>,
        snapshot: Option<Arc<ProfileSnapshot>>,
        reference: Option<Arc<str>>,
    ) -> Result<Arc<Observation>, Error> {
        let mut result = Err(Error::SessionBusy);
        self.observations.send_if_modified(|obs| {
            if let Err(error) = self.check_admission(obs, expected) {
                result = Err(error);
                return false;
            }
            if snapshot
                .as_ref()
                .is_some_and(|s| s.checkpoint != obs.processed)
            {
                return false;
            }
            let view = Arc::make_mut(obs);
            view.session_id = snapshot.as_ref().map(|s| s.session_id);
            view.reference = reference;
            view.snapshot = snapshot;
            view.refresh_error = None;
            result = Ok(Arc::clone(obs));
            true
        });
        result
    }
}

struct Analysis {
    id: SessionId,
    profiler: Profiler,
    attempted: ProcessedCheckpoint,
}

impl Analysis {
    fn new(profiler: Profiler, params: SketchParams) -> Result<Self, Error> {
        profiler.validate_sample_parameters(params.c, params.k)?;
        Ok(Self {
            id: SessionId::fresh()?,
            profiler,
            attempted: ProcessedCheckpoint::default(),
        })
    }

    fn calculate(&mut self, input: &ProfileCapture) -> Result<Arc<ProfileSnapshot>, ProfileError> {
        // Even a failed refresh waits for new evidence before trying again.
        self.attempted = input.checkpoint;
        Ok(Arc::new(ProfileSnapshot {
            session_id: self.id,
            checkpoint: input.checkpoint,
            profile: self.profiler.profile(&input.sketch)?,
        }))
    }

    fn terminal(mut self, ingestion: &Ingestion) -> Result<Arc<ProfileSnapshot>, Error> {
        let checkpoint = ingestion.checkpoint()?;
        if let Some(snapshot) = ingestion.observations.borrow().snapshot()
            && snapshot.session_id == self.id
            && snapshot.checkpoint == checkpoint
        {
            return Ok(Arc::clone(snapshot));
        }
        let input = ingestion.capture_terminal()?;
        self.calculate(&input).map_err(Error::from)
    }
}

struct Worker {
    ingestion: Arc<Ingestion>,
    params: SketchParams,
    current: Option<Analysis>,
    cadence: RefreshCadence,
}

impl Worker {
    fn spawn(self, sample_name: String) -> Result<Control, Error> {
        let runtime = Handle::try_current().map_err(|_| Error::MissingRuntime)?;
        let ingestion = Arc::clone(&self.ingestion);
        if let Some(analysis) = &self.current {
            ingestion.observations.send_modify(|obs| {
                let obs = Arc::make_mut(obs);
                obs.session_id = Some(analysis.id);
                obs.reference = Some(Arc::from("startup"));
            });
        }

        let (changes, incoming) = mpsc::channel(1);
        let worker = runtime
            .spawn(self.run(incoming))
            .map_err(|error| Arc::new(Error::SessionTask(error)))
            .map(Result::flatten)
            .boxed()
            .shared();

        Ok(Control {
            sample_name: sample_name.into(),
            ingestion,
            changes,
            slot: Arc::new(Semaphore::new(1)),
            worker,
        })
    }

    async fn run(self, incoming: mpsc::Receiver<Request>) -> Result<(), Arc<Error>> {
        let ingestion = Arc::clone(&self.ingestion);
        let result = self.drive(incoming).await.map_err(Arc::new);
        if result.is_err() {
            ingestion.close(CloseReason::Shutdown);
            ingestion.drain().await;
        }
        let finishing = *ingestion.closed.borrow() == Some(CloseReason::Finish);
        let failure = result
            .as_ref()
            .err()
            .filter(|e| !matches!(e.as_ref(), Error::Profile(_)))
            .cloned();
        ingestion.observations.send_modify(|obs| {
            let obs = Arc::make_mut(obs);
            if finishing {
                if let Ok(Some(snapshot)) = &result {
                    obs.snapshot = Some(Arc::clone(snapshot));
                    obs.refresh_error = None;
                }
                obs.finish_outcome = Some(
                    result.and_then(|outcome| outcome.ok_or_else(|| Arc::new(Error::NoSession))),
                );
            }
            if let Some(error) = &failure {
                obs.ingestion_error = Some(Arc::clone(error));
            }
            obs.state = SessionState::Stopped;
        });
        failure.map_or(Ok(()), Err)
    }

    // Move the sole owner through each blocking job. An old calculation
    // cannot outlive the switch, and retired databases drop off the runtime.
    async fn drive(
        mut self,
        mut incoming: mpsc::Receiver<Request>,
    ) -> Result<Option<Arc<ProfileSnapshot>>, Error> {
        let mut closed = self.ingestion.closed.subscribe();
        while closed.borrow().is_none() {
            let request = tokio::select! {
                biased;
                _ = closed.changed() => break,
                Some(request) = incoming.recv() => Some(request),
                () = self.cadence.wait(), if self.current.is_some() => None,
            };
            self = tokio::task::spawn_blocking(move || {
                if let Some(request) = request {
                    let result = self.apply(request.change);
                    drop(request.permit);
                    let _ = request.reply.send(result);
                } else {
                    self.refresh()?;
                }
                Ok::<_, Error>(self)
            })
            .await
            .map_err(Error::SessionTask)??;
        }
        drop(incoming);
        self.ingestion.drain().await;
        tokio::task::spawn_blocking(move || {
            if *self.ingestion.closed.borrow() == Some(CloseReason::Finish) {
                return self
                    .current
                    .ok_or(Error::NoSession)?
                    .terminal(&self.ingestion)
                    .map(Some);
            }
            Ok(None)
        })
        .await
        .map_err(Error::SessionTask)?
    }

    fn apply(&mut self, change: Change) -> Result<Arc<Observation>, Error> {
        // The worker may have been finishing a refresh when this arrived.
        let sample = &self.ingestion;
        let expected = change.expected();
        sample.check_change(expected)?;
        let (profiler, reference) = match change {
            Change::End(_) => {
                let published = sample.publish_session(expected, None, None)?;
                self.current = None;
                return Ok(published);
            },
            Change::Profile { profiler, .. } => (profiler, None),
            Change::Open {
                name,
                path,
                workers,
                ..
            } => {
                let profiler =
                    Profiler::open_syldb(path, ProfileOptions::default(), workers.get())?;
                (profiler, Some(name))
            },
        };
        let mut next = Analysis::new(profiler, self.params)?;
        // An upload or close may have started while the database was opening.
        sample.check_change(expected)?;
        let input = sample.capture(None)?.ok_or(Error::SessionClosed)?;
        let snapshot = next.calculate(&input)?;
        let mut cadence = RefreshCadence::new(self.cadence.interval);
        cadence.after_attempt(Some(input.started_at))?;

        let published = sample.publish_session(expected, Some(snapshot), reference)?;
        self.current = Some(next);
        self.cadence = cadence;
        Ok(published)
    }

    fn refresh(&mut self) -> Result<(), Error> {
        let Some(active) = self.current.as_mut() else {
            return Ok(());
        };
        let Some(input) = self.ingestion.capture(Some(active.attempted))? else {
            return self.cadence.after_attempt(None);
        };
        let checkpoint = input.checkpoint;
        let result = active.calculate(&input);
        self.cadence.after_attempt(Some(input.started_at))?;
        self.ingestion.observations.send_modify(|obs| {
            let obs = Arc::make_mut(obs);
            match result {
                Ok(snapshot) => {
                    obs.snapshot = Some(snapshot);
                    obs.refresh_error = None;
                },
                Err(error) => {
                    obs.refresh_error = Some(Arc::new(RefreshFailure { checkpoint, error }));
                },
            }
        });
        Ok(())
    }
}
