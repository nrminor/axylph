//! One worker coordinates profiling over the lifetime of a sample.

use core::{num::NonZeroUsize, time::Duration};
use std::{path::PathBuf, sync::Arc};

use futures_util::{
    FutureExt,
    future::{BoxFuture, Shared},
};
use sylph::{
    profile::{ProfileError, ProfileOptions, Profiler},
    read_sketch::{ReadSketcher, SketchParams},
};
use tokio::{
    runtime::Handle,
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch},
    task::JoinHandle,
    time::Instant,
};

use crate::{
    Error, Limits, Observation, ProcessedCheckpoint, ProfileSnapshot, Receiver, RefreshFailure,
    SessionId,
    receiver::{CloseReason, Ingestion, ProfileCapture},
};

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

// HTTP handlers share the same operations as Rust callers, but retaining a
// router must not keep the Server owner alive or prevent its Drop from closing.
pub(super) struct Control {
    ingestion: Arc<Ingestion>,
    changes: mpsc::Sender<Request>,
    slot: Arc<Semaphore>,
    worker: Shared<BoxFuture<'static, Result<(), Arc<Error>>>>,
}

// A missing `from` requires an idle sample. Ending a session always names it.
pub(super) enum Change {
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
    pub(super) fn start(settings: ServerSettings) -> Result<(Receiver, Self), Error> {
        let interval = settings.refresh_interval;
        if interval.is_zero() || Instant::now().checked_add(interval).is_none() {
            return Err(Error::InvalidRefreshInterval);
        }

        let sketcher = ReadSketcher::new(
            settings.sketch_params,
            "axylph".into(),
            Some(settings.sample_name),
        )?;
        let ingestion = Arc::new(Ingestion::new(sketcher));
        let receiver = Receiver::from_ingestion(settings.limits, Arc::clone(&ingestion));

        let control = Worker {
            ingestion,
            params: settings.sketch_params,
            current: settings
                .profiler
                .map(|profiler| Analysis::new(profiler, settings.sketch_params))
                .transpose()?,
            cadence: RefreshCadence::new(interval),
        }
        .spawn()?;

        Ok((receiver, control))
    }

    pub(super) fn request_shutdown(&self) {
        self.ingestion.close(CloseReason::Shutdown);
    }

    pub(super) async fn shutdown(&self) -> Result<(), Arc<Error>> {
        self.request_shutdown();
        self.worker.clone().await
    }

    pub(super) fn current(&self) -> Arc<Observation> {
        self.ingestion.current()
    }

    pub(super) fn subscribe(&self) -> watch::Receiver<Arc<Observation>> {
        self.ingestion.subscribe()
    }

    pub(super) async fn finish(&self) -> Result<Arc<ProfileSnapshot>, Arc<Error>> {
        match self.ingestion.close(CloseReason::Finish) {
            Some(CloseReason::Finish | CloseReason::WorkerFailed) => {},
            Some(CloseReason::Shutdown) => return Err(Arc::new(Error::SessionClosed)),
            None => return Err(Arc::new(Error::NoSession)),
        }
        self.worker.clone().await?;
        self.current()
            .finish_outcome()
            .cloned()
            .ok_or_else(|| Arc::new(Error::SessionClosed))?
    }

    pub(super) async fn profile(
        &self,
        from: Option<SessionId>,
        profiler: Profiler,
    ) -> Result<SessionId, Error> {
        self.change(Change::Profile { from, profiler })
            .await?
            .session_id()
            .ok_or(Error::NoSession)
    }

    pub(super) async fn change(&self, change: Change) -> Result<Arc<Observation>, Error> {
        let result = self.request(change).await;
        if !matches!(result, Err(Error::SessionClosed)) {
            return result;
        }

        // Losing the reply or inbox can precede publication of a task failure.
        // Don't wait for a deliberate shutdown to drain an unrelated upload.
        let failure = match self.ingestion.close_reason() {
            None | Some(CloseReason::WorkerFailed) => self.worker.clone().await.err(),
            Some(CloseReason::Finish | CloseReason::Shutdown) => {
                self.current().ingestion_error().cloned()
            },
        };
        match failure.as_deref() {
            Some(Error::SessionTask(cause)) => Err(Error::SessionTask(Arc::clone(cause))),
            _ => result,
        }
    }

    async fn request(&self, change: Change) -> Result<Arc<Observation>, Error> {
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
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => Error::SessionBusy,
                mpsc::error::TrySendError::Closed(_) => Error::SessionClosed,
            })?;
        done.await.map_err(|_| Error::SessionClosed)?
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
        let profile = self.profiler.profile(&input.sketch)?;
        let snapshot = ProfileSnapshot::new(self.id, input.checkpoint, profile);

        Ok(Arc::new(snapshot))
    }

    fn terminal(mut self, ingestion: &Ingestion) -> Result<Arc<ProfileSnapshot>, Error> {
        let checkpoint = ingestion.checkpoint()?;
        if let Some(snapshot) = ingestion.current().snapshot()
            && snapshot.session_id() == self.id
            && snapshot.checkpoint() == checkpoint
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
    fn spawn(self) -> Result<Control, Error> {
        let runtime = Handle::try_current().map_err(|_| Error::MissingRuntime)?;
        let ingestion = Arc::clone(&self.ingestion);
        if let Some(analysis) = &self.current {
            ingestion.update_observation(|obs| obs.activate(analysis.id, Arc::from("startup")));
        }

        let (changes, incoming) = mpsc::channel(1);
        let slot = Arc::new(Semaphore::new(1));

        // Publication must outlive a panic in the worker and must not depend
        // on a caller awaiting shutdown. Waiters can also drive the same join.
        let task = runtime.spawn(self.drive(incoming));
        let worker = Self::supervise(Arc::clone(&ingestion), task)
            .boxed()
            .shared();
        runtime.spawn(worker.clone());

        Ok(Control {
            ingestion,
            changes,
            slot,
            worker,
        })
    }

    async fn supervise(
        ingestion: Arc<Ingestion>,
        task: JoinHandle<Result<Option<Arc<ProfileSnapshot>>, Error>>,
    ) -> Result<(), Arc<Error>> {
        let result = task
            .await
            .map_err(Error::session_task)
            .flatten()
            .map_err(Arc::new);

        if result.is_err() {
            ingestion.close(CloseReason::WorkerFailed);
            ingestion.drain().await;
        }

        let failure = result
            .as_ref()
            .err()
            .filter(|e| !matches!(e.as_ref(), Error::Profile(_)))
            .cloned();

        let finishing = ingestion.close_reason() == Some(CloseReason::Finish);
        let finish = finishing.then(|| match result {
            Ok(Some(snapshot)) => Ok(snapshot),
            Ok(None) => Err(Arc::new(Error::NoSession)),
            Err(error) => Err(error),
        });

        ingestion.update_observation(|obs| obs.stop(finish, failure.as_ref()));

        failure.map_or(Ok(()), Err)
    }

    // Move the sole owner through each blocking job. An old calculation
    // cannot outlive the switch, and retired databases drop off the runtime.
    async fn drive(
        mut self,
        mut incoming: mpsc::Receiver<Request>,
    ) -> Result<Option<Arc<ProfileSnapshot>>, Error> {
        let mut closed = self.ingestion.subscribe_close();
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
            .map_err(Error::session_task)??;
        }
        drop(incoming);
        self.ingestion.drain().await;
        tokio::task::spawn_blocking(move || {
            if self.ingestion.close_reason() == Some(CloseReason::Finish) {
                return self
                    .current
                    .ok_or(Error::NoSession)?
                    .terminal(&self.ingestion)
                    .map(Some);
            }
            Ok(None)
        })
        .await
        .map_err(Error::session_task)?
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

        let result = active.calculate(&input).map_err(|error| {
            let failure = RefreshFailure::new(input.checkpoint, error);

            Arc::new(failure)
        });

        self.cadence.after_attempt(Some(input.started_at))?;
        self.ingestion
            .update_observation(|obs| obs.record_refresh(result));

        Ok(())
    }
}

struct RefreshCadence {
    interval: Duration,
    eligible_at: Instant,
}

impl RefreshCadence {
    fn new(interval: Duration) -> Self {
        Self {
            interval,
            eligible_at: Instant::now(),
        }
    }

    async fn wait(&self) {
        tokio::time::sleep_until(self.eligible_at).await;
    }

    fn after_attempt(&mut self, started: Option<Instant>) -> Result<(), Error> {
        // No-input checks still need a future wake-up, not a busy loop. Actual
        // attempts use capture start on success and failure, never completion.
        let anchor = started.unwrap_or_else(Instant::now);
        self.eligible_at = anchor
            .checked_add(self.interval)
            .ok_or(Error::InvalidRefreshInterval)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use core::time::Duration;

    use futures_util::FutureExt;
    use tokio::time::{Instant, advance};

    use super::RefreshCadence;

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn periodic_capture_waits_from_actual_start_without_post_work_cooldown() {
        let origin = Instant::now();
        let mut cadence = RefreshCadence::new(Duration::from_millis(1000));
        assert_eq!(cadence.wait().now_or_never(), Some(()));
        let first_start = Instant::now();

        // Work longer than the interval must not introduce a completion-based cooldown.
        advance(Duration::from_millis(1500)).await;
        cadence
            .after_attempt(Some(first_start))
            .expect("first deadline must fit the clock; inspect capture time and interval");
        assert_eq!(cadence.wait().now_or_never(), Some(()));
        let second_start = Instant::now();
        assert_eq!(
            second_start.duration_since(origin),
            Duration::from_millis(1500)
        );

        advance(Duration::from_millis(100)).await;
        cadence
            .after_attempt(Some(second_start))
            .expect("second deadline must fit the clock; inspect capture time and interval");
        {
            let wait = cadence.wait();
            tokio::pin!(wait);
            assert_eq!(wait.as_mut().now_or_never(), None);
            advance(Duration::from_millis(400)).await;
            // The old interval grid would incorrectly permit another capture at 2000ms.
            assert_eq!(wait.as_mut().now_or_never(), None);
            advance(Duration::from_millis(499)).await;
            assert_eq!(wait.as_mut().now_or_never(), None);
            advance(Duration::from_millis(1)).await;
            // Eligibility is 2500ms, not the completion-based deadline of 2600ms.
            assert_eq!(wait.as_mut().now_or_never(), Some(()));
        }
        assert_eq!(origin.elapsed(), Duration::from_millis(2500));

        cadence
            .after_attempt(None)
            .expect("an idle check must schedule another poll rather than busy-spin");
        let wait = cadence.wait();
        tokio::pin!(wait);
        assert_eq!(wait.as_mut().now_or_never(), None);
        advance(Duration::from_millis(999)).await;
        assert_eq!(wait.as_mut().now_or_never(), None);
        advance(Duration::from_millis(1)).await;
        assert_eq!(wait.as_mut().now_or_never(), Some(()));
        assert_eq!(origin.elapsed(), Duration::from_millis(3500));
    }
}
