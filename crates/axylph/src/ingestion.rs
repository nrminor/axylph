//! One cumulative sketch, the admission gate and its published observations.

use std::sync::{Arc, Mutex, OnceLock};

use arrow_array::BinaryArray;
use sylph::{
    read_sketch::{ReadSketcher, SketchError},
    types::SequencesSketch,
};
use tokio::{
    sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore, watch},
    time::Instant,
};
use tonic::Status;

use crate::{
    Error, IngestionId, Observation, ProcessedCheckpoint, SessionId, SessionState,
    observation::PublishedSession,
};

/// Coherent ingestion metadata, independent of scientific profile ownership.
///
/// ```
/// fn accepted(receiver: &axylph::Receiver) -> u64 {
///     let status: axylph::IngestionStatus = receiver.ingestion_status();
///     status.processed.reads()
/// }
/// ```
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct IngestionStatus {
    /// Exact totals for a completely processed prefix, including duplicates.
    ///
    /// ```
    /// # fn report(status: &axylph::IngestionStatus) {
    /// let prefix = status.processed;
    /// println!("{} reads, {} bases", prefix.reads(), prefix.bases());
    /// # }
    /// ```
    pub processed: ProcessedCheckpoint,
    /// Recorded ingestion or worker failure, without discarding accepted totals.
    ///
    /// ```
    /// # fn report(status: &axylph::IngestionStatus) {
    /// if let Some(error) = &status.ingestion_error {
    ///     eprintln!("stopped after {} reads: {error}", status.processed.reads());
    /// }
    /// # }
    /// ```
    pub ingestion_error: Option<Arc<Error>>,
}

impl IngestionStatus {
    fn from_observation(observation: &Observation) -> Self {
        Self {
            processed: observation.processed(),
            ingestion_error: observation.ingestion_error().cloned(),
        }
    }
}

/// Shared scientific state and admission bookkeeping for a receiver.
pub struct Ingestion {
    identity: OnceLock<Result<IngestionId, getrandom::Error>>,
    upload: Arc<Semaphore>,
    state: Mutex<SketchState>,
    // Held before submission and throughout each blocking ingestion job, even
    // if the response future is dropped. This lets shutdown drain admitted work.
    work: Arc<AsyncMutex<()>>,
    /// First closure request, retained as the terminal intent.
    closed: watch::Sender<Option<CloseReason>>,
    /// Latest coherent published state.
    observations: watch::Sender<Arc<Observation>>,
}

/// The first operation to close read admission determines terminal intent.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CloseReason {
    /// Drain and produce a terminal profile.
    Finish,
    /// Drain without requesting a terminal profile.
    Shutdown,
    /// The worker exited before either terminal operation was requested.
    WorkerFailed,
}

struct SketchState {
    sketcher: ReadSketcher,
    processed: ProcessedCheckpoint,
    failure: Option<Arc<Error>>,
}

/// Scientific input and checkpoint captured together for one calculation.
pub struct ProfileCapture {
    /// Clone of the marker map, preserving its iteration order.
    pub(crate) sketch: SequencesSketch,
    /// Processed prefix represented by the sketch.
    pub(crate) checkpoint: ProcessedCheckpoint,
    /// Capture start used to schedule the next periodic attempt.
    pub(crate) started_at: Instant,
}

impl Ingestion {
    pub(crate) fn new(sketcher: ReadSketcher) -> Self {
        Self {
            identity: OnceLock::new(),
            upload: Arc::new(Semaphore::new(1)),
            state: Mutex::new(SketchState::new(sketcher)),
            work: Arc::new(AsyncMutex::new(())),
            closed: watch::channel(None).0,
            observations: watch::channel(Arc::default()).0,
        }
    }

    pub(crate) fn status(&self) -> IngestionStatus {
        IngestionStatus::from_observation(&self.observations.borrow())
    }

    pub(crate) fn current(&self) -> Arc<Observation> {
        Arc::clone(&self.observations.borrow())
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<Arc<Observation>> {
        self.observations.subscribe()
    }

    pub(crate) fn update_observation(&self, update: impl FnOnce(&mut Observation)) {
        self.observations
            .send_modify(|observation| update(Arc::make_mut(observation)));
    }

    pub(crate) fn close_reason(&self) -> Option<CloseReason> {
        *self.closed.borrow()
    }

    pub(crate) fn subscribe_close(&self) -> watch::Receiver<Option<CloseReason>> {
        self.closed.subscribe()
    }

    pub(crate) fn admit_upload(&self) -> Result<Arc<OwnedSemaphorePermit>, Status> {
        // Serialize admission with session publication and closure under the observation lock.
        let current = self.observations.borrow();
        if current.state() != SessionState::Open {
            return Err(Status::unavailable("session read admission is closed"));
        }
        let permit = Arc::clone(&self.upload)
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("another upload is active"))?;
        drop(current);
        Ok(Arc::new(permit))
    }

    pub(crate) fn identity(&self) -> Result<IngestionId, Error> {
        let result = self.identity.get_or_init(|| {
            let mut bytes = [0; 16];
            getrandom::fill(&mut bytes)?;
            Ok(IngestionId(bytes))
        });
        result
            .as_ref()
            .copied()
            .map_err(|error| Error::IngestionIdentity(*error))
    }

    // The job keeps the upload gate and the drain lock even if its caller
    // disconnects between submission and completion.
    pub(crate) async fn submit<T: Send + 'static>(
        self: &Arc<Self>,
        permit: &Arc<OwnedSemaphorePermit>,
        job: impl FnOnce(&Self) -> Result<T, Status> + Send + 'static,
    ) -> Result<T, Status> {
        let work = Arc::clone(&self.work).lock_owned().await;
        self.check_open()?;

        let ingestion = Arc::clone(self);
        let permit = Arc::clone(permit);
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let _work = work;
            job(&ingestion)
        })
        .await
        .map_err(|cause| {
            let mut status = Status::internal("receiver task failed");
            status.set_source(Arc::new(Error::ReceiverTask(cause)));
            status
        })?
    }

    pub(crate) fn check_sketch(&self) -> Result<(), Status> {
        self.state
            .lock()
            .map_err(|_| Status::failed_precondition("sketch state is poisoned"))?
            .check()
    }

    pub(crate) fn inspect<T>(
        &self,
        observe: impl FnOnce(&SequencesSketch) -> T,
    ) -> Result<T, Error> {
        let state = self.state.lock().map_err(|_| Error::SketchPoisoned)?;
        Ok(observe(state.sketcher.sketch()))
    }

    pub(crate) fn check_open(&self) -> Result<(), Status> {
        if self.closed.borrow().is_some() {
            return Err(Status::unavailable("session read admission is closed"));
        }
        Ok(())
    }

    /// Return the winning intent, or None if there is no session to finish.
    pub(crate) fn close(&self, reason: CloseReason) -> Option<CloseReason> {
        let mut selected = None;
        // The first request closes admission and fixes the terminal intent before
        // notifying the worker. Shutdown cannot downgrade an accepted finish.
        self.closed.send_if_modified(|closed| {
            if let Some(previous) = *closed {
                selected = Some(previous);
                return false;
            }
            // Check the active session and close admission under the same
            // write lock that publishes a handoff. Either can win, never both.
            self.observations.send_if_modified(|observation| {
                if reason == CloseReason::Finish && observation.session_id().is_none() {
                    return false;
                }
                selected = Some(reason);
                *closed = selected;
                Arc::make_mut(observation).begin_stopping();
                true
            })
        });
        selected
    }

    /// Wait until admitted blocking ingestion work has released its gate.
    pub(crate) async fn drain(&self) {
        let _idle = self.work.lock().await;
    }

    /// Reject a busy or stale request before scheduling expensive work.
    pub(crate) fn check_change(&self, expected: Option<SessionId>) -> Result<(), Error> {
        self.check_admission(&self.observations.borrow(), expected)
    }

    /// The same check under the observation write lock decides publication.
    fn check_admission(
        &self,
        view: &Observation,
        expected: Option<SessionId>,
    ) -> Result<(), Error> {
        if view.state() != SessionState::Open {
            return Err(Error::SessionClosed);
        }
        if view.session_id() != expected {
            return Err(Error::SessionConflict);
        }
        if self.upload.available_permits() == 0 {
            return Err(Error::SessionBusy);
        }
        Ok(())
    }

    // Publishing a new session and retiring one use the same commit point.
    // Capture and profiling did not block uploads: check both the upload
    // permit and the exact prefix again before exposing any of the new state.
    pub(crate) fn publish_session(
        &self,
        expected: Option<SessionId>,
        session: Option<PublishedSession>,
    ) -> Result<Arc<Observation>, Error> {
        let mut result = Err(Error::SessionBusy);
        self.observations.send_if_modified(|obs| {
            if let Err(error) = self.check_admission(obs, expected) {
                result = Err(error);
                return false;
            }
            if let Some(checkpoint) = session.as_ref().and_then(PublishedSession::checkpoint)
                && checkpoint != obs.processed()
            {
                return false;
            }
            Arc::make_mut(obs).replace_session(session);
            result = Ok(Arc::clone(obs));
            true
        });
        result
    }

    /// Capture input while admission is open. A new session needs a first
    /// calculation even for empty or previously analyzed evidence.
    pub(crate) fn capture(
        &self,
        after: Option<ProcessedCheckpoint>,
    ) -> Result<Option<ProfileCapture>, Error> {
        let state = self.state.lock().map_err(|_| Error::SketchPoisoned)?;

        if self.closed.borrow().is_some() || after.is_some_and(|p| state.processed.reads <= p.reads)
        {
            return Ok(None);
        }

        let capture = ProfileCapture::from_state(&state);
        drop(state);

        Ok(Some(capture))
    }

    /// Read the authoritative processed prefix under the scientific state lock.
    pub(crate) fn checkpoint(&self) -> Result<ProcessedCheckpoint, Error> {
        let state = self.state.lock().map_err(|_| Error::SketchPoisoned)?;
        Ok(state.processed)
    }

    /// Capture terminal input after admission closes and admitted work drains.
    /// Unlike periodic capture, this also captures an empty sample.
    pub(crate) fn capture_terminal(&self) -> Result<ProfileCapture, Error> {
        let state = self.state.lock().map_err(|_| Error::SketchPoisoned)?;
        Ok(ProfileCapture::from_state(&state))
    }

    pub(crate) fn extend(&self, sequences: &BinaryArray) -> Result<(), Status> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Status::failed_precondition("sketch state is poisoned"))?;
        let result = state.extend(sequences);
        self.observations.send_modify(|observation| {
            Arc::make_mut(observation).record_ingestion(state.processed, state.failure.as_ref());
        });
        drop(state);
        result
    }
}

impl ProcessedCheckpoint {
    fn advance<'a>(mut self, sequences: impl Iterator<Item = &'a [u8]>) -> Result<Self, Error> {
        for sequence in sequences {
            self.reads = self
                .reads
                .checked_add(1)
                .ok_or(Error::Overflow("processed reads"))?;

            let bases =
                u64::try_from(sequence.len()).map_err(|_| Error::Overflow("processed bases"))?;

            self.bases = self
                .bases
                .checked_add(bases)
                .ok_or(Error::Overflow("processed bases"))?;
        }

        Ok(self)
    }
}

impl ProfileCapture {
    fn from_state(state: &SketchState) -> Self {
        // Anchor cadence before copying, excluding blocking-pool and lock waits.
        // Preserve the marker map's iteration order, not duplicate history.
        Self {
            started_at: Instant::now(),
            sketch: state.sketcher.sketch().clone(),
            checkpoint: state.processed,
        }
    }
}

impl SketchState {
    fn new(sketcher: ReadSketcher) -> Self {
        Self {
            sketcher,
            processed: ProcessedCheckpoint::default(),
            failure: None,
        }
    }

    fn check(&self) -> Result<(), Status> {
        if let Some(error) = &self.failure {
            let message = format!("sketch ingestion stopped: {error}");

            return Err(Status::failed_precondition(message));
        }

        Ok(())
    }

    fn extend(&mut self, sequences: &BinaryArray) -> Result<(), Status> {
        self.check()?;

        // Protocol validation has already rejected every null sequence.
        let reads = || sequences.iter().flatten();

        // Check capacity before mutation so the checkpoint remains exact on failure.
        let complete = match self.processed.advance(reads()) {
            Ok(complete) => complete,
            Err(error) => {
                let status = Status::resource_exhausted(error.to_string());
                self.failure = Some(Arc::new(error));

                return Err(status);
            },
        };

        if let Err(error) = self.sketcher.extend(reads()) {
            let accepted = match &error {
                SketchError::InvalidRead { read_index }
                | SketchError::MarkerCountOverflow { read_index }
                | SketchError::ReadCountLimit { read_index } => *read_index,
                SketchError::InvalidParameters { .. } => 0,
            };

            let prefix = reads().take(accepted);
            self.processed = self
                .processed
                .advance(prefix)
                .map_err(|error| Status::internal(error.to_string()))?;

            let status = match &error {
                SketchError::MarkerCountOverflow { .. } | SketchError::ReadCountLimit { .. } => {
                    Status::resource_exhausted(error.to_string())
                },
                SketchError::InvalidParameters { .. } | SketchError::InvalidRead { .. } => {
                    Status::internal(error.to_string())
                },
            };

            // Record this inside the job: its response may already be cancelled.
            let failure = Error::Sketch(error);
            self.failure = Some(Arc::new(failure));

            return Err(status);
        }

        self.processed = complete;

        Ok(())
    }
}
