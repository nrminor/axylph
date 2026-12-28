use core::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock};

use arrow_array::BinaryArray;
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
    decode::FlightRecordBatchStream,
    error::FlightError,
    flight_descriptor::DescriptorType,
    flight_service_server::{FlightService, FlightServiceServer},
};
use arrow_ipc::MessageHeader;
use arrow_schema::Schema;
use futures_util::{Stream, StreamExt};
use sylph::{
    read_sketch::{ReadSketcher, SketchError},
    types::SequencesSketch,
};
use tokio::{
    sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore, watch},
    time::Instant,
};
use tonic::{Request, Response, Status, Streaming};

use crate::{
    Error, IngestionId, Limits, Observation, ProcessedCheckpoint, ProfileSnapshot, Progress,
    SessionId, SessionState, protocol,
};

type BoxStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

/// One sample's cumulative sketch, accepting one upload at a time.
///
/// Clones share the sketch and upload gate. Upload completion and disconnects
/// do not reset the sketch. State is in memory only and grows with the sample.
///
/// A fresh sketch-only receiver can report its processed prefix without a
/// profiler or a network connection:
///
/// ```
/// use axylph::{Error, Limits, Receiver};
/// use sylph::read_sketch::{ReadSketcher, SketchParams};
///
/// # fn main() -> Result<(), Error> {
/// let sketcher = ReadSketcher::new(
///     SketchParams::default(), "axylph".into(), Some("sample".into()),
/// )?;
/// let receiver = Receiver::new(Limits::default(), sketcher);
/// let status = receiver.ingestion_status();
/// assert_eq!(status.processed.reads(), 0);
/// assert_eq!(status.processed.bases(), 0);
/// assert!(status.ingestion_error.is_none());
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct Receiver {
    limits: Limits,
    ingestion: Arc<Ingestion>,
}

/// Coherent ingestion metadata, independent of scientific profile ownership.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct IngestionStatus {
    /// Exact totals for a completely processed prefix, including duplicates.
    pub processed: ProcessedCheckpoint,
    /// Recorded ingestion or worker failure, without discarding accepted totals.
    pub ingestion_error: Option<Arc<Error>>,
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
            state: Mutex::new(SketchState {
                sketcher,
                processed: ProcessedCheckpoint::default(),
                failure: None,
            }),
            work: Arc::new(AsyncMutex::new(())),
            closed: watch::channel(None).0,
            observations: watch::channel(Arc::default()).0,
        }
    }

    fn status(&self) -> IngestionStatus {
        let observation = self.observations.borrow();
        IngestionStatus {
            processed: observation.processed(),
            ingestion_error: observation.ingestion_error().cloned(),
        }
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

    fn admit_upload(&self) -> Result<Arc<OwnedSemaphorePermit>, Status> {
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

    fn identity(&self) -> Result<IngestionId, Error> {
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

    fn check_descriptor(&self, descriptor: &FlightDescriptor) -> Result<(), Status> {
        if descriptor.r#type != i32::from(DescriptorType::Cmd)
            || !descriptor.path.is_empty()
            || descriptor.cmd.len() != 16
        {
            return Err(Status::invalid_argument("invalid ingestion descriptor"));
        }

        let identity = self
            .identity()
            .map_err(|error| Status::internal(error.to_string()))?;

        if descriptor.cmd.as_ref() != identity.0 {
            return Err(Status::failed_precondition("ingestion identity mismatch"));
        }

        Ok(())
    }

    fn check_open(&self) -> Result<(), Status> {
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
        snapshot: Option<Arc<ProfileSnapshot>>,
        reference: Option<Arc<str>>,
    ) -> Result<Arc<Observation>, Error> {
        let mut result = Err(Error::SessionBusy);
        self.observations.send_if_modified(|obs| {
            if let Err(error) = self.check_admission(obs, expected) {
                result = Err(error);
                return false;
            }
            if let Some(snapshot) = &snapshot
                && snapshot.checkpoint() != obs.processed()
            {
                return false;
            }
            Arc::make_mut(obs).replace_session(snapshot, reference);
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

        let capture = state.capture();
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
        Ok(state.capture())
    }

    fn extend(&self, sequences: &BinaryArray) -> Result<(), Status> {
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

impl SketchState {
    fn capture(&self) -> ProfileCapture {
        // Anchor cadence before copying, excluding blocking-pool and lock waits.
        // Preserve the marker map's iteration order, not duplicate history.
        ProfileCapture {
            started_at: Instant::now(),
            sketch: self.sketcher.sketch().clone(),
            checkpoint: self.processed,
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

impl Receiver {
    /// Return the stable identity shared by this receiver's clones.
    ///
    /// Identity is not authentication and remains available after closure.
    ///
    /// ```
    /// # use axylph::{Error, Limits, Receiver};
    /// # use sylph::read_sketch::{ReadSketcher, SketchParams};
    /// # fn main() -> Result<(), Error> {
    /// let sketcher = ReadSketcher::new(SketchParams::default(), "sample".into(), None)?;
    /// let receiver = Receiver::new(Limits::default(), sketcher);
    /// assert_eq!(receiver.ingestion_id()?, receiver.clone().ingestion_id()?);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// Returns the memoized random-source error if identity generation fails.
    pub fn ingestion_id(&self) -> Result<IngestionId, Error> {
        self.ingestion.identity()
    }

    /// Read a coherent checkpoint and recorded failure without copying the sketch.
    /// The owned metadata retains no scientific profile rows and does not keep
    /// the ingestion lock held. Reading it does not schedule computation.
    #[must_use]
    pub fn ingestion_status(&self) -> IngestionStatus {
        self.ingestion.status()
    }

    /// Permanently close admission across clones and await admitted ingestion work.
    /// Does not wait for producer EOF, response delivery, or profiling completion.
    /// Repeated calls are safe; cancelling the wait does not reopen admission.
    ///
    /// For a session-backed receiver this requests shutdown, not finalization.
    /// An already accepted finish is honored, but closing first prevents a later
    /// finish. Use [`crate::Session::shutdown`] to also await session analysis.
    /// Completion means ingestion has drained, not that ingestion succeeded.
    pub async fn close_and_drain(&self) {
        self.ingestion.close(CloseReason::Shutdown);
        self.ingestion.drain().await;
    }

    /// Adopt a configured accumulator and limits for each incoming batch.
    ///
    /// All uploads belong to this one sample. Its parameters and identity come
    /// from `sketcher` and cannot be changed by clients.
    #[must_use]
    pub fn new(limits: Limits, sketcher: ReadSketcher) -> Self {
        let ingestion = Arc::new(Ingestion::new(sketcher));

        Self::from_ingestion(limits, ingestion)
    }

    pub(crate) const fn from_ingestion(limits: Limits, ingestion: Arc<Ingestion>) -> Self {
        Self { limits, ingestion }
    }

    /// Observe a consistent processed prefix on a blocking thread.
    ///
    /// The callback borrows the sketch without copying its marker map or
    /// resetting duplicate history. It may run between batches of an active
    /// upload; pending batches need not be included. Return an owned result.
    /// Keep the callback short and do not re-enter this receiver: ingestion
    /// waits for it to release the sketch lock.
    /// Dropping the future does not stop a submitted callback; it may still run
    /// and hold the lock after its caller has stopped waiting.
    ///
    /// # Errors
    /// Returns an error if the callback task panics or state has been poisoned.
    /// A scientific overflow still allows inspection of the accepted prefix.
    pub async fn inspect<T: Send + 'static>(
        &self,
        observe: impl FnOnce(&SequencesSketch) -> T + Send + 'static,
    ) -> Result<T, Error> {
        let ingestion = Arc::clone(&self.ingestion);
        tokio::task::spawn_blocking(move || {
            let state = ingestion.state.lock().map_err(|_| Error::SketchPoisoned)?;
            Ok(observe(state.sketcher.sketch()))
        })
        .await
        .map_err(Error::ReceiverTask)?
    }

    /// Build the router serving the Flight protocol.
    pub fn router(self) -> axum::Router {
        let service = FlightServiceServer::new(self)
            .max_decoding_message_size(protocol::MESSAGE_BYTES)
            .max_encoding_message_size(protocol::MESSAGE_BYTES);
        tonic::service::Routes::new(service).into_axum_router()
    }

    fn validate_message(&self, data: &FlightData, seen_schema: &mut bool) -> Result<(), Status> {
        if !data.app_metadata.is_empty() {
            return Err(Status::invalid_argument(
                "unexpected Flight metadata or descriptor",
            ));
        }

        let message = arrow_ipc::root_as_message(&data.data_header)
            .map_err(|_| Status::invalid_argument("invalid IPC message"))?;

        match message.header_type() {
            MessageHeader::Schema => {
                if *seen_schema {
                    return Err(Status::invalid_argument("multiple schemas"));
                }

                let schema = Schema::try_from(data)
                    .map_err(|_| Status::invalid_argument("invalid IPC schema"))?;

                if schema != *protocol::schema() {
                    return Err(Status::invalid_argument(
                        "expected the axylph version 0 read schema",
                    ));
                }

                if let Some(descriptor) = &data.flight_descriptor {
                    self.ingestion.check_descriptor(descriptor)?;
                }

                *seen_schema = true;
            },
            MessageHeader::RecordBatch => {
                if data.flight_descriptor.is_some() {
                    return Err(Status::invalid_argument("unexpected Flight descriptor"));
                }

                if !*seen_schema {
                    return Err(Status::invalid_argument("missing schema before batch"));
                }

                let batch = message
                    .header_as_record_batch()
                    .ok_or_else(|| Status::invalid_argument("invalid IPC batch"))?;

                if batch.compression().is_some() {
                    return Err(Status::invalid_argument("IPC compression is not supported"));
                }

                let rows = usize::try_from(batch.length())
                    .map_err(|_| Status::invalid_argument("invalid batch length"))?;

                if rows > self.limits.batch_reads {
                    return Err(Status::resource_exhausted("too many reads in one batch"));
                }
            },
            _ => return Err(Status::invalid_argument("unsupported IPC message")),
        }

        Ok(())
    }
}

#[tonic::async_trait]
impl FlightService for Receiver {
    type HandshakeStream = BoxStream<HandshakeResponse>;
    type ListFlightsStream = BoxStream<FlightInfo>;
    type DoGetStream = BoxStream<FlightData>;
    type DoPutStream = BoxStream<PutResult>;
    type DoExchangeStream = BoxStream<FlightData>;
    type DoActionStream = BoxStream<arrow_flight::Result>;
    type ListActionsStream = BoxStream<ActionType>;

    async fn handshake(
        &self,
        _: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Self::HandshakeStream>, Status> {
        Err(Status::unimplemented("handshake"))
    }

    async fn list_flights(
        &self,
        _: Request<Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
        Err(Status::unimplemented("list flights"))
    }

    async fn get_flight_info(
        &self,
        _: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        Err(Status::unimplemented("get flight info"))
    }

    async fn poll_flight_info(
        &self,
        _: Request<FlightDescriptor>,
    ) -> Result<Response<PollInfo>, Status> {
        Err(Status::unimplemented("poll flight info"))
    }

    async fn get_schema(
        &self,
        _: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        Err(Status::unimplemented("get schema"))
    }

    async fn do_get(&self, _: Request<Ticket>) -> Result<Response<Self::DoGetStream>, Status> {
        Err(Status::unimplemented("do get"))
    }

    async fn do_put(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        let task_error = |error| {
            let error = Error::ReceiverTask(error);

            Status::internal(error.to_string())
        };

        let permit = self.ingestion.admit_upload()?;
        let ingestion = Arc::clone(&self.ingestion);
        let check_permit = Arc::clone(&permit);
        let work = Arc::clone(&ingestion.work).lock_owned().await;
        ingestion.check_open()?;

        // Check even schema-only uploads, without waiting on a lock in Tokio.
        tokio::task::spawn_blocking(move || {
            let _permit = check_permit;
            let _work = work;

            ingestion
                .state
                .lock()
                .map_err(|_| Status::failed_precondition("sketch state is poisoned"))?
                .check()
        })
        .await
        .map_err(task_error)??;

        let ingestion = Arc::clone(&self.ingestion);
        let mut stopped = ingestion.subscribe_close();
        let limits = self.limits;
        let receiver = self.clone();
        let mut input = request.into_inner();

        let validated = async_stream::try_stream! {
            let mut seen_schema = false;

            while let Some(message) = input.next().await {
                let message = message.map_err(FlightError::from)?;
                receiver
                    .validate_message(&message, &mut seen_schema)
                    .map_err(FlightError::from)?;

                yield message;
            }

            if !seen_schema {
                let status = Status::invalid_argument("missing schema");
                Err(FlightError::from(status))?;
            }
        };

        let output = async_stream::try_stream! {
            let permit = permit;
            let mut batches = FlightRecordBatchStream::new_from_flight_data(validated);
            let mut progress = Progress::default();

            loop {
                ingestion.check_open()?;

                let batch = tokio::select! {
                    biased;
                    _ = stopped.changed() => {
                        Err(Status::unavailable("session read admission is closed"))
                    },
                    batch = batches.next() => Ok(batch),
                }?;

                let Some(batch) = batch else { break; };

                let batch = batch.map_err(|error| match error {
                    FlightError::Tonic(status) => *status,
                    other => Status::invalid_argument(other.to_string()),
                })?;

                let ingestion = Arc::clone(&ingestion);
                let work = Arc::clone(&ingestion.work).lock_owned().await;
                ingestion.check_open()?;

                // A queued or running batch keeps the gate if this stream is dropped.
                let batch_permit = Arc::clone(&permit);
                progress = tokio::task::spawn_blocking(move || {
                    let _permit = batch_permit;
                    let _work = work;
                    let (sequences, bases) = protocol::validate_batch(&batch, limits)?;
                    let next = progress.advance(batch.num_rows(), bases)?;
                    ingestion.extend(sequences)?;

                    Ok::<_, Status>(next)
                })
                .await
                .map_err(task_error)??;

                let metadata = serde_json::to_vec(&progress)
                    .map_err(|error| Status::internal(error.to_string()))?;

                yield PutResult { app_metadata: metadata.into() };
            }

            progress.complete = true;

            let metadata = serde_json::to_vec(&progress)
                .map_err(|error| Status::internal(error.to_string()))?;

            drop(permit);
            yield PutResult { app_metadata: metadata.into() };
        }
        .boxed();

        Ok(Response::new(output))
    }

    async fn do_exchange(
        &self,
        _: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        Err(Status::unimplemented("do exchange"))
    }

    async fn do_action(
        &self,
        flight_action: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        let action = flight_action.into_inner();

        if action.r#type != protocol::INGESTION_ID_ACTION {
            return Err(Status::unimplemented("do action"));
        }

        if !action.body.is_empty() {
            return Err(Status::invalid_argument(
                "ingestion identity action body must be empty",
            ));
        }

        let identity = self
            .ingestion_id()
            .map_err(|error| Status::internal(error.to_string()))?;

        let result = arrow_flight::Result {
            body: identity.0.to_vec().into(),
        };

        let results = futures_util::stream::once(async move { Ok(result) }).boxed();

        Ok(Response::new(results))
    }

    async fn list_actions(
        &self,
        _: Request<Empty>,
    ) -> Result<Response<Self::ListActionsStream>, Status> {
        let action = ActionType {
            r#type: protocol::INGESTION_ID_ACTION.to_owned(),
            description: "Discover the current ingestion identity".to_owned(),
        };

        let actions = futures_util::stream::once(async move { Ok(action) }).boxed();

        Ok(Response::new(actions))
    }
}
