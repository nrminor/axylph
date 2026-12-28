//! Flight endpoint for a single sample.

mod ipc;

use core::pin::Pin;
use std::sync::Arc;

use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
    flight_service_server::{FlightService, FlightServiceServer},
};
use futures_util::{Stream, StreamExt};
use sylph::{read_sketch::ReadSketcher, types::SequencesSketch};
use tonic::{Request, Response, Status, Streaming};

use crate::{
    Error, IngestionId, IngestionStatus, Limits, Progress,
    ingestion::{CloseReason, Ingestion},
    protocol,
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
    ///
    /// ```
    /// # use axylph::{Error, Limits, Receiver};
    /// # use sylph::read_sketch::{ReadSketcher, SketchParams};
    /// # let sketcher = ReadSketcher::new(SketchParams::default(), "sample".into(), None)?;
    /// # let receiver = Receiver::new(Limits::default(), sketcher);
    /// let status = receiver.ingestion_status();
    /// assert_eq!(status.processed.reads(), 0);
    /// assert!(status.ingestion_error.is_none());
    /// # Ok::<(), Error>(())
    /// ```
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
    ///
    /// ```
    /// # use axylph::{Error, Limits, Receiver};
    /// # use sylph::read_sketch::{ReadSketcher, SketchParams};
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Error> {
    /// # let sketcher = ReadSketcher::new(SketchParams::default(), "sample".into(), None)?;
    /// # let receiver = Receiver::new(Limits::default(), sketcher);
    /// let other = receiver.clone();
    /// receiver.close_and_drain().await;
    /// other.close_and_drain().await;
    /// assert_eq!(other.ingestion_status().processed.reads(), 0);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn close_and_drain(&self) {
        self.ingestion.close(CloseReason::Shutdown);
        self.ingestion.drain().await;
    }

    /// Adopt a configured accumulator and limits for each incoming batch.
    ///
    /// All uploads belong to this one sample. Its parameters and identity come
    /// from `sketcher` and cannot be changed by clients.
    ///
    /// ```
    /// use axylph::{Limits, Receiver};
    /// use sylph::read_sketch::{ReadSketcher, SketchParams};
    ///
    /// let sketcher = ReadSketcher::new(SketchParams::default(), "lake".into(), None)?;
    /// let receiver = Receiver::new(Limits::new(4096, 32)?, sketcher);
    /// # Ok::<(), axylph::Error>(())
    /// ```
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
    /// ```
    /// # use axylph::{Error, Limits, Receiver};
    /// # use sylph::read_sketch::{ReadSketcher, SketchParams};
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Error> {
    /// # let sketcher = ReadSketcher::new(SketchParams::default(), "sample".into(), None)?;
    /// # let receiver = Receiver::new(Limits::default(), sketcher);
    /// let markers = receiver.inspect(|sketch| sketch.kmer_counts.len()).await?;
    /// assert_eq!(markers, 0);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// Returns an error if the callback task panics or state has been poisoned.
    /// A scientific overflow still allows inspection of the accepted prefix.
    pub async fn inspect<T: Send + 'static>(
        &self,
        observe: impl FnOnce(&SequencesSketch) -> T + Send + 'static,
    ) -> Result<T, Error> {
        let ingestion = Arc::clone(&self.ingestion);
        tokio::task::spawn_blocking(move || ingestion.inspect(observe))
            .await
            .map_err(Error::ReceiverTask)?
    }

    /// Build the router serving the Flight protocol.
    ///
    /// ```
    /// # use axylph::{Error, Limits, Receiver};
    /// # use sylph::read_sketch::{ReadSketcher, SketchParams};
    /// # let sketcher = ReadSketcher::new(SketchParams::default(), "sample".into(), None)?;
    /// # let receiver = Receiver::new(Limits::default(), sketcher);
    /// let router = receiver.clone().router();
    /// let app = axum::Router::new().merge(router);
    /// # Ok::<(), Error>(())
    /// ```
    pub fn router(self) -> axum::Router {
        let service = FlightServiceServer::new(self)
            .max_decoding_message_size(protocol::MESSAGE_BYTES)
            .max_encoding_message_size(protocol::MESSAGE_BYTES);
        tonic::service::Routes::new(service).into_axum_router()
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
        let ingestion = Arc::clone(&self.ingestion);
        let permit = ingestion.admit_upload()?;

        // Check even a schema-only upload without taking the sketch lock in Tokio.
        ingestion.submit(&permit, Ingestion::check_sketch).await?;

        let mut stopped = ingestion.subscribe_close();
        let limits = self.limits;
        let input = request.into_inner();
        let mut batches = ipc::batches(input, Arc::clone(&ingestion), limits);

        let output = async_stream::try_stream! {
            let mut progress = Progress::default();

            loop {
                ingestion.check_open()?;
                let batch = tokio::select! {
                    biased;
                    _ = stopped.changed() => Err(Status::unavailable("session read admission is closed")),
                    batch = batches.next() => Ok(batch),
                }?;
                let Some(batch) = batch else { break; };
                let batch = batch.map_err(ipc::decode_error)?;

                progress = ingestion.submit(&permit, move |sample| {
                    let (sequences, bases) = protocol::validate_batch(&batch, limits)?;
                    let next = progress.advance(batch.num_rows(), bases)?;
                    sample.extend(sequences)?;
                    Ok(next)
                }).await?;

                yield progress.receipt()?;
            }

            progress.complete = true;
            let receipt = progress.receipt()?;
            drop(permit);
            yield receipt;
        };

        Ok(Response::new(output.boxed()))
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
