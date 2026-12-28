//! One schema (optionally guarded), then uncompressed record batches.

use core::error::Error;
use std::sync::Arc;

use arrow_flight::{
    FlightData, FlightDescriptor, decode::FlightRecordBatchStream, error::FlightError,
    flight_descriptor::DescriptorType,
};
use arrow_ipc::{Message, MessageHeader};
use arrow_schema::Schema;
use tonic::{Status, Streaming};

use crate::{Limits, ingestion::Ingestion, protocol};

// Arrow disables FlatBuffers' std feature, so its verifier error has
// Display but no Error impl. Keep the original value in the source chain.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct InvalidHeader<T>(T);

pub(super) fn batches(
    mut input: Streaming<FlightData>,
    ingestion: Arc<Ingestion>,
    limits: Limits,
) -> FlightRecordBatchStream {
    let validated = async_stream::try_stream! {
        let first = input.message().await?
            .ok_or_else(|| Status::invalid_argument("missing schema"))?;
        check_schema(&first, &ingestion)?;
        yield first;

        while let Some(batch) = input.message().await? {
            check_batch(&batch, limits)?;
            yield batch;
        }
    };

    FlightRecordBatchStream::new_from_flight_data(validated)
}

fn header(data: &FlightData) -> Result<Message<'_>, Status> {
    if !data.app_metadata.is_empty() {
        return Err(Status::invalid_argument(
            "unexpected Flight metadata or descriptor",
        ));
    }
    arrow_ipc::root_as_message(&data.data_header)
        .map_err(|error| invalid("invalid IPC message", InvalidHeader(error)))
}

fn check_schema(data: &FlightData, ingestion: &Ingestion) -> Result<(), Status> {
    match header(data)?.header_type() {
        MessageHeader::Schema => {},
        MessageHeader::RecordBatch if data.flight_descriptor.is_some() => {
            return Err(Status::invalid_argument("unexpected Flight descriptor"));
        },
        MessageHeader::RecordBatch => {
            return Err(Status::invalid_argument("missing schema before batch"));
        },
        _ => return Err(Status::invalid_argument("unsupported IPC message")),
    }

    let schema = Schema::try_from(data).map_err(|error| invalid("invalid IPC schema", error))?;
    if schema != *protocol::schema() {
        return Err(Status::invalid_argument(
            "expected the axylph version 0 read schema",
        ));
    }

    if let Some(descriptor) = &data.flight_descriptor {
        check_descriptor(descriptor, ingestion)?;
    }

    Ok(())
}

fn check_descriptor(descriptor: &FlightDescriptor, ingestion: &Ingestion) -> Result<(), Status> {
    if descriptor.r#type != i32::from(DescriptorType::Cmd)
        || !descriptor.path.is_empty()
        || descriptor.cmd.len() != 16
    {
        return Err(Status::invalid_argument("invalid ingestion descriptor"));
    }

    let identity = ingestion
        .identity()
        .map_err(|error| Status::internal(error.to_string()))?;
    if descriptor.cmd.as_ref() != identity.0 {
        return Err(Status::failed_precondition("ingestion identity mismatch"));
    }

    Ok(())
}

fn check_batch(data: &FlightData, limits: Limits) -> Result<(), Status> {
    let message = header(data)?;
    match message.header_type() {
        MessageHeader::RecordBatch => {},
        MessageHeader::Schema => return Err(Status::invalid_argument("multiple schemas")),
        _ => return Err(Status::invalid_argument("unsupported IPC message")),
    }
    if data.flight_descriptor.is_some() {
        return Err(Status::invalid_argument("unexpected Flight descriptor"));
    }

    let batch = message
        .header_as_record_batch()
        .ok_or_else(|| Status::invalid_argument("invalid IPC batch"))?;
    if batch.compression().is_some() {
        return Err(Status::invalid_argument("IPC compression is not supported"));
    }

    let rows =
        usize::try_from(batch.length()).map_err(|error| invalid("invalid batch length", error))?;
    if rows > limits.batch_reads {
        return Err(Status::resource_exhausted("too many reads in one batch"));
    }

    Ok(())
}

pub(super) fn decode_error(error: FlightError) -> Status {
    match error {
        FlightError::Tonic(status) => *status,
        other => invalid("invalid IPC batch", other),
    }
}

// Tonic keeps the source local. Only the fixed message belongs on the wire.
fn invalid(message: &'static str, source: impl Error + Send + Sync + 'static) -> Status {
    let mut status = Status::invalid_argument(message);
    status.set_source(Arc::new(source));
    status
}
