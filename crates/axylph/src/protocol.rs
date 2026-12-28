use std::{
    collections::HashMap,
    sync::{Arc, OnceLock},
};

use arrow_array::{Array, BinaryArray, RecordBatch};
use arrow_flight::PutResult;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use serde::{Deserialize, Serialize};
use tonic::Status;

use crate::{Limits, Progress};

/// Maximum encoded Flight message size, including protocol overhead.
pub const MESSAGE_BYTES: usize = 4 * 1024 * 1024;

/// Flight action for discovering an ingestion identity.
pub const INGESTION_ID_ACTION: &str = "axylph.ingestion-id";

/// Opaque identity of one in-memory ingestion lifetime, not an authentication token.
///
/// Serde represents this as a fixed array of 16 bytes. Discovery alone does not
/// pin a client to an ingestion; use [`crate::Client::expect_ingestion`].
///
/// ```
/// use axylph::{Client, IngestionId};
///
/// fn resume(client: Client, saved: &str) -> serde_json::Result<Client> {
///     let expected: IngestionId = serde_json::from_str(saved)?;
///     Ok(client.expect_ingestion(expected))
/// }
/// ```
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct IngestionId(pub(crate) [u8; 16]);

/// Shared version-zero Arrow schema for read uploads.
pub fn schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    Arc::clone(SCHEMA.get_or_init(|| {
        let fields = vec![
            Field::new("id", DataType::Binary, false),
            Field::new("sequence", DataType::Binary, false),
            Field::new("quality", DataType::Binary, true),
        ];
        let metadata = HashMap::from([("axylph.version".to_owned(), "0".to_owned())]);
        let schema = Schema::new_with_metadata(fields, metadata);
        Arc::new(schema)
    }))
}

/// Validate a decoded batch before it can contribute to a sketch or a receipt.
pub fn validate_batch(batch: &RecordBatch, limits: Limits) -> Result<(&BinaryArray, u64), Status> {
    if batch.schema() != schema() {
        return Err(Status::invalid_argument(
            "expected the axylph version 0 read schema",
        ));
    }
    if batch.num_rows() > limits.batch_reads {
        return Err(Status::resource_exhausted("too many reads in one batch"));
    }
    let [ids, sequences, qualities] = batch.columns() else {
        return Err(Status::invalid_argument("expected three read columns"));
    };
    let [Some(ids), Some(sequences), Some(qualities)] =
        [ids, sequences, qualities].map(|column| column.as_any().downcast_ref::<BinaryArray>())
    else {
        return Err(Status::invalid_argument("expected binary read columns"));
    };
    if ids.null_count() != 0 || sequences.null_count() != 0 {
        return Err(Status::invalid_argument(
            "identifiers and sequences must not be null",
        ));
    }
    let mut bytes = 0usize;
    let mut bases = 0u64;
    for ((id, sequence), quality) in ids.iter().zip(sequences.iter()).zip(qualities.iter()) {
        let (Some(id), Some(sequence)) = (id, sequence) else {
            return Err(Status::invalid_argument("missing read data"));
        };
        read::validate(id, sequence, quality)?;

        let lengths = [id.len(), sequence.len(), quality.map_or(0, <[u8]>::len)];
        bytes = lengths
            .into_iter()
            .try_fold(bytes, usize::checked_add)
            .ok_or_else(|| Status::resource_exhausted("batch size overflow"))?;

        let length = u64::try_from(sequence.len())
            .map_err(|_| Status::resource_exhausted("sequence too long"))?;
        bases = bases
            .checked_add(length)
            .ok_or_else(|| Status::resource_exhausted("base count overflow"))?;
    }
    if bytes > limits.batch_bytes {
        return Err(Status::resource_exhausted(
            "too many decoded bytes in one batch",
        ));
    }
    Ok((sequences, bases))
}

mod read {
    use tonic::Status;

    pub(super) fn validate(
        id: &[u8],
        sequence: &[u8],
        quality: Option<&[u8]>,
    ) -> Result<(), Status> {
        const IUPAC: &[u8] = b"ACGTURYSWKMBDHVNacgturyswkmbdhvn";

        if id.is_empty() || sequence.is_empty() || !sequence.iter().all(|base| IUPAC.contains(base))
        {
            return Err(Status::invalid_argument(
                "reads need an identifier and nonempty IUPAC nucleotide letters",
            ));
        }

        let Some(quality) = quality else {
            return Ok(());
        };
        if quality.len() != sequence.len() || !quality.iter().all(|q| (33..=126).contains(q)) {
            return Err(Status::invalid_argument(
                "quality must have one printable Phred+33 byte per base",
            ));
        }

        Ok(())
    }
}

impl Progress {
    /// Serialize a validated progress update or the terminal receipt.
    pub(crate) fn receipt(self) -> Result<PutResult, Status> {
        let metadata = serde_json::to_vec(&self).map_err(|error| {
            let mut status = Status::internal("could not encode upload receipt");
            status.set_source(Arc::new(error));
            status
        })?;
        Ok(PutResult {
            app_metadata: metadata.into(),
        })
    }

    /// Return prospective receipt totals for a validated batch.
    pub(crate) fn advance(self, rows: usize, bases: u64) -> Result<Self, Status> {
        let rows =
            u64::try_from(rows).map_err(|_| Status::resource_exhausted("read count overflow"))?;
        let reads = self
            .reads
            .checked_add(rows)
            .ok_or_else(|| Status::resource_exhausted("read count overflow"))?;
        let bases = self
            .bases
            .checked_add(bases)
            .ok_or_else(|| Status::resource_exhausted("base count overflow"))?;
        Ok(Self {
            reads,
            bases,
            ..self
        })
    }
}
