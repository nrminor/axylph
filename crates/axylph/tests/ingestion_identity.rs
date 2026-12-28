//! Receiver identity discovery and fail-closed upload admission over real Flight.

use core::{future::Future, time::Duration};
use std::{collections::HashMap, io::Cursor, path::Path, sync::Arc};

use arrow_array::{ArrayRef, BinaryArray, RecordBatch};
use arrow_flight::{
    Action, FlightClient, FlightData, FlightDescriptor, encode::FlightDataEncoderBuilder,
    error::FlightError,
};
use arrow_schema::{DataType, Field, Schema};
use axylph::{Client, Error, IngestionId, Limits, Progress, Receiver, Server};
use color_eyre::eyre::{Result, ensure, eyre};
use futures_util::{TryStreamExt, stream};
use sylph::{
    profile::{ProfileOptions, Profiler},
    read_sketch::{Deduplication, ReadSketcher, SketchParams},
};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    time::timeout,
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, transport::Endpoint};

const DEADLINE: Duration = Duration::from_secs(10);
const FIRST: &[u8] = b"@one\nACGT\n+\nIIII\n@two\nGGA\n+\n!!!\n";
const SECOND: &[u8] = b"@three\nTT\n+\nII\n";

fn receiver() -> Result<Receiver> {
    let params = SketchParams {
        c: 1,
        k: 31,
        deduplication: Deduplication::Exact,
    };
    let sketcher = ReadSketcher::new(params, "identity.fastq".to_owned(), None)?;
    Ok(Receiver::new(Limits::default(), sketcher))
}

async fn exercise(receiver: &Receiver, endpoint: String) -> Result<()> {
    let identity: IngestionId = receiver.ingestion_id()?;
    ensure!(
        receiver.clone().ingestion_id()? == identity,
        "receiver clones must share an ingestion identity"
    );
    let other = self::receiver()?;
    let other_identity = other.ingestion_id()?;
    ensure!(
        other_identity != identity,
        "independent receivers must have distinct ingestion identities"
    );
    let client = Client::new(endpoint.clone(), Limits::default());
    ensure!(
        client.ingestion_id().await? == identity,
        "Flight discovery must agree with the local receiver"
    );
    let client = client.expect_ingestion(identity);
    let first = client.send(Cursor::new(FIRST), |_| {}).await?;
    ensure!(
        first
            == Progress {
                reads: 2,
                bases: 7,
                complete: true
            },
        "matching upload receipt: {first:?}"
    );
    let before = receiver.ingestion_status();
    ensure!(
        before.processed.reads() == 2 && before.processed.bases() == 7,
        "matching upload must process exactly two reads and seven bases"
    );
    let mut updates = Vec::new();
    let wrong_identity_client =
        Client::new(endpoint, Limits::default()).expect_ingestion(other_identity);
    let rejected = wrong_identity_client
        .send(Cursor::new(SECOND), |progress| updates.push(progress))
        .await;
    ensure!(
        matches!(
            &rejected,
            Err(Error::Flight(FlightError::Tonic(status)))
                if status.code() == Code::FailedPrecondition
        ),
        "wrong identity must fail admission with FailedPrecondition: {rejected:?}"
    );
    ensure!(
        updates.is_empty(),
        "rejected upload reported progress: {updates:?}"
    );
    let after = receiver.ingestion_status();
    ensure!(
        after.processed.reads() == 2 && after.processed.bases() == 7,
        "wrong identity must not add any processed reads or bases"
    );
    ensure!(
        after.ingestion_error.is_none(),
        "admission rejection must not poison ingestion: {:?}",
        after.ingestion_error
    );
    let second = client.send(Cursor::new(SECOND), |_| {}).await?;
    ensure!(
        second
            == Progress {
                reads: 1,
                bases: 2,
                complete: true
            },
        "matching upload after rejection: {second:?}"
    );
    let final_status = receiver.ingestion_status();
    ensure!(
        final_status.processed.reads() == 3 && final_status.processed.bases() == 9,
        "matching upload after rejection must remain accepted"
    );
    Ok(())
}

#[tokio::test]
async fn discovers_stable_identity_and_rejects_wrong_ingestion_without_accepting_reads()
-> Result<()> {
    let receiver = receiver()?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    serve_during(listener, &receiver, exercise(&receiver, endpoint)).await
}

async fn serve_during<T>(
    listener: TcpListener,
    receiver: &Receiver,
    exercise: impl Future<Output = Result<T>>,
) -> Result<T> {
    let router = receiver.clone().router();
    let (shutdown, stopped) = oneshot::channel::<()>();
    let mut server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
    });
    // Clean up the listener even when the exercise fails or reaches its deadline.
    let outcome = timeout(DEADLINE, exercise).await;
    drop(shutdown);
    let cleanup = timeout(DEADLINE, &mut server).await;
    if cleanup.is_err() {
        server.abort();
        let _ = timeout(DEADLINE, server).await;
    }
    let value = outcome??;
    cleanup???;
    Ok(value)
}

#[tokio::test]
async fn replacement_at_same_address_rejects_old_pin_and_accepts_fresh_discovery() -> Result<()> {
    let first = receiver()?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let endpoint = format!("http://{address}");
    let client = Client::new(endpoint.clone(), Limits::default());
    let old_identity =
        serve_during(listener, &first, async { Ok(client.ingestion_id().await?) }).await?;

    // Await full listener shutdown before rebinding the exact same address.
    let replacement = receiver()?;
    let listener = TcpListener::bind(address).await?;
    serve_during(listener, &replacement, async {
        let stale_client = client.expect_ingestion(old_identity);
        let mut updates = Vec::new();
        let rejected = stale_client
            .send(Cursor::new(FIRST), |progress| updates.push(progress))
            .await;
        ensure!(
            matches!(&rejected, Err(Error::Flight(FlightError::Tonic(status)))
                if status.code() == Code::FailedPrecondition),
            "replacement accepted old identity: {rejected:?}"
        );
        ensure!(
            updates.is_empty(),
            "stale upload reported progress: {updates:?}"
        );
        let status = replacement.ingestion_status();
        ensure!(
            status.processed.reads() == 0 && status.processed.bases() == 0,
            "stale pin must not contribute reads to replacement"
        );
        let fresh_client = Client::new(endpoint, Limits::default());
        let fresh_identity = fresh_client.ingestion_id().await?;
        ensure!(
            fresh_identity != old_identity,
            "replacement reused identity"
        );
        let fresh_client = fresh_client.expect_ingestion(fresh_identity);
        let progress = fresh_client.send(Cursor::new(FIRST), |_| {}).await?;
        ensure!(
            progress
                == Progress {
                    reads: 2,
                    bases: 7,
                    complete: true
                },
            "freshly pinned upload receipt: {progress:?}"
        );
        let status = replacement.ingestion_status();
        ensure!(
            status.processed.reads() == 2 && status.processed.bases() == 7,
            "fresh upload must contribute exactly two reads and seven bases"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn empty_upload_still_requires_matching_identity() -> Result<()> {
    let receiver = receiver()?;
    let other = self::receiver()?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    serve_during(listener, &receiver, async {
        let client = Client::new(endpoint.clone(), Limits::default());
        let identity = client.ingestion_id().await?;
        let matching_client = client.expect_ingestion(identity);
        let mut updates = Vec::new();
        let progress = matching_client
            .send(Cursor::new(b""), |progress| updates.push(progress))
            .await?;
        let expected = Progress {
            reads: 0,
            bases: 0,
            complete: true,
        };
        ensure!(progress == expected, "empty upload receipt: {progress:?}");
        ensure!(updates == [expected], "empty upload progress: {updates:?}");

        let wrong_client =
            Client::new(endpoint, Limits::default()).expect_ingestion(other.ingestion_id()?);
        updates.clear();
        let rejected = wrong_client
            .send(Cursor::new(b""), |progress| updates.push(progress))
            .await;
        ensure!(
            matches!(&rejected, Err(Error::Flight(FlightError::Tonic(status)))
                if status.code() == Code::FailedPrecondition),
            "schema-only upload bypassed identity admission: {rejected:?}"
        );
        ensure!(
            updates.is_empty(),
            "wrong empty upload progress: {updates:?}"
        );
        let status = receiver.ingestion_status();
        ensure!(
            status.processed.reads() == 0
                && status.processed.bases() == 0
                && status.ingestion_error.is_none(),
            "empty uploads must not alter scientific counters or poison ingestion"
        );
        let accepted = matching_client.send(Cursor::new(SECOND), |_| {}).await?;
        ensure!(
            accepted
                == Progress {
                    reads: 1,
                    bases: 2,
                    complete: true
                },
            "matching upload after empty rejection: {accepted:?}"
        );
        Ok(())
    })
    .await
}

async fn encoded_read() -> Result<(FlightData, FlightData)> {
    let fields = vec![
        Field::new("id", DataType::Binary, false),
        Field::new("sequence", DataType::Binary, false),
        Field::new("quality", DataType::Binary, true),
    ];
    // Arrow schema metadata is required and is distinct from Flight app_metadata.
    let metadata = HashMap::from([("axylph.version".to_owned(), "0".to_owned())]);
    let schema = Arc::new(Schema::new_with_metadata(fields, metadata));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(BinaryArray::from_vec(vec![b"three"])),
        Arc::new(BinaryArray::from_vec(vec![b"TT"])),
        Arc::new(BinaryArray::from_vec(vec![b"II"])),
    ];
    let batch = RecordBatch::try_new(schema, columns)?;
    let encoded = FlightDataEncoderBuilder::new().build(stream::iter([Ok(batch)]));
    let messages: Vec<_> = encoded.try_collect().await?;
    ensure!(
        messages.len() == 2,
        "expected one schema and one record batch"
    );
    let mut messages = messages.into_iter();
    let schema = messages.next().ok_or_else(|| eyre!("missing schema"))?;
    let batch = messages
        .next()
        .ok_or_else(|| eyre!("missing record batch"))?;
    Ok((schema, batch))
}

async fn raw_identity(client: &mut FlightClient) -> Result<Vec<u8>> {
    let action = Action {
        r#type: "axylph.ingestion-id".to_owned(),
        body: Vec::new().into(),
    };
    let responses: Vec<_> = client.do_action(action).await?.try_collect().await?;
    ensure!(
        responses.len() == 1,
        "discovery must return exactly one response"
    );
    let response = responses
        .into_iter()
        .next()
        .ok_or_else(|| eyre!("missing identity"))?;
    ensure!(
        response.len() == 16,
        "identity must contain exactly 16 bytes"
    );
    Ok(response.to_vec())
}

fn invalid_uploads(
    schema: &FlightData,
    batch: &FlightData,
    matching: &FlightDescriptor,
) -> Vec<(String, Vec<FlightData>)> {
    let mut cases = vec![
        ("no messages".to_owned(), Vec::new()),
        ("missing schema".to_owned(), vec![batch.clone()]),
        (
            "second schema".to_owned(),
            vec![schema.clone(), schema.clone()],
        ),
        ("invalid IPC header".to_owned(), vec![FlightData::default()]),
    ];
    for length in [0, 1, 15, 17, 32] {
        let mut malformed = schema.clone();
        malformed.flight_descriptor = Some(FlightDescriptor::new_cmd(vec![0; length]));
        cases.push((
            format!("CMD length {length}"),
            vec![malformed, batch.clone()],
        ));
    }
    for kind in [0, 1, 99] {
        let mut descriptor = matching.clone();
        descriptor.r#type = kind;
        if kind == 1 {
            descriptor.cmd = Vec::new().into();
            descriptor.path = vec!["unexpected".to_owned()];
        }
        let mut malformed = schema.clone();
        malformed.flight_descriptor = Some(descriptor);
        cases.push((
            format!("descriptor type {kind}"),
            vec![malformed, batch.clone()],
        ));
    }
    let mut descriptor = matching.clone();
    descriptor.path = vec!["unexpected".to_owned()];
    let mut malformed = schema.clone();
    malformed.flight_descriptor = Some(descriptor);
    cases.push(("CMD with path".to_owned(), vec![malformed, batch.clone()]));
    let mut guarded = schema.clone();
    guarded.flight_descriptor = Some(matching.clone());
    let mut later = batch.clone();
    later.flight_descriptor = Some(matching.clone());
    cases.push(("later descriptor".to_owned(), vec![guarded.clone(), later]));
    let mut metadata_schema = guarded.clone();
    metadata_schema.app_metadata = b"forbidden".to_vec().into();
    cases.push((
        "schema app_metadata".to_owned(),
        vec![metadata_schema, batch.clone()],
    ));
    let mut metadata_batch = batch.clone();
    metadata_batch.app_metadata = b"forbidden".to_vec().into();
    cases.push((
        "batch app_metadata".to_owned(),
        vec![guarded, metadata_batch],
    ));
    cases
}

#[tokio::test]
async fn a_batch_with_fewer_columns_than_announced_keeps_decoder_details_local() -> Result<()> {
    let receiver = receiver()?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    serve_during(listener, &receiver, async {
        let channel = Endpoint::from_shared(endpoint)?.connect().await?;
        let mut client = FlightClient::new(channel);
        let (schema, _) = encoded_read().await?;

        // Both messages are valid IPC in isolation, but this batch cannot
        // be decoded under the three-column upload schema.
        let ids: ArrayRef = Arc::new(BinaryArray::from_vec(vec![b"one"]));
        let batch = RecordBatch::try_from_iter([("id", ids)])?;
        let encoded = FlightDataEncoderBuilder::new().build(stream::iter([Ok(batch)]));
        let mut messages: Vec<_> = encoded.try_collect().await?;
        ensure!(messages.len() == 2);
        let batch = messages
            .pop()
            .ok_or_else(|| eyre!("missing one-column batch"))?;

        let mut replies = client.do_put(stream::iter([Ok(schema), Ok(batch)])).await?;
        let reply = replies.try_next().await;
        ensure!(
            matches!(&reply, Err(FlightError::Tonic(status))
                if status.code() == Code::InvalidArgument && status.message() == "invalid IPC batch"),
            "expected a redacted decoding failure, got {reply:?}"
        );
        ensure!(receiver.ingestion_status().processed.reads() == 0);
        Ok(())
    }).await
}

#[tokio::test]
async fn rejects_malformed_descriptors_and_flight_metadata_without_processing_reads() -> Result<()>
{
    let receiver = receiver()?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    serve_during(listener, &receiver, async {
        let channel = Endpoint::from_shared(endpoint)?.connect().await?;
        let mut client = FlightClient::new(channel);
        let identity = raw_identity(&mut client).await?;
        let descriptor = FlightDescriptor::new_cmd(identity);
        let (mut schema, batch) = encoded_read().await?;
        for (name, messages) in invalid_uploads(&schema, &batch, &descriptor) {
            let input = stream::iter(messages.into_iter().map(Ok));
            let outcome = match client.do_put(input).await {
                Ok(responses) => responses.try_collect::<Vec<_>>().await,
                Err(error) => Err(error),
            };
            ensure!(
                matches!(&outcome, Err(FlightError::Tonic(status))
                    if status.code() == Code::InvalidArgument),
                "{name} must fail with InvalidArgument: {outcome:?}"
            );
            let status = receiver.ingestion_status();
            ensure!(
                status.processed.reads() == 0
                    && status.processed.bases() == 0
                    && status.ingestion_error.is_none(),
                "{name} changed ingestion counters or poisoned ingestion"
            );
        }
        schema.flight_descriptor = Some(descriptor);
        let input = stream::iter([Ok(schema), Ok(batch)]);
        let receipts: Vec<_> = client.do_put(input).await?.try_collect().await?;
        let final_receipt = receipts
            .last()
            .ok_or_else(|| eyre!("missing upload receipt"))?;
        let progress: Progress = serde_json::from_slice(&final_receipt.app_metadata)?;
        ensure!(
            progress
                == Progress {
                    reads: 1,
                    bases: 2,
                    complete: true
                },
            "valid guarded upload after malformed requests: {progress:?}"
        );
        let status = receiver.ingestion_status();
        ensure!(
            status.processed.reads() == 1 && status.processed.bases() == 2,
            "valid guarded schema metadata must remain accepted"
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn discovery_lists_one_action_requires_empty_body_and_does_not_ingest() -> Result<()> {
    let receiver = receiver()?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    serve_during(listener, &receiver, async {
        let channel = Endpoint::from_shared(endpoint.clone())?.connect().await?;
        let mut client = FlightClient::new(channel);
        let actions: Vec<_> = client.list_actions().await?.try_collect().await?;
        ensure!(
            actions.len() == 1,
            "expected exactly one listed action: {actions:?}"
        );
        let action = actions
            .first()
            .ok_or_else(|| eyre!("missing listed action"))?;
        ensure!(
            action.r#type == "axylph.ingestion-id" && !action.description.is_empty(),
            "discovery action must be listed and described: {action:?}"
        );
        let identity = raw_identity(&mut client).await?;
        ensure!(
            raw_identity(&mut client).await? == identity,
            "repeated read-only discovery changed identity"
        );
        for (kind, body, expected) in [
            (
                "axylph.ingestion-id",
                b"x".as_slice(),
                Code::InvalidArgument,
            ),
            (
                "axylph.ingestion-id",
                b"{}".as_slice(),
                Code::InvalidArgument,
            ),
            ("axylph.unknown", b"".as_slice(), Code::Unimplemented),
            ("", b"".as_slice(), Code::Unimplemented),
        ] {
            let action = Action {
                r#type: kind.to_owned(),
                body: body.to_vec().into(),
            };
            let outcome = match client.do_action(action).await {
                Ok(responses) => responses.try_collect::<Vec<_>>().await,
                Err(error) => Err(error),
            };
            ensure!(
                matches!(&outcome, Err(FlightError::Tonic(status))
                    if status.code() == expected),
                "action {kind:?} with body {body:?}: {outcome:?}"
            );
            let status = receiver.ingestion_status();
            ensure!(
                status.processed.reads() == 0
                    && status.processed.bases() == 0
                    && status.ingestion_error.is_none(),
                "discovery actions must be read-only"
            );
        }
        ensure!(
            raw_identity(&mut client).await? == identity,
            "rejected actions changed identity"
        );
        let uploader = Client::new(endpoint, Limits::default());
        let identity = uploader.ingestion_id().await?;
        let uploader = uploader.expect_ingestion(identity);
        let progress = uploader.send(Cursor::new(SECOND), |_| {}).await?;
        ensure!(
            progress
                == Progress {
                    reads: 1,
                    bases: 2,
                    complete: true
                },
            "discovery must leave guarded admission usable: {progress:?}"
        );
        Ok(())
    })
    .await
}

#[test]
fn ingestion_identity_serde_is_exactly_sixteen_bytes() -> Result<()> {
    let bytes: [u8; 16] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 255];
    let json = serde_json::to_value(bytes)?;
    let identity: IngestionId = serde_json::from_value(json.clone())?;
    ensure!(
        serde_json::to_value(identity)? == json,
        "identity byte representation changed"
    );
    let roundtrip: IngestionId = serde_json::from_str(&serde_json::to_string(&identity)?)?;
    ensure!(
        roundtrip == identity,
        "identity serde roundtrip changed bytes"
    );
    for length in [0, 15, 17] {
        let invalid = serde_json::to_value(vec![0_u8; length])?;
        ensure!(
            serde_json::from_value::<IngestionId>(invalid).is_err(),
            "accepted identity array length {length}"
        );
    }
    for invalid_byte in [-1, 256] {
        let mut invalid = vec![0; 15];
        invalid.push(invalid_byte);
        let invalid = serde_json::to_value(invalid)?;
        ensure!(
            serde_json::from_value::<IngestionId>(invalid).is_err(),
            "accepted out-of-range byte {invalid_byte}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn upload_receipts_are_not_session_boundaries() -> Result<()> {
    let load = |name: &str| {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/profile")
            .join(name);
        Profiler::open_syldb(path, ProfileOptions::default(), 1)
    };
    let server = Server::builder()
        .sample_name("identity")
        .c(20)
        .refresh_interval(Duration::from_secs(60))
        .profiler(load("reference.syldb")?)
        .start()?;

    let a = server
        .current()
        .session_id()
        .ok_or_else(|| eyre!("missing startup session"))?;
    let receiver = server.receiver();
    let identity = receiver.ingestion_id()?;

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?);
    let result = serve_during(listener, &receiver, async {
        let channel = Endpoint::from_shared(endpoint)?.connect().await?;
        let mut client = FlightClient::new(channel);
        let (mut schema, batch) = encoded_read().await?;
        schema.flight_descriptor =
            Some(FlightDescriptor::new_cmd(raw_identity(&mut client).await?));
        let (sender, input) = mpsc::channel(2);
        sender.try_send(Ok(schema))?;
        sender.try_send(Ok(batch.clone()))?;
        let mut replies = client.do_put(ReceiverStream::new(input)).await?;
        let partial = replies
            .try_next()
            .await?
            .ok_or_else(|| eyre!("no batch receipt"))?;
        let progress: Progress = serde_json::from_slice(&partial.app_metadata)?;
        ensure!(!progress.complete && progress.reads == 1);

        // Keep the stream open while both requests resolve. Neither can wait
        // for EOF, revoke admission, or change the profiler behind this upload.
        ensure!(matches!(
            server.handoff(a, load("b.syldb")?).await,
            Err(Error::SessionBusy)
        ));
        ensure!(matches!(
            server.end_session(a).await,
            Err(Error::SessionBusy)
        ));
        sender.send(Ok(batch)).await?;
        drop(sender);
        let remaining: Vec<_> = replies.try_collect().await?;
        let receipt = remaining.last().ok_or_else(|| eyre!("no EOF receipt"))?;
        let progress: Progress = serde_json::from_slice(&receipt.app_metadata)?;
        ensure!(progress.complete && progress.reads == 2 && progress.bases == 4);
        ensure!(server.current().session_id() == Some(a));

        let b = server.handoff(a, load("b.syldb")?).await?;
        let snapshot = server.finish().await?;
        ensure!(a != b && snapshot.session_id() == b && snapshot.checkpoint().reads() == 2);
        ensure!(receiver.ingestion_id()? == identity);
        Ok(())
    })
    .await;
    timeout(DEADLINE, server.shutdown()).await??;
    drop(server);
    result
}
