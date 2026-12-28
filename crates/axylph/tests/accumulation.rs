//! Cumulative sketches observed through real Flight uploads and the receiver API.

#![cfg(test)]

use core::{net::SocketAddr, time::Duration};
use std::{collections::BTreeMap, sync::Arc};

use arrow_array::{BinaryArray, RecordBatch};
use arrow_flight::{FlightClient, encode::FlightDataEncoderBuilder, error::FlightError};
use arrow_schema::{ArrowError, DataType, Field, Schema};
use axylph::{Error, Limits, Progress, Receiver};
use futures_util::{StreamExt, stream};
use serde::Deserialize;
use sylph::{
    read_sketch::{Deduplication, ReadSketcher, SketchError, SketchParams},
    types::SequencesSketch,
};
use tokio::{
    io::copy_bidirectional,
    net::{TcpListener, TcpStream},
    sync::mpsc,
    task::JoinHandle,
    time::timeout,
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{
    Code, Status,
    transport::{Endpoint, Error as TransportError},
};

#[derive(Deserialize)]
struct Fixtures {
    revision: String,
    cases: Vec<Case>,
}

#[derive(Deserialize)]
struct Case {
    c: usize,
    k: usize,
    no_dedup: bool,
    reads: Vec<String>,
    prefixes: Vec<Expected>,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct Expected {
    kmer_counts: BTreeMap<u64, u32>,
    c: usize,
    k: usize,
    file_name: String,
    sample_name: Option<String>,
    paired: bool,
    mean_read_length_bits: u64,
}

fn observe(sketch: &SequencesSketch) -> Expected {
    Expected {
        kmer_counts: sketch.kmer_counts.iter().map(|(&k, &v)| (k, v)).collect(),
        c: sketch.c,
        k: sketch.k,
        file_name: sketch.file_name.clone(),
        sample_name: sketch.sample_name.clone(),
        paired: sketch.paired,
        mean_read_length_bits: sketch.mean_read_length.to_bits(),
    }
}

async fn sketch(receiver: &Receiver) -> Expected {
    receiver
        .inspect(observe)
        .await
        .expect("inspect the current sketch")
}

fn fixtures() -> Fixtures {
    serde_json::from_str(include_str!("fixtures/read-sketch.json"))
        .expect("the pinned sketch cases must deserialize")
}

fn deduplicated_case() -> Case {
    fixtures()
        .cases
        .into_iter()
        .find(|case| !case.no_dedup)
        .expect("the sketch fixture must include a case with deduplication")
}

async fn serve(case: &Case) -> (Receiver, SocketAddr, JoinHandle<()>) {
    let receiver = receiver(case).expect("the fixture sketch parameters must be valid");
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind the Flight listener on loopback");
    let address = listener
        .local_addr()
        .expect("read the Flight listener address");
    let app = receiver.clone().router();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .await
            .expect("serve the fixture receiver");
    });
    (receiver, address, server)
}

fn receiver(case: &Case) -> Result<Receiver, SketchError> {
    let sketcher = ReadSketcher::new(
        SketchParams {
            c: case.c,
            k: case.k,
            deduplication: if case.no_dedup {
                Deduplication::Disabled
            } else {
                Deduplication::Exact
            },
        },
        "reads.fastq".to_owned(),
        Some("fixture".to_owned()),
    )?;
    Ok(Receiver::new(Limits::default(), sketcher))
}

fn batch(reads: &[String]) -> Result<RecordBatch, ArrowError> {
    let schema = Arc::new(Schema::new_with_metadata(
        vec![
            Field::new("id", DataType::Binary, false),
            Field::new("sequence", DataType::Binary, false),
            Field::new("quality", DataType::Binary, true),
        ],
        [("axylph.version".to_owned(), "0".to_owned())],
    ));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(BinaryArray::from_iter_values(reads.iter().map(|_| b"read"))),
            Arc::new(BinaryArray::from_iter_values(
                reads.iter().map(String::as_bytes),
            )),
            Arc::new(BinaryArray::from(vec![None::<&[u8]>; reads.len()])),
        ],
    )
}

async fn connect(address: SocketAddr) -> Result<FlightClient, TransportError> {
    Ok(FlightClient::new(
        Endpoint::from_shared(format!("http://{address}"))?
            .connect()
            .await?,
    ))
}

async fn upload(address: SocketAddr, batch: RecordBatch) -> Result<Vec<Progress>, Error> {
    let mut responses = connect(address)
        .await?
        .do_put(FlightDataEncoderBuilder::new().build(stream::iter([Ok(batch)])))
        .await?;
    let mut receipts = Vec::new();
    while let Some(response) = responses.next().await {
        receipts.push(serde_json::from_slice(&response?.app_metadata)?);
    }
    Ok(receipts)
}

async fn assert_upload(address: SocketAddr, input: &[String], reads: u64, bases: u64) {
    let batch = batch(input).expect("encode the next fixture batch");
    let receipts = upload(address, batch)
        .await
        .expect("upload the fixture batch");
    let accepted = Progress {
        reads,
        bases,
        complete: false,
    };
    assert_eq!(
        receipts,
        [
            accepted,
            Progress {
                complete: true,
                ..accepted
            }
        ]
    );
}

async fn wait_until_idle(address: SocketAddr) -> Result<Vec<Progress>, Error> {
    // Flight encodes an empty batch as a schema-only upload. Retry only admission
    // failures while the disconnected request is being cleaned up.
    loop {
        match upload(address, batch(&[])?).await {
            Err(Error::Flight(FlightError::Tonic(status)))
                if status.code() == Code::ResourceExhausted => {},
            result => return result,
        }
    }
}

#[tokio::test]
async fn preserves_sketch_state_and_running_mean_across_uploads() {
    timeout(Duration::from_secs(20), async {
        let fixtures = fixtures();
        assert_eq!(
            fixtures.revision,
            "1f7fcb53aa20b592d8b3b97f75d9971a60eb06e9"
        );
        assert_eq!(fixtures.cases.len(), 2);
        assert!(fixtures.cases.iter().any(|case| case.no_dedup));
        assert!(fixtures.cases.iter().any(|case| !case.no_dedup));
        for case in fixtures.cases {
            let (receiver, address, server) = serve(&case).await;
            assert!(sketch(&receiver).await.kmer_counts.is_empty());

            for (range, prefix, reads, bases) in
                [(0..2, 1, 2, 85), (2..4, 3, 2, 131), (4..5, 4, 1, 66)]
            {
                let batch = case
                    .reads
                    .get(range)
                    .expect("fixture must contain the batch reads");
                let expected = case
                    .prefixes
                    .get(prefix)
                    .expect("fixture must contain the cumulative sketch");
                assert_upload(address, batch, reads, bases).await;
                for _ in 0..2 {
                    assert_eq!(&sketch(&receiver).await, expected);
                }
            }
            server.abort();
            let _ = server.await;
        }
    })
    .await
    .expect("complete the cumulative uploads within 20 seconds");
}

// Dropping the response need not cancel its sender. A one-connection relay
// lets the test sever the TCP transport while the upload is still open.
async fn relay(address: SocketAddr) -> (SocketAddr, JoinHandle<()>) {
    let relay = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind the disconnect relay");
    let relay_address = relay.local_addr().expect("read the bound relay address");
    let connection = tokio::spawn(async move {
        let (mut downstream, _) = relay.accept().await.expect("accept the client connection");
        let mut upstream = TcpStream::connect(address)
            .await
            .expect("connect the relay to the receiver");
        copy_bidirectional(&mut downstream, &mut upstream)
            .await
            .expect("forward Flight traffic until the relay is cancelled");
    });
    (relay_address, connection)
}

#[tokio::test]
async fn preserves_accepted_prefix_and_releases_upload_after_disconnect() {
    timeout(Duration::from_secs(20), async {
        let case = deduplicated_case();
        let (receiver, address, server) = serve(&case).await;

        let (prefix_reads, remaining_reads) = case
            .reads
            .split_at_checked(4)
            .expect("fixture must contain the four-read prefix");
        let prefix = case
            .prefixes
            .get(3)
            .expect("fixture must contain the four-read sketch");
        let complete = case
            .prefixes
            .get(4)
            .expect("fixture must contain the five-read sketch");

        let (relay_address, connection) = relay(address).await;
        let (sender, input) = mpsc::channel(1);
        sender
            .send(Ok(batch(prefix_reads).expect("encode the four-read prefix")))
            .await
            .expect("queue the prefix before opening the upload");
        let mut client = connect(relay_address)
            .await
            .expect("connect through the relay");
        let mut responses = client
            .do_put(FlightDataEncoderBuilder::new().build(ReceiverStream::new(input)))
            .await
            .expect("start the relayed upload");
        let response = responses
            .next()
            .await
            .expect("the first accepted batch must produce a receipt")
            .expect("the first batch must be accepted");
        let progress: Progress =
            serde_json::from_slice(&response.app_metadata).expect("decode the prefix receipt");
        assert_eq!(
            progress,
            Progress {
                reads: 4,
                bases: 216,
                complete: false
            }
        );
        assert_eq!(&sketch(&receiver).await, prefix);

        let mut competing = connect(address)
            .await
            .expect("connect the competing client");
        let error = competing
            .do_put(FlightDataEncoderBuilder::new().build(stream::iter([Ok(
                batch(remaining_reads).expect("encode the competing batch"),
            )])))
            .await
            .err()
            .expect("reject a second upload while the first is open");
        assert_eq!(Status::from(error).code(), Code::ResourceExhausted);

        connection.abort();
        assert!(
            connection
                .await
                .expect_err("aborting the relay must interrupt the connection")
                .is_cancelled()
        );
        // Keep the sender alive: no clean request EOF precedes the disconnect.
        assert!(
            responses
                .next()
                .await
                .expect("a disconnect must report an error rather than clean EOF")
                .is_err()
        );
        sender.closed().await;
        drop(responses);
        drop(client);

        assert_eq!(
            wait_until_idle(address)
                .await
                .expect("release admission after disconnect"),
            [Progress {
                complete: true,
                ..Progress::default()
            }]
        );
        drop(sender);
        assert_eq!(&sketch(&receiver).await, prefix);

        assert_upload(address, remaining_reads, 1, 66).await;
        assert_eq!(&sketch(&receiver).await, complete);
        server.abort();
        let _ = server.await;
    })
    .await
    .expect("complete the disconnect test within 20 seconds");
}

#[tokio::test]
async fn rejects_an_invalid_batch_without_mutating_the_accepted_prefix() {
    timeout(Duration::from_secs(20), async {
        let case = deduplicated_case();
        let [first, second] = case
            .reads
            .first_chunk()
            .expect("fixture must contain two reads");
        let [first_prefix, second_prefix] = case
            .prefixes
            .first_chunk()
            .expect("fixture must contain the one- and two-read sketches");
        let (receiver, address, server) = serve(&case).await;
        let mut client = connect(address)
            .await
            .expect("connect to the fixture receiver");
        let mut responses = client
            .do_put(
                FlightDataEncoderBuilder::new().build(stream::iter([
                    Ok(batch(core::slice::from_ref(first)).expect("encode the valid prefix")),
                    Ok(batch(&[second.clone(), "ACGZ".to_owned()])
                        .expect("encode a batch with an invalid second sequence")),
                ])),
            )
            .await
            .expect("open the two-batch upload");
        let response = responses
            .next()
            .await
            .expect("the first accepted batch must produce a receipt")
            .expect("the first batch must be accepted");
        let progress: Progress = serde_json::from_slice(&response.app_metadata)
            .expect("decode the accepted batch receipt");
        assert_eq!(
            progress,
            Progress {
                reads: 1,
                bases: 20,
                complete: false
            }
        );
        let error = responses
            .next()
            .await
            .expect("the invalid batch must produce a response")
            .expect_err("the receiver must reject the entire invalid batch");
        assert_eq!(Status::from(error).code(), Code::InvalidArgument);
        assert!(responses.next().await.is_none());
        assert_eq!(&sketch(&receiver).await, first_prefix);

        assert_upload(address, core::slice::from_ref(second), 1, 65).await;
        assert_eq!(&sketch(&receiver).await, second_prefix);
        server.abort();
        let _ = server.await;
    })
    .await
    .expect("complete the invalid batch test within 20 seconds");
}
