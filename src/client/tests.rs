use std::{
    io::{self, Cursor, Read, Write},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    time::Duration,
};

use axum::{
    Router,
    body::{Body, Bytes},
    http::{HeaderMap, HeaderValue, Response},
    routing::post,
};
use flate2::{Compression, write::GzEncoder};
use futures_util::StreamExt;
use http_body_util::{BodyExt, StreamBody};
use hyper::body::Frame;
use sylph::read_sketch::{Deduplication, ReadSketcher, SketchParams};
use tokio::{net::TcpListener, sync::oneshot, task::JoinHandle, time::timeout};
use tonic::Code;

use super::{Client, UploadEvent};
use crate::{Error, Limits, Progress, Receiver};

const FASTQ: &[u8] = b"@one\nACGT\n+\nIIII\n@two\nGGA\n+\n!!!\n";
const ZERO: &[u8] = br#"{"reads":0,"bases":0,"complete":false}"#;
const DONE: &[u8] = br#"{"reads":0,"bases":0,"complete":true}"#;

struct TestServer {
    endpoint: String,
    shutdown: Option<oneshot::Sender<()>>,
    task: JoinHandle<io::Result<()>>,
}

impl TestServer {
    async fn start(router: Router) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind Flight listener");
        let endpoint = format!(
            "http://{}",
            listener.local_addr().expect("listener address")
        );
        let (shutdown, stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async {
                    let _ = stopped.await;
                })
                .await
        });
        Self {
            endpoint,
            shutdown: Some(shutdown),
            task,
        }
    }

    async fn finish(mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        timeout(Duration::from_secs(5), &mut self.task)
            .await
            .expect("Flight server must stop within five seconds")
            .expect("Flight server task must not panic")
            .expect("Flight server must shut down successfully");
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        // Assertion failures must not leave a listening server behind.
        self.task.abort();
    }
}

fn receiver_router() -> Router {
    Receiver::new(
        Limits::default(),
        ReadSketcher::new(
            SketchParams {
                c: 200,
                k: 31,
                deduplication: Deduplication::Exact,
            },
            "upload.fastq".to_owned(),
            None,
        )
        .expect("valid test sketch parameters"),
    )
    .router()
}

// Encode PutResult.app_metadata and the gRPC envelope independently of the client codec.
fn peer_router(receipts: &[&[u8]], status: &'static str) -> Router {
    let mut wire = Vec::new();
    for receipt in receipts {
        let mut protobuf = vec![10, u8::try_from(receipt.len()).expect("small test receipt")];
        protobuf.extend_from_slice(receipt);
        wire.push(0);
        wire.extend_from_slice(
            &u32::try_from(protobuf.len())
                .expect("small frame")
                .to_be_bytes(),
        );
        wire.extend_from_slice(&protobuf);
    }
    Router::new().route(
        "/arrow.flight.protocol.FlightService/DoPut",
        post(move |mut request: Body| {
            let wire = wire.clone();
            async move {
                let mut trailers = HeaderMap::new();
                trailers.insert("grpc-status", HeaderValue::from_static(status));
                let frames = async_stream::stream! {
                    yield Ok::<_, io::Error>(Frame::data(Bytes::from(wire)));
                    // Retain and drain the request after sending receipts. Dropping
                    // it early would cancel the encoder and mask parser failures
                    // with UploadClosed when the gated reader resumes.
                    while let Some(frame) = request.frame().await {
                        if frame.is_err() {
                            // A local encoder/parser failure can reset the request.
                            break;
                        }
                    }
                    yield Ok(Frame::trailers(trailers));
                };
                Response::builder()
                    .header("content-type", "application/grpc")
                    .body(Body::new(StreamBody::new(frames)))
                    .expect("valid gRPC response")
            }
        }),
    )
}

#[tokio::test]
async fn plain_gzip_and_empty_fastq_emit_ordered_receipts_checked_completion_and_eof() {
    let mut gzip = GzEncoder::new(Vec::new(), Compression::default());
    gzip.write_all(FASTQ).expect("compress fixture");
    let compressed = gzip.finish().expect("finish compressed fixture");
    let compressed_empty = GzEncoder::new(Vec::new(), Compression::default())
        .finish()
        .expect("finish compressed empty fixture");
    let server = TestServer::start(receiver_router()).await;
    let client = Client::new(
        server.endpoint.clone(),
        Limits::new(1024, 1).expect("valid limits"),
    );
    let nonempty = [
        UploadEvent::Receipt(Progress {
            reads: 1,
            bases: 4,
            complete: false,
        }),
        UploadEvent::Receipt(Progress {
            reads: 2,
            bases: 7,
            complete: false,
        }),
        UploadEvent::Receipt(Progress {
            reads: 2,
            bases: 7,
            complete: true,
        }),
        UploadEvent::Completed(Progress {
            reads: 2,
            bases: 7,
            complete: true,
        }),
    ];
    let empty = [
        UploadEvent::Receipt(Progress {
            reads: 0,
            bases: 0,
            complete: true,
        }),
        UploadEvent::Completed(Progress {
            reads: 0,
            bases: 0,
            complete: true,
        }),
    ];
    for (input, expected) in [
        (FASTQ.to_vec(), nonempty.as_slice()),
        (compressed, nonempty.as_slice()),
        (Vec::new(), empty.as_slice()),
        (compressed_empty, empty.as_slice()),
    ] {
        timeout(Duration::from_secs(10), async {
            let mut upload = Box::pin(client.upload(Cursor::new(input)));
            for event in expected {
                assert_eq!(
                    upload
                        .next()
                        .await
                        .expect("expected upload event")
                        .expect("valid FASTQ"),
                    *event
                );
            }
            assert!(
                upload.next().await.is_none(),
                "checked completion must be followed by EOF"
            );
        })
        .await
        .expect("upload must finish within ten seconds");
    }
    server.finish().await;
}

struct CountedReader(Arc<AtomicUsize>);

impl Read for CountedReader {
    fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(0)
    }
}

#[test]
fn constructing_and_dropping_unpolled_upload_needs_no_runtime_reader_or_connection() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind listener");
    listener
        .set_nonblocking(true)
        .expect("nonblocking listener");
    let client = Client::new(
        format!(
            "http://{}",
            listener.local_addr().expect("listener address")
        ),
        Limits::default(),
    );
    let reads = Arc::new(AtomicUsize::new(0));
    drop(client.upload(CountedReader(Arc::clone(&reads))));
    assert_eq!(
        reads.load(Ordering::SeqCst),
        0,
        "unpolled upload must not read"
    );
    let error = listener
        .accept()
        .expect_err("unpolled upload must not connect");
    assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
}

#[tokio::test]
async fn connection_failure_leaves_reader_untouched_and_terminates_stream() {
    // Port zero exercises socket connection failure without an ephemeral-port race.
    for endpoint in ["not a valid endpoint", "http://127.0.0.1:0"] {
        let client = Client::new(endpoint.to_owned(), Limits::default());
        let reads = Arc::new(AtomicUsize::new(0));
        let mut upload = Box::pin(client.upload(CountedReader(Arc::clone(&reads))));
        timeout(Duration::from_secs(5), async {
            let error = upload
                .next()
                .await
                .expect("connection error event")
                .expect_err("endpoint cannot connect");
            assert!(matches!(error, Error::Connection(_)), "{error:?}");
            assert_eq!(reads.load(Ordering::SeqCst), 0);
            assert!(upload.next().await.is_none(), "error must terminate upload");
        })
        .await
        .expect("connection failure deadline");
    }
}

#[tokio::test]
async fn complete_receipt_precedes_remote_status_error_without_checked_completion_or_complete_callback()
 {
    let server = TestServer::start(peer_router(&[DONE], "13")).await;
    let client = Client::new(server.endpoint.clone(), Limits::default());
    timeout(Duration::from_secs(10), async {
        let mut upload = Box::pin(client.upload(Cursor::new(Vec::<u8>::new())));
        assert_eq!(
            upload
                .next()
                .await
                .expect("receipt")
                .expect("valid receipt"),
            UploadEvent::Receipt(Progress {
                reads: 0,
                bases: 0,
                complete: true
            })
        );
        let error = upload
            .next()
            .await
            .expect("status error")
            .expect_err("remote failure");
        assert!(
            matches!(error, Error::Flight(arrow_flight::error::FlightError::Tonic(ref status))
            if status.code() == Code::Internal),
            "{error:?}"
        );
        assert!(upload.next().await.is_none(), "error must terminate upload");
        let mut callbacks = Vec::new();
        let error = client
            .send(Cursor::new(Vec::<u8>::new()), |progress| {
                callbacks.push(progress);
            })
            .await
            .expect_err("send must preserve remote failure");
        assert!(matches!(error, Error::Flight(_)), "{error:?}");
        assert!(
            callbacks.is_empty(),
            "complete receipt is not a complete callback"
        );
    })
    .await
    .expect("status failure deadline");
    server.finish().await;
}

#[tokio::test]
async fn complete_receipt_precedes_count_mismatch_without_checked_completion_or_complete_callback()
{
    let server = TestServer::start(peer_router(
        &[
            br#"{"reads":1,"bases":4,"complete":false}"#,
            br#"{"reads":1,"bases":4,"complete":true}"#,
        ],
        "0",
    ))
    .await;
    let client = Client::new(server.endpoint.clone(), Limits::default());
    timeout(Duration::from_secs(10), async {
        let mut upload = Box::pin(client.upload(Cursor::new(Vec::<u8>::new())));
        for complete in [false, true] {
            assert_eq!(
                upload
                    .next()
                    .await
                    .expect("receipt")
                    .expect("valid receipt"),
                UploadEvent::Receipt(Progress {
                    reads: 1,
                    bases: 4,
                    complete
                })
            );
        }
        let error = upload
            .next()
            .await
            .expect("count error")
            .expect_err("incorrect peer counts");
        assert!(
            matches!(error, Error::CountMismatch { expected, received }
            if expected == (Progress { reads: 0, bases: 0, complete: true })
            && received == (Progress { reads: 1, bases: 4, complete: true })),
            "{error:?}"
        );
        assert!(upload.next().await.is_none());
        let mut callbacks = Vec::new();
        let error = client
            .send(Cursor::new(Vec::<u8>::new()), |progress| {
                callbacks.push(progress);
            })
            .await
            .expect_err("send must reject incorrect counts");
        assert!(matches!(error, Error::CountMismatch { .. }), "{error:?}");
        assert_eq!(
            callbacks,
            vec![Progress {
                reads: 1,
                bases: 4,
                complete: false
            }]
        );
    })
    .await
    .expect("count mismatch deadline");
    server.finish().await;
}

struct GatedMalformedInput {
    gate: mpsc::Receiver<()>,
    input: Cursor<&'static [u8]>,
    released: bool,
}

impl Read for GatedMalformedInput {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if !self.released {
            self.gate
                .recv_timeout(Duration::from_secs(5))
                .map_err(|error| io::Error::other(error.to_string()))?;
            self.released = true;
        }
        self.input.read(output)
    }
}

#[tokio::test]
async fn complete_receipt_remains_observable_before_later_parser_failure() {
    let server = TestServer::start(peer_router(&[DONE], "0")).await;
    let client = Client::new(server.endpoint.clone(), Limits::default());
    let (release, gate) = mpsc::channel();
    let mut upload = Box::pin(client.upload(GatedMalformedInput {
        gate,
        input: Cursor::new(b"@broken\nACGT\n"),
        released: false,
    }));
    timeout(Duration::from_secs(10), async {
        assert_eq!(
            upload
                .next()
                .await
                .expect("receipt")
                .expect("valid receipt"),
            UploadEvent::Receipt(Progress {
                reads: 0,
                bases: 0,
                complete: true
            })
        );
        release
            .send(())
            .expect("release malformed input after observing receipt");
        let error = upload
            .next()
            .await
            .expect("parser error")
            .expect_err("malformed FASTQ");
        assert!(matches!(error, Error::Fastq(_)), "{error:?}");
        assert!(
            upload.next().await.is_none(),
            "parser failure must not emit Completed"
        );
        let mut callbacks = Vec::new();
        let error = client
            .send(Cursor::new(b"@broken\nACGT\n"), |progress| {
                callbacks.push(progress);
            })
            .await
            .expect_err("send must reject malformed input");
        assert!(matches!(error, Error::Fastq(_)), "{error:?}");
        assert!(
            callbacks.is_empty(),
            "parser failure must not call complete callback"
        );
    })
    .await
    .expect("parser failure deadline");
    drop(upload);
    drop(release);
    server.finish().await;
}

#[tokio::test]
async fn missing_completion_preserves_accepted_receipt_then_errors() {
    let server = TestServer::start(peer_router(&[ZERO], "0")).await;
    let client = Client::new(server.endpoint.clone(), Limits::default());
    timeout(Duration::from_secs(10), async {
        let mut upload = Box::pin(client.upload(Cursor::new(Vec::<u8>::new())));
        assert_eq!(
            upload
                .next()
                .await
                .expect("receipt")
                .expect("valid receipt"),
            UploadEvent::Receipt(Progress {
                reads: 0,
                bases: 0,
                complete: false
            })
        );
        let error = upload
            .next()
            .await
            .expect("missing completion error")
            .expect_err("no complete receipt");
        assert!(matches!(error, Error::MissingCompletion), "{error:?}");
        assert!(upload.next().await.is_none());
    })
    .await
    .expect("missing completion deadline");
    server.finish().await;
}

#[tokio::test]
async fn regressive_post_complete_and_malformed_receipts_are_errors_not_accepted_events() {
    for (receipts, accepted, malformed) in [
        (
            vec![
                br#"{"reads":2,"bases":7,"complete":false}"#.as_slice(),
                br#"{"reads":1,"bases":7,"complete":false}"#,
            ],
            vec![Progress {
                reads: 2,
                bases: 7,
                complete: false,
            }],
            false,
        ),
        (
            vec![
                br#"{"reads":2,"bases":7,"complete":false}"#.as_slice(),
                br#"{"reads":2,"bases":6,"complete":false}"#,
            ],
            vec![Progress {
                reads: 2,
                bases: 7,
                complete: false,
            }],
            false,
        ),
        (
            vec![DONE, ZERO],
            vec![Progress {
                reads: 0,
                bases: 0,
                complete: true,
            }],
            false,
        ),
        (
            vec![DONE, DONE],
            vec![Progress {
                reads: 0,
                bases: 0,
                complete: true,
            }],
            false,
        ),
        (
            vec![ZERO, br#"{"reads":1,"bases":4,"complete":true}"#],
            vec![Progress {
                reads: 0,
                bases: 0,
                complete: false,
            }],
            false,
        ),
        (
            vec![ZERO, b"not JSON"],
            vec![Progress {
                reads: 0,
                bases: 0,
                complete: false,
            }],
            true,
        ),
    ] {
        let server = TestServer::start(peer_router(&receipts, "0")).await;
        let client = Client::new(server.endpoint.clone(), Limits::default());
        timeout(Duration::from_secs(10), async {
            let mut upload = Box::pin(client.upload(Cursor::new(Vec::<u8>::new())));
            for progress in accepted {
                assert_eq!(
                    upload
                        .next()
                        .await
                        .expect("accepted receipt")
                        .expect("valid receipt"),
                    UploadEvent::Receipt(progress)
                );
            }
            let error = upload
                .next()
                .await
                .expect("invalid receipt error")
                .expect_err("reject invalid receipt");
            if malformed {
                assert!(matches!(error, Error::Progress(_)), "{error:?}");
            } else {
                assert!(matches!(error, Error::InconsistentProgress), "{error:?}");
            }
            assert!(
                upload.next().await.is_none(),
                "invalid receipt must terminate upload"
            );
        })
        .await
        .expect("invalid receipt deadline");
        server.finish().await;
    }
}
