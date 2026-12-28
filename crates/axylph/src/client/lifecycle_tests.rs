use core::{panic::AssertUnwindSafe, time::Duration};
use std::{
    io::{self, Cursor, Read},
    sync::mpsc,
};

use futures_util::{FutureExt, Stream, StreamExt};
use sylph::read_sketch::{Deduplication, ReadSketcher, SketchParams};
use tokio::{net::TcpListener, sync::oneshot, time::timeout};
use tonic::Code;

use super::{Client, Error, Limits, Progress, UploadEvent};
use crate::Receiver;

struct GatedInput {
    prefix: Cursor<Vec<u8>>,
    blocked: Option<oneshot::Sender<()>>,
    release: mpsc::Receiver<()>,
    resumed: Cursor<Vec<u8>>,
    resumed_once: bool,
    did_read_again: bool,
    dropped: Option<oneshot::Sender<bool>>,
}

impl Read for GatedInput {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if output.is_empty() {
            return Ok(0);
        }
        if self.resumed_once {
            self.did_read_again = true;
            return self.resumed.read(output);
        }
        let count = self.prefix.read(output)?;
        if count != 0 {
            return Ok(count);
        }
        if let Some(blocked) = self.blocked.take() {
            let _ = blocked.send(());
        }
        if matches!(
            self.release.recv_timeout(Duration::from_secs(20)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ) {
            return Err(io::Error::new(io::ErrorKind::TimedOut, "input gate"));
        }
        self.resumed_once = true;
        self.resumed.read(output)
    }
}

impl Drop for GatedInput {
    fn drop(&mut self) {
        if let Some(dropped) = self.dropped.take() {
            let _ = dropped.send(self.did_read_again);
        }
    }
}

fn lifecycle_receiver() -> Receiver {
    Receiver::new(
        Limits::default(),
        ReadSketcher::new(
            SketchParams {
                c: 1,
                k: 31,
                deduplication: Deduplication::Exact,
            },
            "stream-lifecycle".to_owned(),
            None,
        )
        .expect("valid sketch parameters"),
    )
}

async fn wait_for_receipt_and_blocked_read<S>(upload: &mut S, mut blocked: oneshot::Receiver<()>)
where
    S: Stream<Item = Result<UploadEvent, Error>> + Unpin,
{
    timeout(Duration::from_secs(5), async {
        let mut saw_receipt = false;
        let mut reader_blocked = false;
        while !saw_receipt || !reader_blocked {
            tokio::select! {
                result = &mut blocked, if !reader_blocked => {
                    result.expect("reader must signal its gate");
                    reader_blocked = true;
                }
                event = upload.next() => {
                    let event = event.expect("upload must yield a receipt")
                        .expect("receipt must be valid");
                    assert!(
                        matches!(event, UploadEvent::Receipt(progress) if !progress.complete && progress.reads > 0),
                        "expected a noncomplete receipt reporting reads, got {event:?}"
                    );
                    saw_receipt = true;
                }
            }
        }
    })
    .await
    .expect("receipt and blocked reader must both arrive");
}

#[tokio::test]
async fn dropping_paused_upload_cancels_blocked_reader_and_releases_admission() {
    let receiver = lifecycle_receiver();
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind Flight listener");
    let address = listener.local_addr().expect("Flight listener address");
    let router = receiver.clone().router();
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let sequence: String = "CTATGTCAAGCGGAACTATCTGGCGCTCAATCTTGCTAATCAAAAAAAAAAAAAAAAAAAAAAAA"
        .chars()
        .cycle()
        .take(123)
        .collect();
    let record = format!("@read\n{sequence}\n+\n{}\n", "I".repeat(sequence.len())).into_bytes();
    let (blocked, blocked_input) = oneshot::channel();
    let (release, gate) = mpsc::channel();
    let (dropped, dropped_input) = oneshot::channel();
    let input = GatedInput {
        prefix: Cursor::new(record.repeat(32)),
        blocked: Some(blocked),
        release: gate,
        resumed: Cursor::new(record),
        resumed_once: false,
        did_read_again: false,
        dropped: Some(dropped),
    };
    let client = Client::new(
        format!("http://{address}"),
        Limits::new(1024, 1).expect("valid batch limits"),
    );
    let mut upload = Box::pin(client.upload(input));
    let outcome = AssertUnwindSafe(async {
        wait_for_receipt_and_blocked_read(&mut upload, blocked_input).await;
        // Stop polling once both the receipt and the active read are established.
        let prefix = timeout(
            Duration::from_secs(5),
            receiver.inspect(|s| (s.kmer_counts.clone(), s.mean_read_length.to_bits())),
        )
        .await
        .expect("inspect accepted prefix must finish")
        .expect("inspect accepted prefix");
        assert!(!prefix.0.is_empty(), "accepted prefix must contain markers");
        drop(upload);

        let admission = timeout(Duration::from_secs(2), async {
            loop {
                match client.send(Cursor::new(Vec::<u8>::new()), |_| {}).await {
                    Err(Error::Flight(arrow_flight::error::FlightError::Tonic(status)))
                        if status.code() == Code::ResourceExhausted => {},
                    result => break result,
                }
            }
        })
        .await
        .expect("cancellation must release admission before the reader gate")
        .expect("empty upload must succeed after admission is released");
        assert_eq!(
            admission,
            Progress {
                complete: true,
                ..Progress::default()
            }
        );
        prefix
    })
    .catch_unwind()
    .await;

    // Also release on assertion failure so the blocking task cannot strand shutdown.
    drop(release);
    let source = timeout(Duration::from_secs(5), dropped_input).await;
    let after = timeout(
        Duration::from_secs(5),
        receiver.inspect(|s| (s.kmer_counts.clone(), s.mean_read_length.to_bits())),
    )
    .await;
    server.abort();
    let shutdown = timeout(Duration::from_secs(5), server).await;
    let prefix = match outcome {
        Ok(prefix) => prefix,
        Err(panic) => std::panic::resume_unwind(panic),
    };
    let server_error = shutdown
        .expect("aborted server must stop")
        .expect_err("server should stop by cancellation");
    assert!(server_error.is_cancelled(), "{server_error:?}");
    assert!(
        !source
            .expect("released reader must finish")
            .expect("reader must report destruction"),
        "cancellation must prevent reads after the in-flight read"
    );
    let after = after
        .expect("inspect after cancellation must finish")
        .expect("inspect after cancellation");
    // Batches already dispatched may finish after cancellation; none may vanish.
    for (marker, count) in prefix.0 {
        assert!(after.0.get(&marker).is_some_and(|&total| total >= count));
    }
    assert_eq!(after.1, prefix.1);
}
