//! The watcher owns both the control loop and the single active transfer.
use super::{
    FastqWatcher, FileStamp, Header, Observation, WatchError, WatchStatus,
    control::{self, Control},
    discovery::Scan,
    invalid,
    record::{Record, UploadFailure, UploadOutcome},
};
use crate::{Client, Error, Progress, client::UploadEvent};
use core::{future::IntoFuture, mem, pin::pin, time::Duration};
use futures_util::StreamExt;
use std::{fs::File, io};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    task::spawn_blocking,
    time::{Instant, sleep_until, timeout},
};

impl FastqWatcher {
    /// Watch for quiet FASTQ files and upload one at a time to the saved ingestion.
    ///
    /// Reconcile existing and new `.fastq` and `.fastq.gz` files in path order.
    /// Hidden entries and symlinks are ignored. A quiet interval cannot prove
    /// closure: write under a staging suffix and rename into place when ready.
    /// Use a trusted local input tree with at most 16,384 entries per scan.
    ///
    /// While running, the configured loopback socket accepts requests with
    /// `Authorization: Bearer <token>`. `GET /status` reports the run ID, current
    /// pause, pending and active work, totals and any storage block. For bounded
    /// history, use `?pauses=true`, `?attempts=true` (optional exclusive `before`),
    /// `?pause=<id>` or `?attempt=<id>&offset=0` (offset counts receipts).
    ///
    /// Resolve the current pause with `POST /pauses/{id}/decision` and JSON
    /// `{"run":"<run-id>","action":"skip"}` or action `"stop"`. Skip retains
    /// uncertainty and never undoes accepted reads. Only Stop returns normally,
    /// including on later runs. It closes this run, not the receiver's sample.
    /// Idle waits for files. Dropping the future interrupts the watcher;
    /// [`Self::open`] recovers unfinished work without automatically retrying it.
    ///
    /// # Errors
    /// Returns receiver verification, control, scan or storage failures.
    /// While paused, a storage failure leaves the summary available but blocks
    /// indexed queries and decisions. Interrupt and reopen after resolving it.
    pub async fn run(mut self) -> Result<WatchStatus, WatchError> {
        if self.status.stopped {
            return Ok(self.status);
        }
        if let Some((kind, reason)) = self.blocked.take() {
            return Err(WatchError::History(io::Error::new(kind, reason)));
        }
        let listener = TcpListener::bind(&self.header.settings.control_address)
            .await
            .map_err(WatchError::Control)?;
        let (tx, rx) = mpsc::channel(8);
        let router = control::router(mem::take(&mut self.authorization), tx);
        let (shutdown, done) = oneshot::channel::<()>();
        let mut server = pin!(
            axum::serve(listener, router)
                .with_graceful_shutdown(async move {
                    let _ = done.await;
                })
                .into_future()
        );
        // Keep ownership through graceful HTTP shutdown, including the final reply.
        let _lock = self.journal.clone();
        let result = tokio::select! {
            result = self.drive(rx) => result,
            result = &mut server => {
                let error = result.err().unwrap_or_else(|| invalid("control listener closed"));
                return Err(WatchError::Control(error));
            }
        };
        drop(shutdown);
        let _ = timeout(Duration::from_secs(1), server).await;
        result
    }

    async fn drive(
        mut self,
        mut controls: mpsc::Receiver<Control>,
    ) -> Result<WatchStatus, WatchError> {
        let mut next = Instant::now();
        let mut verify_history = self.status.completed > 0 || self.status.unresolved > 0;
        while !self.status.stopped {
            if self.status.pause.is_some() {
                self.handle(controls.recv().await).await?;
                continue;
            }
            if verify_history {
                self.header.verify_receiver().await?;
                verify_history = false;
            }
            tokio::select! {
                command = controls.recv() => {
                    self.handle(command).await?;
                    continue;
                }
                () = sleep_until(next) => {}
            }

            // Move only the disposable index. A cancelled read-only scan must not
            // keep the journal lock alive or publish any of its changes.
            let settings = self.header.settings.clone();
            let identity = self.header.input_identity;
            let index = self.index;
            let (index, scan) = spawn_blocking(move || {
                let scan = Scan::read(&settings, identity, &index)?;
                Ok::<_, WatchError>((index, scan))
            })
            .await
            .map_err(io::Error::other)??;
            self.index = index;
            let delay = self.reconcile(scan, &mut controls).await?;
            next = Instant::now()
                .checked_add(delay)
                .ok_or_else(|| invalid("clock overflow"))?;
        }
        Ok(self.status)
    }
}

impl Header {
    // Check before suppressing recovered input, even if there is no new upload
    // on which the receiver could enforce the descriptor.
    async fn verify_receiver(&self) -> Result<(), WatchError> {
        let settings = &self.settings;
        let client = Client::new(settings.server.clone(), settings.limits);
        let current = client.ingestion_id().await.map_err(WatchError::Receiver)?;
        if current != self.ingestion {
            return Err(WatchError::ReceiverChanged {
                expected: self.ingestion,
                actual: current,
            });
        }
        Ok(())
    }
}

impl FastqWatcher {
    async fn reconcile(
        &mut self,
        scan: Scan,
        controls: &mut mpsc::Receiver<Control>,
    ) -> Result<Duration, WatchError> {
        let interval = self.header.settings.scan_interval;
        self.waiting
            .retain(|path, (stamp, _)| scan.pending.get(path) == Some(stamp));
        let now = Instant::now();
        for (path, stamp) in scan.pending {
            self.waiting.entry(path).or_insert((stamp, now));
        }
        self.status.pending = self.waiting.len();
        if !scan.changes.is_empty() {
            self.record(Record::Changed(scan.changes)).await?;
            return Ok(interval);
        }

        let quiet = self.header.settings.quiet_period;
        let ready = self
            .waiting
            .extract_if(.., |_, (_, since)| {
                now.saturating_duration_since(*since) >= quiet
            })
            .next();
        let Some((path, (stamp, _))) = ready else {
            return Ok(interval);
        };
        self.status.pending = self.waiting.len();
        let observation = Observation { path, stamp };
        let input = |source| WatchError::Input {
            path: observation.path.clone(),
            source,
        };
        let Some(file) = self.header.open_source(&observation.path).map_err(input)? else {
            return Ok(interval);
        };
        if !observation.matches(&file, &self.header).map_err(input)? {
            return Ok(interval);
        }
        let reader = file.try_clone().map_err(input)?;
        self.record(Record::Attempt(observation.clone())).await?;
        // The intent sync itself can be slow. Check both views again before polling.
        match observation.matches(&file, &self.header) {
            Ok(true) => {},
            Ok(false) => {
                self.record_outcome(UploadOutcome::NotSent("source changed".to_owned()))
                    .await?;
                return Ok(interval);
            },
            Err(e) => {
                self.record_outcome(UploadOutcome::NotSent(e.to_string()))
                    .await?;
                return Err(input(e));
            },
        }
        self.source = Some(file);
        let result = self.transfer(reader, controls).await;
        self.source = None;
        result.map_err(WatchError::History)
    }

    async fn transfer(
        &mut self,
        reader: File,
        controls: &mut mpsc::Receiver<Control>,
    ) -> io::Result<Duration> {
        let client = Client::new(
            self.header.settings.server.clone(),
            self.header.settings.limits,
        )
        .expect_ingestion(self.header.ingestion);
        let mut stream = pin!(client.upload(reader));
        let mut complete_receipt = false;
        loop {
            self.journal
                .check_capacity(if complete_receipt { 2 } else { 3 })?;
            let event = tokio::select! {
                command = controls.recv() => {
                    self.handle(command).await?;
                    continue;
                }
                event = stream.next() => event,
            };
            let outcome = match event {
                Some(Ok(UploadEvent::Receipt(p))) => {
                    self.record(Record::Receipt(p)).await?;
                    complete_receipt = p.complete;
                    continue;
                },
                Some(Ok(UploadEvent::Completed(p))) => {
                    self.finish_upload(p).await?;
                    return Ok(Duration::ZERO);
                },
                Some(Err(Error::Connection(e))) => {
                    self.record_outcome(UploadOutcome::NotSent(e.to_string()))
                        .await?;
                    return Ok(Duration::from_secs(5));
                },
                Some(Err(e)) => {
                    let message = e.to_string();
                    UploadFailure::Transfer(message.chars().take(2048).collect())
                },
                None => UploadFailure::Interrupted,
            };
            self.record_outcome(UploadOutcome::possibly_accepted(outcome)?)
                .await?;
            return Ok(Duration::ZERO);
        }
    }

    async fn finish_upload(&mut self, progress: Progress) -> io::Result<()> {
        let outcome = match self.check_source() {
            Ok(()) => UploadOutcome::Completed(progress),
            Err(failure) => UploadOutcome::possibly_accepted(failure)?,
        };
        self.record_outcome(outcome).await
    }

    fn check_source(&self) -> Result<(), UploadFailure> {
        let (Some(file), Some(upload)) = (&self.source, &self.active) else {
            return Err(UploadFailure::Interrupted);
        };
        let after = file
            .metadata()
            .and_then(|m| FileStamp::read(&m))
            .map_err(|e| UploadFailure::SourceUnavailable(e.to_string()))?;
        if after == upload.observation.stamp {
            Ok(())
        } else {
            Err(UploadFailure::SourceChanged(after))
        }
    }
}
