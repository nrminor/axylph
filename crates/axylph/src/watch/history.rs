//! Rebuild delivery state from durable rows; keep operator actions independent of delivery.
use super::{
    AttemptState, FastqWatcher, UploadAttempt, UploadAttemptId, UploadFailure, UploadPause,
    UploadPauseCause, UploadPauseId, UploadRecoveryAction, WatchError,
    index::{BOOKMARK_INTERVAL, HistoryIndex, SUMMARIES},
    invalid,
    journal::Position,
    record::{ChangedFile, Observation, Record, RecordedUpload, UploadOutcome},
};
use crate::Progress;
use std::{
    collections::HashSet,
    fs::File,
    io::{self, BufReader},
};
use tokio::task::spawn_blocking;

const RECEIPTS_PER_PAGE: u64 = 64;

impl FastqWatcher {
    pub(super) fn recover(&mut self, mut reader: BufReader<File>) -> Result<(), WatchError> {
        self.index.batch("BEGIN")?;
        loop {
            let row = self.journal.row();
            let start = self.journal.position();
            let replay = |source| WatchError::Replay { row, source };
            let Some(record) = self.journal.next(&mut reader).map_err(replay)? else {
                break;
            };
            self.validate(&record).map_err(replay)?;
            self.publish(record, start)?;
            if self.journal.row().is_multiple_of(512) {
                self.index.batch("COMMIT; BEGIN")?;
            }
        }
        self.index.batch("COMMIT")?;
        // Don't mutate either authoritative file until the entire replay and
        // the surviving checkpoint agree. Even a complete receipt isn't an outcome.
        self.journal.resync()?;
        Ok(())
    }

    pub(super) async fn record_outcome(&mut self, outcome: UploadOutcome) -> io::Result<()> {
        self.record(Record::Outcome(outcome)).await
    }

    pub(super) async fn record(&mut self, record: Record) -> io::Result<()> {
        self.validate(&record)?;
        let start = self.journal.position();
        let mut journal = self.journal.clone();
        let (journal, record) = spawn_blocking(move || {
            journal.append(&record)?;
            Ok::<_, io::Error>((journal, record))
        })
        .await
        .map_err(io::Error::other)??;
        self.journal = journal;
        self.publish(record, start)
    }

    fn validate_changes(&self, changes: &[ChangedFile]) -> io::Result<()> {
        if changes.is_empty()
            || !changes.is_sorted_by(|a, b| a.observation.path < b.observation.path)
        {
            return Err(invalid(
                "expected changed observations in strict path order",
            ));
        }
        let mut ids = HashSet::new();
        for ChangedFile { pause, observation } in changes {
            if self.index.sequence(*pause)?.is_some() || !ids.insert(pause) {
                return Err(invalid("pause id already used"));
            }
            if !observation.valid(&self.header.settings) || !self.index.changed(observation)? {
                return Err(invalid("no prior observation for this change"));
            }
        }
        Ok(())
    }

    fn validate(&self, record: &Record) -> io::Result<()> {
        if self.status.stopped {
            return Err(invalid("record after stop"));
        }
        if let Some(current) = &self.status.pause {
            if matches!(record, Record::Decision { pause, .. } if *pause == current.id) {
                return Ok(());
            }
            return Err(invalid("expected current pause decision"));
        }
        if let Record::Outcome(UploadOutcome::PossiblyAccepted { pause, .. }) = record
            && self.index.sequence(*pause)?.is_some()
        {
            return Err(invalid("pause id already used"));
        }
        let Some(upload) = &self.active else {
            return match record {
                Record::Attempt(o) if o.valid(&self.header.settings) && !self.index.known(o)? => {
                    Ok(())
                },
                Record::Changed(changes) => self.validate_changes(changes),
                _ => Err(invalid("expected a fresh attempt or changed observation")),
            };
        };
        let last = upload.last.unwrap_or_default();
        let valid = match record {
            Record::Receipt(p) => {
                !last.complete
                    && p.reads >= last.reads
                    && p.bases >= last.bases
                    && (!p.complete || (p.reads, p.bases) == (last.reads, last.bases))
            },
            Record::Outcome(UploadOutcome::Completed(p)) => last.complete && *p == last,
            Record::Outcome(UploadOutcome::NotSent(_)) => upload.last.is_none(),
            Record::Outcome(UploadOutcome::PossiblyAccepted { cause, .. }) => match cause {
                UploadFailure::SourceChanged(after) => {
                    last.complete && after.valid() && *after != upload.observation.stamp
                },
                UploadFailure::SourceUnavailable(_) => last.complete,
                UploadFailure::Interrupted | UploadFailure::Transfer(_) => true,
            },
            _ => false,
        };
        if valid {
            Ok(())
        } else {
            Err(invalid("invalid upload transition"))
        }
    }

    fn publish(&mut self, record: Record, start: Position) -> io::Result<()> {
        match record {
            Record::Attempt(observation) => {
                let attempt = UploadAttemptId::try_from(self.journal.row()).map_err(invalid)?;
                self.active = Some(RecordedUpload::new(observation, attempt));
            },
            Record::Receipt(p) => {
                let active = self.active.as_mut().ok_or_else(|| invalid("no attempt"))?;
                self.index.bookmark(active, start)?;
                active.last = Some(p);
                active.count = active.count.saturating_add(1);
            },
            Record::Outcome(outcome) => self.publish_outcome(outcome)?,
            Record::Changed(changes) => {
                for ChangedFile { pause, observation } in changes {
                    self.publish_pause(
                        pause,
                        observation,
                        UploadPauseCause::ChangedSincePriorObservation,
                    )?;
                }
            },
            Record::Decision { pause, action } => {
                self.index.resolve(pause, action)?;
                self.status.stopped = action == UploadRecoveryAction::Stop;
                self.status.pause = if self.status.stopped {
                    None
                } else {
                    self.queued.pop_front()
                };
                self.waiting.clear();
                self.status.pending = 0;
            },
        }
        Ok(())
    }

    fn publish_outcome(&mut self, outcome: UploadOutcome) -> io::Result<()> {
        let upload = self.active.take().ok_or_else(|| invalid("no upload"))?;
        self.index.finish(&upload, &outcome)?;
        match outcome {
            UploadOutcome::Completed(_) => {
                self.index.remember(&upload.observation)?;
                self.status.completed = self.status.completed.saturating_add(1);
            },
            UploadOutcome::NotSent(reason) => {
                self.status.unsent = self.status.unsent.saturating_add(1);
                self.last_unsent = Some((upload.observation, reason));
            },
            UploadOutcome::PossiblyAccepted { pause, cause } => {
                self.publish_pause(
                    pause,
                    upload.observation,
                    UploadPauseCause::PossiblyAccepted {
                        attempt: upload.attempt,
                        count: upload.count,
                        last: upload.last,
                        failure: cause,
                    },
                )?;
            },
        }
        Ok(())
    }

    fn publish_pause(
        &mut self,
        id: UploadPauseId,
        observation: Observation,
        cause: UploadPauseCause,
    ) -> io::Result<()> {
        self.index.remember(&observation)?;
        let pause = UploadPause {
            id,
            path: observation.path,
            observed: observation.stamp,
            cause,
            action: None,
        };
        self.index.insert(&pause)?;
        if self.status.pause.is_some() {
            self.queued.push_back(pause);
        } else {
            self.status.pause = Some(pause);
        }
        self.status.unresolved = self.status.unresolved.saturating_add(1);
        Ok(())
    }
}

impl FastqWatcher {
    pub(super) fn block(&self, err: &io::Error) {
        self.blocked.get_or_init(|| (err.kind(), err.to_string()));
    }

    fn inspect<T>(&self, query: impl FnOnce(&HistoryIndex) -> io::Result<T>) -> io::Result<T> {
        if let Some((kind, message)) = self.blocked.get() {
            return Err(io::Error::new(
                *kind,
                format!("reopen saved run: {message}"),
            ));
        }
        query(&self.index).inspect_err(|err| self.block(err))
    }

    /// Look up one retained pause. An unknown ID returns `None`.
    ///
    /// # Errors
    /// Fails if the local index cannot be read or decoded.
    pub fn pause(&self, id: UploadPauseId) -> io::Result<Option<UploadPause>> {
        self.inspect(|index| index.pause(id))
    }

    /// List up to eight pauses in reverse recording order, including undecided changes after Stop.
    /// Start with `None`, then pass the last ID of each page until the page is empty.
    /// This reads the local index synchronously, not the original source files.
    ///
    /// ```no_run
    /// use axylph::{FastqWatcher, UploadPauseCause};
    /// # async fn inspect() -> Result<(), axylph::WatchError> {
    /// let saved = FastqWatcher::open("saved-run").await?;
    /// let mut before = None;
    /// loop {
    ///     let page = saved.pauses(before)?;
    ///     let Some(last) = page.last() else { break };
    ///     before = Some(last.id);
    ///     for pause in page {
    ///         println!("{:?}: {:?} {:?}", pause.path, pause.cause, pause.action);
    ///         if let UploadPauseCause::PossiblyAccepted { attempt, .. } = pause.cause {
    ///             let first = saved.receipts(attempt, 0)?;
    ///             println!("{first:?}");
    ///         }
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// Fails on an unknown cursor or an unreadable index.
    pub fn pauses(&self, before: Option<UploadPauseId>) -> io::Result<Vec<UploadPause>> {
        let seq = match before {
            Some(id) => self.inspect(|index| index.sequence(id))?.ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "unknown pause cursor")
            })?,
            None => i64::MAX,
        };
        self.inspect(|index| index.recent(seq))
    }

    fn receipt_count(&self, id: UploadAttemptId) -> io::Result<Option<u64>> {
        if let Some(upload) = &self.active
            && upload.attempt == id
        {
            return Ok(Some(upload.count));
        }
        self.inspect(|index| index.receipt_count(id))
    }

    /// List up to eight attempts newest first. Start with `None`, then pass
    /// the last ID as an exclusive cursor until the page is empty.
    ///
    /// # Errors
    /// Fails on unknown cursors or an unreadable index.
    pub fn attempts(&self, before: Option<UploadAttemptId>) -> io::Result<Vec<UploadAttempt>> {
        if let Some(id) = before
            && self.receipt_count(id)?.is_none()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "unknown attempt cursor",
            ));
        }
        let mut page = self.inspect(|index| index.attempts(before.map_or(i64::MAX, |id| id.0)))?;
        if before.is_none()
            && let Some(active) = &self.active
        {
            page.insert(0, UploadAttempt::from_upload(active, AttemptState::Active));
            page.truncate(SUMMARIES);
        }
        Ok(page)
    }

    /// Read up to 64 receipts from a zero-based receipt offset.
    /// Advance by the number returned, not by the last receipt's read count.
    /// `None` means unknown attempt. An empty page means no further recorded receipts.
    ///
    /// # Errors
    /// Fails on missing bookmarks or unreadable history.
    pub fn receipts(&self, id: UploadAttemptId, offset: u64) -> io::Result<Option<Vec<Progress>>> {
        let Some(count) = self.receipt_count(id)? else {
            return Ok(None);
        };
        self.inspect(|index| {
            if offset >= count {
                return Ok(Some(Vec::new()));
            }
            let position = index.receipt_bookmark(id, offset)?;
            let skip = offset % BOOKMARK_INTERVAL;
            let limit = count.saturating_sub(offset).min(RECEIPTS_PER_PAGE);
            self.journal.receipts(position, skip, limit).map(Some)
        })
    }
}
