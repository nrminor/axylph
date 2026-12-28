//! A disposable index, rebuilt from the journal on every open.
use super::{
    AttemptState, FileStamp, UploadAttempt, UploadAttemptId, UploadPause, UploadPauseId,
    UploadRecoveryAction, invalid,
    journal::{Journal, Position},
    record::{Observation, RecordedUpload, UploadOutcome},
};
use crate::Progress;
use rusqlite::{Connection, OptionalExtension, params};
use serde::de::DeserializeOwned;
use std::{io, os::unix::ffi::OsStrExt};

pub(super) struct HistoryIndex {
    db: Connection,
}

const BOOKMARK_INTERVAL: u64 = 64;
const RECEIPTS: u64 = 64;
pub(super) const SUMMARIES: usize = 8;

impl HistoryIndex {
    pub(super) fn new() -> io::Result<Self> {
        // An empty filename gives this connection a private temporary database.
        // Its transactions never replace or defer a durable journal write.
        let db = Connection::open("").map_err(io::Error::other)?;
        db.execute_batch("
            PRAGMA cache_size=-2048;
            PRAGMA mmap_size=0;
            PRAGMA temp_store=FILE;
            PRAGMA journal_mode=OFF;
            PRAGMA synchronous=OFF;
            CREATE TABLE paths (path BLOB PRIMARY KEY, stamp BLOB NOT NULL);
            CREATE TABLE objects (identity BLOB PRIMARY KEY);
            CREATE TABLE attempts (id INTEGER PRIMARY KEY, receipts INTEGER NOT NULL, summary BLOB NOT NULL);
            CREATE TABLE pauses (seq INTEGER PRIMARY KEY, id TEXT UNIQUE NOT NULL, body BLOB NOT NULL);
            CREATE TABLE pages (attempt INTEGER, page INTEGER, position BLOB NOT NULL,
                PRIMARY KEY(attempt,page));
        ").map_err(io::Error::other)?;
        Ok(Self { db })
    }

    pub(super) fn batch(&self, sql: &str) -> io::Result<()> {
        self.db.execute_batch(sql).map_err(io::Error::other)
    }

    pub(super) fn finish(
        &self,
        upload: &RecordedUpload,
        outcome: &UploadOutcome,
    ) -> io::Result<()> {
        let state = match outcome {
            UploadOutcome::Completed(_) => AttemptState::Completed,
            UploadOutcome::NotSent(why) => AttemptState::NotSent(why.clone()),
            UploadOutcome::PossiblyAccepted { pause, .. } => AttemptState::PossiblyAccepted(*pause),
        };
        let summary = UploadAttempt::from_upload(upload, state);
        let count = i64::try_from(summary.count).map_err(io::Error::other)?;
        self.db
            .execute(
                "INSERT INTO attempts VALUES (?1,?2,?3)",
                params![summary.id.0, count, serde_json::to_vec(&summary)?],
            )
            .map_err(io::Error::other)?;
        Ok(())
    }

    pub(super) fn known(&self, o: &Observation) -> io::Result<bool> {
        let mut sql = self
            .db
            .prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM paths WHERE path=?1)
                 OR EXISTS(SELECT 1 FROM objects WHERE identity=?2)",
            )
            .map_err(io::Error::other)?;
        sql.query_row(
            params![
                o.path.as_os_str().as_bytes(),
                serde_json::to_vec(&o.stamp.identity())?
            ],
            |r| r.get(0),
        )
        .map_err(io::Error::other)
    }

    pub(super) fn seen(&self, o: &Observation) -> io::Result<bool> {
        let mut sql = self
            .db
            .prepare_cached("SELECT stamp FROM paths WHERE path=?1")
            .map_err(io::Error::other)?;
        let data: Option<Vec<u8>> = sql
            .query_row([o.path.as_os_str().as_bytes()], |r| r.get(0))
            .optional()
            .map_err(io::Error::other)?;
        Ok(data
            .as_deref()
            .map(serde_json::from_slice::<FileStamp>)
            .transpose()?
            == Some(o.stamp))
    }

    pub(super) fn changed(&self, o: &Observation) -> io::Result<bool> {
        Ok(self.known(o)? && !self.seen(o)?)
    }

    pub(super) fn remember(&self, o: &Observation) -> io::Result<()> {
        self.db
            .execute(
                "INSERT OR REPLACE INTO paths VALUES (?1,?2)",
                params![o.path.as_os_str().as_bytes(), serde_json::to_vec(&o.stamp)?],
            )
            .map_err(io::Error::other)?;
        self.db
            .execute(
                "INSERT OR IGNORE INTO objects VALUES (?1)",
                [serde_json::to_vec(&o.stamp.identity())?],
            )
            .map_err(io::Error::other)?;
        Ok(())
    }

    pub(super) fn pause(&self, id: UploadPauseId) -> io::Result<Option<UploadPause>> {
        let bytes: Option<Vec<u8>> = self
            .db
            .query_row(
                "SELECT body FROM pauses WHERE id=?1",
                [String::from(id)],
                |r| r.get(0),
            )
            .optional()
            .map_err(io::Error::other)?;
        Ok(bytes.as_deref().map(serde_json::from_slice).transpose()?)
    }

    pub(super) fn insert(&self, pause: &UploadPause) -> io::Result<()> {
        self.db
            .execute(
                "INSERT INTO pauses(id,body) VALUES (?1,?2)",
                params![String::from(pause.id), serde_json::to_vec(pause)?],
            )
            .map_err(io::Error::other)?;
        Ok(())
    }

    pub(super) fn resolve(
        &self,
        id: UploadPauseId,
        action: UploadRecoveryAction,
    ) -> io::Result<()> {
        let mut pause = self.pause(id)?.ok_or_else(|| invalid("missing pause"))?;
        pause.action = Some(action);
        self.db
            .execute(
                "UPDATE pauses SET body=?1 WHERE id=?2",
                params![serde_json::to_vec(&pause)?, String::from(id)],
            )
            .map_err(io::Error::other)?;
        Ok(())
    }

    pub(super) fn bookmark(&self, upload: &RecordedUpload, pos: Position) -> io::Result<()> {
        if upload.count.is_multiple_of(BOOKMARK_INTERVAL) {
            let page = i64::try_from(upload.count / BOOKMARK_INTERVAL).map_err(io::Error::other)?;
            self.db
                .execute(
                    "INSERT INTO pages VALUES (?1,?2,?3)",
                    params![upload.attempt.0, page, serde_json::to_vec(&pos)?],
                )
                .map_err(io::Error::other)?;
        }
        Ok(())
    }

    pub(super) fn receipts(
        &self,
        journal: &Journal,
        attempt: UploadAttemptId,
        count: u64,
        offset: u64,
    ) -> io::Result<Vec<Progress>> {
        if offset >= count {
            return Ok(Vec::new());
        }
        let page = i64::try_from(offset / BOOKMARK_INTERVAL).map_err(io::Error::other)?;
        let pos: Vec<u8> = self
            .db
            .query_row(
                "SELECT position FROM pages WHERE attempt=?1 AND page=?2",
                params![attempt.0, page],
                |r| r.get(0),
            )
            .map_err(io::Error::other)?;
        let n = count.saturating_sub(offset).min(RECEIPTS);
        journal.receipts(serde_json::from_slice(&pos)?, offset % BOOKMARK_INTERVAL, n)
    }

    pub(super) fn sequence(&self, id: UploadPauseId) -> io::Result<Option<i64>> {
        self.db
            .query_row(
                "SELECT seq FROM pauses WHERE id=?1",
                [String::from(id)],
                |r| r.get(0),
            )
            .optional()
            .map_err(io::Error::other)
    }

    pub(super) fn recent(&self, before: i64) -> io::Result<Vec<UploadPause>> {
        self.page(
            "SELECT body FROM pauses WHERE seq < ?1 ORDER BY seq DESC LIMIT ?2",
            before,
        )
    }

    pub(super) fn attempts(&self, before: i64) -> io::Result<Vec<UploadAttempt>> {
        self.page(
            "SELECT summary FROM attempts WHERE id < ?1 ORDER BY id DESC LIMIT ?2",
            before,
        )
    }

    fn page<T: DeserializeOwned>(&self, query: &str, before: i64) -> io::Result<Vec<T>> {
        let mut stmt = self.db.prepare_cached(query).map_err(io::Error::other)?;
        let limit = i64::try_from(SUMMARIES).map_err(io::Error::other)?;
        let mut rows = stmt.query([before, limit]).map_err(io::Error::other)?;
        let mut page = Vec::new();
        while let Some(row) = rows.next().map_err(io::Error::other)? {
            let bytes = row
                .get_ref(0)
                .map_err(io::Error::other)?
                .as_blob()
                .map_err(io::Error::other)?;
            page.push(serde_json::from_slice(bytes)?);
        }
        Ok(page)
    }

    pub(super) fn receipt_count(&self, id: UploadAttemptId) -> io::Result<Option<u64>> {
        let count: Option<i64> = self
            .db
            .query_row("SELECT receipts FROM attempts WHERE id=?1", [id.0], |row| {
                row.get(0)
            })
            .optional()
            .map_err(io::Error::other)?;
        count
            .map(u64::try_from)
            .transpose()
            .map_err(io::Error::other)
    }
}
