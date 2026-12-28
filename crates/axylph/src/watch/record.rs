//! Stable observations, upload outcomes and operator decisions shared by recording and replay.
use super::{UploadPauseId, WatchSettings, invalid, random_id, unix_path};
use crate::Progress;
use core::{fmt, str::FromStr};
use serde::{Deserialize, Serialize};
use std::{
    fs::Metadata,
    io,
    os::unix::{ffi::OsStrExt, fs::MetadataExt},
    path::{Component, Path, PathBuf},
};

/// Metadata observed together on a local Unix file, not a content fingerprint.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct FileStamp {
    /// Device number.
    pub dev: u64,
    /// Inode number on this device.
    pub ino: u64,
    /// Length in bytes.
    pub len: u64,
    /// Modification time as Unix seconds and nanoseconds.
    pub modified: (i64, i64),
    /// Metadata change time as Unix seconds and nanoseconds, not creation time.
    pub changed: (i64, i64),
}

impl FileStamp {
    pub(super) fn read(m: &Metadata) -> io::Result<Self> {
        if !m.is_file() {
            return Err(invalid("expected a regular FASTQ file"));
        }
        Ok(Self {
            dev: m.dev(),
            ino: m.ino(),
            len: m.len(),
            modified: (m.mtime(), m.mtime_nsec()),
            changed: (m.ctime(), m.ctime_nsec()),
        })
    }

    pub(super) const fn identity(self) -> (u64, u64) {
        (self.dev, self.ino)
    }

    pub(super) fn valid(self) -> bool {
        [self.modified.1, self.changed.1]
            .iter()
            .all(|n| (0..1_000_000_000).contains(n))
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Observation {
    #[serde(with = "unix_path")]
    pub(super) path: PathBuf,
    pub(super) stamp: FileStamp,
}

impl Observation {
    pub(super) fn eligible(path: &Path) -> bool {
        let name = path.as_os_str().as_encoded_bytes();
        name.ends_with(b".fastq") || name.ends_with(b".fastq.gz")
    }

    pub(super) fn valid(&self, settings: &WatchSettings) -> bool {
        if !self.stamp.valid() || !Self::eligible(&self.path) {
            return false;
        }
        let Ok(relative) = self.path.strip_prefix(&settings.input) else {
            return false;
        };
        if relative.as_os_str().is_empty()
            || (!settings.recursive && relative.components().count() != 1)
        {
            return false;
        }

        // Path comparison normalizes repeated separators and ".". The journal
        // and index need a single byte spelling for each observed path.
        let mut expected = settings.input.clone();
        for part in relative.components() {
            let Component::Normal(name) = part else {
                return false;
            };
            if name.as_bytes().starts_with(b".") {
                return false;
            }
            expected.push(name);
        }
        expected.as_os_str() == self.path.as_os_str()
    }
}

/// Identifies one attempt within a single saved run, not a recovery decision.
/// The same number may refer to unrelated attempts in different runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "u64")]
pub struct UploadAttemptId(pub(super) i64);

impl TryFrom<u64> for UploadAttemptId {
    type Error = &'static str;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        match i64::try_from(value) {
            Ok(id) if id > 0 => Ok(Self(id)),
            _ => Err("expected a positive attempt id within the journal range"),
        }
    }
}

impl FromStr for UploadAttemptId {
    type Err = &'static str;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        value
            .parse::<u64>()
            .map_err(|_| "invalid attempt id")?
            .try_into()
    }
}

impl fmt::Display for UploadAttemptId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// An operator decision, independent of delivery or acceptance.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum UploadRecoveryAction {
    /// Leave this observation unresolved and continue to the next item.
    Skip,
    /// Permanently close this watcher run, without finalizing the sample.
    Stop,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum Record {
    Attempt(Observation),
    Receipt(Progress),
    Outcome(UploadOutcome),
    Changed(Vec<ChangedFile>),
    Decision {
        pause: UploadPauseId,
        action: UploadRecoveryAction,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ChangedFile {
    pub(super) pause: UploadPauseId,
    pub(super) observation: Observation,
}

#[derive(Serialize, Deserialize)]
pub(super) enum UploadOutcome {
    Completed(Progress),
    NotSent(String),
    PossiblyAccepted {
        pause: UploadPauseId,
        cause: UploadFailure,
    },
}

impl UploadOutcome {
    pub(super) fn possibly_accepted(cause: UploadFailure) -> io::Result<Self> {
        Ok(Self::PossiblyAccepted {
            pause: UploadPauseId(random_id()?),
            cause,
        })
    }
}

/// Why an attempted upload could not be recorded as complete.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum UploadFailure {
    /// The attempt had no recorded outcome when the watcher reopened.
    Interrupted,
    /// A transfer failed after acceptance became possible.
    Transfer(String),
    /// The retained handle supplied different metadata after checked completion.
    SourceChanged(FileStamp),
    /// The retained handle could not be inspected after checked completion.
    SourceUnavailable(String),
}

#[derive(Serialize)]
pub(super) struct RecordedUpload {
    pub(super) observation: Observation,
    pub(super) attempt: UploadAttemptId,
    pub(super) count: u64,
    pub(super) last: Option<Progress>,
}

impl RecordedUpload {
    pub(super) const fn new(observation: Observation, attempt: UploadAttemptId) -> Self {
        Self {
            observation,
            attempt,
            count: 0,
            last: None,
        }
    }
}

/// An operator decision point retained even after Skip or Stop.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UploadPause {
    /// Identity of this pause, unchanged across reopens.
    pub id: UploadPauseId,
    /// Source path as recorded, even if it no longer exists.
    #[serde(with = "unix_path")]
    pub path: PathBuf,
    /// Metadata at discovery or at the start of the attempt.
    pub observed: FileStamp,
    /// Why uploads paused.
    #[serde(flatten)]
    pub cause: UploadPauseCause,
    /// None also covers queued changes left undecided by an earlier Stop.
    pub action: Option<UploadRecoveryAction>,
}

/// Whether this pause resulted from an upload or from a later scan.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "reason")]
pub enum UploadPauseCause {
    /// The receiver may already have accepted reads. Do not retry automatically.
    PossiblyAccepted {
        /// Run-local key for [`super::FastqWatcher::receipts`].
        attempt: UploadAttemptId,
        /// Number of retained receipts, not a measure of receiver acceptance.
        count: u64,
        /// Last retained receipt, not a checked completion.
        last: Option<Progress>,
        /// What prevented a recorded completion.
        failure: UploadFailure,
    },
    /// A completed or skipped file changed. No upload of this observation was attempted.
    ChangedSincePriorObservation,
}

/// Delivery state, independent of any later Skip or Stop.
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum AttemptState {
    /// Intent recorded, no durable outcome yet.
    Active,
    /// Checked completion and stable source.
    Completed,
    /// Failure before transmission.
    NotSent(String),
    /// Consult this pause for the reason and any later decision.
    PossiblyAccepted(UploadPauseId),
}

/// A run-local lookup key and progress summary, not permission to retry.
#[derive(Debug, Serialize, Deserialize)]
pub struct UploadAttempt {
    /// Opaque within one saved run. Never use it to submit a decision.
    pub id: UploadAttemptId,
    /// Source path at the time of the attempt.
    #[serde(with = "unix_path")]
    pub path: PathBuf,
    /// Number of surviving receipts.
    pub count: u64,
    /// Last surviving receipt, if any.
    pub last: Option<Progress>,
    /// Original delivery state.
    pub state: AttemptState,
}

impl UploadAttempt {
    pub(super) fn from_upload(upload: &RecordedUpload, state: AttemptState) -> Self {
        Self {
            id: upload.attempt,
            path: upload.observation.path.clone(),
            count: upload.count,
            last: upload.last,
            state,
        }
    }
}
