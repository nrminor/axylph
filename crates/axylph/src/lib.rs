//! Transfer sequencing reads and observe cumulative in-memory sylph profiles.
//!
//! Uploads share a receiver's fixed scientific parameters and duplicate history.
//! [`Session`] adds periodic profiles; [`Receiver`] also supports sketch-only use.
//! Neither interface retains raw reads or persists session state.
//!
//! On macOS and Linux, `FastqWatcher` watches a directory for quiet FASTQ
//! files and guards each upload against a change of receiver ingestion.
//! The saved run records delivery state, not the receiver's scientific state.

mod client;
mod error;
mod ingestion;
mod observation;
mod protocol;
mod receiver;
mod session;
#[cfg(any(target_os = "macos", target_os = "linux"))]
mod watch;

use serde::{Deserialize, Serialize};

pub use self::{
    client::Client,
    error::Error,
    ingestion::IngestionStatus,
    observation::{
        Observation, ProcessedCheckpoint, ProfileSnapshot, RefreshFailure, SessionId, SessionState,
    },
    protocol::IngestionId,
    receiver::Receiver,
    session::{Server, ServerBuilder, Session, SessionBuilder},
};
#[cfg(any(target_os = "macos", target_os = "linux"))]
pub use watch::{
    AttemptState, FastqWatcher, FileStamp, UploadAttempt, UploadAttemptId, UploadFailure,
    UploadPause, UploadPauseCause, UploadPauseId, UploadRecoveryAction, WatchBuilder, WatchError,
    WatchSettings, WatchStatus,
};

/// Bounds for one decoded read batch, not the total upload.
///
/// ```
/// use axylph::Limits;
///
/// assert!(Limits::new(4096, 32).is_ok());
/// assert!(Limits::new(0, 32).is_err());
/// assert!(Limits::new(1_048_577, 32).is_err());
/// ```
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// Maximum combined identifier, sequence, and quality bytes in a batch.
    pub(crate) batch_bytes: usize,
    /// Maximum number of reads in a batch.
    pub(crate) batch_reads: usize,
}

impl Limits {
    /// Set the maximum sequence, quality, and identifier bytes and read count.
    ///
    /// ```
    /// use axylph::{Error, Limits};
    ///
    /// let limits = Limits::new(4096, 0);
    /// assert!(matches!(limits, Err(Error::InvalidLimits { batch_reads: 0, .. })));
    /// ```
    ///
    /// # Errors
    /// Returns an error for zero limits or limits above the prototype's
    /// supported maxima: 1 MiB of data and 16,384 reads per batch.
    pub fn new(batch_bytes: usize, batch_reads: usize) -> Result<Self, Error> {
        if !(1..=1_048_576).contains(&batch_bytes) || !(1..=16_384).contains(&batch_reads) {
            return Err(Error::InvalidLimits {
                batch_bytes,
                batch_reads,
            });
        }
        Ok(Self {
            batch_bytes,
            batch_reads,
        })
    }
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            batch_bytes: 1_048_576,
            batch_reads: 1024,
        }
    }
}

/// Cumulative validation counts for one upload, not the sample or durable storage.
///
/// The receiver emits a batch receipt after adding that batch to its sketch.
/// Missing receipts do not imply rejection: cancellation can lose a receipt
/// for accepted data. These counts do not make retries safe.
///
/// ```
/// use axylph::Progress;
///
/// let receipt: Progress = serde_json::from_str(r#"{"reads":2,"bases":900,"complete":false}"#)?;
/// assert_eq!((receipt.reads, receipt.bases), (2, 900));
/// assert!(!receipt.complete);
/// # Ok::<(), serde_json::Error>(())
/// ```
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Progress {
    /// Number of reads validated by the receiver.
    ///
    /// ```
    /// let initial = axylph::Progress::default();
    /// assert_eq!(initial.reads, 0);
    /// ```
    pub reads: u64,
    /// Number of sequence bases validated by the receiver.
    ///
    /// ```
    /// fn new_bases(previous: axylph::Progress, current: axylph::Progress) -> Option<u64> {
    ///     current.bases.checked_sub(previous.bases)
    /// }
    /// ```
    pub bases: u64,
    /// True at request EOF. The client also checks its input before reporting it.
    ///
    /// ```
    /// let initial = axylph::Progress::default();
    /// assert!(!initial.complete);
    /// ```
    pub complete: bool,
}
