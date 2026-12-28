//! Published state shared by ingestion, profiling, and HTTP.

use core::fmt;
use std::sync::Arc;

use sylph::profile::{Profile, ProfileError};

use crate::Error;

/// Identifies one fixed-reference analysis, not the sample or its uploads.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SessionId(u128);

impl SessionId {
    pub(crate) fn parse(text: &str) -> Option<Self> {
        if text.len() != 32 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        u128::from_str_radix(text, 16).ok().map(Self)
    }

    pub(crate) fn fresh() -> Result<Self, Error> {
        let mut bytes = [0; 16];
        getrandom::fill(&mut bytes).map_err(Error::SessionIdentity)?;
        Ok(Self(u128::from_be_bytes(bytes)))
    }
}

impl fmt::Display for SessionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:032x}", self.0)
    }
}

/// Server-authoritative totals for a completely processed read prefix.
/// Counts include duplicates and reads contributing no markers.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ProcessedCheckpoint {
    /// Fully processed reads, including duplicates and reads without markers.
    pub(crate) reads: u64,
    /// Sequence bases in the fully processed prefix.
    pub(crate) bases: u64,
}

impl ProcessedCheckpoint {
    /// Number of completely processed reads.
    #[must_use]
    pub const fn reads(self) -> u64 {
        self.reads
    }

    /// Number of bases in those complete reads.
    #[must_use]
    pub const fn bases(self) -> u64 {
        self.bases
    }
}

/// A successful cumulative calculation and the evidence it covers.
#[derive(Debug)]
pub struct ProfileSnapshot {
    session_id: SessionId,
    checkpoint: ProcessedCheckpoint,
    profile: Profile,
}

impl ProfileSnapshot {
    pub(crate) const fn new(
        session_id: SessionId,
        checkpoint: ProcessedCheckpoint,
        profile: Profile,
    ) -> Self {
        Self {
            session_id,
            checkpoint,
            profile,
        }
    }

    /// The session whose fixed profiler produced these rows.
    #[must_use]
    pub const fn session_id(&self) -> SessionId {
        self.session_id
    }

    /// Processed evidence captured with the calculation's scientific input.
    #[must_use]
    pub const fn checkpoint(&self) -> ProcessedCheckpoint {
        self.checkpoint
    }

    /// Sylph's scientific results, without cloning their rows.
    #[must_use]
    pub const fn profile(&self) -> &Profile {
        &self.profile
    }
}

/// A failed periodic calculation, not a successful empty result.
#[derive(Debug)]
pub struct RefreshFailure {
    checkpoint: ProcessedCheckpoint,
    error: ProfileError,
}

impl RefreshFailure {
    pub(crate) const fn new(checkpoint: ProcessedCheckpoint, error: ProfileError) -> Self {
        Self { checkpoint, error }
    }

    /// Evidence supplied to the failed calculation.
    #[must_use]
    pub const fn checkpoint(&self) -> ProcessedCheckpoint {
        self.checkpoint
    }

    /// The scientific failure. Older successful results remain available.
    #[must_use]
    pub const fn error(&self) -> &ProfileError {
        &self.error
    }
}

/// Worker lifecycle. Finality is reported separately by [`Observation::finish_outcome`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum SessionState {
    /// Read admission is open; an ingestion error may independently block reads.
    #[default]
    Open,
    /// Admission is closed; already admitted work is draining.
    Stopping,
    /// Admitted work has stopped. A recorded successful finish establishes finality.
    Stopped,
}

/// Immutable current session state, cheaply shared with observers.
/// Current progress can be ahead of the latest successful profile's checkpoint.
#[derive(Clone, Debug, Default)]
pub struct Observation {
    session_id: Option<SessionId>,
    reference: Option<Arc<str>>,
    /// Latest fully processed prefix.
    processed: ProcessedCheckpoint,
    /// Most recent successful calculation, possibly behind `processed`.
    snapshot: Option<Arc<ProfileSnapshot>>,
    /// Worker and admission lifecycle.
    state: SessionState,
    /// Persistent ingestion or worker failure, if recorded.
    ingestion_error: Option<Arc<Error>>,
    /// Most recent refresh failure since the last successful calculation.
    refresh_error: Option<Arc<RefreshFailure>>,
    finish_outcome: Option<Result<Arc<ProfileSnapshot>, Arc<Error>>>,
}

impl Observation {
    pub(crate) fn activate(&mut self, id: SessionId, reference: Arc<str>) {
        self.session_id = Some(id);
        self.reference = Some(reference);
    }

    pub(crate) fn replace_session(
        &mut self,
        snapshot: Option<Arc<ProfileSnapshot>>,
        reference: Option<Arc<str>>,
    ) {
        self.session_id = snapshot.as_ref().map(|snapshot| snapshot.session_id());
        self.reference = reference;
        self.snapshot = snapshot;
        self.refresh_error = None;
    }

    pub(crate) fn record_ingestion(
        &mut self,
        processed: ProcessedCheckpoint,
        failure: Option<&Arc<Error>>,
    ) {
        self.processed = processed;
        self.ingestion_error = failure.cloned();
    }

    pub(crate) const fn begin_stopping(&mut self) {
        self.state = SessionState::Stopping;
    }

    pub(crate) fn record_refresh(
        &mut self,
        result: Result<Arc<ProfileSnapshot>, Arc<RefreshFailure>>,
    ) {
        match result {
            Ok(snapshot) => {
                self.snapshot = Some(snapshot);
                self.refresh_error = None;
            },
            Err(failure) => {
                self.refresh_error = Some(failure);
            },
        }
    }

    pub(crate) fn stop(
        &mut self,
        finish: Option<Result<Arc<ProfileSnapshot>, Arc<Error>>>,
        failure: Option<&Arc<Error>>,
    ) {
        if let Some(Ok(snapshot)) = &finish {
            self.snapshot = Some(Arc::clone(snapshot));
            self.refresh_error = None;
        }
        self.finish_outcome = finish;
        if let Some(failure) = failure {
            self.ingestion_error = Some(Arc::clone(failure));
        }
        self.state = SessionState::Stopped;
    }

    /// Active (or finally retained) session. None means accumulation only.
    #[must_use]
    pub const fn session_id(&self) -> Option<SessionId> {
        self.session_id
    }

    /// Operator-configured name, if this session was started from a named database.
    #[must_use]
    pub fn reference(&self) -> Option<&str> {
        self.reference.as_deref()
    }

    /// Current server-authoritative processed totals, not receipt totals.
    #[must_use]
    pub const fn processed(&self) -> ProcessedCheckpoint {
        self.processed
    }

    /// Latest successful profile, if any. Sharing it does not copy scientific rows.
    #[must_use]
    pub const fn snapshot(&self) -> Option<&Arc<ProfileSnapshot>> {
        self.snapshot.as_ref()
    }

    /// Whether admission is open, draining, or stopped.
    #[must_use]
    pub const fn state(&self) -> SessionState {
        self.state
    }

    /// A failure that stopped scientific ingestion or the session worker.
    #[must_use]
    pub const fn ingestion_error(&self) -> Option<&Arc<Error>> {
        self.ingestion_error.as_ref()
    }

    /// Latest failed refresh, cleared by a later successful calculation.
    #[must_use]
    pub const fn refresh_error(&self) -> Option<&Arc<RefreshFailure>> {
        self.refresh_error.as_ref()
    }

    /// Completed finish result, retained after shutdown. `None` means no completed
    /// finish, not a successful empty profile. Only `Some(Ok(...))` establishes finality.
    /// An ingestion error remains independently visible, even for a final profile.
    #[must_use]
    pub const fn finish_outcome(&self) -> Option<&Result<Arc<ProfileSnapshot>, Arc<Error>>> {
        self.finish_outcome.as_ref()
    }
}
