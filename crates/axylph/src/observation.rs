//! Published state shared by ingestion, profiling, and HTTP.

use core::fmt;
use std::sync::Arc;

use sylph::profile::{Profile, ProfileError};

use crate::Error;

/// Identifies one fixed-reference analysis, not the sample or its uploads.
///
/// ```
/// fn handoff_path(id: axylph::SessionId) -> String {
///     format!("/sessions/{id}/handoff")
/// }
/// ```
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
///
/// ```
/// let empty = axylph::ProcessedCheckpoint::default();
/// assert_eq!((empty.reads(), empty.bases()), (0, 0));
/// ```
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ProcessedCheckpoint {
    /// Fully processed reads, including duplicates and reads without markers.
    pub(crate) reads: u64,
    /// Sequence bases in the fully processed prefix.
    pub(crate) bases: u64,
}

impl ProcessedCheckpoint {
    /// Number of completely processed reads.
    ///
    /// ```
    /// let prefix = axylph::Observation::default().processed();
    /// assert_eq!(prefix.reads(), 0);
    /// ```
    #[inline]
    #[must_use]
    pub const fn reads(self) -> u64 {
        self.reads
    }

    /// Number of bases in those complete reads.
    ///
    /// ```
    /// use axylph::ProcessedCheckpoint;
    ///
    /// fn bases_since(before: ProcessedCheckpoint, after: ProcessedCheckpoint) -> Option<u64> {
    ///     after.bases().checked_sub(before.bases())
    /// }
    /// ```
    #[inline]
    #[must_use]
    pub const fn bases(self) -> u64 {
        self.bases
    }
}

/// A successful cumulative calculation and the evidence it covers.
///
/// ```
/// fn report(snapshot: &axylph::ProfileSnapshot) {
///     let reads = snapshot.checkpoint().reads();
///     println!("{}: {reads} reads", snapshot.profile().sample_name);
/// }
/// ```
#[derive(Debug)]
pub struct ProfileSnapshot {
    session_id: SessionId,
    checkpoint: ProcessedCheckpoint,
    profile: Profile,
}

impl ProfileSnapshot {
    #[inline]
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
    ///
    /// ```
    /// use axylph::ProfileSnapshot;
    ///
    /// fn same_analysis(a: &ProfileSnapshot, b: &ProfileSnapshot) -> bool {
    ///     a.session_id() == b.session_id()
    /// }
    /// ```
    #[inline]
    #[must_use]
    pub const fn session_id(&self) -> SessionId {
        self.session_id
    }

    /// Processed evidence captured with the calculation's scientific input.
    ///
    /// ```
    /// # fn check(view: &axylph::Observation) {
    /// if let Some(snapshot) = view.snapshot() {
    ///     let covered = snapshot.checkpoint();
    ///     assert!(covered.reads() <= view.processed().reads());
    /// }
    /// # }
    /// ```
    #[inline]
    #[must_use]
    pub const fn checkpoint(&self) -> ProcessedCheckpoint {
        self.checkpoint
    }

    /// Sylph's scientific results, without cloning their rows.
    ///
    /// ```
    /// # fn list_hits(snapshot: &axylph::ProfileSnapshot) {
    /// for row in &snapshot.profile().rows {
    ///     println!("{}", row.genome_name);
    /// }
    /// # }
    /// ```
    #[inline]
    #[must_use]
    pub const fn profile(&self) -> &Profile {
        &self.profile
    }
}

/// A failed periodic calculation, not a successful empty result.
///
/// ```
/// fn report(failure: &axylph::RefreshFailure) {
///     let reads = failure.checkpoint().reads();
///     eprintln!("refresh at {reads} reads failed: {}", failure.error());
/// }
/// ```
#[derive(Debug)]
pub struct RefreshFailure {
    checkpoint: ProcessedCheckpoint,
    error: ProfileError,
}

impl RefreshFailure {
    #[inline]
    pub(crate) const fn new(checkpoint: ProcessedCheckpoint, error: ProfileError) -> Self {
        Self { checkpoint, error }
    }

    /// Evidence supplied to the failed calculation.
    ///
    /// ```
    /// # fn check(view: &axylph::Observation) {
    /// if let Some(failure) = view.refresh_error() {
    ///     let more_reads = view.processed().reads() > failure.checkpoint().reads();
    ///     println!("new evidence since failure: {more_reads}");
    /// }
    /// # }
    /// ```
    #[inline]
    #[must_use]
    pub const fn checkpoint(&self) -> ProcessedCheckpoint {
        self.checkpoint
    }

    /// The scientific failure. Older successful results remain available.
    ///
    /// ```
    /// use sylph::profile::ProfileError;
    ///
    /// # fn report(failure: &axylph::RefreshFailure) {
    /// if let ProfileError::InsufficientEvidence(reason) = failure.error() {
    ///     eprintln!("not enough evidence: {reason}");
    /// }
    /// # }
    /// ```
    #[inline]
    #[must_use]
    pub const fn error(&self) -> &ProfileError {
        &self.error
    }
}

/// Worker lifecycle. Finality is reported separately by [`Observation::finish_outcome`].
///
/// ```
/// use axylph::{Observation, SessionState};
///
/// assert_eq!(Observation::default().state(), SessionState::Open);
/// ```
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum SessionState {
    /// Read admission is open; an ingestion error may independently block reads.
    ///
    /// ```
    /// # fn check(view: &axylph::Observation) {
    /// if view.state() == axylph::SessionState::Open && view.ingestion_error().is_none() {
    ///     println!("ingestion is open");
    /// }
    /// # }
    /// ```
    #[default]
    Open,
    /// Admission is closed; already admitted work is draining.
    ///
    /// ```
    /// # fn check(view: &axylph::Observation) {
    /// if view.state() == axylph::SessionState::Stopping {
    ///     println!("waiting for admitted work");
    /// }
    /// # }
    /// ```
    Stopping,
    /// Admitted work has stopped. A recorded successful finish establishes finality.
    ///
    /// ```
    /// # fn check(view: &axylph::Observation) {
    /// if view.state() == axylph::SessionState::Stopped && view.finish_outcome().is_none() {
    ///     println!("stopped without a completed finish");
    /// }
    /// # }
    /// ```
    Stopped,
}

/// Everything retired together when an analysis ends or is replaced.
#[derive(Clone, Debug)]
pub struct PublishedSession {
    id: SessionId,
    reference: Option<Arc<str>>,
    snapshot: Option<Arc<ProfileSnapshot>>,
    refresh_error: Option<Arc<RefreshFailure>>,
}

impl PublishedSession {
    fn startup(id: SessionId) -> Self {
        Self {
            id,
            reference: Some(Arc::from("startup")),
            snapshot: None,
            refresh_error: None,
        }
    }

    pub(crate) fn from_profile(
        snapshot: Arc<ProfileSnapshot>,
        reference: Option<Arc<str>>,
    ) -> Self {
        Self {
            id: snapshot.session_id(),
            reference,
            snapshot: Some(snapshot),
            refresh_error: None,
        }
    }

    pub(crate) fn checkpoint(&self) -> Option<ProcessedCheckpoint> {
        self.snapshot.as_ref().map(|snapshot| snapshot.checkpoint())
    }
}

/// Immutable current session state, cheaply shared with observers.
/// Current progress can be ahead of the latest successful profile's checkpoint.
///
/// ```
/// let initial = axylph::Observation::default();
/// assert!(initial.session_id().is_none());
/// assert!(initial.snapshot().is_none());
/// ```
#[derive(Clone, Debug, Default)]
pub struct Observation {
    session: Option<PublishedSession>,
    /// Latest fully processed prefix.
    processed: ProcessedCheckpoint,
    /// Worker and admission lifecycle.
    state: SessionState,
    /// Persistent ingestion or worker failure, if recorded.
    ingestion_error: Option<Arc<Error>>,
    finish_outcome: Option<Result<Arc<ProfileSnapshot>, Arc<Error>>>,
}

impl Observation {
    #[inline]
    pub(crate) fn activate(&mut self, id: SessionId) {
        self.session = Some(PublishedSession::startup(id));
    }

    #[inline]
    pub(crate) fn replace_session(&mut self, session: Option<PublishedSession>) {
        self.session = session;
    }

    #[inline]
    pub(crate) fn record_ingestion(
        &mut self,
        processed: ProcessedCheckpoint,
        failure: Option<&Arc<Error>>,
    ) {
        self.processed = processed;
        self.ingestion_error = failure.cloned();
    }

    #[inline]
    pub(crate) const fn begin_stopping(&mut self) {
        self.state = SessionState::Stopping;
    }

    pub(crate) fn record_refresh(
        &mut self,
        result: Result<Arc<ProfileSnapshot>, Arc<RefreshFailure>>,
    ) {
        let Some(session) = &mut self.session else {
            return;
        };
        match result {
            Ok(snapshot) => {
                session.snapshot = Some(snapshot);
                session.refresh_error = None;
            },
            Err(failure) => session.refresh_error = Some(failure),
        }
    }

    pub(crate) fn stop(
        &mut self,
        finish: Option<Result<Arc<ProfileSnapshot>, Arc<Error>>>,
        failure: Option<&Arc<Error>>,
    ) {
        if let Some(Ok(snapshot)) = &finish {
            self.record_refresh(Ok(Arc::clone(snapshot)));
        }
        self.finish_outcome = finish;
        if let Some(failure) = failure {
            self.ingestion_error = Some(Arc::clone(failure));
        }
        self.state = SessionState::Stopped;
    }

    /// Active (or finally retained) session. None means accumulation only.
    ///
    /// ```
    /// fn end_path(view: &axylph::Observation) -> Option<String> {
    ///     view.session_id().map(|id| format!("/sessions/{id}"))
    /// }
    /// ```
    #[inline]
    #[must_use]
    pub const fn session_id(&self) -> Option<SessionId> {
        match &self.session {
            Some(session) => Some(session.id),
            None => None,
        }
    }

    /// Operator-configured name, or `"startup"` for an initial profiler.
    /// A profiler supplied directly at runtime need not have a name.
    ///
    /// ```
    /// # fn show(view: &axylph::Observation) {
    /// if let Some(name) = view.reference() {
    ///     println!("reference: {name}");
    /// }
    /// # }
    /// ```
    #[inline]
    #[must_use]
    pub fn reference(&self) -> Option<&str> {
        self.session.as_ref()?.reference.as_deref()
    }

    /// Current server-authoritative processed totals, not receipt totals.
    ///
    /// ```
    /// let view = axylph::Observation::default();
    /// assert_eq!(view.processed(), axylph::ProcessedCheckpoint::default());
    /// ```
    #[inline]
    #[must_use]
    pub const fn processed(&self) -> ProcessedCheckpoint {
        self.processed
    }

    /// Latest successful profile, if any. Sharing it does not copy scientific rows.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use axylph::{Observation, ProfileSnapshot};
    ///
    /// fn retain(view: &Observation) -> Option<Arc<ProfileSnapshot>> {
    ///     view.snapshot().cloned()
    /// }
    /// ```
    #[inline]
    #[must_use]
    pub const fn snapshot(&self) -> Option<&Arc<ProfileSnapshot>> {
        match &self.session {
            Some(session) => session.snapshot.as_ref(),
            None => None,
        }
    }

    /// Whether admission is open, draining, or stopped.
    ///
    /// ```
    /// fn stopped(view: &axylph::Observation) -> bool {
    ///     view.state() == axylph::SessionState::Stopped
    /// }
    /// ```
    #[inline]
    #[must_use]
    pub const fn state(&self) -> SessionState {
        self.state
    }

    /// A failure that stopped scientific ingestion or the session worker.
    ///
    /// ```
    /// # fn report(view: &axylph::Observation) {
    /// if let Some(error) = view.ingestion_error() {
    ///     eprintln!("ingestion stopped: {error}");
    /// }
    /// # }
    /// ```
    #[inline]
    #[must_use]
    pub const fn ingestion_error(&self) -> Option<&Arc<Error>> {
        self.ingestion_error.as_ref()
    }

    /// Latest failed refresh, cleared by a later successful calculation.
    ///
    /// ```
    /// # fn report(view: &axylph::Observation) {
    /// if let Some(failure) = view.refresh_error() {
    ///     eprintln!("latest refresh failed: {}", failure.error());
    /// }
    /// # }
    /// ```
    #[inline]
    #[must_use]
    pub const fn refresh_error(&self) -> Option<&Arc<RefreshFailure>> {
        match &self.session {
            Some(session) => session.refresh_error.as_ref(),
            None => None,
        }
    }

    /// Completed finish result, retained after shutdown. `None` means no completed
    /// finish, not a successful empty profile. Only `Some(Ok(...))` establishes finality.
    /// An ingestion error remains independently visible, even for a final profile.
    ///
    /// ```
    /// # fn report(view: &axylph::Observation) {
    /// match view.finish_outcome() {
    ///     Some(Ok(snapshot)) => println!("final: {} reads", snapshot.checkpoint().reads()),
    ///     Some(Err(error)) => eprintln!("finish failed: {error}"),
    ///     None => println!("no completed finish"),
    /// }
    /// # }
    /// ```
    #[inline]
    #[must_use]
    pub const fn finish_outcome(&self) -> Option<&Result<Arc<ProfileSnapshot>, Arc<Error>>> {
        self.finish_outcome.as_ref()
    }
}
