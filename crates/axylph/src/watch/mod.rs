//! Exclusive ownership, operation and offline recovery of local FASTQ watcher runs.
mod control;
mod discovery;
mod history;
mod index;
mod journal;
mod record;
mod run;

use crate::{Client, IngestionId, Limits};
use core::{cell::OnceCell, net::SocketAddr, time::Duration};
use index::HistoryIndex;
use journal::Journal;
pub use record::{
    AttemptState, FileStamp, UploadAttempt, UploadAttemptId, UploadFailure, UploadPause,
    UploadPauseCause, UploadRecoveryAction,
};
use record::{Observation, RecordedUpload, UploadOutcome};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, VecDeque},
    fs::{self, File},
    io::{self, Read},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};
use tokio::task::spawn_blocking;
use tokio::time::Instant;

/// Why a watcher could not start or continue. Delivery uncertainty is instead
/// retained as an [`UploadPause`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum WatchError {
    /// Invalid settings or an unusable credential.
    #[error("watch settings: {0}")]
    Settings(#[source] io::Error),
    /// The receiver could not confirm its ingestion identity.
    #[error("could not verify receiver: {0}")]
    Receiver(#[source] crate::Error),
    /// Saved completions and skips must not be applied to another sample.
    #[error("receiver ingestion changed from {expected:?} to {actual:?}; refusing to resume")]
    ReceiverChanged {
        /// Ingestion recorded at creation.
        expected: IngestionId,
        /// Ingestion returned by the current receiver.
        actual: IngestionId,
    },
    /// The loopback operator interface could not start or continue.
    #[error("watch control: {0}")]
    Control(#[source] io::Error),
    /// The input tree could not be reconciled or opened safely.
    #[error("watch input {path:?}: {source}")]
    Input {
        /// Affected path.
        path: PathBuf,
        /// Filesystem or observation error.
        source: io::Error,
    },
    /// A particular frame could not be read or was not a valid next operation.
    #[error("cannot replay journal row {row}: {source}; preserve the saved run")]
    Replay {
        /// Zero-based frame number; the header is row zero.
        row: u64,
        /// Underlying decoding or state-transition error.
        source: io::Error,
    },
    /// Local lock, journal, checkpoint or disposable index failure.
    /// Contention retains [`io::ErrorKind::WouldBlock`].
    #[error("watch history: {0}; preserve the run and reopen after resolving the failure")]
    History(#[from] io::Error),
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_owned())
}

mod unix_path {
    use serde::{Deserialize, Deserializer, Serializer};
    use std::{
        ffi::OsString,
        os::unix::ffi::{OsStrExt, OsStringExt},
        path::{Path, PathBuf},
    };

    pub fn serialize<S: Serializer>(path: &Path, s: S) -> Result<S::Ok, S::Error> {
        match path.to_str() {
            Some(text) => s.serialize_str(text),
            None => s.serialize_bytes(path.as_os_str().as_bytes()),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<PathBuf, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum UnixPath {
            Text(String),
            Bytes(Vec<u8>),
        }
        let bytes = match UnixPath::deserialize(d)? {
            UnixPath::Text(text) => text.into_bytes(),
            UnixPath::Bytes(bytes) if core::str::from_utf8(&bytes).is_err() => bytes,
            UnixPath::Bytes(_) => {
                return Err(serde::de::Error::custom(
                    "expected a string for a UTF-8 path",
                ));
            },
        };
        if bytes.contains(&0) {
            return Err(serde::de::Error::custom("NUL in path"));
        }
        Ok(OsString::from_vec(bytes).into())
    }
}

mod batch_limits {
    use crate::Limits;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer>(limits: &Limits, s: S) -> Result<S::Ok, S::Error> {
        (limits.batch_bytes, limits.batch_reads).serialize(s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Limits, D::Error> {
        let (bytes, reads) = <(usize, usize)>::deserialize(d)?;
        Limits::new(bytes, reads).map_err(serde::de::Error::custom)
    }
}

/// Effective settings for a new watcher. No secrets are serialized.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WatchSettings {
    /// Upload batch bounds.
    #[serde(with = "batch_limits")]
    pub limits: Limits,
    /// Absolute directory to reconcile.
    #[serde(with = "unix_path")]
    pub input: PathBuf,
    /// Flight endpoint.
    pub server: String,
    /// Minimum observed stability, not proof of closure.
    pub quiet_period: Duration,
    /// Interval between directory observations.
    pub scan_interval: Duration,
    /// Include subdirectories.
    pub recursive: bool,
    /// Explicit loopback socket.
    pub control_address: String,
    /// Absolute path outside the input tree to a single-link regular file.
    /// Allow no group or other permissions. Use 64 hex digits and an optional LF.
    #[serde(with = "unix_path")]
    pub control_token_file: PathBuf,
}

impl WatchSettings {
    /// Flight origin shared by the CLI and the builder.
    pub const DEFAULT_SERVER: &str = "http://127.0.0.1:50051";
    /// Default cadence between reconciliations, independent of readiness.
    pub const DEFAULT_SCAN_MS: u64 = 1000;

    fn validate(&self) -> io::Result<()> {
        let address = "control_address must be a loopback IP and nonzero port";
        let addr: SocketAddr = self.control_address.parse().map_err(|_| invalid(address))?;
        if !addr.ip().is_loopback() || addr.port() == 0 {
            return Err(invalid(address));
        }
        let origin = "server must be an HTTP origin without credentials";
        let uri: hyper::Uri = self.server.parse().map_err(|_| invalid(origin))?;
        if uri.scheme_str() != Some("http")
            || uri.host().is_none()
            || uri.authority().is_some_and(|a| a.as_str().contains('@'))
            || uri.path() != "/"
            || uri.query().is_some()
        {
            return Err(invalid(origin));
        }
        if !self.input.is_absolute() || !self.control_token_file.is_absolute() {
            return Err(invalid(
                "input and control_token_file must be absolute paths",
            ));
        }
        if self.control_token_file.starts_with(&self.input) {
            return Err(invalid(
                "keep the control token outside the watched directory",
            ));
        }
        for (name, duration) in [
            ("quiet_period", self.quiet_period),
            ("scan_interval", self.scan_interval),
        ] {
            if duration.is_zero() || duration > Duration::from_hours(24) {
                return Err(invalid(&format!(
                    "{name} must be positive and at most 24 hours"
                )));
            }
        }
        Ok(())
    }

    fn authorization(&self, input_identity: (u64, u64)) -> io::Result<String> {
        let file = regular_file(&self.control_token_file)?;
        let m = file.metadata()?;
        if m.mode() & 0o077 != 0 || m.nlink() != 1 {
            return Err(invalid("expected a private token file"));
        }
        // A symlinked parent can hide a token inside the watched tree.
        // Compare the token's ancestors without requiring the input on reopen.
        let path = fs::canonicalize(&self.control_token_file)?;
        for parent in path.ancestors().skip(1) {
            let dir = parent.metadata()?;
            if (dir.dev(), dir.ino()) == input_identity {
                return Err(invalid(
                    "keep the control token outside the watched directory",
                ));
            }
        }
        let mut token = String::new();
        file.take(66).read_to_string(&mut token)?;
        let token = token.strip_suffix('\n').unwrap_or(&token);
        if token.len() != 64 || !token.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(invalid("expected a 64-hex-digit token"));
        }
        Ok(format!("Bearer {token}"))
    }
}

fn regular_file(path: &Path) -> io::Result<File> {
    let file = File::options()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    if !file.metadata()?.is_file() {
        return Err(invalid("expected a regular file"));
    }
    Ok(file)
}

/// Configure a watcher without contacting a receiver.
#[must_use]
pub struct WatchBuilder(WatchSettings);
impl WatchBuilder {
    /// Set upload batch bounds.
    pub const fn limits(mut self, limits: Limits) -> Self {
        self.0.limits = limits;
        self
    }

    /// Set the Flight endpoint.
    pub fn server(mut self, server: impl Into<String>) -> Self {
        self.0.server = server.into();
        self
    }

    /// Set the minimum stable interval.
    pub const fn quiet_period(mut self, quiet: Duration) -> Self {
        self.0.quiet_period = quiet;
        self
    }

    /// Set the reconciliation interval.
    pub const fn scan_interval(mut self, interval: Duration) -> Self {
        self.0.scan_interval = interval;
        self
    }

    /// Include nested files.
    pub const fn recursive(mut self, recursive: bool) -> Self {
        self.0.recursive = recursive;
        self
    }

    /// Set the loopback control socket.
    pub fn control_address(mut self, addr: impl Into<String>) -> Self {
        self.0.control_address = addr.into();
        self
    }

    /// Set the private token path.
    pub fn control_token_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.0.control_token_file = path.into();
        self
    }

    /// Validate settings and create a new saved run.
    ///
    /// # Errors
    /// See [`FastqWatcher::create`].
    pub async fn create(self, dir: impl AsRef<Path>) -> Result<FastqWatcher, WatchError> {
        FastqWatcher::create(dir, self.0).await
    }
}

const JOURNAL_VERSION: u8 = 6;

fn canonical_id(text: &str) -> bool {
    text.len() == 32 && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Header {
    version: u8,
    run: String,
    ingestion: IngestionId,
    input_identity: (u64, u64),
    settings: WatchSettings,
}

fn random_id() -> io::Result<u128> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(io::Error::other)?;
    Ok(u128::from_le_bytes(bytes))
}

impl Header {
    fn validate(&self) -> io::Result<()> {
        if self.version != JOURNAL_VERSION {
            return Err(invalid(&format!(
                "unsupported journal version {}; expected {JOURNAL_VERSION}",
                self.version
            )));
        }
        if !canonical_id(&self.run) {
            return Err(invalid("invalid run id"));
        }
        self.settings.validate()
    }
}

/// Identity of one recovery decision, independent of journal row numbers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct UploadPauseId(u128);

impl From<UploadPauseId> for String {
    fn from(id: UploadPauseId) -> Self {
        format!("{:032x}", id.0)
    }
}

impl TryFrom<String> for UploadPauseId {
    type Error = &'static str;

    fn try_from(s: String) -> Result<Self, Self::Error> {
        if !canonical_id(&s) {
            return Err("expected 32 lowercase hexadecimal digits");
        }
        u128::from_str_radix(&s, 16)
            .map(Self)
            .map_err(|_| "invalid pause id")
    }
}

/// Offline summary of one saved run.
#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct WatchStatus {
    /// Opaque run identifier.
    pub run: String,
    /// Configured loopback socket. Only a running watcher serves requests.
    pub control_address: String,
    /// Durably completed uploads.
    pub completed: usize,
    /// The only pause currently eligible for a decision, if any.
    pub pause: Option<UploadPause>,
    /// Uncertain or changed observations, including skips.
    pub unresolved: usize,
    /// Permanent local closure, unrelated to remote finalization.
    pub stopped: bool,
    /// Pending observations in the most recent complete scan.
    pub pending: usize,
    /// Known pre-transmission failures.
    pub unsent: usize,
}

/// Exclusive ownership of a saved watcher run on local macOS or Linux storage.
///
/// Only [`Self::run`] scans the input or uploads reads. Drop the owner to
/// release its locks. The saved run is not a backup of the receiver's sample.
/// Keep the directory in place: its checkpoint identifies the original journal.
/// Restoring both files to an earlier state cannot be detected locally.
///
/// An inspection storage error blocks uploads and indexed queries until a validated reopen.
/// The last confirmed [`Self::status`] remains available.
pub struct FastqWatcher {
    header: Header,
    authorization: String,
    journal: Journal,
    status: WatchStatus,
    index: HistoryIndex,
    active: Option<RecordedUpload>,
    source: Option<File>,
    last_unsent: Option<(Observation, String)>,
    waiting: BTreeMap<PathBuf, (FileStamp, Instant)>,
    // Remaining changes in a single bounded scan record, in path order.
    queued: VecDeque<UploadPause>,
    blocked: OnceCell<(io::ErrorKind, String)>,
}

impl FastqWatcher {
    /// Configure a new watcher. Supply a quiet period, a loopback socket and
    /// a private token file. Input and token paths must be absolute.
    ///
    /// ```no_run
    /// use axylph::FastqWatcher;
    /// use std::time::Duration;
    /// # async fn create() -> Result<(), axylph::WatchError> {
    /// let saved = FastqWatcher::builder("/data/run/fastq_pass")
    ///     .server("http://backend:50051")
    ///     .quiet_period(Duration::from_secs(30))
    ///     .recursive(true)
    ///     .control_address("127.0.0.1:50101")
    ///     .control_token_file("/private/axylph/control.token")
    ///     .create("/private/axylph/run-001")
    ///     .await?;
    /// println!("Created {}", saved.status().run);
    /// # Ok(())
    /// # }
    /// ```
    pub fn builder(input: impl Into<PathBuf>) -> WatchBuilder {
        WatchBuilder(WatchSettings {
            limits: Limits::default(),
            input: input.into(),
            server: WatchSettings::DEFAULT_SERVER.to_owned(),
            quiet_period: Duration::ZERO,
            scan_interval: Duration::from_millis(WatchSettings::DEFAULT_SCAN_MS),
            recursive: false,
            control_address: String::new(),
            control_token_file: PathBuf::new(),
        })
    }

    /// Discover the receiver identity and exclusively create a saved run.
    /// Requires a Tokio runtime and an existing parent directory.
    ///
    /// # Errors
    /// Invalid settings, unavailable receiver, occupied directory or storage failure.
    /// Preserve any directory left by an unsuccessful creation; do not reinitialize it.
    pub async fn create(
        dir: impl AsRef<Path>,
        settings: WatchSettings,
    ) -> Result<Self, WatchError> {
        settings.validate().map_err(WatchError::Settings)?;
        let dir = std::path::absolute(dir)?;
        let (settings, input_identity, authorization) = spawn_blocking(move || {
            let input = settings
                .open_input()
                .and_then(|file| file.metadata())
                .map_err(|source| WatchError::Input {
                    path: settings.input.clone(),
                    source,
                })?;
            let identity = (input.dev(), input.ino());
            let authorization = settings
                .authorization(identity)
                .map_err(WatchError::Settings)?;
            Ok::<_, WatchError>((settings, identity, authorization))
        })
        .await
        .map_err(io::Error::other)??;
        let ingestion = Client::new(settings.server.clone(), settings.limits)
            .ingestion_id()
            .await
            .map_err(WatchError::Receiver)?;
        let header = Header {
            version: JOURNAL_VERSION,
            run: format!("{:032x}", random_id()?),
            ingestion,
            input_identity,
            settings,
        };
        spawn_blocking(move || {
            fs::DirBuilder::new().mode(0o700).create(&dir)?;
            let mut journal = Journal::acquire(dir, true)?;
            journal.start(&header)?;
            Self::new(header, authorization, journal)
        })
        .await
        .map_err(io::Error::other)?
    }

    fn new(header: Header, authorization: String, journal: Journal) -> Result<Self, WatchError> {
        let status = WatchStatus {
            run: header.run.clone(),
            control_address: header.settings.control_address.clone(),
            completed: 0,
            pause: None,
            unresolved: 0,
            stopped: false,
            pending: 0,
            unsent: 0,
        };
        Ok(Self {
            header,
            authorization,
            journal,
            status,
            index: HistoryIndex::new()?,
            active: None,
            source: None,
            last_unsent: None,
            waiting: BTreeMap::new(),
            queued: VecDeque::new(),
            blocked: OnceCell::new(),
        })
    }

    /// Lock and validate an existing run without contacting the receiver.
    /// Requires the saved private token file, but not the input directory.
    /// An unfinished intent is recorded as one interrupted pause, even when
    /// the last receipt was complete. Reopening reuses that pause.
    ///
    /// # Errors
    /// Fails on contention, malformed history, invalid credentials or synchronization failure.
    pub async fn open(dir: impl AsRef<Path>) -> Result<Self, WatchError> {
        let dir = std::path::absolute(dir)?;
        let mut watcher = spawn_blocking(move || {
            let mut journal = Journal::acquire(dir, false)?;
            let replay = |source| WatchError::Replay { row: 0, source };
            let (header, reader) = journal.header().map_err(replay)?;
            header.validate().map_err(replay)?;
            let authorization = header
                .settings
                .authorization(header.input_identity)
                .map_err(WatchError::Settings)?;
            let mut watcher = Self::new(header, authorization, journal)?;
            watcher.recover(reader)?;
            Ok::<_, WatchError>(watcher)
        })
        .await
        .map_err(io::Error::other)??;
        if watcher.active.is_some() {
            watcher
                .record_outcome(UploadOutcome::possibly_accepted(
                    UploadFailure::Interrupted,
                )?)
                .await?;
        }
        Ok(watcher)
    }

    /// Inspect the retained run summary without starting an upload.
    #[must_use]
    pub const fn status(&self) -> &WatchStatus {
        &self.status
    }
}
