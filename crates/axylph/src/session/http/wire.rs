//! Shared JSON representations for request responses and event streams.

use core::fmt::Display;

use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::{Serialize, Serializer, ser::SerializeStruct};
use sylph::{
    profile::{ProfileMode, ProfileOptions, ProfileRow, SequenceEstimate},
    types::AdjustStatus,
};

use super::NO_STORE;
use crate::{Error, Observation, ProcessedCheckpoint, ProfileSnapshot, SessionState};

#[derive(Serialize)]
struct ErrorBody {
    error: Failure,
}

// Borrow rows and strings until serialization finishes; only the SSE payload is owned.
#[derive(Serialize)]
struct SessionData<'a> {
    id: String,
    reference: Option<&'a str>,
}

#[derive(Serialize)]
pub(super) struct Snapshot<'a> {
    session: Option<SessionData<'a>>,
    status: Status<'a>,
    profile: Option<ProfileData<'a>>,
}

impl IntoResponse for Snapshot<'_> {
    fn into_response(self) -> Response {
        (NO_STORE, Json(self)).into_response()
    }
}

impl<'a> Snapshot<'a> {
    pub(super) fn new(sample_name: &'a str, obs: &'a Observation) -> Self {
        Self {
            session: obs.session_id().map(|id| SessionData {
                id: id.to_string(),
                reference: obs.reference(),
            }),
            status: Status::new(sample_name, obs),
            profile: obs.snapshot().map(|s| ProfileData(s)),
        }
    }
}

#[derive(Serialize)]
pub(super) struct Status<'a> {
    sample_name: &'a str,
    state: &'static str,
    processed: Checkpoint,
    profile_checkpoint: Option<Checkpoint>,
    ingestion_error: Option<Failure>,
    refresh_error: Option<RefreshError>,
    finish: Option<Finish>,
}

impl<'a> Status<'a> {
    pub(super) fn new(sample_name: &'a str, observation: &Observation) -> Self {
        Self {
            sample_name,
            state: match observation.state() {
                SessionState::Open => "open",
                SessionState::Stopping => "stopping",
                SessionState::Stopped => "stopped",
            },
            processed: observation.processed().into(),
            profile_checkpoint: observation
                .snapshot()
                .map(|snapshot| snapshot.checkpoint().into()),
            ingestion_error: observation
                .ingestion_error()
                .map(|error| Failure::from(error.as_ref())),
            refresh_error: observation.refresh_error().map(|failure| RefreshError {
                checkpoint: failure.checkpoint().into(),
                error: Failure::new("profile", failure.error().to_string()),
            }),
            finish: observation.finish_outcome().map(|outcome| match outcome {
                Ok(snapshot) => Finish::Succeeded {
                    checkpoint: snapshot.checkpoint().into(),
                },
                Err(error) => Finish::Failed {
                    error: Failure::from(error.as_ref()),
                },
            }),
        }
    }
}

#[derive(Serialize)]
pub(super) struct Failure {
    code: &'static str,
    message: String,
}

impl Failure {
    pub(super) fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    pub(super) fn response(self, status: StatusCode) -> Response {
        (status, NO_STORE, Json(ErrorBody { error: self })).into_response()
    }
}

impl From<&Error> for Failure {
    fn from(error: &Error) -> Self {
        let code = match error {
            Error::Profile(_) => "profile",
            Error::Sketch(_) => "sketch",
            Error::Overflow(_) => "overflow",
            Error::SketchPoisoned => "sketch_poisoned",
            // Keep panic payloads local to the worker's owner.
            Error::ReceiverTask(_) => return Self::new("receiver_task", "receiver task failed"),
            Error::SessionTask(_) => return Self::new("session_task", "session task failed"),
            Error::SessionClosed => "session_closed",
            Error::SessionBusy => "session_busy",
            Error::SessionConflict => "session_conflict",
            Error::NoSession => "no_session",
            _ => "session",
        };

        Self::new(code, error.to_string())
    }
}

#[derive(Serialize)]
struct RefreshError {
    checkpoint: Checkpoint,
    error: Failure,
}

#[derive(Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum Finish {
    Succeeded { checkpoint: Checkpoint },
    Failed { error: Failure },
}

struct Count<T>(T);

impl<T: Display> Serialize for Count<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&self.0)
    }
}

#[derive(Serialize)]
struct Checkpoint {
    reads: Count<u64>,
    bases: Count<u64>,
}

impl From<ProcessedCheckpoint> for Checkpoint {
    fn from(checkpoint: ProcessedCheckpoint) -> Self {
        Self {
            reads: Count(checkpoint.reads()),
            bases: Count(checkpoint.bases()),
        }
    }
}

struct ProfileData<'a>(&'a ProfileSnapshot);

impl Serialize for ProfileData<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let profile = self.0.profile();
        let mut data = serializer.serialize_struct("Profile", 5)?;
        data.serialize_field("session_id", &self.0.session_id().to_string())?;
        data.serialize_field("checkpoint", &Checkpoint::from(self.0.checkpoint()))?;
        data.serialize_field("sample_name", &profile.sample_name)?;
        data.serialize_field("options", &Options::from(profile.options))?;
        data.serialize_field("rows", &Rows(&profile.rows))?;
        data.end()
    }
}

#[derive(Serialize)]
struct Options {
    minimum_ani_percent: f64,
    min_contain: usize,
    min_number_kmers: f64,
    confidence_intervals: bool,
    mode: &'static str,
    read_identity_percent: Option<f64>,
}

impl From<ProfileOptions> for Options {
    fn from(options: ProfileOptions) -> Self {
        Self {
            minimum_ani_percent: options.minimum_ani,
            min_contain: options.min_contain,
            min_number_kmers: options.min_number_kmers,
            confidence_intervals: options.confidence_intervals,
            mode: match options.mode {
                ProfileMode::RelativeAbundance => "relative_abundance",
                ProfileMode::EstimateUnknown => "estimate_unknown",
                ProfileMode::EstimateReadCounts => "estimate_read_counts",
            },
            read_identity_percent: options.read_identity,
        }
    }
}

struct Rows<'a>(&'a [ProfileRow]);

impl Serialize for Rows<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.iter().map(Row))
    }
}

struct Row<'a>(&'a ProfileRow);

impl Serialize for Row<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let row = self.0;
        let mut data = serializer.serialize_struct("ProfileRow", 14)?;
        data.serialize_field("genome_name", &row.genome_name)?;
        data.serialize_field("contig_name", &row.contig_name)?;
        data.serialize_field("naive_ani_fraction", &row.naive_ani)?;
        data.serialize_field("adjusted_ani_fraction", &row.adjusted_ani)?;
        data.serialize_field("effective_coverage", &row.effective_coverage)?;
        data.serialize_field("mean_coverage", &row.mean_coverage)?;
        data.serialize_field("median_coverage", &row.median_coverage)?;
        data.serialize_field(
            "containment",
            &Containment {
                contained: Count(row.containment.0),
                sampled: Count(row.containment.1),
            },
        )?;
        data.serialize_field(
            "adjustment",
            &match &row.adjustment {
                AdjustStatus::Lambda(value) => Estimate::Lambda(*value),
                AdjustStatus::Low => Estimate::Low,
                AdjustStatus::High => Estimate::High,
            },
        )?;
        data.serialize_field("ani_interval_fraction", &row.ani_interval)?;
        data.serialize_field("lambda_interval", &row.lambda_interval)?;
        data.serialize_field(
            "taxonomic_abundance_percent",
            &row.taxonomic_abundance_percent,
        )?;
        data.serialize_field(
            "sequence_estimate",
            &match row.sequence_estimate {
                SequenceEstimate::Percent(value) => Estimate::Percent(value),
                SequenceEstimate::EstimatedReadCount(value) => Estimate::EstimatedReadCount(value),
            },
        )?;
        data.serialize_field("kmers_reassigned", &Count(row.kmers_reassigned))?;
        data.end()
    }
}

#[derive(Serialize)]
struct Containment {
    contained: Count<usize>,
    sampled: Count<usize>,
}

#[derive(Serialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
enum Estimate {
    Lambda(f64),
    Low,
    High,
    Percent(f64),
    EstimatedReadCount(f64),
}
