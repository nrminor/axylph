//! The listener authenticates and queues requests. Only the watcher can decide a pause.
use super::{
    FastqWatcher, UploadAttempt, UploadAttemptId, UploadPause, UploadPauseId, WatchStatus, invalid,
    record::{Record, RecordedUpload, UploadRecoveryAction},
};
use crate::Progress;
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{StatusCode, header::AUTHORIZATION},
    middleware::{self, Next},
    response::Response,
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use std::{io, sync::Arc};
use tokio::sync::{mpsc, oneshot};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StatusQuery {
    pause: Option<UploadPauseId>,
    pauses: Option<bool>,
    attempt: Option<UploadAttemptId>,
    attempts: Option<bool>,
    before: Option<String>,
    offset: Option<u64>,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(try_from = "StatusQuery")]
pub(super) enum Inspection {
    Summary,
    Pause(UploadPauseId),
    Pauses(Option<UploadPauseId>),
    Attempts(Option<UploadAttemptId>),
    Receipts {
        attempt: UploadAttemptId,
        offset: u64,
    },
}

impl TryFrom<StatusQuery> for Inspection {
    type Error = &'static str;

    fn try_from(q: StatusQuery) -> Result<Self, Self::Error> {
        match (q.pause, q.pauses, q.attempt, q.attempts, q.before, q.offset) {
            (None, None, None, None, None, None) => Ok(Self::Summary),
            (Some(id), None, None, None, None, None) => Ok(Self::Pause(id)),
            (None, Some(true), None, None, before, None) => Ok(Self::Pauses(
                before.map(UploadPauseId::try_from).transpose()?,
            )),
            (None, None, None, Some(true), before, None) => {
                let id = before
                    .as_deref()
                    .map(str::parse)
                    .transpose()
                    .map_err(|_| "invalid attempt cursor")?;
                Ok(Self::Attempts(id))
            },
            (None, None, Some(attempt), None, None, offset) => Ok(Self::Receipts {
                attempt,
                offset: offset.unwrap_or_default(),
            }),
            _ => Err("invalid status query"),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Decision {
    run: String,
    action: UploadRecoveryAction,
}

pub(super) enum Control {
    Inspect(Inspection, oneshot::Sender<Result<Vec<u8>, StatusCode>>),
    Decide(UploadPauseId, Decision, oneshot::Sender<StatusCode>),
}
type Commands = mpsc::Sender<Control>;

async fn authorize(
    State(token): State<Arc<String>>,
    request: axum::extract::Request,
    next: Next,
) -> Result<Response, StatusCode> {
    let mut values = request.headers().get_all(AUTHORIZATION).iter();
    if values.next().map(axum::http::HeaderValue::as_bytes) != Some(token.as_bytes())
        || values.next().is_some()
    {
        return Err(StatusCode::UNAUTHORIZED);
    }
    Ok(next.run(request).await)
}

async fn inspect(
    State(tx): State<Commands>,
    Query(selection): Query<Inspection>,
) -> Result<impl axum::response::IntoResponse, StatusCode> {
    let (reply, rx) = oneshot::channel();
    tx.try_send(Control::Inspect(selection, reply))
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let bytes = rx.await.map_err(|_| StatusCode::SERVICE_UNAVAILABLE)??;
    Ok((
        [
            ("Content-Type", "application/json"),
            ("Cache-Control", "no-store"),
        ],
        bytes,
    ))
}

async fn decide(
    State(tx): State<Commands>,
    Path(id): Path<UploadPauseId>,
    Json(decision): Json<Decision>,
) -> Result<StatusCode, StatusCode> {
    let (reply, rx) = oneshot::channel();
    tx.try_send(Control::Decide(id, decision, reply))
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    rx.await.map_err(|_| StatusCode::SERVICE_UNAVAILABLE)
}

pub(super) fn router(authorization: String, tx: Commands) -> Router {
    Router::new()
        .route("/status", get(inspect))
        .route("/pauses/{id}/decision", post(decide))
        .layer(DefaultBodyLimit::max(1024))
        .layer(middleware::from_fn_with_state(
            Arc::new(authorization),
            authorize,
        ))
        .with_state(tx)
}

impl FastqWatcher {
    fn snapshot(&self, selection: Inspection) -> io::Result<Vec<u8>> {
        #[derive(Serialize)]
        #[serde(untagged)]
        enum Snapshot<'a> {
            Summary {
                #[serde(flatten)]
                summary: &'a WatchStatus,
                blocked: Option<&'a str>,
                active: Option<&'a RecordedUpload>,
                last_unsent: Option<&'a (super::Observation, String)>,
            },
            Pause {
                run: &'a str,
                pause: Option<UploadPause>,
            },
            Pauses {
                run: &'a str,
                pauses: Vec<UploadPause>,
            },
            Attempts {
                run: &'a str,
                attempts: Vec<UploadAttempt>,
            },
            Receipts {
                run: &'a str,
                attempt: UploadAttemptId,
                offset: u64,
                receipts: Option<Vec<Progress>>,
            },
        }
        let run = &self.status.run;
        let snapshot = match selection {
            Inspection::Summary => Snapshot::Summary {
                summary: &self.status,
                blocked: self.blocked.get().map(|(_, reason)| reason.as_str()),
                active: self.active.as_ref(),
                last_unsent: self.last_unsent.as_ref(),
            },
            Inspection::Pause(id) => Snapshot::Pause {
                run,
                pause: self.pause(id)?,
            },
            Inspection::Pauses(before) => Snapshot::Pauses {
                run,
                pauses: self.pauses(before)?,
            },
            Inspection::Attempts(before) => Snapshot::Attempts {
                run,
                attempts: self.attempts(before)?,
            },
            Inspection::Receipts { attempt, offset } => Snapshot::Receipts {
                run,
                attempt,
                offset,
                receipts: self.receipts(attempt, offset)?,
            },
        };
        Ok(serde_json::to_vec(&snapshot)?)
    }

    fn status_reply(&self, selection: Inspection) -> Result<Vec<u8>, StatusCode> {
        // A failed decision can leave the disposable index ahead of the last
        // confirmed summary. Only that in-memory summary remains available.
        if self.blocked.get().is_some() && !matches!(selection, Inspection::Summary) {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }
        self.snapshot(selection).map_err(|error| {
            let list = matches!(selection, Inspection::Pauses(_) | Inspection::Attempts(_));
            if list && self.blocked.get().is_none() && error.kind() == io::ErrorKind::InvalidInput {
                return StatusCode::BAD_REQUEST;
            }
            self.block(&error);
            StatusCode::SERVICE_UNAVAILABLE
        })
    }

    pub(super) async fn handle(&mut self, command: Option<Control>) -> io::Result<()> {
        match command.ok_or_else(|| invalid("control channel closed"))? {
            Control::Inspect(selection, reply) => {
                let _ = reply.send(self.status_reply(selection));
            },
            Control::Decide(id, decision, reply) => {
                let status = self.resolve_upload_pause(id, decision).await;
                let _ = reply.send(status);
            },
        }

        // A paused operator can still inspect the failure. Outside a pause,
        // end the run before polling another receipt or choosing another file.
        if self.status.pause.is_none()
            && let Some((kind, reason)) = self.blocked.take()
        {
            return Err(io::Error::new(kind, reason));
        }
        Ok(())
    }

    async fn resolve_upload_pause(&mut self, id: UploadPauseId, decision: Decision) -> StatusCode {
        if self.blocked.get().is_some() {
            return StatusCode::SERVICE_UNAVAILABLE;
        }
        if decision.run != self.status.run {
            return StatusCode::CONFLICT;
        }
        let action = decision.action;
        let prior = match self
            .journal
            .check_checkpoint()
            .and_then(|()| self.index.pause(id))
        {
            Ok(value) => value.and_then(|p| p.action),
            Err(e) => {
                self.block(&e);
                return StatusCode::SERVICE_UNAVAILABLE;
            },
        };
        if let Some(prior) = prior {
            return if prior == action {
                StatusCode::NO_CONTENT
            } else {
                StatusCode::CONFLICT
            };
        }
        if self.status.pause.as_ref().map(|p| p.id) != Some(id) {
            return StatusCode::CONFLICT;
        }
        if let Err(e) = self.record(Record::Decision { pause: id, action }).await {
            self.block(&e);
            return StatusCode::SERVICE_UNAVAILABLE;
        }
        StatusCode::NO_CONTENT
    }
}
