//! Sample routes and opt-in reference management.

mod events;
mod wire;

use core::num::NonZeroUsize;
use std::{collections::BTreeMap, path::PathBuf, sync::Arc};

use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, State, rejection::JsonRejection},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use serde::Deserialize;
use serde_json::{Map, Value};

use super::worker::{Change, Control};
use crate::SessionId;
use wire::Snapshot;

const NO_STORE: [(header::HeaderName, &str); 1] = [(header::CACHE_CONTROL, "no-store")];

struct Sample {
    name: Arc<str>,
    control: Arc<Control>,
}

impl Sample {
    const fn new(name: Arc<str>, control: Arc<Control>) -> Self {
        Self { name, control }
    }

    fn profile(&self) -> Response {
        Snapshot::new(&self.name, &self.control.current()).into_response()
    }
}

/// Observation and finish are available without remote session management.
pub(super) fn router(name: Arc<str>, control: Arc<Control>) -> Router {
    Router::new()
        .route("/events", get(subscribe))
        .route("/profile", get(profile))
        .route("/finish", post(finish))
        .with_state(Arc::new(Sample::new(name, control)))
}

async fn profile(State(sample): State<Arc<Sample>>) -> Response {
    sample.profile()
}

async fn finish(
    State(sample): State<Arc<Sample>>,
    request: Result<Json<Map<String, Value>>, JsonRejection>,
) -> Response {
    match request {
        Ok(Json(request)) if request.is_empty() => {},
        Ok(_) => {
            return reject::request(
                StatusCode::BAD_REQUEST,
                "invalid_finish_request",
                "expected an empty JSON object",
            );
        },
        Err(error) => {
            return reject::request(error.status(), "invalid_finish_request", &error.body_text());
        },
    }

    match sample.control.finish().await {
        Ok(_) => sample.profile(),
        Err(error) => reject::failure(&error),
    }
}

struct Sessions {
    sample: Sample,
    references: BTreeMap<String, PathBuf>,
    workers: NonZeroUsize,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    reference: String,
}

// Axum also supplies path parameters captured by a parent router.
#[derive(Deserialize)]
struct SessionPath {
    id: String,
}

/// Opt-in controls. These names are keys, never client-supplied paths.
pub(super) fn sessions(
    name: Arc<str>,
    control: Arc<Control>,
    references: BTreeMap<String, PathBuf>,
    workers: NonZeroUsize,
) -> Router {
    Router::new()
        .route("/sessions", post(start))
        .route("/sessions/{id}/handoff", post(handoff))
        .route("/sessions/{id}", delete(end))
        .layer(DefaultBodyLimit::max(4096))
        .with_state(Arc::new(Sessions {
            sample: Sample::new(name, control),
            references,
            workers,
        }))
}

async fn start(
    State(host): State<Arc<Sessions>>,
    body: Result<Json<Selection>, JsonRejection>,
) -> Response {
    host.select(None, body).await
}

async fn handoff(
    State(host): State<Arc<Sessions>>,
    Path(path): Path<SessionPath>,
    body: Result<Json<Selection>, JsonRejection>,
) -> Response {
    let Some(id) = SessionId::parse(&path.id) else {
        return reject::invalid_session();
    };
    host.select(Some(id), body).await
}

async fn end(State(host): State<Arc<Sessions>>, Path(path): Path<SessionPath>) -> Response {
    let Some(id) = SessionId::parse(&path.id) else {
        return reject::invalid_session();
    };
    host.change(Change::End(id)).await
}

impl Sessions {
    async fn select(
        &self,
        from: Option<SessionId>,
        body: Result<Json<Selection>, JsonRejection>,
    ) -> Response {
        let selection = match body {
            Ok(Json(selection)) => selection,
            Err(e) => {
                return reject::request(
                    e.status(),
                    "invalid_request",
                    "expected a JSON object with one reference name",
                );
            },
        };
        let Some(path) = self.references.get(&selection.reference) else {
            return reject::request(
                StatusCode::NOT_FOUND,
                "unknown_reference",
                "unknown reference name",
            );
        };
        self.change(Change::Open {
            from,
            name: selection.reference.into(),
            path: path.clone(),
            workers: self.workers,
        })
        .await
    }

    async fn change(&self, change: Change) -> Response {
        match self.sample.control.change(change).await {
            Ok(obs) => Snapshot::new(&self.sample.name, &obs).into_response(),
            Err(error) => reject::failure(&error),
        }
    }
}

mod reject {
    use axum::{http::StatusCode, response::Response};

    use super::wire::Failure;
    use crate::Error;

    pub(super) fn invalid_session() -> Response {
        request(
            StatusCode::BAD_REQUEST,
            "invalid_session",
            "invalid session identity",
        )
    }

    pub(super) fn request(status: StatusCode, code: &'static str, message: &str) -> Response {
        Failure::new(code, message).response(status)
    }

    pub(super) fn failure(error: &Error) -> Response {
        let status = match error {
            Error::SessionClosed
            | Error::NoSession
            | Error::SessionConflict
            | Error::SessionBusy => StatusCode::CONFLICT,
            Error::Profile(_) => StatusCode::UNPROCESSABLE_ENTITY,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };

        Failure::from(error).response(status)
    }
}

async fn subscribe(State(sample): State<Arc<Sample>>) -> impl IntoResponse {
    events::stream(Arc::clone(&sample.name), sample.control.subscribe())
}
