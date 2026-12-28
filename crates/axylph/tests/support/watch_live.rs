//! Live runs use a real Flight receiver and the authenticated loopback interface.
#[path = "watch_cli.rs"]
mod cli;

use super::{Run, TOKEN, receiver};
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::Request,
    http::StatusCode,
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use axylph::{
    AttemptState, Client, FastqWatcher, Limits, Receiver, UploadFailure, UploadPauseCause,
    UploadRecoveryAction, WatchError,
};
use color_eyre::eyre::{Result, ensure, eyre};
use flate2::{Compression, write::GzEncoder};
use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::{
    fs,
    io::{self, Cursor, Write},
    os::unix::fs::symlink,
    path::Path,
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::Notify,
    task::JoinHandle,
    time::timeout,
};

const READ: &[u8] = b"@one\nACGT\n+\nIIII\n";

struct Live {
    run: Run,
    receiver: Receiver,
    service: JoinHandle<io::Result<()>>,
}

impl Drop for Live {
    fn drop(&mut self) {
        self.service.abort();
    }
}

impl Live {
    async fn new() -> Result<Self> {
        Self::with_router(|router, _| router).await
    }

    async fn with_router(layer: impl FnOnce(Router, &Path) -> Router) -> Result<Self> {
        let mut run = Run::new()?;
        let s = &mut run.settings;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        s.server = format!("http://{}", listener.local_addr()?);
        s.control_address = TcpListener::bind("127.0.0.1:0")
            .await?
            .local_addr()?
            .to_string();
        s.quiet_period = Duration::from_millis(30);
        s.scan_interval = Duration::from_millis(10);
        let receiver = receiver(s.limits)?;
        let router = layer(receiver.clone().router(), &s.input);
        let service = tokio::spawn(async move { axum::serve(listener, router).await });
        Ok(Self {
            run,
            receiver,
            service,
        })
    }

    async fn create(&self) -> Result<FastqWatcher> {
        Ok(FastqWatcher::create(&self.run.dir, self.run.settings.clone()).await?)
    }

    async fn open(&self) -> Result<FastqWatcher> {
        Ok(FastqWatcher::open(&self.run.dir).await?)
    }

    async fn disconnect(&mut self) -> Result<()> {
        self.service.abort();
        ensure!((&mut self.service).await.is_err_and(|e| e.is_cancelled()));
        Ok(())
    }

    async fn serve(&mut self, receiver: Receiver) -> Result<()> {
        let address = self.run.settings.server.trim_start_matches("http://");
        let listener = TcpListener::bind(address).await?;
        self.service = tokio::spawn(async move { axum::serve(listener, receiver.router()).await });
        Ok(())
    }
}

async fn http(addr: &str, token: &str, path: &str, body: Option<Value>) -> Result<(u16, Value)> {
    let socket = TcpStream::connect(addr).await?;
    let (mut tx, connection) = hyper::client::conn::http1::handshake(TokioIo::new(socket)).await?;
    let connection = tokio::spawn(connection);
    let request = hyper::Request::builder()
        .method(if body.is_some() { "POST" } else { "GET" })
        .uri(path)
        .header("Host", addr)
        .header("Connection", "close")
        .header("Authorization", format!("Bearer {token}"))
        .header("Content-Type", "application/json")
        .body(Full::new(Bytes::from(
            body.as_ref()
                .map(serde_json::to_vec)
                .transpose()?
                .unwrap_or_default(),
        )))?;
    let response = tx.send_request(request).await?;
    let status = response.status().as_u16();
    let bytes = response.into_body().collect().await?.to_bytes();
    connection.await??;
    Ok((
        status,
        if status == 200 {
            serde_json::from_slice(&bytes)?
        } else {
            Value::Null
        },
    ))
}
impl Live {
    async fn until(&self, ready: impl Fn(&Value) -> bool + Send + Sync) -> Result<Value> {
        let mut last = Value::Null;
        timeout(Duration::from_secs(8), async {
            loop {
                match http(&self.run.settings.control_address, TOKEN, "/status", None).await {
                    Ok((200, v)) if ready(&v) => return Ok(v),
                    Ok((200, v)) => last = v,
                    Ok((code, _)) => return Err(eyre!("status {code}")),
                    Err(e)
                        if e.downcast_ref::<std::io::Error>()
                            .is_some_and(|i| i.kind() == std::io::ErrorKind::ConnectionRefused) => {
                    },
                    Err(e) => return Err(e),
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .map_err(|e| eyre!("{e}: last status = {last}"))?
    }
    async fn decide(&self, v: &Value, action: &str) -> Result<u16> {
        let path = format!(
            "/pauses/{}/decision",
            v.pointer("/pause/id")
                .and_then(Value::as_str)
                .ok_or_else(|| eyre!("no pause"))?
        );
        Ok(http(
            &self.run.settings.control_address,
            TOKEN,
            &path,
            Some(json!({"run":v.get("run"),"action":action})),
        )
        .await?
        .0)
    }
}
#[tokio::test]
async fn guarded_upload_then_changed_source_skip_and_stop() -> Result<()> {
    let c = Live::new().await?;
    let input = &c.run.settings.input;
    let first = input.join("a.fastq");
    fs::write(&first, READ)?;
    fs::write(input.join("a.fastq.part"), READ)?;
    fs::write(input.join(".publishing.fastq"), READ)?;
    fs::create_dir(input.join(".stage"))?;
    fs::write(input.join(".stage/b.fastq"), READ)?;
    symlink(&first, input.join("link.fastq"))?;
    let watcher = c.create().await?;
    let task = tokio::spawn(watcher.run());
    let one = c.until(|v| v["completed"] == 1).await?;
    ensure!(one["pause"].is_null());
    ensure!(
        http(
            &c.run.settings.control_address,
            "not-the-token",
            "/status",
            None
        )
        .await?
        .0 == 401
    );
    let staging = input.join("a.tmp");
    fs::write(&staging, [READ, READ].concat())?;
    fs::rename(&staging, &first)?;
    let pause = c.until(|v| v["pause"]["id"].is_string()).await?;
    let mut stale = pause.clone();
    stale["run"] = json!("other");
    ensure!(c.decide(&stale, "skip").await? == 409);
    let id = pause["pause"]["id"]
        .as_str()
        .ok_or_else(|| eyre!("no pause id"))?;
    ensure!(id.len() == 32 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
    let mut malformed = pause.clone();
    for bad in [
        "0",
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
        "+0000000000000000000000000000000",
    ] {
        malformed["pause"]["id"] = json!(bad);
        ensure!(c.decide(&malformed, "skip").await? == 400);
    }
    ensure!(c.decide(&pause, "skip").await? == 204);
    ensure!(c.decide(&pause, "skip").await? == 204);
    ensure!(c.decide(&pause, "stop").await? == 409);
    let sub = input.join("nested");
    fs::create_dir(&sub)?;
    let mut gzip = GzEncoder::new(Vec::new(), Compression::fast());
    gzip.write_all(READ)?;
    fs::write(sub.join("b.fastq.gz"), gzip.finish()?)?;
    let second = c.until(|v| v["completed"] == 2).await?;
    ensure!(second["unresolved"] == 1);
    fs::write(&staging, [READ, READ, READ].concat())?;
    fs::rename(&staging, &first)?;
    let next = c.until(|v| v["pause"]["id"].is_string()).await?;
    ensure!(next["pause"] != pause["pause"]);
    ensure!(c.decide(&pause, "skip").await? == 204);
    ensure!(c.decide(&next, "stop").await? == 204);
    let stopped = timeout(Duration::from_secs(3), task).await???;
    ensure!(stopped.stopped && stopped.unresolved == 2);
    ensure!(
        c.receiver.ingestion_status().processed.reads() == 2
            && c.receiver.ingestion_status().processed.bases() == 8
    );
    Client::new(c.run.settings.server.clone(), Limits::default())
        .send(Cursor::new(READ), |_| {})
        .await?;
    ensure!(c.receiver.ingestion_status().processed.reads() == 3);
    c.service.abort();
    fs::remove_dir_all(input)?;
    let _occupy = TcpListener::bind(&c.run.settings.control_address).await?;
    ensure!(c.open().await?.run().await? == stopped);
    Ok(())
}

#[tokio::test]
async fn a_control_bind_failure_is_not_an_upload_or_a_storage_failure() -> Result<()> {
    let c = Live::new().await?;
    fs::write(c.run.settings.input.join("a.fastq"), READ)?;
    let saved = c.create().await?;
    let _occupied = TcpListener::bind(&c.run.settings.control_address).await?;
    let error = saved.run().await.expect_err("busy control");
    ensure!(matches!(error, WatchError::Control(e) if e.kind() == std::io::ErrorKind::AddrInUse));
    ensure!(c.open().await?.attempts(None)?.is_empty());
    Ok(())
}

#[tokio::test]
async fn swapping_the_input_root_never_redirects_a_saved_run() -> Result<()> {
    let c = Live::new().await?;
    drop(c.create().await?);
    let original = c.run.root.join("original");
    fs::rename(&c.run.settings.input, &original)?;
    let saved = c.open().await?; // a missing input does not prevent offline inspection
    fs::create_dir(&c.run.settings.input)?;
    fs::write(c.run.settings.input.join("wrong.fastq"), READ)?;
    let error = timeout(Duration::from_secs(2), saved.run())
        .await?
        .expect_err("replaced input");
    ensure!(matches!(error, WatchError::Input { path,.. } if path == c.run.settings.input));
    ensure!(c.receiver.ingestion_status().processed.reads() == 0);
    ensure!(c.open().await?.attempts(None)?.is_empty());
    Ok(())
}

#[tokio::test]
async fn checked_counts_do_not_override_an_open_handle_change() -> Result<()> {
    let c = Live::with_router(|router, input| {
        let source = input.join("a.fastq");
        router.layer(middleware::from_fn(move |request: Request, next: Next| {
            let source = source.clone();
            async move {
                let put = request.uri().path().ends_with("/DoPut");
                let response = next.run(request).await;
                if put {
                    let (parts, body) = response.into_parts();
                    let frames = http_body_util::Limited::new(body, 8192)
                        .collect()
                        .await
                        .expect("preserve Flight trailers");
                    fs::write(source, [READ, READ].concat()).expect("rewrite after response");
                    Response::from_parts(parts, Body::new(frames))
                } else {
                    response
                }
            }
        }))
    })
    .await?;
    fs::write(c.run.settings.input.join("a.fastq"), READ)?;
    let running = tokio::spawn(c.create().await?.run());
    let pause = c.until(|v| v["pause"]["id"].is_string()).await?;
    let saved = &pause["pause"];
    ensure!(
        saved["reason"] == "PossiblyAccepted" && saved["failure"]["SourceChanged"].is_object(),
        "{saved}"
    );
    ensure!(saved["last"]["complete"] == true && pause["completed"] == 0);
    ensure!(c.decide(&pause, "stop").await? == 204);
    ensure!(
        running.await??.unresolved == 1 && c.receiver.ingestion_status().processed.reads() == 1
    );
    let reopened = c.open().await?;
    let attempts = reopened.attempts(None)?;
    let [only] = attempts.as_slice() else {
        return Err(eyre!("expected one attempt"));
    };
    let AttemptState::PossiblyAccepted(id) = only.state else {
        return Err(eyre!("missing pause link"));
    };
    let pause = reopened
        .pause(id)?
        .ok_or_else(|| eyre!("no recorded pause"))?;
    ensure!(pause.path == only.path && pause.action == Some(UploadRecoveryAction::Stop));
    let UploadPauseCause::PossiblyAccepted {
        attempt,
        failure: UploadFailure::SourceChanged(after),
        last,
        count,
    } = pause.cause
    else {
        return Err(eyre!("wrong cause"));
    };
    ensure!(attempt == only.id && count == 2 && last == only.last);
    ensure!(
        pause.observed.len == u64::try_from(READ.len())?
            && after.len == pause.observed.len.saturating_mul(2)
    );
    ensure!(
        reopened
            .receipts(attempt, 0)?
            .is_some_and(|r| r.last().copied() == last)
    );
    Ok(())
}

// Delay the real Flight response after acceptance but before the first receipt.
async fn held_response() -> Result<(Live, Arc<Notify>)> {
    let release = Arc::new(Notify::new());
    let c = Live::with_router(|router, _| {
        let release = release.clone();
        router.layer(middleware::from_fn(move |request: Request, next: Next| {
            let release = release.clone();
            async move {
                let put = request.uri().path().ends_with("/DoPut");
                let response = next.run(request).await;
                if !put {
                    return response;
                }
                if to_bytes(response.into_body(), 8192).await.is_err() {
                    return StatusCode::INTERNAL_SERVER_ERROR.into_response();
                }
                release.notified().await;
                StatusCode::SERVICE_UNAVAILABLE.into_response()
            }
        }))
    })
    .await?;
    fs::write(c.run.settings.input.join("a.fastq"), READ)?;
    fs::write(c.run.settings.input.join("b.fastq"), READ)?;
    Ok((c, release))
}

#[tokio::test]
async fn interrupt_after_acceptance_recovers_without_the_receiver_or_source() -> Result<()> {
    let (mut c, release) = held_response().await?;
    let running = tokio::spawn(c.create().await?.run());
    c.until(|v| v["active"]["count"] == 0 && c.receiver.ingestion_status().processed.reads() == 1)
        .await?;
    running.abort();
    ensure!(running.await.is_err_and(|e| e.is_cancelled()));
    release.notify_one();
    c.disconnect().await?;
    fs::remove_dir_all(&c.run.settings.input)?;

    let saved = c.open().await?;
    let pause = saved
        .status()
        .pause
        .as_ref()
        .expect("an unanswered intent must pause");
    ensure!(matches!(
        pause.cause,
        UploadPauseCause::PossiblyAccepted {
            count: 0,
            last: None,
            failure: UploadFailure::Interrupted,
            ..
        }
    ));
    let retained = String::from(pause.id);
    let task = tokio::spawn(saved.run());
    let status = c.until(|v| v["pause"]["id"] == retained).await?;
    ensure!(c.decide(&status, "stop").await? == 204);
    let stopped = timeout(Duration::from_secs(3), task).await???;
    ensure!(stopped.stopped && stopped.completed == 0 && stopped.unresolved == 1);
    ensure!(c.open().await?.run().await? == stopped);
    Ok(())
}

#[tokio::test]
async fn real_acceptance_without_any_visible_receipt_stays_paused() -> Result<()> {
    let (c, release) = held_response().await?;
    let running = tokio::spawn(c.create().await?.run());
    let active = c
        .until(|v| {
            v["active"]["attempt"].is_u64() && c.receiver.ingestion_status().processed.reads() == 1
        })
        .await?;
    let id = active["active"]["attempt"]
        .as_u64()
        .ok_or_else(|| eyre!("missing attempt"))?;
    ensure!(
        active["pause"].is_null()
            && active["active"]["count"] == 0
            && active["active"]["last"].is_null()
    );
    let addr = &c.run.settings.control_address;
    let (code, page) = http(addr, TOKEN, "/status?attempts=true", None).await?;
    ensure!(
        code == 200 && page["attempts"][0]["id"] == id && page["attempts"][0]["state"] == "Active"
    );
    let (code, older) = http(
        addr,
        TOKEN,
        &format!("/status?attempts=true&before={id}"),
        None,
    )
    .await?;
    ensure!(code == 200 && older["attempts"] == json!([]));
    let (code, receipts) = http(addr, TOKEN, &format!("/status?attempt={id}"), None).await?;
    ensure!(code == 200 && receipts["receipts"] == json!([]));
    release.notify_one();

    let pause = c.until(|v| v["pause"]["id"].is_string()).await?;
    let saved = &pause["pause"];
    ensure!(pause["active"].is_null() && saved["attempt"] == id);
    ensure!(saved["count"] == 0 && saved["last"].is_null() && pause["completed"] == 0);
    ensure!(c.receiver.ingestion_status().processed.reads() == 1);
    running.abort();
    ensure!(running.await.is_err());
    let recovered = c.open().await?;
    ensure!(serde_json::to_value(&recovered.status().pause)? == pause["pause"]);
    let running = tokio::spawn(recovered.run());
    c.until(|v| v["pause"]["id"].is_string()).await?;
    ensure!(c.decide(&pause, "stop").await? == 204);
    ensure!(running.await??.stopped && c.receiver.ingestion_status().processed.reads() == 1);
    Ok(())
}

#[tokio::test]
async fn replaced_receiver_rejects_guard_without_replay() -> Result<()> {
    let mut c = Live::new().await?;
    drop(c.create().await?);
    c.disconnect().await?;
    let other = receiver(c.run.settings.limits)?;
    c.serve(other.clone()).await?;
    fs::write(c.run.settings.input.join("a.fastq"), READ)?;
    fs::write(c.run.settings.input.join("b.fastq"), READ)?;
    let running = tokio::spawn(c.open().await?.run());
    let pause = c.until(|v| v["pause"]["id"].is_string()).await?;
    ensure!(pause["completed"] == 0 && pause["unresolved"] == 1);
    ensure!(
        http(
            &c.run.settings.control_address,
            "bad",
            &format!(
                "/pauses/{}/decision",
                pause["pause"]["id"]
                    .as_str()
                    .ok_or_else(|| eyre!("no pause"))?
            ),
            Some(json!({"action":"skip","run":pause["run"]}))
        )
        .await?
        .0 == 401
    );
    ensure!(c.decide(&pause, "stop").await? == 204);
    ensure!(running.await??.stopped);
    ensure!(other.ingestion_status().processed.reads() == 0);
    Ok(())
}

#[tokio::test]
async fn completed_history_cannot_silently_describe_an_empty_replacement() -> Result<()> {
    let mut c = Live::new().await?;
    fs::write(c.run.settings.input.join("a.fastq"), READ)?;
    let running = tokio::spawn(c.create().await?.run());
    c.until(|v| v["completed"] == 1).await?;
    running.abort();
    ensure!(running.await.is_err());
    c.disconnect().await?;
    let other = receiver(c.run.settings.limits)?;
    c.serve(other.clone()).await?;
    let saved = c.open().await?;
    ensure!(saved.status().completed == 1);
    let error = timeout(Duration::from_secs(2), saved.run())
        .await?
        .expect_err("identity mismatch");
    ensure!(matches!(error, WatchError::ReceiverChanged {expected, actual} if expected != actual));
    ensure!(other.ingestion_status().processed.reads() == 0);
    Ok(())
}

async fn advance(seconds: u64) {
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(seconds)).await;
    tokio::time::resume();
}

#[tokio::test]
async fn changes_restart_quiet_time_and_vanished_files_leave_the_queue() -> Result<()> {
    let mut c = Live::new().await?;
    c.run.settings.recursive = false;
    c.run.settings.quiet_period = Duration::from_secs(60);
    let input = &c.run.settings.input;
    fs::create_dir(input.join("nested"))?;
    fs::write(input.join("nested/ignored.fastq"), READ)?;
    let a = input.join("a.fastq");
    let b = input.join("b.fastq");
    let transient = input.join("transient.fastq");
    fs::write(&a, READ)?;
    let running = tokio::spawn(c.create().await?.run());
    c.until(|v| v["pending"] == 1).await?;

    advance(45).await;
    fs::write(&a, [READ, READ].concat())?;
    fs::write(&b, READ)?;
    c.until(|v| v["pending"] == 2).await?;
    advance(20).await;
    // A third arrival proves a scan finished after the original deadline.
    fs::write(&transient, READ)?;
    let status = c
        .until(|v| v["pending"] == 3 || v["completed"] != 0)
        .await?;
    ensure!(status["completed"] == 0 && c.receiver.ingestion_status().processed.reads() == 0);
    fs::remove_file(&transient)?;
    c.until(|v| v["pending"] == 2).await?;

    advance(50).await;
    c.until(|v| v["completed"] == 2 && v["pending"] == 0)
        .await?;
    running.abort();
    ensure!(running.await.is_err_and(|e| e.is_cancelled()));
    let saved = c.open().await?;
    let attempts = saved.attempts(None)?;
    ensure!(attempts.len() == 2 && attempts[0].path == b && attempts[1].path == a);
    ensure!(c.receiver.ingestion_status().processed.reads() == 3);
    Ok(())
}

#[tokio::test]
async fn only_a_known_unsent_attempt_can_retry_on_reconnection() -> Result<()> {
    let mut c = Live::new().await?;
    let watcher = c.create().await?;
    c.disconnect().await?;
    let path = c.run.settings.input.join("a.fastq");
    fs::write(&path, READ)?;
    let task = tokio::spawn(watcher.run());
    let unsent = c.until(|s| s["unsent"] == 1).await?;
    ensure!(unsent["pause"].is_null() && unsent["last_unsent"][0]["path"] == json!(path));
    ensure!(c.receiver.ingestion_status().processed.reads() == 0);

    // Restore the original cumulative receiver; recheck the file, not a saved reader.
    fs::write(&path, [READ, READ].concat())?;
    c.serve(c.receiver.clone()).await?;
    advance(5).await;
    let delivered = c.until(|s| s["completed"] == 1).await?;
    ensure!(delivered["unsent"] == 1 && delivered["unresolved"] == 0);
    ensure!(c.receiver.ingestion_status().processed.reads() == 2);
    fs::rename(&path, c.run.settings.input.join("renamed.fastq"))?;
    let pause = c.until(|s| s["pause"].is_object()).await?;
    ensure!(pause["pause"]["reason"] == "ChangedSincePriorObservation");
    ensure!(pause["pause"].get("attempt").is_none());
    ensure!(c.decide(&pause, "stop").await? == 204 && task.await??.stopped);
    ensure!(c.open().await?.attempts(None)?.len() == 2);
    Ok(())
}

#[tokio::test]
async fn files_published_during_upload_are_reconciled_before_the_next_attempt() -> Result<()> {
    let release = Arc::new(Notify::new());
    let c = Live::with_router(|router, _| {
        let release = release.clone();
        router.layer(middleware::from_fn(move |request: Request, next: Next| {
            let release = release.clone();
            async move {
                let uploading = request.uri().path().ends_with("/DoPut");
                let response = next.run(request).await;
                if uploading {
                    release.notified().await;
                }
                response
            }
        }))
    })
    .await?;
    let input = &c.run.settings.input;
    fs::write(input.join("a.fastq"), READ)?;
    let task = tokio::spawn(c.create().await?.run());
    c.until(|s| s["active"].is_object()).await?;
    let next = input.join("b.fastq");
    fs::write(input.join("b.part"), [READ, READ].concat())?;
    fs::rename(input.join("b.part"), &next)?;
    fs::hard_link(&next, input.join("c.fastq"))?;
    release.notify_one();
    c.until(|s| s["completed"] == 1 && s["active"].is_object())
        .await?;
    release.notify_one();
    let pause = c.until(|s| s["pause"].is_object()).await?;
    ensure!(pause["completed"] == 2 && pause["pause"]["path"] == json!(input.join("c.fastq")));
    ensure!(c.receiver.ingestion_status().processed.reads() == 3);
    ensure!(c.decide(&pause, "stop").await? == 204 && task.await??.stopped);
    Ok(())
}

#[tokio::test]
async fn a_scan_keeps_every_changed_observation_across_skip_and_restart() -> Result<()> {
    let c = Live::new().await?;
    let a = c.run.settings.input.join("a.fastq");
    let b = c.run.settings.input.join("b.fastq");
    fs::write(&a, READ)?;
    fs::write(&b, READ)?;
    let initial = tokio::spawn(c.create().await?.run());
    c.until(|v| v["completed"] == 2).await?;
    initial.abort();
    ensure!(initial.await.is_err());
    fs::write(&a, [])?;
    fs::write(&b, [READ, READ].concat())?;
    fs::write(c.run.settings.input.join("c.fastq"), READ)?;
    let running = tokio::spawn(c.open().await?.run());
    let first = c.until(|v| v["pause"]["id"].is_string()).await?;
    ensure!(first["pause"]["observed"]["len"] == 0 && first["pause"]["path"] == json!(a));
    fs::rename(&b, c.run.root.join("moved-away"))?;
    running.abort();
    ensure!(running.await.is_err());
    let reopened = c.open().await?;
    ensure!(
        reopened.status().unresolved == 2,
        "a second observation was lost"
    );
    let task = tokio::spawn(reopened.run());
    let status = c.until(|v| v["pause"]["id"].is_string()).await?;
    ensure!(status["pause"] == first["pause"]);
    let (code, history) = http(
        &c.run.settings.control_address,
        TOKEN,
        "/status?pauses=true",
        None,
    )
    .await?;
    ensure!(code == 200 && status.get("pauses").is_none());
    let pauses = history["pauses"]
        .as_array()
        .ok_or_else(|| eyre!("missing pauses"))?;
    ensure!(pauses.len() == 2 && pauses[1] == status["pause"]);
    for pause in pauses {
        ensure!(pause["reason"] == "ChangedSincePriorObservation" && pause["observed"].is_object());
        for field in ["attempt", "count", "last", "receipts", "failure"] {
            ensure!(pause.get(field).is_none());
        }
    }
    let mut premature = status.clone();
    let later = &pauses[0];
    premature["pause"] = later.clone();
    ensure!(c.decide(&premature, "skip").await? == 409);
    ensure!(c.decide(&first, "skip").await? == 204);
    let second = c.until(|v| v["pause"] == *later).await?;
    ensure!(c.decide(&second, "stop").await? == 204);
    ensure!(task.await??.unresolved == 2 && c.receiver.ingestion_status().processed.reads() == 2);
    ensure!(c.open().await?.status().stopped);
    Ok(())
}

#[tokio::test]
async fn skip_on_reopen_verifies_the_ingestion_before_scanning() -> Result<()> {
    let mut c = Live::new().await?;
    fs::write(c.run.settings.input.join("bad.fastq"), b"not a FASTQ\n")?;
    let task = tokio::spawn(c.create().await?.run());
    let pause = c.until(|v| v["pause"].is_object()).await?;
    task.abort();
    ensure!(task.await.is_err_and(|e| e.is_cancelled()));

    c.disconnect().await?;
    let other = receiver(c.run.settings.limits)?;
    c.serve(other.clone()).await?;
    fs::remove_dir_all(&c.run.settings.input)?;
    let task = tokio::spawn(c.open().await?.run());
    c.until(|v| v["pause"] == pause["pause"]).await?;
    ensure!(c.decide(&pause, "skip").await? == 204);
    let result = timeout(Duration::from_secs(3), task).await??;
    ensure!(
        matches!(result, Err(WatchError::ReceiverChanged { expected, actual })
        if expected == c.receiver.ingestion_id()? && actual == other.ingestion_id()?)
    );
    let saved = c.open().await?;
    ensure!(saved.status().pause.is_none() && saved.status().unresolved == 1);
    ensure!(saved.pauses(None)?[0].action == Some(UploadRecoveryAction::Skip));
    Ok(())
}

#[tokio::test]
async fn paused_storage_failure_keeps_only_the_last_confirmed_summary() -> Result<()> {
    let c = Live::new().await?;
    let input = &c.run.settings.input;
    fs::write(input.join("a.fastq"), READ)?;
    let task = tokio::spawn(c.create().await?.run());
    c.until(|v| v["completed"] == 1).await?;
    fs::write(input.join("a.fastq"), [])?;
    let pause = c.until(|v| v["pause"].is_object()).await?;

    let address = &c.run.settings.control_address;
    let id = pause["pause"]["id"]
        .as_str()
        .ok_or_else(|| eyre!("no pause ID"))?;
    let (code, page) = http(address, TOKEN, &format!("/status?pause={id}"), None).await?;
    ensure!(code == 200 && page["run"] == pause["run"] && page["pause"] == pause["pause"]);
    let (code, page) = http(address, TOKEN, "/status?attempt=2&offset=1", None).await?;
    ensure!(code == 200 && page["run"] == pause["run"] && page["offset"] == 1);
    ensure!(page["receipts"] == json!([{"reads":1, "bases":4, "complete":true}]));
    for query in [
        "before=2",
        "pauses=true&attempt=2",
        "attempts=true&before=1",
        "attempt=0",
        "attempt=2&offset=-1",
        "pauses=true&before=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    ] {
        ensure!(
            http(address, TOKEN, &format!("/status?{query}"), None)
                .await?
                .0
                == 400,
            "{query}"
        );
    }
    let path = format!("/pauses/{id}/decision");
    let oversized = json!({"run":"a".repeat(1024),"action":"skip"});
    ensure!(http(address, TOKEN, &path, Some(oversized)).await?.0 == 413);
    let journal = c.run.dir.join("journal");
    let original = fs::read(&journal)?;
    let checkpoint = c.run.dir.join("checkpoint");
    let displaced = c.run.dir.join("moved");
    fs::rename(&checkpoint, &displaced)?;
    ensure!(c.decide(&pause, "stop").await? == 503);
    fs::rename(displaced, checkpoint)?;
    let blocked = c.until(|v| v["blocked"].is_string()).await?;
    ensure!(blocked["pause"] == pause["pause"] && blocked["stopped"] == false);
    ensure!(c.decide(&pause, "skip").await? == 503);
    ensure!(http(address, TOKEN, "/status?attempts=true", None).await?.0 == 503);
    ensure!(fs::read(&journal)? == original);

    task.abort();
    ensure!(task.await.is_err_and(|e| e.is_cancelled()));
    let task = tokio::spawn(c.open().await?.run());
    c.until(|v| v["pause"] == pause["pause"] && v["blocked"].is_null())
        .await?;
    ensure!(c.decide(&pause, "stop").await? == 204 && task.await??.stopped);
    Ok(())
}

#[tokio::test]
async fn oversized_scan_does_not_record_a_partial_group() -> Result<()> {
    let c = Live::new().await?;
    let a = c.run.settings.input.join("a.fastq");
    fs::write(&a, READ)?;
    let running = tokio::spawn(c.create().await?.run());
    c.until(|v| v["completed"] == 1).await?;
    running.abort();
    ensure!(running.await.is_err());
    let path = c.run.dir.join("journal");
    let before = fs::read(&path)?;
    for n in 0..256 {
        fs::hard_link(
            &a,
            c.run
                .settings
                .input
                .join(format!("{n:03}-{}.fastq", "x".repeat(180))),
        )?;
    }
    fs::write(c.run.settings.input.join("other.fastq"), READ)?;
    let result = timeout(Duration::from_secs(4), c.open().await?.run()).await?;
    ensure!(matches!(result, Err(WatchError::History(err)) if err.to_string().contains("65536")));
    ensure!(fs::read(&path)? == before);
    ensure!(
        c.open().await?.status().unresolved == 0
            && c.receiver.ingestion_status().processed.reads() == 1
    );
    Ok(())
}
