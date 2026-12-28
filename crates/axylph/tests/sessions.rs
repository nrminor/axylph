//! Session construction and the lifetime of one sample across distinct analyses.
use core::{fmt::Write, future, mem::DropGuard, num::NonZeroUsize, time::Duration};
use std::{collections::BTreeMap, io::Cursor, path::Path, sync::Arc};

use axum::body::{Body, to_bytes};
use axylph::{
    Client, Error, Limits, ProfileSnapshot, Server, Session, SessionBuilder, SessionId,
    SessionState,
};
use color_eyre::eyre::{Result, bail, ensure, eyre};
use futures_util::{FutureExt, StreamExt};
use hyper::{Request, StatusCode, service::Service};
use hyper_util::service::TowerToHyperService;
use serde::Deserialize;
use serde_json::{Value, json};
use sylph::{
    profile::{ProfileError, ProfileOptions, Profiler},
    read_sketch::SketchParams,
    types::GenomeSketch,
};
use tokio::{net::TcpListener, runtime::Builder, task::JoinHandle, time::timeout};

fn load(name: &str) -> Result<Profiler> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/profile")
        .join(name);
    Ok(Profiler::open_syldb(path, ProfileOptions::default(), 1)?)
}

#[tokio::test]
async fn builder_requires_both_named_inputs_before_starting() -> Result<()> {
    ensure!(matches!(
        Session::builder().sample_name("test").start(),
        Err(Error::MissingProfiler)
    ));
    ensure!(matches!(
        SessionBuilder::default()
            .profiler(load("reference.syldb")?)
            .start(),
        Err(Error::MissingSampleName)
    ));
    let session = Session::builder()
        .profiler(load("reference.syldb")?)
        .c(20)
        .sample_name("test")
        .start()?;
    let snapshot = session.finish().await?;
    ensure!(snapshot.profile().sample_name == "test");
    session.shutdown().await?;
    drop(session);
    Ok(())
}

#[test]
fn server_checks_the_final_configuration_before_spawning() -> Result<()> {
    ensure!(matches!(
        Server::builder().start(),
        Err(Error::MissingSampleName)
    ));
    for interval in [Duration::ZERO, Duration::MAX] {
        let server = Server::builder()
            .sample_name("lake")
            .refresh_interval(interval);
        ensure!(matches!(server.start(), Err(Error::InvalidRefreshInterval)));
    }
    let params = SketchParams {
        c: 0,
        ..SketchParams::default()
    };
    let server = || Server::builder().sample_name("lake");
    let invalid = server().c(20).sketch_params(params);
    ensure!(matches!(invalid.start(), Err(Error::Sketch(_))));

    // Fixing c last passes configuration validation and reaches the runtime check.
    let corrected = server().sketch_params(params).c(20);
    ensure!(matches!(corrected.start(), Err(Error::MissingRuntime)));

    let incompatible = server().c(21).profiler(load("reference.syldb")?);
    ensure!(matches!(
        incompatible.start(),
        Err(Error::Profile(ProfileError::IncompatibleSketch { .. }))
    ));
    Ok(())
}

fn server() -> Result<Server> {
    Ok(Server::builder()
        .sample_name("synthetic-sample")
        .c(20)
        .refresh_interval(Duration::from_secs(60))
        .start()?)
}

#[test]
fn a_lost_change_reply_reports_worker_cancellation() -> Result<()> {
    let worker = Builder::new_current_thread().enable_time().build()?;
    let server = {
        let _runtime = worker.enter();
        server()?
    };
    let mut change = Box::pin(server.start_session(load("reference.syldb")?));
    ensure!(change.as_mut().now_or_never().is_none());
    // The request is queued but this runtime has never polled its worker.
    drop(worker);

    let observer = Builder::new_current_thread().enable_time().build()?;
    let result = observer.block_on(async { timeout(Duration::from_secs(3), change).await })?;
    ensure!(matches!(result, Err(Error::SessionTask(cause)) if cause.is_cancelled()));
    ensure!(server.current().state() == SessionState::Stopped);
    drop(server);
    Ok(())
}

#[test]
fn a_failed_worker_stops_admission_and_publishes_its_cause_without_a_waiter() -> Result<()> {
    // A runtime without a time driver fails on the first periodic wait.
    let worker = Builder::new_multi_thread().worker_threads(1).build()?;
    let server = {
        let _runtime = worker.enter();
        Server::builder()
            .sample_name("test")
            .c(20)
            .profiler(load("reference.syldb")?)
            .start()?
    };

    // Bound the observation wait independently of the failed runtime.
    let observer = Builder::new_current_thread().enable_time().build()?;
    observer.block_on(async {
        let id = server.current().session_id().ok_or(Error::NoSession)?;
        let receiver = server.receiver();
        let stopped = server
            .observe()
            .any(|view| future::ready(view.state() == SessionState::Stopped));
        ensure!(timeout(Duration::from_secs(3), stopped).await?);

        let stopped = server.current();
        ensure!(stopped.finish_outcome().is_none());
        let failure = stopped
            .ingestion_error()
            .ok_or_else(|| eyre!("missing worker failure"))?;
        let Error::SessionTask(cause) = failure.as_ref() else {
            bail!("expected a failed worker, got {failure}");
        };
        ensure!(cause.is_panic());
        let status = receiver.ingestion_status();
        ensure!(
            status
                .ingestion_error
                .is_some_and(|error| Arc::ptr_eq(&error, failure))
        );
        let change = server.end_session(id).await;
        ensure!(matches!(change, Err(Error::SessionTask(error)) if Arc::ptr_eq(cause, &error)));

        let app = TowerToHyperService::new(server.router());
        let response = app
            .call(Request::get("/profile").body(Body::empty())?)
            .await?;
        let bytes = to_bytes(response.into_body(), 4096).await?;
        let profile: Value = serde_json::from_slice(&bytes)?;
        ensure!(
            profile.pointer("/status/ingestion_error")
                == Some(&json!({
                    "code": "session_task", "message": "session task failed"
                }))
        );

        ensure!(matches!(server.finish().await, Err(error) if Arc::ptr_eq(&error, failure)));
        ensure!(matches!(server.shutdown().await, Err(error) if Arc::ptr_eq(&error, failure)));
        Ok(())
    })
}

#[tokio::test]
async fn an_outer_path_parameter_cannot_turn_start_into_handoff() -> Result<()> {
    let server = server()?;
    let a = server.start_session(load("reference.syldb")?).await?;
    let database = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/profile/b.syldb");
    let router =
        server.router_with_references(BTreeMap::from([("B".into(), database)]), NonZeroUsize::MIN);
    let app = TowerToHyperService::new(axum::Router::new().nest("/samples/{sample}", router));
    let request = |uri: String| {
        Request::post(uri)
            .header("content-type", "application/json")
            .body(Body::from(r#"{"reference":"B"}"#))
    };

    // Axum includes captures from the parent router, even on POST /sessions.
    let start = app.call(request(format!("/samples/{a}/sessions"))?).await?;
    ensure!(start.status() == StatusCode::CONFLICT && server.current().session_id() == Some(a));
    let handoff = app
        .call(request(format!("/samples/other/sessions/{a}/handoff"))?)
        .await?;
    ensure!(handoff.status() == StatusCode::OK);
    let named = server.current();
    let b = named.session_id().ok_or(Error::NoSession)?;
    ensure!(named.reference() == Some("B"));
    server.end_session(b).await?;

    let idle = server.current();
    ensure!(idle.session_id().is_none() && idle.reference().is_none());
    ensure!(idle.snapshot().is_none());

    let next = server.start_session(load("reference.syldb")?).await?;
    let direct = server.current();
    ensure!(direct.session_id() == Some(next) && direct.reference().is_none());
    ensure!(named.session_id() == Some(b) && named.reference() == Some("B"));
    server.shutdown().await?;
    drop(server);
    Ok(())
}

#[tokio::test]
async fn keeping_the_router_does_not_keep_the_owner_alive() -> Result<()> {
    let server = server()?;
    server.start_session(load("reference.syldb")?).await?;
    let router = server.router();
    let views = server.observe();
    drop(server);
    let stopped = views.any(|view| {
        future::ready(view.state() == SessionState::Stopped && view.finish_outcome().is_none())
    });
    ensure!(timeout(Duration::from_secs(5), stopped).await?);
    drop(router);
    Ok(())
}

#[derive(Deserialize)]
struct Fixture {
    reads: Vec<String>,
}

fn input() -> Result<Cursor<Vec<u8>>> {
    let fixture: Fixture = serde_json::from_str(include_str!("fixtures/profile/default.json"))?;
    let mut fastq = String::new();
    for (i, read) in fixture.reads.iter().take(23).enumerate() {
        writeln!(fastq, "@read-{i}\n{read}\n+\n{}", "I".repeat(read.len()))?;
    }
    Ok(Cursor::new(fastq.into_bytes()))
}

// Pinned fixture plus the b.fa-only subset (b.syldb). The two expectations
// are standalone Sylph 1.0.0 results for the same first 23 reads, not filters
// on a combined result. Removing a.fa changes which markers b.fa can claim.
struct PinnedHit {
    name: &'static str,
    containment: (usize, usize),
    ani: &'static str,
    coverage: &'static str,
}

const FIRST_HIT: PinnedHit = PinnedHit {
    name: "a.fa",
    containment: (164, 167),
    ani: "99.94",
    coverage: "1.037",
};

const SECOND_HIT: PinnedHit = PinnedHit {
    name: "b.fa",
    containment: (45, 207),
    ani: "95.20",
    coverage: "0.727",
};

fn check(snapshot: &ProfileSnapshot, expected: &PinnedHit) -> Result<()> {
    let PinnedHit {
        name,
        containment,
        ani,
        coverage,
    } = *expected;
    let [row] = snapshot.profile().rows.as_slice() else {
        bail!("expected one independent hit for {name}")
    };
    ensure!(row.genome_name == name && row.containment == containment);
    ensure!(format!("{:.2}", row.naive_ani * 100.0) == ani);
    ensure!(format!("{:.3}", row.effective_coverage) == coverage);
    ensure!(format!("{:.4}", row.taxonomic_abundance_percent) == "100.0000");
    ensure!(snapshot.checkpoint().reads() == 23 && snapshot.checkpoint().bases() == 11_730);
    Ok(())
}

async fn incompatible_handoffs(server: &Server, first: &Arc<ProfileSnapshot>) -> Result<()> {
    for (c, k) in [(20, 21), (19, 31)] {
        let genome = GenomeSketch {
            c,
            k,
            gn_size: 1,
            pseudotax_tracked_nonused_kmers: Some(Vec::new()),
            ..GenomeSketch::default()
        };
        let candidate = Profiler::from_genomes(vec![genome], ProfileOptions::default(), 1)?;
        ensure!(matches!(
            server.handoff(first.session_id(), candidate).await,
            Err(Error::Profile(ProfileError::IncompatibleSketch { .. }))
        ));
        ensure!(
            server
                .current()
                .snapshot()
                .is_some_and(|s| Arc::ptr_eq(s, first))
        );
    }
    Ok(())
}

async fn verify_duplicates(server: &Server, client: &Client, id: SessionId) -> Result<SessionId> {
    // The oracle's 510-base records are too long for duplicate suppression.
    // Use a shorter fragment, repeated on opposite sides of a handoff.
    let fixture: Fixture = serde_json::from_str(include_str!("fixtures/profile/default.json"))?;
    let read = fixture
        .reads
        .first()
        .and_then(|r| r.get(..240))
        .ok_or_else(|| eyre!("no fragment"))?;
    let duplicate = format!("@short\n{read}\n+\n{}\n", "I".repeat(read.len())).into_bytes();
    let receiver = server.receiver();
    let old = receiver.inspect(|s| s.kmer_counts.clone()).await?;
    ensure!(
        client
            .send(Cursor::new(duplicate.clone()), |_| {})
            .await?
            .reads
            == 1
    );
    let once = receiver.inspect(|s| s.kmer_counts.clone()).await?;
    ensure!(
        old != once,
        "fragment must contribute markers to test duplicate history"
    );
    let next = server.handoff(id, load("reference.syldb")?).await?;
    ensure!(
        server
            .current()
            .snapshot()
            .is_some_and(|s| s.session_id() == next && s.checkpoint().reads() == 24)
    );
    ensure!(client.send(Cursor::new(duplicate), |_| {}).await?.reads == 1);
    ensure!(receiver.inspect(|s| s.kmer_counts.clone()).await? == once);
    ensure!(server.current().processed().reads() == 25);
    Ok(next)
}

#[tokio::test]
async fn a_handoff_preserves_evidence_and_does_not_retarget_a_saved_profile() -> Result<()> {
    let server = server()?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let router = server.router();
    let task = tokio::spawn(async move { axum::serve(listener, router).await });
    let run = timeout(Duration::from_secs(10), async {
        // Dropping a JoinHandle alone detaches the listener on cancellation or panic.
        let _stop_listener = DropGuard::new(&task, JoinHandle::abort);
        let client = Client::new(format!("http://{address}"), Limits::default());
        let id = client.ingestion_id().await?;
        let client = client.expect_ingestion(id);
        ensure!(matches!(server.finish().await, Err(e) if matches!(*e,Error::NoSession)));
        ensure!(client.send(input()?, |_| {}).await?.reads == 23);
        let a = server.start_session(load("reference.syldb")?).await?;
        let first = server
            .current()
            .snapshot()
            .cloned()
            .ok_or_else(|| eyre!("missing A"))?;
        ensure!(first.session_id() == a);
        check(&first, &FIRST_HIT)?;
        incompatible_handoffs(&server, &first).await?;
        ensure!(matches!(
            server.start_session(load("b.syldb")?).await,
            Err(Error::SessionConflict)
        ));
        let b = server.handoff(a, load("b.syldb")?).await?;
        ensure!(a != b);
        let second = server
            .current()
            .snapshot()
            .cloned()
            .ok_or_else(|| eyre!("missing B"))?;
        ensure!(second.session_id() == b);
        check(&second, &SECOND_HIT)?;
        ensure!(matches!(
            server.end_session(a).await,
            Err(Error::SessionConflict)
        ));
        let third = verify_duplicates(&server, &client, b).await?;
        server.end_session(third).await?;
        ensure!(server.current().snapshot().is_none() && server.current().session_id().is_none());
        ensure!(client.ingestion_id().await? == id);
        ensure!(
            client
                .send(Cursor::new(b"@next\nACT\n+\nIII\n"), |_| {})
                .await?
                .reads
                == 1
        );
        let next = server.start_session(load("reference.syldb")?).await?;
        ensure!(next != a && next != b);
        let end = server.finish().await?;
        ensure!(end.session_id() == next && end.checkpoint().reads() == 26);
        ensure!(matches!(
            server.handoff(next, load("b.syldb")?).await,
            Err(Error::SessionClosed)
        ));
        ensure!(Arc::ptr_eq(&server.finish().await?, &end));
        check(&first, &FIRST_HIT)?;
        Ok::<_, color_eyre::Report>(())
    })
    .await;
    let stopped = timeout(Duration::from_secs(5), task).await;
    timeout(Duration::from_secs(5), server.shutdown()).await??;
    drop(server);
    run??;
    ensure!(
        stopped?.is_err_and(|error| error.is_cancelled()),
        "listener was not cancelled"
    );
    Ok(())
}

#[tokio::test]
async fn dropping_the_waiter_does_not_cancel_an_admitted_handoff() -> Result<()> {
    let server = server()?;
    let a = server.start_session(load("reference.syldb")?).await?;
    // Poll once on this single-thread runtime, then drop the pending future.
    let request = server.handoff(a, load("b.syldb")?);
    ensure!(request.now_or_never().is_none());
    ensure!(matches!(
        server.end_session(a).now_or_never(),
        Some(Err(Error::SessionBusy))
    ));
    let replacement = server.observe().any(|view| {
        future::ready(
            view.snapshot()
                .is_some_and(|s| s.session_id() != a && view.session_id() == Some(s.session_id())),
        )
    });
    ensure!(timeout(Duration::from_secs(5), replacement).await?);
    server.shutdown().await?;
    drop(server);
    Ok(())
}

#[tokio::test]
async fn finish_or_shutdown_can_win_before_an_admitted_handoff_runs() -> Result<()> {
    // On a single-thread runtime the first poll enqueues the request; the
    // worker cannot run until we yield. No sleeps or assumptions about speed.
    for finish in [true, false] {
        let server = server()?;
        let a = server.start_session(load("reference.syldb")?).await?;
        let mut pending = Box::pin(server.handoff(a, load("b.syldb")?));
        ensure!(pending.as_mut().now_or_never().is_none());
        ensure!(matches!(
            server.end_session(a).now_or_never(),
            Some(Err(Error::SessionBusy))
        ));
        if finish {
            let result = server.finish().await?;
            ensure!(result.session_id() == a && Arc::ptr_eq(&result, &server.finish().await?));
        } else {
            server.shutdown().await?;
            ensure!(server.current().finish_outcome().is_none());
            ensure!(matches!(server.finish().await,Err(e) if matches!(*e,Error::SessionClosed)));
        }
        ensure!(matches!(pending.await, Err(Error::SessionClosed)));
        ensure!(server.current().session_id() == Some(a));
        drop(server);
    }
    Ok(())
}
