//! Cross the process boundary for configuration, interruption and permanent Stop.
#[path = "cli_process.rs"]
mod cli_process;

use super::{Live, READ, held_response};
use crate::{DEADLINE, TOKEN};
use cli_process::{binary, signal_binary};
use color_eyre::eyre::{Result, bail, ensure, eyre};
use serde_json::Value;
use std::fs;
use tokio::{io::AsyncReadExt, process::Child, time::timeout};

async fn status(
    c: &Live,
    child: &mut Child,
    ready: impl Fn(&Value) -> bool + Send + Sync,
) -> Result<Value> {
    tokio::select! {
        result = c.until(ready) => result,
        exited = child.wait() => {
            let mut message = String::new();
            child.stderr.take().ok_or_else(|| eyre!("no stderr"))?
                .take(16384).read_to_string(&mut message).await?;
            bail!("watcher exited early ({}): {message}", exited?)
        }
    }
}

async fn interrupt(child: Child, signal: &str, status: &Value) -> Result<()> {
    let pid = child.id().ok_or_else(|| eyre!("no watcher PID"))?;
    signal_binary(pid, signal).await?;
    let result = timeout(DEADLINE, child.wait_with_output()).await??;
    let stderr = String::from_utf8(result.stderr)?;
    ensure!(
        result.status.code() == Some(1) && result.stdout.is_empty(),
        "{stderr}"
    );
    ensure!(
        stderr.contains("Interrupted") && !stderr.contains(TOKEN),
        "{stderr}"
    );
    for field in ["run", "control_address"] {
        let value = status
            .get(field)
            .and_then(Value::as_str)
            .ok_or_else(|| eyre!("missing {field} in status: {status}"))?;
        ensure!(stderr.contains(value), "{stderr}");
    }
    Ok(())
}

async fn stop(c: &Live, child: Child, paused: &Value) -> Result<Vec<u8>> {
    ensure!(c.decide(paused, "stop").await? == 204);
    let result = timeout(DEADLINE, child.wait_with_output()).await??;
    ensure!(result.status.success(), "{result:?}");
    let summary: Value = serde_json::from_slice(&result.stdout)?;
    let saved = c.open().await?;
    ensure!(saved.status().stopped && saved.status().unresolved == 1);
    ensure!(summary == serde_json::to_value(saved.status())?);
    ensure!(summary.get("run") == paused.get("run"));
    ensure!(summary.get("completed") == paused.get("completed"));
    Ok(result.stdout)
}

#[tokio::test]
async fn watch_merges_settings_and_resume_preserves_the_run_until_stop() -> Result<()> {
    let mut c = Live::new().await?;
    let root = c.run.root.clone();
    let input = c.run.settings.input.join("nested");
    fs::create_dir(&input)?;
    let path = input.join("a.fastq");
    fs::write(&path, [READ, READ].concat())?;
    fs::create_dir(root.join("config"))?;
    fs::rename(
        &c.run.settings.control_token_file,
        root.join("config/token"),
    )?;
    fs::write(
        root.join("config/watch.toml"),
        format!(
            "batch_reads = 1
             [watch]
             control_address = '{}'
             control_token_file = 'token'
             quiet_ms = 0
             scan_ms = 0
             recursive = false",
            c.run.settings.control_address
        ),
    )?;
    let mut child = binary(
        &root,
        &[
            "watch",
            "reads",
            "saved",
            "--config",
            "config/watch.toml",
            "--quiet-ms",
            "10",
            "--server",
            &c.run.settings.server,
        ],
        &[
            ("AXYLPH_SERVER", "invalid"),
            ("AXYLPH_WATCH_QUIET_MS", "invalid"),
            ("AXYLPH_WATCH_SCAN_MS", "5"),
            ("AXYLPH_WATCH_RECURSIVE", "true"),
        ],
    )
    .spawn()?;
    let first = status(&c, &mut child, |v| {
        v.get("completed").and_then(Value::as_u64) == Some(1)
    })
    .await?;
    ensure!(c.receiver.ingestion_status().processed.reads() == 2);
    interrupt(child, "-INT", &first).await?;
    // Two one-read batches and a complete receipt.
    let attempts = c.open().await?.attempts(None)?;
    let first_attempt = attempts
        .first()
        .ok_or_else(|| eyre!("missing completed attempt"))?;
    ensure!(first_attempt.count == 3);

    // Neither the original configuration nor current transfer settings are needed.
    fs::remove_file(root.join("config/watch.toml"))?;
    fs::write(
        root.join("axylph.toml"),
        "batch_bytes = 0\n[watch]\nscan_ms = 0\n",
    )?;
    fs::write(path, [])?;
    let mut resume = binary(
        &root,
        &["resume", "saved"],
        &[
            ("AXYLPH_SERVER", "invalid"),
            ("AXYLPH_BATCH_READS", "invalid"),
            ("AXYLPH_WATCH_QUIET_MS", "invalid"),
            ("AXYLPH_WATCH_CONTROL_TOKEN_FILE", "absent"),
        ],
    );
    let mut child = resume.spawn()?;
    let paused = status(&c, &mut child, |v| {
        v.get("pause").is_some_and(Value::is_object)
    })
    .await?;
    let run = first
        .get("run")
        .and_then(Value::as_str)
        .ok_or_else(|| eyre!("missing initial run ID: {first}"))?;
    ensure!(
        paused.get("run").and_then(Value::as_str) == Some(run)
            && paused.get("completed").and_then(Value::as_u64) == Some(1)
    );
    interrupt(child, "-TERM", &paused).await?;

    c.disconnect().await?;
    fs::remove_dir_all(&c.run.settings.input)?;
    let mut child = resume.spawn()?;
    let recovered = status(&c, &mut child, |v| {
        v.get("pause").is_some_and(Value::is_object)
    })
    .await?;
    ensure!(paused.get("pause") == recovered.get("pause"));
    let stopped = stop(&c, child, &paused).await?;
    let again = timeout(DEADLINE, resume.output()).await??;
    ensure!(again.status.success() && again.stdout == stopped);
    Ok(())
}

#[tokio::test]
async fn killed_after_acceptance_resumes_at_the_unanswered_attempt() -> Result<()> {
    let (c, release) = held_response().await?;
    let root = &c.run.root;
    let mut child = binary(
        root,
        &[
            "watch",
            "reads",
            "saved",
            "--quiet-ms",
            "5",
            "--scan-ms",
            "5",
            "--control-token-file",
            "token",
            "--recursive",
            "false",
        ],
        &[
            ("AXYLPH_SERVER", &c.run.settings.server),
            (
                "AXYLPH_WATCH_CONTROL_ADDRESS",
                &c.run.settings.control_address,
            ),
            ("AXYLPH_WATCH_CONTROL_TOKEN_FILE", "wrong"),
            ("AXYLPH_WATCH_RECURSIVE", "invalid"),
        ],
    )
    .spawn()?;
    let accepted = status(&c, &mut child, |v| {
        v.pointer("/active/count").and_then(Value::as_u64) == Some(0)
            && c.receiver.ingestion_status().processed.reads() == 1
    })
    .await?;
    timeout(DEADLINE, child.kill()).await??;
    release.notify_one();

    let mut resumed = binary(root, &["resume", "saved"], &[]).spawn()?;
    let status = status(&c, &mut resumed, |v| {
        v.get("pause").is_some_and(Value::is_object)
    })
    .await?;
    let attempt = accepted
        .pointer("/active/attempt")
        .and_then(Value::as_u64)
        .ok_or_else(|| eyre!("missing accepted attempt ID in status: {accepted}"))?;
    let pause = status
        .get("pause")
        .ok_or_else(|| eyre!("missing pause in status: {status}"))?;
    let run = accepted
        .get("run")
        .ok_or_else(|| eyre!("missing run ID in status: {accepted}"))?;
    ensure!(
        status.get("run") == Some(run)
            && status.get("completed").and_then(Value::as_u64) == Some(0)
    );
    ensure!(
        pause.get("attempt").and_then(Value::as_u64) == Some(attempt)
            && pause.get("count").and_then(Value::as_u64) == Some(0)
    );
    ensure!(
        pause.get("reason").and_then(Value::as_str) == Some("PossiblyAccepted")
            && pause.get("failure").and_then(Value::as_str) == Some("Interrupted")
    );
    stop(&c, resumed, &status).await?;
    ensure!(c.receiver.ingestion_status().processed.reads() == 1);
    ensure!(c.open().await?.attempts(None)?.len() == 1);
    Ok(())
}

#[tokio::test]
async fn watch_requires_explicit_settings_and_resume_rejects_overrides() -> Result<()> {
    let c = Live::new().await?;
    let root = &c.run.root;
    let cases: [(&[&str], &str); 7] = [
        (&["watch", "reads", "saved"], "--quiet-ms"),
        (
            &["watch", "reads", "saved", "--quiet-ms", "10"],
            "--control-address",
        ),
        (
            &[
                "watch",
                "reads",
                "saved",
                "--quiet-ms",
                "10",
                "--control-address",
                "127.0.0.1:1234",
            ],
            "--control-token-file",
        ),
        (&["watch", "reads", "saved", "--sample", "other"], "serve"),
        (&["resume", "saved", "--batch-reads", "5"], "saved settings"),
        (&["resume", "saved", "--sample", "other"], "saved settings"),
        (
            &["resume", "saved", "--server", "http://localhost"],
            "--server",
        ),
    ];
    for (args, expected) in cases {
        let result = timeout(DEADLINE, binary(root, args, &[]).output()).await??;
        let stderr = String::from_utf8(result.stderr)?;
        ensure!(!result.status.success() && result.stdout.is_empty());
        ensure!(stderr.contains(expected), "{args:?}: {stderr}");
    }
    ensure!(!c.run.dir.exists());
    Ok(())
}
