//! Saved runs through the public watcher API, real Flight discovery and on-disk history.
#![cfg(any(target_os = "macos", target_os = "linux"))]

#[path = "support/watch_live.rs"]
mod live;

use core::{cmp::Reverse, fmt::Write, future::IntoFuture, iter, time::Duration};
use std::{
    fs, io,
    os::unix::{
        ffi::OsStrExt,
        fs::{MetadataExt, PermissionsExt, symlink},
    },
    path::PathBuf,
};

use axylph::{
    AttemptState, FastqWatcher, Limits, Progress, Receiver, UploadAttemptId, UploadFailure,
    UploadPauseCause, UploadPauseId, UploadRecoveryAction, WatchError, WatchSettings,
};
use color_eyre::eyre::{Result, bail, ensure, eyre};
use proptest::{
    prop_assert_eq, proptest,
    test_runner::{Config, FileFailurePersistence},
};
use serde_json::Value;
use sylph::read_sketch::{Deduplication, ReadSketcher, SketchParams};
use tokio::{net::TcpListener, time::timeout};

const DEADLINE: Duration = Duration::from_secs(5);
const TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const ATTEMPT: &str = concat!(
    r#"{"Attempt":{"path":"/data/a.fastq","#,
    r#""stamp":{"dev":4,"ino":5,"len":17,"modified":[10,0],"changed":[10,0]}}}"#,
);
const BATCH: &str = r#"{"Receipt":{"reads":1,"bases":4,"complete":false}}"#;
const EOF: &str = r#"{"Receipt":{"reads":1,"bases":4,"complete":true}}"#;
const COMPLETED: &str = r#"{"Outcome":{"Completed":{"reads":1,"bases":4,"complete":true}}}"#;

proptest! {
    #![proptest_config(Config::with_failure_persistence(
        FileFailurePersistence::WithSource("proptest-regressions"),
    ))]

    #[test]
    fn attempt_ids_agree_in_urls_and_saved_json(number: u64) {
        let text = number.to_string();
        let from_url = text.parse::<UploadAttemptId>().ok();
        let from_json = serde_json::from_str::<UploadAttemptId>(&text).ok();
        prop_assert_eq!(from_url, from_json);
        prop_assert_eq!(from_url.is_some(), number > 0 && i64::try_from(number).is_ok());
        if let Some(id) = from_url {
            prop_assert_eq!(id.to_string(), text);
            prop_assert_eq!(serde_json::to_value(id).ok(), Some(Value::from(number)));
        }
    }
}

struct Run {
    root: PathBuf,
    dir: PathBuf,
    settings: WatchSettings,
}

impl Drop for Run {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

impl Run {
    fn new() -> Result<Self> {
        let root = std::env::temp_dir().join(format!("axylph-watch-{:016x}", getrandom::u64()?));
        fs::create_dir(&root)?;
        let settings = WatchSettings {
            limits: Limits::new(4096, 8)?,
            input: root.join("reads"),
            server: WatchSettings::DEFAULT_SERVER.to_owned(),
            quiet_period: Duration::from_secs(30),
            scan_interval: Duration::from_millis(500),
            recursive: true,
            control_address: "127.0.0.1:50101".to_owned(),
            control_token_file: root.join("token"),
        };
        let run = Self {
            dir: root.join("saved"),
            root,
            settings,
        };
        fs::create_dir(&run.settings.input)?;
        fs::write(&run.settings.control_token_file, format!("{TOKEN}\n"))?;
        fs::set_permissions(
            &run.settings.control_token_file,
            fs::Permissions::from_mode(0o600),
        )?;
        Ok(run)
    }

    // Construct v6 bytes independently of the watcher's private record types.
    // Only the credential and journal identity need to exist on this machine.
    fn save(&self, records: &[impl AsRef<str>], checkpoint_rows: usize) -> Result<String> {
        let token = serde_json::to_string(&self.settings.control_token_file)?;
        let header = concat!(
            r#"{"version":6,"run":"0123456789abcdef0123456789abcdef","#,
            r#""ingestion":[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15],"input_identity":[4,3],"#,
            r#""settings":{"limits":[1024,8],"input":"/data","server":"http://127.0.0.1:50051","#,
            r#""quiet_period":{"secs":30,"nanos":0},"scan_interval":{"secs":1,"nanos":0},"#,
            r#""recursive":false,"control_address":"127.0.0.1:50101","control_token_file":TOKEN}}"#,
        )
        .replace("TOKEN", &token);
        let mut log = String::new();
        let mut hash = crc32fast::Hasher::new();
        let rows = iter::once(header.as_str()).chain(records.iter().map(AsRef::as_ref));
        for (row, record) in rows.enumerate() {
            let payload = format!("[{row},{record}]");
            hash.update(payload.as_bytes());
            writeln!(log, "{:08x} {payload}", hash.clone().finalize())?;
        }
        fs::create_dir_all(&self.dir)?;
        fs::write(self.dir.join("journal"), &log)?;
        fs::write(
            self.dir.join("checkpoint"),
            self.mark(&log, checkpoint_rows)?,
        )?;
        Ok(log)
    }

    fn mark(&self, log: &str, rows: usize) -> Result<String> {
        let file = fs::metadata(self.dir.join("journal"))?;
        let prefix = log.split_inclusive('\n').take(rows).collect::<String>();
        ensure!(prefix.lines().count() == rows);
        let (crc, _) = prefix
            .lines()
            .last()
            .and_then(|line| line.split_once(' '))
            .ok_or_else(|| eyre!("checkpoint fixture needs at least one framed row"))?;
        Ok(format!(
            "{:016x} {:016x} {rows:016x} {:016x} {crc}\n",
            file.dev(),
            file.ino(),
            prefix.len()
        ))
    }
}

fn receiver(limits: Limits) -> Result<Receiver> {
    let sketch = ReadSketcher::new(
        SketchParams {
            c: 1,
            k: 31,
            deduplication: Deduplication::Exact,
        },
        "watch".to_owned(),
        None,
    )?;
    Ok(Receiver::new(limits, sketch))
}

#[tokio::test]
async fn create_locks_a_new_run_and_open_needs_neither_receiver_nor_input() -> Result<()> {
    let mut run = Run::new()?;
    let s = &mut run.settings;
    fs::write(s.input.join("present.fastq"), b"@a\nACGT\n+\nIIII\n")?;
    let receiver = receiver(s.limits)?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    s.server = format!("http://{}", listener.local_addr()?);
    let watcher = tokio::select! {
        result = axum::serve(listener, receiver.clone().router()).into_future() => {
            bail!("Flight listener ended during create: {result:?}")
        }
        result = timeout(DEADLINE, async {
            let saved = FastqWatcher::builder(&s.input)
                .server(&s.server)
                .limits(s.limits)
                .quiet_period(s.quiet_period)
                .scan_interval(s.scan_interval)
                .recursive(s.recursive)
                .control_address(&s.control_address)
                .control_token_file(&s.control_token_file)
                .create(&run.dir).await?;
            ensure!(matches!(
                FastqWatcher::create(&run.dir, s.clone()).await,
                Err(WatchError::History(e)) if e.kind() == io::ErrorKind::AlreadyExists
            ));
            Ok::<_, color_eyre::Report>(saved)
        }) => result??,
    };
    ensure!(receiver.ingestion_status().processed.reads() == 0);
    let log = fs::read_to_string(run.dir.join("journal"))?;
    ensure!(log.lines().count() == 1 && !log.contains(TOKEN));
    let (_, body) = log
        .split_once(' ')
        .expect("journal header must be checksum-prefixed");

    let (row, header): (u64, Value) = serde_json::from_str(body)?;
    ensure!(row == 0 && header.get("version") == Some(&Value::from(6)));
    ensure!(header.get("ingestion") == Some(&serde_json::to_value(receiver.ingestion_id()?)?));
    let input = fs::metadata(&s.input)?;
    ensure!(
        header.get("input_identity") == Some(&serde_json::to_value((input.dev(), input.ino()))?)
    );
    ensure!(header.get("settings") == Some(&serde_json::to_value(&s)?));
    ensure!(header.get("run") == Some(&Value::from(watcher.status().run.as_str())));

    let checkpoint = fs::read_to_string(run.dir.join("checkpoint"))?;
    ensure!(checkpoint.len() == 77 && checkpoint == run.mark(&log, 1)?);
    ensure!(fs::metadata(&run.dir)?.mode() & 0o777 == 0o700);
    for path in [&run.dir, &run.dir.join("journal")] {
        ensure!(matches!(
            fs::File::open(path)?.try_lock(),
            Err(fs::TryLockError::WouldBlock)
        ));
    }
    ensure!(matches!(
        timeout(DEADLINE, FastqWatcher::open(&run.dir)).await?,
        Err(WatchError::History(e)) if e.kind() == io::ErrorKind::WouldBlock
    ));
    let status = serde_json::to_value(watcher.status())?;
    drop(watcher);
    fs::remove_dir_all(&run.settings.input)?;
    let saved = timeout(DEADLINE, FastqWatcher::open(&run.dir)).await??;
    ensure!(serde_json::to_value(saved.status())? == status);
    ensure!(fs::read_to_string(run.dir.join("journal"))? == log);
    Ok(())
}

#[tokio::test]
async fn even_a_complete_receipt_recovers_one_uncertain_pause_not_completion() -> Result<()> {
    let run = Run::new()?;
    let prefix = run.save(&[ATTEMPT, BATCH, EOF], 2)?;
    let saved = FastqWatcher::open(&run.dir).await?;
    let status = saved.status();
    ensure!(status.completed == 0 && status.unresolved == 1 && !status.stopped);
    let pause = status.pause.as_ref().expect("unfinished intent must pause");
    let UploadPauseCause::PossiblyAccepted {
        attempt,
        count: 2,
        last: Some(last),
        failure: UploadFailure::Interrupted,
    } = pause.cause
    else {
        bail!("expected both receipts on the interrupted attempt: {pause:?}");
    };
    ensure!(last.complete && last.reads == 1 && attempt.to_string() == "2");
    ensure!(saved.pause(pause.id)?.as_ref() == Some(pause));
    let attempts = saved.attempts(None)?;
    let [only] = attempts.as_slice() else {
        bail!("expected one retained intent")
    };
    ensure!(only.id == attempt && only.state == AttemptState::PossiblyAccepted(pause.id));
    ensure!(saved.receipts(attempt, 1)? == Some(vec![last]));
    let id = String::from(pause.id);
    drop(saved);

    let log = fs::read_to_string(run.dir.join("journal"))?;
    let expected = r#"[4,{"Outcome":{"PossiblyAccepted":{"pause":"ID","cause":"Interrupted"}}}]"#
        .replace("ID", &id);
    ensure!(log.starts_with(&prefix) && log.lines().count() == 5);
    ensure!(
        log.lines()
            .last()
            .is_some_and(|line| line.ends_with(&expected))
    );
    ensure!(fs::read_to_string(run.dir.join("checkpoint"))? == run.mark(&log, 5)?);
    let reopened = FastqWatcher::open(&run.dir).await?;
    ensure!(
        reopened
            .status()
            .pause
            .as_ref()
            .is_some_and(|p| String::from(p.id) == id)
    );
    ensure!(fs::read_to_string(run.dir.join("journal"))? == log);
    Ok(())
}

#[tokio::test]
async fn stop_keeps_skipped_and_undecided_changes_in_recording_order() -> Result<()> {
    let run = Run::new()?;
    let change = |name: &str, id: &str| {
        concat!(
            r#"{"pause":"ID","observation":{"path":"/data/NAME.fastq","#,
            r#""stamp":{"dev":4,"ino":5,"len":0,"modified":[10,0],"changed":[11,0]}}}"#,
        )
        .replace("ID", &id.repeat(32))
        .replace("NAME", name)
    };
    let group = [change("a", "f"), change("b", "1"), change("c", "2")].join(",");
    let changes = format!(r#"{{"Changed":[{group}]}}"#);
    let skip = r#"{"Decision":{"pause":"ffffffffffffffffffffffffffffffff","action":"skip"}}"#;
    let stop = r#"{"Decision":{"pause":"11111111111111111111111111111111","action":"stop"}}"#;
    let log = run.save(&[ATTEMPT, BATCH, EOF, COMPLETED, &changes, skip, stop], 7)?;
    for _ in 0..2 {
        let saved = FastqWatcher::open(&run.dir).await?;
        let status = saved.status();
        ensure!(status.stopped && status.pause.is_none() && status.unresolved == 3);
        ensure!(status.completed == 1 && saved.attempts(None)?.len() == 1);
        let pauses = saved.pauses(None)?;
        let [queued, stopped, skipped] = pauses.as_slice() else {
            bail!("expected three changes")
        };
        ensure!(queued.action.is_none() && queued.path.ends_with("c.fastq"));
        ensure!(
            stopped.action == Some(UploadRecoveryAction::Stop) && stopped.path.ends_with("b.fastq")
        );
        ensure!(skipped.action == Some(UploadRecoveryAction::Skip) && skipped.observed.len == 0);
        ensure!(matches!(
            skipped.cause,
            UploadPauseCause::ChangedSincePriorObservation
        ));
        ensure!(fs::read_to_string(run.dir.join("checkpoint"))? == run.mark(&log, 8)?);
        ensure!(fs::read_to_string(run.dir.join("journal"))? == log);
    }
    Ok(())
}

#[tokio::test]
async fn creation_checks_requirements_before_allocating_a_run() -> Result<()> {
    let mut run = Run::new()?;
    let s = &mut run.settings;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    s.server = format!("http://{}", listener.local_addr()?);
    drop(listener);

    // Leave each required builder input out in turn.
    let builder = || FastqWatcher::builder(&s.input).server(&s.server);
    for invalid in [
        builder()
            .quiet_period(s.quiet_period)
            .control_address(&s.control_address),
        builder()
            .quiet_period(s.quiet_period)
            .control_token_file(&s.control_token_file),
        builder()
            .control_address(&s.control_address)
            .control_token_file(&s.control_token_file),
    ] {
        ensure!(matches!(
            invalid.create(&run.dir).await,
            Err(WatchError::Settings(_))
        ));
    }
    for invalid in [
        WatchSettings {
            control_address: "0.0.0.0:50051".into(),
            ..s.clone()
        },
        WatchSettings {
            control_address: "[::1]:0".into(),
            ..s.clone()
        },
        WatchSettings {
            quiet_period: Duration::from_hours(25),
            ..s.clone()
        },
        WatchSettings {
            scan_interval: Duration::ZERO,
            ..s.clone()
        },
        WatchSettings {
            input: "relative".into(),
            ..s.clone()
        },
        WatchSettings {
            server: "http://token@example.com".into(),
            ..s.clone()
        },
    ] {
        ensure!(matches!(
            FastqWatcher::create(&run.dir, invalid).await,
            Err(WatchError::Settings(_))
        ));
    }
    ensure!(matches!(
        timeout(DEADLINE, FastqWatcher::create(&run.dir, s.clone())).await?,
        Err(WatchError::Receiver(_))
    ));
    fs::remove_dir(&s.input)?;
    ensure!(matches!(
        FastqWatcher::create(&run.dir, s.clone()).await,
        Err(WatchError::Input { path, .. }) if path == s.input
    ));
    ensure!(!run.dir.try_exists()?);
    Ok(())
}

#[tokio::test]
async fn token_must_be_outside_the_input_even_through_a_directory_alias() -> Result<()> {
    let mut run = Run::new()?;
    let s = &mut run.settings;
    let alias = run.root.join("alias");
    symlink(&s.input, &alias)?;
    fs::rename(&s.control_token_file, s.input.join("token"))?;
    s.control_token_file = alias.join("token");
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    s.server = format!("http://{}", listener.local_addr()?);
    drop(listener);
    ensure!(matches!(
        FastqWatcher::create(&run.dir, s.clone()).await,
        Err(WatchError::Settings(_))
    ));
    ensure!(!run.dir.try_exists()?);
    Ok(())
}

#[tokio::test]
async fn only_a_private_external_token_can_authorize_recovery() -> Result<()> {
    let run = Run::new()?;
    let log = run.save(&[ATTEMPT], 2)?;
    let token = &run.settings.control_token_file;
    let open = || FastqWatcher::open(&run.dir);
    fs::set_permissions(token, fs::Permissions::from_mode(0o644))?;
    ensure!(matches!(open().await, Err(WatchError::Settings(_))));
    fs::set_permissions(token, fs::Permissions::from_mode(0o600))?;
    fs::write(token, format!("{TOKEN}\n\n"))?;
    ensure!(matches!(open().await, Err(WatchError::Settings(_))));

    fs::write(token, TOKEN)?;
    let other = run.root.join("other");
    fs::hard_link(token, &other)?;
    ensure!(matches!(open().await, Err(WatchError::Settings(_))));
    fs::remove_file(token)?;
    symlink(&other, token)?;
    ensure!(matches!(open().await, Err(WatchError::Settings(_))));
    ensure!(fs::read_to_string(run.dir.join("journal"))? == log);

    fs::rename(&other, token)?;
    ensure!(open().await?.status().pause.is_some());
    Ok(())
}

#[tokio::test]
async fn checkpoint_may_lag_one_final_row_but_not_an_intent_with_receipts() -> Result<()> {
    let run = Run::new()?;
    let log = run.save(&[ATTEMPT, BATCH, EOF, COMPLETED], 5)?;
    let journal = run.dir.join("journal");
    let checkpoint = run.dir.join("checkpoint");
    // A checkpoint at row count 3 or 4 would itself be invalid: receipts
    // never advance the independent checkpoint, only durable outcomes do.
    let allowed: &[&[usize]] = &[&[], &[1], &[1, 2], &[2], &[2], &[2, 5]];
    for (rows, legal) in allowed.iter().enumerate() {
        let prefix = log.split_inclusive('\n').take(rows).collect::<String>();
        for mark in 1..=5 {
            let bytes = run.mark(&log, mark)?;
            fs::write(&journal, &prefix)?;
            fs::write(&checkpoint, &bytes)?;
            let result = FastqWatcher::open(&run.dir).await;
            ensure!(
                result.is_ok() == legal.contains(&mark),
                "rows={rows}, checkpoint={mark}"
            );
            if let Ok(saved) = result {
                let status = saved.status();
                ensure!(status.completed == usize::from(rows == 5));
                ensure!(status.pause.is_some() == matches!(rows, 2..=4));
                if let Some(pause) = &status.pause {
                    ensure!(matches!(pause.cause, UploadPauseCause::PossiblyAccepted {
                        count, failure: UploadFailure::Interrupted, ..
                    } if count == u64::try_from(rows.saturating_sub(2))?));
                }
                let summary = serde_json::to_value(status)?;
                drop(saved);
                ensure!(
                    serde_json::to_value(FastqWatcher::open(&run.dir).await?.status())? == summary
                );
            } else {
                ensure!(fs::read_to_string(&journal)? == prefix);
                ensure!(fs::read_to_string(&checkpoint)? == bytes);
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn missing_torn_or_wrong_identity_checkpoints_are_never_reconstructed() -> Result<()> {
    let run = Run::new()?;
    let log = run.save(&[ATTEMPT], 2)?;
    let path = run.dir.join("journal");
    let cp = run.dir.join("checkpoint");
    let orphan = run.dir.join(".checkpoint-0123456789abcdef");
    let mark = fs::read(&cp)?;
    fs::rename(&cp, &orphan)?;
    ensure!(FastqWatcher::open(&run.dir).await.is_err() && !cp.try_exists()?);
    for n in [0, 1, 76] {
        let partial = mark.get(..n).ok_or_else(|| {
            eyre!(
                "checkpoint too short for truncation at {n}: {} bytes",
                mark.len()
            )
        })?;
        fs::write(&cp, partial)?;
        ensure!(FastqWatcher::open(&run.dir).await.is_err() && fs::read(&cp)? == partial);
    }
    fs::write(&cp, &mark)?;
    fs::rename(&path, run.dir.join("original"))?;
    fs::write(&path, &log)?;
    ensure!(matches!(
        FastqWatcher::open(&run.dir).await,
        Err(WatchError::History(_))
    ));
    ensure!(fs::read(&cp)? == mark && fs::read(&orphan)? == mark);
    ensure!(fs::read_to_string(&path)? == log);
    Ok(())
}

#[tokio::test]
async fn an_unsupported_or_noncanonical_header_fails_at_row_zero() -> Result<()> {
    let run = Run::new()?;
    let log = run.save(&[ATTEMPT], 1)?;
    let (_, payload) = log
        .lines()
        .next()
        .and_then(|line| line.split_once(' '))
        .expect("saved fixture starts with a checksum-prefixed header");
    for (body, reason) in [
        (
            payload.replace("\"version\":6", "\"version\":5"),
            "unsupported journal version 5",
        ),
        (
            payload.replace("0123456789abcdef", "0123456789ABCDEF"),
            "invalid run id",
        ),
        (payload.replacen("[0,", "[1,", 1), "wrong row number"),
    ] {
        let header = format!("{:08x} {body}\n", crc32fast::hash(body.as_bytes()));
        fs::write(run.dir.join("journal"), &header)?;
        fs::write(run.dir.join("checkpoint"), run.mark(&header, 1)?)?;
        let Err(WatchError::Replay { row: 0, source }) = FastqWatcher::open(&run.dir).await else {
            bail!("expected rejection at row zero: {reason}");
        };
        ensure!(
            source.to_string().contains(reason),
            "unexpected diagnostic: {source}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn reject_torn_oversized_and_impossible_rows_before_writing_recovery() -> Result<()> {
    let run = Run::new()?;
    let path = run.dir.join("journal");
    let cp = run.dir.join("checkpoint");
    let log = run.save(&[ATTEMPT, BATCH], 2)?;
    let mark = fs::read(&cp)?;
    for damaged in [
        log.trim_end().to_owned(),
        log.replace("\"bases\":4", "\"bases\":5"),
        format!("{log}{}\n", "a".repeat(65_536)),
    ] {
        fs::write(&path, &damaged)?;
        ensure!(matches!(
            FastqWatcher::open(&run.dir).await,
            Err(WatchError::Replay { .. })
        ));
        ensure!(fs::read_to_string(&path)? == damaged && fs::read(&cp)? == mark);
    }

    // These rows have valid cumulative checksums. A decoder alone isn't sufficient.
    let pause = concat!(
        r#"{"Outcome":{"PossiblyAccepted":{"pause":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","#,
        r#""cause":"Interrupted"}}}"#,
    );
    let stop = r#"{"Decision":{"pause":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","action":"stop"}}"#;
    let changed_id = stop.replace("aaaa", "bbbb");
    let alias = ATTEMPT.replace("a.fastq", "alias.fastq");
    let another = alias.replace("\"ino\":5", "\"ino\":6");
    let skip = stop.replace("stop", "skip");
    let noncanonical = format!(" {ATTEMPT}");
    let not_sent = r#"{"Outcome":{"NotSent":"failed connection"}}"#;
    for records in [
        vec![noncanonical.as_str()],
        vec![BATCH],
        vec![ATTEMPT, COMPLETED],
        vec![ATTEMPT, BATCH, not_sent],
        vec![ATTEMPT, EOF],
        vec![ATTEMPT, BATCH, EOF, BATCH],
        vec![ATTEMPT, BATCH, EOF, COMPLETED, &alias],
        vec![ATTEMPT, pause, &changed_id],
        vec![ATTEMPT, pause, stop, &another],
        vec![ATTEMPT, pause, &skip, &another, pause],
    ] {
        let log = run.save(&records, records.len())?;
        let mark = fs::read(&cp)?;
        ensure!(
            matches!(FastqWatcher::open(&run.dir).await, Err(WatchError::Replay { row, .. })
            if row == u64::try_from(records.len())?),
            "invalid row not rejected: {records:?}"
        );
        ensure!(fs::read_to_string(&path)? == log && fs::read(&cp)? == mark);
    }
    Ok(())
}

#[tokio::test]
async fn paths_round_trip_raw_unix_bytes_but_reject_alternate_spellings() -> Result<()> {
    let run = Run::new()?;
    let name = b"/data/\xff.fastq.gz";
    let attempt = |path: &str| ATTEMPT.replace(r#""/data/a.fastq""#, path);
    run.save(&[attempt(&serde_json::to_string(name)?)], 2)?;
    for _ in 0..2 {
        let saved = FastqWatcher::open(&run.dir).await?;
        let pause = saved
            .status()
            .pause
            .as_ref()
            .expect("interrupted upload must pause");
        ensure!(pause.path.as_os_str().as_bytes() == name);
        ensure!(saved.pause(pause.id)?.as_ref() == Some(pause));
    }
    for path in [
        &serde_json::to_string(b"/data/a.fastq")?,
        r#""/data/a\u0000.fastq""#,
        r#""/data/../a.fastq""#,
        r#""/data/.a.fastq""#,
        r#""/data/a.fastq.tmp""#,
        r#""/data//a.fastq""#,
        r#""/data/sub/a.fastq""#,
    ] {
        run.save(&[attempt(path)], 2)?;
        ensure!(
            matches!(
                FastqWatcher::open(&run.dir).await,
                Err(WatchError::Replay { row: 1, .. })
            ),
            "{path}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn summary_cursors_are_exclusive_and_independent_of_later_decisions() -> Result<()> {
    let run = Run::new()?;
    let mut records = Vec::new();
    for n in 10..20 {
        let attempt = ATTEMPT
            .replace("a.fastq", &format!("{n}.fastq"))
            .replace("\"ino\":5", &format!("\"ino\":{n}"));
        let id = format!("{n:032x}");
        records.push(attempt);
        let uncertain = r#"{"Outcome":{"PossiblyAccepted":{"pause":"ID","cause":{"Transfer":"lost response"}}}}"#;
        records.push(uncertain.replace("ID", &id));
        records.push(r#"{"Decision":{"pause":"ID","action":"skip"}}"#.replace("ID", &id));
    }
    records.push(ATTEMPT.to_owned());
    records.push(r#"{"Outcome":{"NotSent":"connection refused"}}"#.to_owned());
    // Only explicitly unsent work can recur as another intent for the same observation.
    records.extend([ATTEMPT, BATCH, EOF, COMPLETED].map(str::to_owned));
    run.save(&records, records.len().saturating_add(1))?;
    let saved = FastqWatcher::open(&run.dir).await?;
    let status = saved.status();
    ensure!(status.completed == 1 && status.unsent == 1 && status.unresolved == 10);
    ensure!(status.pause.is_none() && !status.stopped);

    let unknown: UploadAttemptId = "1".parse().map_err(io::Error::other)?;
    let missing = UploadPauseId::try_from("0".repeat(32)).map_err(io::Error::other)?;
    ensure!(saved.pause(missing)?.is_none() && saved.receipts(unknown, 0)?.is_none());
    ensure!(
        saved
            .attempts(Some(unknown))
            .is_err_and(|e| e.kind() == io::ErrorKind::InvalidInput)
    );
    ensure!(
        saved
            .pauses(Some(missing))
            .is_err_and(|e| e.kind() == io::ErrorKind::InvalidInput)
    );

    let mut attempts = saved.attempts(None)?;
    let [completed, unsent, .., cursor] = attempts.as_slice() else {
        bail!("expected completed and unsent attempts followed by older attempts: {attempts:?}");
    };
    ensure!(attempts.len() == 8 && completed.state == AttemptState::Completed);
    ensure!(unsent.state == AttemptState::NotSent("connection refused".into()));
    ensure!(saved.receipts(unsent.id, 0)? == Some(vec![]));
    attempts.extend(saved.attempts(Some(cursor.id))?);
    ensure!(attempts.len() == 12 && attempts.is_sorted_by_key(|a| Reverse(a.id)));
    let oldest = attempts
        .last()
        .ok_or_else(|| eyre!("expected an oldest attempt"))?;
    ensure!(saved.attempts(Some(oldest.id))?.is_empty());

    let mut pauses = saved.pauses(None)?;
    ensure!(pauses.len() == 8);
    let cursor = pauses
        .last()
        .ok_or_else(|| eyre!("expected a pause cursor"))?;
    pauses.extend(saved.pauses(Some(cursor.id))?);
    ensure!(pauses.len() == 10);
    let oldest = pauses
        .last()
        .ok_or_else(|| eyre!("expected an oldest pause"))?;
    ensure!(saved.pauses(Some(oldest.id))?.is_empty());
    let order = pauses.iter().map(|pause| pause.observed.ino);
    ensure!(order.eq((10..20).rev()));

    for (pause, attempt) in pauses.iter().zip(attempts.iter().skip(2)) {
        ensure!(pause.action == Some(UploadRecoveryAction::Skip));
        ensure!(
            attempt.state == AttemptState::PossiblyAccepted(pause.id) && attempt.path == pause.path
        );
        ensure!(matches!(&pause.cause, UploadPauseCause::PossiblyAccepted {
            attempt: id, count: 0, last: None, failure: UploadFailure::Transfer(message),
        } if *id == attempt.id && message == "lost response"));
    }
    Ok(())
}

#[tokio::test]
async fn receipt_pages_cross_bookmarks_and_replay_transactions() -> Result<()> {
    let run = Run::new()?;
    let mut records = vec![ATTEMPT.to_owned()];
    let mut receipts = Vec::new();
    for n in 1..=520_u64 {
        let p = Progress {
            reads: n.saturating_mul(2),
            bases: n.saturating_mul(8),
            complete: false,
        };
        receipts.push(p);
        records.push(format!(r#"{{"Receipt":{}}}"#, serde_json::to_string(&p)?));
    }
    let done = Progress {
        reads: 1040,
        bases: 4160,
        complete: true,
    };
    receipts.push(done);
    let body = serde_json::to_string(&done)?;
    records.push(format!(r#"{{"Receipt":{body}}}"#));
    records.push(format!(r#"{{"Outcome":{{"Completed":{body}}}}}"#));
    run.save(&records, records.len().saturating_add(1))?;

    let saved = FastqWatcher::open(&run.dir).await?;
    let attempts = saved.attempts(None)?;
    let [only] = attempts.as_slice() else {
        bail!("expected one completed attempt")
    };
    ensure!(only.count == 521 && only.last == Some(done) && only.state == AttemptState::Completed);
    for offset in [0_u64, 1, 63, 64, 65, 480, 511, 512, 520, 521, u64::MAX] {
        let start = usize::try_from(offset.min(521))?;
        let end = start.saturating_add(64).min(receipts.len());
        let expected = receipts.get(start..end).ok_or_else(|| {
            eyre!("invalid expected receipt range {start}..{end} for offset {offset}")
        })?;
        ensure!(
            saved.receipts(only.id, offset)?.as_deref() == Some(expected),
            "offset {offset}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn an_inspection_storage_failure_requires_a_validated_reopen() -> Result<()> {
    let run = Run::new()?;
    let log = run.save(&[ATTEMPT, BATCH, EOF, COMPLETED], 5)?;
    let saved = FastqWatcher::open(&run.dir).await?;
    let attempts = saved.attempts(None)?;
    let id = attempts
        .first()
        .ok_or_else(|| eyre!("missing completed attempt"))?
        .id;
    let path = run.dir.join("journal");
    // Same size, same inode. A lookup must check the checksum even for the
    // receipt it skips on the way to the requested offset.
    fs::write(&path, log.replacen("\"bases\":4", "\"bases\":5", 1))?;
    ensure!(saved.receipts(id, 1).is_err());
    fs::write(&path, log)?;
    ensure!(saved.status().completed == 1);
    ensure!(saved.attempts(None).is_err() && saved.receipts(id, 0).is_err());
    ensure!(matches!(
        timeout(DEADLINE, saved.run()).await?,
        Err(WatchError::History(_))
    ));
    let reopened = FastqWatcher::open(&run.dir).await?;
    ensure!(
        reopened
            .receipts(id, 0)?
            .is_some_and(|page| page.len() == 2)
    );
    Ok(())
}
