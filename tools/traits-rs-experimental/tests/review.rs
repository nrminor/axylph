//! Review temporary repositories through the same boundary as the CLI.

use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use core::sync::atomic::{AtomicUsize, Ordering};
use rhema_decision::{
    Answer, DecisionError, DecisionProvider, DecisionRequest, DecisionResponse,
    mock::MockDecisionProvider,
};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
    process::Command,
    sync::Mutex,
};
use tempfile::TempDir;
use traits_rs_experimental::{BatchLimits, Outcome, Plan};

const SOURCE: &str = "crates/sample/src/lib.rs";

const RULE: &str = ".agents/traits/rust-example.md";

const THESIS: &str =
    "---\nname: rust-example\nsubject: code\nrequirement: be clear\npurpose: readability\n---";

struct Recorder {
    requests: Mutex<Vec<Value>>,
    active: AtomicUsize,
    peak: AtomicUsize,
}

impl Recorder {
    #[inline]
    const fn new() -> Self {
        Self {
            requests: Mutex::new(Vec::new()),
            active: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
        }
    }

    #[inline]
    fn finish(self) -> Result<Vec<Value>> {
        self.requests
            .into_inner()
            .context("collecting recorded decisions")
    }
}

#[async_trait]
impl DecisionProvider for Recorder {
    #[inline]
    fn kind(&self) -> &'static str {
        "recorder"
    }

    async fn decide(&self, request: &DecisionRequest) -> Result<DecisionResponse, DecisionError> {
        let active = self.active.fetch_add(1, Ordering::SeqCst).saturating_add(1);
        self.peak.fetch_max(active, Ordering::SeqCst);
        tokio::task::yield_now().await;
        self.active.fetch_sub(1, Ordering::SeqCst);

        let answers = request
            .questions
            .keys()
            .map(|name| {
                let answer = fixture::answer("compliant");

                (name.clone(), answer)
            })
            .collect();

        let snapshot = serde_json::to_value(request).map_err(|err| {
            let reason = err.to_string();

            DecisionError::Invalid(reason)
        })?;

        self.requests
            .lock()
            .map_err(|_| {
                let reason = String::from("recorder poisoned");

                DecisionError::Transport(reason)
            })?
            .push(snapshot);

        Ok(DecisionResponse::new("offline", answers))
    }
}

#[tokio::test]
async fn unchanged_repository_needs_no_provider() -> Result<()> {
    let repo = fixture::repo()?;
    let recorder = Recorder::new();

    let outcome = Plan::load(repo.path(), &[])
        .await?
        .review(&recorder)
        .await?;

    ensure!(outcome == Outcome::NoChanges);
    let requests = recorder.finish()?;
    ensure!(requests.is_empty());

    Ok(())
}

#[tokio::test]
async fn reviews_itself_with_real_rules_and_bounded_parallelism() -> Result<()> {
    let repo = fixture::repo()?;
    let root = repo.path();
    fs::remove_file(root.join(RULE)).with_context(|| format!("removing {RULE}"))?;
    let catalog = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.agents/traits");
    let destination = root.join(".agents/traits");
    let entries = fs::read_dir(&catalog).with_context(|| format!("listing {catalog:?}"))?;

    // Exercise test-only and source-only routing even in a Rust-only checkout.
    // When present, the real catalog below replaces these two fixtures.
    for name in ["test-observable-behavior", "bound-and-filter-retries"] {
        let filename = format!(".agents/traits/{name}.md");
        let document = THESIS.replace("rust-example", name);
        fixture::write(root, &filename, &document)?;
    }

    for entry in entries {
        let file = entry.with_context(|| format!("reading entry in {catalog:?}"))?;
        let path = file.path();

        if path.extension().is_some_and(|ext| ext == "md") {
            let copy = destination.join(file.file_name());
            fs::copy(&path, &copy).with_context(|| format!("copying {path:?} to {copy:?}"))?;
        }
    }

    fixture::write(
        root,
        "tools/traits-rs-experimental/src/lib.rs",
        "fn run() {}",
    )?;
    fixture::write(root, "packages/demo/test/demo.ts", "test code")?;
    let model = Recorder::new();
    let plan = Plan::load(root, &[]).await?;
    let preview = plan.to_string();
    ensure!(preview.contains("tools/traits-rs-experimental/src/lib.rs"));
    ensure!(!preview.contains("fn run()"));
    let outcome = plan.review(&model).await?;
    let clean = matches!(outcome, Outcome::Reviewed { files: 2, findings } if findings.is_empty());
    ensure!(clean, "expected two reviewed files and no findings");
    let peak = model.peak.load(Ordering::SeqCst);
    ensure!(peak == 4);

    let requests = model.finish()?;
    let mut checked = BTreeSet::new();
    let mut bytes: usize = 0;
    let expected_requests = format!("{} requests", requests.len());
    ensure!(preview.contains(&expected_requests));

    for request in requests {
        let size = serde_json::to_vec(&request)?.len();
        bytes = bytes.saturating_add(size);
        let rust = request.pointer("/state/source/text").context("source")? == "fn run() {}";
        let questions = fixture::questions(&request)?;
        let count = questions.len();
        ensure!((1..=16).contains(&count));
        ensure!(size < 24_000);

        for (name, question) in questions {
            ensure!(rust == name.starts_with("rust-"));
            let kind = question.get("type").context("question type")?;
            ensure!(kind == "choice");
            let first = checked.insert(name.clone());
            ensure!(first, "duplicate assessment for {name}");
        }
    }

    let expected_bytes = format!("{bytes} bytes");
    let expected_assessments = format!("{} assessments", checked.len());
    ensure!(preview.contains(&expected_bytes));
    ensure!(preview.contains(&expected_assessments));

    for expected in [
        "rust-model-valid-states",
        "rust-merge-adjacent-imports",
        "rust-limit-nested-calls",
        "rust-require-readable-spacing",
        "test-observable-behavior",
    ] {
        ensure!(checked.contains(expected), "missing {expected}");
    }

    ensure!(!checked.contains("bound-and-filter-retries"));

    Ok(())
}

#[tokio::test]
async fn pinned_review_uses_commit_blobs_and_preserves_markdown_context() -> Result<()> {
    let repo = fixture::repo()?;
    let root = repo.path();
    let frontmatter = THESIS.replace('\n', "\r\n");
    let document = format!("{frontmatter}\r\n# Title\r\n---\r\n");
    fixture::write(root, RULE, &document)?;
    let base = fixture::git(root, &["rev-parse", "HEAD"])?;
    fixture::write(root, SOURCE, "committed")?;
    fixture::git(root, &["add", SOURCE])?;
    fixture::git(root, &["commit", "-qm", "change"])?;
    let head = fixture::git(root, &["rev-parse", "HEAD"])?;

    fixture::write(root, SOURCE, "not committed")?;
    fixture::write(root, "crates/sample/src/other.rs", "untracked")?;

    let args = ["--base".into(), base, "--commit".into(), head];
    let model = Recorder::new();
    Plan::load(root, &args).await?.review(&model).await?;

    let requests = model.finish()?;
    ensure!(requests.len() == 1);
    let request = requests.first().context("expected pinned file")?;
    let source = request.pointer("/state/source/text").context("source")?;
    ensure!(source == "committed");

    let prompt = request
        .pointer("/questions/rust-example/instructions")
        .and_then(Value::as_str)
        .context("missing instructions")?;

    ensure!(
        prompt.contains(r"# Title\r\n---\r\n"),
        "Markdown was changed"
    );

    Ok(())
}

#[tokio::test]
async fn review_uses_the_snapshot_even_if_files_change_after_preflight() -> Result<()> {
    let repo = fixture::repo()?;
    let root = repo.path();
    fixture::write(root, SOURCE, "original snapshot")?;
    let plan = Plan::load(root, &[]).await?;
    fixture::write(root, SOURCE, "later edit")?;

    let model = Recorder::new();
    plan.review(&model).await?;
    let requests = model.finish()?;
    let selected = requests.first().context("expected working copy")?;
    let source = selected.pointer("/state/source/text").context("source")?;
    ensure!(source == "original snapshot");

    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn review_rejects_links_in_the_worktree_and_in_pinned_blobs() -> Result<()> {
    let repo = fixture::repo()?;
    let root = repo.path();
    let base = fixture::git(root, &["rev-parse", "HEAD"])?;
    std::os::unix::fs::symlink(root.join(RULE), root.join(SOURCE))
        .with_context(|| format!("linking {SOURCE} to {RULE}"))?;
    let working = Plan::load(root, &[]).await;
    ensure!(working.is_err());

    fixture::git(root, &["add", SOURCE])?;
    fixture::git(root, &["commit", "-qm", "link"])?;
    let head = fixture::git(root, &["rev-parse", "HEAD"])?;
    let args = ["--base".into(), base, "--commit".into(), head];
    let pinned = Plan::load(root, &args).await;
    ensure!(pinned.is_err());

    Ok(())
}

#[tokio::test]
async fn custom_request_limits_and_total_source_budget_are_enforced() -> Result<()> {
    let repo = fixture::repo()?;
    let root = repo.path();
    fixture::write(root, SOURCE, "fn example() {}")?;
    let tiny = BatchLimits::new(1, 1)?;

    let rejected = Plan::with_limits(root, &[], tiny).await;
    let error = rejected.err().context("expected a request limit error")?;
    let message = error.to_string();
    ensure!(message.contains("exceeds the request budget"));

    let large = "x".repeat(524_289);
    fixture::write(root, SOURCE, &large)?;

    let rejected = Plan::load(root, &[]).await;
    let error = rejected.err().context("expected a source limit error")?;
    let message = error.to_string();
    ensure!(message.contains("512 KiB"));

    Ok(())
}

#[tokio::test]
async fn coverage_exceptions_and_size_fail_before_a_plan_can_run() -> Result<()> {
    let repo = fixture::repo()?;
    let root = repo.path();
    fixture::write(root, SOURCE, "ok")?;
    let other = "test/sample.ts";
    fixture::write(root, other, "no TS traits")?;
    let uncovered = Plan::load(root, &[]).await;
    ensure!(uncovered.is_err());
    fs::remove_file(root.join(other)).with_context(|| format!("removing {other}"))?;

    for bad in [
        "// traits-ignore-file rust-example: no approval",
        &"é".repeat(12_000),
    ] {
        fixture::write(root, "crates/sample/src/z.rs", bad)?;
        let plan = Plan::load(root, &[]).await;
        ensure!(plan.is_err());
    }

    Ok(())
}

#[tokio::test]
async fn rejects_malformed_catalogs_and_moving_revisions() -> Result<()> {
    let repo = fixture::repo()?;
    let root = repo.path();
    fixture::write(root, SOURCE, "fn f() {}")?;
    let args = ["--base", "main", "--commit", "HEAD"].map(String::from);
    let moving = Plan::load(root, &args).await;
    ensure!(moving.is_err());

    for bad in [
        format!("\u{feff}{THESIS}"),
        THESIS.replace("\n---", "\n..."),
        THESIS.replace("rust-example", "rust-other"),
        THESIS.replace("be clear", "''"),
        THESIS.replace("be clear", "false"),
        THESIS.replace("code", "code\napplicability: null"),
        THESIS.replace("code", "code\nsubject: again"),
        THESIS.replace("code", "code\nunknown: field"),
        THESIS.replace("code", "code\ncontext: untrusted"),
    ] {
        fixture::write(root, RULE, &bad)?;
        let plan = Plan::load(root, &[]).await;
        ensure!(plan.is_err(), "accepted {bad}");
    }

    Ok(())
}

#[tokio::test]
async fn only_violation_and_inconclusive_require_review() -> Result<()> {
    let repo = fixture::repo()?;
    let root = repo.path();
    fixture::write(root, SOURCE, &"a\n".repeat(200))?;

    for label in ["compliant", "not-applicable", "violation", "inconclusive"] {
        let reply = MockDecisionProvider::new("test");
        let assessment = ("rust-example".into(), fixture::answer(label));
        let answers = BTreeMap::from([assessment]);
        let result = DecisionResponse::new("offline", answers);
        reply.push_ok(result.clone()).push_ok(result);
        let outcome = Plan::load(root, &[]).await?.review(&reply).await?;

        let Outcome::Reviewed { files: 1, findings } = outcome else {
            anyhow::bail!("one file was expected");
        };

        if matches!(label, "violation" | "inconclusive") {
            ensure!(findings.len() == 2);
            let last = findings.last().context("second excerpt")?;
            let expected = format!("lines 201–201: {label}: rust-example");
            ensure!(last.ends_with(&expected));
        } else {
            ensure!(findings.is_empty());
        }
    }

    Ok(())
}

#[tokio::test]
async fn incomplete_or_invalid_decisions_are_operational_errors() -> Result<()> {
    let repo = fixture::repo()?;
    let root = repo.path();
    fixture::write(root, SOURCE, "fn f() {}")?;
    let good = fixture::answer("compliant");
    let mut bad_sum = good.clone();

    if let Answer::Choice { probabilities, .. } = &mut bad_sum {
        probabilities.insert("compliant".into(), 0.8);
    }

    let named = |answer| BTreeMap::from([("rust-example".into(), answer)]);
    let mut extra = named(good.clone());
    extra.insert("extra".into(), good);

    for invalid in [
        BTreeMap::new(),
        extra,
        named(bad_sum),
        named(fixture::answer("unknown")),
        named(Answer::Noul { noul: 1.0 }),
        named(Answer::Refusal),
    ] {
        let plan = Plan::load(root, &[]).await?;
        let reply = MockDecisionProvider::new("offline");
        reply.push_ok(DecisionResponse::new("test", invalid));
        let outcome = plan.review(&reply).await;
        ensure!(outcome.is_err());
    }

    Ok(())
}

mod fixture {
    use super::{Answer, Command, Context, Path, RULE, Result, THESIS, TempDir, Value, ensure, fs};

    pub fn repo() -> Result<TempDir> {
        let tmp = tempfile::tempdir().context("creating a review fixture")?;
        let dir = tmp.path();
        fs::create_dir_all(dir.join("crates/sample/src"))
            .context("creating sample source directory")?;
        write(dir, RULE, THESIS)?;
        git(dir, &["init", "-q", "-b", "main"])?;
        git(dir, &["commit", "--allow-empty", "-qm", "base"])?;

        Ok(tmp)
    }

    pub fn write(root: &Path, name: &str, text: &str) -> Result<()> {
        let path = root.join(name);
        let parent = path.parent().context("fixture path has no parent")?;
        fs::create_dir_all(parent).with_context(|| format!("creating {parent:?}"))?;

        fs::write(&path, text).with_context(|| format!("writing {path:?}"))
    }

    pub fn git(dir: &Path, args: &[&str]) -> Result<String> {
        let output = Command::new("git")
            .current_dir(dir)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .args([
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
            ])
            .args(args)
            .output()?;

        ensure!(
            output.status.success(),
            "git {args:?} failed ({}): {:?}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );

        let stdout = String::from_utf8(output.stdout)
            .with_context(|| format!("decoding git {args:?} output"))?;

        let revision = stdout.trim().to_owned();

        Ok(revision)
    }

    #[inline]
    pub fn questions(request: &Value) -> Result<&serde_json::Map<String, Value>> {
        request
            .get("questions")
            .and_then(Value::as_object)
            .context("missing questions")
    }

    pub fn answer(label: &str) -> Answer {
        let labels = ["compliant", "not-applicable", "violation", "inconclusive"];

        let probabilities = labels
            .into_iter()
            .map(|key| {
                let probability = if key == label { 1.0 } else { 0.0 };

                (key.to_owned(), probability)
            })
            .collect();

        Answer::Choice {
            choice: label.into(),
            confidence: 1.0,
            probabilities,
        }
    }
}
