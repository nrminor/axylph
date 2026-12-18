//! Development-only checks behind `mise run check`.
//!
//! Clippy's reviewed exceptions are exact sites, not file exemptions. When a
//! test moves, verify its old site before relocating the entry; remove repaired
//! sites. Only architecture findings are advisory, never analyzer failures.

use std::{
    collections::BTreeSet,
    env, fs,
    hash::{DefaultHasher, Hasher},
    path::Path,
    process::{Command, Stdio},
};

use color_eyre::eyre::{Result, WrapErr, ensure, eyre};
use serde::Deserialize;
use syn::{
    Item, Stmt,
    visit::{self, Visit},
};

fn main() -> Result<()> {
    match env::args().nth(1).as_deref() {
        Some("sources") => sources(),
        Some(mode @ ("--all-features" | "--no-default-features")) => lint(mode),
        Some("architecture") => architecture(),
        _ => Err(eyre!("use mise run check to run the project conventions")),
    }
}

#[derive(Default)]
struct LocalImports(Vec<usize>);

impl<'ast> Visit<'ast> for LocalImports {
    fn visit_stmt(&mut self, statement: &'ast Stmt) {
        if let Stmt::Item(Item::Use(import)) = statement {
            self.0.push(import.use_token.span.start().line);
        }
        visit::visit_stmt(self, statement);
    }
}

fn inspect_sources(path: &Path, tracked: Option<&str>) -> Result<()> {
    let rust_file = path.extension().is_some_and(|ext| ext == "rs");
    if path.is_symlink() && (rust_file || path.is_dir()) {
        return Err(eyre!(
            "cannot verify linked source {path:?}; use a regular file or directory"
        ));
    }
    if path.is_dir() {
        for entry in fs::read_dir(path)? {
            inspect_sources(&entry?.path(), tracked)?;
        }
    } else if rust_file {
        let name = path
            .to_str()
            .ok_or_else(|| eyre!("non-UTF8 source path: {path:?}"))?;
        if let Some(files) = tracked {
            ensure!(
                files.split_terminator('\0').any(|file| file == name),
                "{name}: not in the JJ snapshot; check .gitignore and jj status"
            );
        }
        let syntax = syn::parse_file(&fs::read_to_string(path)?)
            .wrap_err_with(|| format!("cannot analyze {name}"))?;
        let mut imports = LocalImports::default();
        imports.visit_file(&syntax);
        if let Some(line) = imports.0.first() {
            return Err(eyre!(
                "{name}:{line}: move this block-local use to its module imports"
            ));
        }
    }
    Ok(())
}

fn sources() -> Result<()> {
    // CI's clean checkout can only see committed files. Locally, snapshot new
    // files before comparing the filesystem against what JJ would commit.
    let tracked = if Path::new(".jj").try_exists()? {
        let output = Command::new("jj")
            .args(["file", "list", "-T", r#"path ++ "\0""#])
            .stderr(Stdio::inherit())
            .output()
            .wrap_err("JJ tracking check needs jj on PATH")?;
        ensure!(output.status.success(), "jj file list failed");
        Some(String::from_utf8(output.stdout)?)
    } else {
        eprintln!("No .jj workspace: checking Rust syntax only, not local tracking");
        None
    };
    for dir in ["src", "tests", "checks", "examples", "benches", "build.rs"] {
        let path = Path::new(dir);
        if path.try_exists()? {
            inspect_sources(path, tracked.as_deref())?;
        }
    }
    Ok(())
}

#[derive(Deserialize)]
struct Span {
    is_primary: bool,
    file_name: String,
    line_end: usize,
    column_end: usize,
    text: Vec<SourceLine>,
}

#[derive(Deserialize)]
struct SourceLine {
    text: String,
}

#[derive(Deserialize)]
#[serde(tag = "reason", rename_all = "kebab-case")]
enum CargoEvent {
    CompilerMessage { message: Diagnostic },
    BuildFinished { success: bool },
    CompilerArtifact,
    BuildScriptExecuted,
}

#[derive(Deserialize)]
struct Diagnostic {
    code: Option<LintCode>,
    spans: Vec<Span>,
    rendered: String,
}

#[derive(Deserialize)]
struct LintCode {
    code: String,
}

impl Diagnostic {
    // The end position distinguishes nested calls. Include the full receiver
    // for multiline calls, without copying whole async blocks into the baseline.
    fn unwrap_site(&self) -> Result<String> {
        let span = self
            .spans
            .iter()
            .find(|s| s.is_primary)
            .ok_or_else(|| eyre!("unwrap diagnostic has no primary span"))?;
        let first = span
            .text
            .first()
            .ok_or_else(|| eyre!("missing source text"))?;
        let anchor = first.text.trim();
        let site = format!(
            "{}:{}:{} {anchor}",
            span.file_name, span.line_end, span.column_end
        );
        if span.text.len() > 1 {
            let mut hash = DefaultHasher::new();
            for line in &span.text {
                hash.write(line.text.as_bytes());
                hash.write(b"\n");
            }
            return Ok(format!("{site} [{:016x}]", hash.finish()));
        }
        Ok(site)
    }
}

fn lint(mode: &str) -> Result<()> {
    // Collect this one lint even under -D warnings and local allow attributes.
    // Every other lint and compiler error retains its ordinary exit status.
    let output = Command::new("cargo")
        .args([
            "clippy",
            "--locked",
            "--all-targets",
            mode,
            "--message-format=json",
            "--",
            "-D",
            "warnings",
            "--force-warn",
            "clippy::unwrap_used",
        ])
        .stderr(Stdio::inherit())
        .output()
        .wrap_err("cannot start cargo clippy")?;
    check_clippy(
        &String::from_utf8(output.stdout)?,
        output.status.success(),
        include_str!("unwraps.allow"),
    )
}

fn check_clippy(messages: &str, success: bool, allowed: &str) -> Result<()> {
    let mut sites = BTreeSet::new();
    let mut finished = false;
    for line in messages.lines() {
        match serde_json::from_str(line)? {
            CargoEvent::CompilerMessage { message } => {
                if message
                    .code
                    .as_ref()
                    .is_some_and(|c| c.code == "clippy::unwrap_used")
                {
                    sites.insert(message.unwrap_site()?);
                } else {
                    eprint!("{}", message.rendered);
                }
            }
            CargoEvent::BuildFinished { success } => finished = success,
            CargoEvent::CompilerArtifact | CargoEvent::BuildScriptExecuted => {}
        }
    }
    ensure!(success && finished, "Clippy failed or did not complete");
    let baseline: BTreeSet<_> = allowed.lines().map(str::to_owned).collect();
    for site in sites.difference(&baseline) {
        eprintln!("{site}: new unwrap; propagate with ? or explain the test invariant with expect");
    }
    for site in baseline.difference(&sites) {
        eprintln!("{site}: stale checks/unwraps.allow entry; remove it or verify relocation");
    }
    ensure!(
        sites == baseline,
        "unwrap sites differ from the reviewed baseline"
    );
    Ok(())
}

#[derive(Deserialize)]
struct Assessment {
    ok: bool,
    count: usize,
    diagnostics: Vec<Finding>,
}

#[derive(Deserialize)]
struct Finding {
    file: Option<String>,
    line: Option<usize>,
    key: String,
    lint: String,
    message: String,
}

fn architecture() -> Result<()> {
    let output = Command::new("deslop-please")
        .args([
            "--lang",
            "rust",
            "--all-features",
            "--allow",
            "checks/architecture.allow",
            "--json",
        ])
        .stderr(Stdio::inherit())
        .output()
        .wrap_err("cannot start deslop-please; run mise install")?;
    check_assessment(&output.stdout, output.status.code())
}

fn check_assessment(json: &[u8], exit: Option<i32>) -> Result<()> {
    let report: Assessment =
        serde_json::from_slice(json).wrap_err("missing or invalid deslop-please report")?;
    ensure!(
        report.count == report.diagnostics.len()
            && report.ok == report.diagnostics.is_empty()
            && exit == Some(i32::from(!report.ok)),
        "incomplete or failed architecture analysis"
    );
    for finding in report.diagnostics {
        let location = match (finding.file, finding.line) {
            (Some(file), Some(line)) => format!("{file}:{line}"),
            _ => finding.key,
        };
        eprintln!(
            "advisory: {location} [{}] {}; review ownership and module dependencies",
            finding.lint, finding.message
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::{LocalImports, Visit, check_assessment, check_clippy, inspect_sources};

    #[test]
    fn only_block_imports_are_rejected() {
        let file = syn::parse_file(
            r#"
            use std::path::Path;
            mod tests { use super::Path; }
            fn example() {
                // use std::fmt;
                let _ = "use std::fmt;";
                if true { use std::fmt; }
            }
        "#,
        )
        .expect("import fixture must be valid Rust syntax");
        let mut imports = LocalImports::default();
        imports.visit_file(&file);
        assert_eq!(imports.0, [7]);
    }

    #[test]
    fn tracking_requires_an_exact_path_only_in_jj_workspaces() {
        let path = Path::new("checks/main.rs");
        inspect_sources(path, None).expect("non-JJ checkout should still check syntax");
        inspect_sources(path, Some("checks/main.rs\0")).expect("tracked checker should pass");
        let error = inspect_sources(path, Some("checks/main.rs.bak\0"))
            .expect_err("a similar tracked file must not hide an untracked source");
        assert!(error.to_string().contains("JJ snapshot"));
    }

    #[test]
    fn clippy_only_accepts_reviewed_sites_and_complete_runs() {
        let finished = r#"{"reason":"build-finished","success":true}"#;
        let diagnostic = r#"{"reason":"compiler-message","message":{"code":{"code":"clippy::unwrap_used"},"rendered":"unwrap","spans":[{"is_primary":true,"file_name":"tests/a.rs","line_end":2,"column_end":11,"text":[{"text":"x.unwrap();"}]}]}}"#;
        let reviewed = "tests/a.rs:2:11 x.unwrap();";
        let messages = format!("{diagnostic}\n{diagnostic}\n{finished}");
        check_clippy(&messages, true, reviewed).expect("shared fixture should count as one site");
        check_clippy(finished, true, "").expect("no findings should match an empty baseline");
        assert!(check_clippy(&messages, true, "").is_err());
        assert!(check_clippy(&messages.replace("x.unwrap", "y.unwrap"), true, reviewed).is_err());
        assert!(check_clippy(finished, true, reviewed).is_err());
        assert!(check_clippy(diagnostic, true, reviewed).is_err());
        assert!(check_clippy(&messages, false, reviewed).is_err());
    }

    #[test]
    fn findings_are_advisory_but_analyzer_failures_are_not() {
        let clean = br#"{"ok":true,"count":0,"diagnostics":[]}"#;
        let finding = br#"{"ok":false,"count":1,"diagnostics":[{"lint":"module-cycle","key":"a,b","file":null,"line":null,"message":"cycle"}]}"#;
        check_assessment(clean, Some(0)).expect("a clean analyzer report must pass");
        check_assessment(finding, Some(1)).expect("a valid locationless finding must be advisory");
        assert!(check_assessment(clean, Some(1)).is_err());
        assert!(check_assessment(finding, Some(2)).is_err());
        assert!(check_assessment(b"", Some(0)).is_err());
        assert!(check_assessment(br#"{"ok":false,"count":1,"diagnostics":[]}"#, Some(1)).is_err());
    }
}
