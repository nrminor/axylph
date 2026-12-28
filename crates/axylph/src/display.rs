//! Stderr-only presentation. No raw mode or alternate screen is used.

#[cfg(feature = "hud")]
use core::fmt::Write;
use core::{str::FromStr, time::Duration};
use std::{io::IsTerminal, time::Instant};

use axylph::{Observation, Progress, SessionState};
use clap::ValueEnum;
#[cfg(feature = "hud")]
use color_eyre::owo_colors::OwoColorize;
#[cfg(feature = "hud")]
use indicatif::{ProgressBar, ProgressDrawTarget, ProgressStyle};
use schemars::JsonSchema;
use serde::Deserialize;

/// Terminal presentation preference.
#[derive(Clone, Copy, Debug, Default, Deserialize, JsonSchema, ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum DisplayMode {
    #[default]
    /// Select interactive presentation when available.
    Auto,
    /// Use plain output.
    Plain,
}

impl FromStr for DisplayMode {
    type Err = String;

    fn from_str(value: &str) -> core::result::Result<Self, Self::Err> {
        <Self as ValueEnum>::from_str(value, false)
    }
}

/// Renders progress and diagnostics to stderr.
pub struct Display {
    #[cfg(feature = "hud")]
    bar: Option<ProgressBar>,
    lines: Vec<String>,
    pending_progress: Option<Progress>,
    last: Instant,
}

impl Display {
    /// Creates a display for the requested mode.
    pub(crate) fn new(mode: DisplayMode) -> Self {
        #[cfg(feature = "hud")]
        let bar = if matches!(mode, DisplayMode::Auto)
            && std::io::stderr().is_terminal()
            && std::env::var_os("TERM").is_none_or(|term| term != "dumb")
        {
            ProgressStyle::with_template("{msg}")
                .ok()
                .and_then(|style| {
                    let bar =
                        ProgressBar::with_draw_target(None, ProgressDrawTarget::stderr_with_hz(4));
                    bar.set_style(style);
                    (!bar.is_hidden()).then_some(bar)
                })
        } else {
            None
        };
        #[cfg(not(feature = "hud"))]
        let _ = (mode, std::io::stderr().is_terminal());
        Self {
            #[cfg(feature = "hud")]
            bar,
            lines: Vec::new(),
            pending_progress: None,
            last: Instant::now()
                .checked_sub(Duration::from_secs(1))
                .unwrap_or_else(Instant::now),
        }
    }

    /// Returns whether the interactive display is active.
    pub(crate) const fn active(&self) -> bool {
        #[cfg(feature = "hud")]
        {
            self.bar.is_some()
        }
        #[cfg(not(feature = "hud"))]
        {
            let _ = self;
            false
        }
    }

    /// Prints a sanitized diagnostic.
    pub(crate) fn message(&self, message: &str) {
        let _ = self;
        let message = sanitize(message);
        #[cfg(feature = "hud")]
        if let Some(bar) = &self.bar
            && !bar.is_hidden()
        {
            bar.println(&message);
            return;
        }
        eprintln!("{message}");
    }

    /// Runs output while the interactive display is suspended.
    pub(crate) fn suspend_output<R>(&self, output: impl FnOnce() -> R) -> R {
        let _ = self;
        #[cfg(feature = "hud")]
        if let Some(bar) = &self.bar {
            return bar.suspend(output);
        }
        output()
    }

    /// Retains display lines and redraws when eligible or forced.
    pub(crate) fn update(&mut self, lines: Vec<String>, force: bool) {
        self.pending_progress = None;
        self.lines = lines;
        if !self.active() || (!force && self.last.elapsed() < Duration::from_millis(250)) {
            return;
        }
        self.last = Instant::now();
        #[cfg(feature = "hud")]
        if let Some(bar) = &self.bar {
            bar.set_message(self.lines.join("\n"));
            if force {
                bar.suspend(|| {});
            }
        }
    }

    /// Reports cumulative upload progress.
    pub(crate) fn progress(&mut self, progress: Progress) {
        if self.active() {
            self.upload_progress(
                progress,
                progress.complete || self.last.elapsed() >= Duration::from_millis(250),
            );
        } else if progress.complete || self.last.elapsed() >= Duration::from_millis(250) {
            self.last = Instant::now();
            self.message(&format!(
                "validated: {} reads, {} bases{}",
                progress.reads,
                progress.bases,
                if progress.complete {
                    " (upload complete)"
                } else {
                    ""
                }
            ));
        }
    }

    fn upload_progress(&mut self, progress: Progress, eligible: bool) {
        self.pending_progress = Some(progress);
        if eligible {
            self.update(progress_lines(progress), progress.complete);
        }
    }

    #[cfg(feature = "hud")]
    fn final_message(&self) -> String {
        self.pending_progress.map_or_else(
            || self.lines.join("\n"),
            |progress| progress_lines(progress).join("\n"),
        )
    }
}

fn progress_lines(progress: Progress) -> Vec<String> {
    vec![
        format!("{} reads valid", count(progress.reads)),
        format!("{} bases", count(progress.bases)),
        if progress.complete {
            "Upload complete (sample not finalized)"
        } else {
            "Upload in progress"
        }
        .to_owned(),
    ]
}

/// Values shown in the interactive server startup banner.
#[cfg(feature = "hud")]
pub struct StartupBanner<'a> {
    /// Local listening address.
    pub(crate) address: &'a str,
    /// Sample name.
    pub(crate) sample: &'a str,
    /// Optional reference path.
    pub(crate) reference: Option<&'a str>,
    /// Sketch configuration summary.
    pub(crate) sketch: &'a str,
    /// Optional configuration file path.
    pub(crate) config: Option<&'a str>,
    /// Worker count and refresh interval in milliseconds.
    pub(crate) profiling: Option<(usize, u128)>,
}

#[cfg(feature = "hud")]
struct Banner {
    output: String,
    width: usize,
    color: bool,
}

#[cfg(feature = "hud")]
impl Banner {
    fn row_start(&mut self, label: &str) {
        let arrow = "➜";
        if self.color {
            let _ = write!(self.output, "  {}  ", arrow.cyan());
        } else {
            let _ = write!(self.output, "  {arrow}  ");
        }
        let _ = write!(self.output, "{label:width$}  ", width = self.width);
    }

    fn row(&mut self, label: &str, prefix: &str, value: &str) {
        self.row_start(label);
        self.output.push_str(prefix);
        for ch in value.chars() {
            if ch.is_control() {
                self.output.extend(ch.escape_default());
            } else {
                self.output.push(ch);
            }
        }
        self.output.push('\n');
    }
}

#[cfg(feature = "hud")]
fn startup_banner(info: &StartupBanner<'_>, color: bool) -> String {
    let heading = format!("AXYLPH v{}  ready", env!("CARGO_PKG_VERSION"));
    let mut banner = Banner {
        output: if color {
            format!("\n  {}\n\n", heading.green().bold())
        } else {
            format!("\n  {heading}\n\n")
        },
        width: if info.reference.is_some() { 10 } else { 7 },
        color,
    };
    banner.row("Local:", "http://", info.address);
    banner.row("Sample:", "", info.sample);
    banner.row(
        "Mode:",
        "",
        if info.reference.is_some() {
            "profiling"
        } else {
            "sketch only"
        },
    );
    if let Some(reference) = info.reference {
        banner.row("Reference:", "", reference);
    }
    banner.row("Sketch:", "", info.sketch);
    banner.row(
        "Config:",
        "",
        info.config.unwrap_or("defaults (no file loaded)"),
    );
    if let Some((workers, interval)) = info.profiling {
        banner.row_start("Workers:");
        let _ = writeln!(banner.output, "{workers}");
        banner.row_start("Refresh:");
        let _ = writeln!(banner.output, "{interval} ms");
    }
    let hint = "Ctrl-C to stop / state is not saved";
    if color {
        let _ = writeln!(banner.output, "\n  {}", hint.dimmed());
    } else {
        let _ = writeln!(banner.output, "\n  {hint}");
    }
    banner.output
}

#[cfg(feature = "hud")]
impl Display {
    /// Prints the interactive server startup banner.
    pub(crate) fn startup(&self, info: &StartupBanner<'_>) {
        if let Some(bar) = &self.bar {
            let color = std::env::var_os("NO_COLOR").is_none();
            bar.suspend(|| eprint!("{}", startup_banner(info, color)));
        }
    }
}

impl Drop for Display {
    fn drop(&mut self) {
        #[cfg(feature = "hud")]
        if let Some(bar) = &self.bar {
            bar.finish_with_message(self.final_message());
        }
    }
}

fn sanitize(message: &str) -> String {
    let mut safe = String::new();
    for ch in message.chars() {
        match ch {
            '\n' => safe.push('\n'),
            '\t' => safe.push_str("    "),
            ch if ch.is_control() => safe.extend(ch.escape_default()),
            ch => safe.push(ch),
        }
    }
    safe
}

fn count(value: u64) -> String {
    let digits = value.to_string();
    let mut output = String::new();
    for (index, ch) in digits.chars().enumerate() {
        if index > 0 && digits.len().saturating_sub(index) % 3 == 0 {
            output.push(',');
        }
        output.push(ch);
    }
    output
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ServerPhase {
    Listening,
    Draining,
    Stopped,
}

pub struct ServerStatus<'a> {
    pub reads: u64,
    pub bases: u64,
    pub observation: Option<&'a Observation>,
    pub ingestion_failed: bool,
    pub phase: ServerPhase,
}

impl ServerStatus<'_> {
    fn profile(&self) -> (&'static str, Option<u64>) {
        let Some(obs) = self.observation.filter(|o| o.session_id().is_some()) else {
            return ("disabled", None);
        };
        match (obs.finish_outcome(), obs.snapshot()) {
            (Some(Ok(snapshot)), _) => ("final", Some(snapshot.checkpoint().reads())),
            (Some(Err(_)), _) => ("finish failed", None),
            (None, Some(snapshot)) => ("available", Some(snapshot.checkpoint().reads())),
            (None, None) => ("awaiting", None),
        }
    }

    pub(crate) fn lines(&self) -> Vec<String> {
        let listening = self.phase == ServerPhase::Listening;
        let admission = if listening
            && !self.ingestion_failed
            && self
                .observation
                .is_none_or(|o| o.state() == SessionState::Open)
        {
            "open"
        } else {
            "closed"
        };
        let (profile, coverage) = self.profile();
        let mut lines = vec![
            "Processed".to_owned(),
            format!("{} reads", count(self.reads)),
            format!("{} bases", count(self.bases)),
            format!("Admission: {admission}"),
            format!("Profile: {profile}"),
            coverage.map_or_else(String::new, |reads| {
                format!("Covers: {} reads", count(reads))
            }),
            if listening {
                "Server: listening"
            } else {
                "Server: stopped"
            }
            .to_owned(),
        ];
        if let Some(reference) = self.observation.and_then(Observation::reference) {
            lines.push(format!("Reference: {reference}"));
        }
        if let Some(id) = self.observation.and_then(Observation::session_id) {
            lines.push(format!("Session: {:.12}", id.to_string()));
        }
        lines
    }
}

#[cfg(test)]
mod tests {
    use core::time::Duration;

    use axylph::{Limits, Server, ServerSettings};
    use color_eyre::eyre::ensure;
    use sylph::{
        profile::{ProfileOptions, Profiler},
        read_sketch::SketchParams,
    };

    use super::{ServerPhase, ServerStatus, count, sanitize};

    #[cfg(feature = "hud")]
    #[test]
    fn skipped_upload_progress_is_retained_for_drop_and_completion() {
        let mut display = super::Display::new(super::DisplayMode::Plain);
        let first = axylph::Progress {
            reads: 1,
            bases: 10,
            complete: false,
        };
        let latest = axylph::Progress {
            reads: 2,
            bases: 20,
            complete: false,
        };
        display.upload_progress(first, true);
        display.upload_progress(latest, false);
        assert_eq!(
            display.final_message(),
            "2 reads valid\n20 bases\nUpload in progress"
        );

        let complete = axylph::Progress {
            complete: true,
            ..latest
        };
        display.upload_progress(complete, true);
        assert_eq!(
            display.final_message(),
            "2 reads valid\n20 bases\nUpload complete (sample not finalized)"
        );
        assert!(display.pending_progress.is_none());
    }

    #[cfg(feature = "hud")]
    #[test]
    fn startup_banner_has_aligned_rows_and_escapes_values() {
        let banner = super::startup_banner(
            &super::StartupBanner {
                address: "127.0.0.1:1234",
                sample: "snow\n\u{1b}[6n",
                reference: None,
                sketch: "c=3, k=31, dedup=true",
                config: None,
                profiling: None,
            },
            false,
        );
        assert!(banner.contains(concat!(
            "  AXYLPH v",
            env!("CARGO_PKG_VERSION"),
            "  ready\n"
        )));
        assert!(banner.contains("  ➜  Local:   http://127.0.0.1:1234\n"));
        assert!(banner.contains("  ➜  Sample:  snow\\n\\u{1b}[6n\n"));
        assert!(banner.contains("  ➜  Mode:    sketch only\n"));
        assert!(banner.contains("  ➜  Config:  defaults (no file loaded)\n"));
        assert!(!banner.contains("Reference:"));
        assert!(banner.contains("Ctrl-C to stop"));
    }

    #[cfg(feature = "hud")]
    #[test]
    fn startup_banner_reports_profiling_settings() {
        let banner = super::startup_banner(
            &super::StartupBanner {
                address: "[::1]:42",
                sample: "sample",
                reference: Some("/long/reference"),
                sketch: "c=5, k=21, dedup=false",
                config: Some("/config.toml"),
                profiling: Some((4, 500)),
            },
            false,
        );
        assert!(banner.contains("  ➜  Mode:       profiling\n"));
        assert!(banner.contains("  ➜  Reference:  /long/reference\n"));
        assert!(banner.contains("  ➜  Workers:    4\n"));
        assert!(banner.contains("  ➜  Refresh:    500 ms\n"));
        assert!(banner.contains("  ➜  Config:     /config.toml\n"));
    }

    #[test]
    fn exact_counts_and_admission() {
        assert_eq!(count(u64::MAX), "18,446,744,073,709,551,615");
        let mut status = ServerStatus {
            reads: 1234,
            bases: 5678,
            observation: None,
            ingestion_failed: false,
            phase: ServerPhase::Listening,
        };
        let disabled = status.lines().join(" ");
        assert!(disabled.contains("1,234 reads"));
        assert!(disabled.contains("5,678 bases"));
        assert!(disabled.contains("Profile: disabled"));
        assert!(disabled.contains("Admission: open"));

        status.ingestion_failed = true;
        let failed = status.lines().join(" ");
        assert!(failed.contains("Admission: closed"));
        assert!(failed.contains("Server: listening"));

        status.ingestion_failed = false;
        status.phase = ServerPhase::Draining;
        let draining = status.lines().join(" ");
        assert!(draining.contains("Admission: closed"));
        assert!(draining.contains("Server: stopped"));
    }

    #[tokio::test]
    async fn startup_and_finish_show_the_same_reference_and_session() -> color_eyre::Result<()> {
        let (initial, terminal) = {
            let profiler = Profiler::open_syldb(
                "tests/fixtures/profile/reference.syldb",
                ProfileOptions::default(),
                1,
            )?;
            let server = Server::start(ServerSettings {
                sample_name: "display".into(),
                sketch_params: SketchParams {
                    c: 20,
                    ..SketchParams::default()
                },
                limits: Limits::default(),
                refresh_interval: Duration::from_secs(60),
                profiler: Some(profiler),
            })?;
            let initial = server.current();
            server.finish().await?;
            (initial, server.current())
        };
        let status = ServerStatus {
            reads: 0,
            bases: 0,
            observation: Some(&initial),
            ingestion_failed: false,
            phase: ServerPhase::Listening,
        };
        let id = initial.session_id().expect("startup must create a session");
        let short_id: String = id.to_string().chars().take(12).collect();
        let identity = format!("Reference: startup Session: {short_id}");
        let waiting = status.lines().join(" ");
        ensure!(waiting.contains("Profile: awaiting") && waiting.contains(&identity));

        let finished = ServerStatus {
            observation: Some(&terminal),
            ..status
        }
        .lines()
        .join(" ");
        ensure!(finished.contains(&identity));
        ensure!(finished.contains("Admission: closed"));
        ensure!(finished.contains("Profile: final Covers: 0 reads"));
        ensure!(finished.contains("Server: listening"));
        Ok(())
    }

    #[test]
    fn largest_counts_fit_a_forty_column_terminal() {
        let lines = ServerStatus {
            reads: u64::MAX,
            bases: u64::MAX,
            observation: None,
            ingestion_failed: false,
            phase: ServerPhase::Listening,
        }
        .lines();
        assert!(lines.iter().all(|line| line.len() <= 40));
        assert!(
            lines
                .iter()
                .any(|line| line.contains("18,446,744,073,709,551,615 reads"))
        );
        assert!(
            lines
                .iter()
                .any(|line| line.contains("18,446,744,073,709,551,615 bases"))
        );
    }

    #[test]
    fn diagnostics_escape_controls_and_keep_unicode_and_newlines() {
        assert_eq!(
            sanitize("雪\tpath\n\u{1b}[6n\r"),
            "雪    path\n\\u{1b}[6n\\r"
        );
    }
}
