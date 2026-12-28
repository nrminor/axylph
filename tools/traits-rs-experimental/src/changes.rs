use anyhow::{Context, Result, bail, ensure};
use std::{collections::BTreeSet, fs, path::Path, process::Command};

type Revision<'a> = &'a str;

type SourcePath = String;

type SourceText = String;

enum Target<'a> {
    Working(Revision<'a>),
    Pinned {
        base: Revision<'a>,
        commit: Revision<'a>,
    },
}

impl<'a> Target<'a> {
    fn parse(args: &'a [String]) -> Result<Self> {
        match args {
            [] => Ok(Self::Working("main")),
            [flag, base] if flag == "--base" && !base.is_empty() => Ok(Self::Working(base)),
            [flag, base, option, commit]
                if flag == "--base"
                    && option == "--commit"
                    && git::is_sha(base)
                    && git::is_sha(commit) =>
            {
                Ok(Self::Pinned { base, commit })
            },
            _ => bail!("expected [--base REF] or --base SHA --commit SHA"),
        }
    }

    fn names(&self, root: &Path) -> Result<BTreeSet<String>> {
        let (base, revision) = match self {
            Self::Working(base) => (*base, "HEAD"),
            Self::Pinned { base, commit } => (*base, *commit),
        };

        let ancestor = git::run(root, &["merge-base", "--", base, revision])?;

        let mut diff = vec![
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            "--no-renames",
            "--diff-filter=ACMT",
            "--name-only",
            "-z",
            ancestor.trim_end(),
        ];

        if let Self::Pinned { commit, .. } = self {
            diff.push(commit);
        }

        diff.push("--");
        let mut names = git::run(root, &diff)?;

        if matches!(self, Self::Working(_)) {
            let untracked = git::run(root, &["ls-files", "--others", "--exclude-standard", "-z"])?;
            names.push_str(&untracked);
        }

        let eligible_paths = names
            .split_terminator('\0')
            .filter(|name| paths::eligible(name))
            .map(str::to_owned)
            .collect();

        Ok(eligible_paths)
    }

    fn read(&self, root: &Path, name: &str) -> Result<String> {
        match self {
            Self::Working(_) => {
                let path = root.join(name);
                let actual = path.canonicalize()?;
                ensure!(
                    actual == path && actual.is_file(),
                    "not a repository file: {name:?}"
                );

                Ok(fs::read_to_string(actual)?)
            },
            Self::Pinned { commit, .. } => {
                let entry = git::run(
                    root,
                    &["--literal-pathspecs", "ls-tree", "-z", commit, "--", name],
                )?;

                let regular_blob =
                    entry.starts_with("100644 blob ") || entry.starts_with("100755 blob ");

                ensure!(regular_blob, "not a regular blob: {name:?}");

                let blob = format!("{commit}:{name}");

                git::run(root, &["cat-file", "blob", &blob])
            },
        }
    }
}

pub fn root(dir: &Path) -> Result<std::path::PathBuf> {
    let path = git::run(dir, &["rev-parse", "--show-toplevel"])?;
    let root = path.trim_end_matches('\n');
    let canonical_root = Path::new(root).canonicalize()?;

    Ok(canonical_root)
}

pub fn load(root: &Path, args: &[String]) -> Result<Vec<(SourcePath, SourceText)>> {
    let target = Target::parse(args)?;
    let names = target.names(root)?;
    ensure!(names.len() <= 50, "review exceeds 50 files");
    let mut bytes = 0_usize;
    let mut sources = Vec::with_capacity(names.len());

    for name in names {
        let text = target
            .read(root, &name)
            .with_context(|| format!("reading {name:?}"))?;

        bytes = bytes.saturating_add(text.len());
        ensure!(bytes <= 512 * 1024, "review exceeds 512 KiB of source");
        sources.push((name, text));
    }

    Ok(sources)
}

mod paths {
    pub fn eligible(path: &str) -> bool {
        if matches!(path.rsplit_once('.'), Some((_, "rs"))) {
            return path
                .strip_prefix("crates/")
                .is_some_and(|rest| rest.contains('/'))
                || path.starts_with("tools/traits-rs-experimental/src/")
                || path.starts_with("tools/traits-rs-experimental/tests/");
        }

        if !matches!(
            path.rsplit_once('.'),
            Some((_, "ts" | "tsx" | "mts" | "cts" | "mtsx" | "ctsx"))
        ) {
            return false;
        }

        let mut parts = path.split('/');

        match parts.next() {
            Some("src" | "test") => true,
            Some("apps" | "packages") => matches!(parts.nth(1), Some("src" | "test")),
            Some("tools") => parts.next() == Some("traits"),
            _ => false,
        }
    }
}

mod git {
    use super::{Command, Path, Result};

    pub fn is_sha(value: &str) -> bool {
        value.len() == 40
            && value
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    }

    pub fn run(dir: &Path, args: &[&str]) -> Result<String> {
        let output = Command::new("git")
            .current_dir(dir)
            .env("GIT_NO_LAZY_FETCH", "1")
            .args(args)
            .output()?;

        if !output.status.success() {
            let detail: String = String::from_utf8_lossy(&output.stderr)
                .chars()
                .take(400)
                .collect();

            anyhow::bail!("git {args:?} failed ({}): {detail:?}", output.status);
        }

        Ok(String::from_utf8(output.stdout)?)
    }
}
