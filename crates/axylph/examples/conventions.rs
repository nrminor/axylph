//! Check source imports and local JJ tracking before running the test matrix.

use std::{
    fs,
    path::Path,
    process::{Command, Stdio},
};

use color_eyre::eyre::{Result, WrapErr, ensure, eyre};
use syn::{
    Item, Stmt,
    visit::{self, Visit},
};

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

fn main() -> Result<()> {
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
    for path in [
        "crates",
        "tools/traits-rs-experimental/src",
        "tools/traits-rs-experimental/tests",
    ] {
        inspect_sources(Path::new(path), tracked.as_deref())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::{LocalImports, Visit, inspect_sources};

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
        let path = Path::new("examples/conventions.rs");
        inspect_sources(path, None).expect("non-JJ checkout should still check syntax");
        inspect_sources(path, Some("examples/conventions.rs\0"))
            .expect("tracked checker should pass");
        let error = inspect_sources(path, Some("examples/conventions.rs.bak\0"))
            .expect_err("a similar tracked file must not hide an untracked source");
        assert!(error.to_string().contains("JJ snapshot"));
    }
}
