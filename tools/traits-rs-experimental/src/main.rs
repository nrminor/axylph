//! Explicit, proxy-only Cloudflare review or a completely offline preview.

use anyhow::Result;
use std::{env, process::ExitCode};
use traits_rs_experimental::{Outcome, Plan};

mod clef;

mod proxy;

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let args: Vec<_> = env::args().skip(1).collect();

    match cli::run(&args).await {
        Ok(status) => status,
        Err(error) => {
            eprintln!("Traits review failed: {error:#}");

            ExitCode::from(2)
        },
    }
}

mod cli {
    use super::{ExitCode, Outcome, Plan, Result, clef::Clef, env};

    pub async fn run(args: &[String]) -> Result<ExitCode> {
        let root = env::current_dir()?;

        match args {
            [flag] if flag == "--help" => {
                println!(
                    "Usage: traits-rs-experimental [--dry-run] [--base REF | --base SHA --commit SHA]"
                );

                return Ok(ExitCode::SUCCESS);
            },
            [flag, rest @ ..] if flag == "--dry-run" => {
                let preview = Plan::load(&root, rest).await?;
                println!("Preview only; nothing sent.\n{preview}");

                return Ok(ExitCode::SUCCESS);
            },
            _ => {},
        }

        let client = tokio::task::spawn_blocking(Clef::from_session).await??;
        let plan = Plan::load(&root, args).await?;

        match plan.review(&client).await? {
            Outcome::NoChanges => {
                println!("No files selected; no assessment performed.");

                Ok(ExitCode::SUCCESS)
            },
            Outcome::Reviewed { files, findings } => {
                for finding in &findings {
                    eprintln!("{finding}");
                }

                println!(
                    "Traits reviewed {files} files: {} findings.",
                    findings.len()
                );

                let status = if findings.is_empty() {
                    ExitCode::SUCCESS
                } else {
                    ExitCode::FAILURE
                };

                Ok(status)
            },
        }
    }
}
