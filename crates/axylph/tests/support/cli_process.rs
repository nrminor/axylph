//! Launch the real executable with isolated configuration and piped diagnostics.
use std::{path::Path, process::Stdio};
use tokio::process::Command;

#[cfg(unix)]
use crate::DEADLINE;
#[cfg(unix)]
use color_eyre::eyre::{Result, WrapErr, ensure};
#[cfg(unix)]
use tokio::time::timeout;

pub fn binary(directory: &Path, args: &[&str], environment: &[(&str, &str)]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_axylph"));
    command
        .args(args)
        .current_dir(directory)
        .env_clear()
        .envs(environment.iter().copied())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    command
}

#[cfg(unix)]
pub async fn signal_binary(pid: u32, signal: &str) -> Result<()> {
    // Explicit Unix dependency; no shell interpolation or additional signal library.
    let mut command = Command::new("/bin/kill")
        .args([signal, &pid.to_string()])
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    let status = match timeout(DEADLINE, command.wait()).await {
        Ok(status) => status?,
        Err(error) => {
            timeout(DEADLINE, command.kill())
                .await
                .wrap_err("timed out killing/reaping /bin/kill")??;
            return Err(error).wrap_err("/bin/kill must complete within five seconds");
        },
    };
    ensure!(status.success(), "signal {signal} to {pid}: {status}");
    Ok(())
}
