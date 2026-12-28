//! The experimental executable never prompts for credentials or falls back to direct HTTP.

use anyhow::{Context, Result, ensure};
use std::process::Command;

const OPERATIONAL_ERROR: Option<i32> = Some(2);

#[test]
fn help_is_offline_and_review_requires_an_explicit_session() -> Result<()> {
    let binary = env!("CARGO_BIN_EXE_traits-rs-experimental");

    let help = Command::new(binary)
        .env_clear()
        .arg("--help")
        .output()
        .context("running the reviewer without a session")?;

    ensure!(help.status.success());
    let usage = String::from_utf8(help.stdout)?;
    ensure!(usage.contains("--base"));

    let missing = Command::new(binary).env_clear().output()?;
    ensure!(missing.status.code() == OPERATIONAL_ERROR);
    let diagnostic = String::from_utf8(missing.stderr)?;
    ensure!(diagnostic.contains("TRAITS_PROXY_SESSION"));

    let unrelated = Command::new(binary)
        .env_clear()
        .env("TRAITS_PROXY_SESSION", "requested")
        .env("__VARLOCK_PROXY_CHILD", "1")
        .env("__VARLOCK_PROXY_SESSION_ID", "another")
        .output()?;

    ensure!(unrelated.status.code() == OPERATIONAL_ERROR);
    let diagnostic = String::from_utf8(unrelated.stderr)?;
    ensure!(diagnostic.contains("session mismatch"));

    Ok(())
}

#[test]
fn refuses_ambient_credentials_and_nonlocal_proxies() -> Result<()> {
    for (proxy, token, expected) in [
        ("http://127.0.0.1:8888", "fixture-secret", "placeholder"),
        (
            "http://127.0.0.1:81@outside.invalid",
            "vlk_placeholder_CLOUDFLARE_API_TOKEN_test",
            "loopback",
        ),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_traits-rs-experimental"))
            .env_clear()
            .env("TRAITS_PROXY_SESSION", "synthetic")
            .env("__VARLOCK_PROXY_CHILD", "1")
            .env("__VARLOCK_PROXY_SESSION_ID", "synthetic")
            .env("CLOUDFLARE_ACCOUNT_ID", "a".repeat(32))
            .env("CLOUDFLARE_API_TOKEN", token)
            .env("HTTPS_PROXY", proxy)
            .output()?;

        ensure!(output.status.code() == OPERATIONAL_ERROR);
        let diagnostic = String::from_utf8(output.stderr)?;
        ensure!(!diagnostic.contains(token));
        ensure!(diagnostic.contains(expected), "{diagnostic}");
    }

    Ok(())
}
