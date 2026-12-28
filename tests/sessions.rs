//! Session construction and the lifetime of one sample across distinct analyses.
use std::path::Path;

use axylph::{Error, Session, SessionBuilder};
use color_eyre::eyre::{Result, ensure};
use sylph::profile::{ProfileOptions, Profiler};

fn load(name: &str) -> Result<Profiler> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/profile")
        .join(name);
    Ok(Profiler::open_syldb(path, ProfileOptions::default(), 1)?)
}

#[tokio::test]
async fn builder_requires_both_named_inputs_before_starting() -> Result<()> {
    ensure!(matches!(
        Session::builder().sample_name("test").start(),
        Err(Error::MissingProfiler)
    ));
    ensure!(matches!(
        SessionBuilder::default()
            .profiler(load("reference.syldb")?)
            .start(),
        Err(Error::MissingSampleName)
    ));
    let session = Session::builder()
        .profiler(load("reference.syldb")?)
        .c(20)
        .sample_name("test")
        .start()?;
    let snapshot = session.finish().await?;
    ensure!(snapshot.profile().sample_name == "test");
    session.shutdown().await?;
    drop(session);
    Ok(())
}
