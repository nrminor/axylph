//! Exercise the operator workflow against one real binary.
use core::{fmt::Write, net::SocketAddr, time::Duration};
use std::{fs, io::Cursor, path::Path};

use super::{DEADLINE, Fixture, binary, preserve_failure, profile_endpoint, test_directory};
use axylph::{Client, Limits};
use color_eyre::eyre::{Result, WrapErr, ensure, eyre};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    Method, Request,
    body::{Bytes, Incoming},
    client::conn::http1,
};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::{net::TcpStream, time::timeout};

enum SessionRequest {
    Get,
    Post(Value),
    Delete,
}

struct Peer(SocketAddr);

impl Peer {
    async fn request(
        &self,
        request: SessionRequest,
        path: &str,
        expected: u16,
    ) -> Result<Incoming> {
        let stream = TcpStream::connect(self.0).await?;
        let (mut sender, connection) = http1::handshake(TokioIo::new(stream)).await?;
        tokio::spawn(connection);
        let (method, body) = match request {
            SessionRequest::Get => (Method::GET, Bytes::new()),
            SessionRequest::Post(body) => (Method::POST, Bytes::from(serde_json::to_vec(&body)?)),
            SessionRequest::Delete => (Method::DELETE, Bytes::new()),
        };
        let request = Request::builder()
            .method(&method)
            .uri(path)
            .header("host", self.0.to_string())
            .header("connection", "close")
            .header("content-type", "application/json")
            .body(Full::new(body))?;
        let response = sender.send_request(request).await?;
        ensure!(
            response.status() == expected,
            "{method} {path}: {response:?}"
        );
        ensure!(
            response
                .headers()
                .get("cache-control")
                .is_some_and(|h| h == "no-store")
        );
        Ok(response.into_body())
    }

    async fn json(&self, request: SessionRequest, path: &str, expected: u16) -> Result<Value> {
        let incoming = self.request(request, path, expected).await?;
        let bytes = Limited::new(incoming, 65536)
            .collect()
            .await
            .map_err(|e| eyre!("body: {e}"))?
            .to_bytes();
        Ok(serde_json::from_slice(&bytes)?)
    }

    async fn profile(&self) -> Result<Value> {
        self.json(SessionRequest::Get, "/profile", 200).await
    }

    async fn upload(client: &Client) -> Result<()> {
        let fixture: Fixture =
            serde_json::from_str(include_str!("../fixtures/profile/default.json"))?;
        let mut data = String::new();
        for (n, read) in fixture.reads.iter().take(23).enumerate() {
            writeln!(data, "@{n}\n{read}\n+\n{}", "I".repeat(read.len()))?;
        }
        ensure!(
            client
                .send(Cursor::new(data.into_bytes()), |_| {})
                .await?
                .reads
                == 23
        );
        Ok(())
    }

    async fn verify_idle(&self, initial: &Value) -> Result<()> {
        ensure!(*initial == self.profile().await? && initial.get("session") == Some(&Value::Null));
        // A malformed handoff must not start a session on an idle server.
        let failure = self
            .json(
                SessionRequest::Post(json!({"reference":"A"})),
                "/sessions/bad-id/handoff",
                400,
            )
            .await?;
        ensure!(failure.pointer("/error/code") == Some(&json!("invalid_session")));
        ensure!(self.profile().await? == *initial);
        let failure = self
            .json(SessionRequest::Post(json!({})), "/finish", 409)
            .await?;
        ensure!(failure.pointer("/error/code") == Some(&json!("no_session")));
        Ok(())
    }

    async fn journey(&self) -> Result<()> {
        let mut events = Events {
            body: self.request(SessionRequest::Get, "/events", 200).await?,
            pending: Vec::new(),
        };
        let initial = events.snapshot().await?;
        self.verify_idle(&initial).await?;
        let client = Client::new(format!("http://{}", self.0), Limits::default());
        let id = client.ingestion_id().await?;
        let client = client.expect_ingestion(id);
        Self::upload(&client).await?;
        for (body, expected) in [
            (json!({"reference":"../reference.syldb"}), 404),
            (json!({"reference":"A","path":"other"}), 422),
        ] {
            self.json(SessionRequest::Post(body), "/sessions", expected)
                .await?;
        }
        let first = self
            .json(
                SessionRequest::Post(json!({"reference":"A"})),
                "/sessions",
                200,
            )
            .await?;
        let a = check(&first, "A", &PROFILE_A)?;
        ensure!(first == events.snapshot().await?);
        let handoff = format!("/sessions/{a}/handoff");
        self.json(
            SessionRequest::Post(json!({"reference":"B"})),
            "/sessions",
            409,
        )
        .await?;
        let failure = self
            .json(
                SessionRequest::Post(json!({"reference":"missing"})),
                &handoff,
                422,
            )
            .await?;
        ensure!(
            failure.pointer("/error/code") == Some(&json!("profile"))
                && !failure.to_string().contains("absent.syldb")
        );
        ensure!(first == self.profile().await?);
        let second = self
            .json(
                SessionRequest::Post(json!({"reference":"B"})),
                &handoff,
                200,
            )
            .await?;
        let b = check(&second, "B", &PROFILE_B)?;
        ensure!(a != b && second == events.snapshot().await?);
        self.json(SessionRequest::Delete, &format!("/sessions/{a}"), 409)
            .await?;
        ensure!(self.profile().await? == second);
        let retired = self
            .json(SessionRequest::Delete, &format!("/sessions/{b}"), 200)
            .await?;
        ensure!(
            retired.get("session") == Some(&Value::Null)
                && retired.get("profile") == Some(&Value::Null)
        );
        ensure!(retired == events.snapshot().await? && retired == self.profile().await?);
        ensure!(client.ingestion_id().await? == id);
        let again = self
            .json(
                SessionRequest::Post(json!({"reference":"A"})),
                "/sessions",
                200,
            )
            .await?;
        let next = check(&again, "A", &PROFILE_A)?;
        ensure!(a != next && again == events.snapshot().await?);
        let end = self
            .json(SessionRequest::Post(json!({})), "/finish", 200)
            .await?;
        ensure!(
            end.get("profile") == again.get("profile")
                && end.pointer("/status/state") == Some(&json!("stopped"))
        );
        self.json(
            SessionRequest::Post(json!({"reference":"B"})),
            &format!("/sessions/{next}/handoff"),
            409,
        )
        .await?;
        let repeated = self
            .json(SessionRequest::Post(json!({})), "/finish", 200)
            .await?;
        ensure!(
            end == repeated,
            "finish changed the stopped snapshot: {repeated}"
        );
        Ok(())
    }

    async fn handoff_from_startup(&self) -> Result<()> {
        let initial = self.profile().await?;
        let a = initial
            .pointer("/session/id")
            .and_then(Value::as_str)
            .ok_or_else(|| eyre!("missing startup id"))?;
        ensure!(initial.pointer("/session/reference") == Some(&json!("startup")));
        let mut events = Events {
            body: self.request(SessionRequest::Get, "/events", 200).await?,
            pending: Vec::new(),
        };
        ensure!(events.snapshot().await? == initial);
        let second = self
            .json(
                SessionRequest::Post(json!({"reference":"B"})),
                &format!("/sessions/{a}/handoff"),
                200,
            )
            .await?;
        let b = second
            .pointer("/session/id")
            .and_then(Value::as_str)
            .ok_or_else(|| eyre!("missing B id"))?;
        ensure!(a != b && events.snapshot().await? == second);
        let client = Client::new(format!("http://{}", self.0), Limits::default());
        Self::upload(&client).await?;
        // A periodic refresh, not an explicit control request, must now use B.
        let updated = events.snapshot().await?;
        ensure!(check(&updated, "B", &PROFILE_B)? == b);
        let third = self
            .json(
                SessionRequest::Post(json!({"reference":"startup"})),
                &format!("/sessions/{b}/handoff"),
                200,
            )
            .await?;
        let next = check(&third, "startup", &PROFILE_A)?;
        ensure!(a != next && b != next && third == events.snapshot().await?);
        Ok(())
    }
}

struct ProfileRow {
    genome: &'static str,
    contained: &'static str,
    sampled: &'static str,
}

const PROFILE_A: ProfileRow = ProfileRow {
    genome: "a.fa",
    contained: "164",
    sampled: "167",
};
const PROFILE_B: ProfileRow = ProfileRow {
    genome: "b.fa",
    contained: "45",
    sampled: "207",
};

fn check<'a>(v: &'a Value, reference: &str, row: &ProfileRow) -> Result<&'a str> {
    let id = v
        .pointer("/session/id")
        .and_then(Value::as_str)
        .ok_or_else(|| eyre!("no session: {v}"))?;
    ensure!(
        v.pointer("/session/reference") == Some(&json!(reference))
            && v.pointer("/profile/session_id") == Some(&json!(id))
    );
    ensure!(v.pointer("/profile/checkpoint") == Some(&json!({"reads":"23","bases":"11730"})));
    ensure!(
        v.pointer("/profile/rows")
            .and_then(Value::as_array)
            .is_some_and(|rows| rows.len() == 1)
    );
    ensure!(v.pointer("/profile/rows/0/genome_name") == Some(&json!(row.genome)));
    ensure!(
        v.pointer("/profile/rows/0/containment")
            == Some(&json!({"contained":row.contained,"sampled":row.sampled}))
    );
    Ok(id)
}

struct Events {
    body: Incoming,
    pending: Vec<u8>,
}
impl Events {
    async fn snapshot(&mut self) -> Result<Value> {
        while self.pending.len() < 65536 {
            if let Some(i) = self.pending.windows(2).position(|w| w == b"\n\n") {
                let chunk = String::from_utf8(self.pending.drain(..i.saturating_add(2)).collect())?;
                if chunk.lines().any(|line| line == "event: snapshot") {
                    let data = chunk
                        .lines()
                        .find_map(|line| line.strip_prefix("data: "))
                        .ok_or_else(|| eyre!("missing data"))?;
                    return Ok(serde_json::from_str(data)?);
                }
                continue;
            }
            let frame = self
                .body
                .frame()
                .await
                .ok_or_else(|| eyre!("early SSE EOF"))??;
            if let Some(data) = frame.data_ref() {
                self.pending.extend_from_slice(data);
            }
        }
        Err(eyre!("oversized event"))
    }
}

async fn run(root: &Path, startup: bool) -> Result<()> {
    let config = root.join("config");
    fs::create_dir(&config)?;
    for file in ["reference.syldb", "b.syldb"] {
        fs::copy(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures/profile")
                .join(file),
            config.join(file),
        )?;
    }
    fs::write(
        config.join("service.toml"),
        "[serve]\nsample='synthetic-sample'\nc=20\nlisten='127.0.0.1:0'\nprofile_workers=1\n[serve.references]\nA='reference.syldb'\nB='b.syldb'\nmissing='absent.syldb'\n",
    )?;
    let mut args = vec!["serve", "--config", "config/service.toml"];
    if startup {
        args.extend([
            "--reference",
            "config/reference.syldb",
            "--refresh-interval-ms",
            "50",
        ]);
    }
    let mut child = binary(root, &args, &[]).spawn()?;
    let outcome = timeout(Duration::from_secs(15), async {
        let stderr = child.stderr.take().ok_or_else(|| eyre!("missing stderr"))?;
        let peer = Peer(profile_endpoint(stderr).await?);
        if startup {
            peer.handoff_from_startup().await
        } else {
            peer.journey().await
        }
    })
    .await
    .wrap_err("session handoff timed out")
    .and_then(|r| r);
    let cleanup = timeout(DEADLINE, child.kill())
        .await
        .wrap_err("kill/reap server")
        .and_then(|r| r.wrap_err("server exited"));
    preserve_failure(outcome, cleanup)
}

#[tokio::test]
async fn configured_references_handoff_between_uploads_and_replace_sse_at_the_same_checkpoint()
-> Result<()> {
    let dir = test_directory()?;
    preserve_failure(
        run(&dir, false).await,
        fs::remove_dir_all(dir).wrap_err("remove session fixture"),
    )
}

#[tokio::test]
async fn startup_profile_can_handoff_refresh_and_return_as_a_fresh_session() -> Result<()> {
    let dir = test_directory()?;
    preserve_failure(
        run(&dir, true).await,
        fs::remove_dir_all(dir).wrap_err("remove session fixture"),
    )
}
