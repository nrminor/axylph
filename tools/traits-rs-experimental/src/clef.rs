use crate::proxy;
use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use reqwest::header;
use rhema_decision::{DecisionError, DecisionProvider, DecisionRequest, DecisionResponse};
use rhema_decision_clef::{ClefModel, wire};
use std::env;

type Endpoint = String;

type Placeholder = String;

pub struct Clef {
    http: reqwest::Client,
    endpoint: Endpoint,
    placeholder: Placeholder,
}

impl Clef {
    pub fn from_session() -> Result<Self> {
        proxy::verify_session()?;
        let account = env::var("CLOUDFLARE_ACCOUNT_ID").context("missing Clef account ID")?;
        let valid_account = account.len() == 32 && account.bytes().all(|b| b.is_ascii_hexdigit());
        ensure!(valid_account, "invalid account ID");
        let placeholder =
            env::var("CLOUDFLARE_API_TOKEN").context("missing Clef token placeholder")?;
        ensure!(
            placeholder.starts_with("vlk_placeholder_CLOUDFLARE_API_TOKEN_"),
            "expected a Varlock placeholder, not a credential"
        );
        let http = proxy::client()?;
        let path = wire::route_path(&account, ClefModel::Clef);
        let endpoint = format!("https://api.cloudflare.com/client/v4{path}");

        Ok(Self {
            http,
            endpoint,
            placeholder,
        })
    }
}

#[async_trait]
impl DecisionProvider for Clef {
    #[inline]
    fn kind(&self) -> &'static str {
        "clef"
    }

    async fn decide(&self, request: &DecisionRequest) -> Result<DecisionResponse, DecisionError> {
        let payload = wire::request_body(request, ClefModel::Clef);

        let body = serde_json::to_vec(&payload).map_err(|err| {
            let reason = err.to_string();

            DecisionError::Invalid(reason)
        })?;

        if body.len() > 24_000 {
            let reason = DecisionError::Invalid("request exceeds 24,000 bytes".into());

            return Err(reason);
        }

        let mut response = self
            .http
            .post(&self.endpoint)
            .bearer_auth(&self.placeholder)
            .header(header::CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .map_err(session::transport)?;

        let status = response.status();

        if !status.is_success() {
            let failure = DecisionError::from_status(status.as_u16(), "");

            return Err(failure);
        }

        let mut bytes = Vec::new();

        while let Some(chunk) = response.chunk().await.map_err(session::transport)? {
            if bytes.len().saturating_add(chunk.len()) > 1_048_576 {
                let reason = DecisionError::Parse("oversized Clef response".into());

                return Err(reason);
            }

            bytes.extend_from_slice(&chunk);
        }

        session::decode(&bytes)
    }
}

mod session {
    use super::{DecisionError, DecisionResponse, Result};
    use rhema_decision::Answer;
    use serde::Deserialize;
    use std::collections::BTreeMap;

    pub fn transport(error: reqwest::Error) -> DecisionError {
        if error.is_timeout() {
            return DecisionError::Timeout;
        }

        let reason = error.without_url().to_string();

        DecisionError::Transport(reason)
    }

    // Rhema's permissive envelope decoder defaults missing usage to zero and
    // collapses duplicate answers. Reject both before constructing its response.
    #[derive(Deserialize)]
    struct Envelope {
        success: bool,
        result: Payload,
    }

    #[derive(Deserialize)]
    struct Payload {
        model: String,
        #[serde(with = "serde_with::rust::maps_duplicate_key_is_error")]
        answers: BTreeMap<String, Answer>,
        usage: Usage,
    }

    #[derive(Deserialize)]
    struct Usage {
        input_tokens: u64,
        output_tokens: u64,
    }

    pub fn decode(bytes: &[u8]) -> Result<DecisionResponse, DecisionError> {
        let envelope: Envelope = serde_json::from_slice(bytes).map_err(|err| {
            let line = err.line();
            let column = err.column();
            let message = format!("invalid Clef response at {line}:{column}");

            DecisionError::Parse(message)
        })?;

        let result = envelope.result;

        if !envelope.success || result.model.trim().is_empty() {
            let reason = DecisionError::Parse("Clef did not confirm success".into());

            return Err(reason);
        }

        let mut response = DecisionResponse::new(result.model, result.answers);
        response.usage.input_tokens = result.usage.input_tokens;
        response.usage.output_tokens = result.usage.output_tokens;

        Ok(response)
    }
}

#[cfg(test)]
mod tests {
    use super::session;
    use proptest::{
        prop_assert, proptest,
        test_runner::{Config, FileFailurePersistence},
    };

    const ANSWER: &str =
        r#"{"type":"choice","choice":"compliant","confidence":1,"probabilities":{"compliant":1}}"#;

    proptest! {
        #![proptest_config(Config::with_failure_persistence(
            FileFailurePersistence::WithSource("proptest-regressions"),
        ))]

        #[test]
        fn duplicate_answers_never_replace_a_finding(name in "[a-z][a-z0-9-]{0,48}") {
            let first = ANSWER.replace("compliant", "violation");

            let envelope = |answers: &str| format!(
                r#"{{"success":true,"result":{{"model":"clef","answers":{{{answers}}},"usage":{{"input_tokens":1,"output_tokens":1}}}}}}"#
            );

            let one = format!(r#""{name}":{first}"#);
            let two = format!(r#"{one},"{name}":{ANSWER}"#);
            let valid = envelope(&one);
            let duplicate = envelope(&two);

            let single_answer = session::decode(valid.as_bytes());
            prop_assert!(single_answer.is_ok());
            let duplicate_answer = session::decode(duplicate.as_bytes());
            prop_assert!(duplicate_answer.is_err());
        }
    }
}
