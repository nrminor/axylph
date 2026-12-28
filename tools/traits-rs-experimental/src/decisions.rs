use crate::{BatchLimits, catalog::Rule};
use anyhow::{Context, Result, ensure};
use rhema_decision::{Answer, DecisionProvider, DecisionRequest, DecisionResponse, Question};
use serde_json::{Value, json};
use std::sync::Arc;

const LINES: usize = 200;

// Each excerpt and each question are held once. Only in-flight requests need owned copies.
pub struct Batch {
    location: Arc<str>,
    state: Arc<Value>,
    rules: Vec<Arc<Rule>>,
    bytes: usize,
}

impl Batch {
    fn new(location: &Arc<str>, state: &Arc<Value>) -> Result<Self> {
        let empty = DecisionRequest::new(Value::clone(state));
        let bytes = serde_json::to_vec(&empty)?.len();

        let batch = Self {
            location: Arc::clone(location),
            state: Arc::clone(state),
            rules: Vec::new(),
            bytes,
        };

        Ok(batch)
    }

    #[inline]
    pub const fn bytes(&self) -> usize {
        self.bytes
    }

    #[inline]
    pub const fn count(&self) -> usize {
        self.rules.len()
    }

    fn try_add(&mut self, rule: &Arc<Rule>, limits: BatchLimits) -> bool {
        let comma = usize::from(!self.rules.is_empty());

        let bytes = self
            .bytes
            .saturating_add(comma)
            .saturating_add(rule.bytes());

        if bytes > limits.bytes || self.count() >= usize::from(limits.questions) {
            return false;
        }

        self.bytes = bytes;
        self.rules.push(Arc::clone(rule));

        true
    }

    pub async fn assess(self, provider: &dyn DecisionProvider) -> Result<Vec<String>> {
        let mut request = DecisionRequest::new(Value::clone(&self.state));

        for rule in &self.rules {
            let question = rule.question().clone();
            request = request.with_question(rule.name(), question);
        }

        let response = provider
            .decide(&request)
            .await
            .with_context(|| format!("request failed at {}", self.location))?;

        validation::findings(&request, response, &self.location)
            .with_context(|| format!("invalid assessment at {}", self.location))
    }
}

pub fn plan(
    path: &str,
    text: &str,
    active: &[&Arc<Rule>],
    limits: BatchLimits,
) -> Result<Vec<Batch>> {
    let mut batches = Vec::new();
    let lines: Vec<_> = text.split('\n').collect();

    for (index, chunk) in lines.chunks(LINES).enumerate() {
        let start = index.saturating_mul(LINES).saturating_add(1);
        let last_offset = chunk.len().saturating_sub(1);
        let end = start.saturating_add(last_offset);
        let location: Arc<str> = format!("{path:?}: lines {start}–{end}").into();

        let state = json!({
            "source": {
                "text": chunk.join("\n"),
                "location": { "_tag": "File", "path": path, "startLine": start },
            }
        });

        let state = Arc::new(state);
        let mut batch = Batch::new(&location, &state)?;

        for rule in active {
            if batch.try_add(rule, limits) {
                continue;
            }

            ensure!(
                batch.count() != 0,
                "{location}: {} exceeds the request budget",
                rule.name()
            );
            batches.push(batch);
            batch = Batch::new(&location, &state)?;
            ensure!(
                batch.try_add(rule, limits),
                "{location}: {} exceeds the request budget",
                rule.name()
            );
        }

        batches.push(batch);
    }

    Ok(batches)
}

mod validation {
    use super::{Answer, Context, DecisionRequest, DecisionResponse, Question, Result, ensure};

    pub fn findings(
        request: &DecisionRequest,
        response: DecisionResponse,
        location: &str,
    ) -> Result<Vec<String>> {
        let complete = response.answers.keys().eq(request.questions.keys());
        ensure!(complete, "expected exactly one answer per trait");
        let mut findings = Vec::new();

        for (name, answer) in response.answers {
            let question = request.questions.get(&name).context("unexpected trait")?;
            let label = choice(question, &answer).with_context(|| format!("checking {name}"))?;

            if matches!(label, "violation" | "inconclusive") {
                findings.push(format!("{location}: {label}: {name}"));
            }
        }

        Ok(findings)
    }

    fn choice<'a>(question: &Question, answer: &'a Answer) -> Result<&'a str> {
        let (
            Question::Choice { criteria, .. },
            Answer::Choice {
                choice,
                confidence,
                probabilities,
            },
        ) = (question, answer)
        else {
            anyhow::bail!("expected an answered choice question");
        };

        ensure!(criteria.contains_key(choice), "unknown verdict");
        let complete = criteria.keys().eq(probabilities.keys());
        ensure!(complete, "incomplete distribution");
        ensure!((0.0..=1.0).contains(confidence), "invalid confidence");
        let in_range = probabilities.values().all(|p| (0.0..=1.0).contains(p));
        ensure!(in_range, "invalid probability");
        // Four probabilities rounded to four places, plus Effect's sum tolerance.
        let total: f64 = probabilities.values().sum();
        ensure!((total - 1.0).abs() <= 0.000_201, "invalid probability sum");

        Ok(choice)
    }
}
