---
name: rust-preserve-error-context
subject: >-
  Rust code translating or propagating a failure.
requirement: >-
  Preserve the underlying cause and the distinctions callers need to choose a
  recovery action. Add the operation or resource when the cause alone would be
  ambiguous. Do not collapse distinct actionable errors into a string, a
  boolean or an absent value.
applicability: >-
  An expected absence is not a failure. Do not attach credentials or sensitive
  payloads to errors.
purpose: >-
  Make failures diagnosable without forcing callers to parse prose.
---
