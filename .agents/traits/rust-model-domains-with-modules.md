---
name: rust-model-domains-with-modules
subject: >-
  Rust modules mixing distinct domain responsibilities or exposing the
  implementation details of another domain.
requirement: >-
  Organize modules around domain concepts. Keep the types, operations and
  invariants that change together behind a small interface. Split unrelated
  responsibilities into named modules rather than collecting them in one
  file or scattering them into generic buckets by item kind.
applicability: >-
  Revisit cohesion as a file approaches 800 to 1,000 lines. Length alone is
  not a violation. Identify an actual domain split rather than inferring one
  from a line number or a partial excerpt.
purpose: >-
  Let a reader find the code responsible for a domain decision and change it
  without tracing unrelated implementation details.
---
