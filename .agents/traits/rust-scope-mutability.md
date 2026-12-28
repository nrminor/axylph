---
name: rust-scope-mutability
subject: >-
  Mutable Rust bindings, parameters and references.
requirement: >-
  Remove mutability that is not used. When only initialization needs mutation,
  confine it to a short block or helper and expose the completed value through
  an immutable binding.
applicability: >-
  Keep mutation where it expresses ongoing state changes or avoids unnecessary
  copying. Do not replace straightforward local mutation with interior
  mutability.
purpose: >-
  Make it clear where a value can still change.
---
