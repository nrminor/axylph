---
name: rust-make-construction-discoverable
subject: >-
  Rust code constructing a value through successive intermediate bindings.
requirement: >-
  Replace a sequence in which each temporary exists only to feed the next
  construction step when a builder, fluent method or named constructor would
  make the steps easier to discover and read in order. Prefer a direct
  constructor when it already expresses the complete operation.
applicability: >-
  Keep intermediate values that explain distinct computations, are reused, or
  mark a meaningful validation or ownership boundary. A sequence of independent
  operations is not a builder candidate.
purpose: >-
  Expose available construction steps without making readers chase temporary
  names.
---
