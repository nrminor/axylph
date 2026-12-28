---
name: rust-qualify-private-helpers
subject: >-
  Module-internal Rust helper functions defined outside an impl.
requirement: >-
  Place private free helpers in a private child module named for their job, or
  `utils` if no narrower name fits. Call them through that module, as in
  `parse::header(input)`, rather than importing the function into the parent
  namespace.
applicability: >-
  Applies to support functions called by the enclosing module, not its primary
  interface, test entry points or functions nested inside another function.
purpose: >-
  Keep implementation names out of the enclosing namespace and make their
  origin visible.
---
