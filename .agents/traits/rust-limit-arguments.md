---
name: rust-limit-arguments
subject: >-
  Rust functions, constructors and methods with signatures the project
  controls.
requirement: >-
  Refactor any function with more than four parameters, counting a receiver
  such as `&self` as one. Group inputs that form a domain concept, separate
  responsibilities or introduce a staged interface. Do not hide unrelated
  inputs in a positional tuple.
applicability: >-
  An externally required signature is not a design choice of its
  implementation. Count parameters, not generic arguments or bindings in a
  destructured parameter.
purpose: >-
  Keep each operation small enough to understand from a call.
---
