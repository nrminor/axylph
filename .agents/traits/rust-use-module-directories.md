---
name: rust-use-module-directories
subject: >-
  Rust modules defined in their own source files.
requirement: >-
  Prefer `parse.rs` for a single-file module, even if it contains inline
  modules. When a child needs a separate file, use `parse/mod.rs` with
  children such as `parse/header.rs`. Never put `parse.rs` alongside `parse/`.
applicability: >-
  Crate roots such as `lib.rs`, `main.rs`, build scripts, integration test
  targets, examples and benchmarks are not child modules. Keep integration
  test helpers nested (e.g. `tests/support/mod.rs`) to avoid creating test
  targets. A partial excerpt cannot establish that a module has no child files.
purpose: >-
  Keep single-file modules easy to find and group related files together.
---
