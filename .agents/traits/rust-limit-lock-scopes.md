---
name: rust-limit-lock-scopes
subject: >-
  Rust code holding a lock guard.
requirement: >-
  Limit the guard lifetime to the work that requires shared state. Release it
  before unrelated I/O, callbacks or suspension. Use a short block to extract
  the needed data when feasible.
applicability: >-
  Keep the lock if releasing it would violate an invariant. Use a guard
  appropriate for the suspension behavior when the operation must span an
  await.
purpose: >-
  Avoid contention and reentrant deadlocks without breaking atomicity.
---
