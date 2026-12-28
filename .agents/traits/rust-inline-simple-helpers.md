---
name: rust-inline-simple-helpers
subject: >-
  Small Rust helper functions with straight-line control flow.
requirement: >-
  Mark simple helpers without branchy control flow with `#[inline]`. Do not
  force inlining with `#[inline(always)]`.
applicability: >-
  Applies to small forwarding functions, accessors and similarly simple
  helpers, not declarations without bodies, entry points or substantial
  algorithms.
purpose: >-
  Signal that the helper is a small candidate for inlining without overriding
  the compiler's decision.
---
