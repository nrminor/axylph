---
name: rust-prefer-type-annotations
subject: >-
  Rust calls with explicit generic arguments in expression position.
requirement: >-
  Use a type annotation on a binding or other expected type instead of a
  turbofish whenever it can express the same choice. Omit the explicit type
  altogether when inference already suffices.
applicability: >-
  Keep explicit generic arguments when a result annotation cannot select the
  intended implementation, input type or const parameter.
purpose: >-
  Put the type next to the value it describes rather than inside a call chain.
---
