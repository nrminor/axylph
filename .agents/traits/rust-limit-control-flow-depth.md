---
name: rust-limit-control-flow-depth
subject: >-
  Nested decisions and loops in Rust function and closure bodies.
requirement: >-
  Use at most three nested levels of control flow. Count each enclosing
  conditional, match or loop once. A match arm is part of its match and an
  else-if continues the same level. Invert conditions, use a guard return or
  let-else, or extract a named helper before a fourth level.
applicability: >-
  Start at zero inside the function. Do not count modules, impls, function
  bodies or plain scoping blocks. A let-else does not nest its successful
  continuation.
purpose: >-
  Keep the path through a computation visible without tracking several
  enclosing conditions.
---
