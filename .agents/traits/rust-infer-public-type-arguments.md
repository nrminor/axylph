---
name: rust-infer-public-type-arguments
subject: >-
  Generic public Rust functions, constructors and methods.
requirement: >-
  Design ordinary calls so inference from the receiver, arguments or expected
  result suffices. Rework otherwise unconstrained parameters so callers almost
  never need a turbofish.
applicability: >-
  An explicit choice can be justified when selecting a type or const value is
  itself the operation and no natural input or result communicates it.
purpose: >-
  Let callers use a public operation without memorizing its generic parameter
  order.
---
