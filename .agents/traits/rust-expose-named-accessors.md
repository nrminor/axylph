---
name: rust-expose-named-accessors
subject: >-
  Public Rust interfaces exposing a tuple struct or newtype.
requirement: >-
  Keep positional fields private and expose named accessors or conversions. Do
  not require downstream callers or examples to use `.0`, `.1` or positional
  destructuring to get the underlying data.
applicability: >-
  The type's own implementation may access its storage. Ordinary tuples are not
  tuple structs.
purpose: >-
  Describe the meaning of each value and allow the representation to evolve.
---
