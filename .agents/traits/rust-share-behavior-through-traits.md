---
name: rust-share-behavior-through-traits
subject: >-
  Rust types independently implementing the same inherent method interface.
requirement: >-
  Express a shared behavioral contract as a Rust trait instead of duplicating
  its interface in multiple inherent impls. Use an existing appropriate trait
  when one fits.
applicability: >-
  Require evidence of the same meaning, not just a matching method name or
  return type. A trait does not require dynamic dispatch.
purpose: >-
  Give callers one contract for interchangeable implementations.
---
