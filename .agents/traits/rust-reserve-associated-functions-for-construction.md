---
name: rust-reserve-associated-functions-for-construction
subject: >-
  Receiverless Rust functions in inherent impl blocks and types used only
  as function namespaces.
requirement: >-
  Reserve receiverless inherent functions for constructors and named
  construction entry points such as a builder. Give instance behavior a
  receiver. Namespace free functions with modules, never with a struct or
  enum. Use `report::render(&report)`, not `ReportUtils::render(&report)`.
applicability: >-
  A module-qualified type such as `report::Report` is fine. Trait
  implementations may require receiverless functions. Associated constants
  and methods with a receiver are not static functions.
purpose: >-
  Give free functions a predictable home and keep a type's construction
  choices discoverable.
---
