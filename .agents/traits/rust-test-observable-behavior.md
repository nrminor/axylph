---
name: rust-test-observable-behavior
subject: >-
  Rust example tests, doctests and property tests.
requirement: >-
  Assert behavior through the interface a caller uses. Check observable
  results, failures or state changes rather than private call order, fixture
  contents or a reimplementation of the code under test. Exercise meaningful
  rejection cases as well as successful ones.
applicability: >-
  For a property, assert a relationship across generated inputs that can fail
  if the implementation is wrong. A regression example may target a single
  case.
purpose: >-
  Keep tests sensitive to broken behavior and insensitive to internal
  refactors.
---
