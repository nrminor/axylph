---
name: rust-match-related-cases
subject: >-
  Rust conditionals that inspect a value or variants and then test the bound
  data.
requirement: >-
  Prefer a match expression with patterns and guards when the alternatives
  describe cases of the same value. Put conditions on the relevant arm rather
  than scattering tests across nested or unrelated if expressions. Use a direct
  pattern when a guard would be redundant.
applicability: >-
  Do not match on a bare boolean just to replace an if. Keep simple guard
  returns, let-else and independent checks when they make the successful path
  clearer.
purpose: >-
  Keep each case, its conditions and its result together.
---
