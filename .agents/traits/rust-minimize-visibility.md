---
name: rust-minimize-visibility
subject: >-
  Rust items, fields, modules and re-exports.
requirement: >-
  Give each symbol the narrowest effective visibility its callers need. Keep
  helpers, representation details and implementation modules internal unless
  they are part of an intentional external contract.
applicability: >-
  Consider the enclosing module path and re-exports. A `pub` helper inside a
  private module need not be externally reachable. Do not infer that a library
  export is unused merely because its callers are outside the crate.
purpose: >-
  Leave room to change internals without breaking downstream callers.
---
