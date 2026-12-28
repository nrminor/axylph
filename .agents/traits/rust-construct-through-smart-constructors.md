---
name: rust-construct-through-smart-constructors
subject: >-
  Project-owned Rust structs with more than one field, including tuple structs.
requirement: >-
  Provide a smart constructor that establishes the type's invariants.
  Direct construction with `Self { ... }`, `Self(...)` or the type name is
  correct inside that type's constructor and only there. Return `Result` when
  validation can fail; otherwise use an infallible constructor. Keep fields
  inaccessible to external literal construction. Route all other creation,
  including builders and test fixtures, through a constructor.
applicability: >-
  Judge a constructor by its role, not its name. `new`, `parse` and
  `from_session` can all be constructors. Wrapping the value in `Ok` or
  `Some` does not make the construction a bypass. Check for creation outside
  that boundary, including struct updates, tuple construction, derived
  defaults and deserialization that skip required checks. Matching or
  destructuring an existing value is not construction.
purpose: >-
  Establish the invariants once and preserve them for all callers.
---
Inside `Client::from_session() -> Result<Self>`, after checking the session
and building the client, this is correct:

```rust
Ok(Self {
    http,
    endpoint,
    placeholder,
})
```

A fixture that builds `Client { http, endpoint, placeholder }` directly
instead of going through a constructor bypasses those checks.

`Ok(Self(rules))` for `struct Catalog(Rules);` is outside this rule:
the struct has only one field.
