---
name: rust-borrow-at-boundaries
subject: >-
  Rust parameters and receivers whose types the implementation can choose.
requirement: >-
  Borrow read-only inputs. Prefer `&str` to `&String` and `&[T]` to `&Vec<T>`
  when the operation only needs the view. For a violation, identify the
  parameter, a concrete borrowed type and why that type supports every use
  without adding a clone or changing ownership semantics.
applicability: >-
  Taking ownership is appropriate when consuming, storing or transferring
  a value or enforcing a state transition. Moving a non-`Copy` field out
  of `self` consumes the receiver. Required signatures and small `Copy`
  values passed by value are fine. A local copy of borrowed data does not
  make the parameter owned.
purpose: >-
  Let callers retain their data without cloning it for the callee.
---
`fn length(name: String) -> usize { name.len() }` needs only `name: &str`.
In `fn finish(self) -> Vec<String> { self.names }`, the caller receives
the original vector. Changing `self` to `&self` would prevent that move.
