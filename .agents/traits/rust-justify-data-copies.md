---
name: rust-justify-data-copies
subject: >-
  Rust code copying data or collecting intermediates on a repeated path.
requirement: >-
  Avoid cloning or materializing a collection when borrowing, moving, streaming
  or reusing storage would provide the same result without complicating
  ownership. Look for a copy repeated per element or request.
applicability: >-
  Keep copies needed for independent ownership, snapshots, ordering or
  lifetimes. A collection used for repeated access is not automatically
  redundant.
purpose: >-
  Keep work and memory traffic proportional to the data the operation actually
  needs.
---
