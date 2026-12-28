---
name: rust-merge-adjacent-imports
subject: >-
  Adjacent Rust `use` declarations from the same crate in one scope.
requirement: >-
  Merge each run of adjacent imports from the same crate into one `use`
  declaration. Group shared path prefixes with nested braces, retaining
  aliases and using `self` when importing both a module and its members.
applicability: >-
  Apply this to private imports and re-exports. Preserve visibility, attributes
  and conditional compilation: keep declarations separate when a single
  declaration would change their meaning.
purpose: >-
  Make the dependencies on a crate visible together and avoid repeated paths.
---
Instead of:

```rust
use std::fs;
use std::path::Path;
use std::path::PathBuf;
```

Write:

```rust
use std::{
    fs,
    path::{Path, PathBuf},
};
```
