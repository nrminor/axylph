---
name: rust-require-readable-spacing
subject: >-
  Adjacent Rust items and statements in the same scope.
requirement: >-
  Separate module items with a blank line, keeping consecutive imports
  together. Inside a block, put a blank line on both sides of a multiline
  `let` and of standalone `if`, `match`, loop and block statements. Leave a
  blank line before an explicit `return` or the block's final value expression
  when it follows other statements. Keep comments and attributes with the
  code they describe.
applicability: >-
  Only require space between siblings. Do not pad the inside of braces,
  split a method chain or separate an `else` from its `if`. Related short
  bindings can stay together. Assess only boundaries visible in the excerpt.
purpose: >-
  Make the stages of a computation and its result easy to find at a glance.
---
```rust
let root = repository.root();
let names = changed_files(root)?;

let eligible_paths = names
    .iter()
    .filter(|path| paths::eligible(path))
    .collect();

Ok(eligible_paths)
```
