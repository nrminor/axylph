---
name: rust-demonstrate-public-api
subject: >-
  Every externally reachable Rust symbol, including modules, types, functions,
  methods, trait items, variants, public fields, constants and exported macros.
requirement: >-
  Include at least one Rust doctest in each symbol's own documentation that
  shows a caller using that symbol and must compile successfully under
  `cargo test --doc`. Prefer runnable examples. Use `no_run` for examples
  that should compile without executing. An ignored block, a `compile_fail`
  test, pseudocode or an example only in another item's docs does not count.
applicability: >-
  Judge visibility through the public API, including re-exports, not just the
  spelling `pub`. Check the example's presence and relevance here; rustdoc
  checks compilation. Do not infer missing docs from an excerpt that starts
  partway through an item or its documentation.
purpose: >-
  Show how to use each part of the API and catch examples that stop compiling
  when the API changes.
---
For `greeting::greet`, the example calls the public function and checks its result:

```rust
/// Greet a named recipient.
///
/// ```
/// use greeting::greet;
///
/// let greeting = greet("Ada");
/// assert_eq!(greeting.as_deref(), Some("Hello, Ada!"));
/// ```
```
