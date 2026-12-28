---
name: rust-limit-nested-calls
subject: >-
  Rust functions, methods, constructors, function-like macros and inline
  callbacks.
requirement: >-
  Limit nesting through argument positions to an outer call with at most
  one simple inner call per argument. Count function-like macros as calls,
  whether outer or inner, with `()`, `[]` or `{}`. Bind deeper computations
  and multi-call chains used as arguments to descriptive locals first,
  even inside `Ok`, `Some` or an assertion. Allow one inline callback
  level; name an inner callback instead of nesting it.
applicability: >-
  For a violation, identify the specific outer call and the argument that
  exceeds the limit, or the callback that encloses another callback. Follow
  source expressions, not macro expansions, patterns or the number of dots
  or parentheses. Sibling arguments are independent. Top-level receiver
  chains are fine. Borrowing, `?` and `.await` do not add a call level.
purpose: >-
  Let readers follow execution order without unpacking a stack of calls.
---
Allowed: `Ok(parse(input)?)`, `map(|x| normalize(x))`, `pair(left(), right())`,
`ensure!(valid(item))`, `Some(format!("{name}"))` and `Ok(Self(rules))`.
In `Ok(Self { http, endpoint, placeholder })`, the field shorthand adds no calls.

Bind first: `outer(middle(inner(x)))`, `Ok(paths.iter().collect())`,
`vec![normalize(read())]` and `Some(format!("{}", read()))`.

Instead of `ensure!(items.iter().all(valid))`:

```rust
let all_valid = items.iter().all(valid);
ensure!(all_valid);
```

Instead of `Ok(Path::new(path.trim_end_matches('\n')).canonicalize()?)`:

```rust
let root = path.trim_end_matches('\n');
let canonical_root = Path::new(root).canonicalize()?;

Ok(canonical_root)
```

Keep the pipeline intact, but outside the result constructor:

```rust
let eligible_paths = names
    .split_terminator('\0')
    .filter(|name| paths::eligible(name))
    .map(str::to_owned)
    .collect();

Ok(eligible_paths)
```
