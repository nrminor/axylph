# Agent guidance

## Repository conventions

Keep rules in code, configuration, and tests; put the fix in the diagnostic. Propose a new rule or strengthen an existing rule when a recurring mistake can be detected reliably. Show a real example, and test both the mistake and the legitimate alternative. Check for equivalent compiler and Clippy rules before adding a local implementation.

Discuss and obtain explicit maintainer approval **before** adding any exception or weakening or removing a rule. This includes inline suppressions, allowlists, narrower scopes, new ignores, severity changes, and replacement with a weaker check. A comment records an approved exception; it does not grant approval. For a removal, identify what will no longer be enforced or show that the replacement preserves the behavior. Until approved, keep enforcement in place and report the finding.

Keep planning local. Create documents and file issues only when explicitly requested. Planning approval does not authorize implementation or live model calls.

Use jj for version control, preserve `main` and published history, and prepare individually verified review units. Create or move feature bookmarks only on request. The maintainer handles pushes and fetches unless explicitly delegated. PR creation, merging, tagging, publication, and direct-main changes need approval. Prefer GitHub merge commits to preserve the original jj commits.

## Verification

Run `mise run check` for verification. `mise run check:traits-rust` builds and tests the isolated Rust reviewer. After building, use `mise run review:traits -- --dry-run` to preview the file selection and cost without sending source. For a large stack, preview smaller ranges with `--dry-run --base BASE_SHA --commit TIP_SHA`; use full Git commit IDs.

Get explicit permission before live `mise run review:traits`: it sends selected source to the configured decision provider. If the session is missing or stopped, ask the maintainer to start `mise run traits:proxy` in a trusted checkout and set `TRAITS_PROXY_SESSION` locally. Never fall back to direct Keychain access.

Review Rust under `crates/` and the reviewer's own source and tests against `.agents/traits/rust-*.md`. Inspect each reported excerpt against the actual rule. Preserve the trusted base checkout and pinned PR blobs in CI.

Keep multi-command Bash tasks under `.mise/tasks/`. Use `mise run fmt` to format them alongside project files.

Require deterministic checks, not the separate `traits-review` status. Reviewer exit `1` means violations or inconclusive assessments: inspect the cited source and fix confirmed problems. Exit `2` means the review did not complete. Neither is a clean review.

## Rust

Prefer compiler and Clippy diagnostics over duplicating a mechanical rule in a prompt. Inherit workspace lints in each crate with `[lints]` and `workspace = true`. Diagnose exported signatures too, but get approval before breaking a public API. The four-parameter limit counts `self`; the three-level limit counts control flow, not enclosing modules, impls or function bodies.

Use `name.rs` for a single-file module. Move it to `name/mod.rs` when its first child needs a separate file. Inline modules don't count. Keep integration test helpers in subdirectories such as `tests/support/mod.rs` so Cargo doesn't discover them as test binaries.

Group domain types with the operations that enforce their invariants. Around 800–1,000 lines, look for distinct responsibilities rather than splitting by line count. Use modules, never structs or enums, to namespace free functions. A real domain type such as `report::Report` can have constructors and instance methods.

Prefer `core` when it supplies the same API. When logic needs no allocation, ask what still ties it to `std`. Keep portable logic separate from I/O. Consider a `#![no_std]` crate when a target, consumer or dependency constraint warrants one. The attribute applies to a crate, not a module; a `no_std` crate can still allocate through `alloc`.

Axylph permits descriptive `expect` in tests. Prefer propagating setup errors and keep assertions specific. The only local unsafe boundary is the watcher’s descriptor-relative file open; keep both safety arguments at the calls.

Use property tests for invariants that hold across a range of inputs, alongside focused examples for boundaries and errors. Preserve useful regression seeds. A property should check a relationship observable by callers, not reproduce the implementation.

## Planning and issue tracking

When the maintainer asks for Wayfinder planning or ticket filing, look for the Wayfinder skill in your local agent environment first. Use the local copy if available; otherwise read the [upstream Wayfinder skill on GitHub](https://github.com/mattpocock/skills/blob/main/skills/engineering/wayfinder/SKILL.md) for the planning method and map format. Follow the conventions below to record that work in this repository. Planning approval does not authorize implementation or live model calls.

### File a map or ticket

1. Confirm the destination repository and check for an existing map or ticket. Use one map issue per effort, labeled `wayfinder:map`. Index resolved decisions in the map by title and link; keep the details in their tickets.
2. For agent submissions, prefix the title with `[Agent-submitted]`, put the note below at the start of the body, and apply `wayfinder:origin:agent` even when posting through a maintainer's account. Absence of the label is not proof of human authorship.
3. Attach each ticket to the map as a **native GitHub sub-issue**. Give it one decision or investigation under `## Question`. Use `wayfinder:research`, `wayfinder:task`, or `wayfinder:grilling` as appropriate; a ticket with no type label is a discussion with the maintainer. Use native GitHub issue dependencies for tracked blockers, and record external prerequisites in the ticket.
4. Check that the needed labels exist before filing. GitHub templates do not copy labels. Ask before creating missing labels; do not silently invent a substitute.
5. After filing, verify the label and native relationships and return the issue title and link.

Use this opening callout for an agent-submitted ticket. Replace “ticket” with “map” for a map.

```markdown
> [!NOTE]
> An AI agent submitted this GitHub issue to store a Wayfinder ticket. [Wayfinder](https://github.com/mattpocock/skills/blob/main/skills/engineering/wayfinder/SKILL.md) uses one map issue and native GitHub sub-issues for its tickets. Assignees show who has claimed a ticket, and native issue dependencies show what blocks it.
```

### Work the map

The frontier is the map's open, unassigned child issues with no open blockers and without the `wayfinder:deferred` label. Assign a ticket before starting work; the assignee is the claim. Resume deferred tickets only after an explicit decision. Refer to maps and tickets by their linked titles, not bare issue numbers. Keep private notes and archives out of the issue tracker.
