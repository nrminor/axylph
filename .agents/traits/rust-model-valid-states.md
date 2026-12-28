---
name: rust-model-valid-states
subject: >-
  Rust structs representing phases, modes or a limited set of valid field
  combinations, especially constructors that check which fields may coexist.
requirement: >-
  Use an enum with case-specific payloads when a tag, flags or optional fields
  encode mutually exclusive states. Put required data on the variant that
  needs it and omit data that cannot exist in that state. Keep common fields
  outside the enum. Check allowed transitions separately rather than making
  callers validate field combinations at runtime.
applicability: >-
  Keep independent options when all combinations are valid. A smart constructor
  is appropriate for a value constraint such as start <= end, not as a
  substitute for modeling a finite set of distinct shapes.
purpose: >-
  Make impossible states unrepresentable and give each match arm the data it
  can safely use.
---
Instead of a phase plus optional worker, output and error fields:

```rust
enum Job {
    Queued,
    Running { worker: WorkerId },
    Succeeded { output: Artifact },
    Failed { error: JobError },
}
```
