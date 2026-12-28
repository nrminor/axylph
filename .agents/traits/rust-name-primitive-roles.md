---
name: rust-name-primitive-roles
subject: >-
  Rust fields, tuple components and parameters with several booleans, strings
  or other broad types.
requirement: >-
  Name the roles with descriptive type aliases rather than repeating bare
  primitive types. Where mixing them up would violate a domain rule, use
  distinct newtypes or an enum instead. An alias documents a role but does not
  make values incompatible.
applicability: >-
  Homogeneous elements serving the same role and signatures fixed by an
  external interface do not need artificial distinctions.
purpose: >-
  Make each position understandable and prevent consequential mix-ups.
---
