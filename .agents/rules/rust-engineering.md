# Rust Engineering Rules

## Scope

Apply these rules when writing or reviewing code in `multi-storage-client-rust/`
or `multi-storage-client/rust/`.

## Responsibilities and types

- Give each module or type a clear responsibility. For example, `ObjectPath`
  validates paths, `MetadataProvider` resolves logical metadata and mappings,
  and the storage backend transfers bytes.
- Validate input when it enters the system. Use private fields and validated
  constructors when unrestricted mutation could break an invariant.
- Use newtypes when values with the same underlying representation have
  different meanings. Use enums for a fixed set of states, such as `Exists`,
  `Deleted`, and `Untracked`.

## Composition and interfaces

- Use concrete types for local behavior. Introduce a trait at a boundary where
  callers need interchangeable implementations. Use trait objects when the
  implementation is selected at runtime, as with a provider chosen through YAML.
- Keep trait methods tied to caller needs. Before adding a method, identify
  its caller and define what each implementation must guarantee.
- Compose types and reuse existing helpers. Introduce another layer when it
  owns a distinct responsibility or enforces an invariant.

## Contracts and errors

- Use Rustdoc to describe what callers can rely on. For storage interfaces,
  cover relevant details such as missing objects, ordering, range boundaries,
  and when staged changes become visible.
- Return `Result` for recoverable failures. Preserve distinctions callers
  need to act on, such as a missing object, denied access, or a failed
  precondition.
- Test interchangeable implementations against the same observable contract
  where practical. Add regression coverage for behavior the existing tests
  do not exercise.

## Verification

Use the crate's existing `rustfmt`, Clippy, and test workflow. Select the
feature configurations, backends, or Python binding tests affected by the change.

## References

- [Rust API Guidelines](https://rust-lang.github.io/api-guidelines/)
- [The Rust Programming Language — Object-Oriented Programming](https://doc.rust-lang.org/book/ch18-00-oop.html)
