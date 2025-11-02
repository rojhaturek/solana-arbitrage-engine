## Contribution Guidelines

- `unsafe` is not allowed. Avoid panics—do not introduce raw `unwrap!/expect!`.
- Keep pull requests small and focused (<150 LOC where possible).
- Mandatory checks: `cargo fmt`, `cargo clippy -D warnings`, `cargo test`.
- Logs must never include secrets (keys, tokens, endpoints).
- Tests should remain deterministic and reproducible.

