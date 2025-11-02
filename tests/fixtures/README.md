# Fixture Guidelines

This directory contains deterministic JSON responses that mirror the real APIs
used by the bot. They are intentionally lightweight so offline tests can
exercise the same parsing code paths without hitting external services.

## Updating fixtures

1. Capture a real response once (e.g. with `curl` or from `bot.log`).
2. Remove volatile fields (timestamps, signatures) and keep only what the code
   needs to parse.
3. Drop large arrays or unrelated pools to keep files fast to load.
4. Save the result under `tests/fixtures/<area>/`. Use snake_case names and keep
   separate files per endpoint.
5. Update the tests that rely on the fixture and run `cargo test` to ensure the
   new payload is still parsed correctly.

The helpers in `tests/fixtures/mod.rs` provide `load_fixture()` and
`load_json_fixture()` utilities so tests stay concise.
