# Contributing to Vazi DB

- Rust workspace, **zero external crates** — new dependencies need an
  explicit design decision, not a drive-by `Cargo.toml` edit.
- No SQLite/Postgres (or any other DB) underneath: storage, WAL,
  indexes, MVCC and SQL are VAZI's own code.
- Honesty rules: a feature is "done" only when implemented and tested
  on the real path; stubs/unbuilt code are labelled in
  `docs/FEATURE_STATUS.md` and in the file itself. Never claim an SDK
  works for a language whose toolchain has not built and tested it.
- Backups before destructive/large steps; git history from day one.
- Run before submitting:
  `cargo test --workspace`, `cargo clippy --workspace --all-targets`,
  `cargo fmt --check`, `sdk/conformance/run.sh`,
  `node --test developer-portal/tests/*.test.mjs studio/tests/*.test.mjs`.
- Licence: Apache-2.0 (see LICENSE). Contributions are under the same licence.
