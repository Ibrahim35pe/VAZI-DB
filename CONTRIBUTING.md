# Contributing to Vazi DB

Thanks for helping build Vazi. This project has a few rules that are
not negotiable, because they are the product's identity.

## Ground rules

- **No other database underneath.** Storage, WAL, indexes, MVCC and
  SQL are Vazi's own Rust code. Never embed SQLite/Postgres/etc. as
  the engine.
- **External crates are crypto/TLS only** (Argon2id,
  ChaCha20-Poly1305, rustls and their transitive deps — see
  [SECURITY.md](SECURITY.md) and `SBOM.spdx.json`). Any new dependency
  needs an explicit design decision, not a drive-by `Cargo.toml` edit.
  Never hand-roll cryptography.
- **Honesty rules.** A feature is "done" only when implemented and
  tested on the real path. Stubs, unbuilt code and untested SDKs are
  labelled in [docs/FEATURE_STATUS.md](docs/FEATURE_STATUS.md) and in
  the file itself. Never claim an SDK works for a language whose
  toolchain has not built and tested it; CI status is reported exactly
  as observed.
- **Schema identity is sacred.** `TableId`/`FieldId`/
  `CanonicalPropertyId` are never reused; renames never rewrite data;
  lossy transforms need an explicit recorded policy; no silent
  rounding, overwriting or downgrading anywhere.
- **Additions preserve the existing project.** Back up before
  destructive or large steps; keep git history from day one; existing
  tests must keep passing.

## Development setup

```bash
cargo build --release          # engine, server, CLI
./dist/vazi demo               # two-version demo, if dist/ is present
cargo run -p vazi-cli -- demo  # same, from source
```

Platform notes (Linux/Windows/macOS/Termux) are in
[INSTALL.md](INSTALL.md). Architecture orientation:
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md); terms:
[docs/GLOSSARY.md](docs/GLOSSARY.md).

## Before submitting

```bash
cargo test --workspace
cargo clippy --workspace --all-targets
cargo fmt --check
sdk/conformance/run.sh
node --test developer-portal/tests/*.test.mjs studio/tests/*.test.mjs
```

- New behaviour needs tests on the real path (engine tests, and SDK/
  integration tests where the surface is client-facing). Fuzz harnesses
  live in `fuzz/`; crash/fault-injection tests must keep passing.
- Documentation is part of the change: update the relevant guide in
  `docs/`, the README status tables if status changed, and
  `CHANGELOG.md`. Arabic summaries accompany user-facing guides where
  the existing docs are bilingual.
- Commit messages: short imperative summary; mention the phase/area
  (e.g. `docs: …`, `sql: …`, `evolution: …`).

## Reporting bugs and vulnerabilities

Bugs: include reproduction steps and `vazi diagnostics <data-dir>`
output (it contains no secrets). Vulnerabilities: privately to the
project owner, not as a public issue — see [SECURITY.md](SECURITY.md).

## Licence

Apache-2.0 (see [LICENSE](LICENSE)). Contributions are under the same
licence.
