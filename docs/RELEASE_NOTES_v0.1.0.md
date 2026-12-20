# Vazi DB v0.1.0 — release notes (2026-12-19)

First release. **NOT PUBLISHED** to crates.io/npm/PyPI/Docker Hub or
any registry; distributed as this source tree + `dist/` binaries in
`vazi-db-v0.1.0.zip` (verify `dist/SHA256SUMS`).

Independent native Rust database: own page storage/WAL/B+Tree/MVCC/SQL,
zero external crates, no SQLite/Postgres underneath. Self-evolving
versioned schema with stable FieldIDs: old and new clients serve
simultaneously against pinned schema revisions, with deterministic
semantic transforms (e.g. `price_cents BIGINT` ↔ `price MONEY(USD)`)
and a migration engine with drain/retire/verified rollback.

Surfaces: VZP/1 protocol, HTTP REST + WebSocket change feed, PG-wire
frontend, embedded Developer Portal (/portal) and Studio (/studio),
Rust/TypeScript/Python SDKs (tested, shared conformance), CLI with
backup/restore/PITR/audit. Go/Java/Kotlin/PHP/.NET/Swift/Dart SDKs and
JDBC/ODBC are source-complete but UNTESTED-NO-TOOLCHAIN.

Honest limits: no TLS (loopback/trusted networks only), PBKDF2 not
Argon2id, no replication/encryption-at-rest, in-memory indexes rebuilt
on open, ~8 KiB record limit, no vacuum, single process per data dir,
offline (quiesced) backups, PITR only back to the base backup.
Full detail: docs/FEATURE_STATUS.md, docs/FINAL_REPORT.md,
benchmarks/RESULTS.md (measured on the build VM).
