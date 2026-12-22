# Vazi DB v0.1.0 — release notes

The first release of Vazi DB, an independent native Rust database
engine: its own page storage, WAL, B+Tree, MVCC and SQL, built from
scratch.

## Get it

All 17 Rust crates are published on **crates.io** (v0.1.0), and the
TypeScript package is published on **npm** as
[`@vazi/database`](https://www.npmjs.com/package/@vazi/database).

```bash
cargo add vazi-rs        # Rust SDK
npm install @vazi/database
```

Or build from source with a Rust toolchain:

```bash
cargo build --release --workspace
cargo test --workspace
```

## What's in v0.1.0

- **Self-evolving versioned schema** with stable FieldIDs: old and
  new clients serve simultaneously against pinned schema revisions,
  with deterministic semantic transforms (for example
  `price_cents BIGINT` ↔ `price MONEY(USD)`) and a migration engine
  with drain, retire and verified rollback.
- **Three client surfaces:** the VZP/1 protocol, HTTP REST with a
  WebSocket change feed, and a PostgreSQL-wire frontend.
- **Embedded tools:** the Developer Portal (`/portal`) and Studio
  (`/studio`) served by the database itself.
- **SDKs** for Rust, TypeScript, Python, Go, Java, Kotlin, PHP,
  .NET, Swift and Dart, plus JDBC and ODBC drivers, all speaking the
  same protocol with a shared conformance shape.
- **CLI** with backup, restore, point-in-time recovery and audit.

## Source distribution

The source tree ships with prebuilt binaries in `dist/`; verify them
against `dist/SHA256SUMS`.
