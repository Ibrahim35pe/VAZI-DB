# Vazi DB — developer tools (Phase 10)

## SDKs

Tested against a live server (shared conformance scenario,
`sdk/conformance/SCENARIO.md`): Rust `sdk/rust`, TypeScript
`sdk/typescript`, Python `sdk/python`.

First GitHub CI run (2026-12-20): Go, Java and .NET SDKs compiled
and passed in CI; Kotlin and JDBC were compile-verified locally
after fixes (CI rerun pending); PHP, Swift and Dart fixes were
applied after first-run failures (CI rerun pending — not yet
green). Local build machine still lacks most of these toolchains,
so local proof differs per SDK; README status is the summary. Each mirrors the
tested SDKs' conceptual API over VZP/1: framing + CRC-32, HELLO/AUTH
with schema-revision pin, typed query params/results (money, decimal,
uuid, null, …), prepared statements, transactions, ping/heartbeat,
coded errors — with package manifest, README, example and written
tests (unit round-trips + live conformance gated on
`VAZI_TEST_PORT`). Syntax sanity on the build machine was a
hand review plus a brace/paren-balance check — that is not
compilation and is not claimed as such.

## Code generation

```bash
vazi generate types [<db-dir>] --lang typescript|rust|python|go|java|kotlin|php|csharp|swift|dart \
    [--revision N] [--out file] [--config vazi.yaml]
```

Reads a schema revision and emits typed models preserving stable
FieldIDs (constants/maps per table), semantic types (money, decimal,
uuid, email, geo, …) and nullability. TypeScript/Python/Rust output
is compile-checked in `crates/vazi-cli/tests/phase10.rs` (node
type-stripping, python3 import, rustc); the other seven languages'
output carries an `UNTESTED-NO-TOOLCHAIN` header. The db dir defaults
to `database.data_dir` from `vazi.yaml` / `VAZI_DATA_DIR`, then
`./vazi-data`; `--revision` defaults to the active head (or
`client.schema_revision`).

## Project generator

```bash
vazi init <name> --language typescript|python|rust [--dir parent] [--sdk-path path]
```

Creates `vazi.yaml`, a runnable SDK example and a README. The
TypeScript and Python examples are run against a live server in
tests. Refuses to overwrite a non-empty directory.

## Schema / migration CLI

- `vazi schema list|inspect|diff|branch|merge` (Phase 4)
- `vazi schema generate <db-dir> [--revision N] [--out file]` —
  CREATE TABLE DDL for a revision, with FieldID comments.
- `vazi migration create|validate|plan|stage|activate|status|drain|
  rollback|retire` (Phase 7) plus `vazi migration check <db-dir>
  [id] [--strict]` — lifecycle completeness verdict per migration
  (COMPLETE / NEEDS_VALIDATION / NEEDS_STAGE / NEEDS_ACTIVATE /
  SERVING_BOTH_REVISIONS / DRAINING_OLD_REVISION / BLOCKED).

## Config: vazi.yaml

```bash
vazi config validate [vazi.yaml]
vazi config show [vazi.yaml]   # effective values, env overrides marked
```

Own YAML-subset parser (scalars + one section level; lists/maps and
tabs rejected) with schema validation: `name`, `language`,
`database.name`, `database.data_dir`, `server.host`, `server.port`,
`server.http_port`, `server.database`, `client.username`,
`client.schema_revision`, `sdk.path`, `import.table`. Unknown keys,
duplicates and bad types are errors. Environment overrides:
`VAZI_HOST`, `VAZI_PORT`, `VAZI_DATABASE`, `VAZI_DATA_DIR`,
`VAZI_USER`, `VAZI_SCHEMA_REVISION`.

## Import tools

```bash
vazi import inspect|plan <file> [--table name] [--format csv|json|sql]
vazi import execute <db-dir> <file> [--table name] [--format csv|json|sql]
```

- CSV: header row, quoted fields, delimiter detection (`,`/`;`/tab),
  per-column type inference (int/float/bool/date/text), empty = NULL.
- JSON: array of objects (or one object); columns are the union of
  keys, nested values become JSON columns.
- SQL dumps (PostgreSQL/MySQL/SQLite `.sql`): CREATE TABLE + INSERT
  subset with type conversion (serial→INT, varchar→TEXT,
  numeric→DECIMAL, jsonb→JSON, bytea/blob→BINARY, …). Anything
  outside the subset — foreign keys, CHECK, indexes, ALTER, composite
  PKs, auto-increment, unknown types — is listed in an explicit
  **unsupported** report, never silently dropped. `execute` creates
  tables if needed and inserts each table in one transaction
  (failure rolls that table back and reports the row).
- Binary SQLite files are **not** read (no SQLite library): export
  with `sqlite3 <file> .dump > dump.sql` first; the CLI says so.

## IDE / containers / CI

- `tools/vscode-vazi/` — VS Code extension source (VAZI SQL
  grammar, snippets, commands shelling to the CLI). **UNTESTED**
  (no VS Code here); JSON validated, `extension.js` passes
  `node --check` only.
- `Dockerfile` + `docker-compose.yml` — first CI build failed
  (missing C toolchain for `ring`); fix applied, successful
  build/smoke pending CI rerun. No Docker daemon locally.
  `.devcontainer/devcontainer.json` likewise untested.
- `.github/workflows/ci.yml` — full matrix: Rust, all ten SDKs,
  JDBC/ODBC compile checks, Docker build+smoke, release workflow.
  First run 2026-12-20 on Ibrahim's repo: most jobs green;
  PHP/Swift/Dart/Docker fixes await rerun (see docs/CI.md).
