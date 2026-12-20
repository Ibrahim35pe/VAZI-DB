<div align="center">

# Vazi DB

### The database whose schema can evolve while old and new clients keep running — on the same data, at the same time.

An independent, native Rust database with a **self-evolving versioned schema**,
stable field identity, and semantic transformations. Its own page storage, WAL,
buffer pool, B+Tree, MVCC transaction engine and SQL engine — **no SQLite or
Postgres underneath**. External crates are used only for vetted
cryptography/TLS (Argon2id, ChaCha20-Poly1305, rustls — see SECURITY.md).

<p>
  <img alt="Licence: Apache-2.0" src="https://img.shields.io/badge/licence-Apache--2.0-blue">
  <img alt="Language: Rust" src="https://img.shields.io/badge/language-Rust-b7410e">
  <img alt="Version: v0.1.0, not published" src="https://img.shields.io/badge/version-v0.1.0%20(not%20published)-yellow">
  <img alt="External crates: crypto/TLS only" src="https://img.shields.io/badge/external%20crates-crypto%2FTLS%20only-green">
</p>

> **Honest status:** Phases 0–13 + A/B/C/D gap closure, the Phase E
> external-developer game demo, and the F/G/H next wave (partitioning,
> UPSERT, savepoints, sequences/identity/generated, COPY, flashback,
> GraphQL, replication — see docs/PHASE_F.md) are implemented and tested
> (244 Rust + 16 TypeScript SDK + 14 Python SDK + 12 integration
> + 7 Prisma-adapter tests,
> plus a 10-check real-browser test and the 17-check demo-game
> end-to-end verification).
> **v0.1.0 is NOT PUBLISHED** — there are no registry accounts yet, so nothing
> is on crates.io / npm / PyPI / Docker Hub. Build from this source tree.
> Known limits are listed plainly [below](#honest-status--limits).

<!-- The promo video and poster ship with the release/folder; the paths below
     are referenced ahead of that binary delivery. -->
<p align="center">
  <a href="docs/assets/vazi-promo.mp4"><img src="docs/assets/vazi-poster.png" alt="Watch the Vazi DB promo video (English)" width="49%"></a>
  <a href="docs/assets/vazi-promo-ar.mp4"><img src="docs/assets/vazi-poster-ar.png" alt="شاهد فيديو Vazi DB بالعربية" width="49%"></a>
</p>

▶ [Promo video (English)](docs/assets/vazi-promo.mp4) ·
▶ [الفيديو التعريفي بالعربية](docs/assets/vazi-promo-ar.mp4)

</div>

---

## The problem

Every long-lived application eventually needs to change its schema — rename a
column, change a type, split a field — while old app versions are still in the
wild. In a conventional database that means a flag day: migrate everything at
once, break every client that hasn't updated, or keep ugly compatibility shims
in application code forever. The database treats a rename as drop-and-add, a
type change as a rewrite, and has no idea that `price_cents = 1050` and
`price = 10.50 USD` are the same fact.

## The central idea

VAZI makes schema evolution a first-class, database-enforced mechanism:

1. **Stable identity.** Every table and field gets a permanent
   `TableId` / `FieldId` / `CanonicalPropertyId` that is never reused. A rename
   keeps the identity; a type change keeps the identity. Records are keyed by
   `FieldId`, not by name.
2. **Immutable schema revisions.** Every DDL commits a new, fingerprinted
   schema revision. History is never rewritten; branches can diff and merge.
3. **Semantic transforms.** Moving between representations
   (`price_cents BIGINT` ↔ `price MONEY(USD)`) is a declared, deterministic
   transformation. VAZI classifies it — Identity / MetadataOnly / Lossless /
   ConditionallyLossless / Lossy / NonDeterministic / Unsupported — by static
   analysis plus reversibility property-testing. Lossy transforms are refused
   unless an explicit policy is recorded.
4. **Pinned clients, live together.** Each session pins a schema revision and
   holds a lease. Old and new clients read and write the same rows; values are
   projected through the registered transforms in both directions, with exact
   arithmetic — a fractional cent is an error, never a silent rounding. A
   revision cannot be retired while a lease still pins it.

<p align="center">
  <img src="docs/assets/vazi-1-intro-en-image.jpg" alt="Vazi DB intro infographic" width="49%">
  <img src="docs/assets/vazi-1-intro-ar-image.jpg" alt="صورة تعريفية بقاعدة فازي" width="49%">
</p>

Watch the idea in 30 seconds — English and Arabic, side by side (click a poster to play):

<p align="center">
  <a href="docs/assets/vazi-1-intro-en.mp4"><img src="docs/assets/vazi-1-intro-en-poster.jpg" alt="Vazi DB intro video (English, 0:30)" width="49%"></a>
  <a href="docs/assets/vazi-1-intro-ar.mp4"><img src="docs/assets/vazi-1-intro-ar-poster.jpg" alt="فيديو تعريفي بقاعدة فازي (بالعربية، 0:30)" width="49%"></a>
</p>

## See it: one dataset, two schema versions

![Schema evolution: V1 and V2 clients on one VAZI dataset](docs/assets/schema-evolution.png)

The §27 demonstration, which runs as an automated end-to-end test:

| Step | V1 client (revision 1) | V2 client (revision 2) |
|---|---|---|
| Schema | `products.price_cents BIGINT` | `products.price MONEY(USD)` |
| Initial write | inserts `1050` | — |
| Cross-version read | reads `1050` | reads `10.50 USD` |
| New client writes | reads `1275` | writes `12.75 USD` |
| Old client writes | writes `999` | reads `9.99 USD` |
| Retire revision 1 | **blocked** while the V1 lease is active | succeeds after V1 disconnects |

The transform is declared once in a migration manifest and verified before it
ever serves:

```yaml
# forward:  decimal(price_cents) / 100     → 1050 becomes 10.50 USD
# inverse:  to_int_exact(price * 100)      → 12.75 USD becomes 1275
# classification: LOSSLESS (round-trip property-tested, incl. negatives)
```

## Architecture

<p align="center">
  <img src="docs/assets/architecture.png" alt="Vazi DB architecture" width="49%">
  <img src="docs/assets/migration-lifecycle.png" alt="Migration lifecycle" width="49%">
</p>

<p align="center">
  <img src="docs/assets/vazi-5-architecture-en-image.jpg" alt="Vazi DB architecture infographic" width="49%">
  <img src="docs/assets/vazi-5-architecture-ar-image.jpg" alt="صورة معمارية قاعدة فازي" width="49%">
</p>


Every layer is VAZI's own code. The storage engine (8 KiB slotted pages with
CRC32 checksums, WAL with LSNs and fsync-on-commit, LRU buffer pool, B+Tree
indexes), the MVCC transaction engine, the SQL parser/planner/executor, the
compatibility runtime and the migration engine are all in this workspace —
there is no other database underneath to lean on.

Migrations move through a persisted, auditable lifecycle. Rollback is allowed
only with a verified inverse transform; otherwise the migration stops at
`BLOCKED` with the reason recorded.


## How it all connects

Everything hangs off one chain: **app → SDK → VZP protocol → session pinned
to a schema revision → compatibility runtime → transforms → one stored
dataset.** Here is each link, plainly:

**1. How an app connects.** Your application uses an official SDK (Rust,
TypeScript, Python — tested against a live server; more languages in `sdk/`).
The SDK speaks **VZP/1**, VAZI's own framed binary protocol, to
`vazi-server` (default port 7440): handshake, authentication, database
selection, then queries, prepared statements and transactions over the same
connection. REST, WebSocket/change-feed and a basic PostgreSQL-wire layer sit
on top of the same engine for tools that need them — they are doors into the
same house, not separate databases.

**2. How a client pins a schema version.** At connect time the client
declares the schema revision it was built against (`SCHEMA_REVISION=1` or
`2`). The server checks that revision exists and is still serving, then
creates a **session bound to that revision** and records a **lease**. From
then on, every statement in that session is parsed and planned against *that
revision's* tables, field names and types — the app never sees fields it
doesn't know about, and a revision with live leases cannot be retired out
from under it.

**3. How schema versions link to each other.** Revisions form an immutable,
fingerprinted history: revision 2 points at its parent, revision 1, and
records exactly what changed. Fields keep a permanent `FieldId` /
`CanonicalPropertyId` across renames and type changes, so the engine always
knows that V1's `price_cents` and V2's `price` are two representations of
the *same property* — identity is carried by the ID, not guessed from names.

**4. How transforms connect old and new.** A migration manifest declares the
transform pair once — forward `decimal(price_cents) / 100`, inverse
`to_int_exact(price * 100)` — and VAZI verifies it (determinism, exact
round-trip property tests, overflow rules) before it ever serves. The
**compatibility runtime** then projects values through that transform on
every read and write: a V2 write of `12.75 USD` is stored canonically and a
V1 read returns `1275`; a V1 write of `999` reads back as `9.99 USD` in V2.
If a transform is lossy or has no verified inverse, VAZI refuses to fake
it: the migration is `BLOCKED` with the reason recorded, or an explicit
policy (read-only old version, retain original value) must be declared.

**5. How it lands on disk.** Underneath, all versions share one native
storage engine: records keyed by `FieldId` in 8 KiB CRC-checked pages, a
write-ahead log with fsync-on-commit, MVCC snapshots so concurrent V1/V2
transactions each see a consistent view, and B+Tree indexes on field IDs —
so a rename never rewrites your rows, and a crash replays committed work
and discards the rest.

In short: **the SDK gets you in, the pinned revision decides what your app
sees, field identity ties the versions together, verified transforms carry
values across, and one engine stores it all.**

<p align="center">
  <img src="docs/assets/vazi-3-connect-en-image.jpg" alt="How to connect to Vazi DB infographic" width="49%">
  <img src="docs/assets/vazi-3-connect-ar-image.jpg" alt="صورة طرق الربط بقاعدة فازي" width="49%">
</p>

Connection methods explained in 30 seconds — SDKs, REST, GraphQL, Prisma and frameworks (click a poster to play):

<p align="center">
  <a href="docs/assets/vazi-3-connect-en.mp4"><img src="docs/assets/vazi-3-connect-en-poster.jpg" alt="How to connect to Vazi DB (English, 0:30)" width="49%"></a>
  <a href="docs/assets/vazi-3-connect-ar.mp4"><img src="docs/assets/vazi-3-connect-ar-poster.jpg" alt="طرق الربط بقاعدة فازي (بالعربية، 0:30)" width="49%"></a>
</p>

## Features

<p align="center">
  <img src="docs/assets/vazi-2-features-en-image.jpg" alt="Vazi DB top features infographic" width="49%">
  <img src="docs/assets/vazi-2-features-ar-image.jpg" alt="صورة أهم مميزات قاعدة فازي" width="49%">
</p>

The strongest features in 30 seconds — Compatibility Fabric, Verified Evolution Gate, Privacy Data Twin and the Evolution Coordinator (click a poster to play):

<p align="center">
  <a href="docs/assets/vazi-2-features-en.mp4"><img src="docs/assets/vazi-2-features-en-poster.jpg" alt="Vazi DB top features (English, 0:30)" width="49%"></a>
  <a href="docs/assets/vazi-2-features-ar.mp4"><img src="docs/assets/vazi-2-features-ar-poster.jpg" alt="أهم مميزات قاعدة فازي (بالعربية، 0:30)" width="49%"></a>
</p>

**Engine**
- Own storage: 8 KiB slotted pages + CRC32, heap store, WAL with crash
  recovery (committed work replayed, uncommitted discarded), checkpoint,
  buffer pool, B+Tree indexes
- MVCC transactions: READ COMMITTED / REPEATABLE READ / SERIALIZABLE
  (SSI-lite read-set validation — exact guarantee in
  [docs/FEATURE_STATUS.md](docs/FEATURE_STATUS.md)); no-wait row and
  unique-key locks, so deadlock is impossible by construction
- SQL: CREATE/ALTER/DROP TABLE, indexes, multi-row INSERT, SELECT with
  WHERE/JOIN/LEFT JOIN/GROUP BY/HAVING/aggregates/ORDER BY/LIMIT/DISTINCT,
  UPDATE, DELETE, transactions with isolation levels, EXPLAIN / EXPLAIN
  ANALYZE with measured rows and time
- Semantic types: money (minor units + currency), decimal (exact), percentage,
  email, phone, geo, uuid, json, date/time/timestamp, and the usual scalars

**Schema evolution**
- Immutable revisions with fingerprints, branches, identity-based diff and
  merge (conflicting merges rejected whole)
- Deterministic transform expressions with exact rational arithmetic: money
  minor↔major, unit conversions, concat/split, CASE, enum mapping, null
  handling; non-deterministic functions rejected at validation
- Compatibility runtime: revision-pinned sessions, leases with heartbeat,
  rename/type-change projection, added-column defaults for old clients,
  dropped columns still readable by old clients, lossy-policy enforcement,
  clear write-conflict errors — never a silent overwrite
- Migration engine: declarative YAML/JSON manifests, validate → plan → stage
  (optional transactional backfill) → serve both revisions → drain → retire,
  rollback only via verified inverse

**Original, schema-version-aware (Phase D)** — see [docs/PHASE_D.md](docs/PHASE_D.md)
- Compatibility report: `vazi compat check <dir> <revision|migration:id>
  [--lang ar]` — "what breaks if I ship this schema?" vs serving revisions
  and live client leases, with a safe/caution/breaking verdict (EN+AR)
- Semantic diff in plain language (`schema diff --explain`), schema
  time-travel (`SELECT ... AS OF REVISION n`, by revision or timestamp;
  schema travels, current data is projected into its shape)
- Workload capture + deterministic replay against a draft revision before
  activation; change feed translated to each subscriber's pinned revision
  (a Money insert arrives as cents for a V1 subscriber, and vice versa)
- Branchable databases (fork/promote/discard), data-quality contracts,
  self-describing EN+AR error hints, plain-language `EXPLAIN AR|EN`
- Embedded mode (same engine in-process, [docs/EMBEDDED.md](docs/EMBEDDED.md)),
  full-text search with Arabic normalisation, TTL sweeps, geospatial
  radius search, materialized views stamped with their schema revision

**Next wave (Phases F/G/H)** — see [docs/PHASE_F.md](docs/PHASE_F.md)
- Full SQL staples: `CASE`, `GREATEST/LEAST/NULLIF`, UPSERT
  (`ON CONFLICT DO UPDATE` with `EXCLUDED`), savepoints, sequences,
  identity/SERIAL and generated columns, partial/expression/INCLUDE and
  JSON-path indexes, prepared statements, cursors, `COPY` csv/tsv/json,
  `ANALYZE` + cost estimates + `EXPLAIN (FORMAT JSON)`, advisory locks,
  statement timeout/cancellation, slow-query log, `SET/SHOW`
- Row flashback (`AS OF TIMESTAMP`), persistent full-text (Arabic-aware)
  and geo grid indexes, strict default-deny permissions, declarative
  range/list partitioning with insert routing, collations
  (`COLLATE ci/ar_ci`), `AT TIME ZONE` with DST rules
- Logical dump/restore (`vazi dump`/`restore`), migration dry-run on a
  branch, schema contract-test generation, per-field lineage, semantic
  type registry, connection limits, one-command `vazi demo`
- GraphQL layer generated from the live catalog (zero-dependency),
  Prisma schema generator, SDK parity helpers, WAL-shipping read replica
  with manual failover (see docs/REPLICATION.md)

**Evolution wave** — see [docs/EVOLUTION_FABRIC.md](docs/EVOLUTION_FABRIC.md),
[docs/PARALLEL_QUERY.md](docs/PARALLEL_QUERY.md),
[docs/CONSENSUS_HA.md](docs/CONSENSUS_HA.md)
- **Schema Compatibility Fabric**: registered clients pinned to schema
  generations (v1/v2/v3 concurrently on the same data), dependency graph,
  compatibility mapper, retirement guard, pre-activation validator
- **Verified Evolution Gate**: dangerous structural changes must first pass
  on an isolated copy-on-write branch — recorded queries replayed,
  results/integrity/performance compared, evidence report, fail-closed
  approval before anything touches real data
- **Privacy-Preserving Data Twin**: synthetic test database preserving
  relations, distributions and correlations with a measurable epsilon
  privacy budget and leakage report (DP-style accounting, honestly not
  formal differential privacy)
- **Evolution Coordinator**: serialized, approval-tracked evolution
  operations across Fabric + Gate + Twin (CLI + REST status)
- **Parallel query execution** for scans/aggregations (results identical
  to serial, measured 1.4–2.8× on 200k rows / 4 CPUs) and **Raft-style
  consensus HA** (3-process tested leader election + log replication,
  fixed membership — limits stated in docs/CONSENSUS_HA.md)
- Release engineering: full CI for all 10 SDKs + JDBC/ODBC + Docker
  ([docs/CI.md](docs/CI.md), first run on the repo), production
  Dockerfile/compose (image UNBUILT until CI), publishing metadata +
  checklist ([packaging/PUBLISHING.md](packaging/PUBLISHING.md)),
  Prisma runtime adapter (tested vs real server; real-Prisma check in CI)

**Access**
- VZP/1 native binary protocol (revision pin, prepared statements, streamed
  results, coded errors), HTTP REST API, WebSocket change feed with resume,
  and a minimal opt-in PostgreSQL-wire frontend (simple query only)
- Auth with roles (admin / readwrite / readonly), API tokens, rate limiting,
  persisted audit log
- Embedded Developer Portal (`/portal/`) and Studio (`/studio/`) — English and
  Arabic RTL, live data only, including a one-click §27 migration demo
- CLI for SQL, schema, migrations, sessions, users, backup/restore/PITR,
  import (CSV/JSON, SQL-dump subset), code generation and project scaffolding

## Quickstart

<p align="center">
  <img src="docs/assets/vazi-4-demo-en-image.jpg" alt="Try Vazi DB live infographic" width="49%">
  <img src="docs/assets/vazi-4-demo-ar-image.jpg" alt="صورة تجربة قاعدة فازي" width="49%">
</p>

See it running first — a real game built on Vazi like an outside developer would (click a poster to play):

<p align="center">
  <a href="docs/assets/vazi-4-demo-en.mp4"><img src="docs/assets/vazi-4-demo-en-poster.jpg" alt="Try Vazi DB live demo (English, 0:30)" width="49%"></a>
  <a href="docs/assets/vazi-4-demo-ar.mp4"><img src="docs/assets/vazi-4-demo-ar-poster.jpg" alt="جرّب قاعدة فازي بنفسك (بالعربية، 0:30)" width="49%"></a>
</p>

Requires a Rust toolchain. External crates are used only for vetted
cryptography/TLS (see SECURITY.md); everything else is VAZI's own code.

```bash
cargo test --workspace        # 244 Rust tests
cargo build --release --workspace
```

Try the CLI:

```bash
cargo run -p vazi-cli -- sql /tmp/vazi-demo \
  "CREATE TABLE users (id BIGINT PRIMARY KEY, name TEXT NOT NULL, balance MONEY(EGP) DEFAULT 0);
   INSERT INTO users VALUES (1, 'Ibrahim', 1500.50), (2, 'Sara', 200)"
cargo run -p vazi-cli -- sql /tmp/vazi-demo \
  "SELECT name, balance FROM users ORDER BY balance DESC"
cargo run -p vazi-cli -- sql /tmp/vazi-demo \
  "EXPLAIN ANALYZE SELECT name FROM users WHERE id = 1"

# Versioned schema: a rename keeps the field's identity and history
cargo run -p vazi-cli -- sql /tmp/vazi-demo \
  "ALTER TABLE users RENAME COLUMN balance TO balance_egp"
cargo run -p vazi-cli -- schema list /tmp/vazi-demo
cargo run -p vazi-cli -- schema diff /tmp/vazi-demo 1 2
```

Run the server (VZP on :7654, HTTP/WebSocket on :7655, PG-wire opt-in):

```bash
VAZI_ADMIN_PASSWORD='<choose-one>' cargo run -p vazi-cli -- \
  server start --data-dir /tmp/vazi-demo --detach
VAZI_PASSWORD='<choose-one>' cargo run -p vazi-cli -- \
  query --user admin "SELECT name, balance_egp FROM users"
VAZI_PASSWORD='<choose-one>' cargo run -p vazi-cli -- \
  connect --user admin --revision 1        # pinned to schema revision 1
# Portal: http://127.0.0.1:7655/portal/   Studio: http://127.0.0.1:7655/studio/
cargo run -p vazi-cli -- server stop --data-dir /tmp/vazi-demo
```

A database directory holds two files: `data.vazi` (pages) and `wal.log`
(write-ahead log). Full install notes: [INSTALL.md](INSTALL.md).
On first start, `VAZI_ADMIN_PASSWORD` creates the `admin` user;
alternatively create users first with `vazi user create <data-dir>
<name> <role>` (password via `VAZI_USER_PASSWORD`).

**Build a real app on it:** [`examples/demo-game/`](examples/demo-game/)
is صيّاد النجوم (Star Hunter), a playable Arabic RTL web game whose
players/scores/leaderboard live in VAZI via the TypeScript SDK — with
a live in-page schema evolution (`score BIGINT` → `points
DECIMAL(12,2) + league + level`) while an old V1-pinned client keeps
working on the same rows. One command: `bash examples/demo-game/run.sh`.
The friction an outside developer hits doing this is recorded honestly
in [docs/DEVELOPER_FRICTION.md](docs/DEVELOPER_FRICTION.md).

## SDKs — honest status

One conceptual API everywhere (connect with revision pin, query, prepared,
transactions, coded errors), verified by one shared conformance scenario
including the §27 cross-version read/write through two pinned connections.

| SDK | Status |
|---|---|
| Rust (`sdk/rust`) | ✅ implemented + tested |
| TypeScript (`sdk/typescript`) | ✅ implemented + tested |
| Python (`sdk/python`, incl. DB-API 2.0) | ✅ implemented + tested |
| Go, Java, Kotlin, PHP, .NET, Swift, Dart (`sdk/…`) | ⛔ source-complete, **UNTESTED-NO-TOOLCHAIN** — never compiled here |
| JDBC driver (`drivers/jdbc`), ODBC skeleton (`drivers/odbc`) | ⛔ **UNTESTED-NO-TOOLCHAIN** |
| VS Code extension (`tools/vscode-vazi`) | 🟡 manifest/grammar validated, activation tested vs mock, `vsce package` OK; not loaded in a real VS Code host |
| Docker image / compose | ⛔ **UNBUILT** (no Docker daemon on the build machine) |
| CI (`.github/workflows/ci.yml`) | ⚠️ config exists, **not yet run** — no passing-CI claim |

## Measured benchmarks

Measured on the **build VM** (shared machine, cheap fsync, single run,
100k rows) — order-of-magnitude figures, **not** competitive claims. No
comparison against other databases was run. Full environment and method:
[benchmarks/RESULTS.md](benchmarks/RESULTS.md).

| Metric | Measured (build VM) |
|---|---|
| Point read p50 / p95 (PK) | 11.8 µs / **14.2 µs** |
| Point write p50 / p95 (autocommit + fsync) | 136 µs / 168 µs |
| 1-row transaction throughput | **~14,928 txn/s** |
| Range scan, 10k rows | 112 ms |
| Compatibility overhead (pinned-old read, projected) | **+13.2%** vs new-revision read |
| Recovery reopen (43 MB WAL) | 2.0 s |

## Honest status & limits

Phases 0–13 are done: types/encoding, storage kernel, MVCC, SQL, versioned
schema, semantic transforms, compatibility runtime, migration engine, VZP
protocol + server + SDKs, REST/WebSocket/PG-wire, developer tooling, Portal,
Studio, and backup/PITR/audit/benchmarks/packaging. The full phase-by-phase
record — including every partial item — is in
[docs/FEATURE_STATUS.md](docs/FEATURE_STATUS.md) and
[docs/FINAL_REPORT.md](docs/FINAL_REPORT.md).

Ecosystem (Phase C): SDK connection pooling + query builders +
WebSocket change-feed clients (Rust/TS/Python), SQLAlchemy/FastAPI/
Flask/Django/Express/Fastify/Drizzle integrations tested with real
packages, Portal API Explorer, `examples/` apps, real-browser
Playground/Studio test (10/10), fault-injection + property tests,
SDK/API throughput benchmarks. Prisma: schema generator + runtime
adapter implemented and tested against a real server; verification with
real Prisma installed happens in CI (see integrations/typescript/PRISMA.md).

Security/ops (Phase B): TLS for VZP/REST/WS/PG (opt-in, verified
clients, no insecure mode), Argon2id password hashing, table/column
GRANT/REVOKE permissions, opt-in ChaCha20-Poly1305 encryption at
rest + encrypted/hot/incremental backups, disk/WAL monitoring,
audit rotation, chunked resumable migration backfill. Plaintext and
unencrypted operation remain the defaults — see
[SECURITY.md](SECURITY.md).

What is **not** there yet, claimed nowhere:

- Replication is WAL-shipping standby + manual failover, plus Raft-style
  consensus for SQL write statements (fixed membership, no snapshots/log
  compaction, not yet wired into vazi-server write paths); no continuous
  WAL archiving daemon
- Window functions, recursive CTEs, row triggers and transactional
  DDL landed in Phase C — with stated limits (no explicit window
  frames, no statement-level triggers, no DDL isolation; see
  FEATURE_STATUS)
- Leases don't survive restart; no mTLS; no key-rotation command
  (decrypt + re-encrypt)
- 7 of 10 SDKs are source-complete but UNTESTED-NO-TOOLCHAIN
- **v0.1.0 is NOT PUBLISHED** to any registry; publishing configs are ready
  in [packaging/PUBLISHING.md](packaging/PUBLISHING.md)

## Documentation

| Document | Contents |
|---|---|
| [docs/FEATURE_STATUS.md](docs/FEATURE_STATUS.md) | Honest phase-by-phase feature record and limits |
| [docs/SCHEMA_EVOLUTION.md](docs/SCHEMA_EVOLUTION.md) | Revisions, stable identity, transforms |
| [docs/MIGRATION_EXAMPLES.md](docs/MIGRATION_EXAMPLES.md) | Migration manifests and lifecycle walkthroughs |
| [docs/VZP_PROTOCOL.md](docs/VZP_PROTOCOL.md) | Native VZP/1 wire protocol |
| [docs/HTTP_API.md](docs/HTTP_API.md) · [docs/openapi.yaml](docs/openapi.yaml) | REST + WebSocket API |
| [docs/PG_COMPATIBILITY.md](docs/PG_COMPATIBILITY.md) | PostgreSQL-wire subset, honestly scoped |
| [docs/STORAGE_FORMAT.md](docs/STORAGE_FORMAT.md) | Pages, WAL, on-disk format |
| [docs/OPERATIONS.md](docs/OPERATIONS.md) | Running, backup, PITR, audit |
| [docs/DEVELOPER_TOOLS.md](docs/DEVELOPER_TOOLS.md) | Codegen, import, project generator |
| [docs/INTEGRATIONS.md](docs/INTEGRATIONS.md) | SDK/driver/integration status matrix |
| [SPEC.md](SPEC.md) | Specification summary and its provenance |
| [CHANGELOG.md](CHANGELOG.md) · [CONTRIBUTING.md](CONTRIBUTING.md) · [SECURITY.md](SECURITY.md) | Project records |

## Licence

Apache-2.0 — see [LICENSE](LICENSE).
