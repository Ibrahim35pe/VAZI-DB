# Vazi DB — Architecture deep dive

> **بالعربية باختصار:** Vazi قاعدة بيانات أصلية مكتوبة بـ Rust من الصفر:
> تخزين صفحات وWAL وفهارس B+Tree ومعاملات MVCC ومحرك SQL خاص بها،
> وفوقها طبقة مخطط مُصدَّر (schema revisions) بهوية حقول ثابتة وتحويلات
> دلالية، بحيث تعمل أجيال مختلفة من التطبيق على البيانات نفسها في وقت واحد.
> لا توجد SQLite أو Postgres تحتها؛ المكتبات الخارجية للتشفير وTLS فقط.

This document explains how Vazi is built inside, layer by layer, and —
just as importantly — where its current limits are. For the honest
feature-by-feature record see [FEATURE_STATUS.md](FEATURE_STATUS.md);
for the on-disk format see [STORAGE_FORMAT.md](STORAGE_FORMAT.md).

## Design invariants

These rules shape every layer and are not negotiable in contributions:

1. **No other database underneath.** Storage, WAL, indexes, MVCC and SQL
   are Vazi's own code. External crates are used only for vetted
   cryptography/TLS (Argon2id, ChaCha20-Poly1305, rustls — see
   [../SECURITY.md](../SECURITY.md)).
2. **Schema identity is stable.** Every table and field has an id
   (`TableId`, `FieldId`, `CanonicalPropertyId`) that is never reused.
   A rename changes a name, never an identity; records are keyed by
   `FieldId`, so renames rewrite nothing.
3. **Revisions are immutable.** Every DDL change commits a new schema
   revision with a fingerprint. Old revisions stay readable while
   clients are pinned to them.
4. **No silent data loss.** Lossy transforms are refused unless an
   explicit policy is recorded; fractional money minor units are an
   error, never a rounding; write conflicts surface as errors, never
   silent overwrites.
5. **Honest labels.** Anything unbuilt, untested or partial is labelled
   as such in code, docs and status tables.

## Crate map

The Rust workspace is split so each layer depends only on the layers
below it:

| Crate | Responsibility |
|---|---|
| `vazi-types` | Value model, semantic types (money, length, temperature, email, geo…), exact decimal arithmetic, binary encoding |
| `vazi-storage` | 8 KiB slotted pages with CRC32, heap store, overflow-page chains for large values, buffer pool, persistent B+Tree indexes |
| `vazi-wal` | Write-ahead log: frames, LSNs, fsync-on-commit, crash recovery replay, checkpoint truncation |
| `vazi-txn` | MVCC: snapshot versions, isolation levels, no-wait row/unique-key locks, vacuum of dead versions |
| `vazi-catalog` | Tables/fields registry keyed by stable ids, revision snapshots |
| `vazi-schema` | Immutable revisions, branches, identity-based diff and merge, fingerprints |
| `vazi-transform` | Deterministic transform expressions, classification (lossless/lossy/…), safest-path search, reversibility checks |
| `vazi-sql` | Lexer, parser, binder, planner, executor; parallel scan/aggregation; EXPLAIN |
| `vazi-core` | Engine assembly: sessions, revision pinning + leases, change feed, audit, disk monitoring |
| `vazi-protocol` | VZP/1 native binary wire protocol (framing, prepared statements, coded errors) |
| `vazi-server` | Server process: VZP + HTTP REST + WebSocket change feed + PG-wire frontend, auth, TLS, Portal/Studio hosting |
| `vazi-crypto` | Argon2id hashing, ChaCha20-Poly1305 page/WAL/backup encryption (vetted crates only) |
| `vazi-evolution` | Compatibility Fabric, Verified Evolution Gate, Privacy Data Twin, Evolution Coordinator |
| `vazi-consensus` | Raft-style leader election + log replication for SQL write statements |
| `vazi-cli` | The `vazi` command: server control, SQL, schema, migrations, backup, diagnostics, evolution |

SDKs live in `sdk/` (Rust, TypeScript, Python tested against a live
server; Go/Java/.NET compiled green in CI; Kotlin/JDBC compile-verified
locally; PHP/Swift/Dart fixes pending CI rerun — see the README status
table). Integrations (Prisma, Drizzle, Express, Fastify, GraphQL,
SQLAlchemy, Django, FastAPI, Flask) live in `integrations/`.

## Request flow

```
app ──SDK──▶ VZP/1 ──┐
app ──HTTP──▶ REST ──┤
app ──WS────▶ change feed
psql ───────▶ PG-wire (opt-in, simple query)
                     ▼
              vazi-server (auth, rate limits, TLS)
                     ▼
              session pinned to a schema revision (+ lease)
                     ▼
              vazi-sql: parse → bind against pinned revision
                        → plan → execute
                     ▼
              projection through registered transforms
              (old revision shape ⇄ stored canonical shape)
                     ▼
              vazi-txn (MVCC) ──▶ vazi-storage + vazi-wal
```

The key step is **projection**: a session pinned to revision 1 sees
revision 1's names and types, while storage holds one canonical shape.
Values cross between shapes through registered deterministic transforms
keyed by stable field identity, in both directions, chained across
migrations. That is what lets a v1 client reading `price_cents` and a
v2 client reading `price MONEY(USD)` share the same rows.

## Storage layer

- **Pages**: 8 KiB slotted pages, each CRC32-checksummed; corruption
  aborts the open instead of returning bad data.
- **Heap + overflow**: rows live in heap pages; large values (media)
  spill into overflow-page chains. A single `BINARY` value of 128 MiB
  round-trips out of the box; records default to a 256 MiB cap,
  configurable to 1 GiB (see [MEDIA_STORAGE.md](MEDIA_STORAGE.md)).
- **WAL**: every commit is a WAL frame fsynced before the reply. On
  open, committed transactions replay, uncommitted/torn tails are
  discarded. Verified by a kill -9 integration test.
- **Indexes**: persistent B+Tree indexes survive restart (no rebuild),
  including composite, partial, expression, INCLUDE and JSON-path
  indexes; persistent full-text (Arabic-aware) and geo grid indexes.
- **Vacuum**: dead MVCC versions are reclaimed and pages reused;
  flashback (`AS OF TIMESTAMP`) reaches only as far back as vacuum
  retention allows.

## Transaction layer

MVCC with three isolation levels: READ COMMITTED, REPEATABLE READ and
SERIALIZABLE (SSI-lite read-set validation — the exact guarantee is
stated in [FEATURE_STATUS.md](FEATURE_STATUS.md), not inflated).
Locks are no-wait (row and unique-key), so deadlock is impossible by
construction: a conflicting writer fails fast with a clear error
instead of queueing. Savepoints, advisory locks, statement
timeout/cancellation and a persisted slow-query log are supported.

## SQL layer

A full lexer/parser/binder/planner/executor — see
[SQL_REFERENCE.md](SQL_REFERENCE.md) for the surface. The planner uses
`ANALYZE` statistics for cost estimates, index-only scans where
possible, and parallel execution for suitable scans/aggregations
(results identical to serial; measured 1.4–2.8× on 200k rows / 4 CPUs,
[PARALLEL_QUERY.md](PARALLEL_QUERY.md)). `EXPLAIN` and
`EXPLAIN ANALYZE` report measured rows and time, and
`EXPLAIN AR|EN` explains a plan in plain Arabic or English.

## Schema evolution layer

- **Revisions**: immutable, fingerprinted, branchable; branches merge
  only when both diffs from the common ancestor are compatible —
  conflicts reject the whole merge with reasons.
- **Transforms**: typed, deterministic expressions with exact rational
  arithmetic, classified Identity / MetadataOnly / Lossless /
  ConditionallyLossless / Lossy / NonDeterministic / Unsupported, with
  safest-path search over the representation graph and reversibility
  property-testing. Non-deterministic functions (`now`, `random`, env,
  network…) are rejected at validation time.
- **Compatibility runtime**: revision-pinned sessions with leases and
  heartbeat; added columns read as defaults for old rows; dropped
  columns stay readable by old clients; a revision cannot retire
  while leases pin it.
- **Migration engine**: declarative YAML/JSON manifests with a
  persisted lifecycle DRAFT → VALIDATED → STAGED → SERVING → DRAINING
  → RETIRED (plus FAILED/BLOCKED/ROLLING_BACK/ROLLED_BACK), optional
  chunked resumable backfill, rollback only via a verified inverse.
- **Evolution wave**: Compatibility Fabric (registered client
  generations, dependency graph, retirement guard), Verified Evolution
  Gate (prove a dangerous change on an isolated copy-on-write branch
  before it touches real data), Privacy-Preserving Data Twin
  (synthetic test data with a measurable privacy budget), and the
  Evolution Coordinator — see [EVOLUTION_FABRIC.md](EVOLUTION_FABRIC.md).

## Access layers

- **VZP/1**: native framed binary protocol — revision pin at HELLO,
  prepared statements, streamed results, coded errors
  ([VZP_PROTOCOL.md](VZP_PROTOCOL.md)).
- **HTTP REST + WebSocket**: query/transactions/admin endpoints,
  resumable change feed translated to each subscriber's pinned
  revision ([HTTP_API.md](HTTP_API.md), [openapi.yaml](openapi.yaml)).
- **GraphQL**: schema generated from the live catalog, zero-dependency.
- **PG-wire**: opt-in minimal PostgreSQL frontend, simple query only,
  honestly scoped ([PG_COMPATIBILITY.md](PG_COMPATIBILITY.md)).
- **Embedded**: the same engine in-process ([EMBEDDED.md](EMBEDDED.md)).
- **Portal & Studio**: embedded web UI at `/portal/` and `/studio/`,
  English + Arabic RTL, live data only.

## Replication and consensus

Two separate, honestly-labelled mechanisms:

- **WAL-shipping standby** with manual failover
  ([REPLICATION.md](REPLICATION.md)) — asynchronous, not consensus HA.
- **Raft-style consensus** for SQL write statements: leader election +
  log replication, tested with 3 real processes and leader kill;
  fixed membership, no snapshots/log compaction, not yet wired into
  the `vazi-server` write path ([CONSENSUS_HA.md](CONSENSUS_HA.md)).

## Current architectural limits

- One database per server process; one process per data directory
  (no multi-process locking in v0.1.0).
- Thread-per-connection server.
- Leases do not survive restart; no mTLS; no key-rotation command
  (decrypt + re-encrypt is the path).
- Large values are RAM-materialised whole — there is no streaming
  blob API (see [MEDIA_STORAGE.md](MEDIA_STORAGE.md)).
- Change-log retention is unbounded; schedule backups externally
  (no continuous WAL archiving daemon).

These limits are stated plainly so you can judge fit. Vazi v0.1.0 is
pre-production and **not published** to any registry yet.
