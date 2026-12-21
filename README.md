<div align="center">

<img src="docs/assets/vazi-logo.png" alt="VAZI-DB — فازي" width="320">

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
  <img alt="Version: v0.1.0 on crates.io" src="https://img.shields.io/badge/version-v0.1.0%20crates.io-green">
  <img alt="External crates: crypto/TLS only" src="https://img.shields.io/badge/external%20crates-crypto%2FTLS%20only-green">
</p>

> **Honest status:** Phases 0–13 + A/B/C/D gap closure, the Phase E
> game demo, the F/G/H wave, and the 2026-12-20 feature sweep
> (PostgreSQL extended protocol/COPY/LISTEN-NOTIFY/catalog, real ODBC
> driver, ADO.NET provider, GraphQL relations/subscriptions/persisted
> queries, window frames, statement triggers, daily-SQL completeness,
> mTLS, key rotation, continuous WAL archiving, data-dir lock, lease
> persistence, Raft snapshots/auth/membership), and the Advanced
> Engineering Evolution wave (Raft wired into `vazi-server` writes,
> streaming blobs, VECTOR/graph/time-series/document operations,
> row-level security, SQL schemas, SQL functions/procedures, adaptive
> advisor, benchmark/soak/fault harnesses) are implemented and tested
> (**557 Rust tests passed + 2 ignored at hardening Phase 5,
> 2026-12-21**, with 4 timing-sensitive failures in that run — 3
> replication loopback tests that also fail on the pre-Phase-5 tree
> in this environment and 1 pool eviction test that passes alone; earlier SDK counts: 21 TypeScript SDK + 20 Python
> SDK + 21 TypeScript integration + 7 Prisma-adapter tests +
> 143-check ODBC harness, plus a 10-check real-browser test and the
> 17-check demo-game end-to-end verification).
> **Production-hardening mission (2026-12-21), five phases approved
> phase by phase:** (1) critical security & data integrity —
> loopback-only plaintext by default, dual meta pages, index/snapshot
> race root-fixed; (2) memory & storage — lock split, streaming open,
> 100k-row reopen 239.1 s → 1.7 s; (3) distributed — per-node Raft
> identity, pooled mTLS transport, pre-vote/CheckQuorum, streaming
> snapshots, LSN replication; (4) measured performance vs SQLite and
> PostgreSQL 16 on the same machine; (5) release readiness —
> permission/change-feed leak fixes, pre-auth DoS caps, cargo-audit
> clean, 1.2M fuzz cases. Then **lazy versions** cut 1M-row RSS from
> **2,873 MiB to 540 MiB**, bare `COUNT(*)` now answers from MVCC
> metadata without materialising rows, a **10,000,000-row load
> completed on GitHub Actions** (RSS 7,129,920 kB, disk 4,725 MiB,
> 5,258 s — the full green load+reopen+count run is **not yet
> proven**), two real devices replicated over Tailscale (phone
> primary → VM standby), and GitHub CI #47 passed all 16 jobs.
> **v0.1.0 Rust crates are published on crates.io** (all 17 crates,
> 2026-12-21). npm / PyPI / Docker Hub and other registries are not
> published yet.
> Known limits are listed plainly [below](#honest-status--limits).

### Proof, at a glance (2026-12-21)

| Claim | Evidence | Honest boundary |
|---|---|---|
| Schema evolution with old + new clients live | Automated §27 demo + Compatibility Fabric tests | — |
| All 17 Rust crates published | crates.io, v0.1.0, 2026-12-21 | Other registries not yet published |
| Full CI green | GitHub Actions CI #47, all 16 jobs, 8m34s | — |
| Memory after lazy versions | 1M rows RSS **2,873 MiB → 540 MiB** | Metadata still RAM-resident |
| 10,000,000-row load | GitHub Actions: RSS 7,129,920 kB, disk 4,725 MiB, 5,258 s | Full green load+reopen+count run **not yet proven** |
| Two real devices | Phone primary → VM standby over Tailscale, row replicated | 2 devices, async, no Raft failover proof |
| First real app | Arabic RTL e-commerce store on embedded Vazi, 19/19 e2e checks | On-phone run pending owner verdict |

**Contents:** [Problem](#the-problem) · [Central idea](#the-central-idea) ·
[Architecture](#architecture) · [Features](#features) ·
[Quickstart](#quickstart) · [SDKs](#sdks--honest-status) ·
[Benchmarks](#measured-benchmarks) ·
[Honest status & limits](#honest-status--limits) ·
[Documentation](#documentation)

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
type change as a rewrite, and has no idea that a game's `score = 8450`
in V1 and `points = 84.50` plus a league in V2 are the same player's
standing.

## The central idea

VAZI makes schema evolution a first-class, database-enforced mechanism:

1. **Stable identity.** Every table and field gets a permanent
   `TableId` / `FieldId` / `CanonicalPropertyId` that is never reused. A rename
   keeps the identity; a type change keeps the identity. Records are keyed by
   `FieldId`, not by name.
2. **Immutable schema revisions.** Every DDL commits a new, fingerprinted
   schema revision. History is never rewritten; branches can diff and merge.
3. **Semantic transforms.** Moving between representations
   (`score BIGINT` ↔ `points DECIMAL` + `league`) is a declared, deterministic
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

Watch a game leaderboard evolve live — `score` becomes `points` + league
while the old app keeps writing, in English and Arabic (click a poster):

<p align="center">
  <a href="docs/assets/vazi-1-intro-en.mp4"><img src="docs/assets/vazi-1-intro-en-poster.jpg" alt="Vazi DB intro video (English, 0:30)" width="49%"></a>
  <a href="docs/assets/vazi-1-intro-ar.mp4"><img src="docs/assets/vazi-1-intro-ar-poster.jpg" alt="فيديو تعريفي بقاعدة فازي (بالعربية، 0:30)" width="49%"></a>
</p>

## Who is Vazi for — and who is it not for (yet)?

**A good fit today:** applications whose schema must evolve while old
versions stay in the wild — games with live leaderboards, mobile apps
with slow upgrade cycles, Arabic-first products that want Arabic
full-text search and Arabic error messages, embedded/single-node
deployments, and teams that want dangerous schema changes *proven* on
an isolated copy before they touch real data.

**Not yet:** multi-region automatic HA, very large analytical
workloads, or production use that needs registry-published packages —
v0.1.0 is pre-production (Rust crates on crates.io, other registries
pending); WAL replication is manual
failover, two-device async replication is proven over Tailscale
(phone primary → VM standby), while opt-in Raft consensus mode is
tested on local nodes but not yet proven across real
multi-device/multi-region deployments
(limits stated plainly in
[Honest status & limits](#honest-status--limits)). Each developer runs
their own instance and data; on a shared server, users/roles/grants
isolate applications from each other.

New here? Read [docs/GLOSSARY.md](docs/GLOSSARY.md) for the vocabulary,
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for how it is built, and
[docs/EXAMPLES.md](docs/EXAMPLES.md) to run something real.

## See it: one dataset, two schema versions

![Schema evolution: V1 and V2 clients on one VAZI dataset](docs/assets/schema-evolution.png)

The same mechanism with a shop's money column — the §27 demonstration,
which runs as an automated end-to-end test:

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
`vazi-server` (default VZP port 7654; HTTP/REST on 7655): handshake, authentication, database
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
knows that V1's `score` and V2's `points` are two representations of
the *same property* — identity is carried by the ID, not guessed from names.

**4. How transforms connect old and new.** A migration manifest declares the
transform pair once — forward `decimal(score) / 100`, inverse
`to_int_exact(points * 100)` — and VAZI verifies it (determinism, exact
round-trip property tests, overflow rules) before it ever serves. The
**compatibility runtime** then projects values through that transform on
every read and write: a V2 write of `91.25` points is stored canonically
and a V1 read returns `score = 9125`; a V1 write of `7300` reads back as
`73.00` points in V2.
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
- **Media storage**: images/audio/video directly in `BINARY` columns —
  a single 128 MiB value round-trips out of the box (records 256 MiB
  by default, configurable to 1 GiB; overflow-page chains, WAL-replay
  proven), plus **streaming blobs**: chunked upload/download sessions
  over HTTP with bounded per-request memory, CRC-32 verification,
  range/chunk reads, and Rust/TypeScript/Python streaming SDK APIs
  (128 MiB heavy round-trip proven; honest limits in
  [docs/MEDIA_STORAGE.md](docs/MEDIA_STORAGE.md))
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
  (a points update arrives as `score` for a V1 subscriber, and vice versa)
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
  consensus HA wired into `vazi-server`**: opt-in mode routes VZP, HTTP
  and PG-wire writes through Raft, followers forward to the leader,
  explicit transactions commit as atomic batches, reads use a
  quorum-confirmed barrier, and leader kill/failover, minority
  rejection, snapshot rejoin and multi-process restart are tested
  (limits stated in docs/CONSENSUS_HA.md)
- **Advanced multi-model/security SQL**: `VECTOR(n)` with exact
  cosine/L2/inner-product search and persisted vector-index metadata,
  graph traversal over edge tables, time-series bucketing/downsampling,
  document/JSON operations, row-level security policies, SQL
  schemas/namespaces with `search_path`, and SQL-bodied
  functions/procedures — all in the same storage/transaction/catalog
  system, with old catalogs still readable
- **Adaptive intelligence without mandatory external AI**: deterministic
  workload advisor recommends indexes, shard keys and hot/warm/cold
  tiers with EN/AR reasons; recommendations are advisory only and are
  never applied silently
- **Wave 2 (2026-12-20)**: sharding with online rebalancing,
  first-class leader–follower replication (sync ack only after standby
  confirm, registered standbys with per-database permissions, TLS/mTLS,
  manual promotion, replication audit), multi-database isolation,
  cost-based optimizer + vectorized execution + parallel joins + plan
  cache, vector ANN (IVF, measured recall), adaptive indexing, tiered
  storage, WAL compression/group commit, automatic schema impact
  analysis / migration planning / shadow migration / auto-rollback,
  branching+verification, unified multi-model queries, disk-full
  safety. Details + honest limits:
  [docs/DISTRIBUTED_REPLICATION.md](docs/DISTRIBUTED_REPLICATION.md),
  [docs/SHARDING_MULTI_DB_POOLING.md](docs/SHARDING_MULTI_DB_POOLING.md),
  [docs/QUERY_ENGINE.md](docs/QUERY_ENGINE.md),
  [docs/WAVE2_ANN_ADAPTIVE_TIERED_WAL.md](docs/WAVE2_ANN_ADAPTIVE_TIERED_WAL.md),
  [docs/BRANCHING_VERIFICATION.md](docs/BRANCHING_VERIFICATION.md),
  [docs/UNIFIED_MULTIMODEL.md](docs/UNIFIED_MULTIMODEL.md)
- Release engineering: full CI for all 10 SDKs + JDBC/ODBC + Docker
  ([docs/CI.md](docs/CI.md); run #47 passed all 16 jobs), production
  Dockerfile/compose, publishing metadata +
  checklist ([packaging/PUBLISHING.md](packaging/PUBLISHING.md)),
  Prisma runtime adapter (tested vs real server; real-Prisma check in CI)

**Production hardening (2026-12-21)** — five approved phases, see
[docs/ENGINEERING_REVIEW_2026-12-20.md](docs/ENGINEERING_REVIEW_2026-12-20.md),
[docs/LAZY_VERSIONS_DESIGN.md](docs/LAZY_VERSIONS_DESIGN.md),
[docs/LAZY_10M_ATTEMPT_2026-12-21.md](docs/LAZY_10M_ATTEMPT_2026-12-21.md)
- Security & integrity: non-loopback plaintext refused by default
  (TLS required), dual meta pages with generation+CRC recovery,
  Argon2id concurrency/rate limits, fault injection behind an
  off-by-default feature
- Memory & storage: **lazy versions** — version metadata only in RAM,
  row data fetched through the buffer pool; 1M-row RSS
  **2,873 MiB → 540 MiB**; bare `SELECT COUNT(*)` answered from MVCC
  metadata, no row materialisation
- Distributed: per-node Raft identity, pooled TCP transport with real
  mTLS, pre-vote/CheckQuorum, streaming snapshots, LSN replication
  with promotion checks, network sharding with SQL routing;
  **two-device proof**: a row written on a phone (Termux primary)
  appeared on a VM standby via Tailscale replication
- Scale proof: **10,000,000 rows loaded on GitHub Actions**
  (RSS 7,129,920 kB ≈ 6.8 GiB, disk 4,725 MiB, 5,258 s); the full
  green load+reopen+count run is not yet proven — stated plainly
- First real application: an Arabic RTL e-commerce store built on
  embedded Vazi only (Arabic FTS search, cart, cash-on-delivery
  orders, phone accounts, admin panel, live schema-evolution demo;
  19/19 end-to-end checks including restart persistence)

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

Arabic full-text search, time travel, branches and semantic unit types in
30 seconds — then run the real Star Hunter game built on Vazi like an
outside developer would (click a poster to play):

<p align="center">
  <a href="docs/assets/vazi-4-demo-en.mp4"><img src="docs/assets/vazi-4-demo-en-poster.jpg" alt="Try Vazi DB live demo (English, 0:30)" width="49%"></a>
  <a href="docs/assets/vazi-4-demo-ar.mp4"><img src="docs/assets/vazi-4-demo-ar-poster.jpg" alt="جرّب قاعدة فازي بنفسك (بالعربية، 0:30)" width="49%"></a>
</p>

Requires a Rust toolchain. External crates are used only for vetted
cryptography/TLS (see SECURITY.md); everything else is VAZI's own code.

```bash
cargo test --workspace        # 557 Rust tests passed + 2 ignored (Phase 5, 2026-12-21;
                              # 4 timing-sensitive failures in that local run, see docs/RELEASE_CANDIDATE.md)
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

A database directory's core files are `data.vazi` (pages) and `wal.log`
(write-ahead log); the server also keeps `users.vazi`, `tokens.vazi`,
audit/change-log sidecars and, when enabled, `tls/` certificates there.
Full install notes: [INSTALL.md](INSTALL.md).
On first start, `VAZI_ADMIN_PASSWORD` creates the `admin` user;
alternatively create users first with `vazi user create <data-dir>
<name> <role>` (password via `VAZI_USER_PASSWORD`).


### Platforms and terminals

The shipped `dist/` binaries in this folder are Linux binaries built and
tested on the build machine. Windows and macOS use the same Rust source and
Cargo commands; their release builds are configured in CI, but this folder
does not claim a locally tested Windows/macOS binary. Termux/Android binaries are built for aarch64 and **proven running
on a real phone** (2026-12-21 multi-host test).

#### Linux (bash/zsh) — built and tested here

```bash
cargo build --release --workspace
VAZI_ADMIN_PASSWORD='<choose-one>' ./target/release/vazi \
  server start --data-dir ./data --detach
VAZI_PASSWORD='<choose-one>' ./target/release/vazi \
  query --user admin "SELECT 1"
VAZI_PASSWORD='<choose-one>' ./target/release/vazi \
  connect --user admin --revision 1
./target/release/vazi demo
./target/release/vazi server stop --data-dir ./data
```

#### Windows (PowerShell) — source build; not locally tested here

Install Rust with `rustup`, open PowerShell in the project folder, then:

```powershell
cargo build --release --workspace
$env:VAZI_ADMIN_PASSWORD = "<choose-one>"
.\target\release\vazi.exe server start --data-dir .\data --detach
$env:VAZI_PASSWORD = "<choose-one>"
.\target\release\vazi.exe query --user admin "SELECT 1"
.\target\release\vazi.exe connect --user admin --revision 1
.\target\release\vazi.exe demo
.\target\release\vazi.exe server stop --data-dir .\data
```

#### Windows (WSL) — use the Linux commands inside the WSL distribution

```bash
cargo build --release --workspace
VAZI_ADMIN_PASSWORD='<choose-one>' ./target/release/vazi \
  server start --data-dir ./data --detach
VAZI_PASSWORD='<choose-one>' ./target/release/vazi \
  connect --user admin --revision 1
./target/release/vazi demo
./target/release/vazi server stop --data-dir ./data
```

#### macOS (Terminal) — source build; not locally tested here

```bash
cargo build --release --workspace
VAZI_ADMIN_PASSWORD='<choose-one>' ./target/release/vazi \
  server start --data-dir ./data --detach
VAZI_PASSWORD='<choose-one>' ./target/release/vazi \
  query --user admin "SELECT 1"
VAZI_PASSWORD='<choose-one>' ./target/release/vazi \
  connect --user admin --revision 1
./target/release/vazi demo
./target/release/vazi server stop --data-dir ./data
```

#### Termux / Android — proven on a real phone (2026-12-21)

```bash
pkg update
pkg install rust git
cargo build --release --workspace
VAZI_ADMIN_PASSWORD='<choose-one>' ./target/release/vazi \
  server start --data-dir ./data --detach
VAZI_PASSWORD='<choose-one>' ./target/release/vazi \
  connect --user admin --revision 1
./target/release/vazi demo
./target/release/vazi server stop --data-dir ./data
```

Android background-process limits may stop a detached server; keep Termux
in the foreground for a first test. Copy binaries into the Termux home
directory first — Android shared storage is mounted noexec.

### Connect from code

Start the server first (above). The examples below use the real SDK APIs in
`sdk/rust/examples/basic.rs`, `sdk/typescript/examples/basic.js`, and
`sdk/python/examples/basic.py`. Set `VAZI_PASSWORD` in the environment; do
not hard-code a real password in source control.

#### Rust SDK

```rust
use vazi_rs::{ConnectOptions, Value, VaziClient};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let password = std::env::var("VAZI_PASSWORD")?;
    let mut client = VaziClient::connect(
        ConnectOptions::new("127.0.0.1", 7654)
            .username("admin")
            .password(password)
            .schema_revision(1),
    )?;
    let result = client.query(
        "SELECT id, name FROM users WHERE id = ?",
        &[Value::Int64(1)],
    )?;
    println!("{:?}", result.rows);
    client.close()?;
    Ok(())
}
```

Run the checked-in example with:

```bash
VAZI_PASSWORD='<choose-one>' cargo run -p vazi-rs --example basic
```

#### TypeScript / Node.js SDK

```js
const { VaziClient, rowsAsObjects } = require('./sdk/typescript/index.js');

const client = await VaziClient.connect({
  host: '127.0.0.1',
  port: 7654,
  username: 'admin',
  password: process.env.VAZI_PASSWORD,
  schemaRevision: 1,
});
const result = await client.query(
  'SELECT id, name FROM users WHERE id = ?',
  [1],
);
console.log(rowsAsObjects(result));
await client.close();
```

#### Python SDK

```python
import os
import sys
sys.path.insert(0, "sdk/python")

from vazi import ConnectOptions, VaziClient

client = VaziClient.connect(
    ConnectOptions(
        host="127.0.0.1",
        port=7654,
        username="admin",
        password=os.environ["VAZI_PASSWORD"],
        schema_revision=1,
    )
)
result = client.query("SELECT id, name FROM users WHERE id = ?", [1])
print(result.rows)
client.close()
```

#### REST API

Create an API token for application traffic, then call `POST /v1/query` on
the HTTP port (default 7655):

```bash
curl -s http://127.0.0.1:7655/v1/query \
  -H "Authorization: Bearer $VAZI_API_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"sql":"SELECT id, name FROM users WHERE id = ?","params":[1],"revision":1}'
```

#### GraphQL

GraphQL is provided by the zero-dependency TypeScript integration. Start it
against the running Vazi HTTP API, then query the generated schema:

```bash
VAZI_USERNAME=admin VAZI_PASSWORD='<choose-one>' \
  node integrations/typescript/graphql-example.js

curl -s http://127.0.0.1:4000/graphql \
  -H "Authorization: Bearer $VAZI_API_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"query":"{ users(limit: 10) { id name } }"}'
```

The GraphQL type and field names are generated from the live catalog; use
introspection (`{ __schema { queryType { fields { name } } } }`) to see the
exact names for your tables.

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
| Go (`sdk/go`), Java (`sdk/java`), .NET (`sdk/dotnet`) | ✅ compiled and tested green in GitHub CI (run #3, 2026-12-20; latest green run #47, 2026-12-21) |
| Kotlin (`sdk/kotlin`) | ✅ green in GitHub CI (run #3, 2026-12-20; latest green run #47, 2026-12-21) |
| PHP (`sdk/php`), Swift (`sdk/swift`), Dart (`sdk/dart`) | ✅ green in GitHub CI (run #3, 2026-12-20; latest green run #47, 2026-12-21) |
| JDBC driver (`drivers/jdbc`) | ✅ green in GitHub CI (run #3, 2026-12-20; latest green run #47, 2026-12-21) |
| ODBC driver (`drivers/odbc`) | ✅ real VZP/1 C driver, 143-check direct-API harness green vs live server, and green in GitHub CI (latest green run #47, 2026-12-21) |
| ADO.NET provider (`sdk/dotnet/Vazi/AdoNet`) | ✅ implemented and green in GitHub CI (latest green run #47, 2026-12-21) |
| VS Code extension (`tools/vscode-vazi`) | 🟡 manifest/grammar validated, activation tested vs mock, `vsce package` OK; not loaded in a real VS Code host |
| Docker image / compose | ✅ Docker job green in GitHub CI (latest green run #47, 2026-12-21) |
| CI (`.github/workflows/ci.yml`) | ✅ run #47 passed all 16 jobs in 8m34s on 2026-12-21 (see docs/CI.md) |

## Measured benchmarks

Measured on the **shared build VM** — order-of-magnitude figures,
**not** competitive claims. A matched SQLite comparison, concurrent
soak, and fault-injection expansion were rerun after the Advanced
Evolution integration with release binaries built from this tree:
SQLite was faster on every matched workload in that setup (embedded
SQLite vs Vazi server over loopback; asymmetry and full numbers in
[benchmarks/COMPARE_RESULTS.md](benchmarks/COMPARE_RESULTS.md)).
PostgreSQL/MySQL/TiDB/Cassandra/ClickHouse were not installed on the
VM, so no numbers are claimed for them. Methodology:
[docs/BENCHMARKING.md](docs/BENCHMARKING.md); soak:
[benchmarks/SOAK_RESULTS.md](benchmarks/SOAK_RESULTS.md); faults:
[benchmarks/FAULT_RESULTS.md](benchmarks/FAULT_RESULTS.md). Earlier
single-engine figures: [benchmarks/RESULTS.md](benchmarks/RESULTS.md).

| Metric | Measured (build VM) |
|---|---|
| Point read p50 / p95 (PK) | 11.8 µs / **14.2 µs** |
| Point write p50 / p95 (autocommit + fsync) | 136 µs / 168 µs |
| 1-row transaction throughput | **~14,928 txn/s** |
| Range scan, 10k rows | 112 ms |
| Compatibility overhead (pinned-old read, projected) | **+13.2%** vs new-revision read |
| Recovery reopen (43 MB WAL) | 2.0 s |
| RSS at 1M rows, lazy versions | **540 MiB** (was 2,873 MiB) |
| 10,000,000-row load (GitHub Actions) | 5,258 s, RSS 7,129,920 kB, disk 4,725 MiB |

Full hardening-phase measurements, including where SQLite and
PostgreSQL 16 were faster on the same machine:
[docs/PERFORMANCE_BENCHMARKS_2026-12-21.md](docs/PERFORMANCE_BENCHMARKS_2026-12-21.md).
The 10M figure proves the load; a full green load+reopen+count run
is not yet proven ([docs/LAZY_10M_ATTEMPT_2026-12-21.md](docs/LAZY_10M_ATTEMPT_2026-12-21.md)).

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
audit rotation, chunked resumable migration backfill. Since
hardening Phase 1 (2026-12-21) plaintext on the wire is
**loopback-only by default** (non-loopback bind without TLS refuses
to start; explicit `allow_insecure_plaintext_remote` override only),
while **encryption at rest remains opt-in — plaintext at rest is
still the default**. See [SECURITY.md](SECURITY.md) and the full
honest list in [docs/LIMITS.md](docs/LIMITS.md).

What is **not** there yet, claimed nowhere (full list:
[docs/LIMITS.md](docs/LIMITS.md); RC status:
[docs/RELEASE_CANDIDATE.md](docs/RELEASE_CANDIDATE.md)):

- **Memory ceiling**: lazy versions are implemented — version
  metadata only in RAM, data via the buffer pool; 1M-row RSS
  **540 MiB** (was 2,873 MiB). Metadata/indexes are still
  RAM-resident (≈0.45 KiB/row slope), so very large tables still
  need proportional RAM. A 10,000,000-row load completed on GitHub
  Actions (RSS 7,129,920 kB, disk 4,725 MiB, 5,258 s); the full
  green load+reopen+count run is **not yet proven**
- **Multi-host**: two-device async replication is proven (phone
  primary in Termux → VM standby over Tailscale, 2026-12-21).
  Raft failover across real machines, multi-region and WAN proof
  remain unproven; see docs/MULTI_HOST_TEST_PLAN.md
- **Blobs/PITR bounds**: streaming blobs are inside full/hot backup
  and PITR since hardening Phase 5, but incremental backups and WAL
  archives still exclude them, and they are not replicated by
  consensus; PITR goes
  to a target LSN (not wall-clock time), not before the base
  backup, with RPO bounded by the WAL-archive interval (default
  60 s)
- **No CRL/OCSP** revocation checking for TLS; no LDAP/OIDC/KMS;
  no external security audit yet
- WAL-shipping standby remains manual-failover with no automatic
  fencing. Opt-in Raft consensus mode is wired into `vazi-server`
  write paths and tested with local in-process and multi-process
  nodes, but real multi-device/multi-region deployment, long-duration
  partition testing, and production operations proof remain external.
  Streaming blob files are node-local: they are not replicated by
  consensus, not in hot backups, and blob mutations are refused in
  consensus mode rather than allowed to diverge
- Transactional DDL has no DDL isolation (other sessions can see
  uncommitted catalog changes); see FEATURE_STATUS
- One logical database per server process/cluster. SQL
  schemas/namespaces, row-level security, and SQL functions/procedures
  are implemented with documented limits; distributed transactions
  across independent databases/clusters and automatic sharding/
  rebalancing across real machines are not claimed
- PostgreSQL wire is a documented subset (docs/PG_COMPATIBILITY.md):
  extended protocol/COPY/LISTEN-NOTIFY/catalog subset implemented;
  md5/SCRAM auth impossible against Argon2id, catalog joins and
  psql \d unsupported
- GitHub CI run #47 passed all 16 jobs (2026-12-21); registry
  publishing beyond crates.io still needs Ibrahim's accounts
- **v0.1.0 Rust crates are published on crates.io** (17/17,
  2026-12-21); other registries still need Ibrahim's accounts — see
  [packaging/PUBLISHING.md](packaging/PUBLISHING.md)

Fuzzing: a deterministic mutation fuzz harness (`fuzz/`, see
[fuzz/README.md](fuzz/README.md)) covers the SQL parser, the VZP/1
frame parser, record/value encoding and the WAL codec, with
round-trip/idempotence property checks and a corpus of regression
seeds. It is mutation fuzzing, not coverage-guided fuzzing, and its
known recursion caps are documented there.
`.github/workflows/fuzz-audit.yml` adds short fuzz + `cargo audit`
on pull requests and a longer weekly/manual run (uploaded to GitHub
2026-12-21, together with the updated `ci.yml` and `bench-10m.yml`).

## Documentation

**Start here**

| Document | Contents |
|---|---|
| [INSTALL.md](INSTALL.md) | Install and run: Linux, Windows PowerShell/WSL, macOS, Termux |
| [docs/GLOSSARY.md](docs/GLOSSARY.md) | Terms in plain English + Arabic |
| [docs/EXAMPLES.md](docs/EXAMPLES.md) | Runnable examples index (game, quickstart, SDKs, integrations) |
| [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md) | Troubleshooting and FAQ |
| [docs/LIMITS.md](docs/LIMITS.md) | Known limits, plainly: memory ceiling, multi-host proof, blobs/PITR, security defaults |
| [docs/RELEASE_CANDIDATE.md](docs/RELEASE_CANDIDATE.md) | Release-candidate gates and status |
| [docs/ENGINEERING_REVIEW_2026-12-20.md](docs/ENGINEERING_REVIEW_2026-12-20.md) | Engineering review that drove the five hardening phases |
| [docs/LAZY_VERSIONS_DESIGN.md](docs/LAZY_VERSIONS_DESIGN.md) | Lazy versions: 1M-row RSS 2,873 MiB → 540 MiB |
| [docs/LAZY_10M_ATTEMPT_2026-12-21.md](docs/LAZY_10M_ATTEMPT_2026-12-21.md) | 10,000,000-row load evidence and honest boundary |
| [docs/PERFORMANCE_BENCHMARKS_2026-12-21.md](docs/PERFORMANCE_BENCHMARKS_2026-12-21.md) | Measured comparison vs SQLite / PostgreSQL 16 |
| [docs/MULTI_HOST_TEST_PLAN.md](docs/MULTI_HOST_TEST_PLAN.md) | Two-device replication proof and remaining gaps |

**Guides**

| Document | Contents |
|---|---|
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | Architecture deep dive: layers, crate map, request flow, limits |
| [docs/SCHEMA_EVOLUTION.md](docs/SCHEMA_EVOLUTION.md) | Revisions, stable identity, transforms, rename walkthrough |
| [docs/MIGRATION_EXAMPLES.md](docs/MIGRATION_EXAMPLES.md) | Migration manifests and lifecycle walkthroughs |
| [docs/EVOLUTION_FABRIC.md](docs/EVOLUTION_FABRIC.md) | Compatibility Fabric, Verified Evolution Gate, Privacy Data Twin, Coordinator |
| [docs/ADVANCED_EVOLUTION_SPEC.md](docs/ADVANCED_EVOLUTION_SPEC.md) | Advanced Engineering Evolution specification and honest phase status |
| [docs/BENCHMARKING.md](docs/BENCHMARKING.md) | Benchmark methodology, comparator availability, soak/fault proof |
| [docs/SQL_REFERENCE.md](docs/SQL_REFERENCE.md) | SQL surface, semantic types, search/geo/TTL, honest limits |
| [docs/MEDIA_STORAGE.md](docs/MEDIA_STORAGE.md) | Images/audio/video in the database (128 MiB values) |
| [docs/SECURITY_GUIDE.md](docs/SECURITY_GUIDE.md) | Practical hardening: users, grants, TLS, encryption, audit |
| [docs/OPERATIONS.md](docs/OPERATIONS.md) | Running, backup/restore/PITR, audit, crash recovery |
| [docs/OBSERVABILITY.md](docs/OBSERVABILITY.md) | Health, metrics, diagnostics, slow queries, alerts |
| [docs/REPLICATION.md](docs/REPLICATION.md) · [docs/CONSENSUS_HA.md](docs/CONSENSUS_HA.md) | WAL standby + manual failover; Raft-style consensus |
| [docs/PARALLEL_QUERY.md](docs/PARALLEL_QUERY.md) | Parallel scans/aggregations, measured |
| [docs/EMBEDDED.md](docs/EMBEDDED.md) | Same engine in-process |

**Reference**

| Document | Contents |
|---|---|
| [docs/VZP_PROTOCOL.md](docs/VZP_PROTOCOL.md) | Native VZP/1 wire protocol |
| [docs/HTTP_API.md](docs/HTTP_API.md) · [docs/openapi.yaml](docs/openapi.yaml) | REST + WebSocket API |
| [docs/PG_COMPATIBILITY.md](docs/PG_COMPATIBILITY.md) | PostgreSQL-wire subset, honestly scoped |
| [docs/STORAGE_FORMAT.md](docs/STORAGE_FORMAT.md) | Pages, WAL, on-disk format |
| [docs/DEVELOPER_TOOLS.md](docs/DEVELOPER_TOOLS.md) | Codegen, import, project generator |
| [docs/INTEGRATIONS.md](docs/INTEGRATIONS.md) | SDK/driver/integration status matrix |
| [docs/CI.md](docs/CI.md) · [packaging/PUBLISHING.md](packaging/PUBLISHING.md) | CI workflows; publishing readiness and checklist |

**Project records**

| Document | Contents |
|---|---|
| [docs/FEATURE_STATUS.md](docs/FEATURE_STATUS.md) | Honest phase-by-phase feature record and limits |
| [SPEC.md](SPEC.md) | Specification summary and its provenance |
| [CHANGELOG.md](CHANGELOG.md) · [CONTRIBUTING.md](CONTRIBUTING.md) · [SECURITY.md](SECURITY.md) | Changes, contribution rules, security policy |

## Licence

Apache-2.0 — see [LICENSE](LICENSE).
