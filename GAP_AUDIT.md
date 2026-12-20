# Vazi DB — Gap Audit vs Specification v1.1 (2026-12-19)

> **CURRENT-STATUS BANNER (2026-12-20):** this audit is a historical
> record. Most gaps below were closed in later waves the same day
> (engine depth, Argon2id/TLS/grants/encryption, hot+incremental
> backup, tested ORM/framework integrations, original evolution
> features, parallel query, Raft consensus, Prisma adapter, media
> storage, first GitHub CI run). Read the closure updates in order
> and treat `README.md` + `docs/FEATURE_STATUS.md` latest sections
> as current; early verdicts/tables are superseded where a later
> update says so.

> **Rename note (2026-12-20):** the project was renamed EVORA DB →
> **Vazi DB** (فازي) before any registry publication, after a
> preliminary check found EVORA crowded in software. Official
> trademark clearance for Vazi is still pending
> (docs/TRADEMARK_PRELIMINARY.md). Compatibility: legacy `EVORA_*`
> env vars honoured as aliases, `data.evora`/`users.evora`/
> `tokens.evora` migrated on open, on-disk/wire magic bytes
> unchanged. See CHANGELOG.md.

Blunt audit requested by Ibrahim: what in the specification is actually
missing or partial, beyond TLS / replication / registry publishing.
Evidence is from the code tree at commit `2a6d502`, `docs/FINAL_REPORT.md`,
`docs/FEATURE_STATUS.md`, `docs/INTEGRATIONS.md`, `README.md`, and the
specification text (§§1–27 + start of §28; SPEC.md is a summary).

Legend: **TESTED** implemented+tested · **UNTESTED** implemented, never
compiled/run · **PARTIAL** works with real limits · **MISSING** not there.

## Verdict in one paragraph

The core engine and the central innovation are real and tested. The
ecosystem around it is much thinner than the spec: 7 of 10 SDKs have
never been compiled, almost all ORM/framework integrations do not exist,
several specified data types and SQL features are absent, security is
role-level only (no column permissions, no TLS, PBKDF2 not Argon2id),
backup is offline-only, and operational pieces (vacuum, overflow pages,
on-disk indexes, hot backup, multi-database server) are missing. Nothing
below was hidden in the repo docs — but it was not all said out loud.

## Phase A closure update (2026-12-19, same day)

Ibrahim approved closing every closable gap; Phase A (engine depth) is
done and tested — 146 Rust tests (was 132), clippy clean. Closed:
overflow pages (records ≤64 MiB then; raised 2026-12-20 to 256 MiB
default / 1 GiB hard cap for media storage — docs/MEDIA_STORAGE.md),
vacuum/GC + free-page reuse (SQL
`VACUUM`/API/CLI), persistent on-disk B+Tree indexes (validated load,
corruption quarantine + rebuild), composite PK/indexes, FOREIGN KEY
(RESTRICT/CASCADE/SET NULL) + CHECK, subqueries (IN/EXISTS/scalar,
correlated), UNION [ALL], CTEs, RETURNING, views, ARRAY/ENUM/INTERVAL/
TIMESTAMPTZ/FLOAT32/VARCHAR(n) column types, semantic Length/Weight/
Temperature/Duration field types with exact unit conversion, JSON
`->`/`->>`/json_extract. Still partial/missing from the Phase A list:
**DDL transactional** (not done), recursive CTEs, FK SET DEFAULT,
window functions, triggers; index keys >~8 KiB not persisted. Rows and
sections below are updated where Phase A changed the facts; everything
else (TLS, Argon2id, SDKs, publishing…) stands as audited.

## Phase B closure update (2026-12-19, same day)

Security/ops phase done and tested, using vetted external crates for
crypto/TLS only (argon2, chacha20poly1305, rustls+ring, rcgen,
zeroize; documented in SECURITY.md + SBOM). Closed: Argon2id PHC
password hashing with PBKDF2→Argon2id migration on login; TLS
(rustls) for VZP/REST/WS/PG-wire with BYO or self-signed dev certs
and verified-only clients (Rust/TS/Python SDKs + CLI; no insecure
mode); table/column GRANT/REVOKE permissions enforced in SQL + REST
(restricted-user model — pre-existing users keep role baseline, not
strict default-deny); ChaCha20-Poly1305 encryption at rest (pages +
WAL, opt-in, wrong-key/tamper fail closed, offline
encrypt/decrypt conversion); encrypted backups; hot backup while
the server runs (writers pause during copy); WAL-segment
incremental backup with restore-chain checks; CLI `server restart`,
`diagnostics`, `database create/list/encrypt/decrypt`,
`generate client`, `import status`; disk-space + WAL-health in
metrics/health; audit-log rotation; HTTP auth successes audited;
chunked resumable migration backfill with persisted cursor.
Still open/partial: mTLS, key rotation command, continuous WAL
archiving daemon, checkpoint-truncated incremental chains (fail
loudly, fresh full backup needed), backfill concurrent-write
re-projection, replication, and everything else below not named
here (7 untested SDKs, ORM/frameworks, publishing, Docker/CI,
trademark, DDL transactional, recursive CTEs, window functions,
triggers).

## Phase C closure update (2026-12-19, same day)

Ecosystem + remaining closable gaps, done and tested (commits
`5354ddb`, `13f5ea8`, `0a9eba0` + docs). Closed: window functions
(Postgres default frame; explicit frames rejected), recursive CTEs,
row triggers (BEFORE/AFTER, WHEN, SET NEW; no statement-level /
UPDATE OF / RETURN NULL), transactional DDL (rollback restores
catalog+schema; no DDL isolation, single owner, documented
mid-COMMIT crash window), fault-injection kill tests (WAL
fsync/checkpoint/backfill/migration activation) + property tests,
SDK connection pooling + query builders + Rust/Python WebSocket
change-feed clients, `vazi init --framework` scaffolds (7, each
run live), SQLAlchemy/FastAPI/Flask/Django-backend/Express/Fastify/
Drizzle integrations tested with real packages, Portal API Explorer,
`examples/` apps, real-browser test (10/10 DOM checks + screenshots,
Chrome for Testing — the VM Chromium refuses headless), VS Code
extension validation + vsce packaging (no real VS Code host),
Docker/compose/CI YAML validation (image still UNBUILT — no daemon;
CI never run), SDK/API throughput benchmarks (labelled VM numbers).
Still open: Prisma + the other ~25 frameworks (not faked),
7 SDKs + JDBC/ODBC UNTESTED-NO-TOOLCHAIN, registry publishing
(needs Ibrahim's accounts), Docker image build + CI run (needs a
daemon/runner), trademark check, replication/HA (future phase),
wss:// in Rust/Python WS clients.

## §3 — Product components (22 items)

| # | Component | Status | Evidence / gap |
|---|---|---|---|
| 1 | Independent engine | TESTED | crates/vazi-* own code, zero external crates |
| 2 | Native storage | PARTIAL | pages/WAL/buffer pool real; Phase A: overflow pages (≤64MiB then, 256MiB default since 2026-12-20), vacuum/compaction + free-page reuse, persistent on-disk B+Tree indexes; still single-process, no multi-database server (crates/vazi-storage) |
| 3 | Transaction manager | PARTIAL | MVCC + 3 isolation levels tested; SSI-lite not full SSI; DDL non-transactional; vacuum/GC added Phase A; single process |
| 4 | Versioned schema catalog | TESTED | crates/vazi-catalog, vazi-schema |
| 5 | Stable field identity | TESTED | FieldID/CanonicalPropertyId, rename without rewrite |
| 6 | Semantic transformation engine | PARTIAL | classification/graph/exact arithmetic tested; reversibility is sample-based, not proof; no WASM custom transforms |
| 7 | Schema compatibility runtime | TESTED | pinned sessions, leases, projection, §27 e2e |
| 8 | Migration execution engine | PARTIAL | lifecycle tested; one in-flight migration per head; backfill is one big transaction, not chunked/resumable |
| 9 | Version-aware query engine | PARTIAL | broad SQL subset; see §13 gaps below |
| 10 | Backup & recovery | PARTIAL | full backup/restore/PITR-to-LSN tested; **offline only**, no incremental, no hot backup, no continuous archiving, PITR not before base |
| 11 | AuthN/AuthZ | PARTIAL | users/roles/tokens tested; **no TLS**, PBKDF2 not Argon2id, no column permissions, no service accounts as such, no credential rotation |
| 12 | Native client protocol | TESTED | VZP/1 framed+CRC, prepared, streaming; no pipelining/multiplexing, prepared re-parsed per execute |
| 13 | Official SDKs | PARTIAL | Rust/TS/Python tested; **Go/Java/Kotlin/PHP/.NET/Swift/Dart UNTESTED** (never compiled) |
| 14 | SQL drivers + ORM | MISSING/PARTIAL | JDBC UNTESTED source; ODBC is a stub skeleton (connect/exec return SQL_ERROR); PG-wire minimal subset; ORMs mostly absent (see §15.3) |
| 15 | REST + WebSocket APIs | TESTED | 29 routes + OpenAPI, WS change feed; plain HTTP (no TLS); REST txns/leases in-memory only |
| 16 | Framework integrations | MISSING | only Express-style middleware (tested on plain Node) + untested FastAPI/Django examples; the other ~30 named frameworks absent |
| 17 | Developer CLI | PARTIAL | most commands real; missing: server restart, database create/list, diagnostics, generate client, import status (see §18) |
| 18 | Developer Portal | PARTIAL | embedded /portal, 11 pages, playground on real engine; no real-browser test; sandbox tables in the one DB, not isolated instance |
| 19 | Interactive SQL Playground | PARTIAL | real engine via REST; same sandbox limit as above |
| 20 | Admin Studio | PARTIAL | embedded /studio, live APIs; no browser test; tokens over plain HTTP |
| 21 | Docs + examples | PARTIAL | extensive docs; no top-level examples/ apps; SDK examples exist per language (7 untested) |
| 22 | Package distribution | MISSING | configs ready, **nothing published** (needs Ibrahim's accounts); Docker image never built; CI never run |

## §5/§14 — Semantic & data types

- TESTED: bool, int16/32/64, uint64, float64, decimal, text, binary,
  uuid, json, date, time, timestamp, money, percentage, email, phone,
  geo point. Phase A added as column types: **FLOAT32, VARCHAR(n) length
  enforcement (CHAR(n) = VARCHAR semantics), TIMESTAMPTZ, INTERVAL,
  ARRAY, ENUM**, and semantic **Length/Weight/Temperature/Duration**
  field types with exact unit conversion (temperature non-terminating
  results rounded to 10 fractional digits).
- MISSING: **OBJECT, LocalDate** as column types.
- PARTIAL: JSON path extraction exists (`->`/`->>`/json_extract) but no
  JSON indexing/GIN; decimal/money/percentage sortable keys now
  order-preserving across scales, geo equality-oriented.

## §11–§13 — Storage / transactions / query

- Phase A closed: on-disk B+Tree index pages (validated load, corrupt
  pages quarantined + rebuilt; keys >~8KiB not persisted), overflow
  pages (≤64MiB), vacuum/GC of old versions, free-page reclamation.
  MISSING: multi-process access, multi-database server (one database
  per process).
- SQL: Phase A closed **FOREIGN KEY (RESTRICT/CASCADE/SET NULL; no SET
  DEFAULT), CHECK, subqueries (IN/EXISTS/scalar, correlated), UNION
  [ALL], CTEs (materialised, non-recursive), RETURNING, views,
  composite PK/indexes**. MISSING: **window functions, triggers,
  recursive CTEs**. AVG returns DOUBLE; GROUP BY lenient.
- Planner PARTIAL: index selection + pushdown + hash join real; no
  cost/cardinality estimation, no join ordering search, no plan cache
  invalidation story. EXPLAIN ANALYZE numbers are real.
- Change log PARTIAL: crash window can lose a committed txn's events;
  DDL/backfill emit no events; retention unbounded.

## §15 — SDKs, drivers, ORM, frameworks, APIs, portal, tooling

- SDKs: 3/10 tested. **7 UNTESTED** (Go, Java, Kotlin, PHP, .NET,
  Swift, Dart) — source-complete, never compiled. No connection pooling
  in any SDK. Rust SDK has no WebSocket client. Python change
  subscription is polling only.
- Drivers: JDBC UNTESTED; **ODBC is a stub**; ADO.NET provider MISSING;
  PG-wire PARTIAL (simple query only, cleartext auth, no pg_catalog,
  extended protocol refused).
- ORM MISSING: Prisma, Drizzle, TypeORM, MikroORM, Django ORM,
  Tortoise, Hibernate, JPA, Exposed, GORM, Ent, Laravel Eloquent,
  EF Core, SeaORM, Diesel, Fluent — none exist. SQLAlchemy dialect
  UNTESTED source only. Query builder exists only for TypeScript
  (spec asked TS/Rust/Go/Python).
- Frameworks MISSING: Next.js, React, Vue, Nuxt, Svelte, Angular,
  NestJS, Fastify, Hono, Flask, Starlette, Spring, Ktor, Micronaut,
  Laravel, Symfony, ASP.NET, Axum, Actix, Rocket, Flutter, React
  Native, iOS — none. Express-style middleware PARTIAL; FastAPI/Django
  examples UNTESTED.
- APIs TESTED with limits above; Admin API exists via REST admin
  endpoints. OpenAPI present; VZP spec doc present.
- Portal PARTIAL: sections exist but thinner than §15.6 (no separate
  API Explorer, no versioned docs, search is client-side index).
- Tooling: codegen TESTED (10 langs, 3 compile-checked); init only
  TS/Python/Rust (spec: also frameworks); migration CLI real;
  **JetBrains IDE extensions MISSING**, VS Code extension UNTESTED
  (never loaded); Docker/devcontainer UNBUILT; import: CSV/JSON real,
  PG/MySQL/SQLite **dump-file subset only**, no live-source import,
  binary SQLite rejected.

## §16 — Security

- TESTED (Phase B): Argon2id PHC hashing + PBKDF2 migration on login;
  roles + table/column GRANT/REVOKE (restricted-user model); TLS
  (rustls) VZP/REST/WS/PG with verified clients; ChaCha20-Poly1305
  encryption at rest + encrypted backups (opt-in).
- PARTIAL: no per-database/schema permissions, no service-account
  model, no credential/key rotation command, no mTLS, session expiry
  via lease TTL only, WASM transformation sandbox missing.
- TESTED: audit log with size rotation, HTTP auth successes logged,
  rate limiting, request-size limits, token expiry/revoke.

## §17 — Backup & recovery

- PARTIAL as §3#10. Crash testing: kill -9 committed-prefix tested;
  fault injection at the spec's named points (before/after WAL flush,
  during backfill/checkpoint/migration activation) only partially
  covered. PITR by LSN only, not timestamp.

## §18–§19 — CLI & Studio

- CLI commands `server restart`, `database create/list`,
  `diagnostics`, `generate client`, `import status` added Phase B.
  `schema branch`/`migration create` exist. vazi.yaml validation
  exists; env vars partial (VAZI_URL etc. in SDKs).
- Studio PARTIAL: pages exist and are live; no browser-automation
  proof; plain HTTP.

## §20–§22 — Architecture, testing, performance

- Crate layout differs from spec (11 crates vs 24 named; merged, not
  missing function). Dependency rules broadly held.
- Testing: 146 Rust (Phase A; was 132) + 8 TS + 6 Python + 14 Node. MISSING: property-
  based test framework runs beyond transform samples, SDK conformance
  for 7 languages, framework/ORM test projects, portal link/example
  verification in a real browser, fault-injection suite.
- Benchmarks: measured 100k rows on build VM, single run; spec's
  reference environment (8 vCPU/32GB/NVMe/1M rows/100 clients) not met;
  no SDK/API throughput or pool-efficiency numbers.

## §23 — Operations

- PARTIAL: graceful shutdown, structured logs, config validation,
  disk-space + WAL-health monitoring in metrics/health (Phase B),
  server restart command (Phase B). MISSING: alerting, connection
  draining proof, background checkpoint daemon. Data-dir layout
  differs from spec (single dir).

## §25 — Definition of done (scored against spec text)

Not done: 7 SDKs tested, JDBC/ODBC working, declared ORM/framework
integrations, Docker built, IDE integration proven, portal API Explorer,
published packages, trademark clearance. (TLS, hot/incremental backup,
composite indexes, FK/CHECK, vacuum, overflow pages, on-disk indexes,
Argon2id, column permissions: done in Phase A/B.) Done and tested: engine core, stable
FieldIDs, immutable revisions, transforms+classification, multi-version
runtime, migration lifecycle, VZP, 3 SDKs + conformance, REST/WS/change
feed, CLI core, codegen, portal+playground, studio, backup/restore/PITR,
audit, crash recovery, measured benchmarks.

## Plan to close what is closable on this VM (no accounts/toolchains)

Phase A — engine depth: DONE 2026-12-19 (see closure update at top)
except DDL transactional, which remains open.
Phase B — security/ops: DONE 2026-12-19 (see closure update at top;
vetted crates used for crypto/TLS instead of own implementations).
Phase C — ecosystem on-VM (days): Rust/Python query builders, Rust WS
client, SDK connection pooling, init for more languages, examples/ apps,
portal API Explorer, fault-injection + property tests, benchmark suite
expansion. TLS needs a vetted stack: own TLS 1.3 implementation is
possible but high-risk; recommend waiting for crates.io access or
accepting a reviewed vendored implementation — do not hand-roll quietly.
Phase D — needs Ibrahim: registry accounts (crates.io/npm/PyPI/GitHub/
Docker Hub) to publish; toolchains/CI for Go/Java/Kotlin/PHP/.NET/
Swift/Dart SDK + JDBC/ODBC/framework tests (GitHub Actions on his repo
would close most of this); trademark check for "VAZI"; Docker build
via CI. Replication/HA remains a future phase by spec design.

## Phase D update (2026-12-20) — original features, additions only

Ibrahim asked for original VAZI-only features plus VAZI's own versions
of features other databases have, preserving everything existing. Shipped
and tested (`crates/vazi-sql/tests/phase_d.rs`, docs/PHASE_D.md):
compatibility report (EN+AR, live leases, verdict), semantic diff
--explain (EN+AR), schema time-travel `AS OF REVISION` + by timestamp
(schema over current data — historical row flashback still MISSING),
workload capture/replay vs draft, change feed translated to subscriber
revision, branchable databases (fork/discard/promote with backup),
data-quality contracts (report-only), self-describing EN+AR errors,
plain-language EXPLAIN AR/EN, embedded-mode docs+example, full-text
search (on-demand index, Arabic normalisation), TTL sweep, geo radius
search (scan), materialized views with revision-stamped refresh.
Still missing/partial, unchanged from above: historical row-value time
travel, persisted FTS/spatial indexes, generated columns, partial/
expression indexes, contract write-enforcement, background TTL sweeper,
plus every pre-existing gap not closed in Phases A–C (7 untested SDKs,
JDBC/ODBC, Docker unbuilt, CI unrun, registry publishing, trademark).

## Phase E update (2026-12-20) — external-developer game demo

An outside-developer build (playable game on the TS SDK + REST,
`examples/demo-game/`, 17-check E2E incl. browser screenshots)
confirmed the core schema-evolution promise through the public
surface with zero engine changes, and surfaced developer-experience
gaps now recorded in `docs/DEVELOPER_FRICTION.md`. Closed in-phase
(docs/SDK ergonomics only): stale quickstart facts, migration
default-quoting trap in docs, `rowsAsObjects()` SDK helper,
re-runnable SDK example. Newly documented open gaps: SQL surface
(`CASE`/`GREATEST`/`ON CONFLICT`/auto-increment missing, parse
errors don't name the unsupported construct), migration revision
numbers must be predicted by the manifest author, invented
`MONEY(XXX)` units pass DDL but fail transform backfill at stage
time with the root cause hidden during validation, derived added
columns are not maintained for old-client writes, and no
least-privilege app-user guidance. All pre-existing gaps above
(untested SDKs, JDBC/ODBC, Docker unbuilt, CI unrun, registry
publishing, trademark, replication/HA) remain unchanged.

## Next-wave closure update (2026-12-20, Phases F/G/H + ecosystem + replication)

Ibrahim: "لس في حاجات كثيره ناقصه كمل". Closed and tested (detail in
docs/PHASE_F.md): CASE + scalar functions, UPSERT, savepoints, sequences,
identity/SERIAL, generated columns, partial/expression/INCLUDE + JSON-path
indexes, prepared statements, cursors, COPY csv/tsv/json, ANALYZE stats +
EXPLAIN cost estimates + index-only scan label + EXPLAIN JSON, SET/SHOW,
statement timeout + cancellation, slow-query log, advisory locks, row
flashback AS OF TIMESTAMP, persistent FTS + geo grid indexes, strict
default-deny permissions mode, logical dump/restore round-trip, migration
dry-run on a branch, schema contract-test generation, per-field lineage,
semantic type registry, Arabic error catalog, connection limits,
`vazi demo`, range/list/default partitioning with routing + union select
+ update/delete fan-out, collations (ci/ar_ci/binary), AT TIME ZONE with
DST rules for documented zones, max_result_rows limit, background TTL
sweeper, GraphQL layer (zero-dep, live-tested), Prisma schema generator
(labelled; runtime adapter NOT claimed), SDK parity helpers
(nextRevision/app-user recipe/rowsAsObjects/timeouts), timed quickstart,
WAL-shipping read replica + manual failover (two-process tested, not
consensus HA — see docs/REPLICATION.md), SQL/VZP fuzz harnesses.

Still external/partial, honestly: registry publishing (Ibrahim's
accounts), 7 SDKs + JDBC/ODBC untested (no toolchains; CI closes),
Docker image unbuilt (no daemon), Prisma runtime adapter, trademark,
consensus HA, parallel query execution (not implemented), partition
uniqueness per-partition not global, flashback limited by VACUUM,
cursor snapshot semantics, collation display normalisation.

## Final-wave closure update (2026-12-20, remaining items + Evolution Fabric)

Ibrahim: "أضف دول بأعلى دقه برمجيه وعلميه إذ لم يوجد حاليآ" plus the
4-component Evolution Fabric specification (docs/EVOLUTION_FABRIC_SPEC.md).

Implemented and tested here: parallel query execution (identical-to-serial
results, measured benchmarks — docs/PARALLEL_QUERY.md); Raft-style consensus
HA crate (3 in-process + 3 real-process tests, leader kill, minority cannot
commit — fixed membership, no snapshots, not wired into vazi-server writes;
docs/CONSENSUS_HA.md); Schema Compatibility Fabric, Verified Evolution Gate,
Privacy-Preserving Data Twin (DP-style epsilon accounting, NOT formal DP),
Evolution Coordinator (crates/vazi-evolution, CLI + REST, 8 acceptance
tests; docs/EVOLUTION_FABRIC.md); complete CI workflows for all 10 SDKs +
JDBC/ODBC + Docker + gated release (docs/CI.md — first real run is on
Ibrahim's repo); production Dockerfile/compose with native entrypoint proof
(image still UNBUILT, no daemon here); publishing metadata for every
registry + version-consistency script + per-registry checklist
(packaging/PUBLISHING.md); Prisma runtime adapter tested 7/7 against a real
server (real-Prisma verification needs CI); preliminary VAZI trademark web
check (docs/TRADEMARK_PRELIMINARY.md — crowded name, keep temporary pending
official clearance).

Still genuinely external: registry publishing (Ibrahim's accounts + name
checks), first CI run on his repo (7 SDKs/JDBC/ODBC/Docker first
compilations), official trademark clearance, consensus membership
changes/snapshots and vazi-server write-path integration.


## Advanced Engineering Evolution update (2026-12-20)

This update supersedes the historical statements above where they say
consensus is not wired into `vazi-server`, streaming blobs do not
exist, or SQL schemas/RLS/stored procedures are missing.

Implemented and tested in this wave: opt-in Raft consensus mode in
`vazi-server` across VZP/HTTP/PG-wire writes with follower forwarding,
quorum-barrier reads, atomic transaction batches, failover/minority/
snapshot-rejoin/multi-process tests; streaming blob sessions and
Rust/TypeScript/Python streaming SDKs with a proven 128 MiB round-trip;
VECTOR exact search and persisted vector-index metadata; graph
traversal; time-series bucketing/downsampling; document operations;
row-level security; SQL schemas/namespaces/search_path; SQL
functions/procedures; deterministic adaptive advisor; Privacy Twin
composition accounting without a formal-DP claim; matched SQLite
benchmark, concurrent soak, and 26-case fault injection rerun on
release binaries from this tree.

Still partial/external, not claimed as complete: true multi-region
deployment and automatic sharding/rebalancing across real machines,
distributed transactions across independent databases/clusters,
approximate vector pruning, formal differential privacy proof,
registry publishing accounts, official trademark clearance, and a
fresh GitHub CI run for this wave after upload/push. PostgreSQL,
MySQL/MariaDB, TiDB, Cassandra and ClickHouse were not installed on
the build VM, so no comparative numbers are claimed for them.

## Wave 2 update (2026-12-20)
Closed here: sharding/rebalancing (local proof), first-class
leader-follower replication with registry/TLS/promotion/audit,
multi-database isolation, pooling, CBO/vectorized/parallel joins/
plan cache, vector ANN with measured recall, adaptive indexing,
tiered storage, WAL compression/group commit, impact analysis/
migration planning/shadow/auto-rollback, branching verification,
unified multi-model query, disk-full safety (fault 37/37).
Still partial/external: multi-host/multi-region proof, SQL-table
sharding, formal DP proof, registry publishing accounts, official
trademark clearance, fresh CI run for wave 2 after push.
