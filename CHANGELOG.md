# Changelog

## Unreleased — Production Hardening Phases 1-5 (2026-12-21)

All 17 Rust crates v0.1.0 were published on crates.io on
2026-12-21; other registries remain pending. Hardening phases:
(1) secure defaults (non-loopback plaintext refused), fault
injection behind an off-by-default feature, Argon2id limits,
index/snapshot race fix, dual meta superblock; (2) lock split so
readers do not wait on commit fsync, reopen 239s -> 1.7s at 100k
rows, incremental vacuum (memory ceiling remains: versions are
RAM-resident, ~2.9 KiB/row measured); (3) distributed identity/
mTLS transport, pre-vote/CheckQuorum, streamed snapshots, LSN
replication guards, network sharding + SQL routing — proven on
loopback/multi-process only, multi-host not yet proven; (4)
benchmark suite vs SQLite/PostgreSQL (100k/1M measured, 10M not
completed for VAZI due to the memory ceiling); (5) release
readiness: authorization fixes (TRUNCATE/CALL roles, change-feed
grant filtering), pre-auth DoS caps and default timeouts,
fail-closed OS randomness for secrets, KDF parameter caps,
invalid encryption-env keys now error instead of silent plaintext,
shard/consensus binaries refuse unauthenticated non-loopback
listen, streaming blobs included in full/hot backups with
checksums/encryption and partial PITR filtering, atomic restore
with format/version checks, frozen 0.1.0 backup fixture, value
decoder nesting cap (fuzz-found stack overflow), fuzz targets for
record/WAL encoding, fuzz+audit CI workflow file (to be uploaded
by the owner), cargo audit clean, docs/LIMITS.md, regenerated
SBOM, local Release Candidate with SHA-256 checksums. Phase 5
full test run: 557 passed, 4 timing-sensitive failures (3
replication loopback tests also failing on the pre-Phase-5 tree in
this environment, 1 pool test passing alone), 2 ignored.

## Earlier unreleased work

Advanced Evolution wave 2 (2026-12-20): sharding crate (consistent
hash, epochs/fencing, RF, online rebalance, replica promotion);
first-class leader-follower replication (sync ack after standby
confirm, async read replicas + lag, standby registry with identity +
per-database permissions, TLS/mTLS, manual promotion + rejoin,
replication audit); multi-database server isolation + grants; Rust
SDK pool improvements; cost-based optimizer, vectorized execution,
parallel hash joins, plan cache with schema invalidation; vector ANN
(IVF, recall@10 0.970 measured), adaptive indexing, tiered storage,
WAL compression + group commit; self-evolving impact analysis /
migration planning / shadow migration / auto-rollback /
recommendations; branching+verification and unified multi-model
proofs; disk-full corruption fix (fault injection 37/37, 120s soak
PASS); consensus timing hardening. Tests: 431 Rust passed, 0 failed,
2 ignored; clippy clean. Still external: registry publishing,
official trademark, multi-host deployment proof, fresh CI run.

Advanced Engineering Evolution wave (2026-12-20): Raft consensus wired
into `vazi-server` as an opt-in mode — VZP/HTTP/PG-wire writes route
through Raft, follower forwarding, quorum-barrier reads, explicit
transactions as atomic batches, actor/grant enforcement at proposal
and apply, leader failover/minority/snapshot-rejoin/multi-process
tests; streaming blob API with chunked upload/download sessions,
bounded memory, CRC-32, range/chunk reads and Rust/TypeScript/Python
streaming SDKs (128 MiB heavy round-trip proven); `VECTOR(n)` exact
search + persisted vector-index metadata, graph traversal, time-series
bucketing/downsampling, document operations, row-level security, SQL
schemas/namespaces/search_path, SQL functions/procedures, parsed-statement-cache/
stats visibility; deterministic adaptive advisor (index/shard-key/tier
recommendations, EN/AR, advisory only); Privacy Twin composition
accounting (basic/advanced/zCDP-style accounting only — still NOT
formal differential privacy); matched SQLite benchmark, 30 s concurrent
soak, and 26-case fault-injection expansion rerun on release binaries
from this tree (PostgreSQL/MySQL/TiDB/Cassandra/ClickHouse unavailable
on the VM, no numbers claimed). Tests after integration: 353 Rust,
21 TypeScript SDK, 20 Python SDK, clippy clean, heavy 128 MiB blob
test passed. Still external: registry accounts/publishing, official
trademark clearance, real multi-device/multi-region deployment proof,
and a fresh CI run for this wave after upload/push.

Feature sweep (2026-12-20): missing database features implemented and
tested — PostgreSQL wire extended protocol (Parse/Bind/Describe/
Execute/Close, binary params/results, portal suspension), COPY
STDIN/STDOUT, LISTEN/UNLISTEN/NOTIFY, CancelRequest, catalog subset
(information_schema + pg_catalog); real ODBC driver over VZP/1
(143-check harness vs live server; unixODBC manager load pending CI);
ADO.NET provider (compile proof pending CI); GraphQL relation fields,
subscriptions, persisted queries, exact BigInt strings; SQL window
frames + NTH_VALUE, statement/UPDATE-OF triggers, RETURN NULL,
FK SET DEFAULT, CREATE OR REPLACE TRIGGER/SEQUENCE, OBJECT and
LOCALDATE types, CTE column lists, RIGHT/FULL/CROSS/USING/NATURAL
joins, INTERSECT/EXCEPT, TRUNCATE, CTAS, INSERT DEFAULT VALUES,
UPDATE FROM / DELETE USING, TEMP tables, ALTER constraint/null/
default, aggregate FILTER/DISTINCT/string_agg/array_agg/bool_and/
stddev + GROUPING SETS/ROLLUP/CUBE, scalar function pack, ILIKE /
IS DISTINCT FROM / ANY / array subscript / bitwise, SELECT FOR
UPDATE/SHARE with NOWAIT/SKIP LOCKED, strict_group_by option, and
explicit errors instead of silently ignored SQL options; mTLS client
certificates, `vazi database rotate-key`, continuous WAL archiving
with multi-archive PITR restore, multi-process data-dir flock,
lease persistence across restart; Raft snapshots/log compaction,
AEAD-authenticated consensus wire, single-server membership changes,
atomic batches; SDK default max frame raised to 160 MiB for media;
Prisma generator emits literal @default. Tests: 309 Rust, 16 TS SDK,
14 Python SDK, 21 TS integrations, 7 Prisma adapter, 143 ODBC checks.
Still external/pending: registry publishing accounts, CI rerun for
PHP/Swift/Dart/Docker/Kotlin/JDBC/ADO.NET/unixODBC, real Prisma
Client, official Vazi trademark check, consensus wired into
vazi-server write path, schemas/namespaces, stored procedures, RLS.

Documentation completeness pass (2026-12-20): new professional guides —
docs/ARCHITECTURE.md (deep dive), docs/SQL_REFERENCE.md,
docs/SECURITY_GUIDE.md (practical hardening), docs/OBSERVABILITY.md,
docs/TROUBLESHOOTING.md (incl. FAQ), docs/GLOSSARY.md (EN+AR),
docs/EXAMPLES.md (index); schema-evolution walkthrough expanded;
OPERATIONS.md stale backup/audit/replication statements corrected;
CONTRIBUTING.md rewritten (crypto/TLS-only dependency rule, honesty
rules); README gained a "who is it for" section and a complete
documentation index. All README links and media references verified.

Rename (2026-12-20): **EVORA DB → Vazi DB** (فازي), Ibrahim's chosen
name after a preliminary check found EVORA crowded in software
(docs/TRADEMARK_PRELIMINARY.md; official trademark clearance for
Vazi still pending — the name remains temporary until then).
Crates `vazi-*`, CLI binary `vazi`, packages `@vazi/database` etc.,
env vars `VAZI_*`, protocol display name VZP/1. Compatibility kept:
legacy `EVORA_*` env vars are honoured as aliases at binary startup;
data files `data.evora`/`users.evora`/`tokens.evora` are migrated to
`.vazi` names on open; on-disk/wire magic bytes (`EVPG`, `EVP1`,
encryption headers/AAD, catalog/schema/compat headers, meta-blob
keys and sidecar filenames) are unchanged or read in both forms, so
pre-rename databases and clients keep working. Historical entries
below keep the EVORA name as written at the time.

Evolution wave (2026-12-20): Schema Compatibility Fabric, Verified
Evolution Gate, Privacy-Preserving Data Twin, Evolution Coordinator
(crates/evora-evolution, CLI + REST); parallel query execution with
measured benchmarks; Raft-style consensus HA crate; complete CI for all
10 SDKs + JDBC/ODBC + Docker + gated release workflow; production
Dockerfile/compose; publishing metadata + checklist for all registries;
Prisma runtime adapter; preliminary EVORA trademark check. Honest limits
in docs/EVOLUTION_FABRIC.md, docs/CONSENSUS_HA.md, docs/CI.md.

Gap-closure and feature waves after v0.1.0, all tested locally where
a toolchain exists (see docs/FEATURE_STATUS.md for honest status):

- Phase A engine depth: larger records, persistent indexes, FK/CHECK,
  subqueries/views and the other spec gaps from the gap audit.
- Phase B security/ops: Argon2id password hashing, TLS (rustls) on
  all listeners with self-signed dev certs and tls_require, grants,
  encryption at rest, hot/incremental/encrypted backups, monitoring.
- Phase C ecosystem: SDK pools/query-builders/WebSocket clients
  (Rust/Python/TypeScript), SQLAlchemy/Flask/FastAPI/Django and
  Express/Fastify/Drizzle integrations with real packages, window
  functions, triggers, transactional DDL, fault-injection tests,
  API Explorer, `evora init --framework`, VS Code extension validation.
- Phase D original features: compat check, semantic diff (EN/AR),
  AS OF REVISION time-travel, workload replay, translated change
  feed, branchable databases, data contracts, error hints, plain
  EXPLAIN, embedded docs, FTS/TTL/geo/materialized views.
- Phase E demo game: صيّاد النجوم (Star Hunter) web game built on
  EVORA DB as an external developer would, live schema evolution
  mid-game, developer friction report.
- Phases F/G/H: savepoints, sequences/identity/generated columns,
  UPSERT, cursors, COPY, ANALYZE, flashback, persistent FTS/geo,
  strict permissions, dump/restore, partitioning, collations,
  AT TIME ZONE, result limits, TTL sweeper; GraphQL layer, Prisma
  schema generator, SDK parity helpers, timed quickstart.
- Replication: WAL-shipping standby + manual failover; fuzz harness
  (param-overflow panic and parser nesting fixed).
- Release engineering: full GitHub Actions CI (Rust/TS/Python/
  integrations + first-compile jobs for Go/Java/Kotlin/PHP/.NET/
  Swift/Dart SDKs, JDBC, ODBC compile check, Docker build+smoke),
  gated release workflow (binaries, checksums, SBOM, draft GitHub
  Release; registry publishing manual-only), production Dockerfile
  + compose stack (server/studio/demo-game), complete publishing
  metadata for every registry, version-consistency script.
  Still NOT PUBLISHED anywhere; Docker image UNBUILT and the seven
  SDKs UNTESTED-NO-TOOLCHAIN until CI runs on Ibrahim's repo.

## v0.1.0 — 2026-12-19 (first release, NOT PUBLISHED to any registry)
Phases 0–13 built and tested on the build machine:
- Core semantic types + versioned encoding, stable FieldIDs (Phase 0)
- Page storage, heap, WAL + recovery, buffer pool, checkpoint, B+Tree (1)
- MVCC transactions, READ COMMITTED / REPEATABLE READ / SERIALIZABLE-lite (2)
- SQL engine: DDL/DML/SELECT/JOIN/GROUP BY/EXPLAIN over MVCC (3)
- Versioned schema revisions, branches, diff/merge (4)
- Semantic transformation engine with classification + reversibility checks (5)
- Multi-version compatibility runtime: revision-pinned sessions + leases (6)
- Migration engine: manifest lifecycle, backfill, drain/retire/rollback (7)
- EVP/1 protocol + server + auth/roles; Rust/TypeScript/Python SDKs (8)
- HTTP REST + WebSocket change feed + PG-wire frontend + integrations (9)
- SDK breadth sources (Go/Java/Kotlin/PHP/.NET/Swift/Dart, UNTESTED-NO-TOOLCHAIN),
  codegen, project generator, import tools, VS Code/Docker/CI configs (10)
- Developer Portal embedded at /portal (11)
- EVORA Studio admin UI embedded at /studio (12)
- Backup/restore/verify/list, WAL archive + PITR to target LSN, logical
  and schema-only export, persisted audit log + admin REST/CLI read,
  kill -9 crash test, measured benchmarks, release packaging (13)

Known limits are listed in docs/FEATURE_STATUS.md and
docs/FINAL_REPORT.md — notably no TLS, no replication, no encryption
at rest, in-memory indexes, one-page record limit.
