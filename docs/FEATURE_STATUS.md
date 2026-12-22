# Vazi DB — Feature catalogue

Vazi DB is an independent Rust database engine whose schema evolves
while old and new clients keep running on the same data at the same
time. This catalogue lists what Vazi provides and what each part does.

## Engine and storage

- Own storage engine: 8 KiB slotted pages with CRC32 checksums, heap
  store, LRU buffer pool and B+Tree indexes on stable field identities.
- Write-ahead log with LSNs and fsync-on-commit, streaming WAL replay,
  and dual meta pages with generation + CRC protecting the catalog.
- Lazy versions: version metadata in RAM, row data fetched through the
  buffer pool. Bare `SELECT COUNT(*)` answers from MVCC metadata.
- Media in the database: `BINARY` values up to 128 MiB, records up to
  256 MiB by default (configurable to 1 GiB), and streaming blobs with
  chunked upload/download, CRC-32 verification and range reads.
  See [MEDIA_STORAGE.md](MEDIA_STORAGE.md).
- Checkpointing, incremental vacuum, tiered hot/warm/cold storage, WAL
  compression, group commit and disk-full safety.
  See [STORAGE_FORMAT.md](STORAGE_FORMAT.md) and
  [ARCHITECTURE.md](ARCHITECTURE.md).

## Transactions

- MVCC with READ COMMITTED, REPEATABLE READ and SERIALIZABLE isolation,
  no-wait locks, savepoints, advisory locks, statement timeout and
  cancellation, prepared statements and cursors.
- Transactional DDL with isolation: other sessions keep seeing the
  committed schema until the DDL transaction commits.
- Cross-shard transactions via two-phase commit: durable prepare at
  every participant, a durable coordinator decision log, idempotent
  resolution and crash recovery between phases.
  See [CROSS_SHARD_2PC_2026-12-22.md](CROSS_SHARD_2PC_2026-12-22.md).

## SQL

- Full DDL and DML with indexes (partial, expression, INCLUDE and
  JSON-path), UPSERT, RETURNING, joins, grouping, window functions,
  triggers, sequences, generated columns, partitioning, collations and
  time-zone handling. See [SQL_REFERENCE.md](SQL_REFERENCE.md).
- `EXPLAIN` / `EXPLAIN ANALYZE`, a cost-based optimizer with plan
  cache, vectorized execution and parallel joins.
  See [QUERY_ENGINE.md](QUERY_ENGINE.md) and
  [PARALLEL_QUERY.md](PARALLEL_QUERY.md).
- Semantic types — money, exact decimal, percentage, email, phone, geo,
  uuid, json, date/time — with unit conversions carried by the
  transform engine.
- Time travel with `AS OF REVISION` and row flashback
  `AS OF TIMESTAMP`.

## Schema evolution

- Immutable, fingerprinted schema revisions with branches, identity-based
  diff and merge, and plain-language semantic diffs.
- Deterministic semantic transforms with exact rational arithmetic and
  verified inverses: money minor↔major, unit conversions, concat/split,
  CASE, enum mapping and null handling.
- Compatibility runtime: revision-pinned sessions with leases, rename
  and type-change projection, added-column defaults for old clients and
  dropped columns still readable by old clients.
  See [SCHEMA_EVOLUTION.md](SCHEMA_EVOLUTION.md).
- Migration engine with declarative manifests, compatibility reports,
  workload capture and replay, branchable databases, data-quality
  contracts and per-field lineage.
  See [MIGRATION_EXAMPLES.md](MIGRATION_EXAMPLES.md).
- The four evolution modules — Schema Compatibility Fabric, Verified
  Evolution Gate, Privacy-Preserving Data Twin and Evolution
  Coordinator. See [EVOLUTION_FABRIC.md](EVOLUTION_FABRIC.md).

## Multi-model data

- Documents (JSON), graph traversal, time-series, vector search with
  ANN indexing, geo queries, Arabic full-text search and TTL expiry in
  one engine. See [UNIFIED_MULTIMODEL.md](UNIFIED_MULTIMODEL.md).

## Distributed

- Leader–follower replication with synchronous and asynchronous standbys
  and mTLS. See [DISTRIBUTED_REPLICATION.md](DISTRIBUTED_REPLICATION.md)
  and [REPLICATION.md](REPLICATION.md).
- Raft consensus with pre-vote, CheckQuorum, membership changes and
  streaming snapshots. See [CONSENSUS_HA.md](CONSENSUS_HA.md).
- Sharding wired into the server path across HTTP, VZP and
  PostgreSQL-wire, with epoch fencing and mTLS between coordinator and
  shard nodes. See [SHARDING_MULTI_DB_POOLING.md](SHARDING_MULTI_DB_POOLING.md)
  and [SHARD_MTLS_2026-12-22.md](SHARD_MTLS_2026-12-22.md).

## Security and privacy

- Argon2id password hashing, table/column/row permissions, audit log,
  encryption at rest and encrypted backups.
- TLS and mTLS for client and node channels, with certificate and
  hostname verification and CRL support.
  See [SECURITY_GUIDE.md](SECURITY_GUIDE.md) and
  [CLUSTER_MTLS_2026-12-22.md](CLUSTER_MTLS_2026-12-22.md).

## Access and tooling

- Ten SDKs — Rust, TypeScript, Python, Go, Java, Kotlin, PHP, .NET,
  Swift and Dart — all with TLS, plus JDBC and ODBC drivers.
  See [DEVELOPER_TOOLS.md](DEVELOPER_TOOLS.md) and
  [INTEGRATIONS.md](INTEGRATIONS.md).
- REST and WebSocket APIs, GraphQL, PostgreSQL wire protocol and the
  native VZP/1 protocol. See [HTTP_API.md](HTTP_API.md),
  [PG_COMPATIBILITY.md](PG_COMPATIBILITY.md) and
  [VZP_PROTOCOL.md](VZP_PROTOCOL.md).
- Embedded mode as a Rust library, a CLI, a developer portal and
  Studio. See [EMBEDDED.md](EMBEDDED.md) and [EXAMPLES.md](EXAMPLES.md).
- Observability: health checks, metrics, diagnostics, audit and
  slow-query logs. See [OBSERVABILITY.md](OBSERVABILITY.md) and
  [OPERATIONS.md](OPERATIONS.md).

## Packages

- All 17 Rust crates are published on crates.io at v0.1.0.
- The TypeScript SDK is published on npm as `@vazi/database`.
