# VAZI DB — Advanced Engineering Evolution

Governing specification from Ibrahim, recorded 2026-12-20: the
target architecture and acceptance contract for Vazi's advanced
evolution programme.

## Rules

- Additions and development only; preserve existing functionality and old
  data compatibility.
- Build on what already exists; do not reimplement it.
- Every feature is real and covered by unit, integration, and
  end-to-end tests as fitting, including fault injection where
  relevant.
- Documentation matches the code.
- Cargo tests, clippy, and SDK suites stay green.
- Reliability, security, and scale claims are backed by tests.

## Priorities

### 1. Engine, transaction, and storage correctness

Correctness of the storage engine, WAL/recovery, MVCC, isolation,
constraints, indexes, and crash behaviour comes before new surface area.

### 2. Real distributed database

Wire Raft into the `vazi-server` write path and grow toward a real
distributed database:

- replication, leader election, failover;
- sharding and rebalancing;
- configurable replication factor;
- snapshots and log compaction;
- split-brain prevention;
- add/remove nodes online;
- multi-region deployment across real devices.

### 3. Query and storage for huge loads

- cost-based optimizer (CBO);
- vectorized execution;
- parallel joins and aggregations;
- adaptive optimization and cardinality estimation;
- plan cache;
- distributed queries;
- streaming storage (including streaming large values/blobs);
- adaptive indexing;
- tiered storage.

### 4. Multi-model in one system

Document/JSON native, graph, vector storage and index, full-text search,
geospatial, and time-series — in the same storage, transaction, and index
system, not bolted-on separate engines.

### 5. Self-evolving schema and adaptive intelligence

Expand the self-evolving schema system (compatibility fabric, verified
evolution gate, coordinator) and add an adaptive intelligence layer that
does not require mandatory external AI services.

### 6. Production maturity and scientific benchmarking

Benchmark against PostgreSQL, MySQL, TiDB, Cassandra, ClickHouse, and
SQLite with reproducible methodology and environment labels on every
number.

## Cross-cutting requirements

- Enterprise transactions and security: row-level security,
  multi-database isolation, SQL schemas/namespaces, stored
  procedures/UDFs, distributed transaction coordination.
- Privacy-Preserving Data Twin: measurable epsilon budget with
  composition accounting and leakage testing, reported per run.
- Production and ecosystem: multi-database server, connection pooling,
  PostgreSQL-wire compatibility, SDKs, platforms, Docker,
  metrics/tracing, soak and fault tests.

## Delivered in this programme

Raft wired into `vazi-server` writes/reads/transactions; streaming
blobs and streaming SDKs; VECTOR exact search with persisted
vector-index metadata; graph traversal; time-series
bucketing/downsampling; document operations; row-level security;
SQL schemas/namespaces/search_path; SQL functions/procedures;
deterministic adaptive advisor; Privacy Twin composition
accounting; matched SQLite benchmark, concurrent soak, and
expanded fault injection. See [ARCHITECTURE.md](ARCHITECTURE.md)
and the topic guides for how each piece works.
