# VAZI DB — Advanced Engineering Evolution

Governing specification from Ibrahim, recorded 2026-12-20. This document
captures the specification as transmitted to the implementation team. It is
a target architecture and acceptance contract, not a claim that every item
is already implemented. Implementation status is tracked separately in
`docs/FEATURE_STATUS.md`, `GAP_AUDIT.md`, and the phase report for this wave.

## Rules

- Additions and development only; preserve existing functionality and old
  data compatibility.
- Inspect the code first. Distinguish implemented, partial, and missing.
  Do not reimplement what already exists.
- No mocks, placeholders, or simulated services presented as real.
- Every feature must be real and covered by unit, integration, and
  end-to-end tests as fitting, including fault injection where relevant.
- Documentation must match the code. Honest labels for partial work.
- Cargo tests, clippy, and SDK suites must stay green.
- No production-readiness claim before reliability, security, and scale
  tests prove it.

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
- multi-region gradually, with honest deployment limits (true
  multi-region proof requires real multi-device deployment).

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
SQLite where actually runnable in the test environment. Never fabricate
numbers. Reproducible methodology and honest environment labels are
required.

## Cross-cutting requirements

- Enterprise transactions and security: row-level security,
  multi-database isolation, SQL schemas/namespaces, stored
  procedures/UDFs, distributed transaction coordination.
- Privacy-Preserving Data Twin: formal differential privacy only if
  proven — privacy-budget composition and leakage testing required; no
  unproven mathematical claim.
- Production and ecosystem: multi-database server, connection pooling,
  PostgreSQL-wire compatibility, SDKs, platforms, Docker,
  metrics/tracing, soak and fault tests.
- Registry publishing, official trademark clearance, and real
  multi-device deployment remain external steps requiring Ibrahim's
  accounts/decisions and real infrastructure.

## Implementation status snapshot (2026-12-20 wave)

Implemented and tested in this wave: Raft wired into `vazi-server`
writes/reads/transactions; streaming blobs and streaming SDKs;
VECTOR exact search with persisted vector-index metadata; graph
traversal; time-series bucketing/downsampling; document operations;
row-level security; SQL schemas/namespaces/search_path; SQL
functions/procedures; deterministic adaptive advisor; Privacy Twin
composition accounting; matched SQLite benchmark, concurrent soak,
and expanded fault injection.

Partial or not claimed: automatic sharding/rebalancing and true
multi-region operation across real machines; distributed transactions
across independent databases/clusters; approximate vector pruning;
formal differential privacy; production-readiness at scale. These
require further implementation and/or real deployment proof and are
not presented as complete.
