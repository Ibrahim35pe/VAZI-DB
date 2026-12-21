# Sharding, Multi-Database, Pooling (wave 2A)

## Sharding — `crates/vazi-cluster`

A separate crate from `vazi-consensus`: consensus is Raft replication
of *one* database's log (every node holds the same data); sharding
partitions data *across* nodes. They compose later (a shard's replica
set could become a Raft group); today replicas are synchronous copies
maintained by this layer.

- Keys hash to one of `num_shards` fixed shards; shards are the unit
  of placement. Shards sit on a consistent-hash ring with virtual
  nodes (default 128/node): owners are the first
  `replication_factor` distinct nodes clockwise from the shard's ring
  position; owner[0] is primary. Adding a node remaps roughly 1/N of
  primaries (asserted in tests), not ~all of them as modulo hashing
  would.
- Placement is published as a `ShardMap` with a monotonically
  increasing **epoch**. Writes are stamped with the epoch they were
  routed by; each node fences at the highest epoch seen and rejects
  stale-epoch writes — the split-brain guard against a partitioned
  ex-primary still holding an old map.
- Each node is a real `VaziDb` in its own directory; records
  (key → bytes, versioned, tombstoned deletes) live in a
  `vazi_shard_kv` table written through the SQL engine, so node data
  is WAL-durable.
- **Online rebalance** (add/remove node, no downtime): compute plan
  (`plan_add_node`/`plan_remove_node`, side-effect free) → open a
  dual-write window (writes go to old ∪ new owners, stamped with the
  new epoch) → copy moved shards (version-checked, so a raced
  dual-write is never overwritten) → cutover (publish map, fence all
  nodes) → delete rows from ex-owners. Reads/writes serve throughout;
  tests write from inside the copy loop and from concurrent threads
  and assert zero lost writes.
- **Failure**: a down node is skipped; with RF ≥ 2 the first live
  replica is promoted and reads/writes continue. `recover_node`
  anti-entropy-syncs it (newest version wins) before it serves again.
  RF = 1 failure is a visible error, never silent.

Limits (honest): nodes are in-process `VaziDb` instances — the node
abstraction is the seam for a future network transport; there is no
cross-host RPC and no consensus on the shard map itself (one
coordinator owns it). Writes are synchronous to all live owners (no
quorum/async mode). Records are key→bytes; SQL-table-level sharding
builds on this routing/placement core later.

## Multi-database server isolation — `crates/vazi-server/src/multidb.rs`

One server process now serves the primary database (existing layout
untouched) plus extra named databases under
`<data_dir>/databases/<name>/`, each an independent `VaziDb` (own
catalog, WAL, schema revisions, sessions).

- Admin (admin role only), three equivalent routes:
  - SQL, intercepted by the server layer on VZP + HTTP query paths:
    `CREATE DATABASE [IF NOT EXISTS] name`,
    `DROP DATABASE [IF EXISTS] name`,
    `GRANT ACCESS ON DATABASE name TO identity`,
    `REVOKE ACCESS ON DATABASE name FROM identity`
  - HTTP: `POST /v1/databases {name}`, `DELETE /v1/databases/{db}`,
    `GET /v1/databases[/{db}]` list/detail all databases.
  - Rust: `ServerHandle::{create_database, drop_database,
    list_databases, grant_database_access, ...}`.
- Selection: VZP clients name the database in HELLO; HTTP
  query/transaction bodies accept `"database"`. Unknown names are
  rejected as before.
- Isolation/access: users and tokens stay server-global identities;
  access is scoped per database. The primary keeps historical
  behaviour (any authenticated identity); an extra database requires
  admin or an explicit grant for that identity name (persisted in
  `<data_dir>/database-grants.txt`). Table/column grants inside a
  database are unchanged.
- Drop refuses while sessions are active on that database and for
  the primary; the directory is deleted after unregistering.
  Extra databases reopen automatically on server restart.
- Consensus mode refuses extra databases (it replicates the primary
  only — extras would silently diverge per node), and the
  PostgreSQL-wire frontend serves the primary database only.

## Connection pooling — `sdk/rust/src/pool.rs`

Existing semantics preserved (max size, acquire timeout, PING
validation on checkout, rollback-on-return, discard). Added:

- `min_idle`: pre-warmed at construction (best effort) and
  replenished after discards/health checks.
- `idle_timeout`: evict long-idle connections, never below
  `min_idle`. `max_lifetime`: recycle old connections on
  checkout/return.
- `try_acquire()` (non-blocking), `health_check()` (PING all idle,
  discard dead, evict expired, replenish), `prewarm()`, `close()`.
- `metrics()`: idle/live/waiters, created/acquire/timeout/discard/
  validation-failure/evicted totals, peak live.
- Maintenance is lazy (on acquire/return/health-check, no background
  thread); call `health_check()` periodically for proactive eviction.


## Phase 3: network sharding + SQL routing (library surfaces)

- **`NetworkCluster` (`vazi-cluster`)** — shard owners are
  independent `vazi-shard-node` processes over TCP RPC
  (`--id/--dir/--addr`, optional shared secret via
  `VAZI_SHARD_SECRET`). The shard map is persistent on the
  coordinator's disk (`shard-map.vmap`, atomic + checksummed), so
  the epoch is monotonic across coordinator restarts, and an
  interrupted rebalance resumes from its persisted intent.
  Unreachable owners degrade writes (reported per owner); reads
  fail clearly rather than fabricating data.
- **SQL routing (`vazi_server::shard_router`)** — point routing by
  shard key, bounded scatter-gather with an explicit row cap,
  single-shard transactions, DDL broadcast, epoch fencing on
  every RPC. Cross-shard JOINs/transactions, unkeyed
  UPDATE/DELETE and scatter aggregates are refused with specific
  errors before anything is sent.

Honest limits, current as of Phase 3 integration:

- **One coordinator.** The shard map is locally persistent, *not*
  Raft-replicated; two coordinators on the same nodes are an
  operator error the epoch fence only partially contains.
- **No Raft per shard and no cross-shard transactions** (no 2PC);
  replicas are synchronous writes to reachable owners. This is
  not a Spanner/Cockroach-class distributed database.
- **Not wired into the server's client path yet.** `shard_router`
  is registered as a library module; there is no
  `ServerConfig`/CLI wiring and client statements are not routed
  through it today. The remaining integration steps are listed in
  the module header.
- Shard-node channel is plaintext TCP with an optional shared
  secret — a gate on a trusted network, not encryption or
  per-node identity.
- Proven on loopback / multiple processes on one host only; not
  multi-host tested.
