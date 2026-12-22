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

## Server wiring (`vazi_server::shard_wiring`)

The router is wired into the server's client path. All three
frontends (VZP, HTTP query/transactions, PostgreSQL-wire) funnel
through `Shared::execute_routed`, which routes statements on
declared sharded tables through a per-session
`ShardRouterSession` when routing is configured, and executes
everything else locally exactly as before. With no shard config,
behaviour is unchanged.

Deployment is the same binary in two roles (they can coexist in
one process):

- **Shard node**: `shard_node_id` + `shard_node_listen`
  (CLI `--shard-node-id/--shard-node-listen`, env
  `VAZI_SHARD_NODE_ID/VAZI_SHARD_NODE_LISTEN`) serves the
  server's primary database as a shard-node SQL endpoint; the
  epoch fence persists in `<data_dir>/shard-fence.txt`.
- **Coordinator**: `shard_members = node-a=host:port,...` +
  `shard_num_shards` (fixed for the cluster's lifetime, identical
  on every coordinator) enable routing; `shard_tables =
  users:id,orders:user_id` declares sharded tables;
  `shard_replication_factor`, `shard_epoch` (raise on every
  coordinator when membership changes so stale coordinators are
  fenced out), `shard_virtual_nodes`, `shard_rpc_timeout_ms`,
  `shard_max_scatter_rows`, `shard_allow_partial_scatter` tune
  it. The shared secret comes from `VAZI_SHARD_SECRET` or
  `shard_secret_file`, never the config file. Placement is the
  deterministic ring build, so coordinators with the same config
  derive the same map. `ServerHandle::shard_router()` exposes
  the router for runtime registration / map updates.

Semantics on the client path:

- A client `CREATE TABLE` for a declared table broadcasts to
  every member and records the column order/types (enabling
  column-list-less INSERT routing and PG parameter inference);
  `CREATE TABLE` for an undeclared name creates a local table.
  `DROP TABLE` broadcasts and keeps the declaration, so a later
  `CREATE TABLE` broadcasts again. `ALTER TABLE`/`CREATE INDEX`
  on declared tables broadcast.
- Statements referencing a declared table that cannot be routed
  (TRUNCATE, GRANT/REVOKE, CREATE VIEW/TRIGGER/POLICY over it,
  COPY as a SQL statement, EXPLAIN, DESCRIBE, JOIN/subquery
  mixing it with local tables, …) are refused with a specific
  error — never silently run against the coordinator's local
  database, which does not hold the sharded data. PG COPY
  FROM/TO STDIN routes row by row through the routed INSERT /
  SELECT path.
- Transactions: `BEGIN` opens a managed transaction (local
  engine transaction + shard-router session pinned by its first
  keyed statement). Reads may touch both sides; writes may
  touch only one side — the first write to the second side is
  refused (no 2PC between local and shard, nor across shards).
  Any statement error aborts the transaction (PostgreSQL
  semantics). The PG extended-protocol implicit batch uses the
  same managed transaction, so a failed batch rolls its shard
  writes back at Sync. Savepoints apply to the side that wrote;
  rolling back past the other side's writes is refused.
- Auth: authentication, per-database access and role checks run
  at the coordinator before routing, as for local statements.
  Table/column grants are *not* enforced on shard nodes (node
  sessions have no client identity), which is why GRANT on a
  sharded table is refused. Routing applies to the primary
  database only; extra named databases execute locally.
  Consensus mode and leader-follower replication are refused in
  combination with shard routing/node mode at startup.
- Degradation is surfaced: a routed outcome with unavailable
  owners or missing scatter shards appends a
  `WARNING: shard routing degraded: …` note to the result
  message (a PG NoticeResponse on the PG path) and logs it.
- Plaintext policy: a non-loopback member without a shared
  secret, or a non-loopback `shard_node_listen`, refuses to
  start unless `allow_insecure_plaintext_remote` is explicitly
  set (trusted private network); a non-loopback node listener
  always requires the secret. Even with the secret the channel
  is plaintext — startup logs that for remote members.

Proven by `crates/vazi-server/tests/shard_wiring.rs`: three node
servers + one coordinator over loopback, routing proven through
real HTTP, VZP (incl. protocol prepared statements and
BEGIN/COMMIT messages) and PG-wire (simple + extended protocol,
Describe, explicit transaction) clients, plus role enforcement,
cross-shard/local+shard transaction refusal, degraded-write
warning surfacing, config validation, and unchanged behaviour
when routing is off.

Honest limits, current as of the server wiring:

- **One coordinator map, derived from config.** The shard map is
  not Raft-replicated and there is no online rebalance through
  the server path yet: changing membership means updating
  `shard_members`/`shard_epoch` on every coordinator and
  restarting them (the library `update_map`/`fence_all_nodes`
  and WP-6 rebalance machinery are not driven by the server).
  Two coordinators with different configs are an operator error
  the epoch fence only partially contains.
- **No Raft per shard and no cross-shard transactions** (no 2PC);
  replicas are synchronous writes to reachable owners. This is
  not a Spanner/Cockroach-class distributed database.
- Shard-node channel is plaintext TCP with an optional shared
  secret — a gate on a trusted network, not encryption or
  per-node identity. Anyone holding the secret gets full SQL
  access to a node's database.
- Table/column grants, row-level policies, triggers and views
  over sharded tables are not supported (refused, see above);
  `SHOW TABLES` lists local tables only, while PG catalog
  queries also list sharded tables whose types were learned
  from a broadcast CREATE on this coordinator (a restarted
  coordinator relearns them on the next CREATE; PG parameter
  inference for sharded statements needs that). DROP INDEX on a
  sharded table is not
  routed. Isolation level of BEGIN is not propagated to nodes.
- Proven on loopback / multiple processes on one host only; not
  multi-host tested.
