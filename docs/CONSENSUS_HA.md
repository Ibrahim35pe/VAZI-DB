# VAZI Consensus HA (Raft-style replication)

Status: **implemented and tested** in `crates/vazi-consensus`
(in-process 3-node tests + a 3-process test that kills the leader
process). This is engine-level consensus replication of committed
write entries — unlike `docs/REPLICATION.md`, which remains a
separate tooling-level row shipper and is not superseded by this.

## What it is

A fixed-membership cluster of VAZI nodes (3 or 5 recommended).
Each node runs:

- a persistent Raft log (`<data-dir>/raft/raft-log.bin`, CRC-framed
  entries, fsynced before replication is acknowledged) plus
  persistent `current_term` / `voted_for` (`raft-state.txt`);
- a local VAZI database (`<data-dir>/db`) as the state machine.

One replicated entry = one SQL write statement. The leader appends
the entry, replicates it with AppendEntries, advances the commit
index once a majority has fsynced it (only current-term entries
commit by counting; a no-op entry appended on election commits
prior-term entries), applies it locally, and only then acknowledges
the client. Followers apply entries in log order as their commit
index advances. Applying a statement and advancing the
applied-index watermark (`_vazi_consensus_applied`, a reserved
local table) happen in one local transaction, so restart replay
never applies a statement twice.

Leader election uses terms, one vote per term, the log
up-to-date rule, and randomised election timeouts (default
300–600 ms, heartbeat 50 ms). Followers that fall behind catch up
via AppendEntries backtracking with conflict hints. A leader that
sees a higher term steps down. Client writes/reads sent to a
follower are forwarded to the known leader; with no known leader
the client gets a clear `not leader` error (with a leader hint
when one is known).

Reads are quorum-checked leader reads: the leader confirms it
still holds leadership with a heartbeat round acked by a majority
in its current term, waits until its applied index covers the
commit index, then executes the SELECT locally.

## Running a 3-node cluster

```bash
cargo build --release -p vazi-consensus
PEERS=1=127.0.0.1:7701,2=127.0.0.1:7702,3=127.0.0.1:7703
./target/release/vazi-consensus-node node --id 1 --listen 127.0.0.1:7701 --peers $PEERS --data-dir /var/lib/vazi/node1 &
./target/release/vazi-consensus-node node --id 2 --listen 127.0.0.1:7702 --peers $PEERS --data-dir /var/lib/vazi/node2 &
./target/release/vazi-consensus-node node --id 3 --listen 127.0.0.1:7703 --peers $PEERS --data-dir /var/lib/vazi/node3 &

./target/release/vazi-consensus-node client --addr 127.0.0.1:7702 status
./target/release/vazi-consensus-node client --addr 127.0.0.1:7702 write "CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT)"
./target/release/vazi-consensus-node client --addr 127.0.0.1:7703 write "INSERT INTO t VALUES (1, 'x')"
./target/release/vazi-consensus-node client --addr 127.0.0.1:7701 read  "SELECT * FROM t"
```

Embedded use: `vazi_consensus::Node::start(ClusterConfig,
transport, Box::new(SqlApplier::open(db_dir)?))`, then
`node.propose(sql_bytes, timeout)` / `node.read(...)`. The
`Applier` trait also allows non-SQL state machines over opaque
entries; `InProcessTransport` (with partition controls) is provided
for tests and embedded clusters, `TcpTransport` + `serve_tcp` for
multi-process clusters.

## Guarantees

- **No committed write lost** under crash faults of a minority of
  nodes, assuming fsync actually persists (see below): a write is
  acknowledged only after a majority fsynced it and the leader
  applied it, and any future leader must contain every committed
  entry (election restriction).
- **Single writer order**: all writes are totally ordered by the
  log; every node applies the same statements in the same order.
- **Minority partitions cannot commit**: an isolated ex-leader's
  writes time out without advancing its commit index; its
  uncommitted entries are overwritten when it rejoins.
- **Deterministic apply**: replicated statements are validated on
  every node (single write statement; volatile functions such as
  `now()`, `gen_random_uuid()`, `random()`, sequences and advisory
  locks are rejected, including `DEFAULT now()`). A statement the
  state machine rejects (e.g. duplicate primary key) commits in the
  log, fails identically on every node, advances the watermark, and
  returns an apply error to the client.
- **Reads** see every write acknowledged before the read started,
  provided the leader's quorum check passes (it fails with
  `leadership lost` if the leader has been deposed and a majority
  is reachable). This is a ReadIndex-style check, not a lease.

## Limits — read before relying on this

- **Fixed membership.** No joint consensus / membership changes:
  adding, removing or replacing a node means starting a new cluster
  (or reusing a dead node's id and data directory). Cluster size is
  whatever `--peers` lists at startup on every node; all nodes must
  agree on it.
- **No log compaction or snapshots.** The Raft log grows forever
  and a fresh/empty node catches up by replaying the whole log.
  Long-lived clusters need external log management until snapshots
  land.
- **No pre-vote.** A partitioned node keeps incrementing its term;
  when it rejoins it forces one election round before the cluster
  settles. Safety is unaffected; availability blips briefly.
- **Single datacenter assumptions.** Election/heartbeat timeouts
  are tuned for low-latency networks. Cross-region latency will
  cause spurious elections; there is no WAN tuning, no follower
  reads, and no read leases.
- **No authentication, authorisation or TLS** on the peer/client
  wire. Anyone who can reach a node's port can propose writes.
  Run it only on a trusted network / behind a firewall or VPN.
  This path also bypasses VAZI server auth, grants and audit:
  writes apply as the local embedded session.
- **fsync assumptions.** Durability relies on the OS/filesystem
  honouring `fsync` for the Raft log, state file and the VAZI
  database WAL, on every node. `ClusterConfig.sync = false`
  disables Raft fsyncs and voids the durability guarantee on power
  loss (process-crash safety remains). The SQL apply path inherits
  VAZI's documented DDL crash window (catalog meta persists before
  the data transaction at COMMIT).
- **Ambiguous client outcomes.** A write that times out or loses
  leadership mid-flight may still commit later, or may be
  overwritten. Clients must make retries idempotent (e.g. primary
  keys / `ON CONFLICT`) or read back before retrying.
- **One statement per entry.** Multi-statement transactions are
  not replicated as a unit; each statement is its own entry and
  its own local transaction. Transaction control, SELECT, SHOW,
  EXPLAIN, `SET`, cursors, prepared statements, `VACUUM`, `COPY`
  and `ANALYZE` are rejected on the write path.
- **Not wired into `vazi-server`.** The VZP/HTTP/PG server write
  paths do not route through consensus yet; HA writes go through
  the consensus node binary/client or the embedded `Node` API, and
  each node's database must not be written to directly while it is
  a cluster member.
- **Throughput.** Every write is a majority-fsync round trip with
  one entry per AppendEntries batching window (up to 256 entries
  per replication RPC when catching up). Expect HA write latency,
  not single-node latency; there is no group-commit batching of
  concurrent client writes yet.

## Tests

```bash
cargo test -p vazi-consensus
```

- `tests/raft_cluster.rs` — 3 in-process nodes with real SQL state
  machines: election, leader + follower-forwarded writes,
  replication to all nodes, leader kill → new leader → no
  committed write lost, restarted node catch-up without duplicate
  apply, minority partition cannot commit + heal/converge,
  single-node cluster, apply-error and volatile-SQL rejection.
- `tests/multi_process.rs` — 3 `vazi-consensus-node` processes
  over TCP; writes via follower, leader process killed, survivors
  elect a new leader, committed data readable, new writes commit.
- Wire-format round-trip unit tests in `src/wire.rs`.
