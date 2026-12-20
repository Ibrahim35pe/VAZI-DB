# VAZI Consensus HA (Raft-style replication)

Status: **implemented and tested** in `crates/vazi-consensus`
(in-process 3-node tests, snapshot/auth/membership/batch hardening
tests, and a multi-process test that kills the leader process and
adds a fourth process as a new member). This is engine-level
consensus replication of committed write entries — unlike
`docs/REPLICATION.md`, which remains a separate tooling-level row
shipper and is not superseded by this.

**Not wired into `vazi-server`.** The VZP/HTTP/PG server write
paths do not route through consensus yet; HA writes go through the
consensus node binary/client or the embedded `Node` API, and each
node's database must not be written to directly while it is a
cluster member.

## What it is

A cluster of VAZI nodes (3 or 5 voting members recommended;
single-server membership changes supported, see below). Each node
runs:

- a persistent Raft log (`<data-dir>/raft/raft-log.bin`, CRC-framed
  entries, fsynced before replication is acknowledged) holding the
  suffix after the latest snapshot, persistent `current_term` /
  `voted_for` (`raft-state.txt`), and state-machine snapshots
  (`<data-dir>/raft/snapshots/snapshot-<index>.snap`);
- a local VAZI database (`<data-dir>/db`) as the state machine.

One replicated entry = one SQL write statement, or one **batch**
of statements committed as a unit (multi-statement transaction:
`Node::propose_batch`, client `batch` command). A batch applies in
one local transaction on every node — if any statement fails, none
of them take effect, the entry still commits, and the error is
returned to the client. The leader appends the entry, replicates
it with AppendEntries, advances the commit index once a majority
of voting members has fsynced it (only current-term entries commit
by counting; a no-op entry appended on election commits prior-term
entries), applies it locally, and only then acknowledges the
client. Followers apply entries in log order as their commit index
advances. Applying a statement/batch and advancing the
applied-index watermark (`_vazi_consensus_applied`, a reserved
local table) happen in one local transaction, so restart replay
never applies a statement twice.

Leader election uses terms, one vote per term, the log up-to-date
rule, and randomised election timeouts (default 300–600 ms,
heartbeat 50 ms). Only voting members vote or campaign; learners
and removed nodes never disrupt the cluster with term bumps.
Followers that fall behind catch up via AppendEntries backtracking
with conflict hints, or via InstallSnapshot when the entries they
need have been compacted away. A leader that sees a higher term
steps down. Client writes/reads/membership changes sent to a
follower are forwarded to the known leader; with no known leader
the client gets a clear `not leader` error (with a leader hint
when one is known).

Reads are quorum-checked leader reads: the leader confirms it
still holds leadership with a heartbeat round acked by a majority
of members in its current term, waits until its applied index
covers the commit index, then executes the SELECT locally.

## Snapshots and log compaction

Every `snapshot_threshold` applied entries (default 1024; `0`
disables automatic snapshots, `--snapshot-threshold` /
`ClusterConfig::snapshot_threshold`), and on demand via
`Node::snapshot_now()`, a node snapshots its state machine at the
last applied index and discards the covered log prefix:

- SQL snapshot = consistent hot copy of the database directory
  (checkpoint under the engine lock via `fork_branch`) packed into
  one archive; the watermark table rides inside it.
- Snapshot envelope carries last-included index/term, the
  membership in effect at that index (with addresses), and a CRC32
  checksum over header + payload. Corrupt or truncated snapshots
  are rejected whole — on InstallSnapshot, and at startup (a
  corrupt snapshot that the remaining log does not cover makes
  startup fail closed with an explanatory error rather than
  silently rolling back committed state).
- The snapshot file is fsynced and renamed into place before the
  log is rewritten to the suffix, so a crash in between recovers
  from snapshot + full log. Restart recovery is snapshot + log
  suffix replay; if the state machine does not yet reflect the
  persisted snapshot (crash during install, wiped database), it is
  restored first.
- Retention keeps the newest `snapshot_retention` snapshots per
  node (default 3, `--snapshot-retention`).
- A follower whose next needed index is at/below the leader's
  snapshot index receives InstallSnapshot instead of entries. The
  follower verifies the checksum, persists the snapshot, restores
  the database by directory swap (superseded directory kept as one
  `<db>.pre-snapshot-*` sibling), retains any log suffix that
  agrees with the snapshot boundary, and resumes normal
  replication. This is also how a replacement node with wiped
  state rejoins.
- Snapshot transfer is a single frame: snapshots larger than the
  320 MiB frame cap cannot be transferred (chunked transfer is not
  implemented). Snapshots are materialised in RAM on both sides.
- Custom `Applier`s opt in via `snapshot()` / `restore()` /
  `applied_index()`; without them snapshots fail, the log grows
  forever, and lagging followers replay it in full (the node logs
  a warning when an automatic snapshot fails).

## Wire authentication

Set the same shared secret on every node and client —
`VAZI_CONSENSUS_SECRET` environment variable, `--secret-file PATH`,
or `ClusterConfig::with_secret` / `auth_key` when embedding — and
every RPC and response travels in an authenticated envelope:

- Key derived from the secret with Argon2id (fixed application
  salt; minimum secret length 16 characters — use a long random
  secret). The secret/key is never logged.
- Body sealed with ChaCha20-Poly1305 AEAD via the vetted
  `vazi-crypto` crate (RustCrypto): confidentiality + authenticity,
  stronger than HMAC-only. Envelope header (sender id, boot id,
  sequence, nonce) is bound as associated data, and the sender id
  must match the identity claimed inside peer RPCs.
- Responses are sealed the same way and must echo the request
  nonce inside the authenticated body, so a forged or replayed
  AppendEntries ack cannot manufacture a majority.
- Replay protection: per-sender monotonic sequence numbers with a
  1024-message sliding window per sender boot; a captured frame
  cannot be re-sent.
- Fail closed: plaintext frames to a keyed node, sealed frames to
  an unkeyed node, wrong-key and tampered frames are all rejected
  before dispatch. A cluster is therefore all-keyed or all-plaintext;
  rolling secret rotation is **not** supported (change the secret
  on all nodes/clients together during a maintenance window).
- There is no TLS and no per-node identity: anyone holding the
  shared secret is a full cluster peer/client (can propose writes
  and membership changes). AEAD nonces are random 96-bit; rotate
  the secret well before ~2^32 messages under one key. Auth does
  not replace VAZI server auth/grants/audit — writes still apply
  as the local embedded session (see Limits).

**Without a secret the wire is plaintext and anyone who can reach
a node's port can propose writes.** Node startup logs an explicit
`consensus_insecure_no_auth` warning in that mode. Run plaintext
only on a fully trusted network.

## Membership changes (single-server)

Add or remove **one** voting member at a time
(`Node::add_member` / `remove_member`, client `add-member ID ADDR`
/ `remove-member ID`). No joint consensus: safety comes from the
single-server rule — the previous config entry must be committed
before the next change is appended, so majorities of successive
configs always overlap. The leader must also have committed an
entry in its current term before changing membership.

Adding a node:

1. Start the new process as a learner: `--peers` lists the
   *existing* members and excludes itself. It does not campaign
   and cannot disrupt the cluster.
2. `client add-member 4 127.0.0.1:7704` (any node; forwarded to
   the leader). The leader replicates to it as a non-voting
   learner until it holds everything committed, then appends and
   commits the config entry. If catch-up times out, no config
   entry is appended and the cluster is unchanged; retry resumes
   catch-up.
3. The new config takes effect on each node as the entry
   replicates (addresses ride in the log entry and in snapshots,
   so future leaders can reach the new member).

Removing a node: `client remove-member 4`. The leader keeps
replicating to the removed node as a learner so it learns the new
config and stops campaigning; even if it never learns, members
reject its votes without stepping down. Removing the leader is
allowed — it steps down once the entry commits and the remaining
members elect a successor. Removing the last member is refused.

Limits: learner registration is leader-local (a new leader must
re-run `add-member` to resume a half-finished join); membership
changes are unavailable while no leader can commit (e.g. majority
down — removing dead members still needs a live majority of the
current config); on restart, persisted log/snapshot membership
wins over `--peers`, which should still be kept current.

## Running a 3-node cluster

```bash
cargo build --release -p vazi-consensus
export VAZI_CONSENSUS_SECRET='replace-with-a-long-random-secret'
PEERS=1=127.0.0.1:7701,2=127.0.0.1:7702,3=127.0.0.1:7703
./target/release/vazi-consensus-node node --id 1 --listen 127.0.0.1:7701 --peers $PEERS --data-dir /var/lib/vazi/node1 &
./target/release/vazi-consensus-node node --id 2 --listen 127.0.0.1:7702 --peers $PEERS --data-dir /var/lib/vazi/node2 &
./target/release/vazi-consensus-node node --id 3 --listen 127.0.0.1:7703 --peers $PEERS --data-dir /var/lib/vazi/node3 &

./target/release/vazi-consensus-node client --addr 127.0.0.1:7702 status
./target/release/vazi-consensus-node client --addr 127.0.0.1:7702 write "CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT)"
./target/release/vazi-consensus-node client --addr 127.0.0.1:7703 write "INSERT INTO t VALUES (1, 'x')"
./target/release/vazi-consensus-node client --addr 127.0.0.1:7701 batch "INSERT INTO t VALUES (2, 'y')" "INSERT INTO t VALUES (3, 'z')"
./target/release/vazi-consensus-node client --addr 127.0.0.1:7701 read  "SELECT * FROM t"
# Grow to 4 members:
./target/release/vazi-consensus-node node --id 4 --listen 127.0.0.1:7704 --peers $PEERS --data-dir /var/lib/vazi/node4 &
./target/release/vazi-consensus-node client --addr 127.0.0.1:7701 add-member 4 127.0.0.1:7704
```

Embedded use: `vazi_consensus::Node::start(ClusterConfig,
transport, Box::new(SqlApplier::open(db_dir)?))`, then
`node.propose(...)` / `node.propose_batch(...)` / `node.read(...)`
/ `node.add_member(...)` / `node.snapshot_now()`. The `Applier`
trait also allows non-SQL state machines over opaque entries;
`InProcessTransport` (with partition controls) is provided for
tests and embedded clusters, `TcpTransport` + `serve_tcp` for
multi-process clusters. Note `SqlApplier::db()` handles go stale
after a snapshot restore swaps the database directory — re-fetch
the handle instead of caching it across restores.

## Guarantees

- **No committed write lost** under crash faults of a minority of
  voting members, assuming fsync actually persists (see below): a
  write is acknowledged only after a majority fsynced it and the
  leader applied it, and any future leader must contain every
  committed entry (election restriction). Snapshot compaction only
  discards entries covered by a persisted, checksummed snapshot.
- **Single writer order**: all writes are totally ordered by the
  log; every node applies the same statements/batches in the same
  order. Batches are atomic on the SQL state machine.
- **Minority partitions cannot commit**: an isolated ex-leader's
  writes time out without advancing its commit index; its
  uncommitted entries are overwritten when it rejoins.
- **Deterministic apply**: replicated statements are validated on
  every node (single write statement per command; volatile
  functions such as `now()`, `gen_random_uuid()`, `random()`,
  sequences and advisory locks are rejected, including
  `DEFAULT now()`). A statement/batch the state machine rejects
  (e.g. duplicate primary key) commits in the log, fails
  identically on every node, advances the watermark, and returns
  an apply error to the client.
- **Reads** see every write acknowledged before the read started,
  provided the leader's quorum check passes (it fails with
  `leadership lost` if the leader has been deposed and a majority
  is reachable). This is a ReadIndex-style check, not a lease.
- **Authenticated wire** (when a secret is configured):
  unauthenticated, wrong-key, tampered and replayed frames —
  requests and responses — are rejected before dispatch.

## Limits — read before relying on this

- **Not wired into `vazi-server`** (see top). HA writes bypass
  VAZI server auth, grants and audit: they apply as the local
  embedded session. The shared secret is cluster-wide, not
  per-user authorisation.
- **No TLS, no secret rotation, no per-node identity.** AEAD
  envelope auth (above) is the wire security; TLS with client
  certificates is not implemented.
- **No pre-vote.** A partitioned *member* keeps incrementing its
  term; when it rejoins it forces one election round before the
  cluster settles. Safety is unaffected; availability blips
  briefly. (Learners/removed nodes never campaign.)
- **Single datacenter assumptions.** Election/heartbeat timeouts
  are tuned for low-latency networks. Cross-region latency will
  cause spurious elections; there is no WAN tuning, no follower
  reads, and no read leases.
- **Snapshot size/transfer limits.** Single-frame InstallSnapshot
  (320 MiB cap), whole snapshot in RAM, database-directory archive
  as payload. Very large databases need chunked transfer that
  does not exist yet. Taking a snapshot briefly blocks applies on
  that node while the database is copied.
- **fsync assumptions.** Durability relies on the OS/filesystem
  honouring `fsync` for the Raft log, state file, snapshots and
  the VAZI database WAL, on every node. `ClusterConfig.sync =
  false` disables Raft fsyncs and voids the durability guarantee
  on power loss (process-crash safety remains). The SQL apply path
  inherits VAZI's documented DDL crash window (catalog meta
  persists before the data transaction at COMMIT).
- **Ambiguous client outcomes.** A write/batch/membership change
  that times out or loses leadership mid-flight may still commit
  later, or may be overwritten. Clients must make retries
  idempotent (e.g. primary keys / `ON CONFLICT`) or read back
  before retrying. A membership timeout during learner catch-up
  appended nothing; a timeout after the config entry was appended
  is ambiguous — check `status` peers before retrying.
- **Throughput.** Every write is a majority-fsync round trip (up
  to 256 entries per replication RPC when catching up). Expect HA
  write latency, not single-node latency; there is no group-commit
  batching of concurrent client writes yet. `propose_batch` is the
  way to amortise one round trip over several statements.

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
- `tests/hardening.rs` — auto-snapshot compaction actually shrinks
  the log + retention bound; wiped follower catches up via
  InstallSnapshot and keeps replicating; restart from snapshot +
  suffix preserves state; corrupt snapshot rejected at startup;
  wrong-key node cannot vote/append/become leader/propose;
  plaintext, wrong-key, tampered, replayed and forged-leader
  envelopes rejected while correct-key writes succeed; membership
  add (learner catch-up) → write via new member → remove → re-add
  → leader kill with 4-member quorum → remove dead member; batch
  atomicity (success, PK-failure rollback, volatile-SQL rollback)
  verified on every node.
- `tests/multi_process.rs` — 3 `vazi-consensus-node` processes
  over TCP with `VAZI_CONSENSUS_SECRET` set; writes via follower,
  leader process killed, survivors elect a new leader, committed
  data readable, new writes commit; plaintext and wrong-secret
  clients rejected; a 4th process joins as learner, is added via
  `add-member`, and commits an atomic `batch` through the client.
- Wire/snapshot unit tests in `src/wire.rs` (envelope auth, replay
  window) and `src/snapshot.rs` (checksum, retention).
