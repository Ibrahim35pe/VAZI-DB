# VAZI Consensus HA (Raft-style replication)

Status: **implemented and tested** in `crates/vazi-consensus`
(in-process 3-node tests, snapshot/auth/membership/batch hardening
tests, and a multi-process test that kills the leader process and
adds a fourth process as a new member), and **wired into
`vazi-server`** as an opt-in consensus mode (3 in-process server
nodes in `crates/vazi-server/tests/consensus_server.rs`: follower
writes on HTTP/VZP/PG, read-your-writes, atomic transaction
batches, leader kill + failover, restarted-node catch-up,
minority cannot commit or serve stale reads). This is
engine-level consensus replication of committed write entries —
unlike `docs/REPLICATION.md`, which remains a separate
tooling-level row shipper and is not superseded by this.

Two ways to run it:

1. **`vazi-server` consensus mode** (recommended): every frontend
   write path (VZP, HTTP query/transactions, PG-wire) routes
   through Raft; see "Server integration" below.
2. **Standalone consensus node binary / embedded `Node` API**:
   HA writes go through the consensus client; each node's
   database must not be written to directly while it is a
   cluster member. Do not mix the two against one data
   directory.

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

## Server integration (`vazi-server` consensus mode)

Opt-in per node; non-consensus behaviour is unchanged. Config
file keys, `VAZI_CONSENSUS_*` environment variables, or CLI flags
(`--consensus-id/--consensus-listen/--consensus-peers/
--consensus-secret-file`):

```toml
consensus = true
consensus_id = 1
consensus_listen = "127.0.0.1:7701"
consensus_peers = "1=127.0.0.1:7701,2=127.0.0.1:7702,3=127.0.0.1:7703"
consensus_secret_file = "/etc/vazi/cluster-secret"
# consensus_timeout_secs = 10        # propose / read-barrier timeout
# consensus_snapshot_threshold = 1024
# consensus_snapshot_retention = 3
# consensus_sync = true              # false voids power-loss durability
```

The shared secret comes from `VAZI_CONSENSUS_SECRET` or
`consensus_secret_file`, never from the config file itself.
Without a secret the consensus wire is plaintext (startup logs
`consensus_insecure_no_auth`): trusted network only, anyone who
can reach the consensus port can propose writes.

**Layout.** In consensus mode the database lives in
`<data_dir>/db` and Raft state in `<data_dir>/raft`; users,
tokens, blobs, TLS material and the server audit log stay in
`<data_dir>` (node-local). A legacy single-node data directory
(database files at the top level) is refused with instructions
instead of silently starting an empty cluster database: move the
database files into `db/`, or start fresh and let the cluster
replicate/snapshot into the node. Every node must run the same
logical database name and (for encrypted databases) the same
at-rest key.

**Write routing.** VZP `QUERY`/`EXECUTE`, HTTP `POST /v1/query`
and REST transactions, and PG-wire `execute_sql` (simple and
extended protocol, COPY FROM STDIN) all route through one
router:

- *Autocommit writes* are checked deterministic (volatile
  functions rejected), role-checked, and grant-checked on the
  receiving node, then encoded with their bound parameters and
  the authenticated actor (`sql::encode_command`, SQL2 format —
  values travel as typed encodings, never inlined into SQL text)
  and proposed to the leader; followers forward. The client is
  acknowledged only after majority commit and leader apply, and
  receives the structured apply result (message, rows_affected,
  RETURNING rows with types). Apply errors keep their SQL error
  code.
- *Autocommit reads* run a ReadIndex-style barrier first
  (quorum-confirmed leader commit index, then wait for the local
  applied index to cover it) and execute locally with full
  fidelity — read-your-writes holds on any node, including the
  follower that took the write. A node that cannot prove its
  reads current (minority partition, no leader) fails the read
  instead of serving stale data. PG catalog/scalar queries
  barrier the same way outside transactions.
- *Explicit transactions* (VZP BEGIN, REST transactions, PG
  BEGIN, PG extended-protocol implicit batches) execute locally
  inside a local transaction — real results, constraint checks,
  read-your-writes, savepoints — while buffering the encoded
  writes. COMMIT rolls the local transaction back and proposes
  the buffer as one atomic Raft batch (all-or-nothing on every
  node); a failed statement aborts the transaction
  (PostgreSQL semantics). BEGIN itself barriers, so a minority
  node cannot even start a transaction it could not commit.
  DDL/GRANT inside an explicit transaction is rejected clearly;
  autocommit DDL replicates as its own entry and re-pins
  unpinned sessions to the new schema head.
- *Multi-statement strings* route statement by statement
  (parse-guided splitting; trigger bodies stay intact; `?`
  parameters renumber to `$n` so bindings are preserved).
- *Session-local state stays local*: TEMP tables (a replicated
  write referencing one is rejected), cursors, SET/SHOW,
  plain EXPLAIN, VACUUM/ANALYZE (physical layout/statistics of
  this node only), LISTEN/NOTIFY (this process only).
- *Rejected clearly, never silently local*: SQL-level
  PREPARE/EXECUTE/DEALLOCATE (use protocol-level prepared
  statements), server-path COPY (use PG COPY FROM STDIN),
  EXPLAIN ANALYZE of a write, volatile functions, schema
  migration lifecycle and evolution gate/client-registry
  endpoints, and blob uploads/deletes (blob chunks are
  node-local files; store replicated media in a `BINARY`
  column). Encoded commands/batches over ~300 MiB are rejected
  with a size error.

**Identity and grants.** The actor (authenticated user/token
name and admin flag) rides in the replicated command. Grants
are enforced twice: pre-proposal on the receiving node (an
EXPLAIN probe runs the same grant checker without executing)
and at apply time on every node under the actor identity, in
log order — so a grant change and a write it affects are ordered
deterministically. `current_user` therefore matches the actor
on every node. The watermark bookkeeping update applies as an
internal admin identity so restricted actors need no grant on
the reserved table. Legacy plain-SQL commands (consensus client
`write`/`batch`) carry no actor and apply as the embedded
session, unrestricted, exactly as before. The actor is asserted
by the proposer: the server fills it from its authenticated
identity, and anyone holding the cluster secret could assert
any actor — but they could already propose unrestricted legacy
writes, so the secret is cluster-admin either way.

**Users, tokens, audit are node-local.** Passwords/tokens are
not replicated: provision the same users (with the same roles)
on every node, or clients cannot authenticate on the node they
connect to. GRANT/REVOKE *are* replicated (they are SQL).
Server audit appends go to `<data_dir>` and survive snapshot
restores; SQL-layer audit entries inside the database directory
are node-local execution records.

**Snapshot restore and sessions.** InstallSnapshot swaps
`<data_dir>/db` and the server publishes the new database
handle; long-lived sessions re-open on their next query
(re-pinned to the schema head; TEMP tables/cursors/SET state
are lost) instead of reading the superseded copy. An open
transaction spanning a restore is aborted with a clear error.
`GET /v1/health` and `/v1/metrics` report a `consensus` object
(node id, role, term, leader, commit/applied indexes, peers).

**Joining a running cluster.** Start the new server with
`consensus_peers` listing the *existing* members and excluding
itself (it runs as a non-voting learner; its frontends forward
writes/reads to the leader), then add it with the consensus
client: `vazi-consensus-node client --addr <any node>
add-member <id> <host:port>`. Membership changes are not
exposed on the server frontends.

**Isolation honesty.** Transaction isolation is a local
snapshot plus apply-time checks, not distributed serializable:
two concurrent transactions on different nodes can both pass
local checks, and the loser's COMMIT then fails at apply (e.g.
duplicate key) with the whole batch rolled back; conflicting
updates without a constraint resolve last-writer-wins in log
order. A COMMIT that times out or loses leadership has an
unknown outcome (the batch may still commit) — same ambiguous
outcome rule as single writes below. PG extended-protocol
batches report CommandComplete per statement and surface a
failed Raft commit as an error at Sync, like a failed COMMIT
in PostgreSQL.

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
  `DEFAULT now()`). Parameterized commands (SQL2) carry typed
  parameter values and the authenticated actor; legacy plain-SQL
  commands from older logs/clients still apply unchanged. A
  statement/batch the state machine rejects (e.g. duplicate
  primary key, grant denial under the actor identity) commits
  in the log, fails identically on every node, advances the
  watermark, and returns an apply error (with SQL error code)
  to the client.
- **Reads** see every write acknowledged before the read started,
  provided the leader's quorum check passes (it fails with
  `leadership lost` if the leader has been deposed and a majority
  is reachable). This is a ReadIndex-style check, not a lease.
  Server reads use the same barrier (`Node::read_barrier`) and
  then execute locally, so they keep parameters, identity and
  typed rows; a minority node fails reads rather than serving
  stale data.
- **Authenticated wire** (when a secret is configured):
  unauthenticated, wrong-key, tampered and replayed frames —
  requests and responses — are rejected before dispatch.

## Limits — read before relying on this

- **Server integration limits** (see "Server integration"):
  users/tokens/audit/blobs are node-local; migration lifecycle,
  evolution gate and blob mutations are refused in consensus
  mode; DDL inside explicit transactions is refused; encoded
  commands/batches are capped at ~300 MiB; transaction
  isolation is local-snapshot + apply-time checks, not
  distributed serializable. Standalone consensus-client writes
  still bypass server auth/grants/audit and apply as the
  embedded session. The shared secret is cluster-wide, not
  per-user authorisation, and the replicated actor is asserted
  by the proposer (the server fills it from authenticated
  identity; secret holders are cluster-admin regardless).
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
cargo test -p vazi-server --test consensus_server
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
  window), `src/snapshot.rs` (checksum, retention) and
  `src/sql.rs` (SQL2 parameter/actor encoding, structured
  results, error-code round-trip, legacy decode).
- `crates/vazi-server/tests/consensus_server.rs` — 3 in-process
  `vazi-server` nodes with distinct data dirs/ports and a shared
  secret file: DDL + parameterized insert via follower HTTP,
  read-your-writes on follower and leader, volatile-write
  rejection, VZP and PG writes via follower, PG explicit
  transaction and REST transaction atomic commit, DDL-in-txn
  rejection, grant allow/deny before proposal, leader shutdown
  → survivor election → committed data + new writes, restarted
  node catch-up; minority node cannot commit or serve stale
  reads and heals without the minority write; config parsing,
  secret-in-config refusal and legacy-layout refusal. This is
  in-process proof, not a multi-host deployment test.

## Phase 3 additions (distributed hardening)

All of the following are additive and opt-in where they change
behaviour; existing modes (shared secret, plaintext loopback,
standalone server) keep working unchanged.

- **Pooled transport + DNS.** The server and `vazi-consensus-node`
  now use persistent pooled connections per peer (bounded
  connections/threads, reconnect backoff with jitter, frame-size
  and slow-loris deadlines) instead of one TCP connection per RPC.
  Peer addresses may be DNS hostnames (`2=node2.example:7702`);
  resolution happens at connect time and is re-done on every new
  connection. A hostname peer is never trusted to be loopback for
  the plaintext-refusal check.
- **Per-node identity + mTLS (opt-in).** Configure all three of
  `consensus_tls_cert`, `consensus_tls_key`,
  `consensus_identity_file` (config file, `VAZI_CONSENSUS_TLS_CERT`
  / `VAZI_CONSENSUS_TLS_KEY` / `VAZI_CONSENSUS_IDENTITY_FILE`, or
  `--consensus-tls-cert/--consensus-tls-key/--consensus-identity-file`;
  partial configuration refuses to start). Each node presents its
  own certificate; the identity registry file binds node ids and
  direct clients to certificate SHA-256 fingerprints:

  ```
  version 1
  node 1 <sha256-hex-fingerprint> node1
  node 2 <sha256-hex-fingerprint> node2
  client ops <sha256-hex-fingerprint> write
  client auditor <sha256-hex-fingerprint> readonly
  ```

  Distribute the same registry file to every node. With identity
  enforced, an envelope whose connection fingerprint is not
  registered for exactly the claimed sender is rejected before
  dispatch — holding the shared secret no longer lets anyone
  impersonate the leader, and a revoked node's fingerprint stops
  working in both directions. Certificate rotation = register the
  new fingerprint alongside the old, switch, then remove the old.
  The shared secret becomes optional defence-in-depth (remote
  non-loopback consensus is allowed with mTLS identity alone).
  `vazi-consensus-node` accepts the same trio in node mode, and in
  client mode plus `--node-id N` (whose fingerprint to verify at
  `--addr`); the client certificate must be registered as a
  `client` (read-only clients cannot write or change membership).
  Moving the registry into the Raft log (CFG2 entries) is defined
  and capability-gated but **not issued yet** — the file is the
  current mechanism.
- **Pre-vote + CheckQuorum.** A partitioned/rejoining node probes
  with pre-votes and cannot raise the cluster term; a leader that
  loses majority contact steps down instead of holding clients
  until write timeouts (minority writes fail fast with
  `not leader`).
- **Hello capability negotiation.** Peers negotiate protocol
  version/features before any new-feature RPC is sent. A peer that
  never answers Hello is protocol 1 and only ever receives
  old-mode messages (rolling upgrade); raising
  `ClusterConfig::protocol_min` to 2 refuses old-mode peers
  clearly instead.
- **Group-commit.** Concurrent leader proposals coalesce into one
  log append + fsync per batch; ack semantics are unchanged
  (majority fsync + apply). `group_batches`/`group_entries` in
  status show the coalescing.
- **Streamed snapshot transfer.** When both sides negotiated the
  streamed-snapshot feature, InstallSnapshot is chunked (4 MiB
  frames, per-chunk and whole-transfer checksums, resume from the
  receiver's verified offset after interruption, bounded memory,
  snapshots larger than the 320 MiB legacy frame cap transfer).
  Peers without the feature keep receiving the legacy
  single-frame snapshot; if it cannot fit a legacy frame the
  leader refuses explicitly instead of truncating.

### Phase 3 proof limits (honest)

Everything above is proven on loopback / multiple processes on
one host, including a fault-injection proxy scenario
(`scripts/cluster-local.sh`: injected latency, leader partition,
heal/reconnect, kill + failover + restart). That is **not**
multi-host, WAN, independent-power or skewed-clock evidence;
`docs/MULTI_HOST_TEST_PLAN.md` is the plan for real hosts and has
not been executed on independent machines. mTLS/identity prove
who is talking, not that a compromised node is honest
(crash-fault only, no Byzantine tolerance).
