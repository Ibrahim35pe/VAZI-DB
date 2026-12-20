# Vazi DB — Replication: async WAL shipping + manual failover

Status: **tooling, not engine replication.** For the in-server
leader–follower replication mode (sync/async standbys, registry, mTLS,
promotion/fencing), see [DISTRIBUTED_REPLICATION.md](DISTRIBUTED_REPLICATION.md);
this document describes the older WAL-shipping tool, which remains available. `tools/replication/vazi-replicate.py`
builds a single-VM (or shared-filesystem) asynchronous standby out of
existing, supported surfaces only — full/hot backup, incremental WAL
segments, restore, and WAL replay on open. No engine code was changed
for this. Read the limits section before relying on it: there is no
synchronous commit, no automatic failover, and no fencing.

## How it works

```
primary data dir ──backup create / hot──▶ state/base (full snapshot, base_lsn)
        │                                        │ backup restore
        │                                        ▼
        └──backup incremental──▶ state/segments/seg-* ──append──▶ replica/wal.log
             (frames > applied)        (manifest+SHA256SUMS)        │
                                                              open = replay
```

1. **Init** takes a base snapshot (`vazi backup create` offline, or
   `POST /v1/admin/backup` against the running server with `--hot`),
   restores it as the replica directory, and records `base_lsn` in
   `state/state.json`. Both snapshot paths checkpoint the primary, so
   its WAL restarts empty above `base_lsn`.
2. **Sync** runs `vazi backup incremental` against the primary's
   `wal.log` (this reads the file directly; the primary server may keep
   serving), verifies the segment's checksums, manifest continuity,
   frame-by-frame LSN contiguity and CRCs (plaintext WAL), and byte
   offset continuity, then appends the segment bytes to
   `replica/wal.log` and fsyncs. Auth files (`users.vazi`,
   `tokens.vazi`) travel with the segment so a promoted replica
   accepts the same users/tokens; the replica's own `audit.log` is
   never overwritten. Finally it proof-opens the replica — opening
   replays committed WAL frames idempotently and does not truncate the
   WAL (only checkpoint does), which is exactly what makes continuous
   apply to a standby directory possible.
3. **Query** runs a single read-only statement (`SELECT`/`WITH`/
   `EXPLAIN`, write keywords refused) against the standby between
   syncs, and verifies the replica WAL did not change (a torn tail
   truncated by open is the one expected exception).
4. **Promote** is manual failover: safety checks (old primary
   confirmed stopped, lag, replica not being served, proof-open),
   optional final sync, then `vazi checkpoint` on the replica and a
   role flip in state. Start the server on the promoted directory.

Uncommitted transaction frames ship like any others and become visible
on the replica only when their Commit frame ships in a later segment —
the same semantics as primary crash recovery. DDL, schema revisions,
catalog, change-log and blob state are ordinary WAL records and ship
with the data. Index pages are derived: rebuilt in memory on open,
persisted at promotion checkpoint.

## Quick start

Offline primary (server stopped for init; may run afterwards):

```bash
export VAZI_BIN=$PWD/target/release/vazi   # or target/debug/vazi
python3 tools/replication/vazi-replicate.py init \
  --primary /srv/vazi/primary --replica /srv/vazi/replica \
  --state /srv/vazi/repl-state
python3 tools/replication/vazi-replicate.py loop \
  --state /srv/vazi/repl-state --interval 5
python3 tools/replication/vazi-replicate.py status --state /srv/vazi/repl-state
python3 tools/replication/vazi-replicate.py query \
  --state /srv/vazi/repl-state "SELECT COUNT(*) FROM t"
```

Live primary (hot base; needs an admin API token):

```bash
vazi token create /srv/vazi/primary repl admin   # prints token once
VAZI_TOKEN=<token> python3 tools/replication/vazi-replicate.py init \
  --primary /srv/vazi/primary --replica /srv/vazi/replica \
  --state /srv/vazi/repl-state --hot --http-port 7655
```

Note: `--hot` calls `POST /v1/admin/backup` directly because the
`vazi backup hot` CLI client currently rejects the server's
`201 Created` response (it only accepts 200). Fixing that one check in
the CLI would let this tool use the CLI instead.

Manual failover:

```bash
# 1. Stop/fence the old primary yourself. There is no fencing.
vazi server stop --data-dir /srv/vazi/primary
# 2. Promote (final sync first if the primary disk is still readable).
python3 tools/replication/vazi-replicate.py promote \
  --state /srv/vazi/repl-state --sync-first \
  --confirm-old-primary-stopped
# 3. Serve the promoted replica. Never restart the old primary as a
#    writer; re-init a fresh replica from the promoted database.
vazi server start --data-dir /srv/vazi/replica --detach
```

Other commands: `verify` (segment checksums + chain continuity +
query proof on a throwaway copy), `apply-segment` (apply a segment
directory shipped by other means, e.g. rsync/scp to another host),
`truncate-torn-tail` (repair after a crash mid-apply),
`prune --keep N` (delete old applied segments; the last one is the
incremental base and is kept), `status --json` for monitoring.

Exit codes: 0 ok, 1 error, 2 safety-check refusal, 3 WAL gap
(re-init required), 4 replica proof failure.

## Consistency model, honestly

- **Asynchronous.** A commit acked by the primary is on the replica
  only after the next successful sync. RPO = sync interval + shipping
  time; if the primary disk dies, unshipped commits are lost.
  `status` reports `lag_frames` (primary max LSN − applied LSN;
  counts uncommitted frames too, so it is an upper bound).
- **No automatic failover, no fencing, no split-brain protection**
  beyond refusing promotion while the old primary's pidfile looks
  alive and requiring `--confirm-old-primary-stopped`. If both sides
  accept writes, they diverge permanently; there is no merge.
- **The replica must not be served while syncing.** There is no
  multi-process locking, and a running server will not see externally
  appended WAL frames. Read the standby with `query` between syncs,
  or serve a copy. This is the main blocker for a true read replica:
  the engine has no apply-into-running-process API and no file lock to
  make external WAL appends safe under a server.
- **Never checkpoint the primary between syncs.** `vazi checkpoint`,
  `vacuum`, hot backup, and `backup create` all truncate primary WAL.
  Frames that had not shipped are then gone; the next sync detects the
  gap, stops with exit code 3, marks state `needs_reinit`, and leaves
  the replica valid at its applied LSN. Recovery is a rebase
  (`init --force`). Schedule syncs frequently enough that primary WAL
  growth between checkpoints is acceptable — the primary WAL also
  grows unboundedly while shipping, since checkpointing is what would
  truncate it. Plan periodic rebases (init --force) as the WAL
  rotation mechanism.
- **Standby query cost grows with replica WAL + table size**: each
  query is a fresh process that replays all shipped WAL and rebuilds
  in-memory indexes. Measured: ~0.44 s for `COUNT(*)` at 15k rows
  after 5k shipped rows (benchmarks/REPLICATION_RESULTS.md).
- **Transport is the filesystem.** Same-VM directories are the tested
  path. Segment directories are self-describing (manifest +
  SHA256SUMS) and can be copied to another host and applied with
  `apply-segment`; that cross-host path is implemented and unit-tested
  locally but not tested over a real network. Segments contain full
  row images plus `users.vazi`/`tokens.vazi` — treat them as
  sensitive as a backup and encrypt the transport (scp/rsync over SSH).
- **Encrypted databases** (at-rest, `VAZI_ENCRYPTION_PASSPHRASE`)
  ship correctly: frames are offset-AAD-bound, and offset continuity
  is checked before every append. Lag is reported unknown because
  sealed frames cannot be scanned. Encrypted *backups* (`--encrypt`)
  are not supported by this tool.
- **Audit log is not replicated** (each side keeps its own trail).
  Token/user changes replicate via the segment auth files; a revoked
  token stops working on the replica only after the next sync.
- **Crash behaviour** (tested): kill -9 the primary mid-write, sync,
  and the replica contains a committed prefix — whole transactions
  only. Crash mid-apply leaves a torn/partial tail; sync then refuses
  on offset mismatch instead of appending on top, and
  `truncate-torn-tail` repairs it for re-apply.

## What would make this real engine replication

1. A server-side WAL apply path (replay into the running process, or a
   read-only serving mode that tails `wal.log`), plus a data-dir file
   lock so two processes can never open one directory.
2. WAL segment rotation/archiving in the engine (checkpoint must not
   destroy unshipped frames; archive-before-truncate with a
   replication slot / retained-LSN watermark).
3. Timeline/epoch fencing in the data directory so a promoted replica
   and a revived old primary cannot both accept writes.
4. Synchronous-ack option and lag reporting from the server itself.

Until then, this tool is a standby for manual failover and
point-in-time-ish read queries — useful, and deliberately not
presented as more than that.

## Tests and benchmarks

- `python3 tests/replication/test_replication.py` — 7 integration
  tests: offline shipping + promote, checkpoint-gap + rebase,
  corrupt/double-apply refusal, torn-tail/partial-apply repair,
  encrypted-at-rest shipping, two-process live primary + hot base +
  failover + serve promoted, kill -9 committed-prefix.
- `python3 benchmarks/replication_bench.py` — shipping throughput,
  WAL bytes/row, standby query and promotion latency
  (benchmarks/REPLICATION_RESULTS.md).
- `fuzz/` — deterministic mutation fuzzing of the SQL parser and
  VZP/1 frame parser (separate hardening surface).
