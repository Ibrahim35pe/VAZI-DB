# Vazi DB — Replication: async WAL shipping + manual failover

`tools/replication/vazi-replicate.py` builds an asynchronous
standby from backup surfaces — full/hot backup, incremental WAL
segments, restore, and WAL replay on open — with manual promotion.
For in-server replication with sync/async standbys, registry, mTLS
and fencing, see
[DISTRIBUTED_REPLICATION.md](DISTRIBUTED_REPLICATION.md); for
automatic leader failover, see [CONSENSUS_HA.md](CONSENSUS_HA.md).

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

Manual failover:

```bash
# 1. Stop the old primary.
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

## Consistency model

- **Asynchronous.** A commit acked by the primary reaches the
  replica at the next successful sync, so RPO = sync interval +
  shipping time. `status` reports `lag_frames` (primary max LSN −
  applied LSN; counts uncommitted frames too, so it is an upper
  bound).
- **Manual promotion.** Promotion refuses while the old primary's
  pidfile looks alive and requires
  `--confirm-old-primary-stopped`; stop the old primary first so
  only one side accepts writes.
- **Read the standby between syncs** with `query`, or serve a
  copy; the replica directory itself is for syncing and promotion.
  For live read replicas use leader–follower replication mode.
- **Checkpoint on a rebase cadence.** `vazi checkpoint`, `vacuum`,
  hot backup and `backup create` truncate primary WAL; sync first,
  then rebase (`init --force`) to rotate. If a gap is detected the
  sync stops with exit code 3, marks state `needs_reinit`, and
  leaves the replica valid at its applied LSN.
- **Standby query cost** grows with replica WAL + table size: each
  query replays shipped WAL and rebuilds in-memory indexes
  (~0.44 s for `COUNT(*)` at 15k rows after 5k shipped rows;
  benchmarks/REPLICATION_RESULTS.md).
- **Transport is the filesystem.** Segment directories are
  self-describing (manifest + SHA256SUMS) and can be copied to
  another host and applied with `apply-segment`. Segments contain
  full row images plus `users.vazi`/`tokens.vazi` — treat them as
  sensitive as a backup and encrypt the transport (scp/rsync over
  SSH).
- **Encrypted databases** (at-rest, `VAZI_ENCRYPTION_PASSPHRASE`)
  ship with offset continuity checked before every append; lag
  reports as unknown for sealed frames.
- **Each side keeps its own audit log.** Token/user changes travel
  via the segment auth files and take effect on the replica at the
  next sync.
- **Crash behaviour**: after kill -9 on the primary mid-write, a
  sync leaves the replica at a committed prefix — whole
  transactions only. A crash mid-apply leaves a torn tail that
  sync refuses to append over; `truncate-torn-tail` repairs it for
  re-apply.

For synchronous standbys, live read replicas and fencing, use
[DISTRIBUTED_REPLICATION.md](DISTRIBUTED_REPLICATION.md); for
automatic failover, [CONSENSUS_HA.md](CONSENSUS_HA.md).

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
