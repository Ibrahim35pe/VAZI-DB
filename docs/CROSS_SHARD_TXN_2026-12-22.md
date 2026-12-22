# Cross-shard transactions / 2PC — honest assessment (2026-12-22)

> **Superseded later the same day:** the three durable pieces
> below were implemented and cross-shard transactions now commit
> via two-phase commit — see `CROSS_SHARD_2PC_2026-12-22.md`.
> This page remains as the record of the assessment that
> preceded the implementation.

**Conclusion: real two-phase commit cannot be implemented honestly
on the current architecture, and was not faked.** Cross-shard and
local+shard transactions remain refused — before anything is
written — and this change additionally closes a partial-write
hole in multi-statement requests (below). This page records the
evidence and exactly what a real implementation requires.

## Why 2PC is not possible today

2PC needs three durable pieces. None exists:

1. **No durable prepare at the participant.** The engine has no
   prepared-transaction state at all: there is no
   `PREPARE TRANSACTION` / `COMMIT PREPARED` anywhere in the
   codebase, and no prepare frame in the WAL. Transaction writes
   are buffered in memory and materialised only at commit
   (`crates/vazi-txn/src/lib.rs:12-18`: "Writes are buffered in
   the transaction's write set… the WAL contains
   Begin/Put/Delete/Commit frames and recovery replays the
   version writes iff the Commit frame was fsynced"). An open
   transaction lives in one `Session` (`txn: Option<TxnId>`) and
   dropping the session rolls it back
   (`crates/vazi-sql/src/lib.rs:1567-1572`). On a shard node the
   session is per TCP connection
   (`crates/vazi-server/src/shard_router.rs:1672`), so a
   participant that disconnects, restarts, or crashes loses the
   transaction unconditionally. A coordinator that had already
   decided COMMIT and committed another shard could never get
   this participant to honour the decision — partial visibility,
   the exact failure 2PC exists to prevent.
2. **No durable coordinator decision.** `ShardRouter` is purely
   in-memory (`shard_router.rs:2734-2740`) and
   `ShardRouterOptions` has no decision-log path
   (`shard_router.rs:427-444`). There is no config plumbing for
   one in the server either (`ServerConfig`/startup live outside
   the shard modules), and no startup recovery pass that would
   re-drive in-doubt decisions to participants. A coordinator
   crash after deciding COMMIT but before informing every
   participant would strand the decision.
3. **No idempotent participant resolution.** Without (1) there is
   no global transaction id a participant can be asked about
   twice ("commit gid X" after a lost ack), so commit/abort
   cannot be made idempotent or recoverable.

### Why the obvious workarounds are not 2PC

- **Hold connections open and commit sequentially** ("prepare" =
  keep each shard's session in `BEGIN`, then `COMMIT` each):
  works only while nothing crashes. Coordinator crash
  mid-commit, or one participant disconnecting (its session
  rolls back on drop, above), commits some shards and not
  others. That is the current single-shard commit path's known
  replica-level behaviour, not atomicity across shards.
- **Durable staging table on each node** (prepare = commit the
  statements into a hidden staging table; commit phase = apply
  them to the real tables): apply can fail or diverge after
  another participant already applied — a concurrent transaction
  may have taken the unique key, deleted/updated the target
  rows, or changed the schema between prepare and apply;
  expressions, defaults, sequences and triggers re-evaluate
  differently. Preventing that requires holding the engine's
  row/unique locks detached from a session across restarts,
  which the engine does not offer. Validation at prepare time
  does not close the race.
- **Restricting to INSERT-only** does not fix it either: the
  unique-key race above remains, and read-your-writes, error
  timing (deferred to COMMIT), and replica owners (a write is
  acked by ≥1 owner today, with degradation reported) would all
  need new semantics. It would be a different, weaker feature
  wearing 2PC's name.

## What exists instead (and what changed here)

- **Single-shard transactions** pin to the first keyed
  statement's shard; a statement for another shard, or a scatter,
  is refused before it is sent, with the transaction unchanged
  (`shard_router.rs`, `ShardRouterSession::execute`). The refusal
  now states that nothing was written on the other shard.
- **Local+shard write mixing** in one managed transaction is
  refused both ways (`shard_wiring.rs`, `mixing_error`); the
  message now states the refused write was not executed and the
  transaction is aborted. Any statement error aborts the managed
  transaction, so `COMMIT` becomes rollback — a participant-side
  failure (e.g. duplicate key) leaves nothing visible.
- **Multi-row INSERT spanning shards, shard-key IN-list
  UPDATE/DELETE, and unkeyed UPDATE/DELETE** are refused during
  planning, before any node is touched; messages now say so.
- **New: multi-statement request pre-validation**
  (`shard_wiring.rs:371`, `precheck_batch`). Statements in one
  request otherwise autocommit sequentially, so
  `INSERT <shard A>; INSERT <shard B>` committed the first write
  before landing/failing the second — a partial cross-shard
  write in a single request, and likewise
  `INSERT <shard A>; <refused statement>` committed A before the
  refusal. Now the whole request is classified/planned first
  (via the new `ShardRouter::planned_write`, which sends
  nothing): writes spanning two targets (two shards, shard +
  local, DDL broadcast + anything) or any refused statement
  anywhere refuse the request with nothing written. Same-target
  batches and `BEGIN…COMMIT` batches on one shard are unchanged.
  Behaviour change to note: a batch that mixes a DDL broadcast
  with other writes (e.g. `CREATE TABLE users…; INSERT INTO
  users…`) is now refused whole — run the DDL as its own
  request first. Sending writes as separate requests remains
  available and is explicitly non-atomic.

## Proof

`crates/vazi-server/tests/shard_cross_txn.rs` (2/2, loopback):
cross-shard batch refused whole with neither row visible;
write-then-refused-statement batch leaks nothing; local+shard
batch refused whole; same-shard batch and single-shard
`BEGIN…COMMIT` batch still work; participant failure inside a
single-shard transaction aborts it with nothing visible.
Existing suites still pass: `shard_routing` 9/9,
`shard_wiring` 6/6, `shard_mtls` 2/2;
`cargo clippy -p vazi-server --all-targets -- -D warnings` clean.

## What a real 2PC implementation requires (future work)

In dependency order; each step is outside the shard modules:

1. **Engine durable prepare** (`vazi-txn`/`vazi-sql`): a WAL
   prepare frame persisting the write set + locks under a global
   transaction id; recovery reconstructs in-doubt transactions
   (holding their locks, blocking conflicting writers — classic
   2PC blocking) instead of discarding them; `commit_prepared
   (gid)` / `abort_prepared(gid)` idempotent, with the outcome
   queryable after restart. Schema/catalog state must be pinned
   so DDL cannot invalidate a prepared transaction.
2. **Participant RPCs** (`shard_router.rs` wire): prepare /
   commit / abort / status by gid, epoch-fenced like exec,
   defined for every owner of a shard (prepare on all owners, or
   a stated quorum rule — today's "acked by ≥1 owner, degraded
   reported" is not compatible with atomicity claims).
3. **Coordinator decision log**: durable, fsynced before the
   decision is sent; config + startup recovery in the server
   (`lib.rs`) that re-drives in-doubt gids; a rule for multiple
   coordinators (one decision-log owner per gid, or consensus).
4. **Semantics**: read-your-writes and scatter reads inside a
   cross-shard transaction, savepoints across participants,
   heuristic resolution (admin force-commit/abort of a stuck
   in-doubt transaction) with audit, and client-visible
   in-doubt errors when the coordinator cannot confirm.

Until (1)–(3) exist, any "cross-shard transaction" claim would
be false under crash/disconnect, so the honest boundary stays:
one shard (or the local database) per transaction, everything
else refused before writing.
