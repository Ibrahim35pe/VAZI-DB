# Cross-shard transactions via two-phase commit (2026-12-22)

Supersedes the refusal boundary in `CROSS_SHARD_TXN_2026-12-22.md`:
the three missing durable pieces now exist, and cross-shard /
local+shard write transactions commit atomically through 2PC.
Proof level: loopback, one host (tests below). Not multi-host/WAN.

## What a client sees

- `BEGIN` … keyed writes on several shards and/or the local
  database … `COMMIT` is one atomic transaction on every frontend
  (HTTP/VZP/PG via `shard_wiring`). A multi-statement request
  wrapped in `BEGIN … COMMIT` likewise; autocommit multi-statement
  cross-shard batches are still refused whole (statements are not
  atomic outside a transaction).
- Writes on a single shard keep the legacy direct-commit path
  (degraded owners reported). Cross-shard pinning requires every
  owner of each additional shard reachable — no degraded 2PC.
- One statement is still not split across shards: multi-row
  INSERT spanning shards and shard-key IN-list UPDATE/DELETE are
  refused before anything is written; use one statement per shard
  inside the transaction. Scatter reads inside a transaction are
  refused (they could not see the transaction's own writes).
  DDL inside a transaction is refused; DDL on a node with an
  in-doubt prepared transaction is blocked until resolution.
- Savepoints work across participants; rolling back to a
  savepoint taken before a shard was pinned rolls that shard's
  transaction back whole.

## The three durable pieces

1. **Durable prepare at the participant** (`vazi-txn`):
   `MvccEngine::prepare(txn, gid)` validates exactly as commit
   would (doom, serializable read-set, first-committer-wins,
   unique), then persists the write set + row/key locks as a
   CRC-checked blob in one WAL-committed storage transaction and
   detaches the transaction from its session. On open, in-doubt
   transactions are reconstructed with locks re-acquired; a
   corrupt prepared blob fails the open loudly. Vacuum horizons
   and table-drop reclamation respect prepared snapshots/writes.
   The SQL layer (`Session::prepare_transaction`) persists a
   sidecar (pending change-feed events, FOR UPDATE/SHARE locks,
   pinned revision) before engine prepare; change events flush
   only on commit-prepared, including on a retry after a crash
   between engine commit and flush.
2. **Idempotent resolution**: `commit_prepared` / `abort_prepared`
   apply-or-discard the writes and record the outcome blob in the
   *same* storage transaction, so crash at any point resolves
   cleanly and retries are safe. Commit of an unknown gid errors;
   abort of an unknown gid records a presumed-abort outcome that
   refuses a late prepare under the same gid. Global ids are
   never reused. Per-(node, shard) participant gids are derived
   deterministically from the coordinator gid
   (`participant_gid`), because one node may own several shards
   in one transaction; the local database uses the coordinator
   gid as-is.
3. **Coordinator decision log** (`shard_router::DecisionLog`,
   default `<data_dir>/shard-2pc-decisions.log`, config
   `shard_decision_log` / `VAZI_SHARD_DECISION_LOG` /
   `--shard-decision-log`; coordinator identity
   `shard_coordinator_id`, must be unique per coordinator):
   append-only CRC lines, fsynced before acting —
   `intent` (participants, before any prepare), `decision`
   (after all votes, before sending it), `done` (all acked).
   A torn final line is ignored (never acted on). Recovery
   (`ShardRouter::recover_in_doubt`, run at server startup in a
   retrying background thread) re-drives every in-doubt gid:
   intent-only aborts (presumed abort), a recorded decision is
   re-sent idempotently; closed gids are compacted away.

Participant RPCs are wire tags 19–22 (prepare / commit-prepared /
abort-prepared / status), epoch-fenced like exec, over the same
channel (mTLS when configured, shared secret as an additional
gate).

## Failure semantics

- Vote no (validation failure, fenced/unreachable owner at
  prepare, broken participant): decision abort is recorded and
  sent everywhere; the client gets the abort reason and
  "nothing was committed".
- Failure after a commit decision is recorded: the client gets
  an in-doubt error naming the gid — never a fake rollback — and
  recovery re-drives the commit until every participant acks.
- Coordinator crash before decision: presumed abort on recovery.
  Participant crash while in-doubt: prepared state and locks are
  reconstructed on reopen; the decision is honoured whenever it
  arrives. Classic 2PC blocking applies: conflicting writers and
  DDL wait (error) until resolution; there is no heuristic
  force-commit/abort admin command yet.

## Proof

- `vazi-txn` unit tests: prepare → crash → reopen → locks held →
  commit idempotent, abort/presumed-abort, vote-no validation.
- `crates/vazi-sql/tests/two_phase.rs` (2/2): reopen recovery,
  DDL blocked in-doubt, change-feed flush on resolution.
- `crates/vazi-server/tests/shard_two_phase.rs` (5/5, rf=2):
  cross-shard atomic commit, rollback, vote-no abort with no
  partial visibility, recovery re-driving a recorded commit
  after participant restart, presumed abort on intent-only.
- `shard_cross_txn.rs`: local+two-shard BEGIN…COMMIT batch
  atomic; autocommit cross-shard batch still refused whole.

## Honest limits

- Loopback/one-host proof only; no WAN/independent-device proof.
- No per-shard Raft: every owner is a separate participant, so
  an owner down at pin/prepare time aborts the transaction
  (availability, not safety, is the cost).
- Read-your-writes is per participant; there is no distributed
  snapshot for reads spanning shards inside the transaction
  (point reads route to the pinned shard's owners).
- Prepared transactions block conflicting writers and DDL until
  resolved; a coordinator that never returns leaves them
  in-doubt until an operator recovers its decision log.
- Outcome blobs accumulate per gid (small); no outcome GC yet.
- One coordinator process per decision log: two live processes
  sharing one log file (or one coordinator id) are not fenced
  against each other. The log contains gids and participant ids
  only, no row data.
- There is no client-facing `PREPARE TRANSACTION` SQL syntax;
  prepare is coordinator-driven only, over the authenticated
  shard channel.
