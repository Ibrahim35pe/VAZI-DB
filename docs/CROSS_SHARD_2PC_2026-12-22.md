# Cross-shard transactions (two-phase commit)

A transaction can write to several shards — and to the coordinator's
local database — and commit atomically on all of them. Vazi
coordinates the participants with two-phase commit (2PC): every
participant durably prepares, the coordinator records its decision,
and the decision is then applied everywhere, exactly once.

## Using it

```sql
BEGIN;
UPDATE accounts SET balance = balance - 100 WHERE id = 1;  -- shard A
UPDATE accounts SET balance = balance + 100 WHERE id = 2;  -- shard B
COMMIT;  -- both updates land, or neither does
```

- Works on every frontend — HTTP, VZP and PostgreSQL-wire — including
  a multi-statement request wrapped in `BEGIN … COMMIT`. Wrap
  cross-shard writes in an explicit transaction; that is what makes
  them atomic.
- Writes that touch a single shard use the direct-commit path.
  Cross-shard transactions pin every owner of each participating
  shard, so all participants vote on the outcome.
- Use one statement per shard inside the transaction (for example,
  one keyed INSERT per shard rather than a single multi-row INSERT
  spanning shards). Keyed point reads route to the pinned shard, so a
  transaction reads its own writes.
- Savepoints work across participants; rolling back to a savepoint
  taken before a shard joined the transaction rolls that shard's part
  back whole.

## How it works

1. **Durable prepare.** Each participant validates exactly as commit
   would (serializable read-set, first-committer-wins, unique
   constraints), then persists its write set and row/key locks in one
   WAL-committed storage transaction. Prepared state survives a
   restart: on open, in-doubt transactions are reconstructed with
   their locks re-acquired. Change-feed events are held with the
   prepared transaction and flush only when it commits.
2. **Idempotent resolution.** Committing or aborting a prepared
   transaction applies or discards the writes and records the outcome
   in the same storage transaction, so retries are always safe and
   global transaction ids are never reused. Per-participant ids are
   derived deterministically from the coordinator id, so one node can
   own several shards in the same transaction.
3. **Coordinator decision log.** The coordinator appends CRC-checked,
   fsynced records — `intent` before any prepare, `decision` after
   all votes and before sending it, `done` when every participant has
   acknowledged. On startup, recovery re-drives every in-doubt
   transaction: an intent with no decision aborts, a recorded
   decision is re-sent idempotently until all participants ack.

Participant RPCs (prepare / commit-prepared / abort-prepared /
status) are epoch-fenced like normal execution and travel over the
shard channel, with mTLS when configured and the shared secret as an
additional gate.

## Configuration

| Key | Env | CLI | Meaning |
|---|---|---|---|
| `shard_decision_log` | `VAZI_SHARD_DECISION_LOG` | `--shard-decision-log` | Decision log path (default `<data_dir>/shard-2pc-decisions.log`) |
| `shard_coordinator_id` | — | — | Coordinator identity; unique per coordinator |

The decision log contains transaction and participant ids only — no
row data.

## Recovery behaviour

- If any participant votes no, the abort decision is recorded and
  sent everywhere, and the client receives the reason with nothing
  committed.
- If a participant becomes unreachable after a commit decision is
  recorded, the
  client receives an in-doubt error naming the transaction id, and
  recovery keeps re-driving the commit until every participant
  acknowledges.
- A coordinator that stops before recording a decision resolves as
  presumed abort on recovery; a participant that restarts while
  in-doubt reconstructs its prepared state and honours the decision
  when it arrives.

## Verified behaviour

Test coverage includes prepare → restart → locks held → idempotent
commit, abort and presumed-abort paths, and vote-no validation at the
engine level; reopen recovery, DDL held during in-doubt transactions
and change-feed flush on resolution at the SQL level (2/2); and at
the server level (5/5, replication factor 2) cross-shard atomic
commit, rollback, vote-no abort with no partial visibility, recovery
re-driving a recorded commit after a participant restart, and
presumed abort on intent-only. A local-plus-two-shard
`BEGIN … COMMIT` batch commits atomically as one unit.
