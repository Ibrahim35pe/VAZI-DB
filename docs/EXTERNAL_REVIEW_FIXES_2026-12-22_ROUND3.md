# External review fixes — round 3 (2026-12-22)

Three defects claimed by an external reviewer were verified against
the actual code before fixing. All three were real. Backup before
the work: `~/workspace/backups-2026-12-22-three-defects/`. Nothing
was pushed; that waits for Ibrahim's approval.

| # | Defect | Verified | Fix | Regression test |
|---|---|---|---|---|
| 1 | Autocommit DDL race: the "no explicit DDL transaction open" check and the statement execution were not atomic, so an explicit transaction could open mid-statement, defer the autocommit change's persistence, and commit/roll it back with its own snapshot (`crates/vazi-sql/src/lib.rs`) | Yes — check at statement start, execution unguarded afterwards; `persist_meta` defers whenever an explicit owner exists | Autocommit DDL atomically claims a slot in `DdlTxnState` (same lock as the explicit owner) and holds it via RAII guard for the whole statement; `begin_ddl_txn` refuses while it is held, and a second autocommit DDL is refused with a clear `SchemaConflict`. Nested DDL on the same session (triggers/procedures) re-enters by depth count | `autocommit_ddl_is_never_absorbed_by_explicit_ddl_transaction` (phase_c): 40 barrier-synchronised rounds of autocommit CREATE vs explicit CREATE+ROLLBACK; every autocommit table survives, no rolled-back table leaks |
| 2 | Sharded-table column metadata stale after `ALTER TABLE`: the coordinator forgot learned column types and the router registry kept the pre-ALTER column order, so column-list-less `INSERT` after `ADD COLUMN` was refused on value/column count (`crates/vazi-server/src/shard_wiring.rs`, `shard_router.rs`) | Yes — wiring removed `shard_table_columns` on ALTER; registry `columns` only ever set by CREATE | Router applies ADD/DROP/RENAME COLUMN, shard-key rename, and RENAME TABLE to the registry after an acked broadcast (idempotent for partial-broadcast retries); wiring applies the same actions plus CHANGE COLUMN TYPE to learned types instead of forgetting them. Dropping the shard-key column is now refused clearly before broadcast | `http_routing_end_to_end` extended: ADD COLUMN → column-list-less INSERT (3 values) → RENAME COLUMN → INSERT → DROP shard key refused → DROP COLUMN → INSERT (2 values), all through the HTTP coordinator path |
| 3 | Change Feed compatibility wrappers `since()` / `wait_since()` turned corruption into an empty page, and `since()`'s doc claimed pre-corruption events were returned while the code returned `Vec::new()` (`crates/vazi-sql/src/changes.rs`) | Yes — both wrappers discarded the error and all collected events | Internal `since_partial` / `wait_partial` keep events collected before the corrupt/missing segment; wrappers log loudly (with the partial count) and return that partial page; `try_since` / `try_wait_since` still surface the error (HTTP/WebSocket already use them). Public `changes_since` / `wait_changes_since` docs now state the compatibility contract | `compatibility_wrappers_return_events_before_corrupt_segment`: middle segment corrupted, `try_*` error, wrappers return the seq-1 event; the old tautological corrupt-segment assertion was also tightened |

## Honest limits (unchanged)

- DDL catalog persistence still precedes the data-transaction commit
  in an explicit DDL transaction (documented crash window); DDL is
  not fully atomic across a sudden crash.
- Shard-node channel is plaintext TCP with a shared secret; no
  cross-shard transactions / 2PC; sharding proof is loopback,
  one host — no WAN / independent-device proof.
- A partial ALTER broadcast (some members down) updates the
  registry to the acked members' shape and reports the gap in
  `degraded`; the unacked members still need repair/retry.
- The infallible change-feed wrappers still cannot surface the
  error through their signature — that is why `try_*` exists and
  client-facing paths use it.
