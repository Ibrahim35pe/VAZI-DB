# External review defects — verification and fixes (2026-12-22)

An external reviewer claimed five defects in VAZI-DB. Each claim was
re-verified against the actual code before any change (not taken on
trust). All five were confirmed as real. All five are fixed locally
with regression tests; nothing was pushed to the repository without
Ibrahim's approval. Backup before the edits:
`~/workspace/backups-2026-12-22-five-defects/` (affected files +
git bundle).

| # | Defect | Confirmed? | Evidence in code | Fix | Regression test |
|---|--------|-----------|------------------|-----|-----------------|
| 1 | TokenStore deadlock | Yes | `reload_if_changed` locked `loaded_stamp` then `tokens`; `create`/`revoke` held `tokens` and `persist` locked `loaded_stamp` — opposite orders, deadlock when the file changed under concurrent create/verify | Tokens + stamp merged behind one mutex; `persist` takes no lock; in-memory state commits only after a successful persist | `concurrent_create_verify_reload_does_not_deadlock` (8 threads × create/verify/list/revoke) |
| 2 | Token TTL overflow | Yes | `now + (ttl as i64) * 1_000_000` unchecked: debug panic / release wrap for huge `ttl_secs` | Checked conversion + multiply + add; absurd TTL is a clean `invalid` error, nothing minted | `absurd_ttl_is_a_clean_error_not_overflow` |
| 3 | `load_blob` panic on corruption | Yes | Three `panic!` arms (missing chunk, no text payload, fetch error) in `crates/vazi-txn/src/lib.rs` | New `try_load_blob` / `try_load_blobs_with_prefix` return `Err(PageCorrupt)`; `load_blob` kept as a no-panic compatibility wrapper (loud log + absence) for derived-data callers; meta-blob open and the change log now propagate errors (`try_changes_since` added; `since` no longer panics) | `corrupt_blob_is_an_error_not_a_panic`, `corrupt_segment_is_an_error_not_a_panic` |
| 4 | WAL replay reads whole file | Yes | `replay_with_key` did `read_to_end` on the entire WAL, then materialised every decoded entry; storage recovery applied from that vector; `frame_ranges` also read the whole file | Streaming frame scanner `replay_each_with_key` (one frame in memory, bounded by `MAX_WAL_FRAME_BYTES`); `replay_with_key` reimplemented on it for compatibility; `frame_ranges` streamed; storage recovery is now two streaming passes (committed-txn set, then apply one op at a time); key-rotation WAL authentication streams | `streaming_replay_matches_collecting_replay` (1500 frames + torn tail, ranges tile the valid prefix) |
| 5 | No DDL isolation | Yes | Documented in `crates/vazi-sql/src/lib.rs` module docs and `docs/LIMITS.md`: other sessions saw the uncommitted catalog immediately | Committed catalog+schema snapshot published when a DDL transaction opens; non-owner sessions, `SHOW TABLES`/`SHOW TRIGGERS`, grant validation, public catalog/schema APIs and new connections' revision pin all read the committed snapshot; owner reads live; snapshot cleared on COMMIT (with catalog-version bump) and ROLLBACK/disconnect | `ddl_transaction_is_isolated_from_other_sessions` (CREATE/ALTER/DROP invisible to others and to new connections until COMMIT; data on the old catalog keeps working) |

## Honest remaining limits

- WAL recovery memory is now bounded by one frame plus the
  committed-transaction id set and rewritten-record id set (both
  proportional to distinct ids, like the record index itself), not
  by WAL byte size. `replay_with_key` still materialises entries by
  design for compatibility callers; recovery no longer uses it.
  `frames_in_snapshot` still parses an in-memory snapshot because
  WAL archiving copies from that snapshot.
- DDL isolation covers catalog + schema revisions. Grant/compat
  meta mutated by another session during an open DDL transaction
  still persists deferred and is not rolled back with the DDL
  snapshot (pre-existing behaviour). The COMMIT crash window
  (meta persisted before the data transaction) is unchanged and
  still documented.
- `load_blob` / `changes_since` infallible wrappers remain for
  compatibility; corruption there is logged loudly and reported as
  absence/partial, never a panic. Fallible variants
  (`try_load_blob`, `try_changes_since`) are the paths that must
  not lose data silently, and internal callers use them.

## Tests run (2026-12-22, local)

- `cargo test -p vazi-wal` — 12 passed.
- `cargo test -p vazi-server --lib tokens` — 3 passed.
- `cargo test -p vazi-storage` — all passed (incl. torn-tail and
  encrypted recovery suites).
- `cargo test -p vazi-txn` — 17 passed.
- `cargo test -p vazi-sql --lib changes` — 4 passed.
- `cargo test -p vazi-sql` (full crate, incl. phase_c's 3 DDL
  tests, change_feed, schema_evolution, grants) — all passed.
- `cargo test -p vazi-server --lib` — 35 passed.
- `cargo clippy` on vazi-wal/txn/storage/sql/server
  `--all-targets` — clean; `cargo fmt` applied to those packages.
