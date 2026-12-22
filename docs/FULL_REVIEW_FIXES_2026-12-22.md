# Full engineering review and fixes (2026-12-22)

Ibrahim asked for no more errors: after the external reviewer's two
new findings, the whole project was re-reviewed in the actual code —
storage, WAL, transactions, SQL, server, distribution, security and
SDKs. Every defect below was confirmed in code before fixing;
additions only, no features removed. Backup before the work:
`~/workspace/backups-2026-12-22-full-review/`. Nothing was pushed to
the repository without Ibrahim's approval.

## The external reviewer's two new findings (both confirmed, both fixed)

1. **DDL lifecycle race.** Owner and committed snapshot were two
   mutexes cleared in two steps: a successor DDL transaction could
   claim the slot and publish its snapshot, then the predecessor
   cleared it — leaking uncommitted DDL. Readers also straddled the
   snapshot/meta locks. Fix: one `DdlTxnState` mutex (owner +
   committed snapshot change atomically), global lock order
   `meta -> ddl_txn`, atomic committed catalog/schema/revision
   readers, claim rejected if any owner exists. Regression:
   `ddl_lifecycle_races_never_leak_or_wipe_snapshot` (concurrent
   commit/rollback writers + readers; rolled-back tables never
   visible).
2. **Change-feed errors swallowed.** HTTP used infallible
   `changes_since`, WebSocket used `wait_changes_since`: a corrupt
   segment looked exactly like "no events". Fix:
   `try_wait_changes_since` added; HTTP returns the error (corrupt =
   HTTP 500), WebSocket sends an error frame and ends the
   subscription; `changes_since_as` and new `try_field_lineage`
   propagate too. Regression:
   `try_wait_since_surfaces_corruption_not_empty_page`.

## Full review by area (confirmed defects fixed)

### Storage / WAL / transactions / core / types / crypto (17)
checkpoint truncating WAL under an active storage transaction;
vacuum failure leaving partial generation (storage + MVCC);
hot_snapshot missing the cold tier and fsync; mid-file WAL
corruption treated as torn tail silently; replay applying ops after
Commit/Abort; `fetch_for_index` panic under locks; page slot
directory unverified; untrusted-size allocations (index page, types
array, tiered manifest/cold, WAL frame, overflow); VersionCache
count-only bound + purge leak; tiered manifest validation;
savepoint not bound to its transaction (lock stealing);
update/delete writing WAL before txn check; Interval/Decimal/Uuid/
Date overflow and panic; audit secret redaction (JSON/Bearer),
append/rotation race, unbounded read; silent legacy migration
failure; encrypted raw-key header validation; float `values_equal`
false duplicates.

### SQL / catalog / schema / transform / evolution (12)
Grant bypasses via temp-owned statements, non-literal SRF table
arguments, SRF in UPDATE..FROM/DELETE..USING, correlated subquery
outer refs; side-effect functions (`nextval`/`setval`/advisory
locks) without privileges; parser depth bypasses (NOT/unary/power,
binary chains, nested JSON, transform parser) causing stack
overflow; unbounded `lpad`/`rpad`/`||`/`string_agg`; separator
injection in grants/catalog serialization making databases
unopenable; drop_table leaving partition/view references then
panic; sidecar save races and silent reset on corruption (incl.
evolution approval resurrection); advisory-lock leaks on
Drop/lease expiry; unchecked arithmetic (interval/money/decimal/
quantity/window); memory/disk divergence on persist failure.

### Server / protocol / CLI (19)
FENCE/STATUS_PROBE authentication bypass for certificate-only
standbys; consensus/replication classification executing CALL and
schema/policy/function DDL locally; HTTP pre-auth body cap bypassed
by any fake Authorization header; replication listener without
pre-auth bounds; PG password message up to 320MiB pre-auth;
quadratic JSON parser; parameter-count overflow/allocation; unbounded
prepared statements/portals/REST transactions/WS subscriptions;
REST transaction global lock during SQL; unbounded WS outbound
channel; replication ACK forgery; follower snapshot/ENTRY bounds;
blob chunk index overflow; information leaks (health, database
list, WS server channel); replication session identity not restored
on watermark failure; DROP DATABASE race and grant persist
divergence; CLI pidfile killing arbitrary processes and echoed
passwords; CLI backup path traversal; hot backup missing
users/tokens in consensus layout and whole-file SHA256.

### Consensus / cluster / SDKs (21)
Raft: follower commit beyond verified entries (permanent
divergence); concurrent membership changes (split brain); swallowed
term/vote persist failure (double vote); snapshot install race
restoring over newer state; non-atomic log append; quorum read
returning stale after step-down; volatile-function guard gaps;
local apply errors skipped forever. Sharding: copy/cleanup deleting
the newest copy; version-rejected writes acknowledged as success;
write acknowledgement without quorum; absurd fence/version values;
fence persist race. Resources: pre-auth frame allocation and
unbounded peer maps; streamed snapshot disk bound and replication
lock hold; recovery loading all snapshots into RAM; connection-pool
stale address and unbounded DNS/TLS handshake; hostname membership
rejected; restore failure leaving the applier on an abandoned
directory and Windows path escapes. SDKs: missing read timeouts
(Dart/Rust/TS REST), counter-driven allocations and unbounded REST
bodies, Go timeout doc/code mismatch.

Cross-boundary follow-ups also fixed: cold tier included in
server/CLI backup file lists, checksums, encryption and restore;
SQL callers migrated to `try_register_index`; legacy migration in
auth/tokens uses the checked variant.

## Honest remaining limits (not fixed, by design or scope)

- ~~**Seven SDKs still have no TLS**~~ — closed later the same day
  (2026-12-22): Go, Java, Kotlin, PHP, Swift, Dart and .NET all
  gained verified TLS (CA-bundle pinning, hostname check, plain TCP
  still default, no skip-verify) with per-SDK TLS tests. Static
  review only on this machine (no toolchains); CI is the proof.
  See `docs/TLS_SHARD_WIRING_2026-12-22.md`.
- ~~**SQL sharding is still not wired into the server product
  path**~~ — closed later the same day (2026-12-22):
  `shard_wiring.rs` routes declared sharded tables on the HTTP,
  VZP and PG paths (`shard_wiring` tests 6/6 locally, loopback
  only; shard channel still plaintext + shared secret). See
  `docs/TLS_SHARD_WIRING_2026-12-22.md`.
- No WAN / independent-device / power-loss proof for consensus or
  sharding; 10M-row reopen+COUNT still unproven (no retest, per
  Ibrahim's instruction). The project remains pre-production.
- Behaviour changes to know: `checkpoint()` during an active
  storage transaction is now an explicit error; a corrupt sidecar
  now blocks open instead of silently resetting; FENCE/PROBE with a
  certificate pin requires an actual client certificate; shard
  writes require a quorum by default (degraded mode is explicit
  opt-in); parser chain depth is capped at 64.
- Dart/Go SDK changes were static-reviewed only (no toolchains on
  this machine); their CI jobs are the proof. The same applies to
  the seven-SDK TLS work above.

## Verification (local, 2026-12-22)

- `cargo check --workspace --all-targets` — clean.
- `cargo test -p vazi-sql` (full crate) — all passed.
- Storage/WAL/txn/core/types/crypto — 113 tests passed.
- Consensus and cluster full suites — passed; TS/Rust/Python SDK
  limit tests — passed.
- Server/CLI/protocol suites — passed, including replication_lsn
  8/8 after fixing snapshot install (logical-dump restore is now
  one transaction instead of thousands of autocommit fsyncs, and
  the watermark lands atomically with the restored data).
