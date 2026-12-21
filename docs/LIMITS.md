# VAZI-DB — known limits (honest list)

Last updated: 2026-12-21 (production-hardening Phase 5).
This page states plainly what VAZI-DB does **not** do yet, or does
only within bounds. If a claim elsewhere contradicts this page, this
page wins and the other text is a bug. Sources:
`docs/ENGINEERING_REVIEW_2026-12-20.md`,
`docs/PERFORMANCE_BENCHMARKS_2026-12-21.md` (Phase 4 measurements),
`docs/PHASE2_MEMORY_STORAGE_DESIGN.md`,
`docs/PHASE3_DISTRIBUTED_DESIGN.md`, `docs/MULTI_HOST_TEST_PLAN.md`,
`SECURITY.md`, `fuzz/README.md`.

Status in one line: **pre-production**. A real, wide-feature engine
whose schema-evolution core is its strength; not yet a production
replacement for PostgreSQL/MySQL, not a proven multi-host
distributed database, and not an analytical engine.

## Memory and scale (the biggest limit)

- MVCC version chains and indexes are **resident in RAM**. Measured
  Phase 4 (2026-12-21, shared VM, `items` table): **≈2.9 KiB RSS per
  row** after load (361 MiB @100k rows, 2,873 MiB @1M rows).
- **10M rows did not complete** on the 8 GiB benchmark VM: load was
  aborted by the RSS guard after 1,460,000 rows at ≈4.2 GiB RSS.
  Extrapolating the two measured points, 10M rows would need
  ≈29 GiB. There are no 10M VAZI numbers; none are estimated in the
  benchmark tables.
- Lazy versions via the buffer pool (metadata-only RAM) are designed
  (Phase 2) but **not implemented**. Practical dataset size today is
  bounded by RAM, with headroom for version history.
- Reopen/recovery rebuilds version chains and indexes in RAM:
  3.2 s @100k rows, **36.8 s @1M rows** (clean restart; SQLite ~ms,
  PostgreSQL ~3 s process restart in the same run).
- Disk footprint is large: 697 MiB @1M rows vs SQLite 51 MiB (13.6×)
  and PostgreSQL 101 MiB in the same run (triple write:
  WAL + heap + change-log, plus record encoding). Shrinking it needs
  a format/downgrade decision that has not been taken.
- Load throughput 6.0–6.7k rows/s vs 34–58k for the comparators in
  that run; write/txn throughput is fsync-bound for everyone and
  VAZI is roughly 2× behind (extra fsync per commit; merging the
  change-log into the storage transaction is future work).
- Index `COUNT` scans materialise matching rows (no index-only
  path): 598/s @100k, 38/s @1M vs SQLite 34k/3.1k.
- Concurrent readers scale **negatively** in the Phase 4 run
  (4 readers slower than 1: read-path lock contention). Joins are
  ~5× behind SQLite, ~10× behind PostgreSQL there. Point reads are
  the competitive path (59.7k ops/s embedded @100k).
- Benchmark caveats: single run per workload on a shared VM,
  PostgreSQL defaults, no dedicated-hardware or long-soak claims.
  See the benchmark doc for methodology before quoting numbers.

## Distribution (not proven multi-host)

- Raft consensus, leader–follower replication, network sharding and
  SQL routing are implemented and tested **on one host only**:
  loopback, multiple processes on one machine, and a local fault
  proxy (latency/drop/TCP-cut injection). **Multi-host / WAN /
  independent-machine behaviour is not proven.**
  `docs/MULTI_HOST_TEST_PLAN.md` is the plan to prove it; it has not
  been executed on independent machines. Until it has, no
  multi-host, multi-region, power-loss, or production-HA claim.
- Replication promotion is **manual**, fencing is best-effort: if the
  old primary is alive but unreachable, it can keep writing —
  operational split-brain is possible. Automatic failover is the
  consensus mode, not replication.
- Sharding: cross-shard transactions are refused (no 2PC),
  cross-shard JOINs/subqueries/aggregates are refused or bounded
  scatter-gather with an explicit row cap; there is no Raft group
  per shard. This is not a Spanner/CockroachDB-class distributed
  SQL claim.
- Users, tokens, audit log and streaming blobs are **node-local**
  (not replicated by consensus). Multi-database mode is refused in
  consensus mode.
- Crash-fault only: a compromised/malicious node (Byzantine) is out
  of scope.

## Blobs and media

- Streaming blobs are standalone files under `<data_dir>/blobs/`:
  **not in the WAL and not replicated by consensus** — the row
  referencing a blob replicates, the blob does not, and blob
  mutations are refused (501) in consensus mode. Since hardening
  Phase 5, committed blobs **are included in full and hot backups**
  (with checksums and backup encryption) and restored with them;
  PITR consistency is partial: blobs stamped after the target LSN
  are excluded, but incremental/WAL archives carry no blobs, so a
  blob created after the base backup is absent and one deleted after
  it returns.
- Blobs are **plaintext on disk**. With encryption at rest enabled,
  blob endpoints refuse (501) rather than store media unencrypted
  next to an encrypted database; use a `BINARY` column for encrypted
  media today (128 MiB values / 256 MiB record cap; streaming blob
  default max 1 GiB).
- No per-blob ACLs: any authenticated identity can read committed
  blobs and list metadata. A crash between blob commit and the row
  insert leaves an orphan blob (listable, deletable), by design.

## Backup and PITR

- PITR restores to a **target LSN, not a wall-clock time**, and not
  before the base backup's `base_lsn` (no undo log). An archive with
  a gap after `base_lsn` is rejected rather than silently skipping
  transactions.
- Continuous WAL archiving snapshots the whole segment on an
  interval (default 60 s), it is not per-frame streaming: **RPO is
  the archive interval**, and PITR granularity is bounded by it.
- Encrypted WAL archives are bound to byte offsets and cannot chain
  across a checkpoint; take a fresh base backup after checkpointing.
- Blobs are outside backup/PITR (above). Restore rehearsal
  (`backup verify`) is the operator's job; archiving failures are
  logged/metered but do not stop the server.

## Security posture

- **Encryption at rest is opt-in; plaintext at rest is the default.**
  Enable it explicitly (`VAZI_ENCRYPTION_PASSPHRASE` /
  `VAZI_ENCRYPTION_KEY_HEX`). `users.txt`/`tokens.txt`/`audit.log`
  are not encrypted (0600, hashes only). Blobs are never encrypted
  (above).
- On the wire, since Phase 1 plaintext is **loopback-only by
  default**: binding a non-loopback host without TLS refuses to
  start, for the client listeners, replication and consensus alike.
  The only escape is the explicit, loudly-logged
  `allow_insecure_plaintext_remote` override
  (`VAZI_ALLOW_INSECURE_PLAINTEXT_REMOTE=1`,
  `--allow-insecure-plaintext-remote`) — trusted private network or
  TLS-terminating proxy only. On loopback, plaintext remains
  possible: passwords/tokens then cross in cleartext locally.
- TLS has **no CRL/OCSP revocation checking**. Self-signed
  certificates are for development (clients pin the exact cert);
  there is no insecure/skip-verify client mode.
- Authorization is deliberately **not strict-SQL default-deny**:
  users never granted anything keep role-baseline access; granting
  makes a user restricted. Admins bypass grants/RLS; embedded
  sessions without an identity are unrestricted local access.
  `--allow-anonymous` is dev-only and grants admin.
- No LDAP/OIDC/SSO, no external KMS/HSM integration, no external
  security audit has been performed. Audit log has no hash-chain
  tamper evidence. Some primitives are hand-rolled (SHA-256/HMAC/
  PBKDF2 legacy path); Argon2id, ChaCha20-Poly1305 and TLS use
  vetted crates (see `SECURITY.md`).
- Parser/decoder recursion is capped: SQL expression nesting is
  limited to 64 in the parser, and value decoding rejects ARRAY
  nesting beyond 128 levels (`MAX_VALUE_NESTING_DEPTH`, Phase 5 —
  before the cap, a crafted ~100 KiB nested-array value aborted the
  process with stack overflow; regression-tested).

## SQL and engine semantics

- PostgreSQL wire protocol is a documented subset
  (`docs/PG_COMPATIBILITY.md`): md5/SCRAM auth is impossible against
  Argon2id password storage, catalog joins and psql `\d` are
  unsupported.
- Transactional DDL has no DDL isolation (other sessions can see
  uncommitted catalog changes).
- SERIALIZABLE validation is table-level (false aborts possible);
  READ COMMITTED aborts write conflicts instead of waiting;
  `FOR UPDATE` is no-wait.
- Indexes are B+Tree only (no partial/expression/covering/GIN/BRIN,
  no concurrent index build). Vacuum is manual/incremental-step;
  there is no autovacuum/auto-checkpoint daemon behaviour to rely
  on. Catalog is rewritten whole on DDL; schema revision history is
  not pruned.
- One logical database per server process/cluster (named databases
  exist in standalone mode; refused under consensus).
- Vector search, graph and time-series operations exist with the
  bounds in `docs/UNIFIED_MULTIMODEL.md`; do not read them as
  pgvector/Neo4j/ClickHouse-class maturity.

## Platforms and proof levels

- Linux x86-64 is the built-and-tested platform. Windows/macOS are
  source-build paths, not locally tested binaries. Termux/Android
  is a source-build path **untested on a device** here (cross-built
  aarch64 binaries exist; on-phone behaviour is unverified).
- Fuzzing is deterministic mutation fuzzing (SQL, VZP/1,
  record/value encoding, WAL codec), not coverage-guided fuzzing.
  Short runs prove panic-freedom on sampled seeds only. The
  fuzz/audit CI workflow (`.github/workflows/fuzz-audit.yml`) runs
  only after Ibrahim uploads it to GitHub himself — the GitHub
  connector refuses workflow files.
- Test counts are dated snapshots, not guarantees: 543 Rust tests
  passed + 2 ignored at Phase 4 (2026-12-21); the Phase 5 final
  count replaces it after the full run (see
  `docs/RELEASE_CANDIDATE.md`).
