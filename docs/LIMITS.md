# VAZI-DB — known limits (honest list)

Last updated: 2026-12-22 (SDK TLS for seven SDKs + SQL shard wiring;
see `docs/TLS_SHARD_WIRING_2026-12-22.md`).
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

## Memory and scale

- **Lazy versions are implemented** (2026-12-21,
  `docs/LAZY_VERSIONS_DESIGN.md`): MVCC chains keep metadata only
  in RAM; version payloads fetch through the storage buffer pool
  (default 1024 pages = 8 MiB) with a bounded payload cache
  (default 16,384 records, `VAZI_VERSION_CACHE_RECORDS`). Blob
  texts and the change log are likewise disk-backed (segment
  metadata + an 8,192-event tail in RAM). Measured after, same
  suite/VM class (shared, contended; single runs): RSS after load
  **139 MiB @100k rows** (was 353) and **540 MiB @1M rows** (was
  2,873); peak RSS 403 MiB @100k, 2,748 MiB @1M (analytic scans
  and recovery still materialise result rows). Metadata +
  indexes still grow ~0.45 KiB/row between those scales, so RAM
  still bounds dataset size — at a far higher ceiling.
- 10M rows: **not completed**. A guarded retry on 2026-12-21
  (`docs/LAZY_10M_ATTEMPT_2026-12-21.md`) loaded **848,000 rows
  in 162.2 s** and stopped by its own RSS guard at 450,652 kB,
  because only ~0.55 GiB was actually available on the shared VM
  (balloon holding ~6.3 GiB of 8 GiB); the stop point is a
  guard/VM bound, not a measured engine ceiling. Measured RSS
  slope 100k→848k was ~0.41 KiB/row, so 10M RSS is *estimated*
  (not measured) at ~4.0 GiB; completing 10M needs a machine
  with >~4.5 GiB actually available. The full Phase 4 suite at
  10M (analytic workloads included) has not been run.
- Reopen/recovery is **not** improved yet: 4.2 s @100k rows,
  56.2 s @1M rows in the lazy run (WAL replay of the un-checkpointed
  load + `COUNT(*)` fetching payloads; clean restart). Checkpoint
  before shutdown and an index-only count path are future work.
- Disk footprint is large: ~697 MiB @1M rows vs SQLite 51 MiB
  (13.6×) and PostgreSQL 101 MiB in the Phase 4 run (triple write:
  WAL + heap + change-log, plus record encoding). Shrinking it
  needs a format/downgrade decision that has not been taken.
- Load throughput in the lazy runs was 2.8–2.9k rows/s on a
  contended shared VM (Phase 4 measured 6.0–6.7k); write/txn
  throughput is fsync-bound for everyone and VAZI is roughly 2×
  behind (extra fsync per commit; merging the change-log into the
  storage transaction is future work).
- Payload-fetching scans are slower than the old all-in-RAM
  engine: point reads 15.5k ops/s @100k / 10.7k @1M in the lazy
  runs (Phase 4: 59.7k / 40.3k, less contended VM), index `COUNT`
  still materialises matching rows (no index-only path), and
  GROUP BY/JOIN full scans decode every payload (~7 s per 1M-row
  scan in the lazy run). Parallel payload decode and index-only
  count are the documented next steps.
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
- Sharding: since 2026-12-22 the SQL router is wired into the
  server client path (HTTP/VZP/PG via `shard_wiring.rs`, opt-in
  `shard_members`/`shard_tables`; tests 6/6 on loopback).
  Cross-shard / local+shard write transactions commit atomically
  via two-phase commit since 2026-12-22 (durable prepare,
  coordinator decision log, recovery re-drive;
  docs/CROSS_SHARD_2PC_2026-12-22.md; loopback proof only, every
  owner a participant so a down owner aborts, in-doubt prepared
  transactions block conflicting writers/DDL until resolved).
  Cross-shard JOINs/subqueries/aggregates are refused or bounded
  scatter-gather with an explicit row cap; there is no Raft group
  per shard. Routing covers the primary database only, is refused
  in combination with consensus/replication modes, table/column
  grants are not enforced on shard nodes. The SQL shard channel
  supports mTLS since 2026-12-22 (`shard_tls_ca/cert/key`, see
  docs/SHARD_MTLS_2026-12-22.md); without it the channel is
  plaintext TCP with an optional shared secret (trusted network
  only); the WP-6 KV channel in vazi-cluster supports mTLS the
  same way (docs/CLUSTER_MTLS_2026-12-22.md). This is not a Spanner/CockroachDB-class
  distributed SQL claim.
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
- TLS revocation: optional **CRL checking** for mTLS client
  certificates (`tls_client_crl`, PEM X.509 CRL bundle from the
  client CA) and for the replication primary certificate
  (`replication_tls_crl`), failing closed on listed/unknown
  status or an expired CRL; CRLs load once at startup (rotate =
  restart). **No OCSP** checking (rustls has no OCSP client),
  and no CRL option yet in the client SDKs or on the
  fingerprint-pinned consensus/shard channels (revoke there via
  the identity registry / CA rotation). Self-signed
  certificates are for development (clients pin the exact cert);
  there is no insecure/skip-verify client mode. All SDKs (Rust,
  TypeScript, Python, Go, Java, Kotlin, PHP, Swift, Dart, .NET)
  now support verified TLS via a CA-bundle path with plain TCP as
  the default, but the seven added 2026-12-22 are static-reviewed
  only (no toolchains on the build machine) until their CI jobs
  pass; the Swift Apple (Network/Security) path has no
  fake-server test and is static-review only even in CI.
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
- Transactional DDL is isolated by committed snapshot: while a
  DDL transaction is open, other sessions and new connections read
  the pre-transaction catalog/schema; only the owner sees its
  uncommitted DDL (2026-12-22, see
  `docs/EXTERNAL_REVIEW_FIXES_2026-12-22.md`). Grant/compat meta
  changed by another session mid-DDL-transaction is not rolled
  back with the DDL snapshot, and the COMMIT crash window (meta
  persisted before the data transaction) remains.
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
