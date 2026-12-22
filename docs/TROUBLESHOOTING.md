# Vazi DB — Troubleshooting and FAQ

> **بالعربية باختصار:** أغلب المشاكل حلها في هذه الصفحة: السيرفر مش
> بيقوم، الاتصال مرفوض، الإصدار متقاعد، الترحيل محظور، أو النسخة
> الاحتياطية. ابدأ دائمًا بـ `vazi diagnostics <dir>`.

Start every investigation with `vazi diagnostics <data-dir>` — it
summarises disk, WAL health, encryption, TLS, active revision and row
counts without starting the server ([OBSERVABILITY.md](OBSERVABILITY.md)).

## Server will not start

- **"fails closed with no users"** — by design. Create the first admin
  (`vazi user create <data-dir> admin admin`, password via
  `VAZI_USER_PASSWORD`) or set `VAZI_ADMIN_PASSWORD` on first start.
  `--allow-anonymous` is dev-only and grants admin.
- **Encrypted database refuses to open** — the key is missing or wrong
  (`VAZI_ENCRYPTION_PASSPHRASE` / `VAZI_ENCRYPTION_KEY_HEX`), or a
  plaintext database was opened with a key set. Both fail closed on
  purpose; see [SECURITY_GUIDE.md](SECURITY_GUIDE.md).
- **Corruption abort on open** — heap pages are CRC-verified; a failed
  checksum stops the open rather than returning bad data. Restore from
  a verified backup ([OPERATIONS.md](OPERATIONS.md)) and keep the
  corrupt directory for analysis.
- **Two servers, one data directory** — one process per data
  directory, enforced by the `vazi.lock` advisory lock; the error
  names the holder pid. Check
  `vazi server status --data-dir <dir>` before starting another.

## Connection problems

- **Connection refused** — check the server is running and which ports
  it bound: VZP default 7654, HTTP (REST/WS/Portal/Studio) 7655,
  PG-wire off unless `--pg-port` is set.
- **TLS handshake / certificate errors** — clients always verify; there
  is no skip-verify mode. For a self-signed dev certificate, pin its
  exact `cert.pem` (`vazi query --tls-ca cert.pem`, SDK CA option).
  With `--tls-require`, plaintext clients are refused, including
  PG-wire startup without SSL.
- **Auth failures** — check user/role and token expiry/revocation;
  failures are in the audit log (`vazi audit list <dir> --category auth`).
- **Permission denied after granting** — granting anything makes a user
  *restricted*: all access then needs matching table/column grants.
  Grant the missing surface or use a role-baseline user
  ([SECURITY_GUIDE.md](SECURITY_GUIDE.md)).

## Schema and migration problems

- **"revision retired"** — new sessions cannot pin a retired revision
  (CLI inspection can pass `--allow-retired`). Pin a serving revision,
  or check who still depends on the old one:
  `vazi evolution fabric list|graph <dir>`.
- **Retirement blocked** — a live lease or a registered Fabric consumer
  still depends on the revision/column. The error names the dependents
  (EN+AR). Drain/deregister them first; that guard is the point.
- **Migration BLOCKED / rollback refused** — rollback happens only via
  a verified inverse transform; lossy changes without a recorded
  policy are refused. Read the migration status and the compatibility
  report: `vazi compat check <dir> migration:<id> [--lang ar]`.
- **Gate evaluation blocked a change** — that is the Verified Evolution
  Gate working: read the evidence report under
  `<dir>/vazi-evolution-evidence/` (broken/changed queries, integrity,
  perf). Fix the change or the workload, then re-evaluate; approvals
  are single-use and bound to the exact change hash
  ([EVOLUTION_FABRIC.md](EVOLUTION_FABRIC.md)).
- **Fractional money error** — a transform produced a fraction of a
  minor unit (e.g. 10.505 USD into cents). Vazi errors instead of
  rounding silently; fix the data or the transform.

## Query problems

- **Slow query** — `EXPLAIN ANALYZE` for measured rows/time, `ANALYZE`
  to refresh statistics, then index coverage. Parallel execution helps
  large scans/aggregations automatically
  ([PARALLEL_QUERY.md](PARALLEL_QUERY.md)).
- **Write conflict errors** — no-wait locking fails fast instead of
  deadlocking. Retry the transaction; if conflicts are frequent,
  shorten transactions or partition hot rows.
- **Statement timeout** — raise the timeout deliberately or optimise
  the query; check the slow-query log.
- **Arabic search misses** — full-text search normalises ة/إ/تشكيل
  variants; make sure you query through `vazi fts`/the FTS index, not
  `LIKE`, for normalised matching.

## Backup, restore, replication

- **Hot backup needs a token** — `vazi backup hot` talks to the running
  server; set `VAZI_TOKEN`. Writers pause during the copy.
- **PITR target rejected** — targets before the backup's `base_lsn`
  are impossible (no undo log). Archive WAL before checkpointing it
  away (`vazi backup archive-wal`).
- **Restore into a non-empty directory** — use `--force` only when you
  mean it; verify first with `vazi backup verify`.
- **Standby lag / failover** — check lag in the replication status
  endpoint for leader–follower mode
  ([DISTRIBUTED_REPLICATION.md](DISTRIBUTED_REPLICATION.md)); the
  WAL-shipping standby promotes manually
  ([REPLICATION.md](REPLICATION.md)), and consensus mode fails over
  automatically ([CONSENSUS_HA.md](CONSENSUS_HA.md)).

## FAQ

**Is Vazi a wrapper around SQLite/Postgres?**
No. Storage, WAL, indexes, MVCC and SQL are Vazi's own Rust code.
External crates are crypto/TLS only ([ARCHITECTURE.md](ARCHITECTURE.md)).

**Can old and new app versions really share one database?**
Yes — that is the core design. Sessions pin a schema revision; values
project through registered transforms by stable field identity, both
directions ([SCHEMA_EVOLUTION.md](SCHEMA_EVOLUTION.md)).

**Does each developer see other developers' data?**
No. Each developer runs their own Vazi instance and data directory.
On a shared server, users/roles/grants isolate applications
([SECURITY_GUIDE.md](SECURITY_GUIDE.md)).

**Can it store images, audio and video?**
Yes — `BINARY` values to 128 MiB in one record out of the box,
records to 256 MiB by default (1 GiB configurable), plus a
streaming blob API with chunked upload/download for bounded
memory ([MEDIA_STORAGE.md](MEDIA_STORAGE.md)).

**Which SDKs can I use?**
Rust, TypeScript, Python, Go, Java, .NET, Kotlin/JDBC, PHP, Swift
and Dart, plus REST, GraphQL and the PostgreSQL wire frontend
([INTEGRATIONS.md](INTEGRATIONS.md)).

**How do I get it?**
The Rust crates are on crates.io and `@vazi/database` is on npm;
you can also build from source ([../INSTALL.md](../INSTALL.md)).

**How do I try it in one command?**
`vazi demo` seeds and runs the two-version game demo and prints the
results. The full playable demo is `examples/demo-game/`
([EXAMPLES.md](EXAMPLES.md)).

**Where do I report a bug or a vulnerability?**
Bugs: with `vazi diagnostics` output and reproduction steps.
Vulnerabilities: privately to the project owner — see
[../SECURITY.md](../SECURITY.md).
