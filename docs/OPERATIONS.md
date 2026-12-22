# Vazi DB — Operations

## Running
- Server: `vazi server start --data-dir <dir> [--port 7654] [--http-port 8080] [--pg-port off] [--detach]`
  or the `vazi-server` binary directly. First admin: `VAZI_ADMIN_PASSWORD=…`
  on first start, or `vazi user create <data-dir> admin admin` beforehand.
  The server fails closed with no users unless `--allow-anonymous` (dev only).
- Status/stop: `vazi server status|stop --data-dir <dir>` (pidfile + protocol probe).
- Health/metrics: `GET /v1/health` (public), `GET /v1/metrics` (admin).
- Portal/Studio: `GET /portal/`, `GET /studio/` on the HTTP port.

## Data directory
`data.vazi` (pages), `wal.log`, `users`/`tokens` stores (0600),
`audit.log`, `vazi.lock`. One database per server process; **one
process per data directory, enforced**: opening a directory takes
an advisory `flock` on `vazi.lock` (held by the server and by any
embedded `Database` handle), so a second server — or a CLI command
opening the directory — fails immediately naming the holder pid
instead of corrupting the database. The kernel releases the lock
when the holder dies (clean shutdown or `kill -9` alike), so there
is no stale lock to clean up on Unix; the pid recorded in
`vazi.lock` is diagnostic only. Opening the same directory twice
*within* one process (embedded use) is still tolerated
(reference-counted) — two servers in one process are not: server
start and offline conversions take the lock exclusively. On
non-Unix platforms the lock is a create-new file; after a crash an
operator may need to delete a stale `vazi.lock` manually (the
error message says so).

## Backup / restore / PITR
Three backup modes: **offline** `create` (stop the server first;
creation opens the DB and checkpoints), **hot** `backup hot` against a
running server (writers pause during the copy; needs `VAZI_TOKEN`), and
**incremental** `backup incremental --base <previous>`. Any of them can
be sealed with `--encrypt` (`VAZI_BACKUP_PASSPHRASE`; hot backups use
the server-side passphrase).

```bash
vazi backup create <data-dir> <backup-dir>     # checkpoint + copy + manifest + SHA256SUMS + logical.sql + schema.sql
vazi backup list <backups-root>
vazi backup verify <backup-dir>                # checksums + query proof on a throwaway copy
vazi backup restore <backup-dir> <dest-dir> [--force]
vazi backup export <data-dir> <out.sql> [--schema-only]
```

Point-in-time recovery: after a base backup, archive the WAL segment
before checkpointing it away, then restore with a target LSN:

```bash
vazi backup archive-wal <data-dir> <archive-dir>   # wal-<first>-<last>.log + .sha256
vazi backup restore <backup-dir> <dest-dir> --wal-archive <file> --target-lsn <N>
```

Restore installs only WAL frames with `lsn <= N`; recovery replays
committed transactions whose Commit frame is within the target.
Targets before the backup's `base_lsn` are rejected (no undo log),
and so is an archive that starts after `base_lsn + 1` (a checkpoint
truncated the intervening frames — restoring would silently miss
transactions).

**Continuous WAL archiving** (server-side): set `wal_archive_dir`
(config file, `VAZI_WAL_ARCHIVE_DIR`, or `--wal-archive-dir`) and
optionally `wal_archive_interval_secs` (default 60;
`VAZI_WAL_ARCHIVE_INTERVAL_SECS` / `--wal-archive-interval-secs`).
Every interval — and once more on clean shutdown — the server
snapshots the complete-frame prefix of `wal.log` (partial/torn
tail frames are never archived) into the archive directory as
`wal-<first>-<last>.log` + `.sha256`, the same format
`archive-wal` writes and `restore --wal-archive` consumes. Each
file is a whole segment from the last checkpoint; within a segment
a newer snapshot supersedes (and removes) older ones, since
`--target-lsn` can still reach any point inside it. A checkpoint
starts a new segment; earlier segment files are kept. Restore can
chain several plaintext archives (`--wal-archive a --wal-archive
b`, merged/deduplicated by LSN); encrypted archives are bound to
their byte offsets, so only snapshots of one segment combine —
after a checkpoint, take a fresh base backup (hot backup
checkpoints, so `backup hot` + archiving is the natural pairing).
Archive failures never crash the server: they are logged
(`wal_archive_failed`), audited, and visible as
`wal_archive_health=error` in `GET /v1/health` plus
`wal_archive_errors_total` / `wal_archive_last_error` /
`wal_archive_last_lsn` in `GET /v1/metrics` — alert on them, PITR
coverage is stale until archiving recovers. Put the archive
directory on separate storage from the data directory. Still run
`backup verify` on a schedule, and rehearse restores.

## Audit log
`<data-dir>/audit.log`, append-only, fsynced, 0600. Categories:
`auth`, `permission`, `schema`, `migration`, `backup`, `restore`,
`admin`. Read with `vazi audit list <data-dir> [--category X] [--limit N]`
or `GET /v1/admin/audit` (admin). Passwords/tokens are never written
(defensive redaction is applied to every field). Auth successes are
recorded at login (VZP/PG/HTTP) and admin actions; auth failures and
permission denials are always recorded. Rotation is by size
(`VAZI_AUDIT_MAX_BYTES`/`VAZI_AUDIT_KEEP`). See
[OBSERVABILITY.md](OBSERVABILITY.md).

## Crash recovery
Commit = WAL Commit frame fsynced before the reply. On open, heap pages
are checksum-verified (corruption aborts the open), committed WAL is
replayed, uncommitted/torn tail is discarded. Verified by a kill -9
integration test (committed-prefix consistency). Checkpoint
(`vazi checkpoint <data-dir>`) flushes pages and truncates the WAL;
LSNs never reuse.

## Security and deployment notes

Plain TCP/HTTP/WS/PG is the default for loopback/trusted networks;
enable TLS with `--tls-cert/--tls-key` or `--tls-self-signed`
(+ `--tls-require`) and encryption at rest with
`VAZI_ENCRYPTION_PASSPHRASE` — see [SECURITY_GUIDE.md](SECURITY_GUIDE.md).
The server runs a thread per connection. High availability comes
in three modes: leader–follower replication with sync/async
standbys ([DISTRIBUTED_REPLICATION.md](DISTRIBUTED_REPLICATION.md)),
WAL-shipping standby with manual failover
([REPLICATION.md](REPLICATION.md)), and Raft-style consensus with
automatic leader failover ([CONSENSUS_HA.md](CONSENSUS_HA.md)).
Continuous WAL archiving snapshots whole segments at the archive
interval, which sets PITR granularity; after a checkpoint, pair
archiving with a fresh base backup. Monitoring: `/v1/metrics` +
`/v1/health`, `vazi diagnostics <dir>`, audit and slow-query logs —
see [OBSERVABILITY.md](OBSERVABILITY.md).
