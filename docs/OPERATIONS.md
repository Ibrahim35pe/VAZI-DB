# Vazi DB — Operations (v0.1.0)

## Running
- Server: `vazi server start --data-dir <dir> [--port 7654] [--http-port 8080] [--pg-port off] [--detach]`
  or the `vazi-server` binary directly. First admin: `VAZI_ADMIN_PASSWORD=…`
  on first start, or `vazi user create <data-dir> admin admin` beforehand.
  The server fails closed with no users unless `--allow-anonymous` (dev only).
- Status/stop: `vazi server status|stop --data-dir <dir>` (pidfile + protocol probe).
- Health/metrics: `GET /v1/health` (public), `GET /v1/metrics` (admin).
- Portal/Studio: `GET /portal/`, `GET /studio/` on the HTTP port.

## Data directory
`data.vazi` (pages), `wal.log`, `users.vazi`, `tokens.vazi`,
`audit.log`. One database per server process; one process per data dir
(no multi-process locking in v0.1.0 — do not run two servers on one dir).

## Backup / restore / PITR (Phase 13)
Backups are **offline/quiesced**: stop the server first (creation opens
the DB and checkpoints; writes racing the copy are not captured).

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
Targets before the backup's `base_lsn` are rejected (no undo log).
There is no continuous archiving daemon and no incremental backup in
v0.1.0; schedule `backup create`/`archive-wal` externally (cron).

## Audit log
`<data-dir>/audit.log`, append-only, fsynced, 0600. Categories:
`auth`, `permission`, `schema`, `migration`, `backup`, `restore`,
`admin`. Read with `vazi audit list <data-dir> [--category X] [--limit N]`
or `GET /v1/admin/audit` (admin). Passwords/tokens are never written
(defensive redaction is applied to every field). Auth successes are
recorded at login (VZP/PG) and admin actions; auth failures and
permission denials are always recorded. No rotation in v0.1.0 —
rotate externally by moving the file while the server is stopped.

## Crash recovery
Commit = WAL Commit frame fsynced before the reply. On open, heap pages
are checksum-verified (corruption aborts the open), committed WAL is
replayed, uncommitted/torn tail is discarded. Verified by a kill -9
integration test (committed-prefix consistency). Checkpoint
(`vazi checkpoint <data-dir>`) flushes pages and truncates the WAL;
LSNs never reuse.

## Known operational limits (honest)
Plain TCP/HTTP/WS/PG is the default (loopback/trusted networks
only); enable TLS with `--tls-cert/--tls-key` or `--tls-self-signed`
(+ `--tls-require`) and encryption at rest with
`VAZI_ENCRYPTION_PASSPHRASE` — see SECURITY.md. Thread-per-connection;
no replication or continuous WAL archiving; change-log retention
unbounded. Monitoring: `/v1/metrics` + `/v1/health` (disk space, WAL
health), `vazi diagnostics <dir>`, audit log rotates by size
(`VAZI_AUDIT_MAX_BYTES`/`VAZI_AUDIT_KEEP`). Backups: full,
incremental (`--base`), hot (`vazi backup hot`, writers pause during
copy), optionally encrypted (`--encrypt`). See docs/FEATURE_STATUS.md.
