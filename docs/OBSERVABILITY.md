# Vazi DB — Observability and monitoring

> **بالعربية باختصار:** راقب Vazi من أربع جهات: فحص الصحة والمقاييس عبر
> HTTP، أمر التشخيص، سجل التدقيق، وسجل الاستعلامات البطيئة — وكلها
> بيانات حقيقية من المحرك، مش أرقام تجريبية.

Everything below reports live engine data. There are no fake charts:
the Portal/Studio, metrics endpoint and diagnostics all read the same
running state.

## Health and metrics (HTTP)

```bash
curl http://127.0.0.1:7655/v1/health     # public liveness
curl -H "Authorization: Bearer <admin-token>" http://127.0.0.1:7655/v1/metrics
```

- `GET /v1/health` — public; use it for load-balancer/uptime checks.
- `GET /v1/metrics` — admin only; disk space, WAL health and engine
  counters. Poll it from your monitoring system and alert on disk
  headroom and WAL growth.
- Portal (`/portal/`) and Studio (`/studio/`) on the HTTP port show
  schema, sessions/leases, migrations and monitoring views over live
  data, in English and Arabic RTL.

## Diagnostics command

One command summarises a data directory without starting the server:

```bash
vazi diagnostics <data-dir>
```

It reports encryption-at-rest state, disk total/available/used,
data-dir size and per-file sizes, TLS certificate presence, WAL frame
count / last LSN / health, whether a server is running, active schema
revision, table/view counts, per-table row counts and the change-feed
sequence. Run it before backups, after incidents, and in support
reports — it contains no secrets.

## Audit log

`<data-dir>/audit.log` is append-only, fsynced, 0600 and size-rotated
(`VAZI_AUDIT_MAX_BYTES` / `VAZI_AUDIT_KEEP`). Categories: `auth`,
`permission`, `schema`, `migration`, `backup`, `restore`, `admin`.

```bash
vazi audit list <data-dir> [--category auth] [--limit 50]
# or, admin only: GET /v1/admin/audit
```

Auth failures and permission denials are always recorded; passwords
and tokens are never written (defensive redaction). Alert on repeated
`auth` failures and unexpected `permission` denials.

## Slow queries and plans

- A persisted slow-query log records statements over the configured
  threshold; statement timeout/cancellation bounds runaway queries.
- `EXPLAIN` shows the plan, `EXPLAIN ANALYZE` adds measured rows and
  time, `EXPLAIN (FORMAT JSON)` is machine-readable, and
  `EXPLAIN AR|EN` explains a plan in plain Arabic or English:

```bash
vazi explain <dir> --lang ar "SELECT title FROM products WHERE id = 1"
```

- `ANALYZE` refreshes planner statistics; cost estimates appear in
  `EXPLAIN` output. If a query is slow, compare estimated vs measured
  rows first, then check index coverage (including partial/expression
  and JSON-path indexes — [SQL_REFERENCE.md](SQL_REFERENCE.md)).

## Schema and session visibility

```bash
vazi schema list <dir>            # revisions, status, fingerprints
vazi schema inspect <dir> [rev]   # one revision in detail
vazi schema diff <dir> <from> <to> --explain [--lang ar]
vazi sessions list <dir>          # live sessions and revision leases
vazi evolution status <dir> [--json]   # Fabric/Gate/Twin/Coordinator
vazi compat check <dir> <revision|migration:id> [--lang ar]
```

`compat check` answers "what breaks if I ship this schema?" against
serving revisions and live client leases, with a safe/caution/breaking
verdict in English or Arabic. Per-field lineage records who wrote a
value, when, and under which revision.

## Backup and replication signals

- `vazi backup verify <backup-dir>` checks checksums and proves the
  backup answers queries on a throwaway copy — run it on a schedule,
  not only after incidents ([OPERATIONS.md](OPERATIONS.md)).
- WAL archiving runs continuously server-side when
  `wal_archive_dir` is set ([OPERATIONS.md](OPERATIONS.md)), or
  manually with `vazi backup archive-wal`; monitor archive
  freshness and `wal_archive_health` if you rely on PITR.
- Replication modes: leader–follower with sync/async standbys
  ([DISTRIBUTED_REPLICATION.md](DISTRIBUTED_REPLICATION.md)),
  WAL-shipping standby ([REPLICATION.md](REPLICATION.md)), and
  Raft-style consensus with automatic leader failover
  ([CONSENSUS_HA.md](CONSENSUS_HA.md)). Standby lag is exposed in
  the replication status endpoint.

## Suggested alert set

| Signal | Source | Why |
|---|---|---|
| Server down | `GET /v1/health` | liveness |
| Disk headroom low | `/v1/metrics`, `vazi diagnostics` | WAL/pages need room; media values are large |
| WAL unhealthy / growing | metrics, diagnostics `wal_health` | checkpoint/backup problems |
| Auth failure burst | audit `auth` category | credential attacks |
| Permission denials | audit `permission` category | mis-scoped app user or probing |
| Backup stale/unverified | your scheduler + `backup verify` | recovery readiness |
| Slow-query rate up | slow-query log | missing index / stats drift |

## Integrating with your monitoring

Scrape `/v1/metrics` from your monitoring system, tail the
audit/slow-query logs, and schedule `diagnostics`/`backup verify`
with cron or your platform's scheduler.
