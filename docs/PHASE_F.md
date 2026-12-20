# Vazi DB — Next wave (Phases F, G, H) + ecosystem/replication

> **Superseded notes (2026-12-20):** Prisma runtime adapter and
> parallel query, described below as not implemented at Phase F time,
> were implemented and tested in later waves. See
> `integrations/typescript/PRISMA.md` and `docs/PARALLEL_QUERY.md`.

Ibrahim: "لس في حاجات كثيره ناقصه كمل" (2026-12-20). This wave closed
everything else closable on this VM. Additions only; existing behaviour
preserved; backups + git commits per phase; nothing published/pushed.

## Phase F — database-standard completeness

- **CASE** (searched + simple), `GREATEST/LEAST/NULLIF/CONCAT/CONCAT_WS/
  SUBSTRING/TRIM/LTRIM/RTRIM`.
- **UPSERT**: `INSERT .. ON CONFLICT [(cols)] DO NOTHING / DO UPDATE SET
  .. [WHERE ..]` with `EXCLUDED.col`.
- **Savepoints**: `SAVEPOINT / RELEASE / ROLLBACK TO` inside transactions,
  including error recovery (doomed txn restored to savepoint state).
- **Sequences**: `CREATE/DROP/ALTER SEQUENCE`, `nextval/currval/setval`
  (non-transactional like PostgreSQL), `DEFAULT nextval('seq')`.
- **Identity columns**: `GENERATED ALWAYS/BY DEFAULT AS IDENTITY`,
  `SERIAL/BIGSERIAL/SMALLSERIAL`; explicit values rejected for ALWAYS.
- **Generated columns**: `GENERATED ALWAYS AS (expr) STORED`, recomputed
  on insert/update, explicit writes rejected.
- **Partial / expression / INCLUDE indexes**, incl. JSON-path expression
  indexes `CREATE UNIQUE INDEX .. ON t ((data ->> 'email'))`. Uniqueness
  enforced on write; planner never uses them for plain column scans.
- **Prepared statements**: `PREPARE / EXECUTE / DEALLOCATE` (session-local).
- **Cursors**: `DECLARE .. CURSOR FOR select`, `FETCH NEXT/n/ALL`, `CLOSE`
  (snapshot materialised at DECLARE — documented).
- **COPY** `table [(cols)] TO/FROM 'path' WITH (FORMAT csv|tsv|json,
  HEADER, DELIMITER)` — server-side path, admin statement, bulk load goes
  through the normal insert path (constraints/triggers/change feed).
- **ANALYZE** collects row/distinct/null stats into the catalog; EXPLAIN
  shows estimated rows from stats and `Index Only Scan` when the index
  (key + INCLUDE + PK) covers the projection.
- **EXPLAIN (FORMAT JSON)** / `EXPLAIN JSON`.
- **SET/SHOW**: `statement_timeout`, `slow_query_ms`
  (`log_min_duration_statement`), `strict_permissions`, `max_result_rows`,
  `server_version`, custom session variables.
- **Statement timeout + cancellation**: thread-local execution guard
  checked during expression evaluation; `Session::cancel_handle()`.
- **Slow-query log**: persisted in the phase-F sidecar, `db.slow_queries(n)`.
- **Advisory locks**: `pg_try_advisory_lock / pg_advisory_lock /
  pg_advisory_unlock`, released on disconnect.
- **Row flashback**: `SELECT .. FROM t AS OF TIMESTAMP <micros|'...'>`
  reads MVCC versions at the commit sequence current at that wall-clock
  time (change-log commit timestamps). Versions removed by VACUUM are
  unrecoverable — the result is then the surviving subset, never faked.
- **Persistent FTS index** (`db.create_fts_index/search_fts_index`):
  inverted index with TF-IDF ranking persisted in `evora-phase-f.txt (legacy sidecar name)`;
  Arabic normalisation; stale indexes rebuild+re-persist before answering.
- **Persistent geo grid index** (`db.create_geo_index/search_geo_index`):
  1° grid cells persisted; candidate pruning + haversine.
- **Strict default-deny permissions**: `SET strict_permissions = on`
  (admin) — every non-admin user becomes grant-checked.
- Unknown invented currencies (`MONEY(PTS)`) now rejected at DDL with a
  clear error (developer-friction fix).
- Catalog format v5 (extension lines for generated/identity, index
  predicate/expression/include, sequences, stats, partitions, strict
  mode). Older catalogs v1–v4 still load.

## Phase G — original VAZI features + operations

- **Logical dump/restore** (pg_dump-style): `db.logical_dump()`,
  `db.restore_logical_dump()`, CLI `vazi dump <dir> [file]` /
  `vazi restore <dir> <file>`. Round-trip tested incl. identity,
  generated columns, expression indexes, views, sequence positions.
- **Migration dry-run on a branch**: `db.dry_run_migration(manifest)`
  forks a branch, validates+stages there, reports validation lines and
  per-table row counts before/after, discards the branch. Source untouched.
- **Schema contract tests**: `db.generate_contract_tests(revision)`
  emits runnable SQL assertions pinned to a revision.
- **Per-field lineage**: `db.field_lineage(table, pk)` — who/when/which
  revision last wrote each field, from the durable change log.
- **Semantic type registry**: register/export/import named semantic
  types for sharing between databases.
- **Arabic error catalog**: `phase_f::error_catalog_ar()`.
- **Connection limits**: `db.set_max_sessions(n)` (0 = unlimited),
  enforced at connect with a clear error.
- **One-command demo**: `vazi demo [dir]` seeds the leaderboard,
  prints ranked results, points at game/studio/portal.

## Phase H — partitioning, collations, timezones, limits

- **Declarative partitioning**: `CREATE TABLE .. PARTITION BY RANGE|LIST
  (col)`, `CREATE TABLE child PARTITION OF parent FOR VALUES FROM (..)
  TO (..) / IN (..) / DEFAULT`. INSERT routes to the matching child
  (clear error when none accepts and no DEFAULT), SELECT on the parent
  unions children, UPDATE/DELETE fan out. Honest limits: uniqueness is
  per-partition (not global across partitions), joins against a
  partitioned parent use the materialised union only for the FROM table.
- **Collations**: `expr COLLATE ci | ar_ci | binary` for comparison and
  ORDER BY (ci = case-insensitive, ar_ci = Arabic-normalised). Unknown
  collations error. Note: the collated value is the normalised form, so
  use it in WHERE/ORDER BY, not as a display projection.
- **AT TIME ZONE**: `ts AT TIME ZONE 'Africa/Cairo'` converts UTC to
  zone wall time. Supported zones with DST rules: Africa/Cairo (Egypt
  DST), Europe/London/Paris/Berlin/Madrid/Rome/Istanbul/Moscow,
  America/New_York/Toronto/Chicago/Denver/Los_Angeles/Sao_Paulo,
  Asia/Riyadh/Qatar/Kuwait/Dubai/Muscat/Karachi/Dhaka/Bangkok/Jakarta/
  Shanghai/Singapore/Manila/Tokyo/Seoul, Australia/Sydney,
  Pacific/Auckland, UTC/GMT. Unknown zones error, never silent UTC.
  DST transition days are date-approximate (away from the transition
  hour this is exact).
- **Result/memory limit**: `SET max_result_rows = n` refuses oversized
  results with a clear error.
- **Background TTL sweeper**: `db.start_ttl_sweeper(interval)` returns a
  stop flag; expired rows are deleted periodically.

## Ecosystem (child workstream, integrated)

- **GraphQL** (zero-dependency, `integrations/typescript/graphql.js`):
  schema generated from the live catalog, list/by-PK queries with
  filters, create/update/delete mutations, variables/fragments/
  directives, introspection, parameterized SQL over REST with the
  caller's Authorization forwarded. No subscriptions (change feed),
  no FK relation edges, no federation.
- **Prisma**: schema generator from the live catalog
  (`integrations/typescript/prisma.js`), honestly labelled — Prisma is
  not installed here, so no runtime adapter is claimed.
- **SDK parity**: `nextRevision()`, `createAppUser()` least-privilege
  recipe, `rowsAsObjects`, client-side timeouts (labelled client-side;
  server cancellation exists via statement_timeout/cancel handle in the
  embedded API) across TypeScript/Python/Rust.
- **Quickstart timed test** (`examples/quickstart-timed/`): fresh dir →
  running query + GraphQL, measured; documents the REST Basic-auth
  Argon2id hot-path cost (~1.2–1.4 s/request vs Bearer).

## Replication + hardening (child workstream, integrated)

See `docs/REPLICATION.md` and `fuzz/`. WAL-shipping read replica with
manual failover, tested with two processes on one VM — precisely
labelled: not consensus, not automatic HA.

## Still external (cannot close on this VM)

- Registry publishing (crates.io/npm/PyPI/Docker Hub) — Ibrahim's accounts.
- Go/Java/Kotlin/PHP/.NET/Swift/Dart SDKs + JDBC/ODBC compile/test —
  no toolchains here; CI on his repo closes it. Docker image build — no
  daemon here. CI itself — runs on his repo.
- Prisma runtime adapter — needs Prisma installed + tested.
- VAZI trademark check — his decision.
- Consensus HA / multi-node replication — needs real multi-host testing.
- Parallel query execution — not implemented; single-threaded executor
  (planner/stats/index-only improvements above are real).
