# PostgreSQL wire compatibility

VAZI has a **PostgreSQL wire-protocol frontend** so PostgreSQL-shaped
clients (psql, drivers using the extended query protocol) can run
VAZI SQL. It is not PostgreSQL, does not embed PostgreSQL, and does
not claim drop-in compatibility: the SQL dialect is VAZI SQL, and
the catalog emulation is a documented subset. Enable it explicitly
(off by default):

```sh
vazi server start --data-dir ./data --pg-port 7656
psql "host=127.0.0.1 port=7656 dbname=mydb user=admin" -c "SELECT * FROM items"
# psql itself was not available on the build machine; the frontend is
# tested with a raw-socket client speaking the protocol bytes
# (crates/vazi-server/tests/phase9_api.rs).
```

## Compatibility matrix

| Feature | Status |
|---|---|
| Startup packet (protocol 3.0), `user`/`database`/`application_name` params | ✅ implemented |
| SSLRequest / GSSENCRequest | ✅ SSLRequest answered `S` + TLS upgrade when TLS is configured, else `N`; GSSENC always `N`; `--tls-require` refuses plaintext startup |
| CancelRequest | ✅ `BackendKeyData` carries a unique per-connection pid + random secret; a CancelRequest with the matching pair sets the target session's cancellation flag, interrupting a running statement where the engine checks it (expression evaluation / scans / blocking advisory lock) with SQLSTATE `57014`. Wrong secret is silently ignored. Cancellation latency depends on the engine guard check interval |
| Authentication: cleartext password vs VAZI users/roles | ✅ implemented |
| Authentication: md5 / SCRAM | ⛔ not offered — impossible against Argon2id-hashed passwords without storing plaintext/md5 verifiers; clients must allow cleartext (`password` auth) |
| ParameterStatus / BackendKeyData / ReadyForQuery (I/T/E) | ✅ implemented (`server_version` reports `15.0 (VAZI pg-compat)`; failed-transaction status `E` is tracked) |
| Simple Query (`Q`): DDL/DML/SELECT/txn control | ✅ implemented, role-checked like VZP/REST. Multi-statement strings execute all statements and return the **last** result (deviation: PostgreSQL returns one result per statement and wraps the string in an implicit transaction) |
| Extended query protocol (Parse/Bind/Describe/Execute/Close/Sync/Flush) | ✅ implemented: named + unnamed statements and portals, duplicate-name errors (`42P05`/`42P03`), unknown statement/portal errors (`26000`/`34000`), ParameterDescription, RowDescription/NoData, ParseComplete/BindComplete/CloseComplete, CommandComplete tags, Execute max-rows with PortalSuspended, skip-to-Sync error recovery, implicit-transaction rollback of a failed extended batch (committed at Sync), `BEGIN` in extended protocol converts the implicit block to an explicit transaction |
| Describe without side effects | ✅ Describe-statement never executes DML/DDL: SELECT-like statements are probed with NULL parameters inside a savepoint (volatile functions such as `nextval`/`pg_advisory_lock` are never probed), `RETURNING` columns are derived from the catalog, everything else is NoData. Describe-portal executes select-like portals once and caches the result, so Execute streams the same rows and DML never runs twice for one portal; DML `RETURNING` portals are described from the catalog when possible. Deviation: a portal described before Execute sees data as of Describe time |
| Parameters | ✅ `$n` placeholders; declared type OIDs honoured, otherwise the type is inferred from statement context (INSERT target columns, UPDATE assignments, WHERE column comparisons, casts, LIMIT) and recomputed at Bind; unknown parameters are text. Text format for all types; binary format for bool/int2/int4/int8/float4/float8/numeric/text/varchar/bpchar/name/char/bytea/uuid/date/time/timestamp/timestamptz/interval/json/jsonb/money/oid. Other binary parameter OIDs error `0A000` |
| Result formats | ✅ text (bool as `t`/`f`, fractional seconds preserved, `Infinity`/`NaN` spellings) and binary for the same type set as binary parameters. If a column cannot be binary-encoded, its RowDescription honestly reports text format for that column. Type OIDs are derived from the catalog where possible, else from the first non-null value; table/attribute OIDs in RowDescription are 0 |
| COPY | ✅ `COPY table [(cols)] TO STDOUT` and `COPY (query) TO STDOUT`, `COPY table [(cols)] FROM STDIN`; text format (tab-delimited, `\N` null, backslash escapes, `\.` end marker) and CSV (`FORMAT csv`, `HEADER`, `DELIMITER`, `NULL`, `QUOTE`, old-style bare options), via simple or extended protocol. COPY FROM is atomic: data is fully parsed before insert and inserted in one transaction (wrapping transaction in autocommit), so a failed COPY inserts nothing; `CopyFail` is reported as `57014`. Roles: TO STDOUT needs read, FROM STDIN needs read-write (no server files are touched; file-path COPY remains an admin VAZI statement). Binary COPY format and `FORCE_*` options error `0A000`. COPY data is accumulated in memory (256 MiB cap) |
| LISTEN / UNLISTEN / NOTIFY | ✅ cross-connection within the server process, payloads, `pg_notify()`, `pg_listening_channels()`, idle delivery via a 100 ms poll (plain and TLS), disconnect cleanup. Transactional semantics: NOTIFY inside a transaction is delivered only on commit and discarded on rollback, duplicates in one transaction are folded, LISTEN/UNLISTEN inside a transaction take effect on commit. Scope limits: process-local only (not durable, not replicated, listeners on other server processes/databases never see them) |
| `pg_catalog` / `information_schema` | 🟡 documented subset, real data from the VAZI catalog: `information_schema.tables`, `.columns`, `.schemata`, `pg_catalog.pg_class`, `.pg_attribute`, `.pg_namespace`, `.pg_database`, `.pg_type`, `.pg_index`, `.pg_constraint`, `.pg_roles`, `.pg_settings` (each with a documented column subset — `SELECT *` returns exactly those columns). Grammar: plain columns/`*`/`count(*)`, `WHERE` with `AND` comparisons/IN/IS NULL/LIKE against literals or `$n`, `ORDER BY`, `LIMIT`/`OFFSET`, `DISTINCT`. Joins, subqueries, grouping, and other catalog relations (e.g. `pg_stat_activity`, so psql `\d`/`\dt` meta-commands) error `0A000` instead of returning fabricated rows. Synthetic OIDs are stable per object (tables `16384+id`, views/indexes/sequences in reserved ranges) but are not PostgreSQL OIDs |
| Scalar functions | ✅ `SELECT version(), current_database(), current_schema(), current_user, session_user, pg_backend_pid(), pg_is_in_recovery(), current_setting(), set_config(), pg_notify(), pg_listening_channels(), now()` and friends, plus `SET`/`SHOW`/`RESET`/`DISCARD ALL`/`DEALLOCATE` handling with ParameterStatus updates |
| ErrorResponse with SQLSTATE mapping | ✅ 42601 syntax, 42P01 undefined table, 42703 undefined column, 23505 duplicate, 23514 constraint, 42501 permission, 28P01 auth, 22P02 type/value, 22007 datetime, 25P02 failed transaction, 40001 serialization/lock, 57014 cancel/timeout, 0A000 not supported, 08P01 protocol, XX000 other |
| Terminate (`X`) | ✅ implemented, honoured even while skipping to Sync |
| Function-call (fastpath) protocol | ⛔ `0A000`, skipped to Sync |
| PostgreSQL SQL dialect beyond VAZI SQL | ⛔ VAZI SQL only; PG-specific syntax/functions error as syntax/undefined errors unless listed above |
| Replication protocol, logical decoding | ⛔ not implemented |

## Known deviations worth knowing

- A portal's result is materialised once (at Describe-portal or
  first Execute) and streamed from that snapshot; re-Executing a
  completed portal returns a zero-count CommandComplete instead of
  re-running the statement.
- Describe-statement for a SELECT whose probe fails and whose
  columns cannot be derived from the catalog surfaces the probe
  error; expression columns without a derivable type are reported
  as text.
- `SET` values are tracked for `current_setting()`/`pg_settings`
  and the engine's own session config; most PostgreSQL GUCs have no
  behavioural effect in VAZI. `set_config(..., is_local=true)` is
  session-scoped.
- LISTEN/NOTIFY and cancellation registries are process-wide but
  keyed by database identity / unique backend key, so independent
  servers in one process do not cross-deliver.

## Honest summary

Useful for: `psql -c`, simple-query scripts, drivers/ORMs that use
the extended protocol with `$n` parameters and basic
`information_schema`/`pg_catalog` introspection, COPY-based
import/export, and LISTEN/NOTIFY within one server process. Not
useful for: anything requiring md5/SCRAM, psql meta-commands that
join catalog tables, replication, or full PostgreSQL SQL dialect
compatibility (use the VAZI SDKs or REST API for those).
