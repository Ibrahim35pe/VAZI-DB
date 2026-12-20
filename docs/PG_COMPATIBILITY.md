# PostgreSQL wire compatibility (Phase 9)

VAZI has a **minimal PostgreSQL wire-protocol frontend** so
simple-query clients can run VAZI SQL. It is not PostgreSQL, does
not embed PostgreSQL, and does not claim drop-in compatibility.
Enable it explicitly (off by default):

```sh
vazi server start --data-dir ./data --pg-port 7656
psql "host=127.0.0.1 port=7656 dbname=mydb user=admin" -c "SELECT * FROM items"
# psql itself was not available on the build machine; the frontend is
# tested with a raw-socket client simulating psql protocol bytes
# (crates/vazi-server/tests/phase9_api.rs).
```

## Compatibility matrix

| Feature | Status |
|---|---|
| Startup packet (protocol 3.0), `user`/`database` params | ✅ implemented |
| SSLRequest / GSSENCRequest | ✅ SSLRequest answered `S` + TLS upgrade when TLS is configured (Phase B), else `N`; GSSENC always `N`; `--tls-require` refuses plaintext startup |
| CancelRequest | 🟡 accepted and ignored (no query cancellation) |
| Authentication: cleartext password vs VAZI users/roles | ✅ implemented |
| Authentication: md5 / SCRAM | ⛔ not offered — impossible against Argon2id-hashed passwords without storing plaintext/md5 verifiers; clients must allow cleartext (`password` auth) |
| ParameterStatus / BackendKeyData / ReadyForQuery (I/T) | ✅ implemented (`server_version` reports `15.0 (VAZI pg-compat)`) |
| Simple Query (`Q`): DDL/DML/SELECT/txn control, multi-statement returns last result | ✅ implemented, role-checked like VZP/REST |
| RowDescription / DataRow (text format) / CommandComplete tags | ✅ implemented; type OIDs inferred from first non-null value per column (bool/int2/4/8/float8/numeric/uuid/date/time/timestamp/json/bytea/text), table/attribute OIDs are 0 |
| ErrorResponse with SQLSTATE mapping | ✅ 42601 syntax, 42P01 undefined table, 42703 undefined column, 23505 duplicate, 23514 constraint, 42501 permission, 28P01 auth, 22P02 type/value, 40001 serialization/lock, 0A000 not supported, XX000 other |
| Terminate (`X`) | ✅ implemented |
| Extended query protocol (Parse/Bind/Describe/Execute/Sync) | ⛔ answered `0A000 feature_not_supported`, skipped to Sync so drivers fail loudly instead of hanging. This means most ORMs/drivers that default to extended protocol (prepared statements with `$1` server-side binding) will not work; simple-query mode only |
| COPY (`d`/`c`/`f`) | ⛔ `0A000` |
| LISTEN/NOTIFY | ⛔ not implemented (use the VAZI change feed: REST `/v1/changes`, WebSocket `/v1/ws`) |
| Binary result/parameter format | ⛔ text format only |
| `pg_catalog` / `information_schema` emulation | ⛔ not implemented — psql meta-commands (`\d`, `\dt`) and ORM introspection queries against pg_catalog will error; use `SHOW TABLES` / `DESCRIBE <table>` or REST `/v1/databases/{db}`, `/v1/schemas` |
| PostgreSQL SQL dialect beyond VAZI SQL | ⛔ VAZI SQL only (see FEATURE_STATUS Phase 3); PG-specific syntax/functions error as syntax/undefined errors |
| TLS, replication protocol, logical decoding | ⛔ planned/not started |

## Honest summary

Useful for: `psql -c`, simple-query scripts, smoke-testing VAZI SQL
from PG-shaped tooling. Not useful for: ORMs expecting extended
protocol + pg_catalog introspection (use the VAZI SDKs, REST API,
or the DBAPI/SQLAlchemy-dialect path in docs/INTEGRATIONS.md), or
anything requiring TLS/md5/SCRAM.
