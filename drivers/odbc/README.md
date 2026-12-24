# VAZI ODBC driver

An ODBC 3.x driver for VAZI DB speaking the native VZP/1 wire protocol
(`docs/VZP_PROTOCOL.md`) over TCP, with optional TLS. One connection
handle is one VZP/1 session; statements on a connection share the
socket behind a per-connection mutex, so different statement handles
may be used from different threads (a single handle is not
thread-safe, as usual).

**Transport note:** without TLS, passwords cross the wire in the AUTH
message, so use plaintext on loopback or a trusted network only. With
`SSLMODE`/`SSLCA` set (below) the driver does an implicit TLS
handshake right after the TCP connect — the same contract as the
other VZP/1 SDKs (`tls_ca`) — always verifying the certificate chain
and, except in explicit `SSLMODE=verify-ca`, the host name. There is
no skip-verify mode, and a build without OpenSSL refuses TLS
connection strings instead of falling back to plaintext.

## Build

```sh
cd drivers/odbc
make            # libvazi_odbc.so
make test       # build the test harness, run it against a throwaway server
```

The Makefile uses the system unixODBC headers when installed
(`/usr/include/sql.h`, Debian/Ubuntu package `unixodbc-dev`). When they
are absent it falls back to the bundled ABI-compatible header subset in
`include/` so the driver and its direct-API test harness can still be
compiled and tested; production builds should use the real headers and
a driver manager. Likewise, when the OpenSSL headers are present
(`/usr/include/openssl/ssl.h`, package `libssl-dev`) the driver is
built with TLS support and linked against `libssl`/`libcrypto`;
force with `VAZI_ODBC_TLS=1` or disable with `VAZI_ODBC_TLS=0`.

Registration examples: `odbcinst.ini.example` (driver) and
`odbc.ini.example` (data source).

## Connect

Connection-string keys (case-insensitive, `{...}` quoting supported):

| Key | Meaning |
|---|---|
| `SERVER` / `HOST` / `ADDRESS` / `HOSTNAME` | host name or IP, optionally `host:port` (default `127.0.0.1`) |
| `PORT` | TCP port (default `7654`) |
| `DATABASE` / `DB` | database name (empty = server default) |
| `UID` / `USER` / `USERNAME` | user name |
| `PWD` / `PASSWORD` | password |
| `DSN`, `DRIVER` | accepted (used by the driver manager); `DSN` is reported back by `SQLGetInfo(SQL_DATA_SOURCE_NAME)` |
| `SSLMODE` | `disable` (default), `require` / `verify-full` (chain + host name), `verify-ca` (chain only). No skip-verify value exists |
| `SSLCA` / `SSLROOTCERT` / `TLS_CA` | CA bundle PEM path; setting it implies TLS. Pin the server's self-signed dev certificate by passing its `cert.pem`. Without it, `SSLMODE=require` verifies against the system trust store |
| `SSLSERVERNAME` / `TLS_SERVER_NAME` | host name to verify (and SNI); default is the connect host |
| `SSLCERT` / `SSLKEY` | client certificate/key PEM paths for mTLS (must be given together) |

Unknown keys are ignored. Example:

```
SERVER=127.0.0.1;PORT=7654;UID=admin;PWD=secret
SERVER=db.example.com;PORT=7654;UID=admin;PWD=secret;SSLMODE=require;SSLCA=/path/to/ca.pem
```

`SQLConnect(dbc, "host:port", user, password)` treats the first
argument as a host (or as a full connection string if it contains
`=`). When the server requires authentication and no UID is given,
connect fails with SQLSTATE `28000`. The completed connection string
returned by `SQLDriverConnect` never contains the password.

## Supported

- Handles: `SQLAllocHandle` / `SQLFreeHandle` (ENV/DBC/STMT; freeing a
  connected DBC disconnects it and frees its statements),
  `SQLSetEnvAttr` / `SQLGetEnvAttr` (ODBC version),
  `SQLSetConnectAttr` / `SQLGetConnectAttr` (autocommit, transaction
  isolation, access mode, login/connection timeouts, current catalog,
  connection-dead), `SQLSetStmtAttr` / `SQLGetStmtAttr` (see limits),
  legacy `SQLAllocEnv/Connect/Stmt`, `SQLFreeEnv/Connect`,
  `SQLSet/GetConnectOption`, `SQLSet/GetStmtOption`, `SQLError`,
  `SQLTransact`, `SQLColAttributes`, `SQLBindParam`, `SQLSetParam`,
  `SQLExtendedFetch`.
- Connect/disconnect: `SQLDriverConnect`, `SQLConnect`, `SQLDisconnect`
  (BYE; open transaction rolls back server-side), `SQLEndTran`
  commit/rollback. Autocommit off begins a transaction lazily before
  the next statement; turning autocommit back on commits.
- Execution: `SQLExecDirect` (bound parameters honoured),
  `SQLPrepare` + `SQLExecute` using the server-side VZP
  PREPARE/EXECUTE messages, `SQLBindParameter`, `SQLNumParams`,
  `SQLRowCount`, `SQLMoreResults` (always `SQL_NO_DATA`: one result
  set per execution), `SQLNativeSql` (pass-through),
  `SQLSet/GetCursorName`, `SQLCancel` (no-op: execution is
  synchronous).
- Results are **materialised in memory** at execute time (the server
  streams `ROW_BATCH` frames; the driver assembles them).
  `SQLNumResultCols`, `SQLDescribeCol`, `SQLColAttribute`,
  `SQLBindCol`, `SQLFetch`, `SQLFetchScroll` (`SQL_FETCH_NEXT` only),
  `SQLGetData` (any column, any order, chunked continuation for
  character/binary/wide data with `01004` + remaining-length
  indicator), `SQLCloseCursor`, `SQLFreeStmt`
  (close/unbind/reset-params/drop).
  - Column types for `SQLDescribeCol`/`SQLColAttribute` are inferred
    from the first non-NULL value of each column, because
    `RESULT_BEGIN` carries column names only. An all-NULL/empty
    column reports `VARCHAR`. Nullability reports
    `SQL_NULLABLE_UNKNOWN` for query results.
  - `SQLRowCount` returns the exact materialised row count for
    row-returning statements and the server's rows-affected for
    DML/DDL.
- Catalog: `SQLTables` (pattern matching; tables and views are both
  reported as `TABLE` because `SHOW TABLES` does not distinguish
  them; catalog/schema are NULL), `SQLColumns` (declared types via
  `DESCRIBE`, including `DECIMAL(p,s)`, `MONEY(USD)`, nullability,
  defaults, ordinal position), `SQLPrimaryKeys` (via `DESCRIBE`),
  `SQLStatistics` (real indexes via `SHOW INDEXES`, including
  PK/unique auto-indexes, expression/partial indexes and — after
  `ANALYZE` — a table-stat row with the row count as cardinality;
  `SQL_INDEX_UNIQUE` filtering honoured), `SQLSpecialColumns`
  (`SQL_BEST_ROWID` = primary-key columns at session scope;
  `SQL_ROWVER` = zero rows, VAZI has no rowversion column),
  `SQLForeignKeys` (via `SHOW FOREIGN KEYS`, with delete/update
  rules), `SQLProcedures` / `SQLProcedureColumns` (stored procedures
  via `SHOW FUNCTIONS`, argument names/types/ordinals; scalar
  functions are not listed as procedures), `SQLTablePrivileges` /
  `SQLColumnPrivileges` (explicit grants via `SHOW GRANTS` — the
  connected user's plus `PUBLIC`; `ALL` expands to
  SELECT/INSERT/UPDATE/DELETE, a `*` table grant expands over the
  known tables, table-level grants expand to columns; grantor and
  grantable are NULL because the server does not track them, and
  role-baseline access without explicit grants has no grant rows and
  is not represented), `SQLGetTypeInfo`, `SQLGetInfo` (including the
  string/numeric/system/timedate function bits for exactly the
  `{fn}` escapes below), `SQLGetFunctions`.
- ODBC escape sequences are translated to VAZI SQL before execution
  (unless `SQL_ATTR_NOSCAN` is on; `SQLNativeSql` shows the
  translation): `{d '...'}` / `{t '...'}` / `{ts '...'}` date/time/
  timestamp literals, `{guid '...'}`, `{call proc(args)}`,
  `{oj ...}` outer joins, `{escape '\'}`, and `{fn ...}` for the
  common functions — UCASE/LCASE/LENGTH/CONCAT/SUBSTRING/LEFT/RIGHT/
  REPLACE/REPEAT/INSERT/LOCATE/LTRIM/RTRIM/SPACE, ABS/CEILING/FLOOR/
  EXP/LOG (natural)/LOG10/MOD/PI/POWER/ROUND/SIGN/SQRT/TRUNCATE,
  CURDATE/CURTIME/NOW/USER/DATABASE/IFNULL, YEAR/MONTH/DAYOFMONTH/
  DAYOFWEEK/DAYOFYEAR/HOUR/MINUTE/SECOND/QUARTER/WEEK,
  TIMESTAMPADD/TIMESTAMPDIFF (second..year), CONVERT to the usual
  SQL types. Unknown `{fn}` functions are a driver `0A000` error,
  never passed through to fail as a server syntax error. Braces
  inside string literals/comments are left alone.
- Statement attributes are applied: `SQL_ATTR_MAX_ROWS` caps the
  rows an application can fetch, `SQL_ATTR_MAX_LENGTH` caps the
  character/binary data returned per column (not signalled as an
  error), and `SQL_ATTR_QUERY_TIMEOUT` (seconds) is enforced as the
  socket timeout for prepare/execute/catalog queries — a timeout
  returns `HYT00` and closes the connection (the stream is
  desynchronised), the usual ODBC outcome.
- Diagnostics: `SQLGetDiagRec` / `SQLGetDiagField` with one record per
  handle; server errors map to SQLSTATEs (e.g. undefined table
  `42S02`, syntax `42601`, auth `28000`, permission `42501`,
  constraint `23000`, duplicate key `23505`) and keep the VAZI error
  code as the native error.
- Wide APIs: `SQLConnectW`, `SQLDriverConnectW`, `SQLExecDirectW`,
  `SQLPrepareW`, `SQLDescribeColW`, `SQLColAttributeW`,
  `SQLGetDiagRecW`, `SQLGetDiagFieldW`, `SQLGetInfoW`, `SQLTablesW`,
  `SQLColumnsW`, `SQLPrimaryKeysW`, `SQLStatisticsW`,
  `SQLSpecialColumnsW`, `SQLForeignKeysW`, `SQLProceduresW`,
  `SQLProcedureColumnsW`, `SQLTablePrivilegesW`,
  `SQLColumnPrivilegesW`, `SQLNativeSqlW`, `SQLSet/GetCursorNameW`,
  `SQLSet/GetConnectAttrW` (UTF-16 ↔ UTF-8 conversion in the
  driver).

### Types

Parameters (`SQLBindParameter` C types): `SQL_C_CHAR`, `SQL_C_WCHAR`,
`SQL_C_BIT`, signed/unsigned tiny/short/long/bigint, `SQL_C_FLOAT`,
`SQL_C_DOUBLE`, `SQL_C_BINARY`, `SQL_C_TYPE_DATE/TIME/TIMESTAMP`,
`SQL_C_NUMERIC`, `SQL_C_GUID`, `SQL_C_DEFAULT`; `SQL_NULL_DATA`
indicator for NULL. Character parameters are converted according to
the bound SQL type (decimal, integer, float, bit, date, time,
timestamp, GUID, binary) or sent as text for the server to coerce
into the column type — e.g. `"12.50 USD"` into a `MONEY(USD)` column,
`"12.5%"` into `PERCENTAGE`, `"(30.0444,31.2357)"` into `GEO`.

Fetch conversions (`SQLBindCol` / `SQLGetData` targets): character and
wide character (every VAZI type has a text form: decimal exact,
money `12.50 USD`, percentage `12.5%`, geo `(lat,lon)`, array
`{1,2,3}`, interval, quantity `2.5 m`, timestamptz with offset,
boolean as `1`/`0`, binary as bare hex per the ODBC conversion
table), binary (raw bytes for `BINARY`, 16 bytes for UUID, UTF-8
bytes for text), bit, signed/unsigned integers (range-checked,
`22003` on overflow, `01S07` on fractional truncation),
float/double, date/time/timestamp structs, numeric struct, GUID
struct. NULL into a buffer without an indicator is `22002`.

## Not supported (honest `0A000` / `01S02`, never fake success)

- Connection pooling, prompting (`SQLBrowseConnect`), async
  execution, bookmarks, scrollable/block cursors (forward-only,
  one row per fetch; row/parameter array sizes > 1 are clamped with
  `01S02`), positioned updates (`SQLSetPos`, `SQLBulkOperations`),
  data-at-execution parameters (`SQLParamData`/`SQLPutData`),
  output/return parameters (including `{?=call ...}`), explicit
  descriptor handles, `SQLEndTran` on an environment handle.
- `SQLDescribeParam` cannot know parameter types (VZP `PREPARED`
  carries only the count); it reports `VARCHAR` with `01S07`.
- Catalog/schema are always NULL: schema-qualified tables
  (`app.docs`) are reported under their stored name with no schema
  split, matching `SQLTables`. `SQLStatistics`/`SQLForeignKeys`
  need a server with `SHOW INDEXES` / `SHOW FOREIGN KEYS` (same
  release as this driver); against an older server they surface the
  server's syntax error. Index `PAGES` and procedure
  `NUM_RESULT_SETS` are NULL (not tracked). Privileges cover only
  explicit grants visible to the connected user (see above).
- `{fn}` escapes outside the list above (e.g. DAYNAME, MONTHNAME,
  ASCII/CHAR, RAND) and `{escape 'x'}` for `x` other than backslash
  are `0A000`. `TIMESTAMPADD` needs a literal integer count (the
  server has no interval multiplication).
- Windows: the source has Winsock guards, but only Linux/POSIX is
  built and tested (TLS needs OpenSSL and is POSIX-only here).

## Testing

`tests/odbc_test.c` is a direct driver-API harness (no driver
manager). `make test` (or `./run_tests.sh`) starts throwaway
`vazi-server`s on scratch data directories — one plaintext, one
TLS-required with a self-signed dev certificate — and runs 251
checks against them: connect/auth, prepared inserts with bound
parameters (Arabic UTF-8, decimal, money, binary, NULL, bit,
timestamp, double, numeric struct, wide-char), select/fetch via
`SQLBindCol` and `SQLGetData`, truncation chunking, extended types
(date/time/UUID/JSON/percentage/geo/email/enum/array/interval/
timestamptz/quantity), 300-row streaming, catalog functions
(tables/columns/primary keys/statistics/special columns/foreign
keys/procedures/procedure columns/table+column privileges),
`{call}` and `{fn}`/`{d}`/`{t}`/`{ts}`/`{oj}` escape translation,
`SQL_ATTR_MAX_ROWS`/`MAX_LENGTH`/`QUERY_TIMEOUT` (including a real
1-second timeout firing with `HYT00`), TLS connect with CA pinning
plus wrong-CA, wrong-hostname, plaintext-to-TLS-port and
conflicting-`SSLMODE` failures, transaction commit/rollback
visibility, and error diagnostics (SQLSTATE + native code).
Connection settings can also come from
`VAZI_ODBC_HOST/PORT/USER/PASSWORD/DATABASE` (and
`VAZI_ODBC_TLS_PORT`/`VAZI_ODBC_TLS_CA` for the TLS checks) to run
the harness against already-running servers;
`VAZI_ODBC_SKIP_TLS=1` skips starting the TLS server.

Verified locally (2026-12-24): compiled with
`gcc -Wall -Wextra -Werror` (and clang) against the bundled fallback
headers, with and without OpenSSL; the harness passes 251/251
against real `vazi-server`s, including under
AddressSanitizer/UBSan, and 241/241 with the TLS checks skipped.
CI additionally builds against real unixODBC headers, runs the same
harness, and smoke-tests the driver through the unixODBC driver
manager (`isql` with a registered DSN).
