# VAZI ODBC driver

An ODBC 3.x driver for VAZI DB speaking the native VZP/1 wire protocol
(`docs/VZP_PROTOCOL.md`) over plain TCP. One connection handle is one
VZP/1 session; statements on a connection share the socket behind a
per-connection mutex, so different statement handles may be used from
different threads (a single handle is not thread-safe, as usual).

**Transport note:** there is no TLS in this driver yet. Passwords cross
the wire in the AUTH message, so use it on loopback or a trusted
network only — the same rule as the other VZP/1 clients without a CA
bundle.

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
a driver manager.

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

Unknown keys are ignored. Example:

```
SERVER=127.0.0.1;PORT=7654;UID=admin;PWD=secret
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
  `SQLGetTypeInfo`, `SQLGetInfo`, `SQLGetFunctions`.
- Diagnostics: `SQLGetDiagRec` / `SQLGetDiagField` with one record per
  handle; server errors map to SQLSTATEs (e.g. undefined table
  `42S02`, syntax `42601`, auth `28000`, permission `42501`,
  constraint `23000`, duplicate key `23505`) and keep the VAZI error
  code as the native error.
- Wide APIs: `SQLConnectW`, `SQLDriverConnectW`, `SQLExecDirectW`,
  `SQLPrepareW`, `SQLDescribeColW`, `SQLColAttributeW`,
  `SQLGetDiagRecW`, `SQLGetDiagFieldW`, `SQLGetInfoW`, `SQLTablesW`,
  `SQLColumnsW`, `SQLPrimaryKeysW`, `SQLNativeSqlW`,
  `SQLSet/GetCursorNameW`, `SQLSet/GetConnectAttrW`
  (UTF-16 ↔ UTF-8 conversion in the driver).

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

- TLS, connection pooling, prompting (`SQLBrowseConnect`), async
  execution, bookmarks, scrollable/block cursors (forward-only,
  one row per fetch; row/parameter array sizes > 1 are clamped with
  `01S02`), positioned updates (`SQLSetPos`, `SQLBulkOperations`),
  data-at-execution parameters (`SQLParamData`/`SQLPutData`),
  output/return parameters, explicit descriptor handles,
  `SQLStatistics`, `SQLSpecialColumns`, `SQLForeignKeys`,
  `SQLProcedures`, `SQLProcedureColumns`, `SQLTablePrivileges`,
  `SQLColumnPrivileges`, `SQLEndTran` on an environment handle.
- `SQLDescribeParam` cannot know parameter types (VZP `PREPARED`
  carries only the count); it reports `VARCHAR` with `01S07`.
- ODBC escape sequences (`{fn ...}`, `{d ...}`, `{call ...}`) are
  **not** translated; SQL is passed to the server unchanged.
- `SQL_ATTR_QUERY_TIMEOUT`, `SQL_ATTR_MAX_ROWS` and
  `SQL_ATTR_MAX_LENGTH` are accepted but not applied (`01S02`).
- `SQLGetInfo` function-capability bitmasks (`SQL_STRING_FUNCTIONS`
  etc.) report 0 rather than claiming unverified support; SQL
  functions are the server's, passed through as text.
- Windows: the source has Winsock guards, but only Linux/POSIX is
  built and tested.

## Testing

`tests/odbc_test.c` is a direct driver-API harness (no driver
manager). `make test` (or `./run_tests.sh`) starts a throwaway
`vazi-server` on a scratch data directory and runs 143 checks against
it: connect/auth, prepared inserts with bound parameters (Arabic
UTF-8, decimal, money, binary, NULL, bit, timestamp, double, numeric
struct, wide-char), select/fetch via `SQLBindCol` and `SQLGetData`,
truncation chunking, extended types (date/time/UUID/JSON/percentage/
geo/email/enum/array/interval/timestamptz/quantity), 300-row
streaming, catalog functions, transaction commit/rollback visibility,
and error diagnostics (SQLSTATE + native code). Connection settings
can also come from `VAZI_ODBC_HOST/PORT/USER/PASSWORD/DATABASE` to run
the harness against an already-running server.

Verified locally (2026-12-20): compiled with
`gcc -Wall -Wextra -Werror` (and clang) against the bundled fallback
headers — no unixODBC headers or driver manager were installed on the
build machine, so **driver-manager loading (unixODBC/isql) is not yet
tested**; CI compiles the driver against real unixODBC headers.
The harness passes 143/143 against a real `vazi-server`, including
under AddressSanitizer/UBSan, and 142/142 against an
`--allow-anonymous` server (wrong-password check skipped).
