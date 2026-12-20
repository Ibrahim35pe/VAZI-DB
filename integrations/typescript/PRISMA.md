# VAZI + Prisma

Two pieces, with deliberately different proof levels:

| Piece | Path | Status |
|---|---|---|
| Schema generator | `prisma.js` | ✅ tested: unit + live catalog introspection + CLI (`test/prisma.test.js`) |
| Runtime driver adapter | `prisma-adapter/` (`@vazi/prisma-adapter`, private, NOT PUBLISHED) | 🟡 adapter contract implemented and tested against a real `vazi-server` through the adapter's public interface; ⛔ NOT yet verified through a real Prisma Client (Prisma not installed here) |

## Runtime adapter: what exists

`prisma-adapter/index.js` implements the Prisma SQL driver-adapter
contract shape (`@prisma/driver-adapter-utils`, Prisma 6/7 style):

- `PrismaVazi` factory: `provider: 'postgres'`,
  `adapterName: '@vazi/prisma-adapter'`, `connect()` → adapter.
  Config is `{host, port (VAZI HTTP port, default 7655), username,
  password, token, database, tlsCaPath, ...}` or a connection string
  `vazi://user:pass@host:7655`.
- Adapter: `queryRaw({sql, args, argTypes})` →
  `{columnNames, columnTypes, rows}`, `executeRaw(...)` → affected
  count, `executeScript(script)`, `startTransaction(isolationLevel?)`,
  `getConnectionInfo()`, `dispose()`.
- Transaction: `queryRaw` / `executeRaw` / `commit()` / `rollback()`,
  `options: {usePhantomQuery: false}`; use after close throws
  `DriverAdapterError` kind `TransactionAlreadyClosed`.
- Transport is the VAZI REST API via `@vazi/database`'s `RestClient`
  (`POST /v1/query`, `/v1/transactions/...`). The Postgres dialect is
  targeted because VAZI SQL accepts `$n` placeholders, quoted
  identifiers and `RETURNING` — the shapes Prisma emits for that
  provider. Pair it with the generated schema (`provider =
  "postgresql"` placeholder in `prisma.js` output).
- Argument mapping uses `argTypes`: bigint, decimal (string/Decimal-
  like), datetime (`Date`/string), bytes (`Uint8Array`/array), json,
  lists (`$type: 'array'`), plain scalars.
- Result mapping: `columnTypes` come from a catalog snapshot taken at
  `connect()` (`GET /v1/databases/{db}`), falling back to value
  inference for expression/alias columns and `Text` for all-null
  unknown columns. Int64 results travel as strings, Numeric as decimal
  strings, DateTime as ISO strings, Bytes as `Uint8Array`, Json as
  parsed values, UUID/Date/Time as strings. VAZI semantic types map
  as: MONEY → Numeric (major units), PERCENTAGE → Double, GEO → Json
  `{lat, lon}`, EMAIL/PHONE → Text.
- Error mapping to Prisma `MappedError` kinds, always preserving
  `originalCode`/`originalMessage`: DuplicateKey (4001) →
  `UniqueConstraintViolation`, ConstraintViolation (6004) →
  `ForeignKeyConstraintViolation` / `NullConstraintViolation`,
  UndefinedTable (6002) → `TableDoesNotExist`, UndefinedColumn (6003)
  → `ColumnDoesNotExist`, AuthenticationFailed (1010) →
  `AuthenticationFailed`, SerializationFailure/LockConflict
  (5003/5004) → `TransactionWriteConflict`, finished/unknown
  transaction (5001/5002/1015) → `TransactionAlreadyClosed`,
  InvalidValue/TypeMismatch (1001/1002) → `InvalidInputValue`,
  connection failures → `DatabaseNotReachable`, everything else →
  provider-raw `postgres` fallback.
- Isolation: `READ COMMITTED`, `REPEATABLE READ`, `SERIALIZABLE` map
  to VAZI REST transaction isolation; `READ UNCOMMITTED`/`SNAPSHOT`
  are rejected loudly (`InvalidInputValue`) — VAZI does not offer
  them.
- If the real `@prisma/driver-adapter-utils` is installed at runtime,
  its `DriverAdapterError` and `ColumnTypeEnum` are used; otherwise
  local mirrors with identical shapes/values are used
  (`usingRealPrismaUtils` export reports which). It is an optional
  peer dependency, never bundled or faked.

Usage (once Prisma is installed):

```js
const { PrismaClient } = require('@prisma/client');
const { PrismaVazi } = require('@vazi/prisma-adapter');
const adapter = new PrismaVazi({ host: '127.0.0.1', port: 7655, username, password });
const prisma = new PrismaClient({ adapter });
```

## Tested here (2026-12-20, Node 24, real `target/debug/vazi-server`)

`prisma-adapter/test/prisma-adapter.test.js` — 7/7 pass
(`node --test test/*.test.js` in `prisma-adapter/`). The only
simulated side is Prisma's: queries are hand-written in Prisma's
shape (`{sql, args, argTypes}`, `$n`, `RETURNING`, quoted
identifiers). VAZI is never mocked. Covered:

- CRUD via `executeRaw`/`queryRaw` with bigint/decimal/boolean/
  datetime/bytes args; column names/types/values incl. Int64-as-string
  at `Number.MAX_SAFE_INTEGER`, decimal `12.50`, bytes round-trip;
  empty result keeps catalog column types.
- Quoted identifiers (`SELECT "id" FROM "players"`).
- Transaction commit, rollback, and use-after-close error.
- Error mapping: unique violation, missing table, unsupported
  isolation, unsafe bigint (see limits).
- `executeScript` sequential execution, `getConnectionInfo`,
  error-fallback preservation.

Environment check that shaped this: Prisma is not in
`integrations/typescript/node_modules` (no `@prisma/*`), and the local
npm cache contains only `prisma`/`@prisma/client`/`@prisma/engines`
**5.3.1** tarballs — no `@prisma/driver-adapter-utils` at any version,
so a real Prisma install cannot be assembled offline here. No network
install was performed.

## Requires real Prisma installed (CI) to verify — NOT verified here

1. That a generated Prisma Client accepts this adapter and completes
   model CRUD (`findMany`, `create`, `update`, `delete`, relations,
   nested writes, `$transaction`, `$queryRaw`) end to end.
2. That Prisma's exact generated SQL for every operation is accepted
   by VAZI's SQL dialect (e.g. `ON CONFLICT`, CTE shapes, aggregate
   and pagination SQL, `IN (...)` expansion, JSON filters). Anything
   Postgres-only will fail with VAZI's SQL error, not silently.
3. That the result value representations chosen here (Int64/Numeric/
   DateTime as strings, Bytes as `Uint8Array`, Json parsed) are what
   the installed Prisma engine version expects for each `ColumnType`,
   and that the `MappedError` kinds/fields map to the expected Prisma
   error codes (P2002 etc.).
4. Typechecking `index.d.ts` against the exact installed
   `@prisma/driver-adapter-utils` version (declarations here are
   hand-written mirrors that typecheck standalone).
5. `prisma migrate` / `db push` / introspection against VAZI. This
   is expected to remain unsupported by design: VAZI schema
   evolution is revision/manifest based (`docs/SCHEMA_EVOLUTION.md`),
   not Prisma migrations. `executeScript` exists for contract
   completeness and runs statements sequentially; it does not make
   Prisma Migrate an VAZI schema tool.

CI sketch: install `prisma` + `@prisma/client` +
`@prisma/driver-adapter-utils` (pinned), generate a client from a
schema produced by `prisma.js`, run model CRUD + `$transaction` +
error-code assertions against a live `vazi-server`, then flip the
status in this file and `docs/INTEGRATIONS.md` based on the result.

## Known limits (by design, loud rather than silent)

- BigInt arguments beyond ±`Number.MAX_SAFE_INTEGER` are rejected
  (`ValueOutOfRange`): REST JSON numbers cannot carry them exactly and
  VAZI has no int64 `$type` wrapper. (Int64 *results* are exact up
  to the same bound, returned as strings.)
- `columnTypes` are a `connect()`-time catalog snapshot; reconnect to
  pick up schema changes. Same-named columns of different types in
  different tables share one catalog entry (last table wins) — value
  inference only applies when the name is unknown.
- Each statement is one REST round trip; there is no prepared-
  statement or pipelining path in this adapter.
- The package is `private: true` and NOT PUBLISHED; publishing needs
  the owner's npm account.
