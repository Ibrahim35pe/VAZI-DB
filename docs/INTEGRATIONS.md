# Integrations matrix (Phase 9, updated Phase C 2026-12-19)

Honest labels: ✅ implemented + tested here · 🟡 implemented,
partially tested · ⛔ source only / not tested (reason stated).
Toolchains on the build machine: Rust, Node 24, Python 3.12; PyPI and
npm reachable, so SQLAlchemy/FastAPI/Flask/Django/Express/Fastify/
Drizzle were installed and tested for real in Phase C. Still no
Go/Java/PHP/.NET/Swift/Dart toolchains.

| Integration | Location | Status |
|---|---|---|
| Rust SDK VZP client | `sdk/rust` | ✅ tested (live conformance) |
| Rust REST + change poll | `sdk/rust/src/rest.rs` | ✅ tested vs real server |
| Rust WebSocket change-feed client | `sdk/rust/src/ws.rs` | ✅ tested live incl. resume replay; 🟡 plain `ws://` only |
| Rust connection pool | `sdk/rust/src/pool.rs` | ✅ tested (timeout, rollback-on-return, discard) |
| Rust query builder | `sdk/rust/src/query_builder.rs` | ✅ tested vs live server |
| TypeScript SDK VZP/REST/WS | `sdk/typescript` | ✅ tested vs real server |
| TypeScript query builder | `sdk/typescript/query-builder.js` | ✅ tested |
| TypeScript connection pool | `sdk/typescript/pool.js` | ✅ tested (timeout, rollback-on-release) |
| Express app + middleware | `integrations/typescript/express-app.js` | ✅ tested with real Express vs live server |
| Fastify app | `integrations/typescript/fastify-app.js` | ✅ tested with real Fastify vs live server |
| Drizzle ORM (pg-proxy driver) | `integrations/typescript/drizzle.js` | ✅ tested with real drizzle-orm: select/insert/update/delete/transaction. 🟡 Postgres-only SQL (e.g. ON CONFLICT) fails with VAZI's SQL error |
| GraphQL API (zero-dep, schema generated from catalog) | `integrations/typescript/graphql.js` | ✅ tested vs live server: queries/mutations, variables, fragments, @include/@skip, where-filters, introspection, per-caller Authorization forwarding. 🟡 no subscriptions/relations/federation |
| Prisma schema generator | `integrations/typescript/prisma.js` | 🟡 generation tested (unit + live catalog + CLI); ⛔ runtime adapter NOT implemented (Prisma not installed/cached; needs a real SqlDriverAdapter tested against the real packages — not faked) |
| Python SDK VZP/REST | `sdk/python` | ✅ tested vs real server |
| Python WebSocket change-feed client | `sdk/python/vazi/ws.py` | ✅ tested live incl. resume; 🟡 plain `ws://` only |
| Python connection pool + query builder | `sdk/python/vazi/pool.py`, `query_builder.py` | ✅ tested vs live server |
| Python DB-API 2.0 (PEP 249) | `integrations/python/vazi_dbapi.py` | ✅ tested vs real server |
| SQLAlchemy dialect | `integrations/python/sqlalchemy_dialect.py` | ✅ tested with SQLAlchemy 2.1: Core + ORM + reflection + transactions. 🟡 FK/index reflection empty, no server-side cursors, isolation limited to READ COMMITTED/AUTOCOMMIT |
| FastAPI app | `integrations/python/fastapi_app.py` | ✅ tested with real FastAPI (TestClient vs live server) |
| Flask app | `integrations/python/flask_app.py` | ✅ tested with real Flask |
| Django database backend | `integrations/python/django_backend/vazi_backend` | ✅ tested with Django 6.1 ORM: schema-editor create_model, CRUD, filters, atomic rollback. 🟡 no savepoints, no ORM auto-id/RETURNING (supply PKs), FK/index introspection empty |
| Other spec frameworks (~25) | — | ⛔ not implemented; the REST/DBAPI/SDK layers above are the integration surface |
| JDBC driver | `drivers/jdbc` | ⛔ UNTESTED-NO-TOOLCHAIN: never compiled or run |
| ODBC driver | `drivers/odbc` | ⛔ EXPERIMENTAL skeleton: connect/exec are explicit SQL_ERROR stubs |
| PostgreSQL wire frontend | `crates/vazi-server/src/pg.rs` | 🟡 minimal subset, raw-socket protocol simulation; see docs/PG_COMPATIBILITY.md |
| Go/Java/Kotlin/PHP/.NET/Swift/Dart SDKs | `sdk/<lang>/` | ⛔ source-complete, UNTESTED-NO-TOOLCHAIN |

Test entry points: `integrations/python/tests/test_integrations.py`
(needs the packages in a venv), `integrations/typescript/test/`
(`npm install && npm test`), SDK suites under `sdk/*/tests|test`.

## GraphQL

`integrations/typescript/graphql.js` (zero dependencies; runnable
server in `graphql-example.js`). The schema is generated from the
live catalog (`GET /v1/databases/{db}`): one type per table, list
queries with `where` filters (eq/ne/gt/gte/lt/lte/in), `limit`
(capped at 1000)/`offset`/`orderBy`, by-PK queries, and
create/update/delete mutations. Execution is parameterized SQL over
REST, selecting only the columns the selection set asks for (so
column-level grants apply). A caller's `Authorization` header is
forwarded to VAZI — use a Bearer token or a least-privilege app
user (below), not admin Basic auth. The generated schema refreshes
every 5s by default (`handler.refresh()` forces it), so new tables
appear without a restart. Basic introspection (`__schema`/`__type`/
`__typename`) and SDL printing (`printSchema`) are included.
Limits: no subscriptions (use the change feed), no relation fields
(FKs are not exposed as edges), no federation/persisted queries,
BigInt writes above 2^53 lose precision through REST JSON numbers.

**Auth cost warning (measured):** REST Basic auth verifies an
Argon2id password hash on every request (~1.2–1.4s/request on the
build machine), while Bearer tokens answer in single-digit ms.
GraphQL/REST hot paths should use Bearer tokens; Basic auth is for
admin/setup calls. VZP connections authenticate once per connection.

## Prisma

`integrations/typescript/prisma.js` generates a `schema.prisma`
from the live catalog (models, `@id`/`@unique`/`@@index`/`@@map`,
explicit comments where VAZI types have no Prisma scalar — MONEY,
GEO, TIME, UUID). Generation is tested; the **runtime adapter is
not implemented**: Prisma is not installed or cached in this repo,
and Prisma Client reaches a custom database only through a driver
adapter implementing Prisma's `SqlDriverAdapter` contract
(`@prisma/driver-adapter-utils`). Building that without the real
packages to test against would be faking it, so it is labelled ⛔
until someone installs Prisma and tests an adapter for real. Do not
run `prisma migrate` against VAZI: schema evolution is
revision/manifest based (`docs/SCHEMA_EVOLUTION.md`). The catalog
does not expose column defaults, so the generator never emits
`@default(...)`.

## SDK parity helpers (next-wave ecosystem)

TypeScript, Python and Rust SDKs share: `rowsAsObjects` /
`rows_as_objects` (JSON-safe row objects), `nextRevision()` /
`next_revision()` on the REST client (migration `to_revision` =
max existing revision + 1), and — TypeScript/Python —
`createAppUser` / `create_app_user` for least-privilege app users.
Statement timeouts are **client-side only** (the server has no
statement cancellation API): TypeScript `query(sql, params,
{timeoutMs, signal})` discards the VZP connection / aborts the HTTP
request and throws `VaziTimeoutError` with `clientSide: true`;
Python `query(..., timeout=seconds)` likewise. The statement may
still execute server-side.

### Least-privilege app user recipe

Never ship admin credentials in an app. With an admin REST client:

```js
await admin.createAppUser({
  username: 'game_app',
  password: process.env.GAME_APP_PASSWORD,
  role: 'readwrite',
  grants: [{ table: 'players', privileges: ['SELECT', 'INSERT', 'UPDATE'] }],
});
```

Granting anything makes the user *restricted*: every table/column
access then needs a matching grant (denied access returns code
1011). The app then connects as `game_app` (VZP) or with a Bearer
token for REST/GraphQL hot paths. If a grant fails during setup,
`createAppUser` deletes the half-configured user again.

## Notes

- Nothing in the ⛔ rows should be used in production until it has
  been built and tested with its real toolchain/dependency.
- `vazi init --framework express|fastify|drizzle|fastapi|flask|
  sqlalchemy|django` generates runnable starter apps for the ✅
  integrations above (each verified live in Phase C).
