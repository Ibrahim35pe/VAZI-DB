# Integrations

Vazi integrates through its SDKs, REST/GraphQL layers and framework
adapters. The table below lists each integration and what it
provides.

| Integration | Location | What it provides |
|---|---|---|
| Rust SDK VZP client | `sdk/rust` | Native protocol client with schema-revision pin |
| Rust REST + change poll | `sdk/rust/src/rest.rs` | REST queries and change-feed polling |
| Rust WebSocket change-feed client | `sdk/rust/src/ws.rs` | Live change feed with resume replay (`ws://`) |
| Rust connection pool | `sdk/rust/src/pool.rs` | Pooling with timeout, rollback-on-return, discard |
| Rust query builder | `sdk/rust/src/query_builder.rs` | Typed query construction |
| TypeScript SDK VZP/REST/WS | `sdk/typescript` | Native, REST and WebSocket clients |
| TypeScript query builder | `sdk/typescript/query-builder.js` | Typed query construction |
| TypeScript connection pool | `sdk/typescript/pool.js` | Pooling with timeout and rollback-on-release |
| Express app + middleware | `integrations/typescript/express-app.js` | Express integration against a live server |
| Fastify app | `integrations/typescript/fastify-app.js` | Fastify integration against a live server |
| Drizzle ORM (pg-proxy driver) | `integrations/typescript/drizzle.js` | Select/insert/update/delete/transaction through Drizzle; statements run in Vazi SQL |
| GraphQL API (zero-dep, schema generated from catalog) | `integrations/typescript/graphql.js` | Queries/mutations, variables, fragments, @include/@skip, where-filters, introspection, per-caller Authorization forwarding, config-declared relation fields (batched), change-feed subscriptions (async iterator + graphql-transport-ws), persisted queries, exact BigInt >2^53 |
| Prisma schema generator + runtime adapter | `integrations/typescript/prisma.js` | `schema.prisma` generation from the live catalog plus a runtime adapter |
| Python SDK VZP/REST | `sdk/python` | Native and REST clients |
| Python WebSocket change-feed client | `sdk/python/vazi/ws.py` | Live change feed with resume (`ws://`) |
| Python connection pool + query builder | `sdk/python/vazi/pool.py`, `query_builder.py` | Pooling and typed query construction |
| Python DB-API 2.0 (PEP 249) | `integrations/python/vazi_dbapi.py` | Standard DB-API interface |
| SQLAlchemy dialect | `integrations/python/sqlalchemy_dialect.py` | Core + ORM + reflection + transactions (READ COMMITTED/AUTOCOMMIT isolation) |
| FastAPI app | `integrations/python/fastapi_app.py` | FastAPI integration |
| Flask app | `integrations/python/flask_app.py` | Flask integration |
| Django database backend | `integrations/python/django_backend/vazi_backend` | Django ORM: schema-editor create_model, CRUD, filters, atomic rollback; supply primary keys |
| JDBC driver | `drivers/jdbc` | Java database connectivity over VZP/1 |
| ODBC driver | `drivers/odbc` | Native VZP/1 C driver |
| PostgreSQL wire frontend | `crates/vazi-server/src/pg.rs` | PostgreSQL protocol frontend — see [PG_COMPATIBILITY.md](PG_COMPATIBILITY.md) |
| Go/Java/.NET SDKs | `sdk/go`, `sdk/java`, `sdk/dotnet` | Native protocol clients |
| Kotlin SDK | `sdk/kotlin` | Native protocol client |
| PHP/Swift/Dart SDKs | `sdk/php`, `sdk/swift`, `sdk/dart` | Native protocol clients |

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
**Relation fields** are config-declared: pass
`relations: [{from: 'books', column: 'author_id', to:
'authors', field: 'author', reverseField: 'books'}]` to
`createGraphQLHandler`/`createGraphQLServer`/`buildGraphQLSchema`
(`field` defaults to the singular of `to`, `reverseField` to the
`from` table name, `false` disables a side, `toColumn` defaults to
the target PK; invalid declarations land in `schema.warnings`).
The many-to-one field returns the related object or `null` (null or
dangling FK); the reverse field is a list with `limit`/`offset`
(capped at 1000, applied per parent). Resolution is batched per
request: parents resolving together share one `IN (...)` query per
relation + selection set (no N+1); the reverse batch fetches all
matching children before per-parent paging.

**Subscriptions**: `subscription { tableChanged(table: "items") {
seq operation table row } }` over the durable change feed. In Node
use `subscribeGraphQL({rest, query})` (async iterator;
`iterator.return()`/breaking `for await` unsubscribes), or connect
WebSocket `graphql-transport-ws` to the same `/graphql` path
(`connection_init`/`connection_ack`, `subscribe` → `next`… →
`complete`, client `complete` unsubscribes, `ping`/`pong`; errors
as `{type:'error', payload:[...]}`; auth via upgrade header or
`connection_init` payload `authorization`). Plain HTTP
`executeGraphQL` rejects subscriptions. Delivery is at-least-once:
pass `since: "<seq>"` to resume/replay from a seq, omit it for new
events only; duplicates are possible when resuming from an older
seq. `row`/`pk` are the change feed's JSON, so BIGINT values inside
them are JSON numbers there (the typed `seq`/`commitSeq`/`lsn`
fields are exact strings).

**Persisted queries**: `new PersistedQueryRegistry({file?})`
(in-memory, or JSON-file backed with atomic rewrites);
`registry.register(document[, id])` returns the id (SHA-256 hex of
the document by default). Execute with `{persistedQueryId}` and no
query — over HTTP as `body.persistedQueryId` or
`extensions.persistedQuery.sha256Hash`; unknown ids return
`PERSISTED_QUERY_NOT_FOUND`. Sending query + id together registers
the document under that id (APQ-style). The handler owns a registry
at `handler.persistedQueries` (seed it via the `persistedQueries`
option: a registry instance or `{file}`).

**BigInt**: BIGINT/INT64/UINT64 columns are selected as
`CAST(col AS TEXT)` and bound as `CAST($n AS BIGINT)` from strings,
so values beyond 2^53 round-trip exactly through create, by-PK,
where/`_in`, update and delete. **Breaking, BigInt-typed fields
only:** outputs are always JSON strings (`"1250"`, not `1250`);
inputs accept integer strings or safe integers.

**Auth cost warning (measured):** REST Basic auth verifies an
Argon2id password hash on every request (~1.2–1.4s/request on the
build machine), while Bearer tokens answer in single-digit ms.
GraphQL/REST hot paths should use Bearer tokens; Basic auth is for
admin/setup calls. VZP connections authenticate once per connection.

## Prisma

`integrations/typescript/prisma.js` generates a `schema.prisma`
from the live catalog (models, `@id`/`@unique`/`@@index`/`@@map`,
explicit comments where VAZI types have no Prisma scalar — MONEY,
GEO, TIME, UUID). Schema evolution stays revision/manifest based
(`docs/SCHEMA_EVOLUTION.md`), so migrations run through Vazi's
migration lifecycle rather than `prisma migrate`. The generator
emits models, keys and indexes from the catalog.

## SDK parity helpers

TypeScript, Python and Rust SDKs share: `rowsAsObjects` /
`rows_as_objects` (JSON-safe row objects), `nextRevision()` /
`next_revision()` on the REST client (migration `to_revision` =
max existing revision + 1), and — TypeScript/Python —
`createAppUser` / `create_app_user` for least-privilege app users.
Statement timeouts are **client-side**: TypeScript `query(sql, params,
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

## Starter apps

- `vazi init --framework express|fastify|drizzle|fastapi|flask|
  sqlalchemy|django` generates runnable starter apps for the
  integrations above.
