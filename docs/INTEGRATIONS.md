# Integrations matrix (Phase 9, updated after first CI run 2026-12-20)

Honest labels: ✅ implemented + tested here · 🟡 implemented,
partially tested · ⛔ source only / not tested (reason stated).
Toolchains on the build machine: Rust, Node 24, Python 3.12; PyPI and
npm reachable, so SQLAlchemy/FastAPI/Flask/Django/Express/Fastify/
Drizzle were installed and tested for real in Phase C. Go, Java and
.NET then passed in the first GitHub CI run (2026-12-20); Kotlin and
JDBC were compile-verified locally after fixes; PHP, Swift and Dart
fixes await the next CI run.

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
| GraphQL API (zero-dep, schema generated from catalog) | `integrations/typescript/graphql.js` | ✅ tested vs live server: queries/mutations, variables, fragments, @include/@skip, where-filters, introspection, per-caller Authorization forwarding, config-declared relation fields (batched), change-feed subscriptions (async iterator + graphql-transport-ws), persisted queries, exact BigInt >2^53. 🟡 no federation; relations must be declared (catalog exposes no FK metadata) |
| Prisma schema generator + runtime adapter | `integrations/typescript/prisma.js` | 🟡 generation tested; runtime adapter tested vs real server (7/7); real-Prisma verification pending CI |
| Python SDK VZP/REST | `sdk/python` | ✅ tested vs real server |
| Python WebSocket change-feed client | `sdk/python/vazi/ws.py` | ✅ tested live incl. resume; 🟡 plain `ws://` only |
| Python connection pool + query builder | `sdk/python/vazi/pool.py`, `query_builder.py` | ✅ tested vs live server |
| Python DB-API 2.0 (PEP 249) | `integrations/python/vazi_dbapi.py` | ✅ tested vs real server |
| SQLAlchemy dialect | `integrations/python/sqlalchemy_dialect.py` | ✅ tested with SQLAlchemy 2.1: Core + ORM + reflection + transactions. 🟡 FK/index reflection empty, no server-side cursors, isolation limited to READ COMMITTED/AUTOCOMMIT |
| FastAPI app | `integrations/python/fastapi_app.py` | ✅ tested with real FastAPI (TestClient vs live server) |
| Flask app | `integrations/python/flask_app.py` | ✅ tested with real Flask |
| Django database backend | `integrations/python/django_backend/vazi_backend` | ✅ tested with Django 6.1 ORM: schema-editor create_model, CRUD, filters, atomic rollback. 🟡 no savepoints, no ORM auto-id/RETURNING (supply PKs), FK/index introspection empty |
| Other spec frameworks (~25) | — | ⛔ not implemented; the REST/DBAPI/SDK layers above are the integration surface |
| JDBC driver | `drivers/jdbc` | 🟡 failed first CI run; compile-verified locally after fixes with Temurin JDK 17 + Maven (`mvn verify`, tests 2/2); CI rerun pending |
| ODBC driver | `drivers/odbc` | ✅ real VZP/1 C driver; 143-check direct-API harness green vs live server (incl. ASan/UBSan); 🟡 unixODBC driver-manager load untested locally, CI compiles vs real headers |
| PostgreSQL wire frontend | `crates/vazi-server/src/pg.rs` | 🟡 minimal subset, raw-socket protocol simulation; see docs/PG_COMPATIBILITY.md |
| Go/Java/.NET SDKs | `sdk/go`, `sdk/java`, `sdk/dotnet` | ✅ compiled and tested green in first GitHub CI run (2026-12-20) |
| Kotlin SDK | `sdk/kotlin` | 🟡 compile-verified locally after fixes (tests 2/2); full Gradle CI rerun pending |
| PHP/Swift/Dart SDKs | `sdk/php`, `sdk/swift`, `sdk/dart` | 🟡 fixes applied after first CI failures; next CI run pending — not yet green |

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
**Relation fields** are config-declared, never guessed: the
catalog and `DESCRIBE` expose no FK metadata (verified live), so
pass `relations: [{from: 'books', column: 'author_id', to:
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

Limits: no federation.

**Auth cost warning (measured):** REST Basic auth verifies an
Argon2id password hash on every request (~1.2–1.4s/request on the
build machine), while Bearer tokens answer in single-digit ms.
GraphQL/REST hot paths should use Bearer tokens; Basic auth is for
admin/setup calls. VZP connections authenticate once per connection.

## Prisma

`integrations/typescript/prisma.js` generates a `schema.prisma`
from the live catalog (models, `@id`/`@unique`/`@@index`/`@@map`,
explicit comments where VAZI types have no Prisma scalar — MONEY,
GEO, TIME, UUID). Generation is tested and the runtime adapter is implemented and
tested against a real Vazi server (7/7 adapter tests); verification
with real Prisma installed remains a CI check, so do not claim full
Prisma Client compatibility until that passes. Do not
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
