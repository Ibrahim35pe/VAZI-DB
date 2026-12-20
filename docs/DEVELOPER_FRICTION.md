# Developer friction report — building a game on Vazi DB (Phase E)

Written by building `examples/demo-game/` (صيّاد النجوم, a playable
Arabic RTL web game) the way an **external game developer** would:
README quickstart → TypeScript SDK (`@vazi/database`, VZP/1) → schema →
players/scores/leaderboard → live schema evolution
(`score BIGINT` → `points DECIMAL(12,2) + league + level`) while an old
V1-pinned client keeps working. Everything below was hit for real
during that build (2026-12-20), in the order a newcomer hits it.
"Fixed" = fixed in this phase (docs/SDK ergonomics, additions only);
"Open" = documented here, engine work deliberately not rushed.

## What worked first try (credit where due)

- Server bootstrap with `VAZI_ADMIN_PASSWORD=… vazi server start
  --detach`, health endpoint, and the TS SDK connect/query/transaction
  flow all worked exactly as documented.
- `UUID PRIMARY KEY DEFAULT gen_random_uuid()` + `INSERT … RETURNING
  id`, `TIMESTAMP DEFAULT now()`, `UNIQUE` Arabic names, parameterized
  queries, and `RANK() OVER (ORDER BY …)` for the leaderboard all just
  worked.
- The headline feature is real: after the migration, a client pinned
  to the old revision read/wrote `score = 4321` while the new client
  read the same row as `points = 43.21` — exact, both directions,
  including a brand-new player inserted by the old client (league/
  level read as their defaults). Restarting both servers kept
  everything. Evidence: `docs/evidence/phase-e-game/RESULT.md`.
- Error hints are genuinely helpful and bilingual (did-you-mean,
  renamed-column identity) — when they fire (see #4, #10).

## Friction found

### 1. Stale quickstart facts — FIXED (docs)
The README said `cargo test` = "132 Rust tests" (it is ~200 after
Phases A–D) and "Zero external crates" two screens below saying crypto
crates are used. `INSTALL.md` pointed the Portal at `:8080` (actual
default HTTP port is 7655) and said "no TLS yet" (Phase B shipped
TLS), and its first-run flow (`vazi user create` first) contradicts
the README's `VAZI_ADMIN_PASSWORD` auto-bootstrap without saying
either is an alternative. The TS SDK README said "Plain TCP — TLS
planned". A newcomer cannot tell which page is current.
*Fixed:* README/INSTALL/SDK README/HTTP_API corrected; the
admin-bootstrap alternatives are now stated in one place.

### 2. No "build an app" path — FIXED (demo + pointers)
The quickstart ends at CLI SQL. Nothing showed the shape of a real
app: which SDK calls, how ids are generated, register-or-load,
leaderboard query, or how evolution is driven from code (REST
lifecycle vs CLI). *Fixed:* `examples/demo-game/` is that path,
indexed from `examples/README.md` and the root README.

### 3. Rows are arrays; `bigint` breaks `JSON.stringify` — FIXED (SDK)
`client.query()` returns `{columns, rows: [[…]]}` with Int64 as
`bigint`. The first thing every web developer does —
`JSON.stringify(result.rows)` — throws `TypeError: Do not know how to
serialize a BigInt`, and zipping columns by hand is boilerplate in
every handler. *Fixed:* new `rowsAsObjects(result)` export in the TS
SDK (bigint → Number when safe, else string; tagged values converted
recursively), typed in `index.d.ts`, unit-tested
(`sdk/typescript/test/helpers.test.js`), used by the demo and the
basic example.

### 4. Missing SQL staples, cryptic parse errors — OPEN (documented)
A game developer reaches for `CASE WHEN`, `GREATEST(a,b)`,
`ON CONFLICT DO UPDATE`, and auto-increment ids immediately. None
exist in VAZI SQL (CASE exists only in transform expressions), and
the errors do not say so: `CASE`/`ON CONFLICT` produce
`[VAZI-6001] expected ; between statements (near Ident("when"))`.
Workarounds used in the demo, now documented in its README:
UUID-default ids + `RETURNING`, read-modify-write inside a
transaction for best-score, catch error code 4001 for the
unique-name race. *Suggested:* parser errors that name the
unsupported construct ("CASE is not supported in SQL yet"), and
eventually `CASE`/`GREATEST` in SELECT/UPDATE.

### 5. Revision numbers must be predicted for migrations — FIXED (SDK helper)
Every DDL commits a schema revision (3 CREATE TABLEs = revisions
1–3), and a migration manifest must state `from_revision` and
`to_revision` up front. `to_revision` is not `active + 1` in general:
after a failed/staged attempt the next free number is
`max(existing revisions) + 1`. No SDK helper computes this; the demo
derives it from `RestClient.schemas()`. *Suggested:* allow omitting
`to_revision` (server assigns), or an SDK `nextRevision()` helper.
Also undocumented until now: `client.pinnedRevision` **updates after
DDL on the same connection** — useful, now stated in the SDK README.
*Update (next-wave ecosystem):* `RestClient.nextRevision()` (TS),
`next_revision()` (Python/Rust) compute max(existing)+1 from
`GET /v1/schemas`, with pure `nextRevisionFromSchemas` /
`next_revision_from_schemas` forms unit-tested in all three SDKs.
Server-side `to_revision` assignment remains a possible future
improvement; a concurrent DDL can still take the number first.
Related: `GET /v1/schemas` and `/v1/migrations` response shapes are
not documented in `docs/HTTP_API.md` (endpoint table only); the demo
had to probe them.

### 6. `MONEY(PTS)` is accepted, then explodes at migration stage — OPEN
The natural game design — points as a money-like type,
`MONEY(PTS)` — is accepted by `CREATE TABLE` and by SDK inserts
(any 3 uppercase letters pass the type check). But the transform
engine only knows real ISO currencies, so the migration **backfill
fails at stage time** with `unknown currency "PTS": minor-unit
exponent is not known`. Worse, validation beforehand only reported
the transform as "conditionally-lossless" and failed
`require_lossless: true` without naming the unknown currency as the
root cause — the real reason surfaced one lifecycle step later.
And the failed stage leaves the migration `STAGED` with its draft
revision created, blocking the next migration ("already STAGED from
revision N; finish or roll it back first") until an explicit
rollback (which works, and is now documented in
`docs/MIGRATION_EXAMPLES.md`).
*Workaround in the demo:* `points DECIMAL(12,2)` — validates as
lossless and evolves cleanly. *Suggested:* reject unknown currencies
at DDL time (or support custom units), and surface the underlying
transform error during validation, not staging.

### 7. Manifest add-column default quoting trap — FIXED (docs)
`docs/MIGRATION_EXAMPLES.md` showed `default: "'active'"`. That
stores the value **with the quotes**: league came back as `'bronze'`
including apostrophes. The correct manifest value is a plain YAML
string: `default: "برونزي"`. *Fixed:* docs example corrected, demo
manifest uses the plain form (verified: no quotes in stored values),
trap called out in both places.

### 8. Derived columns are the app's problem after evolution — OPEN (documented)
Added columns give existing rows the default (`league = برونزي` for
everyone, including the 34.25-point leader), and writes from old
V1 clients cannot maintain `league`/`level` at all. The demo
recomputes leagues for all players right after activation and after
each old-client write. This is arguably correct behaviour, but no
doc said it; it is now stated in `docs/MIGRATION_EXAMPLES.md` and the
demo README. A transform-backed added column
(`league := f(score)`) would remove the fix-up pass.

### 9. `rowsAffected` on SELECT — FIXED (docs)
For `SELECT`, `rowsAffected` equals the number of rows returned
(Postgres-style drivers report it differently or not at all). Now
documented in the TS SDK README so nobody treats it as a write count.

### 10. Error-message polish — OPEN
- Duplicate-key errors leak Rust debug formatting:
  `duplicate key on unique index uq_players_name: [Text("سارة")]`
  (the bilingual hint after it is good).
- Querying the new column name from an old pinned revision before
  activation produced a backwards hint: *"'points' was renamed to
  'score'… pin revision 7 to keep using 'points'"* — revision 7 was
  not serving yet, and the rename direction reads reversed.

### 11. SDK example was not re-runnable — FIXED
`sdk/typescript/examples/basic.js` inserted primary key `1`
unconditionally, so the second run crashed with a duplicate-key
error — exactly what a newcomer trying the example twice hits.
*Fixed:* delete-then-insert inside the transaction, with a comment
explaining there is no `ON CONFLICT` yet.

### 12. App credentials guidance — FIXED (SDK helper + recipe)
The quickstart path leaves the game server holding **admin**
credentials. Roles and table/column grants exist, but no doc walks
an app developer through creating a least-privilege `readwrite`
user for their app. The demo keeps admin for simplicity and says so;
a short "app user" recipe belongs in the quickstart.
*Update (next-wave ecosystem):* `createAppUser` (TS) /
`create_app_user` (Python) create the user and apply validated
GRANTs in one call (cleaning up the user if a grant fails), tested
live including denial of ungranted table/DELETE/DDL. Recipe in
`docs/INTEGRATIONS.md`; the timed quickstart
(`examples/quickstart-timed/`) exercises it end to end.

## Net assessment

For the core promise — evolve the schema while old and new clients
share one dataset — VAZI delivered exactly as advertised, through
the public SDK/REST surface, with no engine changes needed. The
friction is concentrated in (a) stale docs, (b) SQL surface gaps
every app developer hits in the first hour, and (c) migration
ergonomics (predicted revision numbers, late-surfacing validation
causes, quoting trap). Items 1, 2, 3, 7, 9, 11 are fixed in this
phase; the rest are recorded above with workarounds in the demo.
*Next-wave ecosystem update:* items 5 and 12 are now fixed in the
SDKs (above), `rowsAsObjects` parity landed in Python
(`rows_as_objects`) and Rust (`QueryResult::rows_as_objects`),
client-side statement timeout/abort options exist in TS/Python
(labelled client-side; no server cancellation), a zero-dependency
GraphQL layer and a Prisma schema generator landed in
`integrations/typescript/` (Prisma runtime adapter still ⛔, see
`docs/INTEGRATIONS.md`), and `examples/quickstart-timed/` times the
fresh-directory path. One new measured friction from that work:
REST Basic auth costs ~1.2–1.4s per request (Argon2id verify every
time) vs single-digit ms for Bearer tokens — documented in
`docs/INTEGRATIONS.md`; use tokens on hot paths.
