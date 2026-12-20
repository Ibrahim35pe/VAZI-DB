# SDK conformance scenario (Phases 8+9)

Phase 9 additions (each SDK suite): REST query + change-feed poll
against the same live server (Rust `rest_client_query_and_change_poll`,
TypeScript `test/phase9.test.js` incl. WebSocket subscribe, query
builder and middleware, Python `test_4_rest_query_and_change_poll`
+ `test_5_dbapi_module`).

One shared scenario, implemented by each SDK's live-server test suite
(Rust `sdk/rust/tests/live_conformance.rs`, TypeScript
`sdk/typescript/test/conformance.test.js`, Python
`sdk/python/tests/test_conformance.py`) and run together by
`sdk/conformance/run.sh`. A future SDK is "done" only when it passes
this scenario against a real `vazi-server`.

## Seed (before the server starts)

Via the embedded API / `vazi` CLI, in order (each DDL = one revision):

1. `CREATE TABLE products (id UUID PRIMARY KEY, price_cents BIGINT)` (rev 1)
2. `INSERT INTO products VALUES ('11111111-…-111111111111', 1050)`
3. `CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT, price MONEY(USD), amount DECIMAL(12,2), uid UUID, note TEXT)` (rev 2)
4. `CREATE TABLE counters (id BIGINT PRIMARY KEY, n BIGINT)` (rev 3)
5. Migration `products-price-money` from_revision 3 → 4:
   `price_cents BIGINT` → `price Money<USD>`,
   forward `decimal(price_cents) / 100`, inverse `to_int_exact(price * 100)`,
   require_lossless, old/new reads+writes; validate → stage → activate
   (both revisions serving; DDL frozen while SERVING, hence seed order).
6. Users: `admin`/`reader` (readonly)/`writer` (readwrite), test-only
   passwords passed via env, PBKDF2 iterations lowered to 1000 for speed.
7. Start `vazi-server` on an ephemeral port.

## Scenario

1. **Connect + pin**: admin connects, role=admin, pinned revision=4
   (active head), lease id present, `ping()` succeeds.
2. **CRUD + typed params**: insert with money/decimal/uuid/null params;
   select back and assert exact typed values (money minor+currency,
   decimal scale preserved, uuid, null); update; delete; counts.
3. **Prepared**: prepare INSERT (param_count=2), execute ×3, close.
4. **Transactions**: begin(repeatable read)/commit visible;
   begin/rollback invisible; transaction helper commits; helper that
   throws rolls back.
5. **Error codes**: syntax → 6001, undefined table → 6002, duplicate
   PK → 4001/6004, wrong password → 1010, readonly INSERT → 1011,
   readwrite DDL → 1011. Connection stays usable after SQL errors.
6. **Streaming**: 300 prepared inserts, then SELECT returns all 305
   rows (server streams 128-row batches; SDK assembles + verifies
   RESULT_END total).
7. **§27 cross-version**: two connections pinned rev 3 (old) and rev 4
   (new) simultaneously: old reads `price_cents = 1050`, new reads
   `price = 10.50 USD`; new writes 12.75 → old reads 1275; old writes
   999 → new reads 9.99; old inserts 250 cents → new reads 2.50 USD.
   (Rust suite additionally asserts server-side leases per revision
   and lease release on BYE.)
8. **Concurrency**: 8 simultaneous writer connections × 10 inserts
   each; final count = 80.

## Results (2026-12-19, this machine)

| SDK | Suite | Result |
|---|---|---|
| Rust (`vazi-rs`) | 3 live tests (+1 doctest) | ✅ pass |
| TypeScript (`@vazi/database`) | 4 node:test tests (3 live + codec unit) | ✅ pass |
| Python (`vazi-python`) | 4 unittest tests (3 live + codec unit) | ✅ pass |

Reproduce: `sdk/conformance/run.sh` (builds server+CLI, runs all three).
