# Vazi DB — SQL reference (summary)

> **بالعربية باختصار:** Vazi فيها محرك SQL خاص بها: جداول وفهارس
> واستعلامات ومعاملات، وأنواع دلالية مثل الفلوس بالعملة والطول والحرارة،
> وبحث نصي عربي، وسفر زمني لإصدارات المخطط القديمة. هذه الصفحة ملخص
> عملي، والحدود مذكورة بصراحة في آخرها.

A practical summary of the SQL surface. Every example below was run
against the shipped binary. The authoritative, phase-by-phase record —
including partial items — is [FEATURE_STATUS.md](FEATURE_STATUS.md).

## Data types

| Family | Types |
|---|---|
| Integers | `SMALLINT`, `INT`/`INTEGER`, `BIGINT`, `UBIGINT` |
| Exact / float | `DECIMAL` (exact), `FLOAT`/`REAL`, `DOUBLE` |
| Text / binary | `TEXT`, `VARCHAR(n)`, `CHAR`, `BINARY`/`BLOB` (media: single values to 128 MiB — [MEDIA_STORAGE.md](MEDIA_STORAGE.md)) |
| Boolean / ids | `BOOLEAN`/`BOOL`, `UUID` |
| Date/time | `DATE`, `LOCALDATE` (date-only; displays `YYYY-MM-DD`, rejects timestamps instead of truncating), `TIME`, `TIMESTAMP`, `TIMESTAMPTZ`, `INTERVAL` |
| Structured | `JSON` (with `->` / `->>` extraction and JSON-path indexes), `OBJECT` (JSON object only — arrays/scalars/`null` rejected on insert/update/cast), arrays `TEXT[]` / `ARRAY<type>`, `ENUM` |
| Vector | `VECTOR(n)` / `EMBEDDING(n)` (finite f32 components, n ≤ 8192; exact cosine/L2 search) |
| Semantic | `MONEY(USD)` (minor units + currency), `PERCENTAGE`, `EMAIL`, `PHONE`, `GEO`, `LENGTH`, `WEIGHT`, `TEMPERATURE`, `DURATION` |

Semantic types are real types, not conventions: dimensions cannot mix
(a length is never a weight), unit conversion is exact
(25 °C = 77 °F, 5 km = 5000 m), money arithmetic is exact and a
fractional minor unit is an error rather than a silent rounding, and
email/phone/geo values are validated on write.

```sql
CREATE TABLE products (
  id    BIGINT PRIMARY KEY,
  name  TEXT NOT NULL,
  price MONEY(USD),
  photo BINARY
);
INSERT INTO products (id, name, price) VALUES (1, 'قلم', 12.75);
SELECT id, name, price FROM products;   -- 1 | قلم | 12.75 USD
```

## Tables, constraints, indexes

- `CREATE / ALTER / DROP TABLE`, rename table/column (identity kept —
  see [SCHEMA_EVOLUTION.md](SCHEMA_EVOLUTION.md)), add/drop column.
- Constraints: `PRIMARY KEY` (including composite), `UNIQUE`,
  `NOT NULL`, `CHECK`, `FOREIGN KEY`, `DEFAULT`, generated columns,
  identity/`SERIAL` columns, sequences (`nextval`/`currval`/`setval`).
- Indexes: B+Tree, composite, partial (`WHERE …`), expression,
  `INCLUDE`, JSON-path (`CREATE UNIQUE INDEX … ON t ((data ->> 'email'))`).
  Indexes are persistent — they survive restart without rebuild.
- Views and materialized views (stamped with their schema revision),
  row and statement triggers, transactional DDL (with stated limits in
  FEATURE_STATUS).
- `CREATE TEMP/TEMPORARY TABLE` (session-scoped, shadows a permanent
  table of the same name, dropped on disconnect; `ON COMMIT DROP`
  supported, `ON COMMIT DELETE ROWS` rejected explicitly),
  `CREATE TABLE AS SELECT` (types inferred from the first non-NULL
  value per column; `OBJECT` infers as `JSON`, `LOCALDATE` as `DATE`),
  `TRUNCATE [CASCADE] [RESTART|CONTINUE IDENTITY]` (DELETE triggers do
  not fire), `ALTER TABLE ADD/DROP CONSTRAINT`,
  `ALTER COLUMN SET/DROP NOT NULL`, `SET/DROP DEFAULT` (existing rows
  are validated), `CREATE OR REPLACE TRIGGER/SEQUENCE`.
- Triggers: `BEFORE|AFTER INSERT|UPDATE|DELETE`, `FOR EACH ROW` or
  `FOR EACH STATEMENT` (statement triggers fire once per statement,
  including zero-row statements), `UPDATE OF col,…` (fires only when a
  listed column is in the `SET` list), `WHEN (…)`, `SET NEW.col = …`,
  and body statements `RETURN NULL;` (in a BEFORE row trigger: skip
  this row), `RETURN NEW;` / `RETURN OLD;` (proceed, stop the body).
  No `FOR EACH` clause keeps Vazi's historical row-level default
  (Postgres defaults to statement-level). Trigger names are global,
  not per-table. FK cascade/set actions fire child row triggers; a
  BEFORE trigger returning NULL there is an error, not a silent FK
  violation. Multi-event and `INSTEAD OF` triggers are rejected.
- Foreign keys: `ON DELETE|UPDATE CASCADE | RESTRICT | SET NULL |
  SET DEFAULT` (SET DEFAULT uses the column default and errors if it
  violates the FK or a NOT NULL column has no default).
- Declarative partitioning: `PARTITION BY RANGE|LIST (col)` with
  insert routing and unified select. Honest limit: uniqueness is
  per-partition, not global across partitions.

## Queries

- `SELECT` with `WHERE`, inner/`LEFT`/`RIGHT`/`FULL`/`CROSS`/comma
  joins, `JOIN … USING (cols)` and `NATURAL JOIN` (both copies of the
  joined columns stay visible — no merged-column semantics),
  `GROUP BY` including `GROUPING SETS`/`ROLLUP`/`CUBE`, `HAVING`,
  aggregates, `ORDER BY … NULLS FIRST|LAST`, `LIMIT`/`OFFSET`,
  `FETCH FIRST n ROWS ONLY`, `DISTINCT`.
- Subqueries, `UNION`/`INTERSECT`/`EXCEPT` (each with `ALL`; INTERSECT
  binds tighter), CTEs including recursive CTEs and column-name lists
  (`WITH t(a,b) AS (…)`), `CASE`,
  `GREATEST`/`LEAST`/`NULLIF`/`CONCAT`/`SUBSTRING`/`TRIM`.
- Window functions with explicit frames:
  `ROWS|RANGE|GROUPS BETWEEN bound AND bound` (bounds `UNBOUNDED
  PRECEDING|FOLLOWING`, `CURRENT ROW`, `expr PRECEDING|FOLLOWING`),
  `EXCLUDE CURRENT ROW|GROUP|TIES|NO OTHERS`, for aggregate windows
  and `FIRST_VALUE`/`LAST_VALUE`/`NTH_VALUE`. RANGE with an offset
  needs a single numeric/date/timestamp ORDER BY key (compared in
  floating point; interval offsets approximate months as 30 days).
  The default frame is unchanged (peer-inclusive with ORDER BY).
- Aggregates: `count/sum/avg/min/max` plus `string_agg`, `array_agg`,
  `group_concat`, `bool_and`/`bool_or`/`every`,
  `stddev`/`variance` (`_pop`/`_samp`), aggregate `DISTINCT`,
  `FILTER (WHERE …)` and aggregate `ORDER BY`. `AVG` returns
  `DOUBLE`; cast for exact decimal averaging.
- Scalars/operators: `round` (exact on DECIMAL, negative places
  supported) / `floor` / `ceil` / `trunc` / `sign` / `sqrt` / `exp` /
  `ln` / `log` / `power`; `replace` / `left` / `right` / `split_part`
  / `repeat` / `reverse` / `initcap` / `lpad` / `rpad` /
  `starts_with`; `current_date` / `current_time` / `current_user`,
  `date_trunc`, `EXTRACT(field FROM x)`, `age`, `encode`/`decode`
  (base64/hex; decode returns BINARY); `generate_series` and `unnest`
  in `FROM` (no LATERAL). `ILIKE`, `IS [NOT] DISTINCT FROM`,
  `IS TRUE|FALSE|UNKNOWN`, `= ANY(array)` / `ALL`, `arr[i]` subscript,
  bitwise `& | # ~ << >>` and `^` power. No `md5()` — no existing
  crypto dependency exposes it and it is not hand-rolled.
- `SELECT … FOR UPDATE|FOR SHARE [OF t,…] [NOWAIT|SKIP LOCKED]`:
  real row locks held to transaction end (released on
  commit/rollback/disconnect; autocommit releases immediately).
  Conflicts are no-wait: plain `FOR UPDATE` and `NOWAIT` error
  immediately (aborting the transaction, Postgres NOWAIT semantics),
  `SKIP LOCKED` skips contended rows — the queue pattern
  `ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED` works. Single base
  table only (no joins/grouping/distinct/set ops).
- `INSERT` (multi-row, `INSERT … DEFAULT VALUES`, per-value
  `DEFAULT`), UPSERT
  (`ON CONFLICT [(cols)] DO NOTHING / DO UPDATE SET …` with `EXCLUDED`),
  `UPDATE` (alias, `UPDATE … FROM`, `SET col = DEFAULT`), `DELETE`
  (alias, `DELETE … USING`), `RETURNING`. `DEFAULT` is also accepted
  for GENERATED ALWAYS identity/generated columns (regenerates).
- `SET strict_group_by = true` opts into rejecting non-aggregated,
  non-grouped columns; the default stays lenient for compatibility.
  `SHOW strict_group_by` reports `on`/`off`.
- `COPY` in/out as csv/tsv/json.
- Collations: `expr COLLATE ci | ar_ci | binary` (case-insensitive and
  Arabic-aware comparison/ordering).
- Time zones: `AT TIME ZONE` with DST rules (including Cairo).
- Prepared statements (`PREPARE name(types) AS …` enforces parameter
  count and coerces each argument; `DEALLOCATE`), cursors (snapshot
  semantics; `SCROLL`/`WITH HOLD`/`BINARY` rejected explicitly),
  advisory locks.
- Options are never silently ignored: index `DESC`/`NULLS FIRST|LAST`
  and non-btree index methods, non-binary column `COLLATE` in DDL
  (use expression `COLLATE ci|ar_ci`), unsupported identity options,
  `EXPLAIN (COSTS|VERBOSE|BUFFERS)` (explicit `false` accepted),
  `VACUUM FULL`, `SET LOCAL`, `UNLOGGED`, `DISTINCT ON`, subqueries in
  `FROM`, `TABLESAMPLE` and similar all error with a clear message.
  Identity `(START WITH n INCREMENT BY n)` is honoured;
  `VACUUM ANALYZE` works.

## Transactions

```sql
BEGIN;  -- READ COMMITTED | REPEATABLE READ | SERIALIZABLE
SAVEPOINT s1;
ROLLBACK TO s1;
COMMIT;
```

MVCC isolation; SERIALIZABLE is SSI-lite read-set validation (exact
guarantee in FEATURE_STATUS). Locks are no-wait, so deadlock cannot
occur — a conflicting writer gets a clear error immediately.

Session leases (revision pin + expiry + client identity) persist in a
crash-safe sidecar (`vazi-leases.txt`, temp + fsync + rename) in the
data directory: acquire/release/heartbeat write it, expired leases are
pruned on open, and the revision-retirement guard therefore survives a
restart until expiry. Activity renewals re-persist at most every ~5 s
of expiry movement, so after a crash the guard can end a few seconds
before the true expiry but never silently vanishes. A corrupt sidecar
fails `open` loudly (fail-closed) instead of dropping leases.

## Schema-version-aware SQL

This is Vazi's distinguishing surface:

- Sessions pin a schema revision; names/types resolve against that
  revision and values project through registered transforms.
- `SELECT … AS OF REVISION n` — schema time-travel: current data
  projected into an old revision's shape.
- `SELECT … FROM t AS OF TIMESTAMP <…>` — row flashback, as far back
  as vacuum retention allows.
- Plain-language plan explanation: `EXPLAIN AR|EN`, plus
  `EXPLAIN`, `EXPLAIN ANALYZE` (measured rows/time) and
  `EXPLAIN (FORMAT JSON)`. `ANALYZE` collects planner statistics.

```bash
vazi sql <dir> "ALTER TABLE products RENAME COLUMN name TO title"
vazi sql <dir> "SELECT title FROM products"                 # new shape
vazi sql <dir> "SELECT name FROM products" --revision 1 --allow-retired
vazi explain <dir> --lang ar "SELECT title FROM products WHERE id = 1"
```

## Search, geo, TTL

- Full-text search with Arabic normalisation (ة/إ/تشكيل variants match),
  persistent index, TF-IDF ranking. CLI: `vazi fts <dir> <table> <column> <query…>`.
- Geospatial radius search with a persistent grid index.
  CLI: `vazi geo near <dir> <table> <column> <lat> <lon> <radius-km>`.
- TTL: register an expiry column; a background sweeper removes expired
  rows (`vazi ttl register|sweep|list`).

## Permissions in SQL

Roles (`admin` / `readwrite` / `readonly`) plus table/column
`GRANT`/`REVOKE`. Granting anything to a user makes them *restricted*
(all access then needs matching grants); a strict default-deny mode is
available. Details and honest limits: [SECURITY_GUIDE.md](SECURITY_GUIDE.md).

## Multi-model: vectors, graph, time-series, documents

### VECTOR type and exact search

`VECTOR(n)` (alias `EMBEDDING(n)`, `n` up to 8192; bare `VECTOR` is
dimension-free) stores finite `f32` components. Literals are text:
`'[1, 0.5, -2]'`, or typed: `VECTOR '[1,0,0]'`. Empty vectors, NaN,
infinities and dimension mismatches are rejected on write and in
functions. Functions: `vector(x)`, `vector_dim(v)`, `vector_norm(v)`,
`vector_normalize(v)`, `cosine_similarity(a,b)`, `cosine_distance(a,b)`,
`l2_distance(a,b)`, `l1_distance(a,b)`, `dot_product(a,b)`,
`negative_inner_product(a,b)`, `vector_add/sub/scale`.

Exact top-k search is a table function returning every table column
plus `distance` and `similarity`, ordered by distance (NULL embeddings
skipped):

```sql
CREATE TABLE docs (id BIGINT PRIMARY KEY, title TEXT, embedding VECTOR(384));
SELECT id, title, distance
FROM vector_search('docs', 'embedding', '[0.1, 0.2, ...]', 10, 'cosine');
-- metric: 'cosine' (default) | 'l2' | 'inner_product'
-- similarity: cosine similarity | 1/(1+l2) | dot product
```

A persisted vector index records the metric/method, dimension and
deterministic k-means centroids, and its engine index entries are
maintained on DML like any index:

```sql
CREATE INDEX docs_emb ON docs USING hnsw (embedding vector_cosine_ops)
  WITH (m = 16, ef_construction = 64);
CREATE INDEX docs_emb2 ON docs USING ivfflat (embedding)
  WITH (lists = 100, metric = 'l2');
```

**Honest limit:** search is always *exact* (full scan, exact
distances). The index definition/centroids persist and the metric is
validated against `vector_search`, but there is no approximate
HNSW/IVF pruning yet — `hnsw`/`ivfflat` name the stored structure,
not an ANN execution path. Results are never approximate.

### Graph traversal over edge tables

```sql
CREATE TABLE edges (src TEXT, dst TEXT);
SELECT node, depth, path, parent
FROM graph_traverse('edges', 'src', 'dst', 'a');            -- BFS, out-edges
SELECT node, depth
FROM graph_traverse('edges', 'src', 'dst', 'a', 3, 'both'); -- max depth, direction
```

Breadth-first, cycle-safe (each node once, shortest depth), node
values keep their stored type (int/text/uuid), `path` is the display
form `a>b>d`. Direction: `'out'` (default), `'in'`, `'both'`.
Row-level security and grants apply to the edge table. One
`graph_traverse`/`vector_search` per query name (joining two calls of
the same function is not supported).

### Time-series bucketing and downsampling

```sql
SELECT time_bucket(INTERVAL '1 hour', ts) AS bucket,
       COUNT(*), AVG(value), first_by(value, ts), last_by(value, ts)
FROM metrics
GROUP BY time_bucket(INTERVAL '1 hour', ts)
ORDER BY bucket;
```

`time_bucket(width, ts[, origin])` (alias `date_bin`): fixed widths
align to the Unix epoch plus the optional origin; month/year widths
align to the calendar; `TIMESTAMPTZ` keeps its offset (fixed widths
bucket the UTC instant, month widths the local wall time).
`first_by(value, key)` / `last_by(value, key)` are aggregates (NULL
keys ignored, ties keep the first row). Gap-filling uses
`time_buckets(start, stop, step)` (timestamp `generate_series`) with a
`LEFT JOIN` — see the tests for the full pattern. Note `GROUP BY`
takes the bucket expression, not the output alias.

### Document operations (JSONB)

Beyond `->` / `->>` extraction: `jsonb_set(doc, path, value[,
create_missing])`, `jsonb_delete(doc, key)`, `jsonb_delete_path(doc,
path)`, `jsonb_contains(doc, sub)`, `jsonb_contained_by(doc, sup)`,
`jsonb_merge(a, b)` (deep merge), `jsonb_keys(doc)`,
`jsonb_array_length(doc)`, `jsonb_typeof(doc)`,
`jsonb_path_exists(doc, '$.a.b')`, `jsonb_build_object(k, v, ...)`,
`to_jsonb(value)` (`json_*` aliases exist). Paths accept `'$.addr.zip'`
or Postgres-style `'{addr,zip}'`. Values passed to `jsonb_set` /
`jsonb_build_object` are SQL values converted to JSON (text becomes a
JSON string); pass `to_jsonb(...)` for nested documents.

## Schemas and search_path

```sql
CREATE SCHEMA app;
CREATE TABLE app.users (...);          -- public.users can coexist
SET search_path = 'app, public';       -- unqualified names prefer app
SHOW search_path;  SHOW SCHEMAS;
ALTER TABLE users SET SCHEMA app;
DROP SCHEMA app CASCADE;               -- RESTRICT is the default
```

Unqualified objects live in `public` and keep their historical stored
names, so existing databases are unchanged. `public.x` is the same
table as `x`. Resolution order for an unqualified name: `search_path`
schemas in order, then any registered schema containing it. Views and
routines can live in schemas (`app.my_view`, `app.my_func(...)`);
qualify table names inside stored views so they do not depend on the
caller's `search_path`. Grants are stored against the resolved
qualified name; renaming/moving a table does not rewrite grants.

## Row-level security

```sql
CREATE POLICY own_notes ON notes
  USING (owner = current_user())
  WITH CHECK (owner = current_user());
ALTER TABLE notes ENABLE ROW LEVEL SECURITY;
SHOW POLICIES ON notes;
```

- Applies to **non-admin identity sessions** only. Admin and
  embedded/no-identity sessions bypass, mirroring grants — there is
  no `FORCE ROW LEVEL SECURITY` (it is rejected explicitly).
- Enabled RLS with no applicable policy = default-deny. Permissive
  policies OR-combine; `AS RESTRICTIVE` is not supported (rejected).
  `FOR SELECT|INSERT|UPDATE|DELETE|ALL` and `TO role,...` are
  supported. `WITH CHECK` defaults to the `USING` expression.
- Enforced on SELECT/UPDATE/DELETE scans (including views —
  invoker-rights — partitions via the parent policy, and the
  graph/vector table functions), INSERT/UPDATE `WITH CHECK`, and
  `ON CONFLICT` (a conflicting row invisible under the UPDATE policy
  errors instead of leaking). `TRUNCATE` on an RLS table is denied
  for non-admin identities. Creating a policy does not enable RLS.
- Policy expressions are per-row only: no subqueries, aggregates,
  windows or volatile functions (rejected at creation).

## SQL functions and procedures

```sql
CREATE FUNCTION taxed(amount BIGINT, rate DOUBLE PRECISION)
RETURNS DOUBLE PRECISION LANGUAGE sql IMMUTABLE
AS $$ amount * rate $$;
SELECT taxed(balance, 0.1) FROM accounts;

CREATE PROCEDURE transfer(from_id BIGINT, to_id BIGINT, amount BIGINT)
LANGUAGE sql AS $$
  UPDATE accounts SET balance = balance - amount WHERE id = from_id;
  UPDATE accounts SET balance = balance + amount WHERE id = to_id
$$;
CALL transfer(1, 2, 30);
```

- Scalar functions only (no `RETURNS TABLE`/`SETOF`/trigger
  functions). Body is one expression or `SELECT <expr>` (no FROM).
  Named arguments and `$1..$n` both work; named arguments shadow
  columns. Overloading is by argument count. `DROP FUNCTION
  name(type, ...)` drops one overload; `SHOW FUNCTIONS` lists
  functions and procedures.
- Volatility is enforced at creation: `IMMUTABLE` bodies may not call
  volatile or session functions (`random()`, `current_user()`),
  `STABLE` may not call volatile functions. Subqueries/aggregates/
  windows are rejected in function bodies. Recursion is capped.
- Procedures (`AS $$...$$` or `BEGIN ... END`) may contain
  INSERT/UPDATE/DELETE/SELECT/CALL only — no DDL, no transaction
  control. `CALL` runs inside the caller's transaction (atomic; a
  failing body rolls back), returns the last SELECT result if any,
  and everything runs with **caller rights**: grants and RLS apply to
  the body statements as the calling user. There is no
  `SECURITY DEFINER`.

## Optimizer statistics and plan cache

`ANALYZE [table]` collects row/null/distinct counts; `SHOW STATS
[table]` displays them (empty until the first `ANALYZE`). Each
session keeps a bounded parsed-statement cache (128 entries, cleared
wholesale at capacity); `SHOW plan_cache` reports entries/hits/misses.
This caches parsing, not execution plans or results.

## Honest limits

- Transactional DDL has no DDL isolation. See FEATURE_STATUS for the
  exact scope.
- `USING`/`NATURAL` joins keep both copies of joined columns;
  `date_trunc` on a DATE returns DATE and `EXTRACT` returns integers
  for integral fields (Postgres returns timestamp/numeric); RANGE
  window offsets compare in floating point. Index column
  `DESC`/`NULLS FIRST|LAST` ordering is rejected, not implemented.
- Partition uniqueness is per-partition; joins against a partitioned
  parent use the materialised union for the FROM table.
- Flashback is bounded by vacuum retention; cursors are snapshots.
- Collated comparison returns the normalised form of the value.
- Vector search is exact, not approximate: vector indexes persist
  their definition/centroids but do not prune the scan (see above).
  RLS does not apply to admin/embedded sessions and has no FORCE
  mode; SQL functions are scalar-only and procedures cannot run DDL.
- PG-wire compatibility is a minimal subset (simple query only) —
  [PG_COMPATIBILITY.md](PG_COMPATIBILITY.md). Vazi SQL is its own
  dialect; do not assume full PostgreSQL compatibility.
