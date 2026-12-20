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
- PG-wire compatibility is a minimal subset (simple query only) —
  [PG_COMPATIBILITY.md](PG_COMPATIBILITY.md). Vazi SQL is its own
  dialect; do not assume full PostgreSQL compatibility.
