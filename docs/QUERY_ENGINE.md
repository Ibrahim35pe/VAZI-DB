# Query engine: optimizer, vectorized execution, parallel joins, plan cache

Wave-2 workstream B additions. Everything here is additive: the row
executor remains the fallback for every shape these paths do not
provably cover, and results are identical either way (asserted by
`crates/vazi-sql/tests/query_engine_wave2.rs` against the
serial/row path).

## Cost-based optimizer

Statistics come from `ANALYZE [table]`:

- Persisted in the catalog: exact row count, per-column distinct
  count and null count.
- In-memory only (this process, until the next ANALYZE after a
  restart): per-column numeric min/max and most-common value (MCV)
  with its frequency.

Selectivity estimates: equality uses `1/distinct`, refined by the
MCV frequency when the literal is (or is not) the dominant value;
range predicates interpolate over min/max; `IS NULL` uses the null
fraction. Without ANALYZE statistics the planner keeps the previous
rule-based choice exactly (a usable index is used), so un-analyzed
tables keep their old plans.

Cost model (arbitrary units calibrated to this engine, where a seq
scan clones every visible record and an index scan clones only
matched records but pays tree descent plus row-id sort):

- seq scan: `rows`
- index scan: `2 + log2(rows + 1) + est_matched * 1.2`

An index therefore wins unless the predicate matches almost the
whole table. `EXPLAIN` shows `Estimated rows`, both costs, and
`(index rejected by cost)` when the seq scan won. Stale statistics
(after bulk writes without re-ANALYZE) can only make the choice
suboptimal, never wrong.

Join order: for a two-table INNER JOIN with statistics on both
sides, the smaller estimated input is scanned first
(`Join order (cost-based, smaller input first)` in EXPLAIN). It is
not applied to outer/NATURAL joins or `SELECT *` (column order).
Multi-table join order stays as written; per-join hash build-side
selection (below) still applies.

Range bounds on the same indexed column are combined
(`id > 1000 AND id <= 2000` uses both bounds; pushed predicates
still re-check exactly).

## Vectorized execution

Columnar-chunk execution for single-table scan+filter+aggregate:

- Projections: `count(*|col)`, `sum/avg/min/max(col)`, plus the
  group column for a single-column `GROUP BY`.
- WHERE: conjunctions of `col <cmp> numeric-const`,
  `col IS [NOT] NULL`, boolean literals.
- ORDER BY by literal output position only (shared serial tail
  sorts/limits).

Records are processed in chunks of 1024: predicate columns become
typed arrays, a selection bitmap is computed per chunk, and
accumulators consume selected values in original row order, which
makes float `sum`/`avg` bit-identical to the row path and integer
`sum` reproduce its prefix-overflow error. Any other shape — or a
non-numeric value found mid-scan — falls back to the row executor.

Controls: `SET vectorized_execution = on|off` (default on),
`SET vectorized_min_rows = N` (default 512). EXPLAIN shows
`Vectorized Aggregate (...)`; EXPLAIN ANALYZE reports chunks and
scanned/selected rows.

## Parallel hash join

For INNER/LEFT hash joins with pure key/ON expressions (no
subqueries, volatile or user functions) at or above
`parallel_min_rows`, the build side is partitioned across workers
(partial hash tables merged in chunk order) and the probe side is
partitioned into contiguous chunks whose outputs are concatenated
in chunk order: output order and first-error semantics are
identical to the serial hash join.

Build-side selection: for an INNER JOIN whose left input is at
least 64 rows and the right input is at least 4x larger (plain
column keys only), the smaller left input is hashed and the right
probed; output rows are tagged with (left, right) indices and
sorted back into serial order. EXPLAIN ANALYZE join lines report
`build=left|right`, probe/build row counts and worker count.

## Plan cache

Per-session parsed+bound plan cache (capacity 128, wholesale clear
at capacity). Each entry records the SQL text, parsed statements,
the tables resolved at fill time, and the binding context:
catalog version + pinned schema revision + temp-table fingerprint.
Every catalog mutation (DDL, ANALYZE, migration activation, branch
merge, DDL-transaction rollback) bumps the catalog version, so the
next execution of cached SQL after DDL detects the stale entry,
counts an invalidation, and re-parses/re-binds instead of running
the old plan. `SHOW plan_cache` reports
`entries/hits/misses/invalidations/capacity/catalog_version`.

## Benchmarks

`cargo run --release -p vazi-sql --example query_bench [rows]`
measures the embedded engine (point read, filtered/GROUP BY
aggregate, join+GROUP BY, range scan, insert batch) on the same
20k-row dataset shape as `benchmarks/compare_sqlite.py`, which
remains the matched SQLite comparison (see
`benchmarks/COMPARE_RESULTS.md`, including the embedded-vs-server
asymmetry note).
