# Parallel Query Execution

Status: **implemented and tested** (`crates/vazi-sql/src/parallel.rs`,
plus parallel record cloning in `vazi-txn`'s scan). Results are
byte-identical to serial execution for every query the parallel
path accepts — same rows, same order, same value representations,
same first error.

## When it runs

A SELECT runs in parallel when **all** of these hold:

- single table (no joins), no CTEs/UNION at that level;
- every expression (WHERE, GROUP BY, HAVING, projections, ORDER BY)
  is *pure*: no subqueries, no window functions, no volatile or
  session functions (`now()`, `current_timestamp`,
  `gen_random_uuid()`, `uuid()`, `random()`, `nextval()` /
  `currval()` / `setval()`, advisory locks);
- more than one worker is configured;
- the scanned row count reaches `parallel_min_rows`
  (default **8192**). Smaller queries always stay serial, so OLTP
  point queries never pay thread-spawn costs.

Everything else — joins, windows, subqueries, volatile functions —
runs on the existing serial executor, unchanged. Materialised
sources (CTE/view/partition/flashback scans) and index scans can
also feed the parallel path; the parallel stage operates on the
scanned rows either way.

Large scans additionally parallelise, under the same threshold and
purity rules: MVCC record cloning in the sequential scan
(`MvccEngine::scan_with_workers`), pushed-predicate filtering, and
pinned-revision (compat) projection. Those apply to UPDATE/DELETE
scans too.

## How it works

1. Scanned rows are split into contiguous chunks (up to 4 per
   worker for load balance).
2. Each worker materialises its rows, applies WHERE, then either
   - *ungrouped*: projects rows and computes ORDER BY keys, or
   - *grouped*: builds partial groups (first-appearance order
     within the chunk) with partial aggregate states.
3. Chunk outputs merge **strictly in chunk order**: group order is
   first appearance in scanned row order, group rows keep original
   order, and the shared serial tail (stable ORDER BY, DISTINCT,
   OFFSET, LIMIT) sees exactly the serial input order.
4. HAVING and projection run over merged groups, parallelised
   across groups balanced by group size when there is enough work.

### Partial aggregates and exactness

Partial states are finalised only when provably identical to the
serial computation:

- `count(*)` / `count(expr)`: exact integer counts.
- `min` / `max`: partial bests merged in chunk order with strict
  comparison, preserving the serial first-occurrence tie behaviour
  (including representation, e.g. `Int32` vs `Int64`).
- `sum` / `avg` over **integer** values: exact `i128` accumulation
  with prefix extremes tracked across chunk merges. `sum`
  reproduces serial overflow exactly (any prefix sum of length ≥ 2
  outside `i64` errors, even if the total comes back in range) and
  preserves single-value representation (`sum` of one `UInt64` is
  that `UInt64`). `avg` finalises from the exact total only when
  every value and prefix sum is below 2^53, where serial `f64`
  accumulation is exact.
- `sum` / `avg` over floats, decimals, money, intervals or any
  other type: the group becomes a **fallback group** and its
  aggregates are evaluated serially over the merged group rows in
  original order, so floating-point association order never
  changes. `EXPLAIN ANALYZE` reports `fallback_groups=`.

Error precedence mirrors the serial staged executor: WHERE errors
beat GROUP BY errors, which beat aggregate-argument errors;
aggregate errors are deferred until HAVING / projection / ORDER BY
actually evaluates that aggregate for that group — a group filtered
out by HAVING, or an aggregate in an untaken CASE branch, does not
error, exactly as serial. Statement timeout and cancellation are
propagated to worker threads.

## Configuration

Highest precedence first:

| Setting | Effect |
|---|---|
| `SET parallel_workers = N` (alias `max_parallel_workers_per_gather`) | worker threads for this session; `0` or `1` = serial |
| `SET parallel_min_rows = N` | scanned-row threshold for this session |
| `VAZI_PARALLEL_WORKERS` / `VAZI_PARALLEL_MIN_ROWS` env | process defaults |
| defaults | workers = available parallelism capped at 8; min_rows = 8192 |

Workers are capped at 64. `SHOW parallel_workers` /
`SHOW parallel_min_rows` report the effective session values.
Embedded API: `Session::set_parallel_workers`,
`Session::set_parallel_min_rows`, `Session::parallel_config`.

## EXPLAIN

```sql
EXPLAIN SELECT grp, sum(val) FROM t GROUP BY grp;
-- Partial GroupAggregate by grp (per-worker) -> Finalize GroupAggregate
-- Gather Merge (deterministic chunk order, workers=4)
-- Parallel Seq Scan on t as t (workers=4, parallel_min_rows=8192; serial below threshold)

EXPLAIN ANALYZE SELECT grp, sum(val) FROM t GROUP BY grp;
-- ... plan lines, scan stats, then:
--   -> Parallel execution: workers=4 chunks=16 scanned_rows=200000 partial_aggregate=true fallback_groups=0
```

Without ANALYZE statistics the plan is conditional (the decision
uses the actual scanned row count) and says so. With statistics
proving the table is below threshold, EXPLAIN shows the serial
plan. `EXPLAIN ANALYZE` on an eligible-but-serial query reports
why (`scanned_rows=… < parallel_min_rows=…` or
`parallel_workers=…`).

## Benchmark

Measured on this VM: 4 CPUs (`available_parallelism=4`, shared
host, load average ~5 at start — other work was running, so treat
these as indicative, not lab numbers), release build, 200,000 rows
(`id, grp[100 groups], val, f DOUBLE, name`), median of 7
interleaved rounds per configuration, correctness asserted
(parallel rows == serial rows) before timing. Reproduce:

```bash
cargo run --release -p vazi-sql --example parallel_bench 200000
# VAZI_BENCH_DIR=/tmp/bench reuses the seeded database
```

| Query | Serial | 2 workers | 4 workers |
|---|---|---|---|
| `grp, count(*), sum(val), avg(val) GROUP BY grp` (100 groups) | 769.88 ms | 538.69 ms (1.43×) | 473.08 ms (1.63×) |
| `count/sum/avg/min/max(val) WHERE val > 0` (single aggregate) | 700.45 ms | 368.56 ms (1.90×) | 296.18 ms (2.36×) |
| `id, val*2 WHERE val > 900 ORDER BY val DESC LIMIT 100` | 586.33 ms | 293.46 ms (2.00×) | 210.76 ms (2.78×) |
| `grp, sum(f), avg(f) GROUP BY grp` (float fallback groups) | 375.99 ms | 332.82 ms (1.13×) | 317.72 ms (1.18×) |
| `count(*) WHERE name LIKE 'name-99%' AND val > 0` | 494.32 ms | 297.39 ms (1.66×) | 291.56 ms (1.70×) |

Honest reading: speedups are bounded by the parts that remain
serial — the MVCC scan still collects visible versions under the
engine lock (cloning is parallel, version selection is not),
ORDER BY/DISTINCT/LIMIT run serially on merged output, and a
single huge fallback group (e.g. one-group float `sum`) evaluates
its aggregate serially. Measured speedups here were 1.13–2.78× at 4 workers; the float
fallback query gains least because its aggregates evaluate
serially per group (parallelism only covers scan/filter/grouping
and per-group projection). Expect no benefit (by design) below
the row threshold.

## Limits

- No parallel joins, window functions, subqueries, or UNION/CTE
  levels (each level is considered independently; a CTE body that
  is itself eligible can run parallel when materialised).
- No parallel sort: ORDER BY is the serial stable sort over merged
  rows. `LIMIT` without ORDER BY still scans everything (same as
  serial).
- Memory: like the serial executor, scanned rows are fully
  materialised; grouped execution additionally retains group rows
  (needed for fallback aggregates), so peak memory is comparable to
  serial grouping, not lower.
- Workers are spawned per query (scoped threads), not a persistent
  pool; the row threshold exists partly to amortise that.
- Concurrent parallel queries multiply thread counts; there is no
  global admission control yet. Cap `parallel_workers` per session
  if many sessions run analytics at once.

## Tests

```bash
cargo test -p vazi-sql --test parallel_query
```

Serial-vs-parallel byte-identical comparisons (Debug form of every
row) across aggregates, GROUP BY/HAVING, filters, DISTINCT, sort +
limit/offset, empty and tiny tables, skewed groups (one huge group
+ long tail), float/decimal aggregates, error semantics (aggregate
argument errors, HAVING-filtered groups, untaken CASE branches),
`sum` overflow, EXPLAIN/EXPLAIN ANALYZE output, threshold
behaviour, and ineligible-query fallbacks (join/window/subquery).
