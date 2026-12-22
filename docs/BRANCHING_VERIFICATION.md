# Branching + verification, and the advisor apply-and-verify loop

This document describes how a change is proven on an independent
branch before it is adopted, and how an advisor suggestion is proven
before anyone applies it.

## The pieces

| Piece | Where | What it does |
|---|---|---|
| `fork_branch` / `promote_branch` / `discard_branch` | `vazi-sql` | Independent copy-on-write branch of the whole database (hot snapshot + sidecars, `evora-branch.txt` marker). Writes on the branch never touch main. Promotion swaps the branch over a **closed** target and keeps the old target as `<target>.pre-promote-<micros>` — it is never deleted. Discard refuses any directory without the branch marker. |
| Verified Evolution Gate | `vazi-evolution::gate` + coordinator | Proves a schema change (manifest or DDL) on a branch: replays recorded workload queries before/after, compares results, runs integrity checks, measures perf/size impact, writes JSON+text evidence. Activation requires passing evidence **and** explicit approval; approval is bound to the change hash + baseline revision. Fail-closed. |
| `branch_diff(main, branch)` | `vazi-evolution::verify` | Concrete main-vs-branch report: tables/indexes added or removed, per-table column additions/removals/type changes, per-table row counts, integrity totals on both sides. EN+AR render. Works for multi-model tables (JSON/VECTOR/GEO columns are ordinary columns). |
| Advisor | `vazi-evolution::advisor` | Deterministic, advisory-only recommendations from recorded SQL: indexes (equality/range/order predicates), shard keys (frequent equality filters), tiers (access stats). EN+AR reasons. Never applies anything by itself. |
| `verify_index_recommendation` | `vazi-evolution::verify` | Apply-and-verify loop: proves one index suggestion on a shadow branch before any apply (below). |

## End-to-end branch trial

`crates/vazi-evolution/tests/branching_verification.rs`:

1. **Fork** a multi-model database (relational + JSONB + VECTOR + GEO
   + graph edge table). Fresh branch diff is empty; integrity clean.
2. **Trial on the branch only**: schema change (`ADD COLUMN tier`,
   backfill, new table) and a **query change** (new formulation using
   `tier = 'gold'`), checked to return exactly the old formulation's
   answer from main. Main cannot see the branch column.
3. **Verify**: `branch_diff` reports exactly the trial (added table,
   added column, row counts 3 → 3); integrity violations 0; the
   recorded workload — including JSON extraction, `graph_traverse`
   and `geo_within_km` queries — replays byte-identically on main
   and branch.
4. **Adopt only on pass**: close main, `promote_branch`. The old main
   is kept as a pre-promote backup. Multi-model data survives.

Negative paths, also tested:

- **Gate**: dropping a column the recorded workload uses is proven on
  a branch, **blocked**, and approval/activation are refused. Main's
  schema revision, rows and queries are untouched.
- **Manual trial that loses rows**: `branch_diff` shows rows 3 → 2 and
  replay comparison differs, so the branch is discarded; main is
  unchanged.

## Advisor: learn, recommend, verify, then (explicitly) apply

The advisor learns from recorded usage — it is not a fixed rule:

- No recorded workload → no recommendations.
- Feeding `WHERE customer_id = …` queries produces
  `CREATE INDEX idx_orders_customer_id ON orders (customer_id)`
  (score 48 from 12 queries) plus a `customer_id` shard-key
  recommendation. Feeding `WHERE status = 'paid'` instead produces a
  `status` recommendation.
- Once the index exists, the same workload no longer recommends it
  (existing-index suppression closes the loop).

`verify_index_recommendation(db, rec, workload, options)` then proves
the suggestion instead of trusting the score:

1. Replay the recorded workload on main: exact result fingerprint,
   total rows examined (from the engine's own `EXPLAIN ANALYZE`
   scan stats), median wall time over repeated runs.
2. Fork a shadow branch, create the suggested index **only there**,
   replay the same workload the same way. Discard the branch.
3. **Accept** only if results are identical **and** the work
   measurably drops (fewer rows examined; or, if examined is equal,
   median time at least halved from a ≥200µs baseline — timing alone
   is noisy, so it is the secondary signal).
4. **Recommend-only by default**: nothing is applied unless the caller
   passes `apply_if_verified: true`, and even then only on
   acceptance. A rejected suggestion is never applied.

Measured on this VM (2,000 orders, 200 customers, 12 recorded
`customer_id` equality queries, debug build):

```
advisor verify CREATE INDEX idx_orders_customer_id ON orders (customer_id):
  ACCEPTED (applied=false) examined 24000 -> 120,
  median 5551us -> 83us, results identical=true
```

And the rejection path is tested: a suggestion the workload cannot
use (index on `total`, never filtered on) is **rejected** with
examined unchanged, and is not applied even when apply was requested.

Note: `vazi-sql`'s adaptive indexing (`SET adaptive_indexing = on`)
is a separate, opt-in auto-creation path inside the engine. This loop
is the offline proof path for advisor recommendations; the two do not
share state.

## How it behaves

- `branch_diff` compares schema, indexes and **row counts**.
  Content equality is proven by workload replay through the gate, or
  by manual comparison.
- Promotion is a file-level swap over a closed target (no open
  `VaziDb`/server): a branch is adopted whole or discarded, and the
  old target is kept as a pre-promote backup. Schema-only
  branching/merging (`create_schema_branch`/`merge_schema_branch`)
  handles metadata separately.
- Forking takes a consistent hot snapshot; writers pause briefly
  during the checkpoint. Reflink copy-on-write is used where the
  filesystem supports it, plain copy otherwise.
- Advisor verification replays the recorded read workload
  (`SELECT`/`WITH`) and reports examined rows and read latency;
  weigh index maintenance cost on write-heavy tables alongside the
  report.
- The primary acceptance criterion is rows examined, which is
  deterministic; timing medians from repeated runs are the secondary
  signal.
- The advisor's SQL analysis is a lexical, identifier-boundary-aware
  predicate scan, and every suggestion is verified on a shadow
  branch before it can be applied.
