# Branching + verification, and the advisor apply-and-verify loop

Wave-2 workstream F. This document describes how a change is proven on
an independent branch before it is adopted, and how an advisor
suggestion is proven before anyone applies it. Everything here is
implemented and tested; honest limits are at the end.

## The pieces (existing + new)

| Piece | Where | What it does |
|---|---|---|
| `fork_branch` / `promote_branch` / `discard_branch` | `vazi-sql` phase_d | Independent copy-on-write branch of the whole database (hot snapshot + sidecars, `evora-branch.txt` marker). Writes on the branch never touch main. Promotion swaps the branch over a **closed** target and keeps the old target as `<target>.pre-promote-<micros>` — it is never deleted. Discard refuses any directory without the branch marker. |
| Verified Evolution Gate | `vazi-evolution::gate` + coordinator | Proves a schema change (manifest or DDL) on a branch: replays recorded workload queries before/after, compares results, runs integrity checks, measures perf/size impact, writes JSON+text evidence. Activation requires passing evidence **and** explicit approval; approval is bound to the change hash + baseline revision. Fail-closed. |
| `branch_diff(main, branch)` | `vazi-evolution::verify` (**new**) | Concrete main-vs-branch report: tables/indexes added or removed, per-table column additions/removals/type changes, per-table row counts, integrity totals on both sides. EN+AR render. Works for multi-model tables (JSON/VECTOR/GEO columns are ordinary columns). |
| Advisor | `vazi-evolution::advisor` | Deterministic, advisory-only recommendations from recorded SQL: indexes (equality/range/order predicates), shard keys (frequent equality filters), tiers (access stats). EN+AR reasons. Never applies anything by itself. |
| `verify_index_recommendation` | `vazi-evolution::verify` (**new**) | Apply-and-verify loop: proves one index suggestion on a shadow branch before any apply (below). |

## End-to-end branch trial (proven in tests)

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

Note: `vazi-sql`'s adaptive indexing (`SET adaptive_indexing = on`,
wave-2 workstream B) is a separate, opt-in auto-creation path inside
the engine. This loop is the offline proof path for advisor
recommendations; the two do not share state.

## Honest limits

- `branch_diff` compares schema, indexes and **row counts**, not row
  contents. Content equality is proven by workload replay (gate, or
  manual comparison as in the tests), not by the diff alone.
- Promotion is a file-level swap: the target must be closed (no open
  `VaziDb`/server). It is not an online merge of two diverged
  branches, and there is no three-way merge — a branch is adopted
  whole or discarded. Schema-only branching/merging exists separately
  (`create_schema_branch`/`merge_schema_branch`) for metadata.
- Forking is a consistent hot snapshot; writers block briefly during
  the checkpoint. Reflink copy-on-write is used where the filesystem
  supports it, plain copy otherwise.
- Advisor verification replays read queries only (`SELECT`/`WITH`);
  write-workload benefit (index maintenance cost on INSERT/UPDATE) is
  not measured, so a write-heavy table can still make an accepted
  index a net loss. The report says what was measured — examined rows
  and read latency — nothing more.
- Timing medians are from repeated runs on the same machine and are
  a secondary signal; the primary acceptance criterion is rows
  examined, which is deterministic.
- The advisor's SQL analysis is lexical (identifier-boundary-aware
  predicate scan), not a full parse: exotic SQL can be missed or
  mis-credited. That is exactly why suggestions are verified on a
  shadow branch before applying.
