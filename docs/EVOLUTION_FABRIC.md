# Vazi DB — Evolution Fabric / نسيج التطوّر

Implementation of Ibrahim's four-component specification
([EVOLUTION_FABRIC_SPEC.md](EVOLUTION_FABRIC_SPEC.md)). New crate:
`crates/vazi-evolution`. Additions only — existing revision
pinning/leases, CoW branches, workload replay, compatibility report,
lineage and REST API are reused, not replaced. Nothing here is
mock/fake; every claim below is covered by
`crates/vazi-evolution/tests/evolution.rs` unless labelled a limit.

تنفيذ مواصفة إبراهيم للمكوّنات الأربعة
([EVOLUTION_FABRIC_SPEC.md](EVOLUTION_FABRIC_SPEC.md)). حزمة جديدة:
`crates/vazi-evolution`. إضافات فقط — يُعاد استخدام تثبيت
النسخ/العقود، الفروع، إعادة تشغيل عبء العمل، تقرير التوافق، تتبّع
الأصل وواجهة REST. لا شيء وهمي؛ كل ادّعاء مغطّى باختبارات ما لم
يُسمَّ حدًّا صريحًا.

State persists in `<db-dir>/evora-evolution.txt (legacy sidecar name)` (registered clients,
gate evidence summaries, approvals, operation log, twin summaries);
gate evidence reports are files under
`<db-dir>/vazi-evolution-evidence/<id>.{json,txt}`. The evolution
lock is `<db-dir>/vazi-evolution.lock` (atomic create-new).

## 1. Schema Compatibility Fabric / نسيج توافق المخطط

- **Client Schema Identity**: register a client generation pinned to a
  revision, with its queries and/or contracts (`table.column`,
  `table:*`). Sessions open through the existing Phase-6 pinning +
  lease runtime, so values project through registered transforms both
  ways (e.g. v1 `price_cents` ↔ v2 `price MONEY` ↔ v3 `price+status`
  read/write the same rows — tested concurrently).
- **Schema Dependency Graph**: edges client → table.column with stable
  TableId/FieldId/CanonicalPropertyId, derived from registered
  queries/contracts against the pinned revision snapshot. No declared
  surface = conservatively depends on everything. `SELECT *` depends
  on all active columns of the named tables.
- **Compatibility Mapper**: executes a registered client's SQL pinned;
  if that revision retired, translates table/column identifiers to the
  active revision by stable identity and executes against current
  storage (rename-safe), failing clearly if a depended-on field is
  gone. `map_field` exposes the same mapping.
- **Schema Retirement Guard**: `retire-column` / `retire-revision`
  are blocked (dependents named, EN+AR) while a registered consumer
  depends on the column (by FieldId, so old names count) or is pinned
  to the revision; allowed after deregistration. Revision retirement
  additionally respects live session leases (existing check).
- **Compatibility Validator**: pre-activation check of a target
  revision across all registered consumers — pinned revision must keep
  serving, or every dependency must survive in the target / be covered
  by an active transform; registered SELECTs must execute as-of the
  pinned revision; the existing `compat_check` verdict is folded in.

```bash
vazi evolution fabric register <dir> app-v1 app 1.0 1 \
  --query "SELECT price_cents FROM products" --contract products.id
vazi evolution fabric list <dir>
vazi evolution fabric graph <dir> [--json]
vazi evolution fabric validate <dir> 3 [--retiring 1]
vazi evolution fabric retire-column <dir> products price_cents   # blocked while app-v1 registered
vazi evolution fabric deregister <dir> app-v1
vazi evolution fabric exec <dir> app-v1 "SELECT price_cents FROM products"
```

Limits: dependency derivation is identifier-based outside string
literals (a query naming no known table contributes no edges; the
validator executes registered SELECTs and reports real errors);
mapper translation rewrites qualified names and column names unique
across the pinned revision — ambiguous unqualified names are left for
the engine to reject; registration is an operator declaration, VAZI
cannot discover unregistered clients (live leases still show in
`sessions list` / coordinator status).

## 2. Verified Evolution Gate / بوابة التطوّر المُتحقَّق منها

Prove a dangerous structural change (migration manifest **or** raw DDL
statements) on an isolated CoW branch forked from the real database:

1. recorded workload runs on the source (before) — explicit workload,
   or every registered client's queries pinned to its revision;
2. the change applies on the branch only (manifest
   create→validate→stage→activate, or the DDL);
3. the workload replays on the branch (pinned if still serving,
   mapper-translated if retired) and before/after rows+shape compare
   exactly (pure column-label renames via translation are noted, not
   "changed");
4. integrity on the branch: FK, NOT NULL, PK/UNIQUE duplicates, CHECK
   (un-re-evaluable CHECKs are reported unverifiable, never silently
   passed);
5. Compatibility Validator across registered consumers on the branch;
6. perf/resource impact: workload wall time before/after (best of 3
   rounds), directory bytes, row counts.

Evidence (JSON + human, Arabic + English summary) is written to
`vazi-evolution-evidence/`. **Fail-closed**: applying requires a
passing evidence, a recorded approval, an exact change-hash match
(change + workload + thresholds), and the baseline revision still
active. Approvals are single-use; re-evaluating invalidates earlier
approvals for that evidence id.

Thresholds (defaults): `max_broken_queries=0`,
`max_changed_queries=0`, `max_new_integrity_violations=0`,
`max_perf_regression_ratio=3.0`, `max_size_growth_ratio=4.0`,
`require_validator_ok=true`.

```bash
vazi evolution gate evaluate <dir> drop-email --sql "ALTER TABLE accounts DROP COLUMN email"
# -> BLOCKED with evidence, exit non-zero, real DB untouched
vazi evolution gate evaluate <dir> add-tier --sql "ALTER TABLE accounts ADD COLUMN tier TEXT DEFAULT 'basic'"
vazi evolution gate approve  <dir> add-tier ibrahim
vazi evolution gate apply    <dir> add-tier --sql "ALTER TABLE accounts ADD COLUMN tier TEXT DEFAULT 'basic'"
# manifest form: --manifest migration.yaml ; workload file: --workload queries.txt
# workload lines: plain SQL (active revision) or "@<revision> <sql>" (pinned)
```

`apply` must repeat the exact change/workload/thresholds that were
evaluated (hash check) — by design.

Limits: the branch is a point-in-time fork (concurrent writes after
the fork are not in the proof; the baseline-revision check catches
schema drift, not data drift); replay is read-only SELECT (other
statements are skipped and counted); perf ratio is enforced only when
the baseline workload round takes ≥1ms (below that the report says
`perf_enforced: false`); multi-statement DDL applies sequentially, not
atomically across statements (each statement is its own DDL revision,
as in the engine today).

## 3. Privacy-Preserving Data Twin / توأم البيانات الحافظ للخصوصية

```bash
vazi evolution twin <dir> <dest-dir> [--seed 42] [--epsilon 4.0] [--scale 1.0]
```

Components: Statistical Distribution Learner (per-column null/distinct
ratios, numeric mean/std/bounds/outlier fraction, text-length shape,
categorical proportions, bool ratio, temporal shape, numeric Pearson
correlations) → Privacy Budget Manager (epsilon allocated across
statistic groups, Laplace noise calibrated by sensitivity on the
learned aggregates, overspend refused) → Relational Dependency
Preserver (FK parent-popularity/degree distribution) → Schema-Aware
Generator (same schema incl. PK/UNIQUE/NOT NULL/FK/CHECK + simple
indexes; synthetic PKs; correlated numerics via Gaussian copula;
categorical frequency structure with synthetic labels incl. rare
categories; length-shaped synthetic text; synthetic email/phone/uuid/
json/binary; exact-count null/category assignment) → Synthetic Data
Validator (FK/constraint integrity on the real twin) → Data Similarity
Analyzer (per-column divergence, utility score, correlation
divergence, avg record bytes, leakage scan). Report JSON+text lands in
`<dest>/vazi-twin-report.{json,txt}` and a summary is recorded in the
source evolution state.

**Honest privacy label — read this.** This is DP-*style* noise
accounting, **not a formal differential-privacy guarantee**: row
counts, schema, FK degree shape, noisy bounds and length ranges are
released; clipping ranges are data-dependent; epsilon is allocated per
statistic group (shared per table) with no end-to-end composition
proof. What *is* guaranteed by construction and verified in every
report: original personal values (text/email/phone/uuid/json) are
never copied — synthetic values are generated and the report's
`personal_values_copied` / `exact_rows_copied` scan must be 0. Do not
treat the twin as a formal anonymization proof for regulated data.
Smaller `--epsilon` = more noise = lower utility (visible in the
similarity report).

Other limits: numeric generation is Gaussian around noised mean/std
(skew/multimodality approximated — divergence is reported, not
hidden); a TEXT column named `*email*`/`*phone*` gets synthetic values
of that shape (name heuristic); CHECK-rejecting rows are clamped and
retried, counted as `insert_adjustments` (rows that still fail are
skipped and counted); expression/partial/INCLUDE indexes are skipped
and listed; identity-ALWAYS columns are engine-generated in the twin;
geo points are generated around a neutral point (per-axis source
means are not profiled); FK cycles are deferred and fixed by UPDATE
after generation.

Acceptance (tested): FK violations 0, row counts preserved at scale
1.0, numeric means within 20% (or 0.35 source-std) and stds within
40% of source, correlation divergence < 0.35, ≥95% of child rows join
to a parent (the rest is epsilon noise on the FK null ratio),
`personal_values_copied = 0`, privacy report produced with spent ≤
budget.

## 4. Evolution Coordinator / منسّق التطوّر

Coordinates Fabric + Gate + Twin: every mutating operation holds the
evolution lock for its whole duration (concurrent attempts — threads
or processes — are rejected clearly naming the holder, or wait via the
API's `submit_gate_wait`), operations are appended to a persisted
monotonically-sequenced log, approvals are tracked (evidence id +
change hash + baseline revision, single-use), and **activation through
the coordinator requires gate evidence + approval** — there is no
coordinator path that applies a structural change without the gate.
Status aggregates all components + lock holder + live sessions.

```bash
vazi evolution status <dir> [--json]
```

Limits: a crashed lock holder leaves a stale lock file — it is never
stolen silently; status names the holder and an operator removes
`<dir>/vazi-evolution.lock` after confirming nothing is running.
Ordinary transactions are governed by engine MVCC/DDL serialization;
the evolution lock serializes evolution operations against each other
and retirement paths additionally respect registered consumers and
live leases.

## REST API (admin only)

| Route | Purpose |
|---|---|
| `GET /v1/evolution/status` | Coordinator status JSON |
| `GET /v1/evolution/clients` | Registered Fabric clients |
| `POST /v1/evolution/clients` | Register `{id,name,version,revision,queries[],contracts[]}` |
| `DELETE /v1/evolution/clients/{id}` | Deregister |
| `GET /v1/evolution/graph` | Dependency graph edges |
| `POST /v1/evolution/validate` | `{target_revision, retiring[]}` validator report |
| `POST /v1/evolution/gate/evaluate` | `{id,description,manifest\|sql[],workload[],thresholds{}}` evidence |
| `POST /v1/evolution/gate/approve` | `{evidence_id, approver}` |
| `POST /v1/evolution/gate/apply` | Same body as evaluate; requires evidence + approval |
| `POST /v1/evolution/twin` | `{dest,seed,epsilon,scale}` twin report |

Documented in `docs/openapi.yaml` (the route/spec exact-match test
covers these). Workload entries are SQL strings or
`{sql, revision, client_id}` objects; empty workload = registered
client queries.

## Self-evolving expansion (wave 2)

Built on the four components above (`vazi_evolution::self_evolving`,
CLI in `crates/vazi-cli/src/evolution_self.rs`):

- **Impact analysis** — `vazi evolution impact <dir> --sql "<ALTER TABLE …>" [--workload <file>] [--json]`:
  affected registered clients/contracts, queries, views, triggers,
  indexes, FKs/CHECKs, generated columns, policies, functions and
  procedures, with a safe/conditional/breaking classification (EN/AR).
  CHECK/UNIQUE/FK/NOT NULL proposals are pre-validated against
  existing data and violating rows are counted. Identifier-based
  derivation: unregistered consumers are invisible, so a destructive
  change with no registered dependents is *conditional*, never *safe*.
- **Migration planning** — `vazi evolution plan <dir> <from> <to> [--dry-run] [--json]`:
  ordered expand → backfill → contract → verify steps from the
  revision diff, each with a validation query. `--dry-run` executes
  the plan on a CoW shadow branch (steps already satisfied are
  validated and skipped) and compares the resulting shape with the
  target revision.
- **Shadow migration** — `vazi evolution shadow <dir> <id> --sql "<ddl>" [--workload <file>]`:
  impact analysis + Gate branch proof (workload replay, result/perf
  comparison, integrity, validator). The real database is untouched;
  activation still requires approval through the Coordinator/Gate.
- **Auto-rollback** — `vazi evolution activate-rollback <dir> <id> --sql "<ddl>" [--assert "<select>"]...`:
  snapshot (CoW fork) → Coordinator activation → post-activation
  verification (integrity delta, workload replay vs pre-activation
  results, compatibility validator, assertions). On failure it
  automatically rolls back to the snapshot: identity-preserving
  inverse DDL (dropped columns are restored via the migration
  `expose_field` operation, keeping FieldId and data), added objects
  dropped, removed objects recreated, data reconciled row-by-row,
  and the rollback itself verified. Writes landing between activation
  and a failed verification are reverted too; a dropped *table* is
  recreated with new identities (noted in the report), and the
  snapshot is kept whenever rollback does not fully verify.
- **Workload-aware recommendations** — `vazi evolution recommend <dir> --workload <file> [--json]`:
  index / denormalize / materialize / partition / type-change /
  extract-JSON-key / projection suggestions from recorded workload,
  validated against the live catalog. Recommend-only; applying any
  suggestion goes through impact + shadow/Gate like any other change.

Soak/fault coverage for this wave: `benchmarks/soak.py` (120 s
default, `--duration` for CI; RSS/dir sampling; SIGKILL/restart
cycles) and `benchmarks/fault_injection.py` (SIGKILL during
checkpoint/vacuum/migration, RLIMIT_FSIZE disk-full, clock-skew TTL),
with measured results in `benchmarks/SOAK_RESULTS.md` /
`benchmarks/FAULT_RESULTS.md`.
