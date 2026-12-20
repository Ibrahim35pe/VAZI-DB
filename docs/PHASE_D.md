# Vazi DB — Phase D: original schema-version-aware features

Phase D adds features that only make sense because VAZI has immutable
schema revisions, stable FieldIds, semantic transforms, multi-version
sessions and a change feed — plus VAZI's own versions of a few things
other databases have. Everything is **additive**: no existing API, format
or behaviour was removed. Two visible behaviour changes, both fixes a
developer would hit:

- Errors for common mistakes now append a bilingual (EN+AR) fix hint.
  The original message and error code are preserved verbatim as a prefix.
- An unknown/ambiguous column in a SELECT now errors at plan time even
  when the table is empty (previously it silently returned zero rows).

## 1. Compatibility report — "what breaks if I ship this schema?"

```bash
vazi compat check <data-dir> <revision> [--lang en|ar]
vazi compat check <data-dir> migration:<id> [--lang en|ar]
```

Rust: `db.compat_check(revision)` / `db.compat_check_migration(id)`.

Analyses a draft/staged/serving revision (or an unstaged migration
manifest) against every serving/active revision and the **live session
leases** pinned to them. Findings are severity-ranked
(info/warning/breaking) with stable codes: retired table/field (and
whether a transform covers it), type change with no transform, lossy /
conditionally-lossless / unsupported transforms, renames (safe — identity
kept), added NOT NULL field with no default (breaks old inserts), field
becoming NOT NULL, live clients in the blast radius, violated
data-quality contracts, stale materialized views. Verdict:
`safe` / `caution` / `breaking`, rendered in plain English or Arabic.
The CLI exits non-zero on `breaking`, so it can gate a deploy.

## 2. Semantic diff in plain language (EN+AR)

```bash
vazi schema diff <data-dir> <from> <to> --explain [--lang ar]
```

Rust: `db.explain_schema_diff(from, to, Lang::Ar)`. Human sentences keyed
by stable identity: a rename is explained as a rename (same FieldId, no
data moves), a type change explains the transform requirement, a retired
field explains who can still read it.

## 3. Schema time-travel

```sql
SELECT price_cents FROM products AS OF REVISION 1 WHERE id = 1;
```

Rust: `db.query_as_of_revision(sql, params, rev)`,
`db.query_as_of_timestamp(sql, params, micros)`,
`session.execute_as_of_revision(...)`.

Any committed revision can be queried, including retired and draft
revisions (this is an inspection tool, not a client connection, so lease
rules do not apply; read-only SELECT only).

**Honest scope:** this travels the *schema* — that revision's names and
types, with current row data projected through registered transforms into
its shape. It is **not** historical row-value time travel (no
`AS OF TIMESTAMP` row history / LSN flashback; MVCC versions are
garbage-collected by VACUUM). Revisions themselves are retained
indefinitely and never pruned, so schema time-travel never expires.
`query_as_of_timestamp` resolves to the newest revision created at or
before the timestamp.

## 4. Deterministic workload replay

```bash
vazi replay <data-dir> <target-revision> <workload-file> [--lang ar]
```

Rust: `db.start_workload_capture()` / `db.stop_workload_capture()` records
SELECTs executed by any session (in-memory, capped at 10,000);
`db.replay_workload(&queries, target)` runs each query on the active
revision and on the target (e.g. a staged draft **before activation**)
over the same current data and reports `unchanged` / `changed` (columns
or rows differ, exact ordered comparison — add ORDER BY for stable
diffs) / `broken` / `baseline error` / `skipped`. Replay is read-only:
non-SELECT statements are skipped, never executed. CLI exits non-zero if
anything breaks.

## 5. Change feed with schema-version translation

```bash
vazi changes <data-dir> --as-revision 1 [--since SEQ] [--table T]
```

Rust: `db.changes_since_as(since, table, limit, target_revision)`.

A subscriber pinned to V1 receives events written on V2 translated into
V1's shape, and vice versa: renames follow stable FieldIds, type changes
run through registered transforms (forward or inverse — e.g. a
`price = 12.75` Money insert arrives as `price_cents = 1275`), fields the
target lacks are dropped, fields the writer lacked appear as
default/NULL, events for tables absent in the target are omitted and
counted, and projection failures are reported as notes with values
passed through unconverted (never silently dropped).

## 6. Branchable databases

```bash
vazi branch create <data-dir> <branch-dir>
vazi branch info|discard <branch-dir>
vazi branch promote <branch-dir> <target-dir>
```

Rust: `db.fork_branch(dest)`, `branch_info`, `discard_branch`,
`promote_branch`.

A branch is a consistent hot snapshot (checkpoint under the engine lock;
writers block briefly) plus sidecar/auth/audit files, in a sibling
directory marked `evora-branch.txt (legacy sidecar name)`. Open it with `VaziDb::open` and
test migrations there — writes/DDL never touch the source. `discard`
refuses any directory without the branch marker, so it cannot delete a
primary database. `promote` is a file-level swap over a **closed**
target; the old target is moved aside to `<target>.pre-promote-<micros>`
and kept, never deleted. Copy uses reflink (copy-on-write) where the
filesystem supports it, plain copy otherwise; hard links are deliberately
not used (in-place page writes would corrupt the source).

## 7. Data-quality contracts

```bash
vazi contract add <dir> email-present users email nonnull 0.9
vazi contract add <dir> score-range users score range 0 100
vazi contract add <dir> seen-fresh users seen_at fresh 3600   # seconds
vazi contract eval <dir> [--lang ar]
```

Rust: `db.add_contract(...)`, `db.evaluate_contracts()`.

Per-field assertions beyond CHECK: non-null ratio, uniqueness ratio,
numeric range, freshness (newest timestamp/micros value younger than a
bound), minimum row count. Evaluated on demand and included in the
compatibility report. **Report-only by design**: violations are surfaced,
never silently enforced on write. Contracts persist in the
`evora-phase-d.txt (legacy sidecar name)` sidecar inside the data directory (older binaries
ignore it; branch forks copy it).

## 8. Self-describing errors (EN+AR hints)

Unknown column → did-you-mean, "renamed to X (same field identity); in
your pinned revision use X, or pin revision N", or "exists in revision N
— pin it or use AS OF REVISION". Unknown table → did-you-mean + which
revision has it. Type mismatch → cast/transform suggestion. Duplicate
key, retired revision → plain fix. Original message/code preserved as a
prefix, so existing error matching keeps working.

## 9. Plain-language EXPLAIN (EN+AR)

```sql
EXPLAIN AR SELECT id, total FROM orders WHERE total > 10 ORDER BY total LIMIT 5;
EXPLAIN EN SELECT ...;
```

```bash
vazi explain <data-dir> --lang ar "SELECT ..."
```

Rust: `db.explain_plain(sql, Lang::Ar)`. Plain sentences are prepended to
the technical plan; `EXPLAIN ANALYZE` still executes and measures.

## 10. Embedded mode

The same engine in-process, no server: `VaziDb::open` + `db.session()`.
See [EMBEDDED.md](EMBEDDED.md) and
`crates/vazi-sql/examples/embedded.rs`
(`cargo run -p vazi-sql --example embedded`).

## 11. From other databases, VAZI's own versions

- **Full-text search** — `vazi fts <dir> <table> <column> <query>`,
  `db.full_text_search(...)`. TF-IDF ranking over an inverted index built
  on demand from current rows (honest scope: not a persisted index; a
  scan + index build per call). Arabic normalisation: diacritics and
  tatweel stripped, إأآ→ا, ة→ه, ى/ئ→ي, ؤ→و, definite article ال folded,
  so `المدرسه` matches `المَدْرَسَةُ` and `مدرسه`.
- **TTL / expiring rows** — `vazi ttl register|sweep|list`,
  `db.register_ttl(...)`, `db.sweep_expired_rows()`. Explicit sweep like
  other databases' TTL jobs; NULL expiry never expires; rows are not
  hidden on read before a sweep runs.
- **Geospatial radius search** — `vazi geo near <dir> <table> <column>
  <lat> <lon> <radius-km>`, `db.geo_near(...)`. Haversine over GEO
  columns, nearest first. Scan-based; no spatial index is claimed.
- **Materialized views** — `vazi mv create|refresh|query|list|drop`,
  `db.create_materialized_view / refresh_materialized_view /
  query_materialized_view`. Snapshots are stored (query never
  recomputes) and stamped with the schema revision they were refreshed
  under, so staleness after a migration is explicit (`is_stale`, and the
  compat report flags views refreshed under another revision). Persisted
  in the Phase D sidecar.

Not implemented in Phase D (honest list): historical row-value time
travel, persisted FTS/spatial indexes, generated columns, partial /
expression indexes, contract enforcement on write, automatic TTL
background sweeper. See `docs/FEATURE_STATUS.md`.
