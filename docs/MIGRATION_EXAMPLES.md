# Vazi DB — Migration examples

Manifests are YAML-subset or JSON. Lifecycle via CLI
(`vazi migration create|validate|plan|stage|activate|status|drain|retire|rollback <data-dir> [id]`),
REST (`POST /v1/migrations[/validate|plan|stage|activate|drain|retire|rollback]`, admin),
or Studio's migration center.

## 1. Type change with exact transform (§27: cents → Money)

```yaml
id: products-price-money
description: price_cents BIGINT to price Money USD
from_revision: 1
to_revision: 2
operations:
  - type: type-change
    table: products
    field: price_cents
    new_name: price
    new_type: Money<USD>
    transformation:
      forward: "decimal(price_cents) / 100"
      inverse: "to_int_exact(price * 100)"
verification:
  require_lossless: true
compatibility:
  old_reads: true
  old_writes: true
  new_reads: true
  new_writes: true
rollback:
  policy: verified_inverse_only
```

After activate, rev1 clients read/write `price_cents` (1050) and rev2
clients read/write `price` (10.50 USD), cross-version both ways.
Retire is blocked while a rev1 session lease is active.

## 2. Rename (metadata-only, same FieldId)

```yaml
id: rename-user-name
from_revision: 1
to_revision: 2
operations:
  - type: rename
    table: users
    field: name
    new_name: full_name
compatibility:
  old_reads: true
  old_writes: true
  new_reads: true
  new_writes: true
rollback:
  policy: verified_inverse_only
```

## 3. Add column with default (old clients unaffected)

```yaml
id: add-users-status
from_revision: 1
to_revision: 2
operations:
  - type: add
    table: users
    field: status
    new_type: TEXT
    default: "active"
compatibility:
  old_reads: true
  old_writes: true
  new_reads: true
  new_writes: true
rollback:
  policy: verified_inverse_only
```

> **Default quoting trap:** the manifest `default` is a plain YAML
> value, not a SQL literal. `default: "active"` stores `active`;
> `default: "'active'"` stores the apostrophes as part of the value.
>
> **Revision numbers:** `from_revision` is the current head;
> `to_revision` must be the next free revision number
> (`max(existing revisions) + 1`, which is not always `head + 1`
> after a failed attempt). Every DDL commits a revision, so count
> your CREATE TABLEs. `GET /v1/schemas` lists what exists.
>
> **Currencies:** `MONEY(XXX)` accepts any 3 uppercase letters at
> DDL time, but transforms only know real ISO currencies and their
> minor-unit exponents; an invented unit like `MONEY(PTS)` fails at
> migration **stage** time (`unknown currency`). For game points or
> other custom units use `DECIMAL(12,2)` (the demo game does).
>
> **Derived added columns:** existing rows — and rows later written
> by old-revision clients — read the column default. If the new
> column is derived from existing data (e.g. a league from a score),
> the application must recompute it after activation and after
> old-client writes.
>
> **Failed stage recovery:** if staging fails mid-backfill, the
> migration stays `STAGED` and blocks the next migration. Roll it
> back (`POST /v1/migrations/rollback` or `vazi migration rollback`)
> to return to the old head, then fix the manifest and retry with a
> fresh `to_revision`.
>
> **Conditionally-lossless:** a transform classified
> conditionally-lossless round-trips exactly whenever it succeeds
> and errors instead of losing data; it fails
> `verification.require_lossless: true`. If that is acceptable, set
> `require_lossless: false` — but first check the plan output: the
> classification can also be a symptom of an underlying error (e.g.
> an unknown currency) that only surfaces at stage time.

Exact manifest field spellings/aliases are validated by
`vazi migration validate <data-dir> <manifest-file>` — a dry run
that checks the file against the database without creating the
migration (errors name the problem). After `create`, the same
command with the migration id (or no id, when only one exists)
validates the stored migration. Run
`vazi migration plan` for the dry-run classification and rollback
feasibility before staging. Lossy operations (e.g. name concat) need an
explicit `lossy_policy` (`old_readonly` / `retain_original` /
`explicit_handling` with a note) or validation fails. Take a backup
first (`vazi backup create`, [OPERATIONS.md](OPERATIONS.md)).
