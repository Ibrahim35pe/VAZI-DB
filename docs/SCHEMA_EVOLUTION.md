# Vazi DB — Schema evolution

The schema is versioned and evolves with the application instead of
requiring destructive migrations. Old clients keep working against
their pinned revision while new clients use the new one.

## Identity
Every table/field has stable ids (`TableId`, `FieldId`,
`CanonicalPropertyId`) that are never reused. Rename = same FieldId,
new name; records are keyed by FieldId so nothing is rewritten. Drop
retires the field/table (kept in history; data slot retained unless a
migration drops with `retain_data: false`). Add allocates fresh ids.

## Revisions
Every DDL commits an immutable revision (id, parent(s), full
tables/fields snapshot, fingerprint, status draft/active/serving/
retired, branch, message). `vazi schema list|inspect|diff|branch|merge
<data-dir>`; branches merge only when both diffs from the common
ancestor are compatible — conflicts reject the whole merge with reasons.

## Sessions pin a revision
Connect with a schema-revision pin (VZP/1 HELLO, REST `revision`,
CLI `sql --revision N`, SDK options). Pinned SQL resolves names/types
against that revision; rows project through registered deterministic
transforms by FieldId/CanonicalPropertyId, both directions, chained
across migrations. Example: rev1 `price_cents BIGINT` ↔ rev2
`price MONEY(USD)` via `decimal(price_cents)/100` and
`to_int_exact(price*100)` — exact arithmetic, fractional minor units
error instead of rounding. Added columns read as their default for old
rows; dropped columns hide from new clients, stay readable by old ones.
Retired revisions reject new sessions (unless policy allows); a
revision cannot retire while session leases pin it.

## Transformations
Semantic type changes are typed, classified operations
(Identity/MetadataOnly/Lossless/ConditionallyLossless/Lossy/
NonDeterministic/Unsupported) with safest-path search over the
representation graph and reversibility property-testing. Lossy
transforms are refused unless an explicit policy is recorded
(old-readonly / retain-original / explicit-handling). Non-deterministic
expressions (now/random/env/network/…) are rejected at validation.

## Migrations
Declarative manifests with a persisted lifecycle
DRAFT→VALIDATED→STAGED→SERVING→DRAINING→RETIRED (+ FAILED/BLOCKED/
ROLLING_BACK/ROLLED_BACK). See docs/MIGRATION_EXAMPLES.md. Rollback
only with a verified inverse; otherwise BLOCKED with the reason.
