# Vazi DB — Feature status (honest)

> **CURRENT-STATUS BANNER (2026-12-20):** sections are chronological.
> Later sections supersede earlier partial/stub labels (TLS, Argon2id,
> vacuum, replication tooling, Prisma adapter, parallel query,
> consensus, media storage, CI first run). `README.md` status is the
> short current summary; this file is the detailed history.

> **Rename note (2026-12-20):** the project was renamed EVORA DB →
> **Vazi DB** (فازي) before any registry publication, after a
> preliminary check found EVORA crowded in software. Official
> trademark clearance for Vazi is still pending
> (docs/TRADEMARK_PRELIMINARY.md). Compatibility: legacy `EVORA_*`
> env vars honoured as aliases, `data.evora`/`users.evora`/
> `tokens.evora` migrated on open, on-disk/wire magic bytes
> unchanged. See CHANGELOG.md.

Updated 2026-12-19, after Phases 0–13 + Phase A engine-depth + Phase B security/ops gap closure (see end). Legend: ✅ implemented + tested,
🟡 partial, ⛔ stub / not started. Nothing below is claimed beyond its tests.

## Phase 0 — types & encoding ✅
- ✅ Core types: bool, int16/32/64, uint64, float64, decimal (scaled i128,
  exact parse/format), text, binary, uuid, json (structural validation),
  date/time/timestamp, money (minor units + currency), percentage,
  email/phone (validated), geo point (range-validated)
- ✅ Versioned binary value/record encoding; records keyed by stable FieldId
- ✅ Order-preserving sortable key encoding (numeric/text/temporal/uuid)
- ✅ Error model with stable numeric codes (1xxx–9xxx, incl. 5xxx
  transaction and 6xxx SQL errors added in Phases 2–3)
- ✅ JSON path extraction (Phase A): `->`/`->>`, `json_extract(doc,'$.a.b[0]')`,
  `json_extract_path[_text]`; missing key = SQL NULL, JSON null preserved by `->`
- ✅ Sortable keys are order-preserving across scales for decimal/money/
  percentage (Phase A exact decimal key); geo remains equality-oriented

## Phase 1 — storage kernel ✅
- ✅ Page manager: 8192-byte slotted pages, header (id/type/version/LSN/
  CRC32 checksum), free-space tracking, dead-slot reuse
- ✅ Heap record store: insert/get/update/delete by RecordId
- ✅ WAL: sequential append, monotonic LSN, per-frame CRC32, commit/abort
  records, fsync on commit, torn-tail detection + truncation
- ✅ Recovery: heap scan + committed-WAL replay; uncommitted discarded;
  corruption in data file detected on open (PageCorrupt)
- ✅ Buffer pool: pin/unpin, dirty tracking, LRU eviction with writeback,
  hard capacity limit (BufferPoolExhausted)
- ✅ Checkpoint: flush + fsync + meta page + WAL truncation (LSNs never reuse)
- ✅ B+Tree index: insert/search/delete/range/iterate, split/borrow/merge,
  unique-enforcement helper, structural validator; randomized tests vs
  BTreeMap (orders 3/4/5/16/64)
- ✅ B+Tree indexes persist as on-disk pages (Phase A): bulk-loaded leaf/
  internal pages with per-page CRC + stream CRC, loaded and validated on
  open (source observable via `VaziDb::index_stats`); corrupt index pages
  are quarantined and the index rebuilt from the heap — heap corruption
  still aborts open. Index keys larger than ~one page are not persisted
  (index stays in-memory, `persisted=false`, rebuilt on open)
- ✅ Overflow pages (Phase A) + media storage (2026-12-20): records
  up to 256 MiB by default (1 GiB hard cap, `max_record_bytes` /
  `VAZI_MAX_RECORD_BYTES`) via chained overflow pages — a single
  128 MiB `BINARY` value (image/audio/video) round-trips and
  survives WAL-replay reopen, proven by an explicit ignored test
  (32 MiB variant in the regular suite); larger rejected with
  RecordTooLarge, never truncated. Values are materialised in RAM
  (streaming blob API added in the Advanced Evolution wave; see below) and MVCC versions are RAM-resident —
  honest limits in docs/MEDIA_STORAGE.md
- ✅ Vacuum/compaction (Phase A): generation-based two-pass compaction,
  free-page reuse (lowest free page first), trailing truncation; SQL
  `VACUUM`, `VaziDb::vacuum()`, CLI `vazi vacuum <dir>`

## Phase 2 — transaction engine (MVCC) ✅
- ✅ MVCC version store over heap records: every version is a heap record
  with xmin/xmax + commit-sequence stamps; snapshot visibility rule
  `xmin_seq <= S < xmax_seq`
- ✅ Transaction manager: begin/commit/rollback, monotonic txn ids,
  thread-safe (`Arc<MvccEngine>`, sessions per thread)
- ✅ WAL integration: a write transaction materialises at commit as one
  storage transaction (Begin/Put/Delete/Commit frames, fsync before
  publish); rollback writes Begin/Abort; recovery replays only committed
  work, so crash-during-commit is all-or-nothing
- ✅ Isolation levels, exact guarantees:
  - READ COMMITTED: fresh snapshot per statement; no dirty reads;
    non-repeatable reads / stale-read lost updates possible (SQL RC)
  - REPEATABLE READ: one snapshot per transaction (stable reads, no
    phantoms in snapshot); write-write conflicts first-committer-wins
    (SerializationFailure)
  - SERIALIZABLE (SSI-lite): RR + read-set validation at commit for write
    transactions — point reads validated per row, scans validated
    conservatively per table; prevents write skew/phantoms for the
    validated read set, with possible false-positive aborts when a
    concurrent txn touched an unrelated row of a scanned table.
    Read-only serializable txns always commit. Not full SSI predicate
    locking; the guarantee is exactly this validation rule
- ✅ Locking: row write locks + unique-key locks are try-locks (no-wait);
  a conflicting writer gets LockConflict immediately and its txn is
  doomed — nothing ever waits, so deadlock is impossible by construction;
  retry is the caller's job
- ✅ Concurrency tests with threads: dirty-read prevention, lost-update
  detection, RR stability vs RC freshness, serializable write-skew abort,
  atomic rollback, crash-during-commit recovery, threaded counter
- ✅ Old versions garbage-collected by VACUUM (Phase A) respecting active
  snapshots; dropped
  tables' versions stay in the heap
- 🟡 Single process (threads OK); no multi-process locking

## Phase 3 — SQL + query engine ✅
- ✅ Lexer/parser/AST, parameters `?` and `$1`, multiple statements
- ✅ DDL: CREATE TABLE (UUID/TEXT/VARCHAR/BIGINT/INT/SMALLINT/UBIGINT/
  DECIMAL(p,s)/BOOLEAN/TIMESTAMP/DATE/TIME/MONEY(EGP)/DOUBLE/JSON/EMAIL/
  PHONE/PERCENTAGE/GEO/BINARY, PRIMARY KEY, NOT NULL, UNIQUE, DEFAULT
  literal/`now()`/`gen_random_uuid()`, table-level PK/UNIQUE),
  DROP TABLE [IF EXISTS], ALTER TABLE ADD COLUMN (with default backfill) /
  RENAME COLUMN / DROP COLUMN / RENAME TO, CREATE [UNIQUE] INDEX,
  DROP INDEX, SHOW TABLES, DESCRIBE
- ✅ Catalog persisted in VAZI storage (its own heap record, WAL-committed);
  columns get stable FieldIDs from a monotonic counter, never reused —
  RENAME COLUMN does not rewrite records (Phase-4 foundation)
- ✅ DML: INSERT multi-row + INSERT..SELECT, UPDATE, DELETE, with type
  coercion and constraint enforcement (PK/unique incl. concurrent key
  locks, NOT NULL, type validation e.g. email/money currency)
- ✅ SELECT: WHERE (AND/OR/NOT, comparisons, IS [NOT] NULL, [NOT] IN,
  [NOT] LIKE, BETWEEN, arithmetic, `||`), JOIN / LEFT JOIN .. ON,
  GROUP BY / HAVING with COUNT/SUM/AVG/MIN/MAX, ORDER BY (alias/ordinal,
  ASC/DESC, Postgres null ordering), LIMIT/OFFSET, DISTINCT, aliases,
  scalar functions lower/upper/length/abs/coalesce/now/gen_random_uuid
- ✅ Transactions in SQL: BEGIN [ISOLATION LEVEL ..], COMMIT, ROLLBACK,
  SET TRANSACTION ISOLATION LEVEL; autocommit; aborted-state semantics
- ✅ Planner: index selection for PK/unique/indexed equality + range,
  predicate pushdown to scans, projection pruning (shown in EXPLAIN),
  hash join on equality keys, nested-loop otherwise
- ✅ EXPLAIN and EXPLAIN ANALYZE: real plan, index used, measured
  examined/returned rows per scan, join/group counts, execution time
- ✅ Executor runs over MVCC transactions; index scans fall back to
  sequential MVCC scan when the snapshot is older than the latest commit
  (the B+Tree reflects latest committed state)
- 🟡 DDL is non-transactional: catalog changes apply/persist immediately
  even inside an explicit transaction and are not undone by rollback
  (ADD COLUMN backfill data does participate in the transaction)
- ✅ Composite PK/indexes, FOREIGN KEY + CHECK, subqueries, UNION, CTEs,
  RETURNING, views (Phase A; see end for partials)
- 🟡 No window functions or triggers yet
- 🟡 AVG returns DOUBLE; GROUP BY is lenient about non-aggregated columns
  not in the GROUP BY list (takes the group's first row)
- ✅ Indexes load from validated on-disk B+Tree pages on open (Phase A);
  rebuild only when pages are absent/stale-corrupt (delta-applied if stale)
  (definitions persisted in the catalog)

## Phase 4 — versioned schema foundation ✅
- ✅ Immutable schema revisions: every DDL (create/drop/rename/add/drop
  column, rename table, alter column type) commits a new revision with
  id, parent (+ second parent for merges), full tables/fields snapshot,
  FNV-1a fingerprint, created_at, status draft/active/retired, branch
  name and message. Index-only DDL does not create a revision (snapshot
  unchanged). Committed revisions cannot be mutated through the API
  (only draft heads can be replaced pre-merge) and fingerprints are
  verified on load, so an edited persisted revision fails to load
- ✅ Stable identity: `TableId`, `FieldId`, `CanonicalPropertyId` are
  never reused. Rename keeps FieldId+canonical; drop retires the
  field/table (kept in every later snapshot as history); add allocates
  fresh ids; `ALTER TABLE .. ALTER COLUMN .. [SET DATA] TYPE ..` keeps
  identity and flags `transform_required` (sticky until the type is
  changed back). A FieldId recycled for a different canonical property
  is rejected. Pre-Phase-4 catalogs are adopted as revision 1;
  catalog format v2 (v1 still readable, canonical ids derived from the
  stable FieldIds)
- ✅ Revision graph + branches: `main` head is Active, ancestors
  Retired; experimental branches are named heads with Draft revisions
  (committed via the schema API; SQL DDL always targets main).
  `schema diff` reports added/removed/renamed/type-changed/
  nullable-changed fields and tables by identity (rename ≠ drop+add).
  Field/canonical history queries span all revisions
- ✅ Merge: fast-forward when possible; otherwise merge only if both
  diffs from the common ancestor are compatible (disjoint fields, no
  rename-vs-drop, no divergent rename/type-change, no same-name
  different-id additions, no remove-table-vs-change). Conflicting
  merges change nothing and list every conflict. Compatible merges
  create a two-parent revision and rebuild the live catalog from it
- ✅ Persistence in VAZI's own storage/WAL: catalog + full schema
  history are one chunked blob (atomic in a single WAL-committed
  storage transaction), so history beyond one page persists and reopen
  preserves every revision (tested with 41 revisions)
- ✅ CLI: `schema list/inspect/diff/branch/merge`
- 🟡 Merge is metadata-only: no row data is migrated/rewritten; a merged
  type change still carries `transform_required`; defaults are not part
  of snapshots (merged-in fields get no default); indexes are
  reconciled (surviving kept, PK/unique recreated)
- 🟡 Type change does not convert stored values: old-typed values remain
  stored under the field until a Phase-5 transform is applied by a
  future migration executor; reads return values as stored

## Phase 5 — semantic transformation engine ✅
- ✅ Classification enum: Identity / MetadataOnly / Lossless /
  ConditionallyLossless / Lossy / NonDeterministic / Unsupported
- ✅ Transformation graph: nodes are representations of a canonical
  property, edges are validated+classified transforms; safest-path
  search (Dijkstra over total severity, then hops — a longer lossless
  route beats a short lossy one); clear error when no path exists or
  canonical properties differ
- ✅ Deterministic expression runtime: own parser + typechecker +
  evaluator. `decimal(price_cents)/100`, `to_int_exact(price*100)`,
  `to_int_trunc`, concat, substring (1-based, char-based),
  split_first/split_rest, coalesce (lazy), CASE WHEN, comparisons,
  AND/OR/NOT, lower/upper/trim/length/abs, enum_map (unmapped value is
  an error, never guessed), null propagation (arithmetic/concat/comparison
  with NULL = NULL; coalesce skips; CASE with null condition falls to ELSE)
- ✅ Exact rational arithmetic everywhere (i128, checked): money
  minor<->major by currency exponent (JPY 0, KWD 3, most 2; unknown
  currency rejected, fractional minor units are an error, never
  rounded), unit conversions m/cm/mm/km, kg/g/mg/t, l/ml, °C/°F/K
  (affine, exact), unknown unit / cross-dimension rejected. Inexact
  decimal results (e.g. 1/3) error instead of losing precision;
  overflow errors under the default Reject policy (Saturate clamps
  integer conversion to i64 range when explicitly chosen)
- ✅ Non-determinism rejected at validation: now/current_*/random/
  uuid/gen_random_uuid/env/getenv/network/http/fetch/read_file/nextval
  (`NonDeterministicTransform`, code 8002); unknown functions are
  Unsupported (8001)
- ✅ Reversibility verification: static analysis (identity/metadata,
  information-destroying ops) + property-testing
  `inverse(forward(x)) == x` over boundary/sample values (0, ±1,
  ±100/101, i64 extremes, 2^53+1, negative money, separator-containing
  text, all enum variants, NULL). Wrong round-trip = Lossy with a
  concrete counterexample; errors without wrong values =
  ConditionallyLossless; exact round-trips = Lossless. Money round-trip
  is sweep-tested incl. negatives and boundaries
- ✅ Lossy policy enforced in the graph API: default Block refuses
  registration; OldReadonly / RetainOriginal / ExplicitHandling(note
  required) must be chosen explicitly and are recorded
- ✅ Transform definitions are persisted in the catalog meta blob since
  Phase 6/7, and bulk row migration (stage/backfill/rollback) is the
  Phase-7 migration engine below
- 🟡 Sample-based verification is strong evidence, not a proof for
  arbitrary user expressions; exact-arithmetic forms are the provable
  class, everything else is classified conservatively

## Phase 6 — multi-version compatibility runtime ✅
- ✅ Client contract/session: `VaziDb::connect(ConnectOptions)` with
  database name (must match the opened database), schema_revision pin,
  client name/version (required) and protocol version (1; others
  rejected `UnsupportedVersion`). The revision must exist; Active and
  Serving revisions serve, Draft (staged) revisions never serve, Retired
  revisions reject new sessions (`RevisionRetired` 7004) unless the
  persisted config `allow_retired_sessions` or the per-connect
  `allow_retired` policy allows them, and a DRAINING migration's old
  revision takes no new sessions. Plain `session()` pins the active
  head. A session stays bound to its revision; its own DDL (head-pinned
  sessions only) advances the pin
- ✅ Leases: in-memory session registry with heartbeat + TTL expiry
  (default 300s, per-connect/config override; statement activity renews,
  an expired lease errors `SessionLease` 7005 and must reconnect).
  `list_sessions` / `sessions_for_revision` list active clients per
  revision; a revision cannot retire while leases pin it (error names
  the clients). Leases deliberately do not survive process restart
- ✅ Version-aware execution: pinned SQL resolves table/field names and
  types against the session revision's snapshot (effective catalog;
  snapshot now carries column defaults, schema format v2, v1 readable).
  Stored rows are normalised to the canonical revision's representation
  and projected step-by-step through registered transforms mapped by
  FieldId/CanonicalPropertyId (forward old->new, inverse new->old;
  chained migrations compose). Rename = same FieldId, both names work
  per revision. Type/semantic change converts through the registered
  deterministic expressions with exact arithmetic (fractional minor
  units error, never round): `price_cents BIGINT` <-> `price
  MONEY(USD)` via `decimal(price_cents)/100` /
  `to_int_exact(price*100)`. Added columns read as their default for
  rows written by old clients (and old inserts materialise the default
  for new readers). Dropped columns are hidden from new clients and
  remain readable by old clients from the retained slot (unless the
  manifest drops with `retain_data: false`, purged at backfill and
  rejected with `old_reads=true`). WHERE/projection/aggregates/joins
  all evaluate in the pinned representation; index scans are not used
  when projection is required for a table (canonical-keyed tree),
  shown in EXPLAIN
- ✅ Lossy policy enforcement: Block never reaches serving (validation
  fails); OldReadonly rejects old-revision writes touching the affected
  canonical property (`CompatibilityViolation` 7007) while unrelated
  columns stay writable; RetainOriginal keeps the original slots (old
  readers keep seeing them after new writes — documented divergence;
  old writes recompute the derived field); ExplicitHandling requires a
  recorded note and allows both sides with best-effort inverse
  projection. Per-migration compatibility rules (old/new reads/writes)
  bind at migration and transform level
- ✅ Write conflicts: concurrent old/new writes to the same row/canonical
  property hit MVCC row-lock / first-committer-wins rules and surface a
  clear `write conflict ... retry` error (LockConflict/
  SerializationFailure with revision context); no silent overwrite
- ✅ Transform definitions + compatibility config persist in the catalog
  meta blob (catalog+schema+compat, one WAL-committed chunked blob),
  closing the Phase-5 persistence gap; reopen preserves serving state
- 🟡 Sessions are embedded Rust API + CLI only (no wire protocol/server
  yet); DDL is frozen while a migration is STAGED/SERVING/DRAINING/
  ROLLING_BACK and old-pinned sessions are data-only; a same-type
  transform (e.g. text->text) relies on the canonical marker for
  direction (distinguishable types are also type-guarded, covering the
  crash window between backfill commit and marker persist)

## Phase 7 — migration engine ✅
- ✅ Declarative manifest, own YAML-subset parser (maps, lists of maps,
  quoted scalars, inline lists, block scalars, comments) and JSON
  parser, zero external crates. Fields: id, description, from/to
  revision, operations expose_field/rename/add/drop/type-change (aliases
  accepted) with `transformation.forward`/`inverse` (inverse may be a
  per-source-field map for merges like name concat), verification
  (require_lossless, extra samples), compatibility old/new
  reads/writes, rollback policy (verified_inverse_only | forbidden),
  backfill flag, lossy policy/note per operation or manifest
- ✅ Lifecycle state machine DRAFT->VALIDATING->VALIDATED->STAGED->
  SERVING->DRAINING->RETIRED + FAILED/ROLLING_BACK/ROLLED_BACK/BLOCKED,
  persisted with history, progress and blocked reason; invalid
  transitions rejected (`MigrationState` 7006) with the allowed set
- ✅ Validate: from-revision is the active head, tables/fields exist,
  transform determinism/types, reversibility classification (Phase-5
  engine for single-field; sample-tuple verification + static analysis
  for multi-field merge/split), lossy policy, compatibility-rule
  consistency, NOT-NULL-without-default on non-empty tables,
  require_lossless. Plan is a dry run with per-operation classification
  and rollback feasibility
- ✅ Stage: planned catalog + Draft revision persisted, live catalog
  untouched; optional backfill materialises transformed values and
  added-column defaults (and purges non-retained drops) in one MVCC
  transaction with rows_total/rows_done progress — failure rolls the
  whole backfill back and leaves the migration STAGED for retry.
  Without backfill, projection is lazy both ways and the canonical
  form stays the old revision until `backfill_migration` runs
- ✅ Activate/Serving: live catalog + main head move to the new
  revision, old revision becomes Serving — both revisions live.
  Drain: no new old-revision sessions, remaining leases reported.
  Retire: blocked by active old leases (state kept, retry after
  disconnect/expiry) and until values are materialised in the new
  representation
- ✅ Rollback: only when every transform has a verified inverse
  (lossless/conditionally-lossless/metadata-only) and no leases pin the
  new revision; otherwise BLOCKED with the recorded reason (lossy name
  concat included). Executes inverse backfill, restores the old
  head/catalog, retires the new revision, deactivates transforms
- ✅ CLI: `migration create/validate/plan/stage [--no-backfill]/
  activate/status/drain/rollback/retire`, `sessions list`,
  `sql --revision N [--client name] [--allow-retired]`
- ✅ §27 demonstration is an automated e2e test: products(id UUID PK,
  price_cents BIGINT) rev1 insert 1050; migration to rev2 price
  Money<USD> forward `decimal(price_cents)/100` inverse
  `to_int_exact(price*100)`; validate+activate; rev1 reads 1050, rev2
  reads 10.50 USD; rev2 writes 12.75 -> rev1 reads 1275; rev1 writes
  999 -> rev2 reads 9.99; retire blocked while the rev1 session is
  active, succeeds after disconnect; cross-version insert/WHERE/order
  consistency asserted. Lossy concat scenario tested with
  old-readonly / retain-original / explicit-handling / block policies
- 🟡 One in-flight migration per from-revision; migrations must start
  from the active head (chained migrations start from the new head);
  backfill is one transaction (very large tables = one large txn, no
  chunked/resumable backfill yet); sample-based reversibility is strong
  evidence, not a proof, for arbitrary expressions

## Phase 8 — VZP/1 protocol, server, SDKs ✅
- ✅ VZP/1 native protocol (docs/VZP_PROTOCOL.md): length-framed binary
  messages (magic `EVP1`, version, type, flags, u32-BE length, CRC-32
  over header+payload; max frame 160 MiB default / 1 GiB+16 MiB hard cap (media storage);
  strict validation — bad magic/version/reserved/oversize/CRC/trailing
  bytes are fatal protocol errors, code 1012). HELLO handshake with
  protocol-version negotiation, database name, schema-revision pin,
  client name/version, allow-retired; AUTH; QUERY with typed params;
  PREPARE/EXECUTE/CLOSE_PREPARED (server-side, param count reported);
  BEGIN (isolation levels)/COMMIT/ROLLBACK; PING heartbeat renewing
  the Phase-6 lease; BYE (rollback + lease release); ERROR with stable
  codes + fatal flag; result streaming RESULT_BEGIN/ROW_BATCH (≤128
  rows)/RESULT_END with total-row verification. Typed values reuse the
  Phase-0 versioned encoding (money/decimal/uuid/null/… exact)
- ✅ Auth store (`<data_dir>/users.vazi`, atomic writes, 0600):
  PBKDF2-HMAC-SHA256 (RFC 8018; own SHA-256/HMAC/PBKDF2 verified
  against FIPS 180-4 / RFC 4231 / RFC 7914 vectors — argon2/rustls/
  tokio checked 2026-12-19, crates.io unreachable from this machine
  (403) and zero external crates is an invariant; Argon2id upgrade is
  planned and the stored record names its algorithm). Per-user 16-byte
  OS-random salt, default 210 000 iterations (stored per user),
  constant-time verify, dummy work for unknown users. Roles
  admin/readwrite/readonly enforced server-side per statement
  (multi-statement and EXPLAIN included; violation = 1011). First
  admin only via `VAZI_ADMIN_PASSWORD` env or `vazi user create`;
  no hardcoded password anywhere; server fails closed with no users
  and no admin password unless `allow_anonymous` (dev only, admin
  role, loud warning). CLI user changes are picked up live (reload
  on file change)
- ✅ vazi-server: TCP listener, thread per connection (std only),
  max_connections cap, TOML-ish config file (unknown keys rejected;
  `admin_password` refused from file) + `VAZI_*` env + CLI flags,
  structured `ts_micros/level/event` logs, graceful shutdown
  (SIGINT/SIGTERM via std-only signal FFI; in-process
  `ServerHandle::shutdown`), multiple concurrent clients each with
  own revision pin + lease + transaction state. CLI:
  `vazi server start [--detach]|status|stop` (pidfile + protocol
  probe), `vazi query`, interactive `vazi connect`,
  `vazi user create|list`
- ✅ SDKs, same conceptual API (VaziClient, connect, query, prepared,
  transaction, ping, close, coded errors), each with a runnable
  example: Rust `sdk/rust` (vazi-rs), TypeScript `sdk/typescript`
  (@vazi/database, Node net, index.d.ts, zero deps), Python
  `sdk/python` (vazi-python, stdlib socket, pyproject.toml)
- ✅ Shared conformance scenario (sdk/conformance/SCENARIO.md +
  run.sh): connect/pin, CRUD, typed params incl. money/decimal/uuid/
  null, prepared, txn commit/rollback/helper, error codes
  (6001/6002/duplicate/1010/1011), 305-row streaming, §27
  cross-version read/write via two pinned SDK connections
  (1050 cents ↔ 10.50 USD both directions), 8 concurrent clients.
  Results 2026-12-19: Rust 3 live tests ✅, TypeScript 4 tests ✅,
  Python 4 tests ✅, all against a real server subprocess/in-process
  listener. Workspace Rust tests: 97 passed (was 79)
- 🟡 Plain TCP only: TLS is PLANNED (needs a vetted TLS stack) —
  passwords cross the wire in AUTH; loopback/trusted networks only.
  PBKDF2 is not memory-hard like Argon2id (upgrade planned above).
  One in-flight request per connection (no pipelining/multiplexing);
  prepared statements are per-connection and re-parsed on execute;
  no connection pooling in SDKs yet

## Phase 9 — HTTP REST, WebSocket, change feed, PG-wire, integrations ✅/🟡/⛔
- ✅ Durable change log (vazi-sql `changes`): committed SQL txns on
  every protocol (embedded/VZP/REST/PG) append coalesced per-row
  insert/update/delete events (seq resume token, commit_seq, LSN,
  table/table_id, row_id, PK, pinned revision, row image) persisted
  as a chunked blob in VAZI storage; rollback/doomed/disconnect emit
  nothing; reopen replays the log and seq never reuses. Honest
  limits: data commit and log write are two storage transactions
  (log written immediately after commit, before success returns — a
  crash in that window can lose a committed txn's events); DDL and
  migration-backfill writes emit no per-row events; retention
  unbounded, append rewrites the blob (compaction planned).
  Media values >1 MiB are redacted to a length+CRC placeholder in
  events (no hex copy of a 128 MiB video; fetch by PK) —
  docs/MEDIA_STORAGE.md
- ✅ HTTP REST API (own HTTP/1.1, std only; docs/HTTP_API.md +
  docs/openapi.yaml, route-coverage test): POST /v1/query (params,
  revision pin), POST /v1/transactions + /{id}/query|commit|rollback
  (+GET/DELETE, owner-bound, TTL), GET /v1/databases[/{db}],
  /v1/schemas[/{revision}], /v1/migrations[/{id}],
  POST /v1/migrations[/validate|stage|activate] (admin),
  GET /v1/changes?since&table&limit, GET /v1/health (public),
  GET /v1/metrics (admin; real counters: queries/errors/connections/
  http/ws/pg/rate-limited, WAL bytes+LSN, commit/change seq, active
  sessions/txns, uptime), admin token/user endpoints. Bearer API
  tokens (SHA-256 at rest in tokens.vazi 0600, roles, expiry,
  revoke; CLI `vazi token create|list|revoke`) + Basic auth;
  per-identity/IP fixed-window rate limiting (429/1013);
  request-size limits (413/1014); coded JSON errors; $type-wrapped
  semantic values both directions
- ✅ WebSocket API (own RFC 6455: SHA-1+base64 handshake verified
  against the RFC example, masked-frame enforcement, fragmentation,
  ping/pong/close): GET /v1/ws, auth header or ?token=, channels
  changes (table filter, since resume, replay from durable log then
  live), migrations (snapshot + REST-action events), server
  (token/user/migration notices), optional ack. Delivery:
  at-least-once with resume token = seq (duplicates possible on
  resume from an older seq; no exactly-once claim)
- ✅ SDK change helpers: Rust RestClient query/changes_since/
  poll_changes; TypeScript RestClient + pollChanges +
  subscribeChanges (global WebSocket) + query builder
  (select/insertInto/update/deleteFrom, parameterized, identifier
  validation) + Express-style middleware/query handler (tested on
  plain Node http; Express not installed); Python RestClient +
  poll_changes/subscribe_changes (polling; stdlib has no WS client).
  Rust SDK has no WS client yet (documented, not stubbed)
- 🟡 PostgreSQL-wire frontend (opt-in --pg-port): startup,
  SSL/GSS refusal, cleartext auth (md5/SCRAM impossible against
  PBKDF2 hashes, not offered), ParameterStatus/BackendKeyData,
  simple query with RowDescription/DataRow/CommandComplete/
  ErrorResponse+SQLSTATE, role enforcement, Terminate; extended
  protocol/COPY answered 0A000 and skipped to Sync; no pg_catalog
  emulation. Tested with raw-socket psql-protocol simulation (psql
  binary unavailable here). Matrix: docs/PG_COMPATIBILITY.md
- ✅ Python DB-API 2.0 module (integrations/python/vazi_dbapi.py,
  qmark, REST transactions) tested vs real server
- ⛔ UNTESTED, labelled in every file (docs/INTEGRATIONS.md):
  JDBC driver source (drivers/jdbc, no javac/Maven), ODBC C skeleton
  (drivers/odbc, no sql.h/unixODBC; connect/exec are explicit
  SQL_ERROR stubs; C syntax checked against stub headers only),
  SQLAlchemy dialect / FastAPI / Django / Express examples
  (dependencies not installed)
- 🟡 Plain HTTP/WS/PG (no TLS — planned); thread-per-connection;
  REST transactions and leases are in-memory (do not survive
  restart); one database per server process
- Tests 2026-12-19: workspace Rust 112 passed (was 97; +15 Phase 9),
  clippy/fmt clean; TypeScript phase9 4 tests ✅; Python DBAPI +
  REST tests ✅ (full SDK suites re-run in conformance)


## Phase 10 — SDK breadth + developer tooling ✅/⛔
- ⛔ UNTESTED-NO-TOOLCHAIN, labelled in every README (docs/
  DEVELOPER_TOOLS.md): Go/Java/Kotlin/PHP/.NET/Swift/Dart SDKs are
  source-complete VZP/1 clients mirroring the tested Rust/TS/Python
  SDKs (framing CRC-32, HELLO/AUTH + revision pin, typed params/
  results incl. money/decimal/uuid/null, prepared, transactions,
  ping, coded errors) with manifests (go.mod, pom.xml +
  build.gradle.kts, composer.json, csproj, Package.swift,
  pubspec.yaml), READMEs, examples and written tests (unit
  round-trips + env-gated live conformance). No toolchain for any of
  them exists here, so none has been compiled or run; syntax sanity
  was hand review + brace/paren-balance check only. They become
  claimable only when their tests pass on a machine/CI with the
  toolchain
- ✅ Code generator: `vazi generate types --lang
  typescript|rust|python|go|java|kotlin|php|csharp|swift|dart
  --revision N` emits models from a schema revision preserving
  FieldIDs, semantic types and nullability. Generated TypeScript
  (node type-stripping), Python (import + dataclass instantiation)
  and Rust (rustc) are compile-checked in tests; the other seven
  outputs carry the UNTESTED-NO-TOOLCHAIN header
- ✅ Project generator: `vazi init <name> --language
  typescript|python|rust` creates vazi.yaml + runnable SDK example +
  README, refuses non-empty dirs; generated TypeScript and Python
  examples run against a live server in tests
- ✅ `vazi schema generate` (DDL per revision, FieldID comments;
  `schema diff` already existed), `vazi migration check`
  (lifecycle completeness verdicts, --strict), `vazi config
  validate|show` (own YAML-subset parser, schema validation,
  VAZI_* env overrides)
- ✅ Import tools: `vazi import inspect|plan|execute` — CSV (quoted
  fields, delimiter detection, type inference) and JSON (array of
  objects, column union, nested→JSON) for real; PostgreSQL/MySQL/
  SQLite `.sql` dump parser subset (CREATE TABLE/INSERT, type
  conversion) with an explicit unsupported-construct report (FK/
  CHECK/index/ALTER/composite PK/auto-increment/unknown types).
  Execute creates tables and inserts per-table transactionally.
  Binary SQLite files are rejected with `.dump` instructions (no
  SQLite library). Fixture-tested for all three dump dialects
- ⛔ UNTESTED/UNBUILT, labelled: VS Code extension source
  (tools/vscode-vazi — grammar, snippets, CLI commands; JSON
  validated, extension.js node --check only, never loaded in
  VS Code), Dockerfile + docker-compose (Docker daemon unavailable
  here, image never built), devcontainer.json, GitHub/GitLab CI
  configs (mirror local commands; not run, no remote connected)

## Phase 11 — Developer Portal ✅
- ✅ Multi-page static site (`developer-portal/`, zero-dep vanilla
  HTML/CSS/JS, no build step) embedded in `vazi-server` and served at
  `GET /portal[/{path}]` (public; CSP `default-src 'self'`, nosniff,
  no-cache; unknown/traversal paths 404 — only the embedded table
  resolves, no filesystem serving): home, getting started, installation,
  SQL reference, schema evolution, SDK docs (Rust/TypeScript/Python
  ✅ tested; Go/Java/Kotlin/PHP/.NET/Swift/Dart ⛔ UNTESTED-NO-TOOLCHAIN
  labelled), API reference, honest compatibility matrix,
  downloads/releases (every artifact labelled NOT PUBLISHED),
  client-side search (EN+AR index), Arabic/English toggle with RTL,
  responsive
- ✅ SQL Playground against the REAL engine via REST `/v1/query`:
  sandbox `playground_*` tables in the server's database (one database
  per server process, stated on-page) + sample data, schema-revision
  pin selector populated from `/v1/schemas`, EXPLAIN ANALYZE, and a
  one-click §27 migration demo (create table rev N → 1050 cents →
  manifest/validate/stage/activate → rev N reads 1050, rev N+1 reads
  10.50 USD, cross-version writes both ways) via the real migration
  REST endpoints; admin token in sessionStorage only; clear
  start-the-server instructions when unreachable

## Phase 12 — VAZI Studio ✅
- ✅ Admin UI (`studio/`, same zero-dep embedded serving at
  `GET /studio[/{path}]`; page public, API needs admin token verified
  live via `/v1/metrics`, sessionStorage only): overview
  (health/metrics real counters), schema explorer (FieldId/CanonicalId,
  revisions/branches/fingerprints, live FieldId diff between two
  revisions), migration center (create/validate/plan/stage+backfill/
  activate/drain/retire/rollback — real calls; plan/drain/retire/
  rollback REST endpoints added this phase), query workspace with
  revision pin + EXPLAIN/ANALYZE, monitoring (all metrics incl. WAL
  bytes/LSN, active session leases via new `GET /v1/admin/sessions`,
  recent change log), security (users/tokens CRUD), connected apps
  (live leases grouped by client/version/revision). No fake numbers:
  every panel renders a live `/v1/*` response. Arabic/English + RTL,
  responsive
- 🟡 Limits: plain HTTP (no TLS yet) so Studio/Playground tokens travel
  unencrypted — loopback/trusted networks only; playground sandbox is
  tables in the server's one database, not a separate database process;
  connected-apps shows current leases only (REST one-shot queries are
  short-lived sessions); no browser-automation test — Node tests fetch
  pages/assets from a running server and verify every API the UIs call,
  but do not execute the pages in a real browser
- Tests 2026-12-19: Node portal+studio 14 passed (pages/headers/404/
  traversal, link checker over all portal pages, search index EN+AR,
  playground sandbox rows + §27 sequence, studio auth/overview/schema/
  query/migration lifecycle incl. drain+retire/security CRUD/leases);
  Rust static-file unit tests added; workspace Rust + clippy + fmt below

## Phase 13 — backup/restore/PITR, audit, crash test, benchmarks, packaging ✅/🟡
- ✅ Backup/restore real: `vazi backup create|list|verify|restore|archive-wal|export`.
  Full backup = checkpointed data file + WAL + users/tokens/audit +
  logical SQL export + schema-only export + manifest (base_lsn, schema
  revision) + SHA256SUMS over every file. Verify = checksum check +
  query proof on a throwaway copy (backup never mutated). Restore
  verifies checksums, restores, replays WAL, checkpoints, prints table
  row counts. Logical export replays into a fresh DB (tested).
  🟡 Offline/quiesced backups only (stop the server; no hot-backup
  protocol), no incremental backups, no continuous archiving daemon
- ✅ PITR to target LSN: base backup records base_lsn; `archive-wal`
  copies the post-backup WAL segment with a SHA-256 sidecar;
  `restore --wal-archive <file> --target-lsn N` installs only frames
  with lsn <= N and recovery replays committed txns whose Commit frame
  is within the target (tested: row 3 present / row 4 absent at the
  intermediate LSN, both present on full replay). Targets before
  base_lsn are rejected — no undo log, honestly labelled
- ✅ Audit log persisted (`<data-dir>/audit.log`, append-only, fsynced,
  0600): auth success (VZP/PG login) + failures (VZP/PG/HTTP),
  permission denials (statement + admin API), schema DDL, migration
  lifecycle (CLI + REST), backup/restore/export, admin user/token
  actions. Read via `vazi audit list` and `GET /v1/admin/audit`
  (admin, category filter). Secrets never written (defensive redaction
  of password=/token=/secret= fragments; tested). 🟡 No rotation;
  HTTP auth successes are not logged per-request (admin actions are)
- ✅ Crash test: spawned server, acknowledged write loop, kill -9,
  restart — committed-prefix consistency asserted (ids exactly 1..=k,
  k >= acknowledged), server usable after recovery. Corruption
  detection: flipped backup byte fails checksum verify/restore;
  flipped heap-page byte fails open (PageCorrupt)
- ✅ Benchmarks measured on the build VM at 100k rows
  (benchmarks/RESULTS.md + run.sh): point read p50/p95 11.8/14.2 µs,
  point write 136/168 µs, range scan 10k rows 112 ms, 1-row txn
  14928 txn/s, index build 553 ms, compat pinned-old read +13.2%,
  recovery reopen 2.0 s with a 43 MB WAL. Benchmarking found/fixed
  quadratic paths: unique check full-chain scan -> B+Tree lookup,
  heap free-space page scan -> append allocation, change-log whole-
  blob rewrite -> per-append segments, per-record page fetch in heap
  scan -> page-grouped. 🟡 Single run, shared VM, cheap fsync
- ✅ Packaging: release binaries in dist/ + SHA256SUMS, install.sh,
  INSTALL.md, SBOM.spdx.json (zero external crates — Cargo.lock has
  only the 13 workspace packages), LICENSE (Apache-2.0), SECURITY.md,
  CONTRIBUTING.md, CHANGELOG.md, release notes v0.1.0, publishing
  configs/status in packaging/PUBLISHING.md — **NOT PUBLISHED** to any
  registry. Docs: OPERATIONS, STORAGE_FORMAT, SCHEMA_EVOLUTION,
  MIGRATION_EXAMPLES, FINAL_REPORT
- 🟡 Heap free-space: append-page allocation; holes from deletes in
  older pages are not reused (no free-space map/compaction yet)

## Later phases ⛔ (zero functionality claimed)
- ⛔ Go/Java/Kotlin/PHP/.NET/Swift/Dart SDKs: source-complete since
  Phase 10 but UNTESTED-NO-TOOLCHAIN (above) until their tests pass
  with real toolchains; same for the VS Code extension, Docker
  image and CI configs. JDBC/ODBC/framework sources likewise
- ⛔ Replication, continuous WAL archiving daemon (TLS, encryption at
  rest and hot/incremental backup landed in Phase B, see end)

## Non-goals / invariants
- No SQLite/Postgres (or any other DB) underneath: storage, WAL, pages,
  indexes, MVCC and SQL are VAZI's own code. External Rust crates are
  used only for vetted crypto/TLS (Phase B; see SECURITY.md/SBOM).
- Licence: Apache-2.0.

## Phase A — engine-depth gap closure (2026-12-19) ✅/🟡

Closed and tested (146 Rust tests workspace-wide, clippy clean, fmt):
overflow pages (≤64 MiB records then; 256 MiB default / 1 GiB hard
since media storage 2026-12-20), VACUUM (MVCC version GC + storage
compaction + free-page reuse; SQL/API/CLI), persistent on-disk B+Tree
indexes with checksum validation + corruption quarantine, composite
PK/indexes, FOREIGN KEY (RESTRICT/CASCADE/SET NULL, insert/update/delete)
+ CHECK, subqueries (IN/EXISTS/scalar, correlated), UNION [ALL], CTEs,
RETURNING, views, column types ARRAY/ENUM/INTERVAL/TIMESTAMPTZ/FLOAT32/
VARCHAR(n) (CHAR(n) has VARCHAR semantics, no blank padding) and semantic
LENGTH/WEIGHT/TEMPERATURE/DURATION with exact unit conversion
(`convert_unit(col,'cm')`; non-terminating results e.g. 100 °F→°C rounded
half-away-from-zero to 10 fractional digits), JSON `->`/`->>`/json_extract.

Honest partials: recursive CTEs unsupported; CTE column-name list ignored;
FK SET DEFAULT unsupported; FK/CHECK/views are catalog-level (not
schema-revisioned); interval months approximate as 30 days in timestamp
arithmetic; index keys > ~8 KiB not persisted; vacuum rewrites live data
(two passes, write cost); DDL still non-transactional; window functions
and triggers still missing.

## Phase B — security/ops gap closure (2026-12-19) ✅/🟡

External crates are now used **only** for vetted cryptography/TLS
(documented in SECURITY.md + SBOM.spdx.json): `argon2`,
`chacha20poly1305`, `rustls` (ring provider), `rcgen` (dev certs),
`zeroize` + their transitive deps. Everything else remains VAZI's
own code. Plaintext/unencrypted operation is still the default;
every protection below is opt-in and fails closed when misconfigured.

- ✅ Argon2id password hashing (PHC string storage, OWASP parameters
  m=19 MiB t=2 p=1, configurable): new users always Argon2id; legacy
  PBKDF2 hashes verify and transparently rehash on successful login;
  weak-parameter Argon2id hashes upgrade on login; unknown users
  verify against a dummy hash (timing). API tokens remain SHA-256
  hashed (high-entropy secrets, not passwords).
- ✅ TLS (rustls, ring provider, TLS 1.2+1.3) for VZP + REST/WS +
  PG-wire SSLRequest upgrade. Bring-your-own cert/key
  (`--tls-cert/--tls-key`, `VAZI_TLS_CERT/KEY`) or self-signed dev
  cert (`--tls-self-signed`, generated into `<data-dir>/tls/`, key
  0600). `--tls-require` refuses plaintext (incl. PG startup).
  Clients verify against a CA bundle always — Rust/TS/Python SDKs
  and `vazi query --tls-ca`; the self-signed dev cert is pinned by
  passing its exact cert.pem as the CA. **No insecure/skip-verify
  mode exists.** 🟡 No mTLS/client certificates; no OCSP/CRL;
  self-signed is for development, not production identity.
- ✅ Table/column permissions: `GRANT/REVOKE [SELECT|INSERT|UPDATE|
  DELETE|ALL PRIVILEGES] [(columns)] ON [TABLE] t|ALL TABLES TO|FROM
  user|public`, `SHOW GRANTS [FOR user]`. Model: roles are the
  baseline; granting to a user makes them *restricted* (every
  table/column access then needs a matching grant; `SELECT *`,
  WHERE/GROUP/ORDER/RETURNING references, joins, subqueries, CTEs
  and unions are checked); users never granted anything keep
  role-baseline access (backward compatible — **not** strict-SQL
  default-deny); `public` grants add access without restricting;
  `REVOKE ALL PRIVILEGES ON ALL TABLES` clears restriction. Enforced
  in SQL execution for identity sessions (VZP/REST/PG); embedded
  no-identity sessions are unrestricted local access. Denied column
  tested at SQL level and over REST (403). 🟡 Column-level REVOKE
  against a table-level grant does not narrow it (revoke the
  table-level privilege); SHOW TABLES/DESCRIBE metadata stays visible.
- ✅ Encryption at rest (opt-in): ChaCha20-Poly1305 AEAD per data
  page (AAD binds page id) and per WAL frame (AAD binds frame
  offset), key from `VAZI_ENCRYPTION_PASSPHRASE` (Argon2id KDF,
  salt+params in file header, sealed key-check) or
  `VAZI_ENCRYPTION_KEY_HEX` (raw 32-byte key). Wrong key/tampered
  page or frame fails closed; encrypted file without key and
  plaintext file with key both refuse to open. Offline conversion:
  `vazi database encrypt|decrypt <dir>` (server stopped). Plaintext
  remains the documented default. 🟡 Index pages live inside the
  data file and are page-encrypted with it; users/tokens/audit files
  are not encrypted (0600, hashes only); no key rotation command yet
  (decrypt + re-encrypt with the new passphrase).
- ✅ Encrypted backups: `backup create|incremental --encrypt`
  (passphrase `VAZI_BACKUP_PASSPHRASE`, fallback
  `VAZI_ENCRYPTION_PASSPHRASE`); every payload file sealed
  (chunked AEAD stream, truncation detectable), checksums cover the
  sealed files; verify decrypts + query-proves; wrong passphrase
  fails closed. Hot backup: `POST /v1/admin/backup` /
  `vazi backup hot` while the server runs (consistent snapshot
  under the engine lock — writers pause during the copy; no
  logical.sql in hot backups). Incremental backup:
  `backup incremental --base <prev>` copies only WAL frames after
  the base LSN; `backup restore --incremental <dir>...` applies the
  chain with LSN + WAL-offset continuity checks (tested end-to-end,
  incl. encrypted chain). 🟡 A checkpoint that truncates needed WAL
  frames breaks the chain — incremental then fails loudly and a
  fresh full backup is required; no continuous archiving daemon.
- ✅ CLI: `server restart`, `diagnostics <dir>` (disk/WAL/catalog/
  encryption/TLS; file-level only while a server runs),
  `database create|list|encrypt|decrypt`, `generate client`
  (rust/typescript/python types + SDK client scaffold; other
  languages remain generate-types-only, UNTESTED-NO-TOOLCHAIN),
  `import status <dir>` (imports.log recorded on execute
  success/failure).
- ✅ Monitoring: `/v1/metrics` + `/v1/health` report disk
  total/free/available/used-% (Linux statvfs; null elsewhere),
  data-dir bytes, WAL bytes/LSN + `wal_health` (warn past
  `VAZI_WAL_WARN_BYTES`, default 64 MiB), TLS on/off + cert path
  (metrics), encrypted-at-rest, audit-log bytes. Audit log rotates
  by size (`VAZI_AUDIT_MAX_BYTES` default 10 MiB, keep
  `VAZI_AUDIT_KEEP` default 5; reads span rotated files). HTTP auth
  successes are now audited (token/user identity + role, never the
  secret).
- ✅ Chunked resumable migration backfill: chunks commit separately
  (default 500 rows), the resume cursor (table, row) persists after
  every chunk, resume skips processed rows (no double transform),
  canonical revision switches only on completion;
  `backfill_migration_chunked(id, chunk, max_chunks)` API + tested
  interrupt/reopen/resume. Inverse (rollback) backfill is chunked
  the same way. 🟡 Writes to already-processed rows during a paused
  backfill are not re-projected — quiesce writes to affected tables
  or finish the backfill first.

## Phase C — ecosystem + remaining engine closables (2026-12-19)

Engine:
- ✅ Window functions: `ROW_NUMBER/RANK/DENSE_RANK/LAG/LEAD/NTILE/
  FIRST_VALUE/LAST_VALUE` + aggregates as window functions, `OVER
  ([PARTITION BY] [ORDER BY])`, Postgres default frame incl. peers.
  🟡 Explicit frames (`ROWS/RANGE/GROUPS …`) are rejected, not
  implemented; window functions in `WHERE` error explicitly.
- ✅ Recursive CTEs: `WITH RECURSIVE … anchor UNION [ALL] term`,
  working-table semantics, explicit CTE column lists (also fixed for
  plain CTEs), iteration/row caps error instead of hanging.
- ✅ Row triggers: `CREATE/DROP TRIGGER`, `SHOW TRIGGERS`,
  BEFORE/AFTER INSERT/UPDATE/DELETE, `WHEN`, `SET NEW.col` in BEFORE
  INSERT/UPDATE, same-transaction body writes, nesting depth cap 16,
  persisted in catalog (v4). 🟡 No statement-level triggers, no
  `UPDATE OF column`, no `RETURN NULL` row-skip; FK cascade paths
  that write directly in the engine may bypass triggers; subqueries
  inside trigger bodies do not resolve `NEW`/`OLD`.
- ✅ Transactional DDL: CREATE/DROP/ALTER TABLE, CREATE/DROP
  INDEX/VIEW/TRIGGER inside an explicit transaction roll back
  (catalog+schema snapshot, deferred meta persistence; verified incl.
  disconnect). 🟡 No DDL isolation (other sessions see uncommitted
  catalog immediately), one DDL-transaction owner at a time, and a
  crash exactly mid-COMMIT can leave DDL applied without the data
  writes (meta persists before data commit — the two WALs cannot
  commit jointly with the current storage API).
- ✅ Fault injection: env-gated abort points (`VAZI_FAULT_POINT`)
  before/after WAL fsync, during checkpoint, mid-backfill, during
  migration activation; 6 kill tests incl. torn-WAL-tail. 🟡 Process
  abort keeps OS buffers, so the before-fsync test truncates the WAL
  to simulate power loss — labelled in the test.
- ✅ Property tests: deterministic generated round-trips for
  money/unit/transform conversions + window-function oracle test.

SDKs (Rust/TypeScript/Python):
- ✅ Connection pooling in all three SDKs (bounded, acquire timeout,
  PING validation, rollback-on-return, discard) — live-tested.
- ✅ Query builders for Rust + Python (TS already had one),
  parameterized + identifier/operator validation — live-tested.
- ✅ WebSocket change-feed clients for Rust + Python (own RFC6455,
  Bearer header auth, resume by seq) — live-tested incl. replay.
  🟡 Plain `ws://` only in Rust/Python clients (no `wss://` yet).
- ✅ `vazi init --framework express|fastify|drizzle|fastapi|flask|
  sqlalchemy|django` scaffolds — each generated app was installed
  and run against a live server in Phase C; generation + syntax
  checks are in the CLI test suite.

Integrations (real packages, live server):
- ✅ SQLAlchemy dialect (Core + ORM + reflection + transactions),
  FastAPI app, Flask app, Django database backend (ORM CRUD,
  schema-editor create_model, atomic rollback), Express app, Fastify
  app, Drizzle ORM via pg-proxy driver (select/insert/update/delete/
  transaction). Limits per integration are documented in
  `docs/INTEGRATIONS.md` (e.g. Django: no savepoints, no ORM
  auto-id; Drizzle: no ON CONFLICT — VAZI SQL rejects it).
- ⛔ The other ~25 spec frameworks and Prisma are not implemented;
  Go/Java/Kotlin/PHP/.NET/Swift/Dart SDKs + JDBC/ODBC remain
  UNTESTED-NO-TOOLCHAIN (no toolchains on this machine).

Portal/Studio/examples:
- ✅ Portal API Explorer page (13 real endpoints, try-it vs live
  server) + `examples/` runnable apps (TypeScript/Python/Rust).
- ✅ Real-browser test: headless Chrome (CDP) drove Playground, API
  Explorer and Studio against a live server — 10/10 DOM checks,
  screenshots in `docs/evidence/phase-c-browser/`. 🟡 The VM's
  `/opt/meta-chromium` refuses headless startup, so Chrome for
  Testing 160 was used (noted in the evidence RESULT.md).

Tooling/ops:
- 🟡 VS Code extension: manifest/grammar/snippets validated,
  activation + 7 commands tested vs mock vscode module, `vsce
  package` succeeds. Not loaded in a real VS Code host.
- 🟡 Docker/compose/workflow YAML validated; release binaries the
  Dockerfile builds compile locally. Image itself UNBUILT (no Docker
  daemon on this machine); CI workflow never run.
- ✅ Benchmark expansion: SDK/API throughput measured on this VM
  (REST ~2.8–3.4k ops/s sequential, Python VZP ~16.5k ops/s,
  WS latency p50 51 ms) — `benchmarks/RESULTS.md`, labelled
  environment, order-of-magnitude only.

## Phase D — original schema-version-aware features ✅ (2026-12-20)

Full detail + honest limits: `docs/PHASE_D.md`. Tests:
`crates/vazi-sql/tests/phase_d.rs` (10 tests) + CLI smoke.

- ✅ Compatibility report (`compat check` CLI + `compat_check` /
  `compat_check_migration` API): draft/staged revision or unstaged
  migration vs serving revisions + live leases; severity-ranked findings
  (retired table/field ± transform cover, type change without transform,
  lossy/conditionally-lossless transforms, added NOT NULL without
  default, field becoming NOT NULL, live clients, violated contracts,
  stale materialized views); safe/caution/breaking verdict EN+AR; CLI
  exits non-zero on breaking.
- ✅ Semantic diff in plain language EN+AR (`schema diff --explain`),
  identity-keyed (rename explained as rename).
- ✅ Schema time-travel: SQL `AS OF REVISION n`, `query_as_of_revision`,
  `query_as_of_timestamp`. 🟡 Schema travels over current data projected
  through transforms; NOT historical row-value/LSN flashback (MVCC
  versions are vacuumed). Revisions retained indefinitely.
- ✅ Workload capture (in-memory, capped) + deterministic replay against
  a target/draft revision: unchanged/changed/broken/baseline-error/
  skipped, read-only (non-SELECT never executed).
- ✅ Change feed translated to a subscriber's pinned revision
  (`changes_since_as`, `vazi changes --as-revision N`): renames by
  FieldId, transforms forward/inverse, defaults for unseen fields,
  omitted-table count, projection-failure notes.
- ✅ Branchable databases: `fork_branch` (consistent hot snapshot +
  sidecars, reflink where supported), `discard_branch` (marker-guarded),
  `promote_branch` (file swap over closed target, old target kept as
  `.pre-promote-*` backup). Isolation tested.
- ✅ Data-quality contracts (non-null ratio, unique ratio, range,
  freshness, min rows), persisted in `evora-phase-d.txt (legacy sidecar name)` sidecar,
  evaluated on demand + in compat report. 🟡 Report-only; no write-time
  enforcement.
- ✅ Self-describing errors: EN+AR hints (did-you-mean, renamed-to with
  identity, exists-in-revision-N, type-mismatch transform suggestion).
  Original message/code preserved as prefix. Plan-time column validation
  added (unknown column errors even on empty tables).
- ✅ Plain-language EXPLAIN EN+AR (`EXPLAIN AR|EN`, `vazi explain`,
  `explain_plain`), prepended to the technical plan.
- ✅ Embedded mode documented + runnable example
  (`docs/EMBEDDED.md`, `cargo run -p vazi-sql --example embedded`).
- ✅ Own versions from other DBs: full-text search (TF-IDF, on-demand
  inverted index, Arabic normalisation incl. diacritics/ة/ال folding;
  🟡 not a persisted index), TTL register+sweep (🟡 explicit sweep, no
  background job, no read-time hiding), geospatial radius search
  (haversine, 🟡 scan-based, no spatial index), materialized views with
  refresh + schema-revision staleness stamp (sidecar-persisted snapshot).
- ⛔ Not in Phase D: historical row time-travel, persisted FTS/spatial
  indexes, generated columns, partial/expression indexes.

## Phase E — external-developer game demo ✅ (2026-12-20)

Built `examples/demo-game/` (صيّاد النجوم, Arabic RTL web game) as an
outside developer would: Node http + TypeScript SDK (VZP/1) + REST
migration lifecycle, no engine changes. Players/scores/achievements/
leaderboard (`RANK()` window function) live in VAZI; live evolution
`players.score BIGINT` → `points DECIMAL(12,2) + league + level` with
a V1-pinned old client reading/writing the same rows; restart of both
servers keeps the leaderboard. Verified end-to-end by
`examples/demo-game/verify.js` (17 checks incl. headless-Chrome
screenshots; evidence in `docs/evidence/phase-e-game/`).
Developer friction found and triaged in `docs/DEVELOPER_FRICTION.md`;
fixed in-phase: stale quickstart/INSTALL/SDK docs, migration-default
quoting trap in docs, non-re-runnable SDK example, and a new TS SDK
`rowsAsObjects()` helper (JSON-safe rows). Open, documented there:
no `CASE`/`GREATEST`/`ON CONFLICT`/auto-increment in SQL (cryptic
parse errors), migration manifests must predict revision numbers,
`MONEY(PTS)`-style invented currencies accepted at DDL but rejected
by transforms at stage time, derived added columns need app-side
recompute, no least-privilege app-user recipe in the quickstart.

## Phases F/G/H — next wave ✅ (2026-12-20)

Detail + honest limits in [PHASE_F.md](PHASE_F.md). Tested: CASE/scalar
functions, UPSERT, savepoints, sequences/identity/generated, partial/
expression/INCLUDE/JSON indexes, prepared statements, cursors, COPY,
ANALYZE + EXPLAIN JSON/costs/index-only, SET/SHOW, statement timeout +
cancellation, slow-query log, advisory locks, flashback AS OF TIMESTAMP,
persistent FTS/geo indexes, strict default-deny, logical dump/restore,
migration dry-run on branch, contract tests, field lineage, semantic
registry, connection limits, `vazi demo`, partitioning, collations,
AT TIME ZONE, max_result_rows, TTL sweeper, GraphQL, Prisma schema
generator (labelled), SDK parity, WAL-shipping replica + manual
failover (not consensus HA), fuzz harnesses. The Phase E friction items
CASE/GREATEST/ON CONFLICT/auto-increment/MONEY(PTS)/app-user recipe are
now fixed.

## Evolution wave (2026-12-20) ✅/🟡
- ✅ Parallel query execution (scans/aggregations, serial-identical results,
  measured benchmarks) — docs/PARALLEL_QUERY.md
- 🟡 Raft-style consensus HA (election, log replication, failover tested
  in-process + 3 real processes; fixed membership, no snapshots/compaction,
  historical note superseded by the Advanced Evolution wave below) —
  docs/CONSENSUS_HA.md
- ✅ Schema Compatibility Fabric / Verified Evolution Gate / Evolution
  Coordinator (CLI + REST, acceptance-tested) — docs/EVOLUTION_FABRIC.md
- 🟡 Privacy-Preserving Data Twin (distributions/correlations/FK preserved,
  epsilon budget accounting; DP-style, NOT formal differential privacy)
- 🟡 CI workflows complete for 10 SDKs + JDBC/ODBC + Docker + gated release;
  first run pending on the GitHub repo — docs/CI.md
- 🟡 Docker/compose production config, native entrypoint proof; image
  UNBUILT until CI — Dockerfile, docker-compose.yml
- 🟡 Publishing metadata complete + validated offline; NOT PUBLISHED,
  accounts/name checks are Ibrahim's — packaging/PUBLISHING.md
- 🟡 Prisma runtime adapter tested vs real server (7/7); real-Prisma
  verification in CI — integrations/typescript/PRISMA.md
- 🟡 VAZI trademark preliminary web check only — docs/TRADEMARK_PRELIMINARY.md

## Feature sweep (2026-12-20) ✅/🟡
- ✅ PostgreSQL wire: extended protocol, COPY, LISTEN/NOTIFY, cancel,
  catalog subset — docs/PG_COMPATIBILITY.md (subset, honest errors)
- ✅ ODBC driver real over VZP/1 (143-check harness); 🟡 unixODBC
  driver-manager load pending CI — drivers/odbc/README.md
- 🟡 ADO.NET provider implemented; compile/test pending CI (no local
  dotnet) — sdk/dotnet/README.md
- ✅ GraphQL relations/subscriptions/persisted queries/BigInt-exact
- ✅ SQL: window frames, statement triggers, SET DEFAULT, OBJECT/
  LOCALDATE, joins/set-ops/TRUNCATE/CTAS/TEMP/UPDATE FROM, aggregate
  FILTER/DISTINCT + grouping sets, scalar pack, FOR UPDATE/SHARE,
  no silently-ignored options — docs/SQL_REFERENCE.md
- ✅ mTLS, key rotation, continuous WAL archiving, data-dir flock,
  lease persistence — docs/OPERATIONS.md, docs/SECURITY_GUIDE.md
- ✅ Raft snapshots/compaction, AEAD wire auth, membership changes,
  atomic batches; wired into vazi-server writes in the Advanced
  Evolution wave below —
  docs/CONSENSUS_HA.md
- Tests: 309 Rust + 16 TS SDK + 14 Python SDK + 21 TS integrations +
  7 Prisma adapter + 143 ODBC checks, all green locally 2026-12-20.
  Python integrations need packages not installed locally (CI green
  in first run); PHP/Swift/Dart/Docker/Kotlin/JDBC/ADO.NET await CI.


## Advanced Engineering Evolution wave (2026-12-20) ✅/🟡

- ✅ `vazi-server` opt-in consensus mode: VZP/HTTP/PG-wire write routing,
  follower forwarding, quorum-barrier reads/read-your-writes, explicit
  transactions buffered and committed as atomic Raft batches, actor and
  grant checks before proposal and at apply, deterministic-write and
  volatile-function rejection, leader kill/failover, minority cannot
  commit or serve stale reads, wiped-node snapshot rejoin, and
  multi-process leader-kill/restart tests — docs/CONSENSUS_HA.md.
- 🟡 Consensus limits remain explicit: local-node proof only, no real
  multi-device/multi-region deployment proof, users/tokens/audit are
  node-local, streaming blobs are node-local and refused for mutation
  in consensus mode, and some session-local/evolution endpoints are
  rejected clearly instead of silently diverging.
- ✅ Streaming blobs: chunked upload sessions, sequential bounded chunks,
  idempotent latest-chunk retry, commit/abort, TTL cleanup, CRC-32 per
  chunk and whole blob, metadata/list/range/chunk download, role/owner
  checks, Rust reader/writer/iterator, TypeScript async upload/download,
  Python file-like/iterable upload and generator/reader download.
  Heavy 128 MiB round-trip passed without materialising the blob in
  the test; per-request memory is bounded by chunk size — 
  docs/MEDIA_STORAGE.md.
- ✅ Multi-model/security SQL in the same catalog/storage/transaction
  system: `VECTOR(n)`/`EMBEDDING(n)`, exact cosine/L2/inner-product
  search, persisted vector-index metadata/centroids (no silent
  approximate pruning), graph BFS traversal over edge tables,
  time-series `time_bucket`/`date_bin`/`time_buckets`/`first_by`/
  `last_by`, document/JSON operations, row-level security policies
  enforced for non-admin identity sessions, SQL schemas/namespaces and
  `search_path`, SQL-bodied functions/procedures with volatility and
  caller-rights limits, stats and bounded parsed-statement-cache visibility (`SHOW plan_cache`; parse cache only, not a plan/result cache). Old catalogs
  without the new fields remain readable via serde defaults.
- ✅ Adaptive advisor: deterministic workload analysis recommends
  indexes, shard keys and hot/warm/cold tiers with EN/AR reasons.
  Advisory only; nothing is applied automatically and no external AI
  is required.
- 🟡 Privacy Twin composition accounting expanded (basic composition,
  advanced-composition formula, zCDP-style rho accounting) with leakage
  reporting. This is accounting only and does **not** make the twin
  formally differentially private.
- ✅ Benchmark/soak/fault hardening rerun on release binaries from this
  tree: matched SQLite comparison (SQLite faster on every workload in
  the embedded-vs-server setup; full asymmetry labelled), 30 s
  concurrent soak PASS with exact COUNT/SUM and SIGKILL durability,
  26/26 fault-injection cases PASS. PostgreSQL/MySQL/TiDB/Cassandra/
  ClickHouse were unavailable on the VM and were not benchmarked —
  docs/BENCHMARKING.md, benchmarks/COMPARE_RESULTS.md,
  benchmarks/SOAK_RESULTS.md, benchmarks/FAULT_RESULTS.md.
- ✅ Integration tests: 353 Rust tests passed, 2 ignored in the normal
  workspace run; TypeScript SDK 21/21; Python SDK 20/20; clippy clean;
  heavy 128 MiB streaming-blob test passed when run explicitly.

## Advanced Evolution wave 2 (2026-12-20) — additions only
- ✅ Sharding (`crates/vazi-cluster`): consistent-hash ring, shard map
  epochs + fencing, RF config, online rebalance with dual-write window
  (zero lost writes tested incl. concurrent writers), node add/remove
  online, replica promotion on failure, anti-entropy recovery. Local/
  in-process proof; key→bytes records, not SQL-table sharding yet —
  docs/SHARDING_MULTI_DB_POOLING.md.
- ✅ Distributed replication first-class: leader–follower, sync ack only
  after standby confirms apply, async read replicas with measured lag,
  standby registry (identity + per-database permissions; unregistered
  rejected, no data), TLS/mTLS inter-server, manual promotion with
  epoch fencing + rejoin catch-up, replication audit category.
  Loopback proof, not multi-host — docs/DISTRIBUTED_REPLICATION.md.
- ✅ Multi-database server: CREATE/DROP DATABASE, per-DB isolation and
  access grants, VZP/HTTP selection; PG-wire + consensus primary-only.
- ✅ Rust SDK pool: min-idle, idle/lifetime eviction, health check,
  metrics.
- ✅ Query engine: cost-based optimizer (ANALYZE stats, MCV/range
  selectivity, join reorder), vectorized scan/filter/aggregate,
  parallel hash joins, plan cache with catalog-version invalidation —
  docs/QUERY_ENGINE.md.
- ✅ Vector ANN (IVF): recall@10 measured 0.970 @nprobe8 (20k×32),
  ~15ms vs ~94ms exact; exact search unchanged, never silently
  approximated. Adaptive indexing (opt-in auto-create), tiered
  hot/warm/cold storage (cold ~29% size), WAL frame compression
  (−69% measured) + group commit — docs/WAVE2_ANN_ADAPTIVE_TIERED_WAL.md.
- ✅ Self-evolving expansion: automatic impact analysis, migration
  planning (expand→backfill→contract), shadow migration, auto-rollback
  on verification failure, workload-aware recommendations, CLI
  `vazi evolution impact|plan|shadow|activate-rollback|recommend`.
- ✅ Branching+verification and unified multi-model single-query proof
  (relational+JSON+graph+vector+geo in one statement/transaction);
  SQL geo functions; advisor apply-and-verify loop (examined rows
  24,000→120 measured) — docs/BRANCHING_VERIFICATION.md,
  docs/UNIFIED_MULTIMODEL.md.
- ✅ Disk-full corruption fixed: all-or-nothing page/WAL writes, torn
  tail recovery only after CRC proof, clean disk-full errors, prior
  commits intact. Fault injection 37/37 PASS; 120s soak PASS.
- ✅ Consensus hardening: election/heartbeat defaults widened,
  per-RPC timeouts, background apply, deadline-aware retries —
  multi-process leader-kill test passes repeatedly under load.
- ✅ Integration: 431 Rust tests passed, 0 failed, 2 ignored
  (workspace, --no-fail-fast); clippy clean. Benchmarks re-run honestly
  (SQLite embedded still faster on point ops; Vazi range/aggregation/
  join improved) — benchmarks/COMPARE_RESULTS.md.
- 🟡 Still partial/external: multi-host/multi-region deployment proof,
  SQL-table sharding, formal differential privacy, registry
  publishing (accounts), official trademark clearance, fresh CI run
  for this wave after push.
