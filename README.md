<div align="center">

<img src="docs/assets/vazi-logo.png" alt="VAZI-DB — فازي" width="320">

# Vazi DB

### The database whose schema evolves while old and new clients keep running — on the same data, at the same time.

Vazi is an independent database engine written in Rust, built around one
idea: **schema change is a normal, safe, first-class operation**, not a
flag day. Every table and field carries a permanent identity, every schema
change becomes an immutable revision, and every value that changes shape
crosses through a declared, verified transformation. Old and new versions
of your application read and write the same rows, each seeing the schema it
was built against.

Underneath, everything is Vazi's own code: page storage, write-ahead log,
buffer pool, B+Tree indexes, MVCC transactions, SQL parser, planner and
executor, replication, consensus, sharding, and the wire protocol. External
crates are used only for vetted cryptography and TLS (Argon2id,
ChaCha20-Poly1305, rustls).

<p>
  <img alt="Licence: Apache-2.0" src="https://img.shields.io/badge/licence-Apache--2.0-blue">
  <img alt="Language: Rust" src="https://img.shields.io/badge/language-Rust-b7410e">
  <img alt="Version: v3.0.0" src="https://img.shields.io/badge/version-v3.0.0-green">
  <img alt="crates.io: 17 crates" src="https://img.shields.io/badge/crates.io-17%20crates-green">
  <img alt="npm: @vazi/database" src="https://img.shields.io/badge/npm-%40vazi%2Fdatabase-green">
  <img alt="PyPI: vazi-python" src="https://img.shields.io/badge/PyPI-vazi--python-green">
  <img alt="Maven Central: io.github.ibrahim35pe" src="https://img.shields.io/badge/Maven%20Central-io.github.ibrahim35pe-green">
  <img alt="pub.dev: vazi" src="https://img.shields.io/badge/pub.dev-vazi-green">
  <img alt="Packagist: vazi/vazi-php" src="https://img.shields.io/badge/Packagist-vazi%2Fvazi--php-green">
  <img alt="Docker Hub: ibra8y3/vazi" src="https://img.shields.io/badge/Docker%20Hub-ibra8y3%2Fvazi-green">
</p>

**[Quickstart](#quickstart)** ·
**[Features](#features)** ·
**[Connect from code](#connect-from-code)** ·
**[SDKs](#sdks-and-drivers)** ·
**[Documentation](#documentation)**

<p align="center">
  <a href="docs/assets/vazi-promo.mp4"><img src="docs/assets/previews/vazi-promo.gif" alt="Watch the Vazi DB promo video (English, 0:26)" width="49%"></a>
  <a href="docs/assets/vazi-promo-ar.mp4"><img src="docs/assets/previews/vazi-promo-ar.gif" alt="شاهد فيديو Vazi DB بالعربية (0:26)" width="49%"></a>
</p>

<p align="center"><sub><b>The promo, 0:26.</b> The schema that evolves while old and new app versions keep running on the same data. English left, Arabic right; click a preview for the full video.</sub></p>

▶ [Promo video (English)](docs/assets/vazi-promo.mp4) ·
▶ [الفيديو التعريفي بالعربية](docs/assets/vazi-promo-ar.mp4)

</div>

---

## Why Vazi

Every long-lived application eventually changes its schema: rename a column,
change a type, split a field, add a currency. In a conventional database a
rename is drop-and-add, a type change is a rewrite, and every client that
has not updated yet breaks — or the team keeps compatibility shims in
application code forever.

Vazi treats evolution as the database's own job:

- **Stable identity.** Every table and field gets a permanent
  `TableId` / `FieldId` / `CanonicalPropertyId`, never reused. A rename
  keeps the identity; a type change keeps the identity. Records are keyed
  by `FieldId`, not by name, so renaming a column never rewrites your rows.
- **Immutable schema revisions.** Every DDL change commits a new,
  fingerprinted revision. History is preserved, revisions can be diffed in
  plain language, and branches can merge.
- **Semantic transformations.** Moving between representations —
  `score BIGINT` ↔ `points DECIMAL` + `league`, or `price_cents BIGINT` ↔
  `price MONEY(USD)` — is a declared, deterministic transformation. Vazi
  classifies it (Identity / MetadataOnly / Lossless /
  ConditionallyLossless / Lossy / NonDeterministic / Unsupported) by static
  analysis plus reversibility property-testing, and lossy transforms run
  only under an explicit recorded policy.
- **Pinned clients, live together.** Each session pins the schema revision
  it was built against and holds a lease. Values are projected through the
  registered transforms in both directions with exact arithmetic — a
  fractional cent is an error, never a silent rounding. A revision stays
  serving while any lease pins it.

## See it: one dataset, several schema versions

![Schema evolution: V1 and V2 clients on one Vazi dataset](docs/assets/schema-evolution.png)

A shop's money column, evolving while both app versions keep selling:

| Step | V1 client (revision 1) | V2 client (revision 2) |
|---|---|---|
| Schema | `products.price_cents BIGINT` | `products.price MONEY(USD)` |
| Initial write | inserts `1050` | — |
| Cross-version read | reads `1050` | reads `10.50 USD` |
| New client writes | reads `1275` | writes `12.75 USD` |
| Old client writes | writes `999` | reads `9.99 USD` |
| Retire revision 1 | lease keeps it serving | retires once V1 disconnects |

The same mechanism carries a game leaderboard from `score` to
`points` + league, and a customer record from one `full_name` field to
`first_name` / `last_name` — declared once in a migration manifest and
verified before it ever serves:

```yaml
# forward:  decimal(price_cents) / 100     → 1050 becomes 10.50 USD
# inverse:  to_int_exact(price * 100)      → 12.75 USD becomes 1275
# classification: LOSSLESS (round-trip property-tested, incl. negatives)
```

<p align="center">
  <img src="docs/assets/vazi-1-intro-en-image.jpg" alt="Vazi DB intro infographic" width="49%">
  <img src="docs/assets/vazi-1-intro-ar-image.jpg" alt="صورة تعريفية بقاعدة فازي" width="49%">
</p>

<p align="center">
  <a href="docs/assets/vazi-1-intro-en.mp4"><img src="docs/assets/previews/vazi-1-intro-en.gif" alt="Vazi DB intro video (English, 0:30)" width="49%"></a>
  <a href="docs/assets/vazi-1-intro-ar.mp4"><img src="docs/assets/previews/vazi-1-intro-ar.gif" alt="فيديو تعريفي بقاعدة فازي (بالعربية، 0:30)" width="49%"></a>
</p>

<p align="center"><sub><b>The intro, 0:30.</b> The problem in one screen (a game stores <code>score</code>; V2 wants <code>points</code> + a league), the idea, the engine built from scratch, and the compatibility fabric that keeps V1 and V2 clients on the same rows. English left, Arabic right. Full videos: <a href="docs/assets/vazi-1-intro-en.mp4">English MP4</a> · <a href="docs/assets/vazi-1-intro-ar.mp4">العربية MP4</a>.</sub></p>

## Who Vazi is for

- **Games and live apps** whose leaderboards, inventories and player
  records evolve while older builds stay in players' hands.
- **Mobile and desktop products** with slow upgrade cycles, where several
  app generations share one database.
- **Arabic-first products** that want Arabic full-text search, Arabic
  error hints and right-to-left tooling built in.
- **Embedded and single-node deployments** that want a full SQL engine
  in-process or on the device — Vazi runs embedded, as a server, and on
  Android/Termux.
- **Teams that want proof before change**: dangerous schema changes are
  rehearsed on an isolated copy, with recorded workload replayed and
  evidence reported, before they touch real data.

New here? Start with [docs/GLOSSARY.md](docs/GLOSSARY.md) for the
vocabulary, [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for how it is
built, and [docs/EXAMPLES.md](docs/EXAMPLES.md) to run something real.

## Features

<p align="center">
  <img src="docs/assets/vazi-2-features-en-image.jpg" alt="Vazi DB top features infographic" width="49%">
  <img src="docs/assets/vazi-2-features-ar-image.jpg" alt="صورة أهم مميزات قاعدة فازي" width="49%">
</p>

<p align="center">
  <a href="docs/assets/vazi-2-features-en.mp4"><img src="docs/assets/previews/vazi-2-features-en.gif" alt="Vazi DB top features (English, 0:30)" width="49%"></a>
  <a href="docs/assets/vazi-2-features-ar.mp4"><img src="docs/assets/previews/vazi-2-features-ar.gif" alt="أهم مميزات قاعدة فازي (بالعربية، 0:30)" width="49%"></a>
</p>

<p align="center"><sub><b>The feature tour, 0:30.</b> The privacy data twin for safe testing, the coordinator that serialises approvals and runs Raft consensus, and one database shipped to mobile and desktop. English left, Arabic right. Full videos: <a href="docs/assets/vazi-2-features-en.mp4">English MP4</a> · <a href="docs/assets/vazi-2-features-ar.mp4">العربية MP4</a>.</sub></p>

### Engine and storage

- Own storage engine: 8 KiB slotted pages with CRC32 checksums, heap
  store, LRU buffer pool and B+Tree indexes on field identities.
- Write-ahead log with LSNs and fsync-on-commit: committed work is
  replayed after a crash, uncommitted work is discarded. Streaming WAL
  replay keeps recovery memory bounded by one frame, and dual meta pages
  with generation + CRC protect the catalog.
- **Lazy versions**: version metadata lives in RAM while row data is
  fetched through the buffer pool — 1M-row resident memory measures
  **540 MiB**. Bare `SELECT COUNT(*)` answers from MVCC metadata without
  materialising rows.
- **Media in the database**: images, audio and video directly in
  `BINARY` columns — single values up to 128 MiB round-trip out of the
  box (records 256 MiB by default, configurable to 1 GiB), plus
  **streaming blobs**: chunked upload/download over HTTP with bounded
  per-request memory, CRC-32 verification and range reads, with
  Rust/TypeScript/Python streaming APIs. See
  [docs/MEDIA_STORAGE.md](docs/MEDIA_STORAGE.md).
- Checkpointing, incremental `vacuum_step`, tiered hot/warm/cold
  storage, WAL compression and group commit, disk-full safety.

### Transactions

- MVCC with READ COMMITTED, REPEATABLE READ and SERIALIZABLE isolation
  (read-set validation), no-wait row and unique-key locks — deadlock is
  impossible by construction.
- Savepoints, advisory locks, statement timeout and cancellation,
  prepared statements and cursors.
- Transactional DDL with isolation: other sessions keep seeing the
  committed schema until your DDL transaction commits.
- **Cross-shard transactions (two-phase commit)**: durable prepare at
  every participant, a durable coordinator decision log, idempotent
  resolution and crash recovery between phases — a transaction spanning
  shards commits everywhere or nowhere, even if a node stops mid-way.
  See [docs/CROSS_SHARD_2PC_2026-12-22.md](docs/CROSS_SHARD_2PC_2026-12-22.md).

### SQL

- Full DDL and DML: CREATE/ALTER/DROP TABLE, indexes (including partial,
  expression, INCLUDE and JSON-path), multi-row INSERT, UPSERT with
  `ON CONFLICT DO UPDATE` and `EXCLUDED`, UPDATE, DELETE, RETURNING.
- Queries: WHERE, JOIN / LEFT JOIN, GROUP BY / HAVING, aggregates,
  ORDER BY, LIMIT, DISTINCT, `CASE`, `GREATEST/LEAST/NULLIF`, window
  functions with frames, statement triggers.
- Sequences, identity/SERIAL and generated columns, declarative
  range/list partitioning with insert routing, collations
  (`COLLATE ci/ar_ci`), `AT TIME ZONE` with DST rules.
- `EXPLAIN` / `EXPLAIN ANALYZE` with measured rows and time,
  `EXPLAIN (FORMAT JSON)`, plain-language `EXPLAIN AR|EN`, `ANALYZE`
  statistics, a cost-based optimizer with plan cache, vectorized
  execution and parallel joins.
- `COPY` in CSV/TSV/JSON, `SET/SHOW`, slow-query log, SQL
  schemas/namespaces with `search_path`, SQL-bodied functions and
  procedures.
- **Semantic types**: money (minor units + currency), exact decimal,
  percentage, email, phone, geo, uuid, json, date/time/timestamp — with
  unit conversions carried by the transform engine.
- Time travel: `SELECT ... AS OF REVISION n` projects current data into
  an older schema shape, and row flashback reads `AS OF TIMESTAMP`.

### Schema evolution

- Immutable, fingerprinted revisions with branches, identity-based diff
  and merge; semantic diff explained in plain language
  (`schema diff --explain`).
- Deterministic transform expressions with exact rational arithmetic:
  money minor↔major, unit conversions, concat/split, CASE, enum
  mapping, null handling. Non-deterministic functions are rejected at
  validation.
- Compatibility runtime: revision-pinned sessions, leases with
  heartbeat, rename/type-change projection, added-column defaults for
  old clients, dropped columns still readable by old clients, and clear
  write-conflict errors — never a silent overwrite.
- Migration engine: declarative YAML/JSON manifests moving through
  validate → plan → stage (optional transactional backfill) → serve
  both revisions → drain → retire, with rollback through verified
  inverse transforms.
- Compatibility report: `vazi compat check` answers "what breaks if I
  ship this schema?" against serving revisions and live client leases,
  with a safe/caution/breaking verdict in English and Arabic.
- Workload capture and deterministic replay against a draft revision
  before activation; change feed translated to each subscriber's pinned
  revision — a `points` update arrives as `score` for a V1 subscriber.
- Branchable databases (fork / promote / discard), migration dry-run on
  a branch, data-quality contracts, per-field lineage, semantic type
  registry, schema contract-test generation, automatic schema impact
  analysis, migration planning, shadow migration and auto-rollback.

### The evolution modules

Four modules built for safe, continuous evolution — see
[docs/EVOLUTION_FABRIC.md](docs/EVOLUTION_FABRIC.md):

- **Schema Compatibility Fabric** — registered clients pinned to schema
  generations (v1/v2/v3 concurrently on the same data), a dependency
  graph, a compatibility mapper, a retirement guard and a
  pre-activation validator.
- **Verified Evolution Gate** — dangerous structural changes first pass
  on an isolated copy-on-write branch: recorded queries replayed,
  results, integrity and performance compared, evidence reported, and
  fail-closed approval before anything touches real data.
- **Privacy-Preserving Data Twin** — a synthetic test database that
  preserves relations, distributions and correlations, with a measurable
  epsilon privacy budget and a leakage report.
- **Evolution Coordinator** — serialized, approval-tracked evolution
  operations across Fabric, Gate and Twin, with CLI and REST status.

### Multi-model data

One storage, transaction and catalog system for every shape of data —
see [docs/UNIFIED_MULTIMODEL.md](docs/UNIFIED_MULTIMODEL.md):

- **Vector**: `VECTOR(n)` columns with exact cosine / L2 / inner-product
  search and an IVF approximate index (measured recall@10 of 0.970).
- **Graph**: traversal over edge tables.
- **Time series**: bucketing and downsampling.
- **Documents**: JSON operations and JSON-path indexes.
- **Full-text search** with Arabic normalisation — searching «قهوه»
  finds «ماكينة قهوة» — with persistent Arabic-aware indexes.
- **Geospatial** radius search with a persistent geo grid index.
- **TTL** sweeps, materialized views stamped with their schema
  revision, and unified queries across models.

### Distributed

- **Replication**: leader–follower with synchronous acknowledgement
  only after standby confirmation, registered standbys with
  per-database permissions, LSN tracking, promotion checks, async read
  replicas, continuous WAL archiving and a replication audit trail.
  A row written on a phone primary has replicated to a second device
  over Tailscale. See [docs/REPLICATION.md](docs/REPLICATION.md) and
  [docs/DISTRIBUTED_REPLICATION.md](docs/DISTRIBUTED_REPLICATION.md).
- **Raft consensus** wired into the server write path: VZP, HTTP and
  PostgreSQL-wire writes route through Raft, followers forward to the
  leader, explicit transactions commit as atomic batches, reads use a
  quorum-confirmed barrier, and per-node identity, pre-vote/CheckQuorum,
  streaming snapshots and membership changes are built in. See
  [docs/CONSENSUS_HA.md](docs/CONSENSUS_HA.md).
- **Sharding** in the server path: declared tables route across shard
  nodes over HTTP, VZP and PostgreSQL-wire alike — point routing,
  scatter queries, broadcast DDL, online rebalancing, epoch fencing and
  cross-shard two-phase commit. See
  [docs/SHARDING_MULTI_DB_POOLING.md](docs/SHARDING_MULTI_DB_POOLING.md).
- **Parallel query execution** for scans and aggregations, results
  identical to serial execution, measured 1.4–2.8× on 200k rows across
  4 CPUs. See [docs/PARALLEL_QUERY.md](docs/PARALLEL_QUERY.md).
- Multi-database isolation and connection pooling.

### Security and privacy

- **TLS everywhere it matters**: VZP, REST, WebSocket and
  PostgreSQL-wire, with certificate and hostname verification and no
  insecure skip-verify mode. Plaintext serving is loopback-only by
  default; remote plaintext requires an explicit override.
- **Mutual TLS between nodes**: coordinator↔shard and cluster channels
  authenticate both sides by certificate, reject plaintext or
  wrong-CA connections during the handshake, and support **CRL
  revocation** — a revoked certificate is refused. See
  [docs/SHARD_MTLS_2026-12-22.md](docs/SHARD_MTLS_2026-12-22.md) and
  [docs/CLUSTER_MTLS_2026-12-22.md](docs/CLUSTER_MTLS_2026-12-22.md).
- **TLS in every SDK** — Rust, TypeScript, Python, Go, Java, Kotlin,
  PHP, Swift, Dart and .NET — activated by a CA bundle path, minimum
  TLS 1.2, verification always on.
- Argon2id password hashing with concurrency and rate limits, API
  tokens with expiry, roles (admin / readwrite / readonly),
  table/column GRANT/REVOKE, row-level security policies, strict
  default-deny permissions, and revocation that takes effect on open
  sessions.
- ChaCha20-Poly1305 encryption at rest, encrypted backups, key
  rotation, persisted audit log with rotation, pre-auth request caps
  and rate limiting. Practical guidance:
  [docs/SECURITY_GUIDE.md](docs/SECURITY_GUIDE.md) and
  [SECURITY.md](SECURITY.md).

### Access and tooling

- **VZP/1**, Vazi's native framed binary protocol: revision pinning,
  prepared statements, streamed results, coded errors with
  self-describing English and Arabic hints.
- **HTTP REST API** with OpenAPI description, **WebSocket change feed**
  with resume, **GraphQL** generated from the live catalog (relations,
  subscriptions, persisted queries), and a **PostgreSQL-wire** frontend
  with extended protocol, COPY and LISTEN/NOTIFY.
- **Embedded mode**: the same engine in-process for applications that
  want no server at all — see [docs/EMBEDDED.md](docs/EMBEDDED.md).
- **Developer Portal** (`/portal/`) and **Studio** (`/studio/`):
  English and Arabic RTL, live data, including a one-click schema
  migration demo.
- **CLI** for SQL, schema, migrations, sessions, users,
  backup/restore/PITR, logical dump/restore, CSV/JSON import, code
  generation, project scaffolding, an adaptive workload advisor with
  English/Arabic reasons, and a one-command `vazi demo`.
- Backup, hot backup, incremental backup and point-in-time recovery;
  health, metrics, diagnostics and slow-query observability; Docker
  image and compose file; a VS Code extension.

## Quickstart

<p align="center">
  <img src="docs/assets/vazi-4-demo-en-image.jpg" alt="Try Vazi DB live infographic" width="49%">
  <img src="docs/assets/vazi-4-demo-ar-image.jpg" alt="صورة تجربة قاعدة فازي" width="49%">
</p>

<p align="center">
  <a href="docs/assets/vazi-4-demo-en.mp4"><img src="docs/assets/previews/vazi-4-demo-en.gif" alt="Try Vazi DB live demo (English, 0:30)" width="49%"></a>
  <a href="docs/assets/vazi-4-demo-ar.mp4"><img src="docs/assets/previews/vazi-4-demo-ar.gif" alt="جرّب قاعدة فازي بنفسك (بالعربية، 0:30)" width="49%"></a>
</p>

<p align="center"><sub><b>Try it live, 0:30.</b> Semantic types, Arabic search, time travel and branches, the live change feed, and the one-command <code>vazi demo</code>. English left, Arabic right. Full videos: <a href="docs/assets/vazi-4-demo-en.mp4">English MP4</a> · <a href="docs/assets/vazi-4-demo-ar.mp4">العربية MP4</a>.</sub></p>

**Vazi v3.0.0 is published** — install the server or the SDK for your
language straight from its registry:

| Channel | Package | Install |
|---|---|---|
| Docker Hub (server) | [`ibra8y3/vazi`](https://hub.docker.com/r/ibra8y3/vazi) | `docker pull ibra8y3/vazi:3.0.0` |
| crates.io (Rust, 17 crates) | [`vazi-rs`](https://crates.io/crates/vazi-rs) | `cargo add vazi-rs@3.0.0` |
| npm (TypeScript / Node.js) | [`@vazi/database`](https://www.npmjs.com/package/@vazi/database) | `npm install @vazi/database@3.0.0` |
| PyPI (Python) | [`vazi-python`](https://pypi.org/project/vazi-python/) | `pip install vazi-python==3.0.0` |
| Maven Central (Java) | `io.github.ibrahim35pe:vazi-java:3.0.0` | see below |
| Maven Central (Kotlin) | `io.github.ibrahim35pe:vazi-kotlin:3.0.0` | see below |
| Maven Central (JDBC driver) | `io.github.ibrahim35pe:vazi-jdbc:3.0.0` | see below |
| pub.dev (Dart / Flutter) | [`vazi`](https://pub.dev/packages/vazi) | `dart pub add vazi` |
| Packagist (PHP) | [`vazi/vazi-php`](https://packagist.org/packages/vazi/vazi-php) | `composer require vazi/vazi-php:^3.0` |

Run the server with Docker (VZP on :7654, HTTP/WebSocket, Studio and
Portal on :7655):

```bash
docker run -d --name vazi \
  -e VAZI_ADMIN_PASSWORD='<choose-one>' \
  -p 127.0.0.1:7654:7654 -p 127.0.0.1:7655:7655 \
  -v vazi-data:/data \
  ibra8y3/vazi:3.0.0
```

Java, Kotlin and JDBC come from Maven Central — Gradle:

```kotlin
implementation("io.github.ibrahim35pe:vazi-java:3.0.0")    // Java SDK
implementation("io.github.ibrahim35pe:vazi-kotlin:3.0.0")  // Kotlin SDK
implementation("io.github.ibrahim35pe:vazi-jdbc:3.0.0")    // JDBC driver
```

or Maven:

```xml
<dependency>
  <groupId>io.github.ibrahim35pe</groupId>
  <artifactId>vazi-java</artifactId>
  <version>3.0.0</version>
</dependency>
```

Or build from source with a Rust toolchain:

```bash
cargo build --release --workspace
cargo test --workspace
```

Try the CLI:

```bash
cargo run -p vazi-cli -- sql /tmp/vazi-demo \
  "CREATE TABLE users (id BIGINT PRIMARY KEY, name TEXT NOT NULL, balance MONEY(EGP) DEFAULT 0);
   INSERT INTO users VALUES (1, 'Ibrahim', 1500.50), (2, 'Sara', 200)"
cargo run -p vazi-cli -- sql /tmp/vazi-demo \
  "SELECT name, balance FROM users ORDER BY balance DESC"
cargo run -p vazi-cli -- sql /tmp/vazi-demo \
  "EXPLAIN ANALYZE SELECT name FROM users WHERE id = 1"

# Versioned schema: a rename keeps the field's identity and history
cargo run -p vazi-cli -- sql /tmp/vazi-demo \
  "ALTER TABLE users RENAME COLUMN balance TO balance_egp"
cargo run -p vazi-cli -- schema list /tmp/vazi-demo
cargo run -p vazi-cli -- schema diff /tmp/vazi-demo 1 2
```

Run the server (VZP on :7654, HTTP/WebSocket on :7655, PostgreSQL-wire
opt-in):

```bash
VAZI_ADMIN_PASSWORD='<choose-one>' cargo run -p vazi-cli -- \
  server start --data-dir /tmp/vazi-demo --detach
VAZI_PASSWORD='<choose-one>' cargo run -p vazi-cli -- \
  query --user admin "SELECT name, balance_egp FROM users"
VAZI_PASSWORD='<choose-one>' cargo run -p vazi-cli -- \
  connect --user admin --revision 1        # pinned to schema revision 1
# Portal: http://127.0.0.1:7655/portal/   Studio: http://127.0.0.1:7655/studio/
cargo run -p vazi-cli -- server stop --data-dir /tmp/vazi-demo
```

A database directory's core files are `data.vazi` (pages) and `wal.log`
(write-ahead log); the server also keeps `users.vazi`, `tokens.vazi`,
audit/change-log sidecars and, when enabled, `tls/` certificates there.
On first start, `VAZI_ADMIN_PASSWORD` creates the `admin` user;
alternatively create users first with `vazi user create <data-dir>
<name> <role>` (password via `VAZI_USER_PASSWORD`).
Full install notes for Linux, Windows (PowerShell and WSL), macOS and
Termux/Android: [INSTALL.md](INSTALL.md). Vazi binaries run on
Android/Termux — a phone has served as a replication primary.

## How it connects

Everything hangs off one chain: **app → SDK → VZP protocol → session
pinned to a schema revision → compatibility runtime → transforms → one
stored dataset.**

1. **The app connects** through an official SDK speaking **VZP/1** to
   `vazi-server` (VZP :7654, HTTP/REST :7655): handshake, authentication,
   database selection, then queries, prepared statements and
   transactions over one connection. REST, WebSocket/change-feed,
   GraphQL and PostgreSQL-wire are doors into the same engine.
2. **The client pins a schema revision** at connect time. The server
   binds the session to that revision and records a lease; every
   statement is planned against that revision's tables, names and types.
3. **Revisions link by identity.** Revision 2 points at its parent and
   records exactly what changed; fields keep their permanent identity
   across renames and type changes.
4. **Transforms carry values across.** Declared once and verified before
   serving, they project every read and write between representations —
   a V2 write of `91.25` points reads back as `score = 9125` in V1.
5. **One engine stores it all**: records keyed by `FieldId` in
   CRC-checked pages, fsync-on-commit WAL, MVCC snapshots for
   concurrent old/new transactions, B+Tree indexes on field identities.

<p align="center">
  <img src="docs/assets/vazi-3-connect-en-image.jpg" alt="How to connect to Vazi DB infographic" width="49%">
  <img src="docs/assets/vazi-3-connect-ar-image.jpg" alt="صورة طرق الربط بقاعدة فازي" width="49%">
</p>

<p align="center">
  <a href="docs/assets/vazi-3-connect-en.mp4"><img src="docs/assets/previews/vazi-3-connect-en.gif" alt="How to connect to Vazi DB (English, 0:30)" width="49%"></a>
  <a href="docs/assets/vazi-3-connect-ar.mp4"><img src="docs/assets/previews/vazi-3-connect-ar.gif" alt="طرق الربط بقاعدة فازي (بالعربية، 0:30)" width="49%"></a>
</p>

<p align="center"><sub><b>How it connects, 0:30.</b> GraphQL generated from the live catalog, the 10 official SDKs, and Arabic full-text search that folds hamza, ta-marbuta and diacritics. English left, Arabic right. Full videos: <a href="docs/assets/vazi-3-connect-en.mp4">English MP4</a> · <a href="docs/assets/vazi-3-connect-ar.mp4">العربية MP4</a>.</sub></p>

## Connect from code

Start the server first (above), set `VAZI_PASSWORD` in the environment,
and pick your language. Every SDK shares one conceptual API: connect
with a revision pin, query, prepared statements, transactions, coded
errors — and TLS by CA bundle path.

### Rust

```rust
use vazi_rs::{ConnectOptions, Value, VaziClient};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let password = std::env::var("VAZI_PASSWORD")?;
    let mut client = VaziClient::connect(
        ConnectOptions::new("127.0.0.1", 7654)
            .username("admin")
            .password(password)
            .schema_revision(1),
    )?;
    let result = client.query(
        "SELECT id, name FROM users WHERE id = ?",
        &[Value::Int64(1)],
    )?;
    println!("{:?}", result.rows);
    client.close()?;
    Ok(())
}
```

### TypeScript / Node.js

```js
const { VaziClient, rowsAsObjects } = require('@vazi/database');

const client = await VaziClient.connect({
  host: '127.0.0.1',
  port: 7654,
  username: 'admin',
  password: process.env.VAZI_PASSWORD,
  schemaRevision: 1,
});
const result = await client.query(
  'SELECT id, name FROM users WHERE id = ?',
  [1],
);
console.log(rowsAsObjects(result));
await client.close();
```

### Python

```python
import os
import sys
sys.path.insert(0, "sdk/python")

from vazi import ConnectOptions, VaziClient

client = VaziClient.connect(
    ConnectOptions(
        host="127.0.0.1",
        port=7654,
        username="admin",
        password=os.environ["VAZI_PASSWORD"],
        schema_revision=1,
    )
)
result = client.query("SELECT id, name FROM users WHERE id = ?", [1])
print(result.rows)
client.close()
```

### REST

```bash
curl -s http://127.0.0.1:7655/v1/query \
  -H "Authorization: Bearer $VAZI_API_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"sql":"SELECT id, name FROM users WHERE id = ?","params":[1],"revision":1}'
```

### GraphQL

The GraphQL schema is generated from the live catalog:

```bash
VAZI_USERNAME=admin VAZI_PASSWORD='<choose-one>' \
  node integrations/typescript/graphql-example.js

curl -s http://127.0.0.1:4000/graphql \
  -H "Authorization: Bearer $VAZI_API_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"query":"{ users(limit: 10) { id name } }"}'
```

## SDKs and drivers

Ten SDKs, two drivers, one shared conformance scenario — including the
cross-version read/write through two pinned connections — all exercised
in CI (16 jobs: Rust, every SDK, integrations, JDBC, ODBC and Docker).

| Language / driver | Location | Highlights |
|---|---|---|
| Rust | [`vazi-rs` on crates.io](https://crates.io/crates/vazi-rs) (`sdk/rust`) | Native client, streaming blobs, connection pooling |
| TypeScript / Node.js | [`@vazi/database` on npm](https://www.npmjs.com/package/@vazi/database) (`sdk/typescript`) | Query builder, WebSocket change feed, streaming |
| Python | [`vazi-python` on PyPI](https://pypi.org/project/vazi-python/) (`sdk/python`) | DB-API 2.0, query builder, change feed |
| Go | `sdk/go` | TLS with CA pinning |
| Java | `io.github.ibrahim35pe:vazi-java` on Maven Central (`sdk/java`) | TLS with CA pinning |
| Kotlin | `io.github.ibrahim35pe:vazi-kotlin` on Maven Central (`sdk/kotlin`) | TLS with CA pinning |
| PHP | [`vazi/vazi-php` on Packagist](https://packagist.org/packages/vazi/vazi-php) (`sdk/php`) | TLS with CA pinning |
| Swift | `sdk/swift` | TLS with CA pinning |
| Dart | [`vazi` on pub.dev](https://pub.dev/packages/vazi) (`sdk/dart`) | TLS with CA pinning |
| .NET | `sdk/dotnet` | ADO.NET provider included |
| JDBC driver | `io.github.ibrahim35pe:vazi-jdbc` on Maven Central (`drivers/jdbc`) | Standard JDBC access |
| ODBC driver | `drivers/odbc` | Native C driver over VZP/1 |

**Framework integrations**, tested against a real server: Express,
Fastify, Drizzle, GraphQL and Prisma (schema generator + runtime
adapter) for TypeScript; SQLAlchemy, Flask, FastAPI, Django and DB-API
for Python. See [docs/INTEGRATIONS.md](docs/INTEGRATIONS.md).

## Built on Vazi

- **«متجر فازي» — an Arabic e-commerce store** running on embedded Vazi
  inside an Android app: Arabic RTL storefront, Arabic full-text
  search, cart, cash-on-delivery orders, customer accounts by phone,
  admin panel, stock deducted inside MVCC transactions, and a live
  schema-evolution demo — orders placed on the phone, visible in admin.
- **صيّاد النجوم (Star Hunter)** — [`examples/demo-game/`](examples/demo-game/),
  a playable Arabic RTL web game whose players, scores and leaderboard
  live in Vazi through the TypeScript SDK, with live in-page schema
  evolution (`score BIGINT` → `points DECIMAL(12,2) + league + level`)
  while an old V1-pinned client keeps working on the same rows. One
  command: `bash examples/demo-game/run.sh`.
- Runnable quickstarts and examples for Rust, TypeScript and Python in
  [`examples/`](examples/), indexed in
  [docs/EXAMPLES.md](docs/EXAMPLES.md).

## Measured performance

Measured on the build machine with release binaries; methodology in
[docs/BENCHMARKING.md](docs/BENCHMARKING.md) and full comparison data in
[docs/PERFORMANCE_BENCHMARKS_2026-12-21.md](docs/PERFORMANCE_BENCHMARKS_2026-12-21.md).

| Metric | Measured |
|---|---|
| Point read p50 / p95 (primary key) | 11.8 µs / **14.2 µs** |
| Point write p50 / p95 (autocommit + fsync) | 136 µs / 168 µs |
| Single-row transaction throughput | **~14,928 txn/s** |
| Compatibility projection overhead (pinned-old read) | **+13.2%** vs new-revision read |
| Parallel scan/aggregation speedup (200k rows, 4 CPUs) | **1.4–2.8×** |
| Vector ANN recall@10 (IVF) | **0.970** |
| Resident memory at 1M rows (lazy versions) | **540 MiB** |
| 100k-row database reopen | **1.7 s** |
| 10,000,000-row load (GitHub Actions) | completed, 4,725 MiB on disk |

Correctness is exercised continuously: the full Rust test suite,
per-SDK conformance, fault-injection and soak harnesses
([benchmarks/FAULT_RESULTS.md](benchmarks/FAULT_RESULTS.md),
[benchmarks/SOAK_RESULTS.md](benchmarks/SOAK_RESULTS.md)), and a
deterministic mutation-fuzz harness over the SQL parser, VZP/1 frames,
record encoding and WAL codec ([fuzz/README.md](fuzz/README.md)) —
with `cargo audit` clean across the dependency tree.

## Architecture

<p align="center">
  <img src="docs/assets/architecture.png" alt="Vazi DB architecture" width="49%">
  <img src="docs/assets/migration-lifecycle.png" alt="Migration lifecycle" width="49%">
</p>

<p align="center">
  <img src="docs/assets/vazi-5-architecture-en-image.jpg" alt="Vazi DB architecture infographic" width="49%">
  <img src="docs/assets/vazi-5-architecture-ar-image.jpg" alt="صورة معمارية قاعدة فازي" width="49%">
</p>

Every layer is Vazi's own code, organized as 17 published crates:

| Layer | Crates |
|---|---|
| Foundations | `vazi-core`, `vazi-types`, `vazi-crypto` |
| Storage | `vazi-wal`, `vazi-storage`, `vazi-catalog` |
| Schema & evolution | `vazi-schema`, `vazi-transform`, `vazi-evolution` |
| Transactions & SQL | `vazi-txn`, `vazi-sql` |
| Protocol & server | `vazi-protocol`, `vazi-server` |
| Distributed | `vazi-consensus` (Raft), `vazi-cluster` (sharding) |
| Tools & SDK | `vazi-cli`, `vazi-rs` |

Migrations move through a persisted, auditable lifecycle — validate,
plan, stage, serve both revisions, drain, retire — with rollback
through verified inverse transforms. Deep dive:
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Documentation

**Start here**

| Document | Contents |
|---|---|
| [INSTALL.md](INSTALL.md) | Install and run: Linux, Windows PowerShell/WSL, macOS, Termux |
| [docs/GLOSSARY.md](docs/GLOSSARY.md) | Terms in plain English + Arabic |
| [docs/EXAMPLES.md](docs/EXAMPLES.md) | Runnable examples: game, quickstart, SDKs, integrations |
| [docs/SCHEMA_EVOLUTION.md](docs/SCHEMA_EVOLUTION.md) | Revisions, stable identity, transforms, rename walkthrough |
| [docs/MIGRATION_EXAMPLES.md](docs/MIGRATION_EXAMPLES.md) | Migration manifests and lifecycle walkthroughs |
| [docs/EVOLUTION_FABRIC.md](docs/EVOLUTION_FABRIC.md) | Compatibility Fabric, Verified Evolution Gate, Privacy Data Twin, Coordinator |

**Guides**

| Document | Contents |
|---|---|
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | Layers, crate map, request flow |
| [docs/SQL_REFERENCE.md](docs/SQL_REFERENCE.md) | SQL surface and semantic types |
| [docs/MEDIA_STORAGE.md](docs/MEDIA_STORAGE.md) | Images/audio/video in the database, streaming blobs |
| [docs/EMBEDDED.md](docs/EMBEDDED.md) | The same engine in-process |
| [docs/SECURITY_GUIDE.md](docs/SECURITY_GUIDE.md) | Users, grants, TLS, encryption, audit |
| [docs/OPERATIONS.md](docs/OPERATIONS.md) | Running, backup/restore/PITR, crash recovery |
| [docs/OBSERVABILITY.md](docs/OBSERVABILITY.md) | Health, metrics, diagnostics, slow queries |
| [docs/REPLICATION.md](docs/REPLICATION.md) · [docs/CONSENSUS_HA.md](docs/CONSENSUS_HA.md) | Replication and Raft consensus |
| [docs/SHARDING_MULTI_DB_POOLING.md](docs/SHARDING_MULTI_DB_POOLING.md) | Sharding, multi-database, pooling |
| [docs/CROSS_SHARD_2PC_2026-12-22.md](docs/CROSS_SHARD_2PC_2026-12-22.md) | Cross-shard two-phase commit |
| [docs/PARALLEL_QUERY.md](docs/PARALLEL_QUERY.md) | Parallel scans and aggregations |
| [docs/UNIFIED_MULTIMODEL.md](docs/UNIFIED_MULTIMODEL.md) | Vector, graph, time-series and document models |
| [docs/INTEGRATIONS.md](docs/INTEGRATIONS.md) | SDK, driver and framework integration matrix |
| [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md) | Troubleshooting and FAQ |

**Reference**

| Document | Contents |
|---|---|
| [docs/VZP_PROTOCOL.md](docs/VZP_PROTOCOL.md) | Native VZP/1 wire protocol |
| [docs/HTTP_API.md](docs/HTTP_API.md) · [docs/openapi.yaml](docs/openapi.yaml) | REST + WebSocket API |
| [docs/PG_COMPATIBILITY.md](docs/PG_COMPATIBILITY.md) | PostgreSQL-wire frontend |
| [docs/STORAGE_FORMAT.md](docs/STORAGE_FORMAT.md) | Pages, WAL and on-disk format |
| [docs/DEVELOPER_TOOLS.md](docs/DEVELOPER_TOOLS.md) | Code generation, import, project generator |
| [docs/BENCHMARKING.md](docs/BENCHMARKING.md) | Benchmark methodology, soak and fault harnesses |
| [SPEC.md](SPEC.md) | Engineering specification summary |
| [CHANGELOG.md](CHANGELOG.md) · [CONTRIBUTING.md](CONTRIBUTING.md) · [SECURITY.md](SECURITY.md) | Changes, contribution rules, security policy |

## Licence

Apache-2.0 — see [LICENSE](LICENSE).
