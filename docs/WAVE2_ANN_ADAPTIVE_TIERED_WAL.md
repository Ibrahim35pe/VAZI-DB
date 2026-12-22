# Vector ANN, adaptive indexing, tiered storage, WAL efficiency

Four engine capabilities for larger, hotter datasets: approximate
nearest-neighbour vector search, workload-driven index
recommendations and creation, hot/warm/cold tiered storage, and a
leaner write-ahead log.

## Vector ANN (IVF)

Exact `vector_search(...)` is always available; approximate search
is opt-in per index:

```sql
CREATE INDEX items_emb_ivf ON items USING ivfflat (embedding)
  WITH (lists = 32, metric = 'l2');
SELECT id, distance FROM vector_search_ann('items', 'embedding', '[...]', 10, 'l2', 8);
-- equivalent: vector_search('items', 'embedding', '[...]', 10, 'l2', 8)
```

- IVF inverted lists with centroids from the persisted index
  definition, or deterministic-seed k-means++ training on a bounded
  sample, persisted with the assignments.
- Assignments persist stamped with commit sequence and row count.
  Any committed write marks them stale and the next ANN search
  rebuilds before probing, so inserts, updates and deletes are always
  reflected; your own uncommitted writes are unioned in directly.
- Candidates from the `nprobe` nearest lists are re-ranked exactly,
  and row-level security and grants apply as in exact search. The
  result reports `lists`, `nprobe` and candidates examined. Default
  `nprobe` is `max(1, lists/4)`; `nprobe = lists` is exact search.
- Measured on synthetic clustered data (20,000 vectors, dim 32, 64
  clusters, lists=64, debug build): recall@10 = 0.566 at nprobe=1,
  0.884 at 4, **0.970 at 8** (4,241 candidates/query), 0.996 at 16,
  with ANN latency at nprobe=8 roughly 6× lower than exact scan in
  the same build. Raise `nprobe` to trade latency for recall.

## Adaptive indexing

Workload tracking (predicate, join and ORDER BY columns, bounded) is
always on and read-only. Ask for recommendations any time:

```rust
let recs = VaziDb::adaptive_recommendations(&AdaptiveConfig::default());
```

Auto-creation is off by default (recommend-only). Enable it per
session:

```sql
SET adaptive_indexing = on;
SET adaptive_index_threshold = 20;  -- weighted score (eq=3, range/join=2, order/predicate=1)
SET adaptive_index_cooldown = 50;   -- observed SELECTs between creations
SET adaptive_index_max = 8;         -- max auto-created indexes
SET adaptive_index_min_rows = 100;  -- minimum table size
```

Auto-created indexes are ordinary indexes named
`vazi_auto_<table>_<column>`, created outside explicit transactions;
the planner uses them (visible in EXPLAIN) and `DROP INDEX` removes
them. Advisor activity never fails a user statement, and
`VaziDb::adaptive_stats` reports what it has done.

## Tiered storage (hot / warm / cold)

Per-table access recency classifies tables Hot, Warm or Cold
(`TierPolicy`, defaults: warm after 1h, cold after 24h). Cold tables'
records move into compressed segment files under `<data>/cold/`
(LZ77, CRC-verified, AEAD-sealed when the database is encrypted).
Reads decompress transparently, restart reloads from cold, and
vacuum promotes.

```rust
let report = db.apply_tier_policy(&TierPolicy::default(), now_secs, false)?;
db.demote_table("archive")?;  db.promote_table("archive")?;
let stats = db.tier_stats();  // cold records/bytes/ratio
```

Movement is explicit and predictable: `apply_tier_policy` or direct
demote/promote calls, plus promotion-on-access for sessions with
`SET tiered_storage = on`. Measured compression: 400 archive rows
from 223,090 to 64,800 cold bytes (29% of original); a storage-level
test measured 162,790 → 37,940 bytes (23%).

Crash ordering is fsync-first in both directions (segment + manifest
before heap-slot removal on demotion; heap write + page flush before
manifest removal on promotion), and open-time reconciliation keeps
heap/WAL state authoritative, so deleted cold records never
resurrect. Encrypt, decrypt and key-rotation promote cold records to
the heap first so conversion re-seals everything.

## WAL write reduction

- **Frame compression.** Put payloads of 256 bytes or more are stored
  as compressed frames (LZ77) when that shrinks them; incompressible
  payloads stay raw, so compression never grows the WAL. Compression
  happens before sealing on encrypted WALs. Measured: 200
  compressible transactions from 118,290 to 37,085 WAL bytes (−69%);
  a storage test measured 62,490 → 21,685 bytes. Disable with
  `DatabaseConfig::wal_compression = false` or
  `VAZI_WAL_COMPRESSION=off`.
- **Group commit.** `Database::commit_batch(&[TxnId])` appends all
  commit frames and fsyncs once for the whole batch — 50 transactions,
  1 fsync instead of 50 — with durability unchanged.
- **Counters.** `VaziDb::wal_stats()` / `Database::wal_stats()`
  report frames, compressed frames, bytes written/saved and fsyncs.
