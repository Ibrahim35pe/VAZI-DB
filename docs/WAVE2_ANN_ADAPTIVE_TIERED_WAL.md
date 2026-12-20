# Wave 2C: Vector ANN, Adaptive Indexing, Tiered Storage, WAL Reduction

## Vector ANN (IVF)

`vector_search(...)` remains exact. Approximate search is opt-in:

```sql
CREATE INDEX items_emb_ivf ON items USING ivfflat (embedding)
  WITH (lists = 32, metric = 'l2');
SELECT id, distance FROM vector_search_ann('items', 'embedding', '[...]', 10, 'l2', 8);
-- equivalent: vector_search('items', 'embedding', '[...]', 10, 'l2', 8)
```

- IVF inverted lists; centroids come from the persisted vector-index
  definition when present, otherwise deterministic-seed k-means++
  training (bounded sample) persisted with the assignments.
- Assignments (list -> row ids) persist as an engine blob stamped with
  commit sequence + row count. Any committed write makes them stale;
  the next ANN search rebuilds before probing, so insert/update/delete
  are always reflected. Own uncommitted writes are unioned directly.
- Candidates from the `nprobe` nearest lists are re-ranked exactly;
  RLS and grants apply as in exact search. The result label reports
  `lists`, `nprobe`, and candidates examined. Default `nprobe` is
  `max(1, lists/4)`; `nprobe = lists` is exact.
- Measured (debug build, synthetic clustered data, 20,000 vectors,
  dim 32, 64 clusters, lists=64): recall@10 = 0.566 @ nprobe=1,
  0.884 @ 4, **0.970 @ 8** (4,241 candidates/query), 0.996 @ 16.
  ANN latency at nprobe=8 was roughly 6x lower than exact scan in the
  same debug build. Recall is data-dependent; uniform random vectors
  recall poorly at small nprobe — that is inherent to IVF.

## Adaptive indexing

Workload tracking (predicate/join/ORDER BY columns, bounded) is always
on and read-only. Recommendations:
`VaziDb::adaptive_recommendations(&AdaptiveConfig::default())`.

Auto-creation is **off by default** (recommend-only). Enable per
session:

```sql
SET adaptive_indexing = on;
SET adaptive_index_threshold = 20;  -- weighted score (eq=3, range/join=2, order/predicate=1)
SET adaptive_index_cooldown = 50;   -- observed SELECTs between creations
SET adaptive_index_max = 8;         -- max auto-created indexes
SET adaptive_index_min_rows = 100;  -- minimum table size
```

Auto indexes are ordinary indexes named `vazi_auto_<table>_<column>`,
created only outside explicit transactions; the planner uses them
(EXPLAIN shows the scan) and `DROP INDEX` removes them. Advisor
failures never fail the user statement (`VaziDb::adaptive_stats`).

## Tiered storage (hot / warm / cold)

Per-table access recency classifies tables Hot/Warm/Cold
(`TierPolicy`, defaults warm after 1h, cold after 24h). Cold tables'
version records move into compressed segment files under
`<data>/cold/` (LZ77 codec in `vazi-wal::codec`, CRC-verified,
AEAD-sealed when the database is encrypted). Reads decompress
transparently; restart reloads from cold; vacuum promotes.

```rust
let report = db.apply_tier_policy(&TierPolicy::default(), now_secs, false)?;
db.demote_table("archive")?;  db.promote_table("archive")?;
let stats = db.tier_stats();  // cold records/bytes/ratio
```

Nothing moves by itself: demotion/promotion run via
`apply_tier_policy`/explicit calls, or promotion-on-access for
sessions with `SET tiered_storage = on`. Honest limit: MVCC chains
stay in memory in a running server, so demotion saves disk (cold
bytes + reusable heap pages), not chain RAM. Measured: 400 archive
rows, 223,090 -> 64,800 cold bytes (29%); storage-level test
162,790 -> 37,940 (23%).

Crash ordering: segment+manifest fsync before heap-slot removal and
checkpoint (demotion); heap write + page flush before manifest
removal (promotion). Open-time reconciliation drops cold entries
shadowed by the heap or rewritten by WAL replay, so deleted cold
records never resurrect. Encrypt/decrypt/rotate promote cold records
to the heap first so conversion re-seals everything.

## WAL write reduction

- **Frame compression**: Put payloads >= 256 bytes are stored as
  kind-7 compressed frames (LZ77) when that actually shrinks them;
  incompressible payloads stay raw, so the WAL never grows from
  compression. Compression is pre-sealing for encrypted WALs. Old
  WALs replay unchanged; kind-7 frames need this version or newer.
  Disable with `DatabaseConfig::wal_compression = false` /
  `VAZI_WAL_COMPRESSION=off`. Measured: 200 compressible transactions
  118,290 -> 37,085 WAL bytes (-69%); storage test 62,490 -> 21,685.
- **Group commit**: `Database::commit_batch(&[TxnId])` appends all
  Commit frames and fsyncs once for the whole batch (50 transactions:
  1 fsync vs 50). Durability is unchanged. Honest limit: the MVCC
  engine serialises SQL commits under its lock, so concurrent SQL
  committers do not yet coalesce automatically; `commit_batch` is the
  primitive for multi-transaction callers, and SQL commits benefit
  from frame compression today.
- Counters: `VaziDb::wal_stats()` / `Database::wal_stats()`
  (frames, compressed frames, bytes written/saved, fsyncs).
