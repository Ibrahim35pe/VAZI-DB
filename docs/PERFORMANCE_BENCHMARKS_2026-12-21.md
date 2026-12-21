# VAZI-DB Performance Benchmarks — 2026-12-21 (Phase 4)

Measured numbers only, from this run, on this machine. Nothing here is
estimated from other hardware or other databases' published figures.
Raw outputs: `benchmarks/perf_results_100k.json` (+ `_pg.json`, the
PostgreSQL-on-btrfs rerun explained below), `perf_results_1m.json`,
`perf_results_10m.json`, `perf_results_100k_vazi_after.json`, with
matching `.md` renderings.

## Environment

- Shared VM: AMD EPYC 9D25, 4 vCPU visible, 8 GiB RAM, btrfs on
  `/home/hatch` (compress-force=zstd:3, ssd, discard=async), Linux
  7.0.0-58. Load average ≈0.9–1.2 at run starts. Other work may have
  run concurrently: treat numbers as order-of-magnitude, not a
  publishable competitive claim. Single run per workload (no
  repeats/median) — `benchmarks/compare_sqlite.py` is the repeated
  AB/BA variant for the server-vs-SQLite pair.
- VAZI at git `c14e070` (Phase 3) for the main tables; release builds.
  One index-maintenance fix landed after the main runs (see
  "Fix applied"); its before/after is reported separately and the
  main tables are the pre-fix numbers.
- SQLite 3.45.1 embedded (Python stdlib), WAL + `synchronous=FULL`.
- PostgreSQL 16.16, installed for this phase via apt
  (`postgresql-16`), defaults except bench cluster location:
  `fsync=on`, `synchronous_commit=on`, `shared_buffers=128MB`
  (verified via SHOW). Driven by pgbench (prepared, `--log`) and psql.
- VAZI embedded: `crates/vazi-sql/examples/perf_suite.rs` (in-process).
  VAZI server: release `vazi-server` on loopback via Python SDK/VZP,
  100k scale only, bench-only rate-limit/PBKDF2 settings (setup auth
  only, as in docs/BENCHMARKING.md).

### Filesystem fairness note (PostgreSQL 100k)

The first 100k run placed the PostgreSQL cluster on overlayfs
(`fsync=volatile`) because the `postgres` user could not traverse the
workspace path; its write numbers there (e.g. point update p50 28 µs)
are **not comparable** and are discarded. PostgreSQL was rerun alone
at 100k with the cluster on the same btrfs volume
(`--pg-workdir …/benchmarks/.perf-pg`, traverse-only permission,
reverted after the phase); the 100k PostgreSQL column below is that
rerun. 1M/10M PostgreSQL ran on btrfs from the start.

## Methodology

Identical deterministic dataset and SQL on every engine:
`items(id PK, grp=id%100, label='value-{id}', amount=(id*7)%100000)`,
`grps` 100 rows, index on `grp` built after load. Checksum
(count + SUM(amount)) verified equal across engines and against the
analytic value at every scale before mutations: MATCH at 100k
(4 engines), 1M (3 engines), 10M (SQLite+PostgreSQL; VAZI aborted,
below).

Workloads (ops): load_batch_insert (1000-row INSERT/txn, ops=rows),
index_build, point_read_pk (5000; 2000 at 10M), index_scan_grp_count
(200× COUNT WHERE grp=?), range_scan_1000 (30×1000 rows), group_by /
join_group_by (20 reps ≤200k, 10 at 1M, 3 at 10M), mixed_90r_10w
(2000), concurrent_readers_4 (4×2000), concurrent_writers_4 (4×250
autocommit updates, disjoint ranges), concurrent_mixed_2r2w
(2×2000 reads + 2×250 writes), point_update_autocommit (500),
txn_1row (200), txn_10row (100), recovery_reopen (clean close/reopen
+ COUNT — not crash recovery). Latencies are per-operation
p50/p95/p99. Durability matched: fsync per commit on all engines.

Category labels: sqlite + vazi-embedded are in-process;
postgres (unix socket + pgbench) and vazi-server (loopback TCP + SDK)
include transport/client overhead. Fair pairs are
embedded-vs-embedded and server-vs-server. SQLite numbers include
Python call overhead and the GIL in concurrent workloads (its
concurrent-reader number is a client floor, not an engine ceiling).
PostgreSQL load includes Python row generation + psql pipe; its
mixed workload is an expected 90/10 (pgbench script weights), and
ANALYZE runs untimed after its index build. RSS definitions differ
per engine (see raw `.md` notes); compare with care.

Reproduce:

```bash
export PATH=$HOME/.cargo/bin:$PATH
cargo build --release -p vazi-cli -p vazi-server -p vazi-sql --example perf_suite
python3 benchmarks/perf_suite.py --scales 100000 \
  --engines sqlite,postgres,vazi-embedded,vazi-server --skip-build \
  --pg-workdir /abs/path/on/same/disk/postgres-can-traverse \
  --rss-limit-kb 3000000 \
  --json benchmarks/perf_results_100k.json --md benchmarks/perf_results_100k.md
python3 benchmarks/perf_suite.py --scales 1000000,10000000 \
  --engines sqlite,postgres,vazi-embedded --skip-build \
  --pg-workdir /abs/path/on/same/disk/postgres-can-traverse \
  --rss-limit-kb 4200000 --json out.json --md out.md
./benchmarks/postgres_bench.sh   # PostgreSQL+SQLite only, when PG exists
```

`--rss-limit-kb` arms the embedded suite's RSS guard: exceeding it
aborts the load with an explicit `aborted` record instead of OOMing
the host. Data directories must be on a real disk, never tmpfs.

## Results — 100,000 rows (ops/s; p50 µs in parentheses where useful)

| workload | sqlite emb | postgres srv | vazi emb | vazi srv |
|---|---:|---:|---:|---:|
| load_batch_insert | 33,915 | 57,741 | 6,691 | 5,541 |
| index_build (s) | 0.061 | 0.106 | 0.253 | — |
| point_read_pk | 157,657 (6) | 42,985 (16) | 59,712 (16) | 12,900 (74) |
| index_scan_grp_count | 34,325 (28) | 1,859 (373) | 598 (1,663) | — |
| range_scan_1000 | 1,802 (538) | 797 (259) | 352 (2,712) | 124 (7,870) |
| group_by | 9 (108,042) | 67 (13,275) | 8 (114,338) | 10 (89,076) |
| join_group_by | 24 (40,835) | 46 (20,361) | 5 (193,714) | 5 (154,613) |
| mixed_90r_10w | 526 | 831 | 383 | — |
| concurrent_readers_4 | 34,938 | 74,057 | 37,011 | — |
| concurrent_writers_4 | 62 | 130 | 32 | — |
| concurrent_mixed_2r2w | 591 | 683 | 319 | — |
| point_update_autocommit | 71 (10,650) | 89 (9,773) | 31 (26,334) | 25 (42,736) |
| txn_1row | 63 (10,439) | 46 (21,403) | 34 (20,792) | 32 (22,128) |
| txn_10row | 85 | 88 | 32 | — |
| recovery_reopen (s) | 0.001 | 3.27 | 3.17 | — |
| RSS after load (MiB) | 44 | 69 | 353 | 804 (end) |
| disk (MiB) | 5.1 | 17.1 (db) | 72.9 | 69.4 |

Full p50/p95/p99 per workload: `benchmarks/perf_results_100k.md` and
`perf_results_100k_pg.md`.

## Results — 1,000,000 rows (ops/s)

| workload | sqlite emb | postgres srv | vazi emb |
|---|---:|---:|---:|
| load_batch_insert | 50,050 | 44,960 | 6,017 |
| index_build (s) | 0.32 | 0.55 | 3.43 |
| point_read_pk | 105,710 | 35,353 | 40,252 |
| index_scan_grp_count | 3,116 | 164 | 38 |
| range_scan_1000 | 1,624 | 740 | 379 |
| group_by | ~1 (p50 1.24 s) | 9 (p50 0.10 s) | ~1 (p50 1.35 s) |
| join_group_by | 2 (p50 0.42 s) | 6 (p50 0.18 s) | 0.4 (p50 2.22 s) |
| mixed_90r_10w | 461 | 451 | 239 |
| concurrent_readers_4 | 41,881 | 71,510 | 20,371 |
| concurrent_writers_4 | 76 | 118 | 33 |
| concurrent_mixed_2r2w | 581 | 644 | 331 |
| point_update_autocommit | 55 | 68 | 33 |
| txn_1row | 70 | 87 | 47 |
| txn_10row | 87 | 91 | 45 |
| recovery_reopen (s) | 0.004 | 2.80 | 36.8 |
| RSS after load / peak (MiB) | 53 / 64 | 69 / 70 | 2,873 / 4,749 |
| disk (MiB) | 51 | 101 (db) | 697 |

## Results — 10,000,000 rows

**VAZI embedded could not complete this scale on this machine.**
Load aborted by the RSS guard after 1,460,000 rows at RSS
4,202,540 KiB (limit 4,200,000 KiB). Measured RSS growth is
≈2.9 KiB/row after load (361 MiB @100k, 2,873 MiB @1M), so 10M rows
would need ≈29 GiB — an extrapolation from the two measured points,
labelled as such, not a measurement. No 10M VAZI numbers exist and
none are estimated in the tables. This is the Phase-2 known ceiling
(versions resident in RAM) made concrete: it is the single largest
gap vs the comparators.

SQLite and PostgreSQL completed 10M: load 54,506 / 49,550 rows/s;
point_read 95,302 / 22,117 ops/s; group_by p50 13.8 s / 1.0 s;
join p50 4.9 s / 1.6 s; recovery 0.03 s / 2.3 s; RSS 55 / 230 MiB;
disk 536 / 940 MiB. Full table: `benchmarks/perf_results_10m.md`.

## Where VAZI stands (honest reading)

Ahead / competitive:
- Point reads embedded (59.7k @100k, 40.3k @1M ops/s, p50 16–23 µs)
  beat PostgreSQL-over-socket and are within ~2.6× of SQLite
  in-process. Server-mode point read 12.9k ops/s is respectable
  loopback+SDK overhead.
- group_by is at SQLite's level (both ~8–9 q/s @100k, p50 ~1.3 s
  @1M); PostgreSQL is ~8–13× faster (parallel hash aggregate).
- Write/txn throughput is fsync-bound for everyone on this disk
  (~10–30 ms/commit): VAZI 31–47/s vs SQLite 55–87/s and PostgreSQL
  46–130/s — same order of magnitude, roughly 2× behind, consistent
  with extra fsyncs per commit (WAL + change-log segment, Phase-2
  finding).

Behind, by a lot:
- **Memory**: ~2.9 KiB/row resident; 10M rows impossible here.
  Comparators: tens of MiB RSS at any scale.
- **Disk**: 697 MiB @1M vs SQLite 51 MiB (13.6×) and PostgreSQL
  101 MiB — triple write (WAL/heap/change-log) + record encoding.
- **Load**: 6.0–6.7k rows/s vs 34–58k — 5–9× behind.
- **Recovery/reopen**: 3.2 s @100k, 36.8 s @1M (full version-chain +
  index rebuild in RAM) vs SQLite ~ms, PostgreSQL ~3 s (process
  restart).
- **Index count scan**: 598/s @100k, 38/s @1M vs SQLite 34k/3.1k
  (index-only) — VAZI materializes matching rows.
- **Join**: p50 194 ms @100k / 2.22 s @1M, ~5× behind SQLite,
  ~10× behind PostgreSQL.
- **Concurrent readers scale negatively**: 4 readers 37k/20k ops/s
  vs single reader 60k/40k — read-path lock contention; PostgreSQL
  scales to 71–74k.
- Range scan ~4–5× behind SQLite embedded.

## Fix applied in this phase

Index maintenance in `publish_commit` cloned the whole posting list
per write and re-inserted it (O(list) allocation per write on
low-cardinality keys), and re-scanned/cloned the index registry for
every row of a commit. Fixed additively: `BPlusTree::get_mut`
(new API + unit test) with in-place posting-list updates in
`vazi-txn`, and per-table index-def caching per commit. No format,
API, or semantics change.

Before/after, vazi-embedded 100k rerun
(`perf_results_100k_vazi_after.md`): load 6,691 → 7,223 rows/s,
concurrent_writers_4 32 → 34 ops/s, point_update 31 → 29 ops/s,
txn_1row 34 → 27 ops/s. **Within run-to-run/fsync noise: no
measurable improvement is claimed at this scale** — commit latency
is fsync-dominated here. The fix removes a real O(n) allocation that
grows with posting-list length; proving its effect needs a
write-heavy indexed workload on a disk where fsync does not mask it.

## Recommendations (ranked)

1. **Lazy versions via buffer pool** (Phase-2 design): metadata-only
   RAM. Unblocks 10M+, recovery time, and RSS — the top gap.
2. **Merge change-log persistence into the data storage transaction**
   (one fsync per commit instead of two+): expected ~2× write/txn
   throughput; also cuts load time and disk.
3. **Group-commit coalescing for SQL committers** (storage
   `commit_batch` exists, no production caller): concurrent-writer
   throughput without weakening durability.
4. **Index-only count / covering-index path** and avoiding Record
   clones in scans: index_scan_grp_count and range/group paths.
5. **Read-path contention**: profile why 4 readers < 1 reader
   (RwLock + session/catalog locks); shard or epoch-based reads.
6. **Join/aggregate execution**: hash-join build side and parallel
   aggregate actually engaging at these sizes; compare plans vs the
   measured 5–10× gap.
7. **Record encoding / disk bloat**: 119 B MVCC overhead per version
   + triple write; needs the format/downgrade decision from Phase 2.
8. **Checkpointed index/version snapshots** so reopen is not a full
   rebuild (36.8 s @1M).

## Not measured / limits

- No 10M VAZI numbers (aborted, above). No VAZI server at 1M/10M.
- No crash/power-loss recovery timing (clean restart only); fault
  behaviour is covered by the Phase-1 fault tests, not here.
- No multi-host/distributed benchmark (Phase-3 proof is single-host;
  see docs/MULTI_HOST_TEST_PLAN.md).
- Single run per workload on a shared VM; no dedicated-hardware,
  production-data-shape, or long-soak claims.
- PostgreSQL defaults (128MB shared_buffers) on an 8 GiB VM; tuned
  PostgreSQL would differ. SQLite cache left at default 2 MiB.
