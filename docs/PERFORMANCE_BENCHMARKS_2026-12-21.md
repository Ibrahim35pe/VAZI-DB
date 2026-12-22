# Vazi DB performance benchmarks

Measured numbers from benchmark runs of Vazi DB itself — embedded
(in-process) and server mode. Every figure below comes from an actual
run on the machine described; reproduce them with the commands at the
end.

## Environment

- Shared VM: AMD EPYC 9D25, 4 vCPU visible, 8 GiB RAM, btrfs
  (compress-force=zstd:3, ssd, discard=async), Linux 7.0.0-58.
  Load average ≈0.9–1.2 at run starts; single run per workload.
- Release builds. Embedded mode runs the engine in-process; server
  mode is the release `vazi-server` reached through the Python
  SDK/VZP.
- Durability is on for every workload: fsync per commit.

## Methodology

One deterministic dataset and SQL shape throughout:
`items(id PK, grp=id%100, label='value-{id}', amount=(id*7)%100000)`,
a 100-row `grps` table, and an index on `grp` built after load. The
checksum (count + SUM(amount)) is verified against the analytic value
at every scale before mutations.

Workloads: batched load (1000-row INSERT per transaction), index
build, point reads by primary key, index count scans, 1000-row range
scans, GROUP BY and join+GROUP BY, a 90/10 read/write mix, concurrent
readers/writers (4 threads), autocommit point updates, 1-row and
10-row transactions, and clean close/reopen + COUNT. Latencies are
per-operation p50 where shown.

## Results — 100,000 rows (ops/s; p50 µs in parentheses)

| Workload | Embedded | Server |
|---|---:|---:|
| Load (batched insert, rows/s) | 6,691 | 5,541 |
| Index build (s) | 0.253 | — |
| Point read by PK | 59,712 (16) | 12,900 (74) |
| Index scan count (`grp = ?`) | 598 (1,663) | — |
| Range scan, 1000 rows | 352 (2,712) | 124 (7,870) |
| GROUP BY | 8 (114,338) | 10 (89,076) |
| Join + GROUP BY | 5 (193,714) | 5 (154,613) |
| Mixed 90% read / 10% write | 383 | — |
| Concurrent readers ×4 | 37,011 | — |
| Concurrent writers ×4 | 32 | — |
| Concurrent mixed 2R+2W | 319 | — |
| Point update (autocommit) | 31 (26,334) | 25 (42,736) |
| Transaction, 1 row | 34 (20,792) | 32 (22,128) |
| Transaction, 10 rows | 32 | — |
| Reopen + COUNT (s) | 3.17 | — |
| RSS after load (MiB) | 353 | 804 (end) |
| Disk (MiB) | 72.9 | 69.4 |

A rerun of the embedded 100k suite measured load at 7,223 rows/s,
concurrent writers ×4 at 34 ops/s, point update at 29 ops/s and
1-row transactions at 27 ops/s — the write path is fsync-bound on
this disk (roughly 10–30 ms per durable commit), which is the cost of
acknowledging only after the WAL is on stable storage.

## Results — 1,000,000 rows (embedded, ops/s)

| Workload | Embedded |
|---|---:|
| Load (batched insert, rows/s) | 6,017 |
| Index build (s) | 3.43 |
| Point read by PK | 40,252 |
| Index scan count (`grp = ?`) | 38 |
| Range scan, 1000 rows | 379 |
| GROUP BY | ~1 (p50 1.35 s) |
| Join + GROUP BY | 0.4 (p50 2.22 s) |
| Mixed 90% read / 10% write | 239 |
| Concurrent readers ×4 | 20,371 |
| Concurrent writers ×4 | 33 |
| Concurrent mixed 2R+2W | 331 |
| Point update (autocommit) | 33 |
| Transaction, 1 row | 47 |
| Transaction, 10 rows | 45 |
| Reopen + COUNT (s) | 36.8 |
| RSS after load / peak (MiB) | 2,873 / 4,749 |
| Disk (MiB) | 697 |

With lazy versions enabled, the same suite at 1M rows runs in
540 MiB RSS after load, with point reads at 10,666 ops/s — see the
lazy-versions guide for that configuration's full table.

## Reading the numbers

- Point reads are the fast path: ~60k ops/s embedded at 100k rows
  (p50 16 µs) and ~40k ops/s at 1M rows; server mode adds transport
  and SDK overhead (12.9k ops/s, p50 74 µs).
- Write and transaction throughput is governed by durable-commit
  fsync latency on this disk; batching rows per transaction (the
  load workload) amortises it to thousands of rows per second.
- Aggregation over the full table (GROUP BY) runs at p50 ≈114 ms for
  100k rows embedded.

## Reproduce

```bash
cargo build --release -p vazi-cli -p vazi-server -p vazi-sql --example perf_suite
python3 benchmarks/perf_suite.py --scales 100000 \
  --engines vazi-embedded,vazi-server --skip-build \
  --json benchmarks/perf_results_100k.json --md benchmarks/perf_results_100k.md
python3 benchmarks/perf_suite.py --scales 1000000 \
  --engines vazi-embedded --skip-build \
  --json out.json --md out.md
```

Keep data directories on a real disk for meaningful fsync numbers.
