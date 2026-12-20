# Vazi DB benchmarks — measured results

Environment label: **build VM** (not a production benchmark rig).
- date: 2026-12-19T19:37:26Z
- host: Linux 7.0.0-58-generic x86_64
- cpu: AMD EPYC 9D25 126-Core Processor (4 cores visible)
- rustc: rustc 1.100.1 (20ddd0171 2026-11-25)
- workload: 100000 rows, embedded API, release build, local disk under /tmp/vazi-bench
- reproduce: `./benchmarks/run.sh` (source: `crates/vazi-cli/examples/bench.rs`;
  `VAZI_BENCH_ROWS` / `VAZI_BENCH_DIR` override size/location)

| metric | measured |
|---|---|
| bulk load (100000 rows, 1000/txn) | 19.17 s (5216 rows/s) |
| index build CREATE INDEX grp (100000 rows) | 552.5 ms |
| point read p50 / p95 (PK, n=2000) | 11.8 µs / 14.2 µs |
| point write p50 / p95 (autocommit UPDATE+fsync, n=1000) | 136.1 µs / 168.1 µs |
| range scan 10k rows (avg of 20) | 112.20 ms |
| txn throughput (1-row BEGIN/INSERT/COMMIT, n=500) | 14928 txn/s |
| recovery reopen+count (WAL 43197397 bytes, rows Int64(100500)) | 2004.7 ms |
| compat point read avg rev2 (new) vs rev1 (pinned old, projected) | 10.9 µs vs 12.4 µs (+13.2%) |

Notes (honest):
- Single run on a shared VM; treat as order-of-magnitude, not a
  competitive claim. No comparison against other databases was run.
- fsync on this VM's disk is evidently cheap; point-write/txn numbers
  will be far lower on disks with real fsync latency.
- Compat leg: separate 10k-row products table after a real
  price_cents→Money migration; pinned-old point reads use the PK index
  (untransformed field) + projection of the returned row (+13.2%).
- Benchmarking found and fixed three quadratic paths in Phase 13:
  unique-key check scanned all version chains per insert (now B+Tree
  candidate lookup), heap apply scanned all pages for free space when
  the last page filled (now append-page allocation; delete holes in
  older pages are not reused — documented limit), change-log append
  rewrote the whole log blob (now per-append segment blobs), plus
  per-record page fetch in heap scan (now page-grouped). Before the
  fixes 10k-row bulk load did not finish in 2 minutes and 10k-row
  recovery took ~75 s; after: 1.08 s and 219 ms at 10k rows.

## Phase C: SDK/API throughput (2026-12-19T22:10Z)

Environment: same build VM (AMD EPYC 9D25, 4 cores visible, shared),
release `vazi-server` on loopback, 10,000-row table, Python 3.12 SDK.
Reproduce: `python3 benchmarks/sdk_bench.py` (rate limit raised via
`VAZI_RATE_LIMIT_PER_MINUTE` for the bench only; default is 600/min).
Two runs, ranges shown.

| metric | measured |
|---|---|
| REST point read (sequential, n=2000) | 2,751–3,393 ops/s |
| REST point read (4 threads, n=2000) | 2,302–2,343 ops/s |
| Python SDK VZP point read (1 conn, n=2000) | 16,397–16,488 ops/s |
| Python SDK VZP point read (Pool 4, n=2000) | 4,925–5,242 ops/s |
| Python SDK VZP point write (autocommit+fsync, n=500) | 9,400–10,959 ops/s |
| WS change-feed latency p50 (n=20) | 51.0 ms |

Honest notes:
- VZP is ~5× REST throughput here (binary protocol, no HTTP/JSON).
- Threaded clients are *slower* than sequential in this setup
  (Python GIL + server-side serialization); the Pool's value is
  connection management/rollback-on-return, not raw throughput here.
- WS latency p50 ≈ 51 ms matches the server's change-feed poll
  interval; it is not sub-millisecond push.
- fsync is cheap on this VM; write throughput will drop sharply on
  disks with real fsync latency. Order-of-magnitude only.
