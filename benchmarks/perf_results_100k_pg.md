# VAZI-DB performance suite (measured, this run only)

- date_utc: 2026-12-21T01:18:45.391772+00:00
- host: Linux-7.0.0-58-generic-x86_64-with-glibc2.39 (htch-runtime)
- cpu: AMD EPYC 9D25 126-Core Processor | cores visible: 4 | RAM: 8189768 kB (available at start: 2504764 kB)
- load_avg at start: [1.06884765625, 1.09765625, 1.19140625] (shared VM — other work may be running)
- python 3.12.3 | sqlite 3.45.1 | postgres psql (PostgreSQL) 16.16 (Ubuntu 16.16-0ubuntu0.24.04.1)
- git rev: c14e070 (dirty files: 7)
- workdir: /home/hatch/workspace/evora-db/benchmarks/.perf-work (filesystem: btrfs)
- vazi cli: /home/hatch/workspace/evora-db/target/release/vazi (14954352 bytes, mtime 2026-12-20T23:47:06.805552+00:00)
- vazi server: /home/hatch/workspace/evora-db/target/release/vazi-server (13178864 bytes, mtime 2026-12-20T23:46:57.055552+00:00)
- vazi embedded: /home/hatch/workspace/evora-db/target/release/examples/perf_suite (6604072 bytes, mtime 2026-12-21T01:10:47.775025+00:00)
- scales: [100000] | engines: ['postgres']

## Checksum verification (after load, before mutations)

### scale 100,000: MATCH
expected count=100,000 sum(amount)=4,999,950,000

| engine | checksum_count | checksum_sum |
|---|---:|---:|
| postgres | 100,000 | 4,999,950,000 |

all engines with a meta record agree with each other and with the analytic expected checksum

## Scale 100,000 rows

| workload | ops | postgres ops/s | postgres p50/p95/p99 µs |
|---|---:|---:|---|
| load_batch_insert | 100,000 | 57,741 | —/—/— |
| index_build | 1 | 9 | 106,394/106,394/106,394 |
| point_read_pk | 5,000 | 42,985 | 16/22/36 |
| index_scan_grp_count | 200 | 1,859 | 373/496/611 |
| range_scan_1000 | 30 | 797 | 259/319/1,167 |
| group_by | 20 | 67 | 13,275/15,246/15,307 |
| join_group_by | 20 | 46 | 20,361/21,553/23,116 |
| mixed_90r_10w | 2,000 | 831 | 19/10,191/14,273 |
| concurrent_readers_4 | 8,000 | 74,057 | 15/38/57 |
| concurrent_writers_4 | 1,000 | 130 | 20,639/58,671/69,757 |
| concurrent_mixed_2r2w | 4,500 | 683 | 18/21,125/43,985 |
| point_update_autocommit | 500 | 89 | 9,773/21,253/25,014 |
| txn_1row | 200 | 46 | 21,403/27,572/32,090 |
| txn_10row | 100 | 88 | 10,367/11,156/16,443 |
| recovery_reopen | 1 | 0 | 3,267,832/3,267,832/3,267,832 |

### Meta (RSS / disk / recovery / checksum)

| engine | rss_kb | rss_peak_kb | disk_bytes | recovery_ms | checksum_count | checksum_sum |
|---|---:|---:|---:|---:|---:|---:|
| postgres | 70,964 | 70,964 | 17,890,327 | 3,267.8 | 100,000 | 4,999,950,000 |

- postgres meta notes: rss = sum of VmRSS over postmaster process tree before restart; rss_peak = sum of VmHWM (upper bound, peaks may not coincide); disk_bytes = pg_database_size('bench'); whole cluster dir (incl. system catalogs + WAL) = 75040420 bytes; settings fsync/synchronous_commit/shared_buffers/version=on|on|128MB|16.16 (Ubuntu 16.16-0ubuntu0.24.04.1); ANALYZE run untimed after index build; cluster location: --pg-workdir /home/hatch/workspace/evora-db/benchmarks/.perf-pg

## Methodology, limits, honest labels

- **Embedded vs server.** sqlite and vazi-embedded run in-process. vazi-server (loopback TCP + Python SDK) and postgres (unix socket + pgbench/psql) are client-server: per-operation numbers include transport/client overhead and must not be compared against embedded numbers as if they were the same category. The fair pairs are embedded-vs-embedded and server-vs-server.
- **Durability.** sqlite: WAL + synchronous=FULL (fsync per commit). postgres: fsync=on + synchronous_commit=on (defaults, verified via SHOW and recorded in its meta notes). vazi: WAL fsync per commit. vazi-server bench-only settings: rate limit raised (default 600/min would throttle the bench) and PBKDF2 lowered for setup auth only; neither changes per-query work.
- **Shared VM.** Load average at start is printed above; other agents/processes may run concurrently. Treat numbers as order-of-magnitude until rerun on a quiet dedicated machine. Single run per workload (no repeats/median) — see benchmarks/compare_sqlite.py for the repeated AB/BA variant.
- **Counts.** point_read_pk 5000 (2000 at >=5M rows), index_scan 200, range 30x1000 rows, group/join 20 reps (<=200k rows) / 10 (<=2M) / 3 above, mixed 2000, readers 4x2000, writers 4x250, mixed-concurrent 2x2000+2x250, point update 500, txn_1row 200, txn_10row 100 — identical to the Rust embedded suite. Deterministic LCG id sequences are shared by sqlite/vazi; pgbench uses its own seeded RNG and its mixed workload is an expected (not exact) 90/10.
- **Client overhead.** sqlite numbers include Python interpreter call overhead and the GIL in concurrent workloads; postgres load includes Python row generation + psql pipe; postgres index_build/recovery include psql/pg_ctl process start. ANALYZE is run untimed after the postgres index build (planner statistics; otherwise autoanalyze timing would be nondeterministic).
- **RSS definitions differ.** vazi-embedded: VmRSS after load / VmHWM peak of its own process. sqlite: Python process VmRSS after load / ru_maxrss peak of the whole suite process (cumulative). postgres: summed VmRSS/VmHWM of the postmaster process tree. vazi-server: server process at end of run. Compare with care.
- **Recovery is a clean close/restart + COUNT(*)**, not crash/power-loss recovery, for every engine.
- **Disk** is measured on the workdir filesystem above (postgres may fall back to /var/lib/postgresql when the postgres user cannot traverse the workdir — see its meta notes; that can be a different filesystem). /tmp is tmpfs on this VM and is never the default.
- Engines that were unavailable/aborted/skipped have **no numbers** in these tables; absence is reported, never estimated from other runs or other machines.
