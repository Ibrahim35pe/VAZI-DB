# VAZI-DB performance suite (measured, this run only)

- date_utc: 2026-12-21T01:42:21.238605+00:00
- host: Linux-7.0.0-58-generic-x86_64-with-glibc2.39 (htch-runtime)
- cpu: AMD EPYC 9D25 126-Core Processor | cores visible: 4 | RAM: 8189768 kB (available at start: 5928804 kB)
- load_avg at start: [0.51806640625, 0.90625, 1.02685546875] (shared VM — other work may be running)
- python 3.12.3 | sqlite 3.45.1 | postgres psql (PostgreSQL) 16.16 (Ubuntu 16.16-0ubuntu0.24.04.1)
- git rev: c14e070 (dirty files: 13)
- workdir: /home/hatch/workspace/evora-db/benchmarks/.perf-work (filesystem: btrfs)
- vazi cli: /home/hatch/workspace/evora-db/target/release/vazi (14954352 bytes, mtime 2026-12-20T23:47:06.805552+00:00)
- vazi server: /home/hatch/workspace/evora-db/target/release/vazi-server (13178864 bytes, mtime 2026-12-20T23:46:57.055552+00:00)
- vazi embedded: /home/hatch/workspace/evora-db/target/release/examples/perf_suite (6608448 bytes, mtime 2026-12-21T01:42:19.157017+00:00)
- scales: [100000] | engines: ['vazi-embedded']

## Checksum verification (after load, before mutations)

### scale 100,000: MATCH
expected count=100,000 sum(amount)=4,999,950,000

| engine | checksum_count | checksum_sum |
|---|---:|---:|
| vazi-embedded | 100,000 | 4,999,950,000 |

all engines with a meta record agree with each other and with the analytic expected checksum

## Scale 100,000 rows

| workload | ops | vazi-embedded ops/s | vazi-embedded p50/p95/p99 µs |
|---|---:|---:|---|
| load_batch_insert | 100,000 | 7,223 | —/—/— |
| index_build | 1 | 3 | 382,638/382,638/382,638 |
| point_read_pk | 5,000 | 59,973 | 16/23/27 |
| index_scan_grp_count | 200 | 588 | 1,657/2,044/2,112 |
| range_scan_1000 | 30 | 361 | 2,610/3,942/4,025 |
| group_by | 20 | 8 | 114,106/186,555/200,897 |
| join_group_by | 20 | 6 | 171,503/202,779/209,145 |
| mixed_90r_10w | 2,000 | 312 | 27/20,820/52,566 |
| concurrent_readers_4 | 8,000 | 43,754 | 24/50/65 |
| concurrent_writers_4 | 1,000 | 34 | 86,420/211,555/254,412 |
| concurrent_mixed_2r2w | 4,500 | 288 | 21/80,366/144,665 |
| point_update_autocommit | 500 | 29 | 21,958/59,060/164,476 |
| txn_1row | 200 | 27 | 41,848/51,623/80,597 |
| txn_10row | 100 | 34 | 21,740/44,023/61,808 |
| recovery_reopen | 1 | 0 | 3,035,353/3,035,353/3,035,353 |

### Meta (RSS / disk / recovery / checksum)

| engine | rss_kb | rss_peak_kb | disk_bytes | recovery_ms | checksum_count | checksum_sum |
|---|---:|---:|---:|---:|---:|---:|
| vazi-embedded | 360,584 | 603,632 | 76,398,484 | 3,035.4 | 100,000 | 4,999,950,000 |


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
