# VAZI-DB performance suite (measured, this run only)

- date_utc: 2026-12-21T01:27:40.477305+00:00
- host: Linux-7.0.0-58-generic-x86_64-with-glibc2.39 (htch-runtime)
- cpu: AMD EPYC 9D25 126-Core Processor | cores visible: 4 | RAM: 8189768 kB (available at start: 6279956 kB)
- load_avg at start: [1.17333984375, 1.03759765625, 1.10205078125] (shared VM — other work may be running)
- python 3.12.3 | sqlite 3.45.1 | postgres psql (PostgreSQL) 16.16 (Ubuntu 16.16-0ubuntu0.24.04.1)
- git rev: c14e070 (dirty files: 9)
- workdir: /home/hatch/workspace/evora-db/benchmarks/.perf-work (filesystem: btrfs)
- vazi cli: /home/hatch/workspace/evora-db/target/release/vazi (14954352 bytes, mtime 2026-12-20T23:47:06.805552+00:00)
- vazi server: /home/hatch/workspace/evora-db/target/release/vazi-server (13178864 bytes, mtime 2026-12-20T23:46:57.055552+00:00)
- vazi embedded: /home/hatch/workspace/evora-db/target/release/examples/perf_suite (6604072 bytes, mtime 2026-12-21T01:10:47.775025+00:00)
- scales: [10000000] | engines: ['vazi-embedded', 'sqlite', 'postgres']

## Checksum verification (after load, before mutations)

### scale 10,000,000: MATCH
expected count=10,000,000 sum(amount)=499,995,000,000

| engine | checksum_count | checksum_sum |
|---|---:|---:|
| sqlite | 10,000,000 | 499,995,000,000 |
| postgres | 10,000,000 | 499,995,000,000 |

all engines with a meta record agree with each other and with the analytic expected checksum

## Scale 10,000,000 rows

| workload | ops | sqlite ops/s | sqlite p50/p95/p99 µs | postgres ops/s | postgres p50/p95/p99 µs |
|---|---:|---:|---|---:|---|
| load_batch_insert | 10,000,000 | 54,506 | —/—/— | 49,550 | —/—/— |
| index_build | 1 | 0 | 3,373,466/3,373,466/3,373,466 | 0 | 5,240,641/5,240,641/5,240,641 |
| point_read_pk | 2,000 | 95,302 | 10/13/21 | 22,117 | 27/40/77 |
| index_scan_grp_count | 200 | 384 | 2,586/2,664/2,960 | 104 | 9,041/11,432/15,350 |
| range_scan_1000 | 30 | 1,274 | 750/1,065/1,405 | 693 | 331/423/1,631 |
| group_by | 3 | 0 | 13,849,032/14,035,427/14,035,427 | 1 | 994,979/1,006,031/1,006,031 |
| join_group_by | 3 | 0 | 4,852,432/4,995,671/4,995,671 | 1 | 1,635,807/1,676,026/1,676,026 |
| mixed_90r_10w | 2,000 | 899 | 14/10,330/11,138 | 690 | 33/10,348/25,831 |
| concurrent_readers_4 | 8,000 | 46,709 | 56/160/242 | 43,274 | 28/63/98 |
| concurrent_writers_4 | 1,000 | 67 | 10,503/28,198/51,748 | 115 | 21,446/59,858/83,957 |
| concurrent_mixed_2r2w | 4,500 | 590 | 11/10,571/25,248 | 440 | 25/42,902/69,257 |
| point_update_autocommit | 500 | 80 | 10,504/22,001/46,738 | 68 | 10,600/27,941/38,726 |
| txn_1row | 200 | 66 | 10,543/33,802/46,420 | 67 | 10,818/26,235/31,537 |
| txn_10row | 100 | 40 | 27,809/41,868/65,232 | 84 | 11,037/13,550/15,195 |
| recovery_reopen | 1 | 32 | 31,597/31,597/31,597 | 0 | 2,304,337/2,304,337/2,304,337 |

### Meta (RSS / disk / recovery / checksum)

| engine | rss_kb | rss_peak_kb | disk_bytes | recovery_ms | checksum_count | checksum_sum |
|---|---:|---:|---:|---:|---:|---:|
| sqlite | 55,884 | 66,852 | 561,610,752 | 31.6 | 10,000,000 | 499,995,000,000 |
| postgres | 235,872 | 235,872 | 985,005,079 | 2,304.3 | 10,000,000 | 499,995,000,000 |

- sqlite meta notes: rss_kb = Python process VmRSS after load; rss_peak_kb = ru_maxrss of the whole perf_suite process (cumulative, includes interpreter and any engines run before sqlite); pragmas={'journal_mode': 'wal', 'synchronous': 2, 'page_size': 4096, 'cache_size': -2000, 'busy_timeout': 30000}
- postgres meta notes: rss = sum of VmRSS over postmaster process tree before restart; rss_peak = sum of VmHWM (upper bound, peaks may not coincide); disk_bytes = pg_database_size('bench'); whole cluster dir (incl. system catalogs + WAL) = 2065850548 bytes; settings fsync/synchronous_commit/shared_buffers/version=on|on|128MB|16.16 (Ubuntu 16.16-0ubuntu0.24.04.1); ANALYZE run untimed after index build; cluster location: --pg-workdir /home/hatch/workspace/evora-db/benchmarks/.perf-pg

## Unavailable / aborted / skipped / errors

- **vazi-embedded** scale=10000000 [aborted]: RSS limit 4200000 KiB exceeded during load (rows_loaded=1460000, rss_kb=4202540); remaining workloads NOT run and NOT estimated: ['load_batch_insert', 'index_build', 'point_read_pk', 'index_scan_grp_count', 'range_scan_1000', 'group_by', 'join_group_by', 'mixed_90r_10w', 'concurrent_readers_4', 'concurrent_writers_4', 'concurrent_mixed_2r2w', 'point_update_autocommit', 'txn_1row', 'txn_10row', 'recovery_reopen']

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
