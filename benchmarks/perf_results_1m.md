# VAZI-DB performance suite (measured, this run only)

- date_utc: 2026-12-21T01:19:36.228891+00:00
- host: Linux-7.0.0-58-generic-x86_64-with-glibc2.39 (htch-runtime)
- cpu: AMD EPYC 9D25 126-Core Processor | cores visible: 4 | RAM: 8189768 kB (available at start: 5273704 kB)
- load_avg at start: [0.87451171875, 1.04736328125, 1.16748046875] (shared VM — other work may be running)
- python 3.12.3 | sqlite 3.45.1 | postgres psql (PostgreSQL) 16.16 (Ubuntu 16.16-0ubuntu0.24.04.1)
- git rev: c14e070 (dirty files: 7)
- workdir: /home/hatch/workspace/evora-db/benchmarks/.perf-work (filesystem: btrfs)
- vazi cli: /home/hatch/workspace/evora-db/target/release/vazi (14954352 bytes, mtime 2026-12-20T23:47:06.805552+00:00)
- vazi server: /home/hatch/workspace/evora-db/target/release/vazi-server (13178864 bytes, mtime 2026-12-20T23:46:57.055552+00:00)
- vazi embedded: /home/hatch/workspace/evora-db/target/release/examples/perf_suite (6604072 bytes, mtime 2026-12-21T01:10:47.775025+00:00)
- scales: [1000000] | engines: ['sqlite', 'postgres', 'vazi-embedded']

## Checksum verification (after load, before mutations)

### scale 1,000,000: MATCH
expected count=1,000,000 sum(amount)=49,999,500,000

| engine | checksum_count | checksum_sum |
|---|---:|---:|
| sqlite | 1,000,000 | 49,999,500,000 |
| postgres | 1,000,000 | 49,999,500,000 |
| vazi-embedded | 1,000,000 | 49,999,500,000 |

all engines with a meta record agree with each other and with the analytic expected checksum

## Scale 1,000,000 rows

| workload | ops | sqlite ops/s | sqlite p50/p95/p99 µs | postgres ops/s | postgres p50/p95/p99 µs | vazi-embedded ops/s | vazi-embedded p50/p95/p99 µs |
|---|---:|---:|---|---:|---|---:|---|
| load_batch_insert | 1,000,000 | 50,050 | —/—/— | 44,960 | —/—/— | 6,017 | —/—/— |
| index_build | 1 | 3 | 318,193/318,193/318,193 | 2 | 550,981/550,981/550,981 | 0 | 3,432,217/3,432,217/3,432,217 |
| point_read_pk | 5,000 | 105,710 | 8/12/20 | 35,353 | 22/29/39 | 40,252 | 23/32/54 |
| index_scan_grp_count | 200 | 3,116 | 272/519/539 | 164 | 5,847/6,338/7,065 | 38 | 25,793/33,482/36,380 |
| range_scan_1000 | 30 | 1,624 | 563/1,188/1,334 | 740 | 321/378/1,215 | 379 | 2,524/2,860/3,172 |
| group_by | 10 | 1 | 1,240,227/1,301,779/1,301,779 | 9 | 101,871/150,562/150,562 | 1 | 1,347,895/1,559,417/1,559,417 |
| join_group_by | 10 | 2 | 424,500/442,204/442,204 | 6 | 179,621/262,993/262,993 | 0 | 2,219,417/2,540,502/2,540,502 |
| mixed_90r_10w | 2,000 | 461 | 10/21,267/27,418 | 451 | 25/11,399/39,340 | 239 | 33/44,222/56,184 |
| concurrent_readers_4 | 8,000 | 41,881 | 58/168/234 | 71,510 | 16/21/32 | 20,371 | 54/83/106 |
| concurrent_writers_4 | 1,000 | 76 | 10,324/25,605/48,627 | 118 | 21,048/79,228/94,891 | 33 | 89,600/219,042/245,456 |
| concurrent_mixed_2r2w | 4,500 | 581 | 10/10,794/24,371 | 644 | 25/20,617/46,193 | 331 | 21/70,291/109,668 |
| point_update_autocommit | 500 | 55 | 18,547/31,111/62,708 | 68 | 10,890/25,943/41,364 | 33 | 24,431/54,611/65,054 |
| txn_1row | 200 | 70 | 10,658/24,896/45,609 | 87 | 10,932/12,687/15,347 | 47 | 20,308/22,816/64,142 |
| txn_10row | 100 | 87 | 10,745/11,651/29,247 | 91 | 10,285/11,045/12,844 | 45 | 20,771/26,621/64,522 |
| recovery_reopen | 1 | 224 | 4,457/4,457/4,457 | 0 | 2,800,182/2,800,182/2,800,182 | 0 | 36,787,446/36,787,446/36,787,446 |

### Meta (RSS / disk / recovery / checksum)

| engine | rss_kb | rss_peak_kb | disk_bytes | recovery_ms | checksum_count | checksum_sum |
|---|---:|---:|---:|---:|---:|---:|
| sqlite | 54,460 | 65,476 | 53,850,112 | 4.5 | 1,000,000 | 49,999,500,000 |
| postgres | 71,180 | 71,224 | 105,864,215 | 2,800.2 | 1,000,000 | 49,999,500,000 |
| vazi-embedded | 2,942,332 | 4,863,656 | 730,536,126 | 36,787.4 | 1,000,000 | 49,999,500,000 |

- sqlite meta notes: rss_kb = Python process VmRSS after load; rss_peak_kb = ru_maxrss of the whole perf_suite process (cumulative, includes interpreter and any engines run before sqlite); pragmas={'journal_mode': 'wal', 'synchronous': 2, 'page_size': 4096, 'cache_size': -2000, 'busy_timeout': 30000}
- postgres meta notes: rss = sum of VmRSS over postmaster process tree before restart; rss_peak = sum of VmHWM (upper bound, peaks may not coincide); disk_bytes = pg_database_size('bench'); whole cluster dir (incl. system catalogs + WAL) = 314009256 bytes; settings fsync/synchronous_commit/shared_buffers/version=on|on|128MB|16.16 (Ubuntu 16.16-0ubuntu0.24.04.1); ANALYZE run untimed after index build; cluster location: --pg-workdir /home/hatch/workspace/evora-db/benchmarks/.perf-pg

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
