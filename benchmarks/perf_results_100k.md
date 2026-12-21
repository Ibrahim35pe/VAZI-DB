# VAZI-DB performance suite (measured, this run only)

- date_utc: 2026-12-21T01:15:11.121336+00:00
- host: Linux-7.0.0-58-generic-x86_64-with-glibc2.39 (htch-runtime)
- cpu: AMD EPYC 9D25 126-Core Processor | cores visible: 4 | RAM: 8189768 kB (available at start: 360464 kB)
- load_avg at start: [0.9287109375, 1.06640625, 1.21728515625] (shared VM — other work may be running)
- python 3.12.3 | sqlite 3.45.1 | postgres psql (PostgreSQL) 16.16 (Ubuntu 16.16-0ubuntu0.24.04.1)
- git rev: c14e070 (dirty files: 3)
- workdir: /home/hatch/workspace/evora-db/benchmarks/.perf-work (filesystem: btrfs)
- vazi cli: /home/hatch/workspace/evora-db/target/release/vazi (14954352 bytes, mtime 2026-12-20T23:47:06.805552+00:00)
- vazi server: /home/hatch/workspace/evora-db/target/release/vazi-server (13178864 bytes, mtime 2026-12-20T23:46:57.055552+00:00)
- vazi embedded: /home/hatch/workspace/evora-db/target/release/examples/perf_suite (6604072 bytes, mtime 2026-12-21T01:10:47.775025+00:00)
- scales: [100000] | engines: ['sqlite', 'postgres', 'vazi-embedded', 'vazi-server']

## Checksum verification (after load, before mutations)

### scale 100,000: MATCH
expected count=100,000 sum(amount)=4,999,950,000

| engine | checksum_count | checksum_sum |
|---|---:|---:|
| sqlite | 100,000 | 4,999,950,000 |
| postgres | 100,000 | 4,999,950,000 |
| vazi-embedded | 100,000 | 4,999,950,000 |
| vazi-server | 100,000 | 4,999,950,000 |

all engines with a meta record agree with each other and with the analytic expected checksum

## Scale 100,000 rows

| workload | ops | sqlite ops/s | sqlite p50/p95/p99 µs | postgres ops/s | postgres p50/p95/p99 µs | vazi-embedded ops/s | vazi-embedded p50/p95/p99 µs | vazi-server ops/s | vazi-server p50/p95/p99 µs |
|---|---:|---:|---|---:|---|---:|---|---:|---|
| load_batch_insert | 100,000 | 33,915 | —/—/— | 226,362 | —/—/— | 6,691 | —/—/— | 5,541 | —/—/— |
| index_build | 1 | 16 | 60,813/60,813/60,813 | 16 | 63,014/63,014/63,014 | 4 | 252,848/252,848/252,848 | — | — |
| point_read_pk | 5,000 | 157,657 | 6/8/14 | 39,751 | 17/25/33 | 59,712 | 16/22/28 | 12,900 | 74/90/143 |
| index_scan_grp_count | 200 | 34,325 | 28/38/54 | 1,734 | 400/517/723 | 598 | 1,663/1,763/1,872 | — | — |
| range_scan_1000 | 30 | 1,802 | 538/675/747 | 767 | 264/296/1,256 | 352 | 2,712/3,439/3,681 | 124 | 7,870/9,154/10,424 |
| group_by | 20 | 9 | 108,042/111,687/111,762 | 66 | 13,234/14,345/15,717 | 8 | 114,338/166,096/189,262 | 10 | 89,076/123,712/361,404 |
| join_group_by | 20 | 24 | 40,835/42,337/42,837 | 44 | 20,836/22,370/23,372 | 5 | 193,714/215,703/232,167 | 5 | 154,613/421,300/520,265 |
| mixed_90r_10w | 2,000 | 526 | 9/12,384/30,520 | 16,102 | 21/39/73 | 383 | 28/25,172/29,371 | — | — |
| concurrent_readers_4 | 8,000 | 34,938 | 58/176/280 | 103,746 | 18/24/33 | 37,011 | 32/63/99 | — | — |
| concurrent_writers_4 | 1,000 | 62 | 11,663/28,657/50,796 | 22,062 | 40/75/154 | 32 | 95,794/208,670/231,268 | — | — |
| concurrent_mixed_2r2w | 4,500 | 591 | 12/10,956/23,804 | 36,944 | 20/40/96 | 319 | 18/62,467/106,639 | — | — |
| point_update_autocommit | 500 | 71 | 10,650/23,603/45,314 | 7,527 | 28/49/80 | 31 | 26,334/63,953/83,958 | 25 | 42,736/57,370/80,630 |
| txn_1row | 200 | 63 | 10,439/30,786/36,133 | 5,064 | 46/65/86 | 34 | 20,792/60,386/73,567 | 32 | 22,128/50,483/59,320 |
| txn_10row | 100 | 85 | 10,649/14,198/32,822 | 1,804 | 255/320/473 | 32 | 25,622/65,682/74,177 | — | — |
| recovery_reopen | 1 | 856 | 1,169/1,169/1,169 | 4 | 260,189/260,189/260,189 | 0 | 3,167,011/3,167,011/3,167,011 | — | — |

### Meta (RSS / disk / recovery / checksum)

| engine | rss_kb | rss_peak_kb | disk_bytes | recovery_ms | checksum_count | checksum_sum |
|---|---:|---:|---:|---:|---:|---:|
| sqlite | 44,612 | 55,784 | 5,316,608 | 1.2 | 100,000 | 4,999,950,000 |
| postgres | 71,432 | 71,432 | 17,873,943 | 260.2 | 100,000 | 4,999,950,000 |
| vazi-embedded | 361,204 | 585,096 | 76,403,155 | 3,167.0 | 100,000 | 4,999,950,000 |
| vazi-server | 822,876 | 824,488 | 72,772,533 | — | 100,000 | 4,999,950,000 |

- sqlite meta notes: rss_kb = Python process VmRSS after load; rss_peak_kb = ru_maxrss of the whole perf_suite process (cumulative, includes interpreter and any engines run before sqlite); pragmas={'journal_mode': 'wal', 'synchronous': 2, 'page_size': 4096, 'cache_size': -2000, 'busy_timeout': 30000}
- postgres meta notes: rss = sum of VmRSS over postmaster process tree before restart; rss_peak = sum of VmHWM (upper bound, peaks may not coincide); disk_bytes = pg_database_size('bench'); whole cluster dir (incl. system catalogs + WAL) = 75024024 bytes; settings fsync/synchronous_commit/shared_buffers/version=on|on|128MB|16.16 (Ubuntu 16.16-0ubuntu0.24.04.1); ANALYZE run untimed after index build; cluster location: FALLBACK /var/lib/postgresql/vazi-perf/run-20261221-011511-280075-100000 (postgres cannot traverse the workdir path; filesystem here is overlayfs vs workdir btrfs — disk/fsync characteristics may differ from the other engines; use --pg-workdir on a postgres-traversable path on the same disk for a strict comparison)
- vazi-server meta notes: server process RSS at end of run; recovery not measured for vazi-server subset; index build untimed; loopback TCP + Python SDK/VZP inside measurement; bench-only rate-limit/PBKDF2 settings (see docs/BENCHMARKING.md)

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
