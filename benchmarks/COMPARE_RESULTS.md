# Vazi DB vs SQLite — matched-workload comparison (measured)

Environment label: **shared build VM** (not a production benchmark rig). Numbers are from this run only.

- date_utc: 2026-12-20T14:02:55.617237+00:00
- host: Linux-7.0.0-58-generic-x86_64-with-glibc2.39
- cpu: AMD EPYC 9D25 126-Core Processor
- cores_visible: 4
- mem_total: 8189768 kB
- load_avg: (7.50927734375, 5.0673828125, 3.73681640625)
- python: 3.12.3
- sqlite_version: 3.45.1
- vazi_server_bin: /home/hatch/.cache/vazi-b-target/release/vazi-server (12230072 bytes, mtime 2026-12-20T14:02:34.894044+00:00)
- git_rev: 7008bd6
- workdir: /home/hatch/.cache/vazi-tmp/compare-bench
- workdir_fs: btrfs
- sqlite_pragmas: {'journal_mode': 'wal', 'synchronous': 2, 'page_size': 4096, 'cache_size': -2000, 'temp_store': 0}
- dataset: 20000 items rows + 100 grps rows, index on grp; repeats=3 (engine order alternated), warmup before timing
- SQLite: embedded in-process, WAL, synchronous=FULL (fsync/commit), other pragmas default (above).
- Vazi: release server on loopback via Python SDK/VZP — NOT embedded; point ops include TCP+SDK overhead. Rate limit raised and PBKDF2 lowered for bench setup only.

Comparator availability on this VM (PATH probe):

- PostgreSQL: NOT AVAILABLE — not run, no numbers
- MySQL/MariaDB: NOT AVAILABLE — not run, no numbers
- TiDB: NOT AVAILABLE — not run, no numbers
- Cassandra: NOT AVAILABLE — not run, no numbers
- ClickHouse: NOT AVAILABLE — not run, no numbers
- SQLite: present (sqlite3)

Dataset load (single load per engine, 1000-row INSERTs, index creation excluded):

- sqlite: 0.88 s (22,715 rows/s); on-disk after all workloads: 5,316,112 bytes
- vazi: 7.00 s (2,858 rows/s); on-disk after all workloads: 28,610,400 bytes

| workload | SQLite median (min–max) | Vazi median (min–max) | SQLite p50/p95 | Vazi p50/p95 |
|---|---|---|---|---|
| insert batch (rows/s, 1000-row INSERT/txn) | 67,677 (16,903–68,526) | 4,606 (4,165–4,962) | — | — |
| index build CREATE INDEX grp (builds/s; see ms) | 14.1 ms/build | 64.1 ms/build | — | — |
| point read by PK (ops/s) | 223,412 (214,738–230,300) | 11,899 (11,005–12,319) | 4 µs / 5 µs | 72 µs / 141 µs |
| range scan 1000 rows (queries/s) | 2,404 (2,156–2,426) | 159 (151–162) | 411 µs / 462 µs | 6,067 µs / 7,918 µs |
| aggregation GROUP BY grp COUNT/SUM (queries/s) | 203 (164–206) | 46 (44–47) | 4,850 µs / 5,276 µs | 13,906 µs / 54,725 µs |
| join items-grps + GROUP BY (queries/s) | 135 (129–140) | 27 (24–27) | 7,189 µs / 8,177 µs | 33,638 µs / 56,571 µs |
| point update autocommit+fsync (ops/s) | 38 (33–39) | 21 (14–24) | 16,918 µs / 66,323 µs | 30,187 µs / 127,334 µs |
| txn commit 1-row BEGIN/INSERT/COMMIT (txn/s) | 20 (18–41) | 13 (11–21) | 27,910 µs / 99,816 µs | 84,361 µs / 159,411 µs |

Honest notes:
- Shared VM, other agents may be running; load average above. Treat as order-of-magnitude, not a competitive claim.
- Embedded-vs-server asymmetry (above) penalises Vazi on point operations; bulk/aggregation rows amortise it.
- fsync cost is whatever this VM's btrfs volume provides; write/txn numbers will differ on disks with real fsync latency.
- Both engines saw identical rows/SQL/key sequences; count/SUM/GROUP BY results were cross-checked equal.
- Reproduce: `python3 benchmarks/compare_sqlite.py` (--rows/--repeats/--json to vary).

Wave-2 query-engine note (2026-12-20): this run includes the
cost-based optimizer, vectorized aggregate path, parallel hash
join, plan-cache invalidation and scan/aggregate hot-path fixes
(docs/QUERY_ENGINE.md), on a tree that also contains other
in-progress wave-2 workstreams. Load average was 7.5 (vs 3.6 for
the previous published run), so write/point numbers are not
directly comparable; read workloads improved despite the load:
range scan 35 -> 159 queries/s, aggregation 35 -> 46 queries/s,
join+GROUP BY 10 -> 27 queries/s vs the previous run. Embedded
before/after numbers: `cargo run --release -p vazi-sql --example
query_bench`.
