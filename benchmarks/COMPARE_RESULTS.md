# Vazi DB vs SQLite — matched-workload comparison (measured)

Environment label: **shared build VM** (not a production benchmark rig). Numbers are from this run only.

- date_utc: 2026-12-20T13:29:56.670658+00:00
- host: Linux-7.0.0-58-generic-x86_64-with-glibc2.39
- cpu: AMD EPYC 9D25 126-Core Processor
- cores_visible: 4
- mem_total: 8189768 kB
- load_avg: (3.55810546875, 2.248046875, 1.90673828125)
- python: 3.12.3
- sqlite_version: 3.45.1
- vazi_server_bin: /home/hatch/workspace/evora-db/target/release/vazi-server (11630768 bytes, mtime 2026-12-20T13:29:44.334051+00:00)
- git_rev: 2e975a6
- workdir: /home/hatch/workspace/evora-db/target/compare-bench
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

- sqlite: 0.42 s (47,665 rows/s); on-disk after all workloads: 5,316,112 bytes
- vazi: 3.68 s (5,432 rows/s); on-disk after all workloads: 33,944,188 bytes

| workload | SQLite median (min–max) | Vazi median (min–max) | SQLite p50/p95 | Vazi p50/p95 |
|---|---|---|---|---|
| insert batch (rows/s, 1000-row INSERT/txn) | 79,123 (38,724–79,527) | 5,540 (3,913–5,747) | — | — |
| index build CREATE INDEX grp (builds/s; see ms) | 24.7 ms/build | 57.5 ms/build | — | — |
| point read by PK (ops/s) | 226,430 (224,329–242,677) | 14,314 (13,519–14,325) | 4 µs / 5 µs | 66 µs / 97 µs |
| range scan 1000 rows (queries/s) | 1,940 (1,371–2,271) | 35 (34–35) | 457 µs / 890 µs | 22,689 µs / 60,282 µs |
| aggregation GROUP BY grp COUNT/SUM (queries/s) | 203 (202–209) | 35 (35–36) | 4,840 µs / 5,227 µs | 19,095 µs / 55,206 µs |
| join items-grps + GROUP BY (queries/s) | 144 (124–145) | 10 (10–10) | 6,884 µs / 10,971 µs | 96,769 µs / 118,561 µs |
| point update autocommit+fsync (ops/s) | 58 (46–66) | 28 (23–37) | 17,411 µs / 32,328 µs | 23,695 µs / 75,687 µs |
| txn commit 1-row BEGIN/INSERT/COMMIT (txn/s) | 56 (48–62) | 37 (31–40) | 14,539 µs / 33,356 µs | 21,527 µs / 58,359 µs |

Honest notes:
- Shared VM, other agents may be running; load average above. Treat as order-of-magnitude, not a competitive claim.
- Embedded-vs-server asymmetry (above) penalises Vazi on point operations; bulk/aggregation rows amortise it.
- fsync cost is whatever this VM's btrfs volume provides; write/txn numbers will differ on disks with real fsync latency.
- Both engines saw identical rows/SQL/key sequences; count/SUM/GROUP BY results were cross-checked equal.
- Reproduce: `python3 benchmarks/compare_sqlite.py` (--rows/--repeats/--json to vary).
