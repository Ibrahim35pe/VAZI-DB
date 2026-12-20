# Vazi DB soak / stress (measured)

Environment label: **shared build VM**, release server on loopback, Python SDK clients (GIL-capped), data on workspace disk (not tmpfs).
- date_utc: 2026-12-20T13:32:24.737024+00:00
- host: Linux-7.0.0-58-generic-x86_64-with-glibc2.39, cores visible: 4, load_avg: (1.5, 1.92, 1.83)
- reproduce: `python3 benchmarks/soak.py --duration 30 --writers 4 --readers 4`

## Phase 1: concurrent soak (30.6 s, 4 writers x batch 10, 4 readers, base 5000 rows)

| operation | ops | ops/s | p50 ms | p95 ms | p99 ms |
|---|---:|---:|---:|---:|---:|
| insert_batch (10 rows) | 423 | 138 | 120.90 | 316.43 | 411.91 |
| update | 423 | 14 | 110.95 | 295.03 | 354.48 |
| point_read | 1308 | 43 | 63.26 | 238.68 | 333.48 |
| count | 67 | 2 | 84.58 | 249.62 | 328.55 |

- acknowledged inserts: 4230
- final COUNT(*): 9230 (expected 9230)
- final SUM(id): 64135892265 (expected 64135892265)
- errors: none
- invariant check: PASS

## Phase 2: SIGKILL + restart durability

- acknowledged single-row inserts before SIGKILL: 237
- acknowledged rows present after restart: 237
- total rows in crash range after restart: 237 (acked or acked+1 in-flight)
- restart to first successful query: 3251 ms
- write after recovery: ok
- durability check: PASS

Overall: PASS
