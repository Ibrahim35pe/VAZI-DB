# Vazi DB soak / stress (measured)

Environment label: **shared build VM**, release server on loopback, Python SDK clients (GIL-capped), data on workspace disk (not tmpfs).
- date_utc: 2026-12-20T13:53:28.389312+00:00
- host: Linux-7.0.0-58-generic-x86_64-with-glibc2.39, cores visible: 4, load_avg: (5.37, 3.41, 2.7)
- reproduce: `python3 benchmarks/soak.py --duration 120 --writers 4 --readers 4`

## Phase 1: concurrent soak (120.5 s, 4 writers x batch 10, 4 readers, base 5000 rows)

| operation | ops | ops/s | p50 ms | p95 ms | p99 ms |
|---|---:|---:|---:|---:|---:|
| insert_batch (10 rows) | 1272 | 106 | 157.30 | 441.01 | 668.74 |
| update | 1272 | 11 | 156.81 | 433.97 | 629.29 |
| point_read | 4309 | 36 | 75.68 | 315.13 | 524.87 |
| count | 225 | 2 | 108.04 | 361.59 | 516.01 |

- acknowledged inserts: 12720
- final COUNT(*): 17720 (expected 17720)
- final SUM(id): 191096348160 (expected 191096348160)
- errors: none
- invariant check: PASS
- server RSS sampled 24x: first 190.9 MB, max 430.1 MB, last 430.1 MB
- db dir size sampled: first 3.4 MB, max 13.5 MB, last 13.5 MB

## Phase 2: SIGKILL + restart durability

- acknowledged single-row inserts before SIGKILL: 120
- acknowledged rows present after restart: 120
- total rows in crash range after restart: 120 (acked or acked+1 in-flight)
- restart to first successful query: 20089 ms
- write after recovery: ok
- durability check: PASS

## Phase 3: SIGKILL/restart cycles (3)

- cycle 1/3: acked batch of 100, SIGKILL, restart 758 ms, COUNT(*)=17941 (expected 17941), SUM(id) match=True: PASS
- cycle 2/3: acked batch of 100, SIGKILL, restart 694 ms, COUNT(*)=18041 (expected 18041), SUM(id) match=True: PASS
- cycle 3/3: acked batch of 100, SIGKILL, restart 1117 ms, COUNT(*)=18141 (expected 18141), SUM(id) match=True: PASS
- restart-cycle invariant check: PASS

Overall: PASS
