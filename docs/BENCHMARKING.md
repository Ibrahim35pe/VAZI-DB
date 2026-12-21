# Benchmarking, soak and fault hardening

How Vazi DB performance and crash behaviour are measured, what the
numbers do and do not mean, and how to reproduce them. Rule of this
document: **only measured numbers, each labelled with its environment;
comparators that were not run have no numbers here.**

## Comparator availability (this VM, probed 2026-12-20)

| database | available here? | benchmarked? |
|---|---|---|
| SQLite 3.45.1 (`sqlite3` + Python stdlib) | yes | **yes** — `benchmarks/COMPARE_RESULTS.md` |
| PostgreSQL | no (`psql`/`postgres` absent) | not run — no numbers |
| MySQL / MariaDB | no (`mysql`/`mariadb` absent) | not run — no numbers |
| TiDB | no (`tidb-server` absent) | not run — no numbers |
| Cassandra | no (`cassandra`/`cqlsh` absent) | not run — no numbers |
| ClickHouse | no (`clickhouse` absent) | not run — no numbers |

The comparison harness probes PATH itself and prints this table from
the actual machine, so a rerun elsewhere reports its own reality.
Benchmarking the absent systems requires installing them (or a
separate rig) and extending the harness with a driver per system;
until that is done, any Vazi-vs-PostgreSQL/MySQL/TiDB/Cassandra/
ClickHouse performance claim would be fabrication and none is made.
Note the category differences a future comparison must respect:
TiDB/Cassandra are distributed systems (single-node numbers would not
represent them), ClickHouse is columnar OLAP (point-update/txn
workloads are not its design point), PostgreSQL/MySQL are
client-server (compare against Vazi server mode, not embedded).

## Matched comparison vs SQLite

`benchmarks/compare_sqlite.py` — identical schema, identical
deterministically generated rows, identical SQL text, identical seeded
key sequences on both engines. Workloads: batch insert
(1000-row multi-value INSERT per transaction), index build, point read
by PK, 1000-row range scan, `GROUP BY` aggregation, join + `GROUP BY`,
autocommit point update, 1-row `BEGIN/INSERT/COMMIT`. Methodology:
warmup before timing, 3 repeats with engine order alternated (AB/BA)
to reduce drift bias, median-of-repeats throughput plus pooled
per-operation p50/p95; count/SUM/aggregation results cross-checked
equal between engines before timing is trusted; environment metadata
(CPU, cores, RAM, load average, versions, binary mtime, git rev,
filesystem) printed with every run; `--json` writes raw results.

Fairness labels that must travel with the numbers:

- **Embedded vs server asymmetry.** SQLite runs embedded in-process
  (Python stdlib); Vazi runs as the release server on loopback driven
  by the Python SDK, so every Vazi operation pays TCP + SDK
  encode/decode. This penalises Vazi on point operations. Embedded-API
  Vazi numbers exist in `benchmarks/RESULTS.md` from a different run
  and workload — do not splice the two tables together.
- **Durability matched.** SQLite is set to WAL + `synchronous=FULL`
  (fsync per commit) to match Vazi's WAL fsync per commit; all other
  SQLite pragmas stay at defaults and are printed. Comparing against
  SQLite's default `synchronous=NORMAL` (or Vazi with fsync off, if it
  existed) would be a different durability contract.
- **Disk, not tmpfs.** Data directories live on the workspace disk
  (btrfs on this VM). `/tmp` here is tmpfs, where fsync is nearly free
  and write numbers are meaningless — earlier embedded numbers that
  used `/tmp` say so in `benchmarks/RESULTS.md`.
- **Shared VM.** Other work may be running; load average is printed.
  Treat results as order-of-magnitude. A publishable comparison needs
  a quiet, dedicated machine, larger datasets, and more repeats
  (`--rows`, `--repeats`).
- Bench-only server settings: rate limit raised
  (`VAZI_RATE_LIMIT_PER_MINUTE`, default 600/min would throttle the
  bench, not the engine) and PBKDF2 iterations lowered for setup
  authentication only. Neither changes per-query engine work.

Reproduce:

```bash
python3 benchmarks/compare_sqlite.py            # 20k rows, 3 repeats
python3 benchmarks/compare_sqlite.py --rows 100000 --repeats 5 \
    --json benchmarks/compare_results.json > benchmarks/COMPARE_RESULTS.md
```

## Embedded and API benchmarks (existing)

- `benchmarks/run.sh` — embedded Rust API, 100k rows
  (`crates/vazi-cli/examples/bench.rs`); results in
  `benchmarks/RESULTS.md`. Note its default data dir is `/tmp`
  (tmpfs here): set `VAZI_BENCH_DIR` to a real disk for fsync-honest
  write numbers.
- `benchmarks/sdk_bench.py` — REST vs VZP SDK throughput; results in
  `benchmarks/RESULTS.md` (Phase C section).
- `benchmarks/replication_bench.py` — WAL shipping; results in
  `benchmarks/REPLICATION_RESULTS.md`.

## Soak / stress

`benchmarks/soak.py` (results: `benchmarks/SOAK_RESULTS.md`):

1. Concurrent phase: writer threads (own connection each, disjoint id
   ranges, batched autocommit inserts + updates of their own rows) and
   reader threads (point reads + `COUNT(*)`) for a bounded duration.
   Every acknowledged insert is recorded client-side; afterwards
   `COUNT(*)` and `SUM(id)` must match the acknowledged set exactly —
   no lost acked writes, no phantom or duplicate rows. Errors and
   p50/p95/p99 latencies are reported; any violation exits nonzero.
2. Crash phase: single-row inserts, then SIGKILL mid-stream, restart
   on the same data dir; every acknowledged row must be present (at
   most the one in-flight row extra), restart-to-first-query time is
   measured, and new writes must be accepted.

Labels: default 30 s is a bounded soak, not a multi-hour production
soak (`--duration 3600` for that); Python threads are GIL-capped, so
client throughput is a floor. Concurrent-phase latencies include
queueing behind other writers' fsyncs — that is the point of the test,
and the gap vs unloaded point latency is itself a result to watch.

## Fault injection

Two layers, both using the existing `VAZI_FAULT_POINT` /
`VAZI_FAULT_AFTER` env hooks (`vazi_core::fault_point`; points:
`before_wal_fsync`, `after_wal_fsync`, `checkpoint_after_flush`,
`backfill_chunk_committed`, `migration_activation_before_persist`):

- `crates/vazi-cli/tests/phase_c_fault.rs` — one crash per point,
  torn WAL tail, mid-backfill resume exactly-once, mid-activation
  leaves migration STAGED.
- `benchmarks/fault_injection.py` (results:
  `benchmarks/FAULT_RESULTS.md`) — sweeps the Rust tests do not do:
  fault point × `VAZI_FAULT_AFTER` ∈ {1,2,3} with atomicity checks
  (batch whole-or-absent, earlier commits intact, writable after
  recovery; `before_wal_fsync` additionally truncates the WAL to its
  pre-crash size to simulate power loss of un-fsynced frames); WAL
  corruption variants (appended garbage patterns, tail truncation at
  25/50/90%, single-byte flips inside the batch frame and at the WAL
  end); and a repeated SIGKILL loop against the server verifying no
  acknowledged batch is lost and no batch is ever partial.

The hook is behind the opt-in `fault-injection` Cargo feature (off by
default; production builds compile `fault_point` to a no-op that never
reads the environment), so build the binaries under test with it and run
the Rust fault tests explicitly:

```bash
cargo build --release -p vazi-cli -p vazi-server --features fault-injection
cargo test -p vazi-cli --features fault-injection --test phase_c_fault
python3 benchmarks/fault_injection.py            # --kill-rounds N to vary
python3 benchmarks/soak.py                       # --duration/--writers/--readers
./fuzz/run.sh                                    # parser fuzz, fixed seeds
```

## What is not proven by any of this

- No comparison against PostgreSQL/MySQL/TiDB/Cassandra/ClickHouse
  (not installed here — see table above).
- No multi-hour soak, no multi-machine/distributed benchmark, no
  benchmark on production hardware or production data shapes.
- Crash tests simulate process death and WAL-tail damage on one
  machine; they do not simulate torn sector writes, lying disk
  caches, or filesystem corruption beyond the WAL tail.
- Fuzzing (`fuzz/`) covers the SQL and VZP parsers within a nesting
  cap; see `fuzz/README.md` for the known stack-depth limit.
