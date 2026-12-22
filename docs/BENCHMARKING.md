# Benchmarking, soak and fault hardening

How Vazi DB performance and crash behaviour are measured, how to
read the numbers, and how to reproduce them. Every number is a
measured number, labelled with its environment.

The comparison harness probes PATH itself and reports which
comparator databases are available on the machine it runs on.
Category differences matter when comparing: distributed systems
need multi-node setups to be represented, columnar OLAP engines are
designed for analytical scans, and client-server databases compare
against Vazi server mode rather than embedded mode.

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

Methodology notes that travel with the numbers:

- **Embedded vs server.** SQLite runs embedded in-process (Python
  stdlib); Vazi runs as the release server driven by the Python SDK,
  so every Vazi operation includes TCP + SDK encode/decode.
  Embedded-API Vazi numbers are in `benchmarks/RESULTS.md` from
  their own run and workload — read each table with its own setup.
- **Durability matched.** SQLite is set to WAL + `synchronous=FULL`
  (fsync per commit) to match Vazi's WAL fsync per commit; all other
  SQLite pragmas stay at defaults and are printed. Comparing against
  SQLite's default `synchronous=NORMAL` (or Vazi with fsync off, if it
  existed) would be a different durability contract.
- **Disk, not tmpfs.** Data directories live on a real disk, where
  fsync has its real cost; on tmpfs fsync is nearly free, so write
  numbers from tmpfs describe memory speed. Runs that used `/tmp`
  say so in `benchmarks/RESULTS.md`.
- **Machine load.** Load average is printed with every run; for the
  cleanest comparison use a quiet machine, larger datasets, and more
  repeats (`--rows`, `--repeats`).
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
  set `VAZI_BENCH_DIR` to a real disk so write numbers include real
  fsync cost.
- `benchmarks/sdk_bench.py` — REST vs VZP SDK throughput; results in
  `benchmarks/RESULTS.md`.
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

The default soak runs 30 s; use `--duration 3600` for an hour-long
run. Python threads are GIL-capped, so client throughput is a floor.
Concurrent-phase latencies include queueing behind other writers'
fsyncs — that is the point of the test, and the gap vs unloaded point
latency is itself a result to watch.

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

## Reading the results

- Each result file records its environment (CPU, cores, RAM, load,
  versions, filesystem) alongside the numbers — compare runs with
  matching environments.
- Crash tests cover process death and WAL-tail damage; fuzzing
  (`fuzz/`) covers the SQL and VZP parsers.
