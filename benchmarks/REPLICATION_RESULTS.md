# Vazi DB replication benchmarks — measured results

Environment label: **build VM** (not a production benchmark rig).
- date: 2026-12-19T22:49Z
- host: Linux 7.0.0-58-generic x86_64, AMD EPYC 9D25 (4 cores visible, shared)
- binary: prebuilt release `target/release/vazi` + `tools/replication/vazi-replicate.py`
- workload: 10,000 base rows, then 5 rounds of 1,000 inserted rows,
  each shipped+applied with one `sync`; local disk under `target/`
- reproduce: `python3 benchmarks/replication_bench.py`
  (`VAZI_REPL_BENCH_ROWS` / `_BATCH` / `_ROUNDS` / `_DIR` override)

| metric | measured |
|---|---|
| primary load 10,000 rows (SQL CLI, 500/statement) | 27.18 s |
| init: base snapshot + restore + proof query | 5.90 s |
| sync 1,000 rows, round 1 | 5.52 s |
| sync 1,000 rows, rounds 2–5 | 1.21–1.76 s (~450 rows/s avg incl. round 1) |
| WAL shipped per 1,000-row round | 367,994 bytes (368 bytes/row) |
| standby `SELECT COUNT(*)` at 15,000 rows (spawn + open/replay) | 0.42–0.47 s |
| promote (proof + checkpoint) | 0.84 s |

Honest notes:
- Single run on a shared VM; order-of-magnitude only.
- Sync cost is dominated by the proof-open of the replica (WAL replay +
  in-memory index rebuild over the whole table), not by segment copy.
  Round 1 also pays heap writeback of the first shipped batch.
- Standby query latency grows with un-checkpointed replica WAL and
  table size, because every query is a fresh process that replays the
  WAL. This is the known trade-off of standby-by-WAL-append; see
  docs/REPLICATION.md.
- 368 WAL bytes/row for a 3-column row reflects MVCC version records
  plus change-log records, not just the row image.
