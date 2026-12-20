#!/usr/bin/env python3
"""Replication shipping benchmark for tools/replication/vazi-replicate.py.

Measures, on this machine, with the real vazi binary:
  * base snapshot + replica install time (offline init)
  * one sync cycle (incremental segment create + verify + append +
    proof-open) for a batch of new rows, repeated
  * shipped WAL bytes per row
  * read-only standby query latency (process spawn + open/replay + SELECT;
    replay cost grows with un-checkpointed replica WAL — that is the
    honest trade-off of standby-by-WAL-append)
  * promotion time (proof + checkpoint)

Env: VAZI_BIN, VAZI_REPL_BENCH_ROWS (base rows, default 10000),
VAZI_REPL_BENCH_BATCH (rows per sync, default 1000),
VAZI_REPL_BENCH_ROUNDS (default 5), VAZI_REPL_BENCH_DIR.
Prints a table and a JSON line. Single run, shared VM: order of
magnitude only, not a competitive claim.
"""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
REPLICATE = REPO / "tools/replication/vazi-replicate.py"


def find_vazi():
    if os.environ.get("VAZI_BIN"):
        return os.environ["VAZI_BIN"]
    for cand in (REPO / "target/release/vazi", REPO / "target/debug/vazi"):
        if cand.is_file() and os.access(cand, os.X_OK):
            return str(cand)
    return shutil.which("vazi")


def run(argv, env):
    started = time.perf_counter()
    proc = subprocess.run([str(a) for a in argv], capture_output=True,
                          text=True, env=env, timeout=600)
    elapsed = time.perf_counter() - started
    if proc.returncode != 0:
        raise SystemExit(f"failed: {argv[0]} {argv[1] if len(argv) > 1 else ''}"
                         f"\n{proc.stdout[-2000:]}{proc.stderr[-2000:]}")
    return elapsed, proc.stdout + proc.stderr


def insert_batch(vazi, primary, start_id, count, env):
    # 500 rows per INSERT statement to keep statements modest.
    done = 0
    while done < count:
        n = min(500, count - done)
        values = ",".join(
            f"({start_id + done + i},'name-{start_id + done + i}',"
            f"{(start_id + done + i) % 1000})"
            for i in range(n))
        run([vazi, "sql", primary, f"INSERT INTO t VALUES {values}"], env)
        done += n


def main():
    vazi = find_vazi()
    if not vazi:
        raise SystemExit("vazi binary not found (build vazi-cli or set VAZI_BIN)")
    base_rows = int(os.environ.get("VAZI_REPL_BENCH_ROWS", "10000"))
    batch = int(os.environ.get("VAZI_REPL_BENCH_BATCH", "1000"))
    rounds = int(os.environ.get("VAZI_REPL_BENCH_ROUNDS", "5"))
    # Default under target/ (real disk): /tmp may be a small tmpfs and
    # WAL+heap for thousands of rows is tens of MB.
    bench_parent = REPO / "target"
    bench_parent.mkdir(exist_ok=True)
    root = Path(os.environ.get("VAZI_REPL_BENCH_DIR")
                or tempfile.mkdtemp(prefix="vazi-repl-bench-",
                                    dir=bench_parent))
    primary, replica, state = root / "primary", root / "replica", root / "state"
    env = dict(os.environ, VAZI_BIN=vazi)
    print(f"vazi={vazi} dir={root} base_rows={base_rows} "
          f"batch={batch} rounds={rounds}")

    run([vazi, "sql", primary,
         "CREATE TABLE t (id BIGINT PRIMARY KEY, name TEXT, grp BIGINT)"], env)
    load_s, _ = run([sys.executable, "-c", "pass"], env)  # warm-up noop
    started = time.perf_counter()
    insert_batch(vazi, primary, 1, base_rows, env)
    load_s = time.perf_counter() - started

    init_s, _ = run([sys.executable, REPLICATE, "init", "--primary", primary,
                     "--replica", replica, "--state", state], env)

    sync_times, wal_bytes = [], []
    next_id = base_rows + 1
    for _ in range(rounds):
        insert_batch(vazi, primary, next_id, batch, env)
        next_id += batch
        elapsed, out = run([sys.executable, REPLICATE, "sync",
                            "--state", state], env)
        sync_times.append(elapsed)
        # "synced: applied LSN a..b (N WAL bytes)"
        wal_bytes.append(int(out.split("(")[1].split(" ")[0]))

    query_times = []
    for _ in range(5):
        elapsed, _ = run([sys.executable, REPLICATE, "query", "--state", state,
                          "SELECT COUNT(*) FROM t"], env)
        query_times.append(elapsed)

    promote_s, _ = run([sys.executable, REPLICATE, "promote", "--state", state,
                        "--confirm-old-primary-stopped"], env)

    total_rows = base_rows + batch * rounds
    result = {
        "base_rows": base_rows,
        "batch_rows": batch,
        "rounds": rounds,
        "total_rows": total_rows,
        "primary_load_s": round(load_s, 3),
        "init_base_snapshot_s": round(init_s, 3),
        "sync_s_per_round": [round(t, 3) for t in sync_times],
        "sync_rows_per_sec": round(batch / (sum(sync_times) / len(sync_times))),
        "wal_bytes_per_round": wal_bytes,
        "wal_bytes_per_row": round(sum(wal_bytes) / (batch * rounds), 1),
        "standby_query_s": [round(t, 3) for t in query_times],
        "promote_s": round(promote_s, 3),
        "replica_wal_bytes_at_promote": None,
    }
    print(f"primary load {base_rows} rows: {load_s:.2f}s")
    print(f"init (base snapshot + restore + proof): {init_s:.2f}s")
    print(f"sync {batch} rows/round: "
          + ", ".join(f"{t:.3f}s" for t in sync_times)
          + f"  (~{result['sync_rows_per_sec']} rows/s shipped+applied)")
    print(f"WAL shipped: {wal_bytes} bytes/round "
          f"({result['wal_bytes_per_row']} bytes/row)")
    print(f"standby COUNT(*) query (spawn+open/replay): "
          + ", ".join(f"{t:.3f}s" for t in query_times))
    print(f"promote (proof + checkpoint): {promote_s:.2f}s")
    print("JSON " + json.dumps(result, sort_keys=True))
    if not os.environ.get("VAZI_REPL_BENCH_DIR"):
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
