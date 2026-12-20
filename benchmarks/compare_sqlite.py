#!/usr/bin/env python3
"""Matched-workload comparison: Vazi DB vs SQLite (the only comparator
database actually runnable on this VM; see docs/BENCHMARKING.md).

Methodology (see docs/BENCHMARKING.md for the full rationale/caveats):
  - Identical schema, identical generated rows, identical SQL text and
    identical seeded key sequences on both engines.
  - SQLite: stdlib sqlite3, embedded in-process, WAL journal,
    synchronous=FULL (fsync per commit, matching Vazi's WAL fsync),
    all other pragmas at SQLite defaults.
  - Vazi: prebuilt release `vazi-server` on loopback, driven through the
    Python SDK (VZP binary protocol). This is NOT embedded-vs-embedded:
    every Vazi operation pays loopback TCP + SDK encode/decode, SQLite
    pays a Python function call. Point-operation numbers therefore
    understate Vazi's embedded speed (see benchmarks/RESULTS.md for
    embedded-API numbers from a different run; do not mix the two).
  - Warmup before timing, N repeats with engine order alternated
    (AB/BA) to reduce drift bias, median-of-repeats throughput and
    pooled per-operation p50/p95 reported. No best-of cherry-picking.
  - Data directory on the workspace disk (btrfs), NOT /tmp (tmpfs on
    this VM, where fsync is meaningless).
  - Correctness cross-checks (row count, SUM, aggregation result) must
    agree between engines or the run aborts.

  python3 benchmarks/compare_sqlite.py                 # defaults
  python3 benchmarks/compare_sqlite.py --rows 50000 --repeats 5
  python3 benchmarks/compare_sqlite.py --json out.json > COMPARE_RESULTS.md

Comparators probed but not benchmarked unless present: PostgreSQL,
MySQL/MariaDB, TiDB, Cassandra, ClickHouse. Absence is reported, never
filled with numbers from elsewhere.
"""
import argparse
import datetime
import json
import os
import platform
import random
import shutil
import socket
import sqlite3
import statistics
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "sdk" / "python"))
from vazi import ConnectOptions, VaziClient  # noqa: E402

SCHEMA_ITEMS = ("CREATE TABLE items (id BIGINT PRIMARY KEY, grp BIGINT, "
                "label TEXT, amount BIGINT)")
SCHEMA_GRPS = "CREATE TABLE grps (grp BIGINT PRIMARY KEY, name TEXT)"
GROUPS = 100


def row_values(start, end):
    """Deterministic rows id in [start, end]."""
    return ", ".join(
        f"({i}, {i % GROUPS}, 'value-{i}', {(i * 7) % 100000})"
        for i in range(start, end + 1))


def pct(sorted_vals, p):
    if not sorted_vals:
        return float("nan")
    idx = max(0, min(len(sorted_vals) - 1,
                     int(len(sorted_vals) * p + 0.999999) - 1))
    return sorted_vals[idx]


class Stats:
    """Per-workload, per-engine: repeat throughputs + pooled latencies."""

    def __init__(self):
        self.throughputs = []   # ops/s per repeat
        self.latencies_us = []  # pooled per-op latencies

    def add_repeat(self, ops, elapsed_s, latencies_us=()):
        self.throughputs.append(ops / elapsed_s)
        self.latencies_us.extend(latencies_us)

    def summary(self):
        lat = sorted(self.latencies_us)
        return {
            "ops_per_s_median": statistics.median(self.throughputs),
            "ops_per_s_min": min(self.throughputs),
            "ops_per_s_max": max(self.throughputs),
            "repeats": len(self.throughputs),
            "p50_us": pct(lat, 0.50) if lat else None,
            "p95_us": pct(lat, 0.95) if lat else None,
            "latency_n": len(lat),
        }


# ---------------------------------------------------------------- engines
class SqliteEngine:
    name = "SQLite (embedded, WAL, synchronous=FULL)"

    def __init__(self, path):
        self.path = Path(path)
        self.conn = sqlite3.connect(str(self.path), isolation_level=None)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=FULL")
        self.pragmas = {
            p: self.conn.execute(f"PRAGMA {p}").fetchone()[0]
            for p in ("journal_mode", "synchronous", "page_size",
                      "cache_size", "temp_store")
        }

    def execute(self, sql, params=()):
        cur = self.conn.execute(sql, params)
        return cur.fetchall() if cur.description else []

    def disk_bytes(self):
        total = 0
        for suffix in ("", "-wal", "-shm"):
            p = Path(str(self.path) + suffix)
            if p.exists():
                total += p.stat().st_size
        return total

    def close(self):
        self.conn.close()


class VaziEngine:
    name = "Vazi (release server, loopback, Python SDK/VZP)"

    def __init__(self, workdir):
        self.db_dir = Path(workdir) / "vazi-db"
        cli = os.environ.get("VAZI_CLI_BIN", str(ROOT / "target/release/vazi"))
        server = os.environ.get(
            "VAZI_SERVER_BIN", str(ROOT / "target/release/vazi-server"))
        self.server_bin = server
        env = {**os.environ, "VAZI_PBKDF2_ITERATIONS": "1000",
               # Bench only: default limit is 600/min per identity.
               "VAZI_RATE_LIMIT_PER_MINUTE": "1000000"}
        subprocess.run([cli, "sql", str(self.db_dir), "SELECT 1"],
                       check=True, env=env, capture_output=True)
        subprocess.run([cli, "user", "create", str(self.db_dir),
                        "admin", "admin"],
                       check=True, capture_output=True,
                       env={**env, "VAZI_USER_PASSWORD": "bench-pw"})
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        self.port = sock.getsockname()[1]
        sock.close()
        self.proc = subprocess.Popen(
            [server, "--data-dir", str(self.db_dir), "--port", str(self.port),
             "--http-port", "off"],
            env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        deadline = time.time() + 30
        while True:
            try:
                self.client = VaziClient.connect(ConnectOptions(
                    port=self.port, username="admin", password="bench-pw"))
                break
            except Exception:
                if time.time() > deadline:
                    raise
                time.sleep(0.1)

    def execute(self, sql, params=()):
        return self.client.query(sql, list(params)).rows

    def disk_bytes(self):
        return sum(p.stat().st_size for p in self.db_dir.rglob("*")
                   if p.is_file())

    def close(self):
        try:
            self.client.close()
        finally:
            self.proc.terminate()
            self.proc.wait(timeout=10)


# ---------------------------------------------------------------- workloads
def load_dataset(engine, rows):
    engine.execute(SCHEMA_ITEMS)
    engine.execute(SCHEMA_GRPS)
    engine.execute("INSERT INTO grps VALUES " + ", ".join(
        f"({g}, 'group-{g}')" for g in range(GROUPS)))
    t0 = time.perf_counter()
    for base in range(1, rows + 1, 1000):
        engine.execute("INSERT INTO items VALUES "
                       + row_values(base, min(base + 999, rows)))
    return time.perf_counter() - t0


def wl_insert_batch(engine, rows):
    """Fresh table, `rows` rows in 1000-row multi-value INSERTs
    (one autocommit transaction per statement, fsync per commit)."""
    engine.execute("CREATE TABLE bench_ins (id BIGINT PRIMARY KEY, "
                   "grp BIGINT, label TEXT, amount BIGINT)")
    t0 = time.perf_counter()
    for base in range(1, rows + 1, 1000):
        engine.execute("INSERT INTO bench_ins VALUES "
                       + row_values(base, min(base + 999, rows)))
    elapsed = time.perf_counter() - t0
    engine.execute("DROP TABLE bench_ins")
    return rows, elapsed, []


def wl_point_read(engine, ids):
    lat = []
    t0 = time.perf_counter()
    for i in ids:
        s = time.perf_counter()
        rows = engine.execute(
            "SELECT label, amount FROM items WHERE id = ?", (i,))
        assert len(rows) == 1, rows
        lat.append((time.perf_counter() - s) * 1e6)
    return len(ids), time.perf_counter() - t0, lat


def wl_range_scan(engine, rows, queries=30, width=1000):
    rng = random.Random(777)
    lat = []
    t0 = time.perf_counter()
    for _ in range(queries):
        lo = rng.randint(1, max(1, rows - width))
        s = time.perf_counter()
        got = engine.execute(
            "SELECT id, label, amount FROM items "
            "WHERE id >= ? AND id <= ?", (lo, lo + width - 1))
        assert len(got) == width, len(got)
        lat.append((time.perf_counter() - s) * 1e6)
    return queries, time.perf_counter() - t0, lat


def wl_aggregation(engine, queries=30):
    lat = []
    t0 = time.perf_counter()
    for _ in range(queries):
        s = time.perf_counter()
        got = engine.execute(
            "SELECT grp, COUNT(*), SUM(amount) FROM items "
            "GROUP BY grp ORDER BY grp")
        assert len(got) == GROUPS, len(got)
        lat.append((time.perf_counter() - s) * 1e6)
    return queries, time.perf_counter() - t0, lat


def wl_join_agg(engine, queries=30):
    lat = []
    t0 = time.perf_counter()
    for _ in range(queries):
        s = time.perf_counter()
        got = engine.execute(
            "SELECT g.name, COUNT(*), SUM(i.amount) FROM items i "
            "JOIN grps g ON i.grp = g.grp GROUP BY g.name ORDER BY g.name")
        assert len(got) == GROUPS, len(got)
        lat.append((time.perf_counter() - s) * 1e6)
    return queries, time.perf_counter() - t0, lat


def wl_update_point(engine, ids):
    lat = []
    t0 = time.perf_counter()
    for i in ids:
        s = time.perf_counter()
        engine.execute(
            "UPDATE items SET amount = amount + 1 WHERE id = ?", (i,))
        lat.append((time.perf_counter() - s) * 1e6)
    return len(ids), time.perf_counter() - t0, lat


def wl_txn_commit(engine, start_id, txns):
    """1-row BEGIN/INSERT/COMMIT per transaction (fsync per commit)."""
    lat = []
    t0 = time.perf_counter()
    for k in range(txns):
        s = time.perf_counter()
        engine.execute("BEGIN")
        engine.execute(
            "INSERT INTO items VALUES (?, 1, 'txn', 1)", (start_id + k,))
        engine.execute("COMMIT")
        lat.append((time.perf_counter() - s) * 1e6)
    return txns, time.perf_counter() - t0, lat


def wl_index_build(engine):
    engine.execute("DROP INDEX idx_items_grp")
    t0 = time.perf_counter()
    engine.execute("CREATE INDEX idx_items_grp ON items (grp)")
    return 1, time.perf_counter() - t0, []


WORKLOAD_DOC = {
    "insert_batch": "insert batch (rows/s, 1000-row INSERT/txn)",
    "index_build": "index build CREATE INDEX grp (builds/s; see ms)",
    "point_read": "point read by PK (ops/s)",
    "range_scan": "range scan 1000 rows (queries/s)",
    "aggregation": "aggregation GROUP BY grp COUNT/SUM (queries/s)",
    "join_agg": "join items-grps + GROUP BY (queries/s)",
    "update_point": "point update autocommit+fsync (ops/s)",
    "txn_commit": "txn commit 1-row BEGIN/INSERT/COMMIT (txn/s)",
}


def env_metadata(workdir):
    cpu = "unknown"
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                cpu = line.split(":", 1)[1].strip()
                break
    except OSError:
        pass
    mem = "unknown"
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal"):
                mem = line.split(":", 1)[1].strip()
                break
    except OSError:
        pass
    git_rev = "unknown"
    try:
        git_rev = subprocess.run(
            ["git", "-C", str(ROOT), "rev-parse", "--short", "HEAD"],
            capture_output=True, text=True, timeout=5).stdout.strip() or "unknown"
    except Exception:
        pass
    fs = "unknown"
    try:
        fs = subprocess.run(["stat", "-f", "-c", "%T", str(workdir)],
                            capture_output=True, text=True,
                            timeout=5).stdout.strip()
    except Exception:
        pass
    server_bin = Path(os.environ.get(
        "VAZI_SERVER_BIN", str(ROOT / "target/release/vazi-server")))
    bin_info = "missing"
    if server_bin.exists():
        st = server_bin.stat()
        bin_info = (f"{server_bin} ({st.st_size} bytes, mtime "
                    f"{datetime.datetime.fromtimestamp(st.st_mtime, datetime.timezone.utc).isoformat()})")
    comparators = {}
    for label, cmds in {
        "PostgreSQL": ["psql", "postgres"],
        "MySQL/MariaDB": ["mysql", "mariadb"],
        "TiDB": ["tidb-server"],
        "Cassandra": ["cassandra", "cqlsh"],
        "ClickHouse": ["clickhouse", "clickhouse-client"],
        "SQLite": ["sqlite3"],
    }.items():
        found = [c for c in cmds if shutil.which(c)]
        comparators[label] = found[0] if found else None
    return {
        "date_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "host": platform.platform(),
        "cpu": cpu,
        "cores_visible": os.cpu_count(),
        "mem_total": mem,
        "load_avg": os.getloadavg(),
        "python": platform.python_version(),
        "sqlite_version": sqlite3.sqlite_version,
        "vazi_server_bin": bin_info,
        "git_rev": git_rev,
        "workdir": str(workdir),
        "workdir_fs": fs,
        "comparators_on_path": comparators,
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--rows", type=int, default=20000)
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--point-ops", type=int, default=2000)
    ap.add_argument("--update-ops", type=int, default=500)
    ap.add_argument("--txn-ops", type=int, default=300)
    ap.add_argument("--insert-rows", type=int, default=5000)
    ap.add_argument("--workdir", default=str(ROOT / "target" / "compare-bench"))
    ap.add_argument("--json", default=None, help="also write raw JSON here")
    ap.add_argument("--keep", action="store_true", help="keep data dirs")
    args = ap.parse_args()

    workdir = Path(args.workdir)
    if workdir.exists():
        shutil.rmtree(workdir)
    workdir.mkdir(parents=True)
    meta = env_metadata(workdir)

    engines = {}
    results = {w: {} for w in WORKLOAD_DOC}
    load_seconds = {}
    try:
        engines["sqlite"] = SqliteEngine(workdir / "sqlite.db")
        engines["vazi"] = VaziEngine(workdir)
        meta["sqlite_pragmas"] = engines["sqlite"].pragmas

        # Dataset load (once per engine, order sqlite->vazi; reported
        # separately from the repeated insert_batch workload).
        for key in ("sqlite", "vazi"):
            load_seconds[key] = load_dataset(engines[key], args.rows)
            engines[key].execute(
                "CREATE INDEX idx_items_grp ON items (grp)")

        # Correctness cross-check before any timing is trusted.
        checks = {}
        for key, eng in engines.items():
            checks[key] = {
                "count": eng.execute("SELECT COUNT(*) FROM items")[0][0],
                "sum": eng.execute("SELECT SUM(amount) FROM items")[0][0],
                "agg": [tuple(r) for r in eng.execute(
                    "SELECT grp, COUNT(*), SUM(amount) FROM items "
                    "GROUP BY grp ORDER BY grp")],
            }
        assert checks["sqlite"]["count"] == checks["vazi"]["count"] == args.rows
        assert checks["sqlite"]["sum"] == checks["vazi"]["sum"], checks
        assert checks["sqlite"]["agg"] == checks["vazi"]["agg"], "agg mismatch"

        rng = random.Random(20261220)
        read_ids = [rng.randint(1, args.rows) for _ in range(args.point_ops)]
        update_ids = [rng.randint(1, args.rows)
                      for _ in range(args.update_ops)]

        # Warmup (untimed): page cache + server caches + JIT-free paths.
        for eng in engines.values():
            wl_point_read(eng, read_ids[:200])
            wl_aggregation(eng, queries=3)

        txn_next = {k: args.rows + 1 for k in engines}
        runners = {
            "insert_batch": lambda eng, key: wl_insert_batch(
                eng, args.insert_rows),
            "index_build": lambda eng, key: wl_index_build(eng),
            "point_read": lambda eng, key: wl_point_read(eng, read_ids),
            "range_scan": lambda eng, key: wl_range_scan(eng, args.rows),
            "aggregation": lambda eng, key: wl_aggregation(eng),
            "join_agg": lambda eng, key: wl_join_agg(eng),
            "update_point": lambda eng, key: wl_update_point(eng, update_ids),
            "txn_commit": lambda eng, key: _txn(eng, key),
        }

        def _txn(eng, key):
            out = wl_txn_commit(eng, txn_next[key], args.txn_ops)
            txn_next[key] += args.txn_ops
            return out

        for workload, runner in runners.items():
            for key in engines:
                results[workload][key] = Stats()
            for rep in range(args.repeats):
                order = ["sqlite", "vazi"] if rep % 2 == 0 else ["vazi", "sqlite"]
                for key in order:
                    ops, elapsed, lat = runner(engines[key], key)
                    results[workload][key].add_repeat(ops, elapsed, lat)

        disk = {k: e.disk_bytes() for k, e in engines.items()}
        final_counts = {
            k: e.execute("SELECT COUNT(*) FROM items")[0][0]
            for k, e in engines.items()}
        expected_final = args.rows + args.repeats * args.txn_ops
        assert final_counts == {"sqlite": expected_final,
                                "vazi": expected_final}, final_counts
    finally:
        for eng in engines.values():
            try:
                eng.close()
            except Exception:
                pass
        if not args.keep:
            shutil.rmtree(workdir, ignore_errors=True)

    summary = {w: {k: s.summary() for k, s in per.items()}
               for w, per in results.items()}
    report = {
        "meta": meta, "args": vars(args), "load_seconds": load_seconds,
        "disk_bytes_after": disk, "results": summary,
    }
    if args.json:
        Path(args.json).write_text(json.dumps(report, indent=2, default=str))

    # ------------------------------------------------------------ report
    print("# Vazi DB vs SQLite — matched-workload comparison (measured)\n")
    print("Environment label: **shared build VM** (not a production "
          "benchmark rig). Numbers are from this run only.\n")
    for k in ("date_utc", "host", "cpu", "cores_visible", "mem_total",
              "load_avg", "python", "sqlite_version", "vazi_server_bin",
              "git_rev", "workdir", "workdir_fs", "sqlite_pragmas"):
        print(f"- {k}: {meta[k]}")
    print(f"- dataset: {args.rows} items rows + {GROUPS} grps rows, "
          f"index on grp; repeats={args.repeats} (engine order alternated), "
          f"warmup before timing")
    print("- SQLite: embedded in-process, WAL, synchronous=FULL "
          "(fsync/commit), other pragmas default (above).")
    print("- Vazi: release server on loopback via Python SDK/VZP — "
          "NOT embedded; point ops include TCP+SDK overhead. "
          "Rate limit raised and PBKDF2 lowered for bench setup only.")
    print("\nComparator availability on this VM (PATH probe):\n")
    for label, found in meta["comparators_on_path"].items():
        state = f"present ({found})" if found else "NOT AVAILABLE — not run, no numbers"
        print(f"- {label}: {state}")
    print("\nDataset load (single load per engine, 1000-row INSERTs, "
          "index creation excluded):\n")
    for key in ("sqlite", "vazi"):
        print(f"- {key}: {load_seconds[key]:.2f} s "
              f"({args.rows / load_seconds[key]:,.0f} rows/s); "
              f"on-disk after all workloads: {disk[key]:,} bytes")
    print("\n| workload | SQLite median (min–max) | Vazi median (min–max) "
          "| SQLite p50/p95 | Vazi p50/p95 |")
    print("|---|---|---|---|---|")
    for workload, label in WORKLOAD_DOC.items():
        cells = []
        for key in ("sqlite", "vazi"):
            s = summary[workload][key]
            if workload == "index_build":
                med = 1000.0 / s["ops_per_s_median"]
                cells.append(f"{med:.1f} ms/build")
            else:
                cells.append(
                    f"{s['ops_per_s_median']:,.0f} "
                    f"({s['ops_per_s_min']:,.0f}–{s['ops_per_s_max']:,.0f})")
        for key in ("sqlite", "vazi"):
            s = summary[workload][key]
            cells.append(
                f"{s['p50_us']:,.0f} µs / {s['p95_us']:,.0f} µs"
                if s["p50_us"] is not None else "—")
        print(f"| {label} | {cells[0]} | {cells[1]} | {cells[2]} | {cells[3]} |")
    print("\nHonest notes:")
    print("- Shared VM, other agents may be running; load average above. "
          "Treat as order-of-magnitude, not a competitive claim.")
    print("- Embedded-vs-server asymmetry (above) penalises Vazi on "
          "point operations; bulk/aggregation rows amortise it.")
    print("- fsync cost is whatever this VM's btrfs volume provides; "
          "write/txn numbers will differ on disks with real fsync latency.")
    print("- Both engines saw identical rows/SQL/key sequences; "
          "count/SUM/GROUP BY results were cross-checked equal.")
    print("- Reproduce: `python3 benchmarks/compare_sqlite.py` "
          "(--rows/--repeats/--json to vary).")


if __name__ == "__main__":
    main()
