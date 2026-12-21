#!/usr/bin/env python3
"""Phase 4 performance suite: matched workloads across engines.

Engines:
  - sqlite        embedded in-process (stdlib sqlite3), WAL +
                  synchronous=FULL (fsync per commit).
  - vazi-embedded the Rust example `crates/vazi-sql/examples/perf_suite.rs`
                  run as a subprocess per scale; its stdout JSON lines are
                  collected verbatim (see that file for the contract).
  - vazi-server   release `vazi-server` on loopback driven through the
                  Python SDK (sdk/python). NETWORK + SDK ARE INSIDE THE
                  MEASUREMENT; this is a client-server number, not an
                  embedded number. Runs a workload subset at
                  --server-scale only.
  - postgres      a throwaway PostgreSQL cluster (initdb in the workdir,
                  unix socket only, fsync/synchronous_commit left at
                  their defaults = on), loaded via psql and measured via
                  pgbench custom scripts (--log for latencies). Also a
                  client-server number. If the PostgreSQL binaries are
                  absent the engine is recorded `unavailable` with NO
                  numbers; nothing is ever filled in from elsewhere.

Matched methodology (mirrors the Rust embedded suite exactly):
  - Deterministic data: items(id PK, grp=id%100, label='value-{id}',
    amount=(id*7)%100000) for id in 1..=scale, plus grps(grp, name)
    with 100 rows. Load = 1000-row multi-value INSERTs, autocommit.
  - Checksum COUNT(*)/SUM(amount) is taken after load, BEFORE any
    mutation, and must agree across engines (and with the analytic
    expected value) or the report carries an explicit ERROR and the
    process exits 2.
  - Same workload order, operation counts and deterministic LCG id
    sequences as the Rust suite (see WORKLOADS / counts below).
    PostgreSQL is the exception for key choice: pgbench picks ids with
    its own seeded RNG (`--random-seed=42`), and its mixed workload is
    a weighted 9:1 script choice (expected 90/10, not exact counts).
  - Data directories live on a real disk (default
    benchmarks/.perf-work), never /tmp (tmpfs here: fsync is free and
    write numbers would be meaningless). A /tmp workdir is allowed
    only if explicitly requested and is flagged in the report.
  - Recovery is a CLEAN close/restart + COUNT(*), not crash recovery.

Root note: PostgreSQL refuses to run as root. When euid==0 and a
`postgres` user exists, initdb/pg_ctl run via `runuser -u postgres --`
and the cluster directory is chowned to postgres. If postgres cannot
traverse the workdir path (restrictive home permissions), the cluster
falls back to /var/lib/postgresql/vazi-perf/... and the report says so
explicitly, including the filesystem, because that may be a different
disk than the other engines. Use --pg-workdir to choose a traversable
same-disk location yourself.

Exit codes: 0 = ok (unavailable/aborted/skipped engines included),
1 = an engine errored mid-run, 2 = checksum mismatch.

Examples:
  python3 benchmarks/perf_suite.py --scales 10000 --engines sqlite,postgres
  python3 benchmarks/perf_suite.py --scales 100000,1000000 \
      --engines sqlite,vazi-embedded,vazi-server,postgres \
      --json benchmarks/perf.json --md benchmarks/perf.md
  benchmarks/postgres_bench.sh        # postgres + sqlite convenience
"""
import argparse
import datetime
import glob
import json
import os
import platform
import re
import resource
import shutil
import socket
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "sdk" / "python"))

GROUPS = 100
WORKLOADS = [
    "load_batch_insert", "index_build", "point_read_pk",
    "index_scan_grp_count", "range_scan_1000", "group_by",
    "join_group_by", "mixed_90r_10w", "concurrent_readers_4",
    "concurrent_writers_4", "concurrent_mixed_2r2w",
    "point_update_autocommit", "txn_1row", "txn_10row",
    "recovery_reopen",
]
SERVER_WORKLOADS = [
    "load_batch_insert", "point_read_pk", "range_scan_1000", "group_by",
    "join_group_by", "point_update_autocommit", "txn_1row",
]
ENGINES = ["sqlite", "vazi-embedded", "vazi-server", "postgres"]

SCHEMA_ITEMS = ("CREATE TABLE items (id BIGINT PRIMARY KEY, grp BIGINT, "
                "label TEXT, amount BIGINT)")
SCHEMA_GRPS = "CREATE TABLE grps (grp BIGINT PRIMARY KEY, name TEXT)"
GRPS_INSERT = "INSERT INTO grps VALUES " + ", ".join(
    f"({g}, 'group-{g}')" for g in range(GROUPS))


def log(msg):
    print(f"[perf_suite] {msg}", file=sys.stderr, flush=True)


# --------------------------------------------------------------- helpers
class Lcg:
    """Identical to the Rust suite: wrapping u64 LCG, ids in 1..=rows."""
    MASK = (1 << 64) - 1

    def __init__(self, seed):
        self.state = seed & self.MASK

    def next_id(self, rows):
        self.state = (self.state * 6364136223846793005
                      + 1442695040888963407) & self.MASK
        return ((self.state >> 33) % rows) + 1


def pct(sorted_vals, p):
    if not sorted_vals:
        return None
    rank = int(p / 100.0 * len(sorted_vals) + 0.999999)
    return sorted_vals[max(0, min(len(sorted_vals) - 1, rank - 1))]


def record(engine, scale, workload, ops, secs, lat_us=None, notes=""):
    lat = sorted(lat_us) if lat_us else []
    return {
        "engine": engine, "scale": scale, "workload": workload,
        "ops": ops, "secs": round(secs, 6),
        "ops_per_s": round(ops / secs, 1) if secs > 0 else 0.0,
        "p50_us": round(pct(lat, 50), 1) if lat else None,
        "p95_us": round(pct(lat, 95), 1) if lat else None,
        "p99_us": round(pct(lat, 99), 1) if lat else None,
        "notes": notes,
    }


def status(engine, scale, kind, notes, **extra):
    rec = {"engine": engine, "scale": scale, "kind": kind, "notes": notes}
    rec.update(extra)
    return rec


def meta_record(engine, scale, rss_kb, rss_peak_kb, disk_bytes,
                recovery_ms, checksum_count, checksum_sum, notes=""):
    return {
        "engine": engine, "scale": scale, "kind": "meta",
        "rss_kb": rss_kb, "rss_peak_kb": rss_peak_kb,
        "disk_bytes": disk_bytes, "recovery_ms": recovery_ms,
        "checksum_count": checksum_count, "checksum_sum": checksum_sum,
        "notes": notes,
    }


def row_values(start, end):
    return ", ".join(
        f"({i}, {i % GROUPS}, 'value-{i}', {(i * 7) % 100000})"
        for i in range(start, end + 1))


def expected_checksum(scale):
    """(count, sum(amount)) computed analytically; (7i mod 100000) has
    period 100000 because gcd(7, 100000) = 1."""
    period_sum = sum((i * 7) % 100000 for i in range(1, 100001))
    full, rem = divmod(scale, 100000)
    total = full * period_sum + sum(
        ((full * 100000 + i) * 7) % 100000 for i in range(1, rem + 1))
    return scale, total


def group_reps(scale):
    # Same schedule as the Rust suite.
    return 20 if scale <= 200_000 else 10 if scale <= 2_000_000 else 3


def point_ops(scale):
    return 2000 if scale >= 5_000_000 else 5000


def proc_rss_kb(pid=None):
    """(VmRSS kB, VmHWM kB) from /proc; (None, None) if unavailable."""
    path = f"/proc/{pid or 'self'}/status"
    rss = hwm = None
    try:
        for line in Path(path).read_text().splitlines():
            if line.startswith("VmRSS:"):
                rss = int(line.split()[1])
            elif line.startswith("VmHWM:"):
                hwm = int(line.split()[1])
    except (OSError, ValueError, IndexError):
        pass
    return rss, hwm


def dir_bytes(path):
    total = 0
    for p in Path(path).rglob("*"):
        try:
            if p.is_file() and not p.is_symlink():
                total += p.stat().st_size
        except OSError:
            pass
    return total


def fs_type(path):
    try:
        return subprocess.run(
            ["stat", "-f", "-c", "%T", str(path)], capture_output=True,
            text=True, timeout=5).stdout.strip() or "unknown"
    except Exception:
        return "unknown"


def bin_info(path):
    p = Path(path) if path else None
    if not p or not p.exists():
        return "missing"
    st = p.stat()
    mtime = datetime.datetime.fromtimestamp(
        st.st_mtime, datetime.timezone.utc).isoformat()
    return f"{p} ({st.st_size} bytes, mtime {mtime})"


def safe_rmtree(path, allowed_roots):
    """Delete only paths we created under an allowed root."""
    p = Path(path).resolve()
    for root in allowed_roots:
        r = Path(root).resolve()
        if p != r and r in p.parents:
            shutil.rmtree(p, ignore_errors=True)
            return True
    log(f"refusing to delete {p}: not under {allowed_roots}")
    return False


# ------------------------------------------------------------ environment
def find_postgres_bins():
    """Locate psql/initdb/pg_ctl/pgbench on PATH or /usr/lib/postgresql/*."""
    needed = ["psql", "initdb", "pg_ctl", "pgbench"]
    found = {}
    for name in needed:
        w = shutil.which(name)
        if w:
            found[name] = w
    if len(found) < len(needed):
        candidates = sorted(
            glob.glob("/usr/lib/postgresql/*/bin"), reverse=True)
        for bindir in candidates:
            for name in needed:
                p = os.path.join(bindir, name)
                if name not in found and os.access(p, os.X_OK):
                    found[name] = p
            if len(found) == len(needed):
                break
    return found, [n for n in needed if n not in found]


def env_metadata(workdir, args, embedded_bin):
    cpu = mem_total = mem_avail = "unknown"
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                cpu = line.split(":", 1)[1].strip()
                break
    except OSError:
        pass
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal"):
                mem_total = line.split(":", 1)[1].strip()
            elif line.startswith("MemAvailable"):
                mem_avail = line.split(":", 1)[1].strip()
    except OSError:
        pass
    git_rev, git_dirty = "unknown", None
    try:
        git_rev = subprocess.run(
            ["git", "-C", str(ROOT), "rev-parse", "--short", "HEAD"],
            capture_output=True, text=True, timeout=5).stdout.strip() \
            or "unknown"
        git_dirty = len(subprocess.run(
            ["git", "-C", str(ROOT), "status", "--porcelain"],
            capture_output=True, text=True, timeout=10).stdout.splitlines())
    except Exception:
        pass
    pg_bins, pg_missing = find_postgres_bins()
    pg_version = None
    if "postgres" not in pg_missing and pg_bins.get("psql"):
        try:
            pg_version = subprocess.run(
                [pg_bins["psql"], "--version"], capture_output=True,
                text=True, timeout=5).stdout.strip()
        except Exception:
            pass
    return {
        "date_utc": datetime.datetime.now(
            datetime.timezone.utc).isoformat(),
        "host": platform.platform(),
        "hostname": platform.node(),
        "cpu": cpu,
        "cores_visible": os.cpu_count(),
        "mem_total": mem_total,
        "mem_available_at_start": mem_avail,
        "load_avg_at_start": list(os.getloadavg()),
        "python": platform.python_version(),
        "sqlite_version": sqlite3.sqlite_version,
        "postgres_version": pg_version,
        "postgres_bins": pg_bins,
        "postgres_missing_bins": pg_missing,
        "vazi_cli_bin": bin_info(os.environ.get(
            "VAZI_CLI_BIN", str(ROOT / "target/release/vazi"))),
        "vazi_server_bin": bin_info(os.environ.get(
            "VAZI_SERVER_BIN", str(ROOT / "target/release/vazi-server"))),
        "vazi_embedded_bin": bin_info(embedded_bin),
        "git_rev": git_rev,
        "git_dirty_files": git_dirty,
        "workdir": str(workdir),
        "workdir_fs": fs_type(workdir),
        "workdir_is_tmp": str(workdir).startswith("/tmp/"),
        "euid": os.geteuid() if hasattr(os, "geteuid") else None,
        "args": {k: (str(v) if isinstance(v, Path) else v)
                 for k, v in vars(args).items()},
    }


# ----------------------------------------------------------------- sqlite
def _sqlite_connect(path):
    conn = sqlite3.connect(str(path), isolation_level=None)  # autocommit
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=FULL")
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


def run_sqlite(scale, run_dir):
    """Embedded SQLite, workload-for-workload mirror of the Rust suite."""
    eng = "sqlite"
    records = []
    db_path = run_dir / f"sqlite-{scale}.db"
    conn = _sqlite_connect(db_path)
    pragmas = {p: conn.execute(f"PRAGMA {p}").fetchone()[0]
               for p in ("journal_mode", "synchronous", "page_size",
                         "cache_size", "busy_timeout")}
    log(f"sqlite scale={scale} pragmas={pragmas}")
    try:
        conn.execute(SCHEMA_ITEMS)
        conn.execute(SCHEMA_GRPS)
        conn.execute(GRPS_INSERT)

        t0 = time.perf_counter()
        for base in range(1, scale + 1, 1000):
            conn.execute("INSERT INTO items VALUES "
                         + row_values(base, min(base + 999, scale)))
        secs = time.perf_counter() - t0
        records.append(record(
            eng, scale, "load_batch_insert", scale, secs,
            notes="1000 rows per INSERT, autocommit, literal multi-row "
                  "VALUES; WAL synchronous=FULL"))
        rss_after_load, _ = proc_rss_kb()

        checksum_count, checksum_sum = conn.execute(
            "SELECT COUNT(*), SUM(amount) FROM items").fetchone()

        t0 = time.perf_counter()
        conn.execute("CREATE INDEX items_grp ON items (grp)")
        secs = time.perf_counter() - t0
        records.append(record(eng, scale, "index_build", 1, secs,
                              [secs * 1e6],
                              "CREATE INDEX items_grp ON items(grp)"))

        def point_read(c, i):
            rows = c.execute(
                "SELECT id, grp, label, amount FROM items WHERE id = ?",
                (i,)).fetchall()
            assert len(rows) == 1, (i, rows)

        def point_update(c, i):
            c.execute("UPDATE items SET amount = amount + 1 WHERE id = ?",
                      (i,))

        # point_read_pk
        n = point_ops(scale)
        lcg = Lcg(0x9E3779B97F4A7C15)
        lat, t0 = [], time.perf_counter()
        for _ in range(n):
            i = lcg.next_id(scale)
            s = time.perf_counter()
            point_read(conn, i)
            lat.append((time.perf_counter() - s) * 1e6)
        records.append(record(
            eng, scale, "point_read_pk", n, time.perf_counter() - t0, lat,
            "parameterised PK lookup, deterministic LCG ids (same as Rust)"))

        # index_scan_grp_count
        lat, t0 = [], time.perf_counter()
        for i in range(200):
            s = time.perf_counter()
            conn.execute("SELECT COUNT(*) FROM items WHERE grp = ?",
                         (i % GROUPS,)).fetchall()
            lat.append((time.perf_counter() - s) * 1e6)
        records.append(record(
            eng, scale, "index_scan_grp_count", 200,
            time.perf_counter() - t0, lat,
            "COUNT(*) WHERE grp=?, grp cycles 0..99 twice"))

        # range_scan_1000 (same deterministic starts as Rust)
        span = max(1, scale - 1000)
        lat, t0 = [], time.perf_counter()
        for i in range(30):
            start = (i * 9973) % span
            s = time.perf_counter()
            rows = conn.execute(
                "SELECT id, grp, label, amount FROM items "
                "WHERE id > ? AND id <= ?", (start, start + 1000)).fetchall()
            if scale >= 1000:
                assert len(rows) == 1000, len(rows)
            lat.append((time.perf_counter() - s) * 1e6)
        records.append(record(
            eng, scale, "range_scan_1000", 30, time.perf_counter() - t0,
            lat, "30 range queries, 1000 rows each, deterministic starts"))

        # group_by / join_group_by
        reps = group_reps(scale)
        for workload, sql, note in (
            ("group_by",
             "SELECT grp, COUNT(*), SUM(amount) FROM items GROUP BY grp",
             "GROUP BY grp COUNT/SUM over full table"),
            ("join_group_by",
             "SELECT g.name, COUNT(*), SUM(i.amount) FROM items i "
             "JOIN grps g ON g.grp = i.grp GROUP BY g.name",
             "items JOIN grps GROUP BY name COUNT/SUM"),
        ):
            lat, t0 = [], time.perf_counter()
            for _ in range(reps):
                s = time.perf_counter()
                rows = conn.execute(sql).fetchall()
                assert len(rows) == min(GROUPS, scale), len(rows)
                lat.append((time.perf_counter() - s) * 1e6)
            records.append(record(eng, scale, workload, reps,
                                  time.perf_counter() - t0, lat, note))

        # concurrent helpers: one connection per thread, barrier start
        def run_threads(specs):
            """specs: list of callables(conn)->lat list. Returns pooled lat."""
            barrier = threading.Barrier(len(specs))
            results, errors = [None] * len(specs), []

            def worker(idx, fn):
                c = _sqlite_connect(db_path)
                try:
                    barrier.wait()
                    results[idx] = fn(c)
                except Exception as e:  # noqa: BLE001 - reported, not hidden
                    errors.append(f"thread {idx}: {e!r}")
                finally:
                    c.close()

            threads = [threading.Thread(target=worker, args=(i, fn))
                       for i, fn in enumerate(specs)]
            t_start = time.perf_counter()
            for th in threads:
                th.start()
            for th in threads:
                th.join()
            elapsed = time.perf_counter() - t_start
            if errors:
                raise RuntimeError("; ".join(errors))
            pooled = [x for part in results for x in part]
            return elapsed, pooled

        def reader_spec(tid, seed):
            def fn(c):
                l = Lcg(seed ^ (tid + 1))
                lat = []
                for _ in range(2000):
                    i = l.next_id(scale)
                    s = time.perf_counter()
                    point_read(c, i)
                    lat.append((time.perf_counter() - s) * 1e6)
                return lat
            return fn

        def writer_spec(tid, span_rows, stride):
            def fn(c):
                lat = []
                for i in range(250):
                    row_id = tid * span_rows + (i * stride) % span_rows + 1
                    s = time.perf_counter()
                    point_update(c, row_id)
                    lat.append((time.perf_counter() - s) * 1e6)
                return lat
            return fn

        elapsed, lat = run_threads(
            [reader_spec(t, 0x9E3779B97F4A7C15) for t in range(4)])
        records.append(record(
            eng, scale, "concurrent_readers_4", 8000, elapsed, lat,
            "4 threads x 2000 point reads, connection per thread; "
            "Python GIL applies"))

        # mixed_90r_10w (writes begin; checksum already taken)
        lcg = Lcg(0xD1B54A32D192ED03)
        lat, t0 = [], time.perf_counter()
        for i in range(2000):
            row_id = lcg.next_id(scale)
            s = time.perf_counter()
            if i % 10 == 9:
                point_update(conn, row_id)
            else:
                point_read(conn, row_id)
            lat.append((time.perf_counter() - s) * 1e6)
        records.append(record(
            eng, scale, "mixed_90r_10w", 2000, time.perf_counter() - t0,
            lat, "1800 point reads + 200 point updates (autocommit), "
                 "single connection"))

        quarter = max(1, scale // 4)
        elapsed, lat = run_threads(
            [writer_spec(t, quarter, 37) for t in range(4)])
        records.append(record(
            eng, scale, "concurrent_writers_4", 1000, elapsed, lat,
            "4 threads x 250 autocommit point updates, disjoint quarters; "
            "SQLite serialises writers (busy_timeout=30000)"))

        half = max(1, scale // 2)
        elapsed, lat = run_threads(
            [reader_spec(t, 0xA0761D6478BD642F) for t in range(2)]
            + [writer_spec(t, half, 53) for t in range(2)])
        records.append(record(
            eng, scale, "concurrent_mixed_2r2w", 4500, elapsed, lat,
            "2 readers x 2000 + 2 writers x 250 (disjoint halves), "
            "connection per thread"))

        # point_update_autocommit
        lcg = Lcg(0xE7037ED1A0B428DB)
        lat, t0 = [], time.perf_counter()
        for _ in range(500):
            row_id = lcg.next_id(scale)
            s = time.perf_counter()
            point_update(conn, row_id)
            lat.append((time.perf_counter() - s) * 1e6)
        records.append(record(
            eng, scale, "point_update_autocommit", 500,
            time.perf_counter() - t0, lat,
            "UPDATE amount=amount+1 WHERE id=?, autocommit, fsync/commit"))

        # txn_1row / txn_10row: fresh ids above the loaded range
        next_id = scale
        lat, t0 = [], time.perf_counter()
        for _ in range(200):
            next_id += 1
            s = time.perf_counter()
            conn.execute("BEGIN")
            conn.execute(
                "INSERT INTO items VALUES (?, ?, ?, ?)",
                (next_id, next_id % 100, f"value-{next_id}",
                 (next_id * 7) % 100000))
            conn.execute("COMMIT")
            lat.append((time.perf_counter() - s) * 1e6)
        records.append(record(
            eng, scale, "txn_1row", 200, time.perf_counter() - t0, lat,
            "200x BEGIN/INSERT(1 row, parameterised)/COMMIT"))

        lat, t0 = [], time.perf_counter()
        for _ in range(100):
            s = time.perf_counter()
            conn.execute("BEGIN")
            for _ in range(10):
                next_id += 1
                conn.execute(
                    "INSERT INTO items VALUES (?, ?, ?, ?)",
                    (next_id, next_id % 100, f"value-{next_id}",
                     (next_id * 7) % 100000))
            conn.execute("COMMIT")
            lat.append((time.perf_counter() - s) * 1e6)
        records.append(record(
            eng, scale, "txn_10row", 100, time.perf_counter() - t0, lat,
            "100x BEGIN/10x INSERT(1 row each, parameterised)/COMMIT"))
    finally:
        conn.close()

    disk = sum(Path(str(db_path) + sfx).stat().st_size
               for sfx in ("", "-wal", "-shm")
               if Path(str(db_path) + sfx).exists())

    t0 = time.perf_counter()
    conn = _sqlite_connect(db_path)
    try:
        recovered = conn.execute("SELECT COUNT(*) FROM items").fetchone()[0]
    finally:
        conn.close()
    secs = time.perf_counter() - t0
    records.append(record(
        eng, scale, "recovery_reopen", 1, secs, [secs * 1e6],
        f"close + reopen + COUNT(*); recovered_count={recovered} "
        f"(loaded {scale} + 1200 txn rows); clean close, not a crash"))
    if recovered != scale + 1200:
        records.append(status(
            eng, scale, "error",
            f"recovered_count={recovered}, expected {scale + 1200}"))

    rss_peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss  # KiB
    records.append(meta_record(
        eng, scale, rss_after_load, rss_peak, disk, round(secs * 1000, 3),
        checksum_count, checksum_sum,
        notes=f"rss_kb = Python process VmRSS after load; rss_peak_kb = "
              f"ru_maxrss of the whole perf_suite process (cumulative, "
              f"includes interpreter and any engines run before sqlite); "
              f"pragmas={pragmas}"))
    return records


# ---------------------------------------------------------- vazi-embedded
def resolve_embedded_bin(args):
    if args.vazi_embedded_bin:
        return Path(args.vazi_embedded_bin)
    if os.environ.get("VAZI_EMBEDDED_BIN"):
        return Path(os.environ["VAZI_EMBEDDED_BIN"])
    for cand in (ROOT / "target/release/examples/perf_suite",
                 ROOT / "target/release/perf_suite"):
        if cand.exists():
            return cand
    return ROOT / "target/release/examples/perf_suite"


def maybe_build_embedded(args, bin_path):
    """Build the Rust example unless --skip-build. Returns error or None."""
    if bin_path.exists() or args.skip_build:
        return None
    if args.vazi_embedded_bin:
        return f"--vazi-embedded-bin {bin_path} does not exist"
    log("building vazi-embedded example: "
        "cargo build --release -p vazi-sql --example perf_suite")
    try:
        proc = subprocess.run(
            ["cargo", "build", "--release", "-p", "vazi-sql",
             "--example", "perf_suite"],
            cwd=ROOT, capture_output=True, text=True, timeout=1800)
    except Exception as e:  # noqa: BLE001
        return f"cargo build failed to run: {e!r}"
    if proc.returncode != 0 or not bin_path.exists():
        tail = (proc.stderr or proc.stdout)[-2000:]
        return f"cargo build exit={proc.returncode}; tail: {tail}"
    return None


def run_vazi_embedded(scale, run_dir, args, bin_path, build_error):
    eng = "vazi-embedded"
    if build_error or not Path(bin_path).exists():
        reason = build_error or (
            f"binary {bin_path} not found"
            + (" (--skip-build given)" if args.skip_build else ""))
        return [status(eng, scale, "unavailable",
                       f"not run, no numbers: {reason}")]
    data_dir = run_dir / f"vazi-embedded-{scale}"
    env = dict(os.environ)
    if args.rss_limit_kb:
        env["VAZI_PERF_RSS_LIMIT_KB"] = str(args.rss_limit_kb)
    cmd = [str(bin_path), "--rows", str(scale), "--dir", str(data_dir)]
    log(f"vazi-embedded scale={scale}: {' '.join(cmd)} "
        f"VAZI_PERF_RSS_LIMIT_KB={env.get('VAZI_PERF_RSS_LIMIT_KB', '0')}")
    records, stderr_lines = [], []
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, text=True, env=env)

    def drain_stderr():
        for line in proc.stderr:
            stderr_lines.append(line.rstrip())
            print(f"  {line}", end="", file=sys.stderr, flush=True)

    t = threading.Thread(target=drain_stderr, daemon=True)
    t.start()
    aborted = None
    for line in proc.stdout:
        line = line.strip()
        if not line:
            continue
        try:
            rec = json.loads(line)
        except json.JSONDecodeError:
            records.append(status(eng, scale, "error",
                                  f"non-JSON stdout line: {line[:500]}"))
            continue
        records.append(rec)
        if rec.get("kind") == "aborted":
            aborted = rec
    proc.wait()
    t.join(timeout=5)
    seen = {r.get("workload") for r in records if r.get("workload")}
    missing = [w for w in WORKLOADS if w not in seen]
    if aborted is not None:
        records.append(status(
            eng, scale, "aborted",
            f"RSS limit {args.rss_limit_kb} KiB exceeded during load "
            f"(rows_loaded={aborted.get('rows_loaded')}, "
            f"rss_kb={aborted.get('rss_kb')}); remaining workloads NOT "
            f"run and NOT estimated: {missing}",
            exit_code=proc.returncode))
    elif proc.returncode != 0:
        records.append(status(
            eng, scale, "error",
            f"exit={proc.returncode}; missing workloads: {missing}; "
            f"stderr tail: {' | '.join(stderr_lines[-10:])}",
            exit_code=proc.returncode))
    elif missing:
        records.append(status(
            eng, scale, "error",
            f"exit=0 but workloads missing from output: {missing}"))
    return records


# ------------------------------------------------------------ vazi-server
def run_vazi_server(scale, run_dir, args):
    """Loopback server via Python SDK. Subset at --server-scale only;
    network + SDK encode/decode are inside every measurement."""
    eng = "vazi-server"
    if scale != args.server_scale:
        return [status(
            eng, scale, "skipped",
            f"vazi-server runs only at --server-scale="
            f"{args.server_scale} (subset {SERVER_WORKLOADS}); "
            f"no numbers at scale {scale}")]
    cli = Path(os.environ.get("VAZI_CLI_BIN",
                              str(ROOT / "target/release/vazi")))
    server = Path(os.environ.get(
        "VAZI_SERVER_BIN", str(ROOT / "target/release/vazi-server")))
    missing = [str(p) for p in (cli, server) if not p.exists()]
    if missing:
        return [status(eng, scale, "unavailable",
                       f"not run, no numbers: missing binaries {missing} "
                       f"(build: cargo build --release -p vazi-cli "
                       f"-p vazi-server)")]
    try:
        from vazi import ConnectOptions, VaziClient
    except Exception as e:  # noqa: BLE001
        return [status(eng, scale, "unavailable",
                       f"not run, no numbers: Python SDK import failed: "
                       f"{e!r}")]

    db_dir = run_dir / f"vazi-server-{scale}"
    # Bench-only settings (documented in docs/BENCHMARKING.md): the
    # default 600/min rate limit would throttle the bench, not the
    # engine; PBKDF2 is lowered for setup authentication only. Neither
    # changes per-query engine work.
    env = {**os.environ, "VAZI_PBKDF2_ITERATIONS": "1000",
           "VAZI_RATE_LIMIT_PER_MINUTE": "1000000"}
    note_net = ("loopback TCP + Python SDK/VZP inside measurement; "
                "bench-only rate-limit/PBKDF2 settings (see "
                "docs/BENCHMARKING.md)")
    records = []
    proc = None
    client = None
    try:
        subprocess.run([str(cli), "sql", str(db_dir), "SELECT 1"],
                       check=True, env=env, capture_output=True, text=True)
        subprocess.run([str(cli), "user", "create", str(db_dir),
                        "admin", "admin"],
                       check=True, capture_output=True, text=True,
                       env={**env, "VAZI_USER_PASSWORD": "bench-pw"})
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        sock.close()
        err_path = run_dir / f"vazi-server-{scale}.stderr.log"
        with open(err_path, "w") as err_f:
            proc = subprocess.Popen(
                [str(server), "--data-dir", str(db_dir), "--port",
                 str(port), "--http-port", "off"],
                env=env, stdout=subprocess.DEVNULL, stderr=err_f)
        deadline = time.time() + 30
        while True:
            try:
                client = VaziClient.connect(ConnectOptions(
                    port=port, username="admin", password="bench-pw"))
                break
            except Exception:
                if proc.poll() is not None or time.time() > deadline:
                    tail = err_path.read_text(errors="replace")[-2000:]
                    raise RuntimeError(
                        f"vazi-server did not start; stderr tail: {tail}")
                time.sleep(0.1)

        def execute(sql, params=()):
            return client.query(sql, list(params)).rows

        execute(SCHEMA_ITEMS)
        execute(SCHEMA_GRPS)
        execute(GRPS_INSERT)
        t0 = time.perf_counter()
        for base in range(1, scale + 1, 1000):
            execute("INSERT INTO items VALUES "
                    + row_values(base, min(base + 999, scale)))
        records.append(record(
            eng, scale, "load_batch_insert", scale,
            time.perf_counter() - t0,
            notes=f"1000 rows per INSERT, autocommit; {note_net}"))
        row = execute("SELECT COUNT(*), SUM(amount) FROM items")[0]
        checksum_count, checksum_sum = int(row[0]), int(row[1])
        execute("CREATE INDEX items_grp ON items (grp)")  # untimed subset

        n = point_ops(scale)
        lcg = Lcg(0x9E3779B97F4A7C15)
        lat, t0 = [], time.perf_counter()
        for _ in range(n):
            i = lcg.next_id(scale)
            s = time.perf_counter()
            rows = execute("SELECT id, grp, label, amount FROM items "
                           "WHERE id = ?", (i,))
            assert len(rows) == 1, rows
            lat.append((time.perf_counter() - s) * 1e6)
        records.append(record(eng, scale, "point_read_pk", n,
                              time.perf_counter() - t0, lat, note_net))

        span = max(1, scale - 1000)
        lat, t0 = [], time.perf_counter()
        for i in range(30):
            start = (i * 9973) % span
            s = time.perf_counter()
            rows = execute("SELECT id, grp, label, amount FROM items "
                           "WHERE id > ? AND id <= ?",
                           (start, start + 1000))
            if scale >= 1000:
                assert len(rows) == 1000, len(rows)
            lat.append((time.perf_counter() - s) * 1e6)
        records.append(record(eng, scale, "range_scan_1000", 30,
                              time.perf_counter() - t0, lat, note_net))

        reps = group_reps(scale)
        for workload, sql in (
            ("group_by",
             "SELECT grp, COUNT(*), SUM(amount) FROM items GROUP BY grp"),
            ("join_group_by",
             "SELECT g.name, COUNT(*), SUM(i.amount) FROM items i "
             "JOIN grps g ON g.grp = i.grp GROUP BY g.name"),
        ):
            lat, t0 = [], time.perf_counter()
            for _ in range(reps):
                s = time.perf_counter()
                rows = execute(sql)
                assert len(rows) == min(GROUPS, scale), len(rows)
                lat.append((time.perf_counter() - s) * 1e6)
            records.append(record(eng, scale, workload, reps,
                                  time.perf_counter() - t0, lat, note_net))

        lcg = Lcg(0xE7037ED1A0B428DB)
        lat, t0 = [], time.perf_counter()
        for _ in range(500):
            i = lcg.next_id(scale)
            s = time.perf_counter()
            execute("UPDATE items SET amount = amount + 1 WHERE id = ?",
                    (i,))
            lat.append((time.perf_counter() - s) * 1e6)
        records.append(record(eng, scale, "point_update_autocommit", 500,
                              time.perf_counter() - t0, lat, note_net))

        next_id = scale
        lat, t0 = [], time.perf_counter()
        for _ in range(200):
            next_id += 1
            s = time.perf_counter()
            execute("BEGIN")
            execute("INSERT INTO items VALUES (?, ?, ?, ?)",
                    (next_id, next_id % 100, f"value-{next_id}",
                     (next_id * 7) % 100000))
            execute("COMMIT")
            lat.append((time.perf_counter() - s) * 1e6)
        records.append(record(eng, scale, "txn_1row", 200,
                              time.perf_counter() - t0, lat, note_net))

        rss, rss_peak = proc_rss_kb(proc.pid)
        records.append(meta_record(
            eng, scale, rss, rss_peak, dir_bytes(db_dir), None,
            checksum_count, checksum_sum,
            notes=f"server process RSS at end of run; recovery not "
                  f"measured for vazi-server subset; index build untimed; "
                  f"{note_net}"))
    except Exception as e:  # noqa: BLE001 - recorded, other engines continue
        records.append(status(eng, scale, "error", f"{e!r}"))
    finally:
        if client is not None:
            try:
                client.close()
            except Exception:
                pass
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
    return records


# ---------------------------------------------------------------- postgres
def _pg_as_postgres(cmd):
    """Wrap a server-side command to run as the postgres user when root
    (PostgreSQL refuses to run as root)."""
    if os.geteuid() == 0 and shutil.which("runuser"):
        return ["runuser", "-u", "postgres", "--"] + cmd
    return cmd


def _postgres_user_exists():
    try:
        import pwd
        pwd.getpwnam("postgres")
        return True
    except Exception:
        return False


def _chown_postgres(path):
    if os.geteuid() == 0 and _postgres_user_exists():
        import pwd
        pw = pwd.getpwnam("postgres")
        os.chown(path, pw.pw_uid, pw.pw_gid)


def _traversable_by_postgres(path):
    if os.geteuid() != 0 or not _postgres_user_exists():
        return True
    proc = subprocess.run(
        ["runuser", "-u", "postgres", "--", "test", "-x", str(path)],
        capture_output=True)
    return proc.returncode == 0


def run_postgres(scale, run_dir, args, cleanup_paths):
    """Throwaway cluster: initdb + unix socket, fsync/synchronous_commit
    at defaults (on), load via psql, measure via pgbench --log."""
    eng = "postgres"
    bins, missing = find_postgres_bins()
    if missing:
        return [status(
            eng, scale, "unavailable",
            f"not run, no numbers: missing PostgreSQL binaries "
            f"{missing} (searched PATH and /usr/lib/postgresql/*/bin)")]
    if os.geteuid() == 0 and not _postgres_user_exists():
        return [status(
            eng, scale, "unavailable",
            "not run, no numbers: running as root and no 'postgres' "
            "user exists; PostgreSQL refuses to run as root")]

    records = []
    # --- choose cluster location (same disk if postgres can reach it)
    if args.pg_workdir:
        base = Path(args.pg_workdir)
        location_note = f"--pg-workdir {base}"
    else:
        base = run_dir
        location_note = "inside --workdir"
    cluster_root = base / f"postgres-{scale}"
    data_dir = cluster_root / "data"
    sock_dir = cluster_root / "sock"
    try:
        sock_dir.mkdir(parents=True, exist_ok=True)
        _chown_postgres(cluster_root)
        _chown_postgres(sock_dir)
    except OSError:
        pass
    if not _traversable_by_postgres(sock_dir):
        # e.g. home dir is 2770 root:nogroup on this VM: postgres cannot
        # traverse it. Fall back to the postgres-owned area and SAY SO:
        # it may be a different filesystem/disk than the other engines.
        fallback = Path("/var/lib/postgresql/vazi-perf") / (
            f"{run_dir.name}-{scale}")
        try:
            (fallback / "sock").mkdir(parents=True, exist_ok=True)
            _chown_postgres(fallback.parent)
            _chown_postgres(fallback)
            _chown_postgres(fallback / "sock")
        except OSError as e:
            return [status(
                eng, scale, "unavailable",
                f"not run, no numbers: postgres cannot traverse "
                f"{cluster_root} and fallback {fallback} failed: {e!r}. "
                f"Pass --pg-workdir on a postgres-traversable real disk.")]
        if not _traversable_by_postgres(fallback / "sock"):
            return [status(
                eng, scale, "unavailable",
                f"not run, no numbers: postgres cannot traverse "
                f"{cluster_root} nor fallback {fallback}")]
        cluster_root, data_dir, sock_dir = (
            fallback, fallback / "data", fallback / "sock")
        cleanup_paths.append(fallback)
        location_note = (
            f"FALLBACK {fallback} (postgres cannot traverse the "
            f"workdir path; filesystem here is {fs_type(fallback)} vs "
            f"workdir {fs_type(run_dir)} — disk/fsync characteristics "
            f"may differ from the other engines; use --pg-workdir on a "
            f"postgres-traversable path on the same disk for a strict "
            f"comparison)")
        log(f"postgres scale={scale}: {location_note}")
    else:
        cleanup_paths.append(cluster_root)

    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    log_file = cluster_root / "postgres.log"
    conn_args = ["-h", str(sock_dir), "-p", str(port), "-U", "postgres"]
    started = False

    def psql(sql, db="bench", timeout=3600):
        proc = subprocess.run(
            [bins["psql"], *conn_args, "-d", db, "-v", "ON_ERROR_STOP=1",
             "-At", "-F", "|", "-c", sql],
            capture_output=True, text=True, timeout=timeout)
        if proc.returncode != 0:
            raise RuntimeError(
                f"psql failed ({sql[:80]}...): {proc.stderr.strip()[-500:]}")
        return proc.stdout.strip()

    def pg_ctl(action, extra_opts=None, timeout=120):
        cmd = [bins["pg_ctl"], "-D", str(data_dir), "-l", str(log_file),
               "-w", "-t", "60"]
        if extra_opts:
            cmd += ["-o", extra_opts]
        cmd.append(action)
        proc = subprocess.run(_pg_as_postgres(cmd), capture_output=True,
                              text=True, timeout=timeout)
        if proc.returncode != 0:
            tail = ""
            try:
                tail = log_file.read_text(errors="replace")[-1000:]
            except OSError:
                pass
            raise RuntimeError(
                f"pg_ctl {action} exit={proc.returncode}: "
                f"{proc.stderr.strip()[-500:]} log tail: {tail}")
        return proc

    server_opts = (f"-k {sock_dir} -p {port} -c listen_addresses='' "
                   f"-c fsync=on -c synchronous_commit=on")

    script_dir = run_dir / f"pg-scripts-{scale}"
    script_dir.mkdir(parents=True, exist_ok=True)
    defines = ["-D", f"scale={scale}",
               "-D", f"quarter={max(1, scale // 4)}",
               "-D", f"half={max(1, scale // 2)}",
               "-D", f"span={max(1, scale - 1000)}"]

    def pgbench(workload, scripts, clients, txns_per_client):
        """scripts: list of (name, text, weight). Returns record."""
        cmd = [bins["pgbench"], *conn_args, "-n", "-c", str(clients),
               "-j", str(clients), "-t", str(txns_per_client),
               "-M", "prepared", "--random-seed=42", "--log",
               f"--log-prefix={script_dir / ('log-' + workload)}",
               *defines]
        for name, text, weight in scripts:
            p = script_dir / f"{name}.sql"
            p.write_text(text)
            cmd += ["-f", f"{p}@{weight}" if weight != 1 else str(p)]
        cmd.append("bench")
        for old in glob.glob(str(script_dir / f"log-{workload}.*")):
            os.unlink(old)
        t0 = time.perf_counter()
        proc = subprocess.run(cmd, capture_output=True, text=True,
                              timeout=3600)
        secs = time.perf_counter() - t0
        if proc.returncode != 0:
            raise RuntimeError(
                f"pgbench {workload} exit={proc.returncode}: "
                f"{(proc.stderr or proc.stdout).strip()[-800:]}")
        lat = []
        for log_path in glob.glob(str(script_dir / f"log-{workload}.*")):
            for line in Path(log_path).read_text().splitlines():
                fields = line.split()
                if len(fields) >= 3:
                    try:
                        lat.append(float(fields[2]))  # microseconds
                    except ValueError:
                        pass
        ops = clients * txns_per_client
        m = re.search(r"tps = ([\d.]+) \(without initial connection",
                      proc.stdout)
        note = (f"pgbench -c{clients} -t{txns_per_client} prepared "
                f"protocol, unix socket; wall time incl. client start; "
                f"pgbench-reported tps={m.group(1) if m else '?'}; "
                f"latencies from --log ({len(lat)} txns)")
        return record(eng, scale, workload, ops, secs, lat, note)

    point_sql = ("\\set id random(1, :scale)\n"
                 "SELECT id, grp, label, amount FROM items WHERE id = :id;\n")
    update_sql = ("\\set id random(1, :scale)\n"
                  "UPDATE items SET amount = amount + 1 WHERE id = :id;\n")

    try:
        proc = subprocess.run(
            _pg_as_postgres([bins["initdb"], "-D", str(data_dir),
                             "-U", "postgres", "-A", "trust",
                             "--locale=C", "-E", "UTF8",
                             "--no-instructions"]),
            capture_output=True, text=True, timeout=300)
        if proc.returncode != 0:
            raise RuntimeError(
                f"initdb exit={proc.returncode}: "
                f"{proc.stderr.strip()[-800:]}")
        pg_ctl("start", server_opts)
        started = True
        psql("CREATE DATABASE bench", db="postgres")
        settings = psql(
            "SELECT current_setting('fsync'), "
            "current_setting('synchronous_commit'), "
            "current_setting('shared_buffers'), "
            "current_setting('server_version')")
        log(f"postgres scale={scale} fsync/synchronous_commit/"
            f"shared_buffers/version = {settings}; {location_note}")

        psql(SCHEMA_ITEMS)
        psql(SCHEMA_GRPS)
        psql(GRPS_INSERT)

        # load via psql stdin, 1000-row INSERTs, autocommit each
        t0 = time.perf_counter()
        proc = subprocess.Popen(
            [bins["psql"], *conn_args, "-d", "bench",
             "-v", "ON_ERROR_STOP=1", "-q"],
            stdin=subprocess.PIPE, stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE, text=True)
        try:
            for base in range(1, scale + 1, 1000):
                proc.stdin.write(
                    "INSERT INTO items VALUES "
                    + row_values(base, min(base + 999, scale)) + ";\n")
            proc.stdin.close()
        except BrokenPipeError:
            pass
        stderr = proc.stderr.read()
        proc.wait()
        load_secs = time.perf_counter() - t0
        if proc.returncode != 0:
            raise RuntimeError(f"psql load failed: {stderr.strip()[-800:]}")
        records.append(record(
            eng, scale, "load_batch_insert", scale, load_secs,
            notes="1000 rows per INSERT via psql stdin, autocommit; "
                  "includes Python row generation + pipe; "
                  "fsync=on synchronous_commit=on"))

        out = psql("SELECT COUNT(*), SUM(amount) FROM items")
        checksum_count, checksum_sum = (int(x) for x in out.split("|"))

        t0 = time.perf_counter()
        psql("CREATE INDEX items_grp ON items (grp)")
        secs = time.perf_counter() - t0
        records.append(record(
            eng, scale, "index_build", 1, secs, [secs * 1e6],
            "CREATE INDEX items_grp ON items(grp) via psql "
            "(includes psql process start)"))
        psql("ANALYZE items")  # untimed; documented in report
        psql("ANALYZE grps")

        records.append(pgbench("point_read_pk",
                               [("point", point_sql, 1)],
                               1, point_ops(scale)))
        records.append(pgbench(
            "index_scan_grp_count",
            [("index_scan",
              "\\set grp random(0, 99)\n"
              "SELECT COUNT(*) FROM items WHERE grp = :grp;\n", 1)],
            1, 200))
        records.append(pgbench(
            "range_scan_1000",
            [("range",
              "\\set start random(0, :span)\n"
              "SELECT id, grp, label, amount FROM items "
              "WHERE id > :start AND id <= :start + 1000;\n", 1)],
            1, 30))
        reps = group_reps(scale)
        records.append(pgbench(
            "group_by",
            [("group",
              "SELECT grp, COUNT(*), SUM(amount) FROM items "
              "GROUP BY grp;\n", 1)], 1, reps))
        records.append(pgbench(
            "join_group_by",
            [("join",
              "SELECT g.name, COUNT(*), SUM(i.amount) FROM items i "
              "JOIN grps g ON g.grp = i.grp GROUP BY g.name;\n", 1)],
            1, reps))
        records.append(pgbench("concurrent_readers_4",
                               [("point", point_sql, 1)], 4, 2000))
        mixed = pgbench("mixed_90r_10w",
                        [("point", point_sql, 9),
                         ("update", update_sql, 1)], 1, 2000)
        mixed["notes"] += ("; weighted script choice 9:1 = expected "
                           "90/10, exact read/write counts not fixed")
        records.append(mixed)
        records.append(pgbench(
            "concurrent_writers_4",
            [("writer_quarter",
              "\\set id random(1, :quarter) + :client_id * :quarter\n"
              "UPDATE items SET amount = amount + 1 WHERE id = :id;\n", 1)],
            4, 250))

        # concurrent_mixed_2r2w: two pgbench processes at once, because
        # readers (2000 txns) and writers (250) differ per client.
        writer_half = script_dir / "writer_half.sql"
        writer_half.write_text(
            "\\set id random(1, :half) + :client_id * :half\n"
            "UPDATE items SET amount = amount + 1 WHERE id = :id;\n")
        point_path = script_dir / "point.sql"
        point_path.write_text(point_sql)

        def pgbench_cmd(script, clients, txns, prefix):
            return [bins["pgbench"], *conn_args, "-n", "-c", str(clients),
                    "-j", str(clients), "-t", str(txns), "-M", "prepared",
                    "--random-seed=42", "--log",
                    f"--log-prefix={script_dir / prefix}", *defines,
                    "-f", str(script), "bench"]

        for old in glob.glob(str(script_dir / "log-mixed2r2w-*")):
            os.unlink(old)
        t0 = time.perf_counter()
        procs = [
            subprocess.Popen(
                pgbench_cmd(point_path, 2, 2000, "log-mixed2r2w-r"),
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True),
            subprocess.Popen(
                pgbench_cmd(writer_half, 2, 250, "log-mixed2r2w-w"),
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True),
        ]
        outs = [p.communicate(timeout=3600) for p in procs]
        secs = time.perf_counter() - t0
        if any(p.returncode != 0 for p in procs):
            raise RuntimeError(
                "pgbench concurrent_mixed_2r2w failed: "
                + " | ".join((e or o).strip()[-400:]
                             for o, e in outs))
        lat = []
        for log_path in glob.glob(str(script_dir / "log-mixed2r2w-*")):
            for line in Path(log_path).read_text().splitlines():
                fields = line.split()
                if len(fields) >= 3:
                    try:
                        lat.append(float(fields[2]))
                    except ValueError:
                        pass
        records.append(record(
            eng, scale, "concurrent_mixed_2r2w", 4500, secs, lat,
            "two concurrent pgbench processes: 2 readers x 2000 + "
            "2 writers x 250 (disjoint halves); wall time of both"))

        records.append(pgbench("point_update_autocommit",
                               [("update", update_sql, 1)], 1, 500))

        # txn workloads: sequence supplies fresh ids above loaded range
        psql(f"CREATE SEQUENCE perf_txn_seq START WITH {scale + 1}")
        txn1_sql = (
            "BEGIN;\n"
            "INSERT INTO items SELECT v, v % 100, 'value-' || v, "
            "(v * 7) % 100000 FROM (SELECT nextval('perf_txn_seq') AS v) s;\n"
            "COMMIT;\n")
        rec = pgbench("txn_1row", [("txn1", txn1_sql, 1)], 1, 200)
        rec["notes"] += ("; BEGIN/INSERT(1 row via sequence)/COMMIT; "
                         "SQL shape differs from parameterised insert "
                         "in embedded engines")
        records.append(rec)
        txn10_sql = "BEGIN;\n" + "".join(
            "INSERT INTO items SELECT v, v % 100, 'value-' || v, "
            "(v * 7) % 100000 FROM (SELECT nextval('perf_txn_seq') AS v) s;\n"
            for _ in range(10)) + "COMMIT;\n"
        rec = pgbench("txn_10row", [("txn10", txn10_sql, 1)], 1, 100)
        rec["notes"] += "; BEGIN/10x INSERT(1 row via sequence)/COMMIT"
        records.append(rec)

        # meta: RSS of the whole postmaster process tree + disk
        rss = rss_peak = None
        try:
            postmaster_pid = int(
                (data_dir / "postmaster.pid").read_text().splitlines()[0])
            pids = [postmaster_pid]
            ppid_of = {}
            for proc_dir in glob.glob("/proc/[0-9]*"):
                try:
                    stat = Path(proc_dir, "stat").read_text()
                    pid = int(proc_dir.rsplit("/", 1)[1])
                    ppid_of[pid] = int(stat.rsplit(")", 1)[1].split()[1])
                except (OSError, ValueError, IndexError):
                    continue
            frontier = [postmaster_pid]
            while frontier:
                nxt = [p for p, pp in ppid_of.items() if pp in frontier
                       and p not in pids]
                pids.extend(nxt)
                frontier = nxt
            rss_vals = [proc_rss_kb(p) for p in pids]
            rss = sum(r for r, _ in rss_vals if r)
            rss_peak = sum(h for _, h in rss_vals if h)
        except (OSError, ValueError, IndexError):
            pass
        db_size = int(psql("SELECT pg_database_size('bench')"))
        disk = dir_bytes(data_dir)

        # recovery: clean restart + count (spec: pg_ctl restart)
        t0 = time.perf_counter()
        pg_ctl("restart", server_opts)
        recovered = int(psql("SELECT COUNT(*) FROM items"))
        secs = time.perf_counter() - t0
        records.append(record(
            eng, scale, "recovery_reopen", 1, secs, [secs * 1e6],
            f"pg_ctl restart (clean, fast shutdown) + psql COUNT(*); "
            f"recovered_count={recovered} (loaded {scale} + 1200 txn "
            f"rows); not crash recovery"))
        if recovered != scale + 1200:
            records.append(status(
                eng, scale, "error",
                f"recovered_count={recovered}, expected {scale + 1200}"))
        records.append(meta_record(
            eng, scale, rss, rss_peak, db_size, round(secs * 1000, 3),
            checksum_count, checksum_sum,
            notes=f"rss = sum of VmRSS over postmaster process tree "
                  f"before restart; rss_peak = sum of VmHWM (upper "
                  f"bound, peaks may not coincide); disk_bytes = "
                  f"pg_database_size('bench'); whole cluster dir "
                  f"(incl. system catalogs + WAL) = {disk} bytes; "
                  f"settings fsync/synchronous_commit/shared_buffers/"
                  f"version={settings}; ANALYZE run untimed after index "
                  f"build; cluster location: {location_note}"))
    except Exception as e:  # noqa: BLE001 - recorded, other engines continue
        records.append(status(eng, scale, "error", f"{e!r}"))
    finally:
        if started:
            try:
                pg_ctl("stop", timeout=60)
            except Exception as e:  # noqa: BLE001
                log(f"postgres stop failed: {e!r}")
    return records


# ------------------------------------------------------- checksum + report
def checksum_checks(records, scales):
    checks = []
    for scale in scales:
        exp_count, exp_sum = expected_checksum(scale)
        per_engine = {}
        for r in records:
            if r.get("scale") == scale and r.get("kind") == "meta":
                per_engine[r["engine"]] = {
                    "checksum_count": r.get("checksum_count"),
                    "checksum_sum": r.get("checksum_sum"),
                }
        values = {(v["checksum_count"], v["checksum_sum"])
                  for v in per_engine.values()}
        ok = bool(per_engine) and values == {(exp_count, exp_sum)}
        checks.append({
            "scale": scale, "expected_count": exp_count,
            "expected_sum": exp_sum, "per_engine": per_engine,
            "match": ok,
            "note": ("all engines with a meta record agree with each "
                     "other and with the analytic expected checksum"
                     if ok else
                     "ERROR: checksum mismatch — do not trust the "
                     "timings until this is explained"
                     if per_engine else
                     "no engine produced a checksum at this scale "
                     "(unavailable/aborted/skipped — see status "
                     "section); nothing to verify"),
        })
    return checks


def fmt_num(v, digits=0):
    if v is None:
        return "—"
    return f"{v:,.{digits}f}"


def render_md(env, records, checks, scales, engines):
    lines = []
    lines.append("# VAZI-DB performance suite (measured, this run only)\n")
    lines.append(f"- date_utc: {env['date_utc']}")
    lines.append(f"- host: {env['host']} ({env['hostname']})")
    lines.append(f"- cpu: {env['cpu']} | cores visible: "
                 f"{env['cores_visible']} | RAM: {env['mem_total']} "
                 f"(available at start: {env['mem_available_at_start']})")
    lines.append(f"- load_avg at start: {env['load_avg_at_start']} "
                 f"(shared VM — other work may be running)")
    lines.append(f"- python {env['python']} | sqlite "
                 f"{env['sqlite_version']} | postgres "
                 f"{env['postgres_version'] or 'NOT AVAILABLE'}")
    lines.append(f"- git rev: {env['git_rev']} "
                 f"(dirty files: {env['git_dirty_files']})")
    lines.append(f"- workdir: {env['workdir']} "
                 f"(filesystem: {env['workdir_fs']})")
    if env["workdir_is_tmp"]:
        lines.append("- **WARNING: workdir is under /tmp (tmpfs here); "
                     "fsync is nearly free there and write/txn numbers "
                     "are not disk-honest.**")
    lines.append(f"- vazi cli: {env['vazi_cli_bin']}")
    lines.append(f"- vazi server: {env['vazi_server_bin']}")
    lines.append(f"- vazi embedded: {env['vazi_embedded_bin']}")
    lines.append(f"- scales: {scales} | engines: {engines}")
    lines.append("")

    lines.append("## Checksum verification (after load, before mutations)\n")
    for c in checks:
        state = ("MATCH" if c["match"]
                 else "**ERROR — MISMATCH**" if c["per_engine"]
                 else "NO CHECKSUM")
        lines.append(f"### scale {c['scale']:,}: {state}")
        lines.append(f"expected count={c['expected_count']:,} "
                     f"sum(amount)={c['expected_sum']:,}")
        if c["per_engine"]:
            lines.append("\n| engine | checksum_count | checksum_sum |")
            lines.append("|---|---:|---:|")
            for eng, v in c["per_engine"].items():
                lines.append(f"| {eng} | {fmt_num(v['checksum_count'])} "
                             f"| {fmt_num(v['checksum_sum'])} |")
        else:
            lines.append("(no engine produced a checksum at this scale)")
        lines.append(f"\n{c['note']}\n")

    by_key = {}
    metas = {}
    statuses = []
    for r in records:
        if r.get("workload"):
            by_key[(r["scale"], r["workload"], r["engine"])] = r
        elif r.get("kind") == "meta":
            metas[(r["scale"], r["engine"])] = r
        elif r.get("kind") in ("unavailable", "aborted", "skipped",
                               "error") and r.get("notes"):
            # Raw aborted lines from the Rust suite have no notes; the
            # synthesised status record next to them explains them.
            statuses.append(r)

    for scale in scales:
        present = [e for e in engines
                   if any(k[0] == scale and k[2] == e for k in by_key)
                   or (scale, e) in metas]
        lines.append(f"## Scale {scale:,} rows\n")
        if present:
            header = "| workload | ops |"
            sep = "|---|---:|"
            for e in present:
                header += f" {e} ops/s | {e} p50/p95/p99 µs |"
                sep += "---:|---|"
            lines.append(header)
            lines.append(sep)
            for w in WORKLOADS:
                ops_vals = [by_key[(scale, w, e)]["ops"] for e in present
                            if (scale, w, e) in by_key]
                row = f"| {w} | {fmt_num(ops_vals[0]) if ops_vals else '—'} |"
                for e in present:
                    r = by_key.get((scale, w, e))
                    if r is None:
                        row += " — | — |"
                    else:
                        lat = "/".join(
                            fmt_num(r[k]) if r[k] is not None else "—"
                            for k in ("p50_us", "p95_us", "p99_us"))
                        row += f" {fmt_num(r['ops_per_s'])} | {lat} |"
                lines.append(row)
            lines.append("")
            lines.append("### Meta (RSS / disk / recovery / checksum)\n")
            lines.append("| engine | rss_kb | rss_peak_kb | disk_bytes "
                         "| recovery_ms | checksum_count | checksum_sum |")
            lines.append("|---|---:|---:|---:|---:|---:|---:|")
            for e in present:
                m = metas.get((scale, e))
                if m is None:
                    lines.append(f"| {e} | — | — | — | — | — | — |")
                else:
                    lines.append(
                        f"| {e} | {fmt_num(m.get('rss_kb'))} "
                        f"| {fmt_num(m.get('rss_peak_kb'))} "
                        f"| {fmt_num(m.get('disk_bytes'))} "
                        f"| {fmt_num(m.get('recovery_ms'), 1)} "
                        f"| {fmt_num(m.get('checksum_count'))} "
                        f"| {fmt_num(m.get('checksum_sum'))} |")
            lines.append("")
            for e in present:
                m = metas.get((scale, e))
                if m and m.get("notes"):
                    lines.append(f"- {e} meta notes: {m['notes']}")
            lines.append("")
        else:
            lines.append("(no engine produced numbers at this scale)\n")

    if statuses:
        lines.append("## Unavailable / aborted / skipped / errors\n")
        for s in statuses:
            lines.append(f"- **{s['engine']}** scale={s.get('scale')} "
                         f"[{s['kind']}]: {s.get('notes', '')}")
        lines.append("")

    lines.append("## Methodology, limits, honest labels\n")
    lines.append(
        "- **Embedded vs server.** sqlite and vazi-embedded run "
        "in-process. vazi-server (loopback TCP + Python SDK) and "
        "postgres (unix socket + pgbench/psql) are client-server: "
        "per-operation numbers include transport/client overhead and "
        "must not be compared against embedded numbers as if they were "
        "the same category. The fair pairs are embedded-vs-embedded "
        "and server-vs-server.")
    lines.append(
        "- **Durability.** sqlite: WAL + synchronous=FULL (fsync per "
        "commit). postgres: fsync=on + synchronous_commit=on (defaults, "
        "verified via SHOW and recorded in its meta notes). vazi: WAL "
        "fsync per commit. vazi-server bench-only settings: rate limit "
        "raised (default 600/min would throttle the bench) and PBKDF2 "
        "lowered for setup auth only; neither changes per-query work.")
    lines.append(
        "- **Shared VM.** Load average at start is printed above; "
        "other agents/processes may run concurrently. Treat numbers "
        "as order-of-magnitude until rerun on a quiet dedicated "
        "machine. Single run per workload (no repeats/median) — see "
        "benchmarks/compare_sqlite.py for the repeated AB/BA variant.")
    lines.append(
        "- **Counts.** point_read_pk 5000 (2000 at >=5M rows), "
        "index_scan 200, range 30x1000 rows, group/join 20 reps "
        "(<=200k rows) / 10 (<=2M) / 3 above, mixed 2000, readers "
        "4x2000, writers 4x250, mixed-concurrent 2x2000+2x250, "
        "point update 500, txn_1row 200, txn_10row 100 — identical "
        "to the Rust embedded suite. Deterministic LCG id sequences "
        "are shared by sqlite/vazi; pgbench uses its own seeded RNG "
        "and its mixed workload is an expected (not exact) 90/10.")
    lines.append(
        "- **Client overhead.** sqlite numbers include Python "
        "interpreter call overhead and the GIL in concurrent "
        "workloads; postgres load includes Python row generation + "
        "psql pipe; postgres index_build/recovery include psql/pg_ctl "
        "process start. ANALYZE is run untimed after the postgres "
        "index build (planner statistics; otherwise autoanalyze "
        "timing would be nondeterministic).")
    lines.append(
        "- **RSS definitions differ.** vazi-embedded: VmRSS after "
        "load / VmHWM peak of its own process. sqlite: Python process "
        "VmRSS after load / ru_maxrss peak of the whole suite process "
        "(cumulative). postgres: summed VmRSS/VmHWM of the postmaster "
        "process tree. vazi-server: server process at end of run. "
        "Compare with care.")
    lines.append(
        "- **Recovery is a clean close/restart + COUNT(*)**, not "
        "crash/power-loss recovery, for every engine.")
    lines.append(
        "- **Disk** is measured on the workdir filesystem above "
        "(postgres may fall back to /var/lib/postgresql when the "
        "postgres user cannot traverse the workdir — see its meta "
        "notes; that can be a different filesystem). /tmp is tmpfs "
        "on this VM and is never the default.")
    lines.append(
        "- Engines that were unavailable/aborted/skipped have **no "
        "numbers** in these tables; absence is reported, never "
        "estimated from other runs or other machines.")
    lines.append("")
    return "\n".join(lines)


# --------------------------------------------------------------------- main
def parse_csv_ints(text):
    return [int(x) for x in text.split(",") if x.strip()]


def main():
    ap = argparse.ArgumentParser(
        description="VAZI-DB Phase 4 performance suite "
                    "(sqlite / vazi-embedded / vazi-server / postgres)")
    ap.add_argument("--scales", default="100000,1000000",
                    help="comma-separated row counts")
    ap.add_argument("--engines",
                    default="sqlite,vazi-embedded,vazi-server,postgres",
                    help=f"comma-separated subset of {ENGINES}")
    ap.add_argument("--workdir", default=None,
                    help="data directory root on a real disk "
                         "(default benchmarks/.perf-work)")
    ap.add_argument("--json", default=None, help="write full JSON here")
    ap.add_argument("--md", default=None, help="write Markdown report here")
    ap.add_argument("--vazi-embedded-bin", default=None,
                    help="path to the Rust perf_suite example binary")
    ap.add_argument("--rss-limit-kb", type=int, default=0,
                    help="RSS guard for vazi-embedded "
                         "(VAZI_PERF_RSS_LIMIT_KB; 0 = no limit)")
    ap.add_argument("--server-scale", type=int, default=None,
                    help="scale for vazi-server subset "
                         "(default: smallest scale)")
    ap.add_argument("--skip-build", action="store_true",
                    help="do not cargo-build the vazi-embedded example "
                         "if its binary is missing")
    ap.add_argument("--pg-workdir", default=None,
                    help="parent dir for the PostgreSQL cluster; must "
                         "be traversable by the postgres user when "
                         "running as root (default: inside --workdir, "
                         "with documented fallback)")
    ap.add_argument("--keep", action="store_true",
                    help="keep data directories after the run")
    args = ap.parse_args()

    scales = parse_csv_ints(args.scales)
    engines = [e.strip() for e in args.engines.split(",") if e.strip()]
    unknown = [e for e in engines if e not in ENGINES]
    if unknown or not scales or any(s < 1 for s in scales):
        ap.error(f"bad --engines {unknown} or --scales {scales}")
    if args.server_scale is None:
        args.server_scale = min(scales)

    workdir = Path(args.workdir) if args.workdir else (
        ROOT / "benchmarks" / ".perf-work")
    workdir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
    run_dir = workdir / f"run-{stamp}-{os.getpid()}"
    run_dir.mkdir(parents=True)
    if str(workdir.resolve()).startswith("/tmp/"):
        log("WARNING: workdir under /tmp (tmpfs); fsync numbers "
            "will not be disk-honest")

    embedded_bin = resolve_embedded_bin(args)
    build_error = None
    if "vazi-embedded" in engines:
        build_error = maybe_build_embedded(args, embedded_bin)
    env = env_metadata(workdir, args, embedded_bin)
    log(f"scales={scales} engines={engines} workdir={workdir} "
        f"server_scale={args.server_scale}")

    records = []
    cleanup_paths = [run_dir]
    try:
        for scale in scales:
            for eng in engines:
                log(f"=== {eng} scale={scale} ===")
                try:
                    if eng == "sqlite":
                        records += run_sqlite(scale, run_dir)
                    elif eng == "vazi-embedded":
                        records += run_vazi_embedded(
                            scale, run_dir, args, embedded_bin, build_error)
                    elif eng == "vazi-server":
                        records += run_vazi_server(scale, run_dir, args)
                    elif eng == "postgres":
                        records += run_postgres(
                            scale, run_dir, args, cleanup_paths)
                except Exception as e:  # noqa: BLE001
                    records.append(status(eng, scale, "error", repr(e)))
    finally:
        if not args.keep:
            allowed = [workdir, Path("/var/lib/postgresql/vazi-perf")]
            if args.pg_workdir:
                allowed.append(Path(args.pg_workdir))
            for p in cleanup_paths:
                safe_rmtree(p, allowed)

    checks = checksum_checks(records, scales)
    report = {
        "environment": env,
        "scales": scales,
        "engines": engines,
        "records": records,
        "checksum_checks": checks,
    }
    json_path = Path(args.json) if args.json else workdir / "perf.json"
    md_path = Path(args.md) if args.md else workdir / "perf.md"
    json_path.parent.mkdir(parents=True, exist_ok=True)
    md_path.parent.mkdir(parents=True, exist_ok=True)
    json_path.write_text(json.dumps(report, indent=2, default=str))
    md_path.write_text(render_md(env, records, checks, scales, engines))
    log(f"wrote {json_path} and {md_path}")

    for c in checks:
        if c["match"]:
            state = "MATCH"
        elif c["per_engine"]:
            state = "ERROR MISMATCH"
        else:
            state = "no checksum (no engine completed load at this scale)"
        log(f"checksum scale={c['scale']}: {state} "
            f"engines={list(c['per_engine'])}")
    if any(not c["match"] and c["per_engine"] for c in checks):
        return 2
    if any(r.get("kind") == "error" for r in records):
        return 1
    if any(not c["match"] for c in checks):
        # No engine produced a checksum at some scale (all unavailable):
        # reported in the report; not a mismatch, but not success either
        # if literally nothing ran.
        if not any(r.get("workload") for r in records) and not any(
                r.get("kind") == "aborted" for r in records):
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
