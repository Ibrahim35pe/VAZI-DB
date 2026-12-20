#!/usr/bin/env python3
"""Soak / stress test for Vazi DB (server + Python SDK, loopback).

Phase 1 — concurrent load for a bounded duration:
  - W writer threads, each with its own connection, inserting rows with
    disjoint id ranges in small autocommit batches and updating its own
    rows; R reader threads doing point reads and COUNT(*) aggregates.
  - Every acknowledged insert is recorded client-side. At the end the
    table must contain exactly base_rows + acknowledged inserts, and
    SUM(id) must match the acknowledged set exactly (no lost acked
    writes, no phantom rows, no duplicates).
  - Errors, per-operation latencies (p50/p95/p99) and throughput are
    reported. Any error or invariant violation exits nonzero.

Phase 2 — crash/restart durability:
  - A writer inserts single-row transactions, recording each ack.
  - The server is SIGKILLed mid-stream (no clean shutdown), restarted
    on the same data dir, and every acknowledged row must be present;
    at most the one in-flight (unacknowledged) row may also appear.
  - Restart-to-first-successful-query time is measured.

Phase 3 — repeated SIGKILL/restart cycles: each cycle writes an
acknowledged batch, SIGKILLs the server, restarts it, and verifies
the exact row count and SUM(id) invariant still hold.

During Phase 1 the server RSS and database-directory size are sampled
periodically and reported (growth/leak signal, not a proof).

This is a bounded soak (default 120 s), not a multi-hour production
soak; raise --duration for a longer run, or pass a small --duration
for a CI-friendly run. Python threads + GIL cap client-side
parallelism, so throughput is a floor, not a ceiling. Data dir is on
the workspace disk (btrfs), not tmpfs.

  python3 benchmarks/soak.py                  # 120 s, 4 writers, 4 readers
  python3 benchmarks/soak.py --duration 20    # CI-friendly short run
  python3 benchmarks/soak.py --duration 300 --writers 8 --readers 8
"""
import argparse
import datetime
import os
import platform
import random
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "sdk" / "python"))
from vazi import ConnectOptions, VaziClient  # noqa: E402


def free_port():
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def pct(sorted_vals, p):
    if not sorted_vals:
        return float("nan")
    idx = max(0, min(len(sorted_vals) - 1,
                     int(len(sorted_vals) * p + 0.999999) - 1))
    return sorted_vals[idx]


class Server:
    def __init__(self, db_dir, port):
        self.db_dir = Path(db_dir)
        self.port = port
        self.env = {**os.environ, "VAZI_PBKDF2_ITERATIONS": "1000",
                    "VAZI_RATE_LIMIT_PER_MINUTE": "1000000"}
        self.proc = None

    def setup(self):
        cli = os.environ.get("VAZI_CLI_BIN", str(ROOT / "target/release/vazi"))
        subprocess.run([cli, "sql", str(self.db_dir),
                        "CREATE TABLE soak (id BIGINT PRIMARY KEY, "
                        "writer BIGINT, amount BIGINT)"],
                       check=True, env=self.env, capture_output=True)
        subprocess.run([cli, "user", "create", str(self.db_dir),
                        "admin", "admin"], check=True, capture_output=True,
                       env={**self.env, "VAZI_USER_PASSWORD": "soak-password"})

    def start(self):
        server = os.environ.get(
            "VAZI_SERVER_BIN", str(ROOT / "target/release/vazi-server"))
        self.proc = subprocess.Popen(
            [server, "--data-dir", str(self.db_dir), "--port", str(self.port),
             "--http-port", "off"], env=self.env,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        t0 = time.perf_counter()
        deadline = time.time() + 60
        while True:
            try:
                client = self.connect()
                client.query("SELECT COUNT(*) FROM soak")
                return client, time.perf_counter() - t0
            except Exception:
                if time.time() > deadline:
                    raise
                time.sleep(0.05)

    def connect(self):
        return VaziClient.connect(ConnectOptions(
            port=self.port, username="admin", password="soak-password"))

    def kill9(self):
        self.proc.send_signal(signal.SIGKILL)
        self.proc.wait(timeout=10)

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            self.proc.wait(timeout=10)


def phase_concurrent(server, args):
    base_client, _ = server.start()
    # Base dataset, ids 1..base_rows.
    for base in range(1, args.base_rows + 1, 1000):
        values = ", ".join(f"({i}, -1, {i})"
                           for i in range(base, min(base + 999, args.base_rows) + 1))
        base_client.query(f"INSERT INTO soak VALUES {values}")
    base_client.close()

    stop_at = time.time() + args.duration
    acked_ids = []          # every insert the server acknowledged
    acked_lock = threading.Lock()
    errors = []
    lat = {"insert_batch": [], "update": [], "point_read": [], "count": []}
    lat_lock = threading.Lock()

    def record(kind, seconds):
        with lat_lock:
            lat[kind].append(seconds * 1000.0)

    def writer(w):
        # Disjoint id space per writer: base + w*10_000_000 + seq.
        seq = 0
        try:
            client = server.connect()
            while time.time() < stop_at:
                batch = [args.base_rows + w * 10_000_000 + seq + k + 1
                         for k in range(args.batch)]
                values = ", ".join(f"({i}, {w}, {i % 1000})" for i in batch)
                t0 = time.perf_counter()
                client.query(f"INSERT INTO soak VALUES {values}")
                record("insert_batch", time.perf_counter() - t0)
                with acked_lock:
                    acked_ids.extend(batch)
                seq += args.batch
                # Update one of this writer's own acked rows.
                target = batch[0]
                t0 = time.perf_counter()
                client.query(
                    "UPDATE soak SET amount = amount + 1 WHERE id = ?",
                    [target])
                record("update", time.perf_counter() - t0)
            client.close()
        except Exception as exc:  # noqa: BLE001 - reported, not hidden
            errors.append(f"writer {w}: {type(exc).__name__}: {exc}")

    def reader(r):
        rng = random.Random(1000 + r)
        try:
            client = server.connect()
            n = 0
            while time.time() < stop_at:
                n += 1
                if n % 20 == 0:
                    t0 = time.perf_counter()
                    client.query("SELECT COUNT(*) FROM soak")
                    record("count", time.perf_counter() - t0)
                else:
                    t0 = time.perf_counter()
                    client.query(
                        "SELECT amount FROM soak WHERE id = ?",
                        [rng.randint(1, args.base_rows)])
                    record("point_read", time.perf_counter() - t0)
            client.close()
        except Exception as exc:  # noqa: BLE001
            errors.append(f"reader {r}: {type(exc).__name__}: {exc}")

    samples = []  # (elapsed_s, server_rss_bytes, db_dir_bytes)
    sampler_stop = threading.Event()

    def sampler():
        t_start = time.time()
        while not sampler_stop.wait(args.sample_interval):
            rss = server_rss_bytes(server.proc.pid) if server.proc else None
            samples.append((time.time() - t_start, rss,
                            dir_bytes(server.db_dir)))

    threads = ([threading.Thread(target=writer, args=(w,))
                for w in range(args.writers)]
               + [threading.Thread(target=reader, args=(r,))
                  for r in range(args.readers)]
               + [threading.Thread(target=sampler)])
    t0 = time.perf_counter()
    for t in threads:
        t.start()
    for t in threads[:-1]:
        t.join()
    sampler_stop.set()
    threads[-1].join(timeout=args.sample_interval + 5)
    elapsed = time.perf_counter() - t0

    verify = server.connect()
    count = verify.query("SELECT COUNT(*) FROM soak").rows[0][0]
    id_sum = verify.query("SELECT SUM(id) FROM soak").rows[0][0]
    verify.close()
    expected_count = args.base_rows + len(acked_ids)
    expected_sum = (args.base_rows * (args.base_rows + 1) // 2
                    + sum(acked_ids))
    ok = (not errors and count == expected_count and id_sum == expected_sum)

    print(f"## Phase 1: concurrent soak ({elapsed:.1f} s, "
          f"{args.writers} writers x batch {args.batch}, "
          f"{args.readers} readers, base {args.base_rows} rows)\n")
    print("| operation | ops | ops/s | p50 ms | p95 ms | p99 ms |")
    print("|---|---:|---:|---:|---:|---:|")
    for kind, vals in lat.items():
        if not vals:
            continue
        s = sorted(vals)
        ops = len(vals) * (args.batch if kind == "insert_batch" else 1)
        label = kind + (f" ({args.batch} rows)" if kind == "insert_batch" else "")
        print(f"| {label} | {len(vals)} | {ops / elapsed:,.0f} | "
              f"{pct(s, 0.50):.2f} | {pct(s, 0.95):.2f} | {pct(s, 0.99):.2f} |")
    print(f"\n- acknowledged inserts: {len(acked_ids)}")
    print(f"- final COUNT(*): {count} (expected {expected_count})")
    print(f"- final SUM(id): {id_sum} (expected {expected_sum})")
    print(f"- errors: {errors if errors else 'none'}")
    print(f"- invariant check: {'PASS' if ok else 'FAIL'}")
    if samples:
        rss_vals = [r for _, r, _ in samples if r]
        dir_vals = [d for _, _, d in samples]
        if rss_vals:
            print(f"- server RSS sampled {len(samples)}x: first "
                  f"{rss_vals[0] / 1e6:.1f} MB, max {max(rss_vals) / 1e6:.1f} MB, "
                  f"last {rss_vals[-1] / 1e6:.1f} MB")
        print(f"- db dir size sampled: first {dir_vals[0] / 1e6:.1f} MB, "
              f"max {max(dir_vals) / 1e6:.1f} MB, last {dir_vals[-1] / 1e6:.1f} MB")
    return ok


def phase_crash_restart(server, args):
    client, _ = server.start() if server.proc.poll() is not None else (server.connect(), 0)
    start_id = 900_000_000
    acked = []
    # Write acked single-row txns for a few seconds, then SIGKILL
    # while a write may be in flight.
    deadline = time.time() + args.crash_after
    seq = 0
    while time.time() < deadline:
        row_id = start_id + seq
        client.query(f"INSERT INTO soak VALUES ({row_id}, 99, 1)")
        acked.append(row_id)
        seq += 1
    inflight_id = start_id + seq
    server.kill9()
    try:
        client.close()
    except Exception:
        pass

    client, restart_s = server.start()
    present = client.query(
        f"SELECT COUNT(*) FROM soak WHERE id >= {start_id}").rows[0][0]
    acked_present = client.query(
        f"SELECT COUNT(*) FROM soak WHERE id >= {start_id} "
        f"AND id < {inflight_id}").rows[0][0]
    # Database must accept new writes after recovery.
    client.query(f"INSERT INTO soak VALUES ({inflight_id + 1000}, 99, 1)")
    client.close()
    # Every acked row present; at most the in-flight row extra.
    ok = acked_present == len(acked) and present in (len(acked), len(acked) + 1)
    print(f"\n## Phase 2: SIGKILL + restart durability\n")
    print(f"- acknowledged single-row inserts before SIGKILL: {len(acked)}")
    print(f"- acknowledged rows present after restart: {acked_present}")
    print(f"- total rows in crash range after restart: {present} "
          f"(acked or acked+1 in-flight)")
    print(f"- restart to first successful query: {restart_s * 1000:.0f} ms")
    print(f"- write after recovery: ok")
    print(f"- durability check: {'PASS' if ok else 'FAIL'}")
    return ok



def server_rss_bytes(pid):
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) * 1024
    except Exception:
        pass
    return None


def dir_bytes(path):
    total = 0
    for entry in Path(path).rglob("*"):
        try:
            if entry.is_file():
                total += entry.stat().st_size
        except OSError:
            pass
    return total


def phase_restart_cycles(server, args):
    """Phase 3: repeated SIGKILL/restart with exact invariant checks."""
    print(f"\n## Phase 3: SIGKILL/restart cycles ({args.restart_cycles})\n")
    ok = True
    client, _ = server.start() if server.proc.poll() is not None else (server.connect(), 0)
    count = client.query("SELECT COUNT(*) FROM soak").rows[0][0]
    id_sum = client.query("SELECT SUM(id) FROM soak").rows[0][0]
    client.close()
    for cycle in range(args.restart_cycles):
        client = server.connect()
        base = 950_000_000 + cycle * 100_000
        batch = list(range(base, base + 100))
        values = ", ".join(f"({i}, 77, 1)" for i in batch)
        client.query(f"INSERT INTO soak VALUES {values}")
        count += len(batch)
        id_sum += sum(batch)
        try:
            client.close()
        except Exception:
            pass
        server.kill9()
        client, restart_s = server.start()
        got_count = client.query("SELECT COUNT(*) FROM soak").rows[0][0]
        got_sum = client.query("SELECT SUM(id) FROM soak").rows[0][0]
        client.close()
        cycle_ok = got_count == count and got_sum == id_sum
        ok = ok and cycle_ok
        print(f"- cycle {cycle + 1}/{args.restart_cycles}: acked batch of "
              f"{len(batch)}, SIGKILL, restart {restart_s * 1000:.0f} ms, "
              f"COUNT(*)={got_count} (expected {count}), "
              f"SUM(id) match={got_sum == id_sum}: "
              f"{'PASS' if cycle_ok else 'FAIL'}")
    print(f"- restart-cycle invariant check: {'PASS' if ok else 'FAIL'}")
    return ok


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--duration", type=float, default=120.0)
    ap.add_argument("--writers", type=int, default=4)
    ap.add_argument("--readers", type=int, default=4)
    ap.add_argument("--batch", type=int, default=10)
    ap.add_argument("--base-rows", type=int, default=5000)
    ap.add_argument("--crash-after", type=float, default=5.0)
    ap.add_argument("--restart-cycles", type=int, default=3)
    ap.add_argument("--sample-interval", type=float, default=5.0)
    ap.add_argument("--workdir", default=str(ROOT / "target" / "soak"))
    ap.add_argument("--keep", action="store_true")
    args = ap.parse_args()

    workdir = Path(args.workdir)
    if workdir.exists():
        shutil.rmtree(workdir)
    workdir.mkdir(parents=True)
    server = Server(workdir / "db", free_port())

    print("# Vazi DB soak / stress (measured)\n")
    print("Environment label: **shared build VM**, release server on "
          "loopback, Python SDK clients (GIL-capped), data on workspace "
          "disk (not tmpfs).")
    print(f"- date_utc: {datetime.datetime.now(datetime.timezone.utc).isoformat()}")
    print(f"- host: {platform.platform()}, cores visible: {os.cpu_count()}, "
          f"load_avg: {tuple(round(x, 2) for x in os.getloadavg())}")
    print(f"- reproduce: `python3 benchmarks/soak.py --duration {args.duration:g} "
          f"--writers {args.writers} --readers {args.readers}`\n")
    ok = True
    try:
        server.setup()
        ok = phase_concurrent(server, args) and ok
        ok = phase_crash_restart(server, args) and ok
        ok = phase_restart_cycles(server, args) and ok
    finally:
        server.stop()
        if not args.keep:
            shutil.rmtree(workdir, ignore_errors=True)
    print(f"\nOverall: {'PASS' if ok else 'FAIL'}")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
