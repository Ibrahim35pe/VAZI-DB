"""Phase C SDK/API throughput bench (measured, environment-labelled).

Spawns the release vazi-server on loopback and measures:
  - REST /v1/query point-read throughput (sequential + 4 threads)
  - Python SDK (VZP) point-read throughput, single conn vs Pool(4)
  - Python SDK autocommit point-write throughput (fsync per write)
  - WebSocket change-feed delivery latency (write -> event)

Single run on a shared VM: order-of-magnitude only, no competitive
claim. fsync on this VM is cheap; write numbers will be far lower on
disks with real fsync latency.

  python3 benchmarks/sdk_bench.py
"""
import os
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "sdk" / "python"))
from vazi import (  # noqa: E402
    ChangeFeedClient, ConnectOptions, VaziClient, Pool, RestClient)

ROWS = 10_000
READS = 2_000
WRITES = 500


def free_port():
    import socket
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def bench(name, fn, n):
    start = time.perf_counter()
    fn()
    elapsed = time.perf_counter() - start
    print(f"| {name} | {n / elapsed:,.0f} ops/s ({elapsed:.2f}s, n={n}) |")
    return n / elapsed


def main():
    server_bin = os.environ.get(
        "VAZI_SERVER_BIN", str(ROOT / "target/release/vazi-server"))
    cli_bin = os.environ.get("VAZI_CLI_BIN", str(ROOT / "target/release/vazi"))
    tmp = tempfile.mkdtemp(prefix="vazi-sdk-bench-")
    db = os.path.join(tmp, "db")
    env = {**os.environ, "VAZI_PBKDF2_ITERATIONS": "1000",
           # Bench only: default limit is 600/min per identity.
           "VAZI_RATE_LIMIT_PER_MINUTE": "1000000"}
    subprocess.run([cli_bin, "sql", db,
                    "CREATE TABLE bench_items (id BIGINT PRIMARY KEY, "
                    "label TEXT, pts BIGINT)"], check=True, env=env,
                   capture_output=True)
    subprocess.run([cli_bin, "user", "create", db, "admin", "admin"],
                   check=True, env={**env, "VAZI_USER_PASSWORD": "bench-pw"},
                   capture_output=True)
    token = subprocess.run(
        [cli_bin, "token", "create", db, "bench", "admin"],
        check=True, env=env, capture_output=True, text=True,
    ).stdout.strip().splitlines()[-1]
    port, http_port = free_port(), free_port()
    proc = subprocess.Popen(
        [server_bin, "--data-dir", db, "--port", str(port),
         "--http-port", str(http_port)],
        env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        rest = RestClient(port=http_port, token=token)
        for _ in range(100):
            try:
                rest.health()
                break
            except Exception:
                time.sleep(0.1)
        options = ConnectOptions(port=port, username="admin",
                                 password="bench-pw")
        client = VaziClient.connect(options)
        # Bulk load in 1000-row transactions.
        for base in range(0, ROWS, 1000):
            values = ", ".join(
                f"({i}, 'item-{i}', {i % 100})"
                for i in range(base, base + 1000))
            client.query(f"INSERT INTO bench_items VALUES {values}")
        print(f"loaded {ROWS} rows")

        def rest_reads():
            for i in range(READS):
                rest.query("SELECT label, pts FROM bench_items WHERE id = ?",
                           [i % ROWS])

        bench("REST point read (sequential)", rest_reads, READS)

        def rest_reads_threaded():
            def worker(offset):
                local = RestClient(port=http_port, token=token)
                for i in range(READS // 4):
                    local.query(
                        "SELECT label, pts FROM bench_items WHERE id = ?",
                        [(offset + i) % ROWS])
            threads = [threading.Thread(target=worker, args=(t * 977,))
                       for t in range(4)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()

        bench("REST point read (4 threads)", rest_reads_threaded, READS)

        def evp_reads():
            for i in range(READS):
                client.query(
                    "SELECT label, pts FROM bench_items WHERE id = ?",
                    [i % ROWS])

        bench("Python SDK VZP point read (1 conn)", evp_reads, READS)

        pool = Pool(options, max_size=4)

        def pool_reads():
            def worker(offset):
                for i in range(READS // 4):
                    with pool.acquire() as conn:
                        conn.query(
                            "SELECT label, pts FROM bench_items WHERE id = ?",
                            [(offset + i) % ROWS])
            threads = [threading.Thread(target=worker, args=(t * 977,))
                       for t in range(4)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()

        bench("Python SDK VZP point read (Pool 4)", pool_reads, READS)
        pool.close()

        def evp_writes():
            for i in range(WRITES):
                client.query(
                    "UPDATE bench_items SET pts = ? WHERE id = ?",
                    [i, i % ROWS])

        bench("Python SDK VZP point write (autocommit+fsync)",
              evp_writes, WRITES)

        # WS change-feed latency: subscribe, write, time to event.
        feed = ChangeFeedClient.connect("127.0.0.1", http_port, token)
        feed.subscribe_changes(table="bench_items")
        latencies = []
        for i in range(20):
            start = time.perf_counter()
            client.query("UPDATE bench_items SET pts = ? WHERE id = ?",
                         [1000 + i, i])
            event = feed.next_event(timeout=5)
            assert event is not None
            latencies.append((time.perf_counter() - start) * 1000)
        feed.close()
        print(f"| WS change-feed latency p50 | "
              f"{statistics.median(latencies):.1f} ms (n=20) |")
        client.close()
    finally:
        proc.terminate()
        proc.wait(timeout=10)


if __name__ == "__main__":
    main()
