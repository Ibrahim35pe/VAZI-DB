#!/usr/bin/env python3
"""Fault-injection expansion for Vazi DB (no engine changes).

Complements crates/vazi-cli/tests/phase_c_fault.rs (which covers one
crash at each named fault point, torn WAL tail, mid-backfill and
mid-activation crashes) with sweeps that test file does not do:

  1. Fault-point x VAZI_FAULT_AFTER sweep: abort at the 1st/2nd/3rd hit
     of before_wal_fsync / after_wal_fsync / checkpoint_after_flush
     during a multi-row batch insert (or checkpoint), then verify the
     atomicity contract on reopen: the batch is fully present or fully
     absent, earlier commits are intact, and new writes are accepted.
     For before_wal_fsync the WAL is also truncated back to its
     pre-crash size to simulate power loss of un-fsynced frames
     (the batch must then be absent).
  2. WAL corruption variants: garbage appended (several patterns),
     WAL truncated mid-tail at several offsets, and single-byte flips
     at several offsets in the last WAL frame. Contract: the database
     opens, all commits before the damaged tail are intact, the
     damaged tail transaction is absent-or-whole (never partial), and
     new writes are accepted. A variant that violates this is reported
     as FAIL with details — that is a finding, not a script error.
  3. Repeated SIGKILL loop against the server: acked batch inserts,
     kill -9 at a random moment, restart, verify every acked batch is
     whole and no batch is ever partial.

Each case runs against a fresh database directory on the workspace
disk. Exit code is nonzero if any case fails its contract.

  python3 benchmarks/fault_injection.py
  python3 benchmarks/fault_injection.py --kill-rounds 10
"""
import argparse
import datetime
import os
import platform
import random
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "sdk" / "python"))
CLI = os.environ.get("VAZI_CLI_BIN", str(ROOT / "target/release/vazi"))
SERVER = os.environ.get("VAZI_SERVER_BIN",
                        str(ROOT / "target/release/vazi-server"))
ENV = {**os.environ, "VAZI_PBKDF2_ITERATIONS": "1000",
       "VAZI_RATE_LIMIT_PER_MINUTE": "1000000"}

RESULTS = []


def record(case, ok, detail):
    RESULTS.append((case, ok, detail))
    print(f"| {case} | {'PASS' if ok else 'FAIL'} | {detail} |")


def run_cli(args, fault=None, fault_after=None):
    env = dict(ENV)
    if fault:
        env["VAZI_FAULT_POINT"] = fault
    if fault_after:
        env["VAZI_FAULT_AFTER"] = str(fault_after)
    proc = subprocess.run([CLI] + args, env=env, capture_output=True,
                          text=True, timeout=120)
    return proc.returncode == 0, proc.stdout + proc.stderr


def sql(db, statement, **kw):
    return run_cli(["sql", str(db), statement], **kw)


def sql_ok(db, statement):
    ok, out = sql(db, statement)
    if not ok:
        raise RuntimeError(f"sql failed: {statement}\n{out}")
    return out


def scalar(db, statement):
    out = sql_ok(db, statement)
    return int(out.splitlines()[1].strip())


def fresh_db(workdir, name, base_rows=3):
    db = Path(workdir) / name / "db"
    values = ", ".join(f"({i}, 1)" for i in range(1, base_rows + 1))
    sql_ok(db, "CREATE TABLE batch (id BIGINT PRIMARY KEY, grp BIGINT); "
               f"INSERT INTO batch VALUES {values}")
    return db


def check_atomic(db, base_rows, batch_rows, expect):
    """expect: 'absent', 'present', or 'either'. Returns (ok, detail)."""
    try:
        total = scalar(db, "SELECT COUNT(*) FROM batch")
        in_batch = scalar(db, "SELECT COUNT(*) FROM batch WHERE grp = 2")
        # New writes must be accepted after recovery.
        sql_ok(db, "INSERT INTO batch VALUES (900001, 3)")
        total_after = scalar(db, "SELECT COUNT(*) FROM batch")
    except Exception as exc:  # noqa: BLE001
        return False, f"reopen/write failed: {exc}"
    if in_batch not in (0, batch_rows):
        return False, f"PARTIAL batch: {in_batch}/{batch_rows} rows present"
    if expect == "absent" and in_batch != 0:
        return False, f"batch present but expected absent (total={total})"
    if expect == "present" and in_batch != batch_rows:
        return False, f"batch absent but expected present (total={total})"
    if total != base_rows + in_batch:
        return False, f"earlier commits damaged: total={total}"
    if total_after != total + 1:
        return False, f"post-recovery write lost: {total} -> {total_after}"
    return True, f"batch {'present' if in_batch else 'absent'}, total={total}"


def fault_sweep(workdir):
    batch_sql = ("BEGIN; INSERT INTO batch VALUES "
                 "(4, 2), (5, 2), (6, 2), (7, 2), (8, 2); COMMIT")
    for point in ("before_wal_fsync", "after_wal_fsync"):
        for after in (1, 2, 3):
            db = fresh_db(workdir, f"{point}-{after}")
            wal = db / "wal.log"
            wal_size_before = wal.stat().st_size if wal.exists() else 0
            ok, out = sql(db, batch_sql, fault=point, fault_after=after)
            if ok:
                # Fault point never hit that many times: the batch
                # committed normally, which is also a valid outcome.
                good, detail = check_atomic(db, 3, 5, "present")
                record(f"{point} AFTER={after}", good,
                       f"fault not triggered, clean commit; {detail}")
                continue
            if "FAULT INJECTION" not in out:
                record(f"{point} AFTER={after}", False,
                       f"failed without fault marker: {out.strip()[:200]}")
                continue
            if point == "before_wal_fsync":
                # Power-loss simulation: un-fsynced frames vanish.
                with open(wal, "r+b") as fh:
                    fh.truncate(wal_size_before)
                good, detail = check_atomic(db, 3, 5, "absent")
            else:
                good, detail = check_atomic(db, 3, 5, "present")
            record(f"{point} AFTER={after}", good, detail)

    for after in (1, 2):
        db = fresh_db(workdir, f"checkpoint-{after}", base_rows=50)
        ok, out = run_cli(["checkpoint", str(db)],
                          fault="checkpoint_after_flush", fault_after=after)
        if ok:
            good = scalar(db, "SELECT COUNT(*) FROM batch") == 50
            record(f"checkpoint_after_flush AFTER={after}", good,
                   "fault not triggered, clean checkpoint")
            continue
        try:
            total = scalar(db, "SELECT COUNT(*) FROM batch")
            ok2, out2 = run_cli(["checkpoint", str(db)])
            total2 = scalar(db, "SELECT COUNT(*) FROM batch")
            good = total == 50 and ok2 and total2 == 50
            detail = f"rows={total} after crash, clean checkpoint ok={ok2}, rows={total2}"
        except Exception as exc:  # noqa: BLE001
            good, detail = False, f"recovery failed: {exc}"
        record(f"checkpoint_after_flush AFTER={after}", good, detail)


def corruption_variants(workdir):
    def setup(name):
        """Base 3 rows checkpointed-ish, then a 5-row batch as WAL tail."""
        db = fresh_db(workdir, name)
        wal = db / "wal.log"
        size_before_batch = wal.stat().st_size if wal.exists() else 0
        sql_ok(db, "INSERT INTO batch VALUES "
                   "(4, 2), (5, 2), (6, 2), (7, 2), (8, 2)")
        return db, wal, size_before_batch

    variants = []
    for label, garbage in [
        ("append-zeros-64", b"\x00" * 64),
        ("append-ff-64", b"\xff" * 64),
        ("append-random-256", bytes(random.Random(42).randrange(256)
                                     for _ in range(256))),
        ("append-plausible-frame", b"\x40\x00\x00\x00" + b"\x01\x02\x03" * 20),
    ]:
        variants.append((label, lambda wal, g=garbage: open(wal, "ab").write(g)))
    for frac in (0.25, 0.5, 0.9):
        def truncate(wal, frac=frac, _setup=setup):
            pass  # replaced below; needs size_before_batch
        variants.append((f"truncate-tail-{int(frac * 100)}pct", ("truncate", frac)))
    for offset_from_end in (1, 8, 64):
        variants.append((f"flip-byte-end-{offset_from_end}",
                         ("flip", offset_from_end)))
    for offset_from_tail_start in (10, 100, 500):
        variants.append((f"flip-byte-tail+{offset_from_tail_start}",
                         ("flip_tail", offset_from_tail_start)))

    for label, action in variants:
        db, wal, size_before = setup(f"corrupt-{label}")
        size_after = wal.stat().st_size
        tail = size_after - size_before
        if isinstance(action, tuple) and action[0] == "truncate":
            cut = size_before + int(tail * action[1])
            with open(wal, "r+b") as fh:
                fh.truncate(cut)
            detail_hint = f"WAL tail {tail}B truncated to {cut - size_before}B"
        elif isinstance(action, tuple) and action[0] == "flip_tail":
            data = bytearray(wal.read_bytes())
            pos = min(size_before + action[1], len(data) - 1)
            data[pos] ^= 0xFF
            wal.write_bytes(bytes(data))
            detail_hint = f"byte at WAL offset {pos} (tail+{action[1]}) flipped"
        elif isinstance(action, tuple) and action[0] == "flip":
            data = bytearray(wal.read_bytes())
            pos = len(data) - action[1]
            data[pos] ^= 0xFF
            wal.write_bytes(bytes(data))
            detail_hint = f"byte at WAL offset {pos} flipped"
        else:
            action(wal)
            detail_hint = "garbage appended to WAL"
        # Contract: opens, base intact, batch whole-or-absent, writable.
        good, detail = check_atomic(db, 3, 5, "either")
        record(f"wal-corruption {label}", good, f"{detail_hint}; {detail}")


def kill_loop(workdir, rounds):
    from vazi import ConnectOptions, VaziClient

    for rnd in range(rounds):
        db = Path(workdir) / f"kill-{rnd}" / "db"
        sql_ok(db, "CREATE TABLE batch (id BIGINT PRIMARY KEY, grp BIGINT)")
        run_cli_ok = subprocess.run(
            [CLI, "user", "create", str(db), "admin", "admin"],
            env={**ENV, "VAZI_USER_PASSWORD": "fault-password"},
            capture_output=True)
        assert run_cli_ok.returncode == 0, run_cli_ok.stderr
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        sock.close()

        def start_server():
            proc = subprocess.Popen(
                [SERVER, "--data-dir", str(db), "--port", str(port),
                 "--http-port", "off"], env=ENV,
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            deadline = time.time() + 30
            while True:
                try:
                    return proc, VaziClient.connect(ConnectOptions(
                        port=port, username="admin",
                        password="fault-password"))
                except Exception:
                    if time.time() > deadline:
                        raise
                    time.sleep(0.05)

        proc, client = start_server()
        acked_batches = []
        stop = threading.Event()
        rng = random.Random(5000 + rnd)

        def writer():
            batch_no = 0
            try:
                while not stop.is_set():
                    batch_no += 1
                    values = ", ".join(
                        f"({batch_no * 100 + k}, {batch_no})"
                        for k in range(10))
                    client.query(f"INSERT INTO batch VALUES {values}")
                    acked_batches.append(batch_no)
            except Exception:  # noqa: BLE001 - expected on SIGKILL
                pass

        thread = threading.Thread(target=writer)
        thread.start()
        time.sleep(rng.uniform(0.3, 1.2))
        proc.send_signal(signal.SIGKILL)
        proc.wait(timeout=10)
        stop.set()
        thread.join(timeout=10)
        try:
            client.close()
        except Exception:
            pass

        proc, client = start_server()
        try:
            rows = client.query(
                "SELECT grp, COUNT(*) FROM batch GROUP BY grp").rows
            counts = {int(g): int(c) for g, c in rows}
            partial = {g: c for g, c in counts.items() if c != 10}
            missing_acked = [b for b in acked_batches
                             if counts.get(b) != 10]
            good = not partial and not missing_acked
            detail = (f"{len(acked_batches)} acked batches, "
                      f"{len(counts)} batches present, "
                      f"partial={partial or 'none'}, "
                      f"missing_acked={missing_acked or 'none'}")
        except Exception as exc:  # noqa: BLE001
            good, detail = False, f"verify after restart failed: {exc}"
        finally:
            try:
                client.close()
            except Exception:
                pass
            proc.terminate()
            proc.wait(timeout=10)
        record(f"sigkill-loop round {rnd + 1}/{rounds}", good, detail)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--kill-rounds", type=int, default=5)
    ap.add_argument("--workdir", default=str(ROOT / "target" / "fault-injection"))
    ap.add_argument("--keep", action="store_true")
    args = ap.parse_args()

    workdir = Path(args.workdir)
    if workdir.exists():
        shutil.rmtree(workdir)
    workdir.mkdir(parents=True)

    print("# Vazi DB fault-injection expansion (measured)\n")
    print("Environment label: **shared build VM**, prebuilt release CLI/"
          "server binaries, fresh DB per case on workspace disk.")
    print(f"- date_utc: {datetime.datetime.now(datetime.timezone.utc).isoformat()}")
    print(f"- host: {platform.platform()}, cores visible: {os.cpu_count()}")
    print("- reproduce: `python3 benchmarks/fault_injection.py`\n")
    print("| case | result | detail |")
    print("|---|---|---|")
    try:
        fault_sweep(workdir)
        corruption_variants(workdir)
        kill_loop(workdir, args.kill_rounds)
    finally:
        if not args.keep:
            shutil.rmtree(workdir, ignore_errors=True)
    passed = sum(1 for _, ok, _ in RESULTS if ok)
    print(f"\n{passed}/{len(RESULTS)} cases passed their contract.")
    if passed != len(RESULTS):
        print("Failing cases above are findings to fix, not script errors.")
    sys.exit(0 if passed == len(RESULTS) else 1)


if __name__ == "__main__":
    main()
