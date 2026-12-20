#!/usr/bin/env python3
"""Replication integration tests for tools/replication/vazi-replicate.py.

Real processes, real binaries, no mocks:
  * offline base -> WAL shipping -> read-only standby query -> promote
  * DDL/update/delete shipping, lag reporting, write refusal on replica
  * checkpoint-on-primary gap: sync stops loudly, replica stays valid,
    re-init (rebase) recovers
  * corrupt / double-applied / out-of-order segment refusal
  * torn replica WAL tail + crash-mid-apply repair
  * two-process: live primary server + hot base + writes over VZP +
    sync while serving + manual failover + serve the promoted replica
  * kill -9 primary mid-write: shipped state is a committed prefix
    (whole batches only), promotion then accepts writes

Run:  python3 -m unittest tests.replication.test_replication -v
  or: python3 tests/replication/test_replication.py
Binary: $VAZI_BIN, else target/debug/vazi, else target/release/vazi.
"""

import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
REPLICATE = REPO / "tools/replication/vazi-replicate.py"


def find_vazi():
    if os.environ.get("VAZI_BIN"):
        return os.environ["VAZI_BIN"]
    for cand in (REPO / "target/debug/vazi", REPO / "target/release/vazi"):
        if cand.is_file() and os.access(cand, os.X_OK):
            return str(cand)
    return shutil.which("vazi")


VAZI = find_vazi()


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class ReplCase(unittest.TestCase):
    def setUp(self):
        if not VAZI:
            self.skipTest("vazi binary not found (build vazi-cli or set VAZI_BIN)")
        self.root = Path(tempfile.mkdtemp(prefix="vazi-repl-test-"))
        self.primary = self.root / "primary"
        self.replica = self.root / "replica"
        self.state = self.root / "state"
        self.env = dict(os.environ, VAZI_BIN=VAZI,
                        VAZI_USER_PASSWORD="testpw123",
                        VAZI_PASSWORD="testpw123")
        self.servers = []  # (data_dir, port, http_port)

    def tearDown(self):
        for data_dir, port, http_port in self.servers:
            self.run_vazi(["server", "stop", "--data-dir", str(data_dir),
                            "--port", str(port), "--http-port", str(http_port)],
                           check=False)
            pidfile = Path(data_dir) / "vazi-server.pid"
            if pidfile.is_file():
                for line in pidfile.read_text(errors="replace").splitlines():
                    if line.startswith("pid="):
                        try:
                            os.kill(int(line[4:]), signal.SIGKILL)
                        except (ValueError, ProcessLookupError, PermissionError):
                            pass
        shutil.rmtree(self.root, ignore_errors=True)

    # -- helpers ---------------------------------------------------------
    def run_cmd(self, argv, env_extra=None, check=True):
        env = dict(self.env)
        if env_extra:
            env.update(env_extra)
        proc = subprocess.run([str(a) for a in argv], capture_output=True,
                              text=True, env=env, timeout=120)
        out = (proc.stdout or "") + (proc.stderr or "")
        if check and proc.returncode != 0:
            self.fail(f"command failed rc={proc.returncode}: {argv}\n{out}")
        return proc.returncode, out

    def run_vazi(self, args, check=True, env_extra=None):
        return self.run_cmd([VAZI] + list(args), env_extra=env_extra, check=check)

    def repl(self, *args, check=True, env_extra=None):
        return self.run_cmd([sys.executable, str(REPLICATE)] + list(args),
                            env_extra=env_extra, check=check)

    def sql(self, data_dir, statement, check=True):
        return self.run_vazi(["sql", str(data_dir), statement], check=check)

    def init_offline(self):
        return self.repl("init", "--primary", self.primary,
                         "--replica", self.replica, "--state", self.state)

    def sync(self, check=True):
        return self.repl("sync", "--state", self.state, check=check)

    def status(self):
        _, out = self.repl("status", "--state", self.state, "--json",
                           check=False)
        return json.loads(out)

    def replica_count(self, table="t"):
        _, out = self.repl("query", "--state", self.state,
                           f"SELECT COUNT(*) FROM {table}")
        return int(out.splitlines()[1].strip())

    def seed(self, rows=2):
        values = ",".join(f"({i},'n{i}')" for i in range(1, rows + 1))
        self.sql(self.primary,
                 "CREATE TABLE t (id BIGINT PRIMARY KEY, name TEXT); "
                 f"INSERT INTO t VALUES {values}")

    def start_server(self, data_dir):
        port, http_port = free_port(), free_port()
        self.run_vazi(["server", "start", "--data-dir", str(data_dir),
                        "--port", str(port), "--http-port", str(http_port),
                        "--pg-port", "off", "--detach"])
        self.servers.append((data_dir, port, http_port))
        return port, http_port

    def stop_server(self, data_dir, port, http_port):
        self.run_vazi(["server", "stop", "--data-dir", str(data_dir),
                        "--port", str(port), "--http-port", str(http_port)])
        self.servers.remove((data_dir, port, http_port))

    def create_token(self, data_dir, name="repl"):
        proc = subprocess.run(
            [VAZI, "token", "create", str(data_dir), name, "admin"],
            capture_output=True, text=True, env=self.env, timeout=60)
        self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
        # Plaintext token is the last stdout line (hint goes to stderr).
        return proc.stdout.strip().splitlines()[-1].strip()

    def server_query(self, port, statement, check=True):
        return self.run_vazi(["query", "--port", str(port), "--user", "admin",
                               statement], check=check)


class TestOfflineShipping(ReplCase):
    def test_init_sync_query_promote(self):
        self.seed(2)
        self.init_offline()
        self.assertEqual(self.replica_count(), 2)

        self.sql(self.primary,
                 "INSERT INTO t VALUES (3,'c'); "
                 "UPDATE t SET name='bb' WHERE id=2; "
                 "DELETE FROM t WHERE id=1; "
                 "CREATE TABLE u (id BIGINT PRIMARY KEY); "
                 "INSERT INTO u VALUES (10),(20)")
        status = self.status()
        self.assertGreater(status["lag_frames"], 0)
        self.assertEqual(status["role"], "replica")

        self.sync()
        self.assertEqual(self.status()["lag_frames"], 0)
        _, out = self.repl("query", "--state", self.state,
                           "SELECT id, name FROM t ORDER BY id")
        self.assertIn("2 | bb", out)
        self.assertIn("3 | c", out)
        self.assertNotIn("1 |", out)
        self.assertEqual(self.replica_count("u"), 2)

        # Standby is read-only through the tool.
        rc, out = self.repl("query", "--state", self.state,
                            "INSERT INTO t VALUES (9,'x')", check=False)
        self.assertEqual(rc, 2)
        rc, _ = self.repl("query", "--state", self.state,
                          "SELECT id FROM t; DELETE FROM t", check=False)
        self.assertEqual(rc, 2)
        self.assertEqual(self.replica_count(), 2)

        # Second sync with no writes is a no-op; verify passes.
        _, out = self.sync()
        self.assertIn("up to date", out)
        _, out = self.repl("verify", "--state", self.state)
        self.assertIn("verify OK", out)

        # Promotion needs explicit fencing confirmation.
        rc, out = self.repl("promote", "--state", self.state, check=False)
        self.assertEqual(rc, 2)
        self.assertIn("confirm-old-primary-stopped", out)

        self.sql(self.primary, "INSERT INTO t VALUES (4,'d')")
        self.repl("promote", "--state", self.state, "--sync-first",
                  "--confirm-old-primary-stopped")
        self.assertEqual(self.status()["role"], "primary")
        # Promoted replica accepts writes and kept every shipped row.
        self.sql(self.replica, "INSERT INTO t VALUES (5,'e')")
        _, out = self.sql(self.replica, "SELECT COUNT(*) FROM t")
        self.assertIn("\n4\n", out)  # ids 2,3,4,5

    def test_checkpoint_gap_stops_loudly_and_rebase_recovers(self):
        self.seed(2)
        self.init_offline()
        self.sql(self.primary, "INSERT INTO t VALUES (3,'c')")
        self.sync()
        self.assertEqual(self.replica_count(), 3)

        # Operator checkpoints the primary before shipping: frames vanish.
        self.sql(self.primary, "INSERT INTO t VALUES (4,'d')")
        self.run_vazi(["checkpoint", str(self.primary)])
        self.sql(self.primary, "INSERT INTO t VALUES (5,'e')")

        rc, out = self.sync(check=False)
        self.assertEqual(rc, 3, out)
        self.assertIn("gap", out.lower())
        status = self.status()
        self.assertTrue(status["needs_reinit"])
        # Replica is unchanged and still queryable at its applied LSN.
        self.assertEqual(self.replica_count(), 3)
        # Promotion as-is requires --force.
        rc, _ = self.repl("promote", "--state", self.state,
                          "--confirm-old-primary-stopped", check=False)
        self.assertEqual(rc, 2)

        # Rebase: fresh base snapshot catches everything.
        self.repl("init", "--primary", self.primary, "--replica", self.replica,
                  "--state", self.state, "--force")
        self.assertEqual(self.replica_count(), 5)
        self.sql(self.primary, "INSERT INTO t VALUES (6,'f')")
        self.sync()
        self.assertEqual(self.replica_count(), 6)

    def test_corrupt_and_double_apply_refused(self):
        self.seed(1)
        self.init_offline()
        self.sql(self.primary, "INSERT INTO t VALUES (2,'b')")
        self.sync()
        self.assertEqual(self.replica_count(), 2)

        # Tampering with an applied segment is caught by verify checksums.
        segments = sorted((self.state / "segments").iterdir())
        self.assertEqual(len(segments), 1)
        seg_wal = segments[0] / "wal-incremental.log"
        original = seg_wal.read_bytes()
        seg_wal.write_bytes(original[:-1] + bytes([original[-1] ^ 0xFF]))
        rc, out = self.repl("verify", "--state", self.state, check=False)
        self.assertNotEqual(rc, 0)
        self.assertIn("checksum mismatch", out)
        seg_wal.write_bytes(original)
        self.repl("verify", "--state", self.state)

        # Double-apply of the same segment is refused, replica unchanged.
        rc, out = self.repl("apply-segment", "--state", self.state,
                            "--segment", segments[0], check=False)
        self.assertNotEqual(rc, 0)
        self.assertIn("already applied", out)
        self.assertEqual(self.replica_count(), 2)

        # A manually shipped but corrupt segment is refused before append.
        self.sql(self.primary, "INSERT INTO t VALUES (3,'c')")
        manual = self.root / "manual-seg"
        self.run_vazi(["backup", "incremental", str(self.primary), str(manual),
                        "--base", str(segments[0])])
        wal_before = (self.replica / "wal.log").read_bytes()
        data = bytearray((manual / "wal-incremental.log").read_bytes())
        data[len(data) // 2] ^= 0xFF
        (manual / "wal-incremental.log").write_bytes(bytes(data))
        rc, out = self.repl("apply-segment", "--state", self.state,
                            "--segment", manual, check=False)
        self.assertNotEqual(rc, 0)
        self.assertEqual((self.replica / "wal.log").read_bytes(), wal_before)
        self.assertEqual(self.replica_count(), 2)

    def test_torn_tail_and_partial_apply_repair(self):
        self.seed(1)
        self.init_offline()
        self.sql(self.primary, "INSERT INTO t VALUES (2,'b')")
        self.sync()

        # Garbage torn tail on replica WAL: replay stops at the tear and
        # opening the replica truncates it, so queries work and the next
        # sync proceeds. (truncate-torn-tail covers the no-query path and
        # the partial-apply case below.)
        with open(self.replica / "wal.log", "ab") as fh:
            fh.write(b"\xde\xad\xbe\xefpartial")
        self.assertEqual(self.replica_count(), 2)
        self.sql(self.primary, "INSERT INTO t VALUES (3,'c')")
        self.sync()
        self.assertEqual(self.replica_count(), 3)

        # Crash mid-apply: half of the next segment already appended.
        self.sql(self.primary, "INSERT INTO t VALUES (4,'d')")
        segments = sorted((self.state / "segments").iterdir())
        manual = self.root / "manual-seg2"
        self.run_vazi(["backup", "incremental", str(self.primary), str(manual),
                        "--base", str(segments[-1])])
        seg_bytes = (manual / "wal-incremental.log").read_bytes()
        with open(self.replica / "wal.log", "ab") as fh:
            fh.write(seg_bytes[:len(seg_bytes) // 2])
        # Sync must refuse on the offset mismatch, not append on top.
        rc, out = self.sync(check=False)
        self.assertNotEqual(rc, 0)
        self.assertIn("offset mismatch", out)
        rc, _ = self.repl("truncate-torn-tail", "--state", self.state,
                          "--confirm", check=False)
        # Half a segment may end mid-frame (torn) or at a frame boundary
        # (valid unapplied frames). Either way, after the explicit repair
        # the replica must accept the full segment exactly once.
        if rc != 0:
            self.repl("truncate-torn-tail", "--state", self.state, "--confirm",
                      "--discard-unapplied")
        self.repl("apply-segment", "--state", self.state, "--segment", manual)
        self.assertEqual(self.replica_count(), 4)
        self.repl("verify", "--state", self.state)


    def test_encrypted_at_rest_shipping(self):
        # Database at-rest encryption passes through via env; WAL frames
        # are offset-AAD-bound, so offset continuity is what makes this
        # safe. Lag is honestly reported unknown (frames are sealed).
        self.env["VAZI_ENCRYPTION_PASSPHRASE"] = "encpw123"
        self.seed(2)
        self.init_offline()
        self.sql(self.primary, "INSERT INTO t VALUES (3,'c')")
        status = self.status()
        self.assertTrue(status["replica_wal_encrypted"])
        self.assertIsNone(status["lag_frames"])
        self.sync()
        self.assertEqual(self.replica_count(), 3)
        self.repl("verify", "--state", self.state)


class TestTwoProcess(ReplCase):
    def test_live_primary_hot_base_sync_failover_serve_promoted(self):
        self.seed(1)
        self.run_vazi(["user", "create", str(self.primary), "admin", "admin"])
        token = self.create_token(self.primary)
        port, http_port = self.start_server(self.primary)

        # Offline init must refuse while the primary server runs.
        rc, out = self.repl("init", "--primary", self.primary,
                            "--replica", self.replica, "--state", self.state,
                            check=False)
        self.assertEqual(rc, 2)
        self.assertIn("--hot", out)

        self.repl("init", "--primary", self.primary, "--replica", self.replica,
                  "--state", self.state, "--hot", "--http-port", str(http_port),
                  env_extra={"VAZI_TOKEN": token})
        self.assertEqual(self.replica_count(), 1)

        self.server_query(port, "INSERT INTO t VALUES (2,'b'),(3,'c')")
        self.sync()  # shipping while the primary keeps serving
        self.assertEqual(self.replica_count(), 3)

        self.server_query(port, "INSERT INTO t VALUES (4,'d')")
        _, out = self.repl("loop", "--state", self.state, "--interval", "0.2",
                           "--iterations", "2")
        self.assertIn("loop done", out)
        self.assertEqual(self.replica_count(), 4)
        self.assertEqual(self.status()["lag_frames"], 0)

        # Manual failover, then serve the promoted replica for real.
        self.stop_server(self.primary, port, http_port)
        self.repl("promote", "--state", self.state, "--sync-first",
                  "--confirm-old-primary-stopped")
        port2, http2 = self.start_server(self.replica)
        _, out = self.server_query(port2, "SELECT COUNT(*) FROM t")
        self.assertIn("\n4\n", out)
        self.server_query(port2, "INSERT INTO t VALUES (5,'e')")
        _, out = self.server_query(port2, "SELECT COUNT(*) FROM t")
        self.assertIn("\n5\n", out)
        self.stop_server(self.replica, port2, http2)


class TestCrash(ReplCase):
    def test_kill9_primary_ships_committed_prefix_only(self):
        self.sql(self.primary,
                 "CREATE TABLE batch (id BIGINT PRIMARY KEY, grp BIGINT)")
        self.run_vazi(["user", "create", str(self.primary), "admin", "admin"])
        token = self.create_token(self.primary)
        port, http_port = self.start_server(self.primary)
        self.repl("init", "--primary", self.primary, "--replica", self.replica,
                  "--state", self.state, "--hot", "--http-port", str(http_port),
                  env_extra={"VAZI_TOKEN": token})

        stop = threading.Event()
        acked = []

        def writer():
            batch = 0
            while not stop.is_set() and batch < 200:
                values = ",".join(
                    f"({batch * 10 + i},{batch})" for i in range(1, 11))
                rc, _ = self.server_query(
                    port, f"INSERT INTO batch VALUES {values}", check=False)
                if rc != 0:
                    return
                acked.append(batch)
                batch += 1

        thread = threading.Thread(target=writer, daemon=True)
        thread.start()
        deadline = time.time() + 30
        while len(acked) < 5 and time.time() < deadline:
            time.sleep(0.05)
        self.assertGreaterEqual(len(acked), 5, "writer made no progress")

        pidfile = self.primary / "vazi-server.pid"
        pid = int([line[4:] for line in pidfile.read_text().splitlines()
                   if line.startswith("pid=")][0])
        os.kill(pid, signal.SIGKILL)
        stop.set()
        thread.join(timeout=10)
        self.servers.remove((self.primary, port, http_port))

        # Ship whatever committed frames survived; replica must contain
        # whole batches only, forming a prefix 1..N.
        self.sync()
        count = self.replica_count("batch")
        self.assertEqual(count % 10, 0, f"partial batch shipped: {count}")
        self.assertGreaterEqual(count, 50)
        _, out = self.repl("query", "--state", self.state,
                           "SELECT MAX(id) FROM batch")
        self.assertEqual(int(out.splitlines()[1].strip()), count)

        self.repl("promote", "--state", self.state,
                  "--confirm-old-primary-stopped", "--force")
        self.sql(self.replica, "INSERT INTO batch VALUES (999999, -1)")
        _, out = self.sql(self.replica, "SELECT COUNT(*) FROM batch")
        self.assertIn(f"\n{count + 1}\n", out)


if __name__ == "__main__":
    unittest.main(verbosity=2)
