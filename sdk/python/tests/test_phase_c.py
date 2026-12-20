"""Phase C Python SDK: pool, query builder, WebSocket change feed —
against a live server subprocess.
Run: python3 -m unittest discover -s sdk/python/tests -v
"""

import os
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from vazi import (  # noqa: E402
    ChangeFeedClient,
    ConnectOptions,
    VaziClient,
    VaziError,
    Pool,
    delete_from,
    insert_into,
    select,
    update,
)

ROOT = Path(__file__).resolve().parents[3]
VAZI = os.environ.get("VAZI_CLI_BIN", str(ROOT / "target" / "debug" / "vazi"))
SERVER = os.environ.get("VAZI_SERVER_BIN", str(ROOT / "target" / "debug" / "vazi-server"))
ADMIN_PW = "phase-c-admin-pw"


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class PhaseCTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="vazi-py-phase-c-")
        db = str(Path(cls.tmp) / "db")
        cls.db = db
        env = {**os.environ, "VAZI_PBKDF2_ITERATIONS": "1000"}

        def cli(args, extra_env=None):
            out = subprocess.run(
                [VAZI, *args],
                check=True,
                env={**env, **(extra_env or {})},
                capture_output=True,
                text=True,
            )
            return out.stdout

        cli(["sql", db, "CREATE TABLE items (id BIGINT PRIMARY KEY, label TEXT, pts BIGINT)"])
        cli(["user", "create", db, "admin", "admin"], {"VAZI_USER_PASSWORD": ADMIN_PW})
        cls.token = cli(["token", "create", db, "phase-c", "admin"]).strip().split()[-1]
        cls.port = free_port()
        cls.http_port = free_port()
        cls.server = subprocess.Popen(
            [SERVER, "--data-dir", db, "--port", str(cls.port),
             "--http-port", str(cls.http_port)],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        for _ in range(50):
            try:
                probe = VaziClient.connect(cls.options())
                probe.close()
                return
            except Exception:
                threading.Event().wait(0.1)
        raise RuntimeError("vazi-server did not come up")

    @classmethod
    def tearDownClass(cls):
        cls.server.terminate()
        cls.server.wait(timeout=5)

    @classmethod
    def options(cls):
        return ConnectOptions(port=cls.port, username="admin", password=ADMIN_PW)

    def test_pool_exhaustion_rollback_on_return_discard(self):
        pool = Pool(self.options(), max_size=2, acquire_timeout=0.3)
        a = pool.acquire()
        b = pool.acquire()
        a.query("INSERT INTO items VALUES (1, 'a', 10)")
        b.query("INSERT INTO items VALUES (2, 'b', 20)")
        with self.assertRaises(VaziError):
            pool.acquire()
        a.begin()
        a.query("INSERT INTO items VALUES (3, 'c', 30)")
        a.close()  # returned mid-transaction: rolled back
        with pool.acquire() as c:
            rows = c.query("SELECT id FROM items ORDER BY id").rows
            self.assertEqual(len(rows), 2)
            c.discard()
        b.close()
        idle, live = pool.stats()
        self.assertEqual(live, 1)
        pool.close()

    def test_query_builder_executes(self):
        pool = Pool(self.options(), max_size=2)
        with pool.acquire() as conn:
            insert_into("items").columns("id", "label", "pts").values(
                10, "x", 5
            ).values(11, "y", 15).values(12, "z", 25).execute(conn)
            rows = (
                select("items")
                .columns("id", "label")
                .where("pts", ">", 10)
                .order_by("pts", ascending=False)
                .limit(1)
                .execute(conn)
                .rows
            )
            self.assertEqual(rows[0][0], 12)
            update("items").set("pts", 100).where_eq("id", 10).execute(conn)
            delete_from("items").where_eq("id", 11).execute(conn)
            count = conn.query("SELECT COUNT(*) FROM items WHERE id IN (10, 11, 12)").rows[0][0]
            self.assertEqual(count, 2)
        pool.close()
        # Builder rejects injection-shaped identifiers.
        with self.assertRaises(ValueError):
            select("items; DROP TABLE items").build()

    def test_websocket_change_feed_live_and_resume(self):
        pool = Pool(self.options(), max_size=1)
        conn = pool.acquire()
        feed = ChangeFeedClient.connect("127.0.0.1", self.http_port, self.token)
        resume = feed.subscribe_changes(table="items")
        conn.query("INSERT INTO items VALUES (20, 'ws', 7)")
        event = feed.next_event(timeout=5)
        self.assertIsNotNone(event)
        self.assertEqual(event.table, "items")
        self.assertEqual(event.op, "insert")
        self.assertGreater(event.seq, resume)
        last_seq = event.seq
        feed.close()

        conn.query("INSERT INTO items VALUES (21, 'ws2', 8)")
        feed2 = ChangeFeedClient.connect("127.0.0.1", self.http_port, self.token)
        feed2.subscribe_changes(table="items", since=last_seq)
        replayed = feed2.next_event(timeout=5)
        self.assertIsNotNone(replayed)
        self.assertGreater(replayed.seq, last_seq)
        feed2.close()
        conn.close()
        pool.close()


if __name__ == "__main__":
    unittest.main()
