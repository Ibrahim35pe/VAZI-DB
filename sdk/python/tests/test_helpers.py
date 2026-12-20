"""Python SDK parity helpers (friction items 3, 5, 12 + timeout):
unit tests plus live next_revision/create_app_user checks.
Run: python3 -m unittest sdk.python.tests.test_helpers
     (or discover -s sdk/python/tests)
"""

import decimal
import json
import os
import socket
import subprocess
import sys
import tempfile
import unittest
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from vazi import (  # noqa: E402
    VaziClient,
    VaziError,
    VaziTimeoutError,
    Money,
    RestClient,
    app_user_grant_statements,
    next_revision_from_schemas,
    rows_as_objects,
)
from vazi.client import QueryResult  # noqa: E402

ROOT = Path(__file__).resolve().parents[3]
SERVER = os.environ.get(
    "VAZI_SERVER_BIN", str(ROOT / "target" / "debug" / "vazi-server")
)
ADMIN_PW = "py-helpers-admin-pw"


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class HelperUnitTest(unittest.TestCase):
    def test_rows_as_objects_evp_and_rest_shapes(self):
        result = QueryResult(
            columns=["name", "points", "balance", "id", "note"],
            rows=[["سارة", decimal.Decimal("12.50"), Money(980, "EGP"),
                   uuid.UUID(int=1), None]],
        )
        objects = rows_as_objects(result)
        self.assertEqual(objects[0]["name"], "سارة")
        self.assertEqual(objects[0]["points"], "12.50")
        self.assertEqual(
            objects[0]["balance"],
            {"type": "money", "minor": 980, "currency": "EGP"},
        )
        json.dumps(objects)  # must be JSON-safe
        rest_shape = {"columns": ["a"], "rows": [[1], [2]]}
        self.assertEqual(rows_as_objects(rest_shape), [{"a": 1}, {"a": 2}])
        self.assertEqual(rows_as_objects({"columns": [], "rows": []}), [])

    def test_next_revision_is_max_plus_one(self):
        self.assertEqual(
            next_revision_from_schemas(
                {"active_revision": 2, "revisions": [{"revision": 1}, {"revision": 5}]}
            ),
            6,
        )
        self.assertEqual(
            next_revision_from_schemas({"active_revision": None, "revisions": []}), 1
        )

    def test_grant_statements_validate(self):
        self.assertEqual(
            app_user_grant_statements(
                "game_app",
                [{"table": "players", "privileges": ["select", "insert"]}],
            ),
            ["GRANT SELECT, INSERT ON players TO game_app"],
        )
        with self.assertRaises(ValueError):
            app_user_grant_statements("x; DROP TABLE players", [])
        with self.assertRaises(ValueError):
            app_user_grant_statements(
                "app", [{"table": "players", "privileges": ["DROP"]}]
            )


class HelperLiveTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="vazi-py-helpers-")
        cls.port = free_port()
        cls.http_port = free_port()
        env = {
            **os.environ,
            "VAZI_PBKDF2_ITERATIONS": "1000",
            "VAZI_ADMIN_PASSWORD": ADMIN_PW,
        }
        cls.proc = subprocess.Popen(
            [
                SERVER,
                "--data-dir", str(Path(cls.tmp) / "db"),
                "--port", str(cls.port),
                "--http-port", str(cls.http_port),
            ],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        cls.rest = RestClient(
            port=cls.http_port, username="admin", password=ADMIN_PW
        )
        for _ in range(50):
            try:
                cls.rest.health()
                break
            except Exception:
                import time

                time.sleep(0.1)
        cls.rest.query("CREATE TABLE players (id BIGINT PRIMARY KEY, name TEXT)")
        cls.rest.query("CREATE TABLE secrets (id BIGINT PRIMARY KEY, note TEXT)")

    @classmethod
    def tearDownClass(cls):
        cls.proc.kill()

    def test_next_revision_and_app_user(self):
        before = self.rest.next_revision()
        self.rest.query("CREATE TABLE extra (id BIGINT PRIMARY KEY)")
        self.assertEqual(self.rest.next_revision(), before + 1)

        created = self.rest.create_app_user(
            "game_app",
            "game-app-pw",
            grants=[{"table": "players",
                     "privileges": ["SELECT", "INSERT", "UPDATE"]}],
        )
        self.assertEqual(
            created["grant_statements"],
            ["GRANT SELECT, INSERT, UPDATE ON players TO game_app"],
        )
        app = RestClient(
            port=self.http_port, username="game_app", password="game-app-pw"
        )
        app.query("INSERT INTO players VALUES (1, 'سارة')")
        self.assertEqual(
            rows_as_objects(app.query("SELECT name FROM players")),
            [{"name": "سارة"}],
        )
        with self.assertRaises(VaziError):
            app.query("SELECT note FROM secrets")
        with self.assertRaises(VaziError):
            app.query("DELETE FROM players")

    def test_query_timeout_is_client_side_and_discards_connection(self):
        # Deterministic: a fake socket whose recv times out, exactly
        # like a server that never answers. (A real near-zero timeout
        # races the round trip and is flaky under load.)
        import socket as socket_module

        from vazi.client import ConnectOptions

        class SilentSocket:
            def __init__(self):
                self.timeout = None
                self.closed = False

            def settimeout(self, value):
                self.timeout = value

            def sendall(self, data):
                pass

            def recv(self, n):
                raise socket_module.timeout("timed out")

            def close(self):
                self.closed = True

        sock = SilentSocket()
        client = VaziClient(sock, ConnectOptions())
        with self.assertRaises(VaziTimeoutError) as caught:
            client.query("SELECT name FROM players", timeout=0.5)
        self.assertTrue(caught.exception.client_side)
        self.assertEqual(caught.exception.code, "CLIENT_TIMEOUT")
        self.assertIn("no statement cancellation", str(caught.exception))
        self.assertTrue(sock.closed)
        with self.assertRaises(VaziError):
            client.query("SELECT name FROM players")

if __name__ == "__main__":
    unittest.main()
