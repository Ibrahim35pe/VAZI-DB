"""Python SDK conformance vs a live server (sdk/conformance/SCENARIO.md).

Seeds the §27 migration via the vazi CLI, starts vazi-server as a
subprocess, then talks only VZP/1 through the vazi package.
Run: python3 -m unittest discover -s sdk/python/tests -v
"""

import decimal
import os
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from vazi import ConnectOptions, VaziClient, VaziError, Money, RestClient  # noqa: E402

ROOT = Path(__file__).resolve().parents[3]
VAZI = os.environ.get("VAZI_CLI_BIN", str(ROOT / "target" / "debug" / "vazi"))
SERVER = os.environ.get("VAZI_SERVER_BIN", str(ROOT / "target" / "debug" / "vazi-server"))
ADMIN_PW = "conformance-admin-pw"
READER_PW = "conformance-reader-pw"
WRITER_PW = "conformance-writer-pw"
MANIFEST = """
id: products-price-money
description: price_cents BIGINT to price Money USD
from_revision: 3
to_revision: 4
operations:
  - type: type-change
    table: products
    field: price_cents
    new_name: price
    new_type: Money<USD>
    transformation:
      forward: "decimal(price_cents) / 100"
      inverse: "to_int_exact(price * 100)"
verification:
  require_lossless: true
compatibility:
  old_reads: true
  old_writes: true
  new_reads: true
  new_writes: true
rollback:
  policy: verified_inverse_only
"""


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class ConformanceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="vazi-py-sdk-")
        db = str(Path(cls.tmp) / "db")
        cls.db = db

        def cli(args, env=None):
            full_env = {**os.environ, "VAZI_PBKDF2_ITERATIONS": "1000", **(env or {})}
            subprocess.run([VAZI, *args], check=True, env=full_env, capture_output=True, text=True)

        cli(["sql", db, "CREATE TABLE products (id UUID PRIMARY KEY, price_cents BIGINT)"])
        cli(["sql", db, "INSERT INTO products VALUES ('11111111-1111-4111-8111-111111111111', 1050)"])
        cli(["sql", db, "CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT, price MONEY(USD), amount DECIMAL(12,2), uid UUID, note TEXT)"])
        cli(["sql", db, "CREATE TABLE counters (id BIGINT PRIMARY KEY, n BIGINT)"])
        manifest = Path(cls.tmp) / "migration.yaml"
        manifest.write_text(MANIFEST)
        cli(["migration", "create", db, str(manifest)])
        cli(["migration", "validate", db])
        cli(["migration", "stage", db])
        cli(["migration", "activate", db])
        cli(["user", "create", db, "admin", "admin"], {"VAZI_USER_PASSWORD": ADMIN_PW})
        cli(["user", "create", db, "reader", "readonly"], {"VAZI_USER_PASSWORD": READER_PW})
        cli(["user", "create", db, "writer", "readwrite"], {"VAZI_USER_PASSWORD": WRITER_PW})
        cls.port = free_port()
        cls.http_port = free_port()
        cls.server = subprocess.Popen(
            [SERVER, "--data-dir", db, "--port", str(cls.port), "--http-port", str(cls.http_port)],
            env={**os.environ, "VAZI_PBKDF2_ITERATIONS": "1000"},
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        for _ in range(50):
            try:
                probe = cls.connect("admin", ADMIN_PW)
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
    def connect(cls, user, pw, **extra):
        return VaziClient.connect(
            ConnectOptions(port=cls.port, username=user, password=pw, **extra)
        )

    def scalar(self, client, sql):
        result = client.query(sql)
        self.assertEqual(len(result.rows), 1, sql)
        return result.rows[0][0]

    def test_1_crud_params_prepared_txn_errors_streaming_roles(self):
        admin = self.connect("admin", ADMIN_PW)
        self.assertEqual(admin.role, "admin")
        self.assertEqual(admin.pinned_revision, 4)
        self.assertIsNotNone(admin.lease_id)
        admin.ping()

        uid = uuid.UUID("22222222-2222-4222-8222-222222222222")
        inserted = admin.query(
            "INSERT INTO items VALUES (?, ?, ?, ?, ?, ?)",
            [1, "widget", Money(1050, "USD"), decimal.Decimal("10.50"), uid, None],
        )
        self.assertEqual(inserted.rows_affected, 1)
        row = admin.query(
            "SELECT name, price, amount, uid, note FROM items WHERE id = $1", [1]
        ).rows[0]
        self.assertEqual(row[0], "widget")
        self.assertEqual(row[1], Money(1050, "USD"))
        self.assertEqual(row[2], decimal.Decimal("10.50"))
        self.assertEqual(row[3], uid)
        self.assertIsNone(row[4])

        prepared = admin.prepare("INSERT INTO items (id, name) VALUES (?, ?)")
        self.assertEqual(prepared.param_count, 2)
        for item_id in (2, 3, 4):
            prepared.execute([item_id, f"item-{item_id}"])
        prepared.close()
        self.assertEqual(self.scalar(admin, "SELECT count(*) FROM items"), 4)

        admin.query("UPDATE items SET name = ? WHERE id = ?", ["renamed", 2])
        self.assertEqual(self.scalar(admin, "SELECT name FROM items WHERE id = 2"), "renamed")
        admin.query("DELETE FROM items WHERE id = 4")
        self.assertEqual(self.scalar(admin, "SELECT count(*) FROM items"), 3)

        admin.begin("repeatable_read")
        self.assertTrue(admin.in_transaction)
        admin.query("INSERT INTO items (id, name) VALUES (10, 'tx-commit')")
        admin.commit()
        self.assertFalse(admin.in_transaction)
        admin.begin()
        admin.query("INSERT INTO items (id, name) VALUES (11, 'tx-rollback')")
        admin.rollback()
        self.assertEqual(
            self.scalar(admin, "SELECT count(*) FROM items WHERE id IN (10, 11)"), 1
        )
        admin.transaction(
            lambda tx: tx.query("INSERT INTO items (id, name) VALUES (12, 'tx-helper')"),
            isolation="serializable",
        )
        self.assertEqual(self.scalar(admin, "SELECT count(*) FROM items WHERE id = 12"), 1)

        def failing(tx):
            tx.query("INSERT INTO items (id, name) VALUES (13, 'tx-fail')")
            raise RuntimeError("boom")

        with self.assertRaises(RuntimeError):
            admin.transaction(failing)
        self.assertEqual(self.scalar(admin, "SELECT count(*) FROM items WHERE id = 13"), 0)

        with self.assertRaises(VaziError) as ctx:
            admin.query("SELEC oops")
        self.assertEqual(ctx.exception.code, 6001)
        with self.assertRaises(VaziError) as ctx:
            admin.query("SELECT * FROM nope")
        self.assertEqual(ctx.exception.code, 6002)
        with self.assertRaises(VaziError) as ctx:
            admin.query("INSERT INTO items (id, name) VALUES (1, 'dup')")
        self.assertIn(ctx.exception.code, (4001, 6004))

        bulk = admin.prepare("INSERT INTO items (id, name) VALUES (?, 'bulk')")
        for item_id in range(100, 400):
            bulk.execute([item_id])
        all_rows = admin.query("SELECT id FROM items ORDER BY id")
        self.assertEqual(len(all_rows.rows), 305)  # streamed in 128-row batches

        reader = self.connect("reader", READER_PW)
        self.assertEqual(reader.role, "readonly")
        self.assertEqual(len(reader.query("SELECT count(*) FROM items").rows), 1)
        with self.assertRaises(VaziError) as ctx:
            reader.query("INSERT INTO items (id) VALUES (999)")
        self.assertEqual(ctx.exception.code, 1011)
        writer = self.connect("writer", WRITER_PW)
        writer.query("INSERT INTO items (id, name) VALUES (500, 'w')")
        with self.assertRaises(VaziError) as ctx:
            writer.query("CREATE TABLE nope (id BIGINT)")
        self.assertEqual(ctx.exception.code, 1011)
        with self.assertRaises(VaziError) as ctx:
            self.connect("admin", "wrong-password")
        self.assertEqual(ctx.exception.code, 1010)

        admin.close()
        reader.close()
        writer.close()

    def test_2_section27_cross_version(self):
        rev1 = self.connect(
            "admin", ADMIN_PW, schema_revision=3, client_name="old-app", client_version="1.0"
        )
        rev2 = self.connect(
            "admin", ADMIN_PW, schema_revision=4, client_name="new-app", client_version="2.0"
        )
        self.assertEqual(rev1.pinned_revision, 3)
        self.assertEqual(rev2.pinned_revision, 4)
        self.assertEqual(self.scalar(rev1, "SELECT price_cents FROM products"), 1050)
        self.assertEqual(self.scalar(rev2, "SELECT price FROM products"), Money(1050, "USD"))
        rev2.query("UPDATE products SET price = ?", [Money(1275, "USD")])
        self.assertEqual(self.scalar(rev1, "SELECT price_cents FROM products"), 1275)
        rev1.query("UPDATE products SET price_cents = ?", [999])
        self.assertEqual(self.scalar(rev2, "SELECT price FROM products"), Money(999, "USD"))
        rev1.query(
            "INSERT INTO products VALUES ('33333333-3333-4333-8333-333333333333', 250)"
        )
        self.assertEqual(
            self.scalar(
                rev2,
                "SELECT price FROM products WHERE id = '33333333-3333-4333-8333-333333333333'",
            ),
            Money(250, "USD"),
        )
        rev1.close()
        rev2.close()

    def test_3_concurrent_clients(self):
        def worker(t):
            client = self.connect("writer", WRITER_PW)
            for i in range(10):
                client.query("INSERT INTO counters VALUES (?, ?)", [t * 100 + i, i])
            client.ping()
            client.close()

        threads = [threading.Thread(target=worker, args=(t,)) for t in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        admin = self.connect("admin", ADMIN_PW)
        self.assertEqual(self.scalar(admin, "SELECT count(*) FROM counters"), 80)
        admin.close()

    def test_4_rest_query_and_change_poll(self):
        rest = RestClient(port=self.http_port, username="admin", password=ADMIN_PW)
        self.assertEqual(rest.health()["status"], "ok")
        before = rest.changes_since(0, table="items")["latest_seq"]
        rest.query(
            "INSERT INTO items VALUES (?, ?, ?, ?, ?, ?)",
            [900, "rest-widget", Money(250, "USD"), None, None, None],
        )
        seen = []
        last = rest.poll_changes(
            since=before,
            table="items",
            interval=0.02,
            max_events=1,
            on_event=lambda event: seen.append(event) or True,
        )
        self.assertEqual(len(seen), 1)
        self.assertEqual(seen[0].op, "insert")
        self.assertEqual(seen[0].pk["value"], 900)
        self.assertEqual(last, seen[0].seq)
        rows = rest.query("SELECT name FROM items WHERE id = ?", [900])["rows"]
        self.assertEqual(rows, [["rest-widget"]])

    def test_5_dbapi_module(self):
        import importlib.util

        spec = importlib.util.spec_from_file_location(
            "vazi_dbapi", ROOT / "integrations" / "python" / "vazi_dbapi.py"
        )
        dbapi = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(dbapi)
        conn = dbapi.connect(
            port=self.http_port, user="admin", password=ADMIN_PW
        )
        cursor = conn.cursor()
        cursor.execute(
            "INSERT INTO items VALUES (?, ?, ?, ?, ?, ?)",
            (901, "dbapi-widget", None, None, None, None),
        )
        self.assertEqual(cursor.rowcount, 1)
        cursor.execute("SELECT name FROM items WHERE id = ?", (901,))
        self.assertEqual(cursor.fetchone(), ("dbapi-widget",))
        self.assertEqual([d[0] for d in cursor.description], ["name"])
        with self.assertRaises(dbapi.ProgrammingError):
            cursor.execute("SELECT nope FROM items")
        conn.close()


class ValueCodecTest(unittest.TestCase):
    def test_roundtrip(self):
        from vazi.values import decode_value, encode_value

        for value in [None, True, 42, "مرحبا", Money(-1050, "EGP"),
                      decimal.Decimal("-0.01"),
                      uuid.UUID("11111111-1111-4111-8111-111111111111")]:
            self.assertEqual(decode_value(encode_value(value)), value)


if __name__ == "__main__":
    unittest.main()
