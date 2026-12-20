"""Phase C Python integrations vs a live server with REAL packages:
SQLAlchemy (Core + ORM + reflection + transactions), FastAPI
(TestClient), Flask (test_client). Requires: pip install sqlalchemy
fastapi flask httpx. Run from repo root:
  python3 -m unittest integrations.python.tests.test_integrations -v
(or discover integrations/python/tests)
"""

import os
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
INTEGRATIONS = HERE.parent
ROOT = INTEGRATIONS.parents[1]
sys.path.insert(0, str(INTEGRATIONS))
sys.path.insert(0, str(ROOT / "sdk" / "python"))

VAZI = os.environ.get("VAZI_CLI_BIN", str(ROOT / "target" / "debug" / "vazi"))
SERVER = os.environ.get("VAZI_SERVER_BIN", str(ROOT / "target" / "debug" / "vazi-server"))
ADMIN_PW = "phase-c-integrations-pw"


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class IntegrationsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="vazi-integrations-")
        db = str(Path(cls.tmp) / "db")
        env = {**os.environ, "VAZI_PBKDF2_ITERATIONS": "1000"}

        def cli(args, extra=None):
            out = subprocess.run(
                [VAZI, *args], check=True,
                env={**env, **(extra or {})}, capture_output=True, text=True,
            )
            return out.stdout

        cli(["sql", db, "CREATE TABLE items (id BIGINT PRIMARY KEY, label TEXT, pts BIGINT)"])
        cli(["sql", db, "INSERT INTO items VALUES (1, 'seed', 5)"])
        cli(["user", "create", db, "admin", "admin"], {"VAZI_USER_PASSWORD": ADMIN_PW})
        cls.token = cli(["token", "create", db, "integrations", "admin"]).strip().split()[-1]
        cls.port = free_port()
        cls.http_port = free_port()
        cls.server = subprocess.Popen(
            [SERVER, "--data-dir", db, "--port", str(cls.port),
             "--http-port", str(cls.http_port)],
            env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        from vazi import RestClient

        cls.rest = RestClient(port=cls.http_port, token=cls.token)
        for _ in range(50):
            try:
                cls.rest.health()
                return
            except Exception:
                threading.Event().wait(0.1)
        raise RuntimeError("vazi-server did not come up")

    @classmethod
    def tearDownClass(cls):
        cls.server.terminate()
        cls.server.wait(timeout=5)

    def engine(self):
        from sqlalchemy import create_engine
        from sqlalchemy.dialects import registry

        registry.register("vazi", "sqlalchemy_dialect", "VaziDialect")
        return create_engine(
            f"vazi://127.0.0.1:{self.http_port}/db",
            connect_args={"token": self.token},
        )

    def test_sqlalchemy_core_orm_reflection_transactions(self):
        from sqlalchemy import (
            Column,
            Integer,
            MetaData,
            String,
            Table,
            inspect,
            select,
            text,
        )
        from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column

        engine = self.engine()
        with engine.connect() as conn:
            self.assertEqual(conn.execute(text("SELECT COUNT(*) FROM items WHERE id = 1")).scalar(), 1)

        # DDL via SQLAlchemy type compiler + Core insert/select.
        metadata = MetaData()
        widgets = Table(
            "widgets", metadata,
            Column("id", Integer, primary_key=True),
            Column("name", String(50), nullable=False),
            Column("qty", Integer),
        )
        metadata.create_all(engine)
        with engine.begin() as conn:
            conn.execute(widgets.insert(), [
                {"id": 1, "name": "a", "qty": 3},
                {"id": 2, "name": "b", "qty": 4},
            ])
        with engine.connect() as conn:
            rows = conn.execute(
                select(widgets.c.name, widgets.c.qty).order_by(widgets.c.id)
            ).all()
            self.assertEqual(rows, [("a", 3), ("b", 4)])

        # Transaction rollback really rolls back.
        with engine.connect() as conn:
            trans = conn.begin()
            conn.execute(widgets.insert().values(id=3, name="c", qty=9))
            trans.rollback()
        with engine.connect() as conn:
            count = conn.execute(text("SELECT COUNT(*) FROM widgets")).scalar()
            self.assertEqual(count, 2)

        # Reflection.
        inspector = inspect(engine)
        self.assertIn("widgets", inspector.get_table_names())
        cols = {c["name"]: c for c in inspector.get_columns("widgets")}
        self.assertEqual(set(cols), {"id", "name", "qty"})
        self.assertTrue(cols["id"]["primary_key"])

        # ORM.
        class Base(DeclarativeBase):
            pass

        class Widget(Base):
            __tablename__ = "widgets"
            id: Mapped[int] = mapped_column(primary_key=True)
            name: Mapped[str] = mapped_column(String(50))
            qty: Mapped[int] = mapped_column(Integer)

        with Session(engine) as session:
            session.add(Widget(id=4, name="d", qty=1))
            session.commit()
            names = session.scalars(select(Widget.name).order_by(Widget.id)).all()
            self.assertEqual(names, ["a", "b", "d"])
            widget = session.get(Widget, 4)
            widget.qty = 42
            session.commit()
            self.assertEqual(session.get(Widget, 4).qty, 42)
            session.delete(widget)
            session.commit()
            self.assertIsNone(session.get(Widget, 4))
        engine.dispose()

    def test_fastapi_app(self):
        from fastapi.testclient import TestClient

        from fastapi_app import create_app

        client = TestClient(create_app(self.rest))
        self.assertEqual(client.get("/health").status_code, 200)
        created = client.post("/items", json={"id": 100, "label": "fastapi", "pts": 3})
        self.assertEqual(created.status_code, 201, created.text)
        items = client.get("/items").json()
        labels = [row[1] for row in items["rows"]]
        self.assertIn("fastapi", labels)
        bad = client.post("/query", json={"sql": "SELEC oops"})
        self.assertEqual(bad.status_code, 400)
        self.assertEqual(bad.json()["detail"]["code"], 6001)

    def test_flask_app(self):
        from flask_app import create_app

        client = create_app(self.rest).test_client()
        self.assertEqual(client.get("/health").status_code, 200)
        created = client.post("/items", json={"id": 101, "label": "flask", "pts": 4})
        self.assertEqual(created.status_code, 201, created.get_data(as_text=True))
        items = client.get("/items").get_json()
        labels = [row[1] for row in items["rows"]]
        self.assertIn("flask", labels)
        bad = client.post("/query", json={"sql": "SELEC oops"})
        self.assertEqual(bad.status_code, 400)
        self.assertEqual(bad.get_json()["error"]["code"], 6001)


    def test_django_orm_backend(self):
        sys.path.insert(0, str(INTEGRATIONS / "django_backend"))
        import django
        from django.conf import settings

        if not settings.configured:
            settings.configure(
                DEBUG=True,
                DATABASES={
                    "default": {
                        "ENGINE": "vazi_backend",
                        "NAME": "db",
                        "HOST": "127.0.0.1",
                        "PORT": str(self.http_port),
                        "OPTIONS": {"token": self.token},
                    }
                },
                INSTALLED_APPS=["django.contrib.contenttypes"],
                USE_TZ=True,
            )
            django.setup()
        from django.db import connection, models, transaction

        class Gadget(models.Model):
            id = models.BigIntegerField(primary_key=True)
            name = models.CharField(max_length=50)
            qty = models.IntegerField(default=0)

            class Meta:
                app_label = "vazi_test"
                db_table = "gadgets"

        with connection.schema_editor() as editor:
            editor.create_model(Gadget)
        Gadget.objects.create(id=1, name="alpha", qty=3)
        Gadget.objects.create(id=2, name="beta", qty=5)
        self.assertEqual(
            list(Gadget.objects.order_by("id").values_list("name", flat=True)),
            ["alpha", "beta"],
        )
        self.assertEqual(Gadget.objects.filter(qty__gt=4).count(), 1)
        self.assertEqual(Gadget.objects.filter(name__contains="ph").count(), 1)
        gadget = Gadget.objects.get(id=1)
        gadget.qty = 10
        gadget.save()
        self.assertEqual(Gadget.objects.get(id=1).qty, 10)
        # atomic rollback really rolls back.
        try:
            with transaction.atomic():
                Gadget.objects.create(id=3, name="gamma", qty=1)
                raise RuntimeError("boom")
        except RuntimeError:
            pass
        self.assertEqual(Gadget.objects.filter(id=3).count(), 0)
        Gadget.objects.filter(id=2).delete()
        self.assertEqual(Gadget.objects.count(), 1)


if __name__ == "__main__":
    unittest.main()
