"""VAZI + Django — Phase C: a real Django database backend now exists
(django_backend/vazi_backend) and is tested with the ORM against a
live server (tests/test_integrations.py): schema_editor create_model,
CRUD, filters, atomic rollback.

settings.py:
    import sys; sys.path.insert(0, "path/to/integrations/python/django_backend")
    DATABASES = {"default": {
        "ENGINE": "vazi_backend",
        "NAME": "mydb",
        "HOST": "127.0.0.1",
        "PORT": "7655",  # VAZI HTTP/REST port
        "OPTIONS": {"token": "vazi_…"},
    }}

Honest limits (features.py): no savepoints (flat REST transactions),
no RETURNING/auto-id through the ORM (supply PKs or UUID defaults),
FK/index introspection empty. The service-layer RestClient/DBAPI
access below also remains available alongside the ORM.
"""

import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "sdk" / "python"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from vazi import RestClient  # noqa: E402
import vazi_dbapi  # noqa: E402

rest = RestClient(
    port=int(os.environ.get("VAZI_HTTP_PORT", "7655")),
    token=os.environ.get("VAZI_TOKEN"),
)


def list_items():
    """Service-layer access from a Django view (no ORM)."""
    result = rest.query("SELECT id, label FROM items ORDER BY id")
    return [dict(zip(result["columns"], row)) for row in result["rows"]]


def dbapi_example():
    conn = vazi_dbapi.connect(
        port=int(os.environ.get("VAZI_HTTP_PORT", "7655")),
        token=os.environ.get("VAZI_TOKEN"),
    )
    cursor = conn.cursor()
    cursor.execute("SELECT id, label FROM items WHERE id = ?", (1,))
    return cursor.fetchall()
