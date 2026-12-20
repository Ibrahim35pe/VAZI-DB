"""Vazi DB Phase 9: REST + change-feed client (stdlib only).

Delivery guarantee: at-least-once with resume token = change seq.
Persist the last processed seq and pass it as ``since`` on reconnect;
duplicates are possible if you resume from an older seq. Push
delivery is available over the WebSocket API (/v1/ws) from a
WebSocket-capable client; Python's stdlib has no WebSocket client,
so this module provides polling (poll_changes / subscribe_changes
generator) and does not pretend otherwise.
"""

import base64
import json
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any, Callable, Iterator, Optional, Sequence

from .client import VaziError
from .helpers import app_user_grant_statements, next_revision_from_schemas
from .values import Email, GeoPoint, Json, Money, Percentage, Phone, UInt64


def to_json_param(value: Any) -> Any:
    """Convert SDK tagged values / plain Python values to REST JSON."""
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, (bytes, bytearray)):
        return {"$type": "binary", "value": base64.b64encode(bytes(value)).decode()}
    if isinstance(value, Money):
        return {"$type": "money", "minor": str(value.minor), "currency": value.currency}
    if isinstance(value, Percentage):
        return {"$type": "percentage", "basis_points": value.percent_x100}
    if isinstance(value, GeoPoint):
        return {"$type": "geo", "lat": value.lat, "lon": value.lon}
    if isinstance(value, Email):
        return {"$type": "email", "value": value.value}
    if isinstance(value, Phone):
        return {"$type": "phone", "value": value.value}
    if isinstance(value, Json):
        return {"$type": "json", "value": value.value}
    if isinstance(value, UInt64):
        return value.value
    # Decimal / UUID / date / datetime from the stdlib.
    import datetime
    import decimal
    import uuid

    if isinstance(value, decimal.Decimal):
        return {"$type": "decimal", "value": str(value)}
    if isinstance(value, uuid.UUID):
        return {"$type": "uuid", "value": str(value)}
    if isinstance(value, datetime.datetime):
        return {"$type": "timestamp", "micros": int(value.timestamp() * 1_000_000)}
    if isinstance(value, datetime.date):
        return {"$type": "date", "value": value.isoformat()}
    if isinstance(value, datetime.time):
        micros = (
            (value.hour * 3600 + value.minute * 60 + value.second) * 1_000_000
            + value.microsecond
        )
        return {"$type": "time", "micros": micros}
    raise TypeError(f"unsupported parameter type: {type(value).__name__}")


@dataclass
class ChangeEvent:
    seq: int
    commit_seq: int
    table: str
    op: str
    row_id: int
    pk: Optional[dict]
    revision: Optional[int]
    row: dict
    raw: dict


class RestClient:
    """HTTP REST client: Bearer token or Basic auth."""

    is_rest_client = True

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 7655,
        token: Optional[str] = None,
        username: Optional[str] = None,
        password: Optional[str] = None,
        timeout: float = 30.0,
        tls_ca_path: Optional[str] = None,
    ):
        self.host = host
        self.port = port
        self.token = token
        self.username = username
        self.password = password
        self.timeout = timeout
        # Phase B: CA bundle PEM enables HTTPS with verification.
        self.tls_ca_path = tls_ca_path

    def _authorization(self) -> Optional[str]:
        if self.token:
            return f"Bearer {self.token}"
        if self.username:
            raw = f"{self.username}:{self.password or ''}".encode()
            return "Basic " + base64.b64encode(raw).decode()
        return None

    def request(self, method: str, path: str, body: Optional[dict] = None) -> Any:
        scheme = "https" if self.tls_ca_path else "http"
        url = f"{scheme}://{self.host}:{self.port}{path}"
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(url, data=data, method=method)
        req.add_header("Content-Type", "application/json")
        auth = self._authorization()
        if auth:
            req.add_header("Authorization", auth)
        try:
            context = (
                ssl.create_default_context(cafile=self.tls_ca_path)
                if self.tls_ca_path
                else None
            )
            with urllib.request.urlopen(req, timeout=self.timeout, context=context) as response:
                return json.loads(response.read().decode())
        except urllib.error.HTTPError as error:
            payload = error.read().decode()
            try:
                parsed = json.loads(payload)
                detail = parsed.get("error", {})
                raise VaziError(
                    int(detail.get("code", 9002)),
                    detail.get("message", f"HTTP {error.code}"),
                ) from None
            except (ValueError, AttributeError):
                raise VaziError(9002, f"HTTP {error.code}: {payload}") from None

    def health(self) -> dict:
        return self.request("GET", "/v1/health")

    def metrics(self) -> dict:
        return self.request("GET", "/v1/metrics")

    def databases(self) -> dict:
        return self.request("GET", "/v1/databases")

    def schemas(self) -> dict:
        return self.request("GET", "/v1/schemas")

    def migrations(self) -> dict:
        return self.request("GET", "/v1/migrations")

    def database(self, name: Optional[str] = None) -> dict:
        """Tables/columns/indexes of the active revision. Omit name
        to use the server's only database."""
        db_name = name or self.databases()["databases"][0]["name"]
        return self.request(
            "GET", "/v1/databases/" + urllib.parse.quote(db_name, safe="")
        )

    def next_revision(self) -> int:
        """Next free schema revision for a migration manifest
        ``to_revision`` (max existing revision + 1; see
        helpers.next_revision_from_schemas). A concurrent
        DDL/migration can still take the number first — recompute
        and retry if staging then fails."""
        return next_revision_from_schemas(self.schemas())

    def create_app_user(
        self,
        username: str,
        password: str,
        role: str = "readwrite",
        grants: Sequence[dict] = (),
    ) -> dict:
        """Create a least-privilege app user + GRANTs (admin identity
        required), so the app never holds admin credentials. If a
        grant fails, the just-created user is deleted again (best
        effort). Example::

            admin.create_app_user("game_app", password, grants=[
                {"table": "players",
                 "privileges": ["SELECT", "INSERT", "UPDATE"]}])
        """
        if role not in ("admin", "readwrite", "readonly"):
            raise ValueError(f"invalid role: {role}")
        statements = app_user_grant_statements(username, grants)
        self.request(
            "POST",
            "/v1/admin/users",
            {"username": username, "password": password, "role": role},
        )
        try:
            for statement in statements:
                self.query(statement)
        except Exception:
            try:
                self.request(
                    "DELETE",
                    "/v1/admin/users/" + urllib.parse.quote(username, safe=""),
                )
            except Exception:
                pass
            raise
        return {"username": username, "role": role, "grant_statements": statements}

    def query(
        self,
        sql: str,
        params: Sequence[Any] = (),
        revision: Optional[int] = None,
    ) -> dict:
        body: dict = {"sql": sql, "params": [to_json_param(p) for p in params]}
        if revision is not None:
            body["revision"] = revision
        return self.request("POST", "/v1/query", body)

    def changes_since(
        self, since: int = 0, table: Optional[str] = None, limit: int = 100
    ) -> dict:
        query = {"since": since, "limit": limit}
        if table:
            query["table"] = table
        return self.request(
            "GET", "/v1/changes?" + urllib.parse.urlencode(query)
        )

    @staticmethod
    def _event(raw: dict) -> ChangeEvent:
        return ChangeEvent(
            seq=raw["seq"],
            commit_seq=raw.get("commit_seq", 0),
            table=raw["table"],
            op=raw["op"],
            row_id=raw.get("row_id", 0),
            pk=raw.get("pk"),
            revision=raw.get("revision"),
            row=raw.get("row", {}),
            raw=raw,
        )

    def poll_changes(
        self,
        since: int = 0,
        table: Optional[str] = None,
        interval: float = 0.25,
        max_events: Optional[int] = None,
        on_event: Optional[Callable[[ChangeEvent], bool]] = None,
    ) -> int:
        """Poll the change feed; returns the last delivered seq."""
        cursor = since
        delivered = 0
        while True:
            page = self.changes_since(cursor, table=table, limit=256)
            if not page["events"]:
                if max_events is not None and delivered >= max_events:
                    return cursor
                time.sleep(interval)
                continue
            for raw in page["events"]:
                event = self._event(raw)
                cursor = event.seq
                delivered += 1
                if on_event is not None and on_event(event) is False:
                    return cursor
                if max_events is not None and delivered >= max_events:
                    return cursor
            cursor = max(cursor, page["next_since"])

    def subscribe_changes(
        self,
        since: int = 0,
        table: Optional[str] = None,
        interval: float = 0.25,
    ) -> Iterator[ChangeEvent]:
        """Generator over change events (polling; see module docs)."""
        cursor = since
        while True:
            page = self.changes_since(cursor, table=table, limit=256)
            if not page["events"]:
                time.sleep(interval)
                continue
            for raw in page["events"]:
                event = self._event(raw)
                cursor = event.seq
                yield event
            cursor = max(cursor, page["next_since"])
