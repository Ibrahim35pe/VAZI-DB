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
import binascii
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


# --- Streaming blobs (chunked upload/download; docs/MEDIA_STORAGE.md) ---
# Memory contract: upload/download hold at most one negotiated chunk
# (default 1 MiB, server hard cap 8 MiB), never the whole blob.
DEFAULT_BLOB_CHUNK_SIZE = 1024 * 1024
MIN_BLOB_CHUNK_SIZE = 16 * 1024
MAX_BLOB_CHUNK_SIZE = 8 * 1024 * 1024


def blob_crc32(data: bytes) -> int:
    """CRC-32 (IEEE) — the per-chunk and whole-blob checksum."""
    return binascii.crc32(data) & 0xFFFFFFFF


def _crc_hex(crc: int) -> str:
    return f"{crc & 0xFFFFFFFF:08x}"


def _rechunk(source, chunk_size: int) -> Iterator[bytes]:
    """Yield exact ``chunk_size`` pieces (last may be short) from a
    file-like object (``read``), a lone bytes-like, or an iterable
    of bytes-like pieces. Holds at most one chunk plus the caller's
    current piece."""
    if hasattr(source, "read"):
        fileobj = source

        def pieces():
            while True:
                piece = fileobj.read(64 * 1024)
                if not piece:
                    return
                yield piece

        source = pieces()
    elif isinstance(source, (bytes, bytearray, memoryview)):
        source = [bytes(source)]
    pending = bytearray()
    for piece in source:
        buf = memoryview(piece)
        while len(buf) > 0:
            if not pending and len(buf) >= chunk_size:
                yield bytes(buf[:chunk_size])
                buf = buf[chunk_size:]
            else:
                take = min(chunk_size - len(pending), len(buf))
                pending += buf[:take]
                buf = buf[take:]
                if len(pending) == chunk_size:
                    yield bytes(pending)
                    pending = bytearray()
    if pending:
        yield bytes(pending)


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
        max_response_bytes: int = 512 * 1024 * 1024,
    ):
        self.host = host
        self.port = port
        self.token = token
        self.username = username
        self.password = password
        # Total per-request deadline in seconds (checked between
        # body chunks as well as passed to urlopen).
        self.timeout = timeout
        self.max_response_bytes = max_response_bytes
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
        data = json.dumps(body).encode() if body is not None else None
        status, _headers, payload = self._request_raw(
            method, path, data, {"Content-Type": "application/json"}
        )
        if status >= 400:
            try:
                parsed = json.loads(payload.decode())
                detail = parsed.get("error", {})
                raise VaziError(
                    int(detail.get("code", 9002)),
                    detail.get("message", f"HTTP {status}"),
                )
            except (ValueError, AttributeError, UnicodeDecodeError):
                raise VaziError(
                    9002, f"HTTP {status}: {payload.decode(errors='replace')}"
                ) from None
        return json.loads(payload.decode())

    def _request_raw(self, method, path, data, headers):
        """Raw binary request (blob chunks): returns
        (status, headers dict lower-cased, body bytes) without
        interpreting the status. The body is buffered whole, so use
        only for bounded payloads (blob chunks are capped at 8 MiB
        by the server)."""
        scheme = "https" if self.tls_ca_path else "http"
        url = f"{scheme}://{self.host}:{self.port}{path}"
        req = urllib.request.Request(url, data=data, method=method)
        for name, value in headers.items():
            req.add_header(name, value)
        if data is not None:
            req.add_header("Content-Length", str(len(data)))
        auth = self._authorization()
        if auth:
            req.add_header("Authorization", auth)
        context = (
            ssl.create_default_context(cafile=self.tls_ca_path)
            if self.tls_ca_path
            else None
        )
        deadline = time.monotonic() + self.timeout if self.timeout else None
        try:
            with urllib.request.urlopen(
                req, timeout=self.timeout, context=context
            ) as response:
                return (
                    response.status,
                    {k.lower(): v for k, v in response.headers.items()},
                    self._read_bounded(response, deadline),
                )
        except urllib.error.HTTPError as error:
            return (
                error.code,
                {k.lower(): v for k, v in error.headers.items()},
                self._read_bounded(error, deadline),
            )

    def _read_bounded(self, stream, deadline) -> bytes:
        """Read a response body in chunks under the total deadline
        and the max_response_bytes cap (never an unbounded
        whole-body read)."""
        declared = stream.headers.get("Content-Length")
        if declared is not None:
            try:
                if int(declared) > self.max_response_bytes:
                    raise VaziError(
                        1014,
                        f"HTTP response body of {declared} bytes exceeds "
                        f"client bound {self.max_response_bytes}",
                    )
            except ValueError:
                pass
        chunks = []
        received = 0
        while True:
            if deadline is not None and time.monotonic() > deadline:
                raise VaziError(9001, "REST request timed out (total deadline exceeded)")
            # read1 returns available bytes without waiting to
            # fill the buffer, so the deadline check above runs
            # between trickled pieces.
            read_chunk = getattr(stream, "read1", stream.read)
            chunk = read_chunk(64 * 1024)
            if not chunk:
                break
            received += len(chunk)
            if received > self.max_response_bytes:
                raise VaziError(
                    1014,
                    f"HTTP response body exceeds client bound "
                    f"{self.max_response_bytes} bytes",
                )
            chunks.append(chunk)
        return b"".join(chunks)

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

    # --- Streaming blobs ---
    # A committed blob is referenced by id; store the id in a row.
    # No transaction spans blob commit + row insert: upload first,
    # then insert the row referencing the id.

    def _blob_call(self, method, path, data=None, headers=None):
        """One blob HTTP call with bounded 429 retries (Retry-After,
        capped at 65 s, 3 attempts). Raises VaziError on >= 400."""
        attempt = 0
        while True:
            attempt += 1
            status, resp_headers, payload = self._request_raw(
                method, path, data, headers or {}
            )
            if status == 429 and attempt < 3:
                try:
                    wait = min(float(resp_headers.get("retry-after", 5)), 65)
                except ValueError:
                    wait = 5
                time.sleep(wait)
                continue
            if status >= 400:
                try:
                    detail = json.loads(payload.decode()).get("error", {})
                    raise VaziError(
                        int(detail.get("code", 9002)),
                        detail.get("message", f"HTTP {status}"),
                    )
                except (ValueError, AttributeError, UnicodeDecodeError):
                    raise VaziError(
                        9002,
                        f"HTTP {status}: {payload.decode(errors='replace')}",
                    ) from None
            return status, resp_headers, payload

    def _blob_json(self, method, path, body=None):
        data = json.dumps(body).encode() if body is not None else None
        _status, _headers, payload = self._blob_call(
            method, path, data, {"Content-Type": "application/json"}
        )
        return json.loads(payload.decode())

    def begin_blob_upload(
        self,
        name: Optional[str] = None,
        content_type: Optional[str] = None,
        chunk_size: Optional[int] = None,
        expected_size: Optional[int] = None,
    ) -> dict:
        """Begin a chunked upload session; returns session metadata
        (upload_id, blob_id, chunk_size, ...). Drive it with
        put_blob_chunk/commit_blob_upload/abort_blob_upload, use
        begin_blob_writer(), or upload_blob() for the whole flow."""
        if chunk_size is not None and not (
            MIN_BLOB_CHUNK_SIZE <= chunk_size <= MAX_BLOB_CHUNK_SIZE
        ):
            raise ValueError(
                f"chunk_size must be {MIN_BLOB_CHUNK_SIZE}.."
                f"{MAX_BLOB_CHUNK_SIZE}, got {chunk_size}"
            )
        body = {}
        if name is not None:
            body["name"] = name
        if content_type is not None:
            body["content_type"] = content_type
        if chunk_size is not None:
            body["chunk_size"] = chunk_size
        if expected_size is not None:
            body["expected_size"] = expected_size
        return self._blob_json("POST", "/v1/blobs/uploads", body)

    def blob_upload_status(self, upload_id: str) -> dict:
        return self._blob_json("GET", f"/v1/blobs/uploads/{upload_id}")

    def put_blob_chunk(self, upload_id: str, index: int, chunk: bytes) -> dict:
        """PUT one sequential chunk (<= session chunk_size).
        Retrying the most recent chunk with identical bytes is
        idempotent."""
        data = bytes(chunk)
        _status, _headers, payload = self._blob_call(
            "PUT",
            f"/v1/blobs/uploads/{upload_id}/chunks/{index}",
            data,
            {
                "Content-Type": "application/octet-stream",
                "X-Vazi-Chunk-Crc32": _crc_hex(blob_crc32(data)),
            },
        )
        return json.loads(payload.decode())

    def commit_blob_upload(
        self, upload_id: str, expected_crc32: Optional[int] = None
    ) -> dict:
        body = {}
        if expected_crc32 is not None:
            body["expected_crc32"] = _crc_hex(expected_crc32)
        return self._blob_json(
            "POST", f"/v1/blobs/uploads/{upload_id}/commit", body
        )

    def abort_blob_upload(self, upload_id: str) -> dict:
        return self._blob_json("DELETE", f"/v1/blobs/uploads/{upload_id}")

    def begin_blob_writer(self, **options) -> "BlobWriter":
        """A file-like writer buffering at most one chunk; close()
        commits, abort() discards. See BlobWriter."""
        return BlobWriter(self, self.begin_blob_upload(**options))

    def upload_blob(self, source, **options) -> dict:
        """Upload from a file-like object, an iterable of bytes
        pieces, or lone bytes, rechunked to the negotiated chunk
        size. Holds at most one chunk (+ the caller's current
        piece). On error the session is aborted best-effort.
        Returns the committed blob metadata."""
        session = self.begin_blob_upload(**options)
        crc = 0
        try:
            for index, chunk in enumerate(
                _rechunk(source, session["chunk_size"])
            ):
                crc = binascii.crc32(chunk, crc)
                self.put_blob_chunk(session["upload_id"], index, chunk)
            return self.commit_blob_upload(
                session["upload_id"], crc & 0xFFFFFFFF
            )
        except Exception:
            try:
                self.abort_blob_upload(session["upload_id"])
            except Exception:
                pass
            raise

    def blob_meta(self, blob_id: str) -> dict:
        return self._blob_json("GET", f"/v1/blobs/{blob_id}")

    def list_blobs(self, limit: int = 100) -> list:
        return self._blob_json("GET", f"/v1/blobs?limit={limit}")["blobs"]

    def delete_blob(self, blob_id: str) -> dict:
        return self._blob_json("DELETE", f"/v1/blobs/{blob_id}")

    def blob_range(self, blob_id: str, start: int, end_inclusive: int) -> bytes:
        """One bounded byte range (span <= MAX_BLOB_CHUNK_SIZE)."""
        _status, _headers, payload = self._blob_call(
            "GET",
            f"/v1/blobs/{blob_id}",
            None,
            {"Range": f"bytes={start}-{end_inclusive}"},
        )
        return payload

    def download_blob_chunks(self, blob_id: str) -> Iterator[bytes]:
        """Yield a blob chunk by chunk (each <= chunk_size).
        Per-chunk CRC-32 is verified as chunks arrive; the
        whole-blob CRC-32 is verified after the last chunk, so
        consume the generator fully for that guarantee (a mismatch
        raises after the final yield)."""
        meta = self.blob_meta(blob_id)
        crc = 0
        for index in range(meta["chunk_count"]):
            _status, headers, payload = self._blob_call(
                "GET", f"/v1/blobs/{blob_id}/chunks/{index}"
            )
            declared = headers.get("x-vazi-chunk-crc32")
            actual = _crc_hex(blob_crc32(payload))
            if declared and declared != actual:
                raise VaziError(
                    2003,
                    f"blob {blob_id} chunk {index} crc32 mismatch in "
                    f"transit: header {declared} but body hashes to {actual}",
                )
            crc = binascii.crc32(payload, crc)
            yield payload
        whole = _crc_hex(crc & 0xFFFFFFFF)
        if whole != meta["crc32"]:
            raise VaziError(
                2003,
                f"blob {blob_id} whole-blob crc32 mismatch: metadata "
                f"{meta['crc32']} but downloaded data hashes to {whole}",
            )

    def blob_reader(self, blob_id: str) -> "BlobReader":
        """A file-like reader over the blob, one chunk at a time."""
        return BlobReader(self, blob_id)


class BlobWriter:
    """File-like chunked upload writer: buffers at most one chunk,
    PUTs each full chunk as it fills. ``close()`` flushes the tail
    and commits (returning via ``meta``); ``abort()`` discards.
    As a context manager, clean exit commits and an exception
    aborts. Dropping without closing leaves the session to expire
    server-side (default 1 h)."""

    def __init__(self, client: RestClient, session: dict):
        self.client = client
        self.session = session
        self.upload_id = session["upload_id"]
        self.blob_id = session["blob_id"]
        self.chunk_size = session["chunk_size"]
        self.meta: Optional[dict] = None
        self._buffer = bytearray()
        self._next_chunk = 0
        self._crc = 0
        self._finished = False

    def write(self, data: bytes) -> int:
        if self._finished:
            raise ValueError("write to finished BlobWriter")
        view = memoryview(data)
        self._crc = binascii.crc32(view, self._crc)
        written = len(view)
        while len(view) > 0:
            take = min(self.chunk_size - len(self._buffer), len(view))
            self._buffer += view[:take]
            view = view[take:]
            if len(self._buffer) == self.chunk_size:
                self._put_buffered()
        return written

    def _put_buffered(self):
        if not self._buffer:
            return
        self.client.put_blob_chunk(
            self.upload_id, self._next_chunk, bytes(self._buffer)
        )
        self._next_chunk += 1
        self._buffer = bytearray()

    def flush(self):
        # Only full chunks are sent eagerly; a partial tail stays
        # buffered until close() so chunk boundaries stay aligned
        # (the server treats a short chunk as final).
        pass

    def close(self) -> dict:
        if self._finished:
            return self.meta
        self._put_buffered()
        self.meta = self.client.commit_blob_upload(
            self.upload_id, self._crc & 0xFFFFFFFF
        )
        self._finished = True
        return self.meta

    def abort(self):
        if self._finished:
            return
        self.client.abort_blob_upload(self.upload_id)
        self._finished = True

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        if exc_type is None:
            self.close()
        else:
            try:
                self.abort()
            except Exception:
                pass
        return False


class BlobReader:
    """File-like reader over a blob, holding at most one chunk.
    ``read(n)`` returns at most ``n`` bytes (fetching chunks as
    needed); ``read()`` with no size reads to EOF and therefore
    materialises the remainder — pass a size for large blobs.
    Whole-blob CRC-32 is verified at EOF (raises VaziError)."""

    def __init__(self, client: RestClient, blob_id: str):
        self.client = client
        self.blob_id = blob_id
        self._chunks = client.download_blob_chunks(blob_id)
        self._buffer = b""
        self._pos = 0
        self._eof = False

    def readable(self):
        return True

    def seekable(self):
        return False

    def read(self, size: int = -1) -> bytes:
        if size is None or size < 0:
            parts = []
            while True:
                piece = self.read(64 * 1024)
                if not piece:
                    return b"".join(parts)
                parts.append(piece)
        if size == 0:
            return b""
        out = bytearray()
        while len(out) < size:
            if self._pos >= len(self._buffer):
                if self._eof:
                    break
                try:
                    self._buffer = next(self._chunks)
                except StopIteration:
                    self._eof = True
                    break
                self._pos = 0
                if not self._buffer:
                    continue
            take = min(size - len(out), len(self._buffer) - self._pos)
            out += self._buffer[self._pos:self._pos + take]
            self._pos += take
        return bytes(out)

    def readinto(self, b) -> int:
        data = self.read(len(b))
        b[:len(data)] = data
        return len(data)

    def close(self):
        self._chunks.close()
        self._eof = True

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False
