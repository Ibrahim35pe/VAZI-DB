"""VZP/1 client (stdlib socket only)."""

from __future__ import annotations

import binascii
import socket
import ssl
import struct
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, List, Optional, Sequence

from .values import decode_value, encode_value

MAGIC = b"EVP1"
PROTOCOL_VERSION = 1
DEFAULT_MAX_FRAME = 160 * 1024 * 1024

HELLO, AUTH, QUERY, PREPARE, EXECUTE, BEGIN, COMMIT, ROLLBACK, PING, BYE, CLOSE_PREPARED = range(1, 12)
HELLO_OK, AUTH_OK, RESULT_BEGIN, ROW_BATCH, RESULT_END, PREPARED, OK, PONG, ERROR, BYE_OK = range(101, 111)
ROLE_NAMES = {1: "admin", 2: "readwrite", 3: "readonly"}


class VaziError(Exception):
    """Error with the stable VAZI numeric code."""

    def __init__(self, code: int, message: str):
        super().__init__(f"[VAZI-{code}] {message}")
        self.code = code
        self.message = message


class VaziTimeoutError(VaziError):
    """Client-side statement timeout. The server has no statement
    cancellation API, so this only stops the client waiting: the
    connection is discarded and the statement may still execute
    server-side. ``client_side`` is always True."""

    client_side = True

    def __init__(self, message: str):
        super().__init__(0, message)
        self.code = "CLIENT_TIMEOUT"


@dataclass
class ConnectOptions:
    host: str = "127.0.0.1"
    port: int = 7654
    database: Optional[str] = None
    username: Optional[str] = None
    password: Optional[str] = None
    schema_revision: Optional[int] = None  # pin; None = active head
    client_name: str = "vazi-python"
    client_version: str = "3.0.0"
    allow_retired: bool = False
    max_frame: int = DEFAULT_MAX_FRAME
    timeout: Optional[float] = 10.0
    # Phase B TLS: CA bundle PEM path enables TLS with verification
    # (for the server's self-signed dev cert, pass its cert.pem).
    # There is no insecure/skip-verify option.
    tls_ca_path: Optional[str] = None
    tls_server_name: Optional[str] = None


@dataclass
class QueryResult:
    columns: List[str] = field(default_factory=list)
    rows: List[list] = field(default_factory=list)
    rows_affected: int = 0
    message: str = ""
    pinned_revision: Optional[int] = None


class _Writer:
    def __init__(self):
        self.buf = bytearray()

    def u8(self, v):
        self.buf.append(v)
        return self

    def boolean(self, v):
        return self.u8(1 if v else 0)

    def u16(self, v):
        self.buf += struct.pack(">H", v)
        return self

    def u32(self, v):
        self.buf += struct.pack(">I", v)
        return self

    def u64(self, v):
        self.buf += struct.pack(">Q", v)
        return self

    def bytes(self, b):
        self.u32(len(b))
        self.buf += b
        return self

    def string(self, s):
        return self.bytes(s.encode("utf-8"))

    def opt_u64(self, v):
        if v is None:
            return self.boolean(False)
        self.boolean(True)
        return self.u64(v)

    def values(self, vs):
        self.u32(len(vs))
        for v in vs:
            self.bytes(encode_value(v))
        return self

    def build(self):
        return bytes(self.buf)


class _Reader:
    def __init__(self, buf: bytes):
        self.buf = buf
        self.pos = 0

    def take(self, n: int) -> bytes:
        if self.pos + n > len(self.buf):
            raise VaziError(1012, "truncated message payload")
        s = self.buf[self.pos : self.pos + n]
        self.pos += n
        return s

    def u8(self):
        return self.take(1)[0]

    def boolean(self):
        v = self.u8()
        if v > 1:
            raise VaziError(1012, f"invalid bool byte {v}")
        return v == 1

    def u16(self):
        return struct.unpack(">H", self.take(2))[0]

    def u32(self):
        return struct.unpack(">I", self.take(4))[0]

    def u64(self):
        return struct.unpack(">Q", self.take(8))[0]

    def bytes(self):
        return self.take(self.u32())

    def string(self):
        return self.bytes().decode("utf-8")

    def opt_u64(self):
        return self.u64() if self.boolean() else None

    def values(self):
        return [decode_value(self.bytes()) for _ in range(self.u32())]

    def finish(self):
        if self.pos != len(self.buf):
            raise VaziError(1012, "trailing bytes in message payload")


def _encode_frame(msg_type: int, payload: bytes) -> bytes:
    header = MAGIC + bytes([PROTOCOL_VERSION, msg_type, 0, 0]) + struct.pack(">I", len(payload))
    body = header + payload
    crc = binascii.crc32(body) & 0xFFFFFFFF
    return body + struct.pack(">I", crc)


class PreparedStatement:
    def __init__(self, client: "VaziClient", stmt_id: int, param_count: int, sql: str):
        self._client = client
        self.id = stmt_id
        self.param_count = param_count
        self.sql = sql

    def execute(self, params: Sequence[Any] = ()) -> QueryResult:
        return self._client._execute_prepared(self.id, params)

    def close(self) -> None:
        self._client._close_prepared(self.id)


class VaziClient:
    """One VZP/1 connection = one pinned session (revision + lease + txn)."""

    def __init__(self, sock: socket.socket, options: ConnectOptions):
        self._sock = sock
        self._options = options
        self._max_frame = options.max_frame
        self._lock = threading.Lock()
        self._closed = False
        self.database: Optional[str] = None
        self.server_name: Optional[str] = None
        self.server_version: Optional[str] = None
        self.negotiated_version: Optional[int] = None
        self.active_revision: Optional[int] = None
        self.username: Optional[str] = None
        self.role: Optional[str] = None
        self.pinned_revision: Optional[int] = None
        self.lease_id: Optional[int] = None
        self.in_transaction = False

    @classmethod
    def connect(cls, options: Optional[ConnectOptions] = None, **kwargs) -> "VaziClient":
        if options is None:
            options = ConnectOptions(**kwargs)
        sock = socket.create_connection((options.host, options.port), timeout=options.timeout)
        sock.settimeout(options.timeout)
        if options.tls_ca_path:
            context = ssl.create_default_context(cafile=options.tls_ca_path)
            sock = context.wrap_socket(
                sock, server_hostname=options.tls_server_name or options.host
            )
        client = cls(sock, options)
        try:
            hello = (
                _Writer()
                .u16(1)
                .u16(1)
                .string(options.database or "")
                .opt_u64(options.schema_revision)
                .string(options.client_name)
                .string(options.client_version)
                .boolean(options.allow_retired)
                .build()
            )
            frame = client._request(HELLO, hello, [HELLO_OK])
            r = _Reader(frame)
            client.negotiated_version = r.u16()
            client.server_name = r.string()
            client.server_version = r.string()
            client.database = r.string()
            client.active_revision = r.opt_u64()
            auth_required = r.boolean()
            client._max_frame = min(client._max_frame, r.u32())
            pinned = r.opt_u64()
            lease = r.opt_u64()
            role_code = r.u8()
            r.finish()
            if auth_required:
                if not options.username:
                    raise VaziError(1010, "server requires AUTH but no username was given")
                auth = _Writer().string(options.username).string(options.password or "").build()
                frame = client._request(AUTH, auth, [AUTH_OK])
                r = _Reader(frame)
                client.username = r.string()
                client.role = ROLE_NAMES.get(r.u8())
                client.pinned_revision = r.opt_u64()
                client.lease_id = r.opt_u64()
                r.finish()
            else:
                client.username = "anonymous"
                client.role = ROLE_NAMES.get(role_code)
                client.pinned_revision = pinned
                client.lease_id = lease
            return client
        except Exception:
            sock.close()
            raise

    # -- framing ---------------------------------------------------------
    def _read_exact(self, n: int) -> bytes:
        chunks = []
        remaining = n
        while remaining > 0:
            chunk = self._sock.recv(remaining)
            if not chunk:
                raise VaziError(1012, "connection closed by server")
            chunks.append(chunk)
            remaining -= len(chunk)
        return b"".join(chunks)

    def _read_frame(self):
        header = self._read_exact(12)
        if header[0:4] != MAGIC:
            raise VaziError(1012, "bad frame magic (not VZP/1)")
        if header[4] != PROTOCOL_VERSION:
            raise VaziError(1004, f"unsupported VZP frame version {header[4]}")
        msg_type = header[5]
        (length,) = struct.unpack(">I", header[8:12])
        if length > self._max_frame:
            raise VaziError(1012, f"frame payload {length} exceeds max_frame {self._max_frame}")
        payload = self._read_exact(length)
        (expected_crc,) = struct.unpack(">I", self._read_exact(4))
        if binascii.crc32(header + payload) & 0xFFFFFFFF != expected_crc:
            raise VaziError(1012, "frame CRC32 mismatch")
        return msg_type, payload

    def _expect(self, types):
        msg_type, payload = self._read_frame()
        if msg_type == ERROR:
            r = _Reader(payload)
            code = r.u32()
            message = r.string()
            raise VaziError(code, message)
        if msg_type not in types:
            raise VaziError(1012, f"unexpected message type {msg_type} (expected {types})")
        return payload

    def _request(self, msg_type, payload, expected):
        if self._closed:
            raise VaziError(1012, "client is closed")
        self._sock.sendall(_encode_frame(msg_type, payload))
        return self._expect(expected)

    def _read_result(self) -> QueryResult:
        r = _Reader(self._expect([RESULT_BEGIN]))
        columns = [r.string() for _ in range(r.u32())]
        r.finish()
        rows = []
        while True:
            msg_type, payload = self._read_frame()
            if msg_type == ERROR:
                er = _Reader(payload)
                raise VaziError(er.u32(), er.string())
            fr = _Reader(payload)
            if msg_type == ROW_BATCH:
                for _ in range(fr.u32()):
                    rows.append(fr.values())
                fr.finish()
            elif msg_type == RESULT_END:
                rows_affected = fr.u64()
                message = fr.string()
                total_rows = fr.u64()
                pinned = fr.opt_u64()
                fr.finish()
                if total_rows != len(rows):
                    raise VaziError(
                        1012,
                        f"result row count mismatch: streamed {len(rows)}, RESULT_END says {total_rows}",
                    )
                if pinned is not None:
                    self.pinned_revision = pinned
                return QueryResult(columns, rows, rows_affected, message, pinned)
            else:
                raise VaziError(1012, f"unexpected message type {msg_type} in result stream")

    def _ok(self, msg_type, payload):
        r = _Reader(self._request(msg_type, payload, [OK]))
        message = r.string()
        rows_affected = r.u64()
        pinned = r.opt_u64()
        self.in_transaction = r.boolean()
        r.finish()
        if pinned is not None:
            self.pinned_revision = pinned
        return message, rows_affected

    # -- public API --------------------------------------------------------
    def query(
        self,
        sql: str,
        params: Sequence[Any] = (),
        timeout: Optional[float] = None,
    ) -> QueryResult:
        """Run SQL with typed parameters (? / $1 placeholders).

        ``timeout`` (seconds) is client-side only: the server has no
        statement cancellation, so on timeout the connection is
        discarded (protocol state unknowable), VaziTimeoutError is
        raised, and the statement may still execute server-side.
        Reconnect to continue.
        """
        with self._lock:
            payload = _Writer().string(sql).values(list(params)).build()
            if self._closed:
                raise VaziError(1012, "client is closed")
            if timeout is not None:
                self._sock.settimeout(timeout)
            try:
                self._sock.sendall(_encode_frame(QUERY, payload))
                return self._read_result()
            except (TimeoutError, socket.timeout) as error:
                self._closed = True
                try:
                    self._sock.close()
                except Exception:
                    pass
                raise VaziTimeoutError(
                    f"client-side timeout after {timeout}s; connection "
                    "discarded, the server has no statement cancellation "
                    "so the statement may still execute"
                ) from error
            finally:
                if timeout is not None and not self._closed:
                    self._sock.settimeout(self._options.timeout)

    def prepare(self, sql: str) -> PreparedStatement:
        with self._lock:
            frame = self._request(PREPARE, _Writer().string(sql).build(), [PREPARED])
            r = _Reader(frame)
            stmt_id = r.u64()
            param_count = r.u32()
            r.finish()
            return PreparedStatement(self, stmt_id, param_count, sql)

    def _execute_prepared(self, stmt_id: int, params: Sequence[Any]) -> QueryResult:
        with self._lock:
            payload = _Writer().u64(stmt_id).values(list(params)).build()
            self._sock.sendall(_encode_frame(EXECUTE, payload))
            return self._read_result()

    def _close_prepared(self, stmt_id: int) -> None:
        with self._lock:
            self._ok(CLOSE_PREPARED, _Writer().u64(stmt_id).build())

    def begin(self, isolation: str = "default") -> None:
        codes = {"default": 0, "read_committed": 1, "repeatable_read": 2, "serializable": 3}
        if isolation not in codes:
            raise VaziError(1001, f"unknown isolation: {isolation}")
        with self._lock:
            self._ok(BEGIN, bytes([codes[isolation]]))

    def commit(self) -> None:
        with self._lock:
            self._ok(COMMIT, b"")

    def rollback(self) -> None:
        with self._lock:
            self._ok(ROLLBACK, b"")

    def transaction(self, fn: Callable[["VaziClient"], Any], isolation: str = "default"):
        """Run fn(client) in a transaction: commit on success, rollback on error."""
        self.begin(isolation)
        try:
            result = fn(self)
        except Exception:
            try:
                self.rollback()
            except Exception:
                pass
            raise
        self.commit()
        return result

    def ping(self) -> None:
        """Heartbeat: renews the session lease server-side."""
        nonce = int(time.time() * 1_000_000)
        with self._lock:
            frame = self._request(PING, _Writer().u64(nonce).build(), [PONG])
            r = _Reader(frame)
            echoed = r.u64()
            pinned = r.opt_u64()
            lease = r.opt_u64()
            r.finish()
            if echoed != nonce:
                raise VaziError(1012, "PONG nonce mismatch")
            if pinned is not None:
                self.pinned_revision = pinned
            if lease is not None:
                self.lease_id = lease

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            self._sock.sendall(_encode_frame(BYE, b""))
            self._sock.settimeout(1.0)
            self._read_frame()
        except Exception:
            pass
        finally:
            self._sock.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False
