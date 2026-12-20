"""Phase C WebSocket change-feed client for the Python SDK (RFC 6455,
stdlib only). Plain ws:// only — for wss:// use the REST poll client
with TLS; stated, not hidden.

    from vazi import ChangeFeedClient
    feed = ChangeFeedClient.connect("127.0.0.1", 7655, token)
    resume = feed.subscribe_changes(table="items")
    event = feed.next_event(timeout=5)

Delivery is at-least-once with resume: pass since=<last seq processed>
to replay anything missed.
"""

import base64
import hashlib
import json
import os
import socket
import struct
import time

from .client import VaziError
from .rest import ChangeEvent

_GUID = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


class ChangeFeedClient:
    def __init__(self, sock):
        self._sock = sock
        self._buf = b""
        self._buffered = []

    @classmethod
    def connect(cls, host, port, token, timeout=10.0):
        sock = socket.create_connection((host, port), timeout=timeout)
        sock.settimeout(timeout)
        key = base64.b64encode(os.urandom(16)).decode()
        request = (
            f"GET /v1/ws HTTP/1.1\r\nHost: {host}:{port}\r\n"
            "Upgrade: websocket\r\nConnection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n"
            f"Authorization: Bearer {token}\r\n\r\n"
        )
        sock.sendall(request.encode())
        head = b""
        while b"\r\n\r\n" not in head:
            chunk = sock.recv(4096)
            if not chunk:
                sock.close()
                raise VaziError(1012, "websocket handshake: connection closed")
            head += chunk
            if len(head) > 16384:
                sock.close()
                raise VaziError(1012, "websocket handshake: response head too large")
        head_text, _, rest = head.partition(b"\r\n\r\n")
        lines = head_text.decode("latin-1").split("\r\n")
        if not lines[0].startswith("HTTP/1.1 101"):
            sock.close()
            raise VaziError(1012, f"websocket handshake rejected: {lines[0]}")
        expected = base64.b64encode(
            hashlib.sha1(key.encode() + _GUID).digest()
        ).decode()
        accept = None
        for line in lines[1:]:
            if line.lower().startswith("sec-websocket-accept:"):
                accept = line.split(":", 1)[1].strip()
        if accept != expected:
            sock.close()
            raise VaziError(1012, "websocket handshake: bad Sec-WebSocket-Accept")
        client = cls(sock)
        client._buf = rest
        return client

    def subscribe_changes(self, table=None, since=None, timeout=10.0):
        """Subscribe; returns the server's resume token."""
        message = {"type": "subscribe", "channel": "changes"}
        if table is not None:
            message["table"] = table
        if since is not None:
            message["since"] = since
        self._send_text(json.dumps(message))
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise VaziError(1012, "no subscribed reply from server")
            msg = self._next_message(remaining)
            if msg is None:
                raise VaziError(1012, "no subscribed reply from server")
            if msg.get("type") == "subscribed":
                return msg.get("resume_token", 0)
            if msg.get("type") == "error":
                raise VaziError(1012, f"subscribe rejected: {msg}")
            self._buffered.append(msg)

    def next_event(self, timeout=5.0):
        """Next ChangeEvent, or None on timeout."""
        deadline = time.monotonic() + timeout
        while True:
            for i, msg in enumerate(self._buffered):
                if msg.get("type") == "change":
                    del self._buffered[i]
                    return _to_event(msg)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            msg = self._next_message(remaining)
            if msg is None:
                return None
            if msg.get("type") == "change":
                return _to_event(msg)
            if msg.get("type") == "error":
                raise VaziError(1012, f"change feed error: {msg}")
            # pong / migration / server notices: skip.

    def ping(self):
        self._send_text('{"type":"ping"}')

    def close(self):
        try:
            self._send_frame(0x8, b"")
        except OSError:
            pass
        self._sock.close()

    # -- framing ---------------------------------------------------------
    def _send_text(self, text):
        self._send_frame(0x1, text.encode())

    def _send_frame(self, opcode, payload):
        mask = os.urandom(4)
        head = bytearray([0x80 | opcode])
        if len(payload) < 126:
            head.append(0x80 | len(payload))
        elif len(payload) <= 0xFFFF:
            head.append(0x80 | 126)
            head += struct.pack(">H", len(payload))
        else:
            head.append(0x80 | 127)
            head += struct.pack(">Q", len(payload))
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        self._sock.sendall(bytes(head) + mask + masked)

    def _read_exact(self, n, deadline):
        while len(self._buf) < n:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            self._sock.settimeout(remaining)
            try:
                chunk = self._sock.recv(65536)
            except (socket.timeout, TimeoutError):
                return None
            if not chunk:
                raise VaziError(1012, "websocket closed by server")
            self._buf += chunk
        out, self._buf = self._buf[:n], self._buf[n:]
        return out

    def _next_message(self, timeout):
        deadline = time.monotonic() + timeout
        assembled = b""
        while True:
            head = self._read_exact(2, deadline)
            if head is None:
                return None
            fin = head[0] & 0x80
            opcode = head[0] & 0x0F
            masked = head[1] & 0x80
            length = head[1] & 0x7F
            if length == 126:
                raw = self._read_exact(2, deadline)
                if raw is None:
                    return None
                length = struct.unpack(">H", raw)[0]
            elif length == 127:
                raw = self._read_exact(8, deadline)
                if raw is None:
                    return None
                length = struct.unpack(">Q", raw)[0]
            if length > 160 * 1024 * 1024:
                raise VaziError(1012, "websocket frame too large")
            mask = self._read_exact(4, deadline) if masked else None
            payload = self._read_exact(length, deadline) if length else b""
            if payload is None:
                return None
            if masked:
                payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
            if opcode == 0x8:
                raise VaziError(1012, "websocket closed by server")
            if opcode == 0x9:
                self._send_frame(0xA, payload)
                continue
            if opcode == 0xA:
                continue
            if opcode in (0x0, 0x1, 0x2):
                assembled += payload
                if fin:
                    return json.loads(assembled.decode("utf-8"))


def _to_event(message):
    event = message.get("event", message)
    return ChangeEvent(
        seq=event.get("seq", 0),
        commit_seq=event.get("commit_seq", 0),
        table=event.get("table", ""),
        op=event.get("op", ""),
        row_id=event.get("row_id", 0),
        pk=event.get("pk"),
        revision=event.get("revision"),
        row=event.get("row"),
        raw=event,
    )
