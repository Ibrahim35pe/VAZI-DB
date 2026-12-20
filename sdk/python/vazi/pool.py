"""Phase C connection pool for the Python SDK (mirrors the Rust pool).

    from vazi import Pool, ConnectOptions
    pool = Pool(ConnectOptions(host="127.0.0.1", port=7654,
                               username="admin", password="…"), max_size=8)
    with pool.acquire() as conn:
        rows = conn.query("SELECT 1")

Semantics: at most ``max_size`` live connections; ``acquire`` blocks up
to ``acquire_timeout`` seconds when exhausted, then raises. Idle
connections are PING-validated on checkout (dead ones replaced). A
connection returned mid-transaction is rolled back before reuse;
``conn.discard()`` drops a suspect connection instead of returning it.
Thread-safe.
"""

import threading
import time

from .client import ConnectOptions, VaziClient, VaziError


class Pool:
    def __init__(
        self,
        options: ConnectOptions,
        max_size: int = 8,
        acquire_timeout: float = 10.0,
        validate_on_checkout: bool = True,
    ):
        self._options = options
        self._max_size = max_size
        self._acquire_timeout = acquire_timeout
        self._validate = validate_on_checkout
        self._cond = threading.Condition()
        self._idle = []
        self._live = 0
        self._closed = False

    def acquire(self) -> "PooledClient":
        deadline = time.monotonic() + self._acquire_timeout
        while True:
            with self._cond:
                while True:
                    if self._closed:
                        raise VaziError(1012, "connection pool is closed")
                    if self._idle:
                        client = self._idle.pop()
                        break
                    if self._live < self._max_size:
                        self._live += 1
                        client = None  # create outside the lock
                        break
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise VaziError(
                            1012,
                            f"connection pool exhausted (max_size={self._max_size}); "
                            "acquire timed out",
                        )
                    self._cond.wait(remaining)
            if client is None:
                try:
                    client = VaziClient.connect(self._options)
                except Exception:
                    self._release_slot()
                    raise
            if self._validate:
                try:
                    client.ping()
                except Exception:
                    try:
                        client.close()
                    except Exception:
                        pass
                    self._release_slot()
                    if time.monotonic() >= deadline:
                        raise VaziError(
                            1012, "connection pool: only dead connections available"
                        )
                    continue
            return PooledClient(self, client)

    def _release_slot(self):
        with self._cond:
            self._live = max(0, self._live - 1)
            self._cond.notify()

    def _return(self, client, discard):
        if not discard and client.in_transaction:
            try:
                client.rollback()
            except Exception:
                discard = True
        with self._cond:
            if discard or self._closed:
                self._live = max(0, self._live - 1)
                close = True
            else:
                self._idle.append(client)
                close = False
            self._cond.notify()
        if close:
            try:
                client.close()
            except Exception:
                pass

    def stats(self):
        """(idle, live) counts, for tests/monitoring."""
        with self._cond:
            return len(self._idle), self._live

    def close(self):
        with self._cond:
            self._closed = True
            idle, self._idle = self._idle, []
            self._live = max(0, self._live - len(idle))
            self._cond.notify_all()
        for client in idle:
            try:
                client.close()
            except Exception:
                pass


class PooledClient:
    """Proxy for VaziClient; returns the connection on close()/exit."""

    def __init__(self, pool: Pool, client: VaziClient):
        self._pool = pool
        self._client = client
        self._discard = False
        self._returned = False

    def __getattr__(self, name):
        return getattr(self._client, name)

    def discard(self):
        self._discard = True

    def close(self):
        if not self._returned:
            self._returned = True
            self._pool._return(self._client, self._discard)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False
