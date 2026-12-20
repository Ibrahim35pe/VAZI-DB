"""Vazi DB-API 2.0 (PEP 249) module over the REST client — Phase 9.

Status: implemented and unit-tested against a real server in
sdk/python/tests (test_5_dbapi). It is the foundation the SQLAlchemy
dialect in this directory builds on; SQLAlchemy itself is NOT
installed on the build machine, so the dialect is UNTESTED while
this DBAPI layer is tested.

paramstyle = "qmark" (? placeholders, matching VAZI SQL).
Transactions map to REST transactions; autocommit by default.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "sdk" / "python"))

from vazi import RestClient  # noqa: E402
from vazi.client import VaziError  # noqa: E402

apilevel = "2.0"
threadsafety = 1
paramstyle = "qmark"


class Error(Exception):
    pass


class InterfaceError(Error):
    pass


class DatabaseError(Error):
    pass


class DataError(DatabaseError):
    pass


class OperationalError(DatabaseError):
    pass


class IntegrityError(DatabaseError):
    pass


class InternalError(DatabaseError):
    pass


class ProgrammingError(DatabaseError):
    pass


class NotSupportedError(DatabaseError):
    pass


def _wrap(error: VaziError) -> DatabaseError:
    if error.code in (4001, 6004):
        return IntegrityError(str(error))
    if error.code in (6001, 6002, 6003):
        return ProgrammingError(str(error))
    return OperationalError(str(error))


class Cursor:
    def __init__(self, connection: "Connection"):
        self.connection = connection
        self.description = None
        self.rowcount = -1
        self.arraysize = 1
        self._rows = []
        self._index = 0

    def execute(self, operation, parameters=None):
        params = list(parameters or ())
        try:
            if self.connection._txn is not None:
                result = self.connection._txn_query(operation, params)
            else:
                result = self.connection._rest.query(
                    operation, params, revision=self.connection._revision
                )
        except VaziError as error:
            raise _wrap(error) from None
        columns = result.get("columns", [])
        self.description = (
            [(name, None, None, None, None, None, None) for name in columns]
            if columns
            else None
        )
        self._rows = [tuple(row) for row in result.get("rows", [])]
        self._index = 0
        self.rowcount = (
            len(self._rows) if columns else result.get("rows_affected", -1)
        )
        return self

    def executemany(self, operation, seq_of_parameters):
        total = 0
        for parameters in seq_of_parameters:
            self.execute(operation, parameters)
            total += max(self.rowcount, 0)
        self.rowcount = total
        return self

    def fetchone(self):
        if self._index >= len(self._rows):
            return None
        row = self._rows[self._index]
        self._index += 1
        return row

    def fetchmany(self, size=None):
        size = size or self.arraysize
        rows = self._rows[self._index : self._index + size]
        self._index += len(rows)
        return rows

    def fetchall(self):
        rows = self._rows[self._index :]
        self._index = len(self._rows)
        return rows

    def close(self):
        self._rows = []

    def __iter__(self):
        return self

    def __next__(self):
        row = self.fetchone()
        if row is None:
            raise StopIteration
        return row


class Connection:
    def __init__(self, rest: RestClient, revision=None):
        self._rest = rest
        self._revision = revision
        self._txn = None
        self._closed = False

    def cursor(self) -> Cursor:
        if self._closed:
            raise InterfaceError("connection is closed")
        return Cursor(self)

    def _begin(self):
        body = {}
        if self._revision is not None:
            body["revision"] = self._revision
        self._txn = self._rest.request("POST", "/v1/transactions", body)

    def _txn_query(self, sql, params):
        from vazi.rest import to_json_param

        return self._rest.request(
            "POST",
            f"/v1/transactions/{self._txn['id']}/query",
            {"sql": sql, "params": [to_json_param(p) for p in params]},
        )

    def commit(self):
        if self._txn is not None:
            try:
                self._rest.request(
                    "POST", f"/v1/transactions/{self._txn['id']}/commit", {}
                )
            except VaziError as error:
                raise _wrap(error) from None
            finally:
                self._txn = None

    def rollback(self):
        if self._txn is not None:
            try:
                self._rest.request(
                    "POST", f"/v1/transactions/{self._txn['id']}/rollback", {}
                )
            except VaziError as error:
                raise _wrap(error) from None
            finally:
                self._txn = None

    def close(self):
        if self._txn is not None:
            self.rollback()
        self._closed = True


def connect(
    host: str = "127.0.0.1",
    port: int = 7655,
    token=None,
    user=None,
    password=None,
    revision=None,
    **kwargs,
) -> Connection:
    """PEP 249 connect(). Extra kwargs are accepted and ignored for
    SQLAlchemy dialect compatibility (database name etc.)."""
    rest = RestClient(
        host=host, port=port, token=token, username=user, password=password
    )
    return Connection(rest, revision=revision)
