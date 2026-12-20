"""VAZI SQLAlchemy dialect — Phase C: implemented + tested against a
real server with real SQLAlchemy (see tests/test_integrations.py).

    from sqlalchemy import create_engine
    from sqlalchemy.dialects import registry
    registry.register("vazi", "sqlalchemy_dialect", "VaziDialect")
    engine = create_engine(
        "vazi://127.0.0.1:7655/mydb",
        connect_args={"token": "vazi_…"},   # or username/password
    )

Transport is the REST API via the DBAPI 2.0 module in this directory
(vazi_dbapi.py); SQLAlchemy transactions map to VAZI REST
transactions (BEGIN on first statement, COMMIT/ROLLBACK at the end).
Honest limits: no server-side cursors, no RETURNING via SQLAlchemy
(use text() with RETURNING if needed), reflection covers tables/
columns/PK; FK/unique/index reflection returns empty (VAZI exposes
them via DESCRIBE/SHOW only partially today).
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from sqlalchemy import types as sqltypes  # noqa: E402
from sqlalchemy.engine.default import DefaultDialect  # noqa: E402
from sqlalchemy.sql import compiler  # noqa: E402

import vazi_dbapi  # noqa: E402


class VaziTypeCompiler(compiler.GenericTypeCompiler):
    def visit_INTEGER(self, type_, **kw):
        return "BIGINT"

    def visit_BIGINT(self, type_, **kw):
        return "BIGINT"

    def visit_SMALLINT(self, type_, **kw):
        return "SMALLINT"

    def visit_BOOLEAN(self, type_, **kw):
        return "BOOLEAN"

    def visit_VARCHAR(self, type_, **kw):
        return f"VARCHAR({type_.length})" if type_.length else "TEXT"

    def visit_TEXT(self, type_, **kw):
        return "TEXT"

    def visit_NUMERIC(self, type_, **kw):
        if type_.precision is not None:
            scale = type_.scale or 0
            return f"DECIMAL({type_.precision},{scale})"
        return "DECIMAL(38,10)"

    def visit_FLOAT(self, type_, **kw):
        return "DOUBLE"

    def visit_DATETIME(self, type_, **kw):
        return "TIMESTAMP"

    def visit_DATE(self, type_, **kw):
        return "DATE"

    def visit_TIME(self, type_, **kw):
        return "TIME"

    def visit_UUID(self, type_, **kw):
        return "UUID"

    def visit_JSON(self, type_, **kw):
        return "JSON"

    def visit_BLOB(self, type_, **kw):
        return "BINARY"

    def visit_LARGE_BINARY(self, type_, **kw):
        return "BINARY"


class VaziDialect(DefaultDialect):
    name = "vazi"
    driver = "rest"
    paramstyle = "qmark"
    supports_statement_cache = False
    supports_sane_rowcount = True
    supports_sane_multi_rowcount = False
    supports_native_enum = False
    supports_boolean = True
    supports_sequences = False
    supports_identity_columns = False
    supports_native_decimal = True
    supports_comments = False
    supports_default_values = True
    supports_empty_insert = False
    postfetch_lastrowid = False

    type_compiler_cls = VaziTypeCompiler

    @classmethod
    def import_dbapi(cls):
        return vazi_dbapi

    def create_connect_args(self, url):
        kwargs = {
            "host": url.host or "127.0.0.1",
            "port": url.port or 7655,
            "user": url.username,
            "password": url.password,
            "database": url.database,
        }
        kwargs.update(url.query)
        return ([], kwargs)

    # -- transaction handling: map to REST transactions ------------------
    def do_begin(self, dbapi_connection):
        dbapi_connection._begin()

    def do_commit(self, dbapi_connection):
        dbapi_connection.commit()

    def do_rollback(self, dbapi_connection):
        dbapi_connection.rollback()

    def do_close(self, dbapi_connection):
        dbapi_connection.close()

    def do_ping(self, dbapi_connection):
        try:
            cursor = dbapi_connection.cursor()
            cursor.execute("SELECT 1")
            cursor.fetchone()
            cursor.close()
            return True
        except Exception:
            return False

    def get_isolation_level(self, dbapi_connection):
        return "READ COMMITTED"

    def set_isolation_level(self, dbapi_connection, level):
        # VAZI REST transactions use the server default isolation;
        # accepting and ignoring would be a lie, so only the default
        # is accepted.
        if level.upper().replace("_", " ") not in ("READ COMMITTED", "AUTOCOMMIT"):
            raise vazi_dbapi.NotSupportedError(
                f"isolation level {level} via SQLAlchemy/REST is not supported; "
                "use the VZP SDK for SERIALIZABLE"
            )

    # -- reflection --------------------------------------------------------
    def get_table_names(self, connection, schema=None, **kw):
        result = connection.exec_driver_sql("SHOW TABLES")
        return [row[0] for row in result]

    def has_table(self, connection, table_name, schema=None, **kw):
        return table_name.lower() in [t.lower() for t in self.get_table_names(connection)]

    def get_columns(self, connection, table_name, schema=None, **kw):
        result = connection.exec_driver_sql(f"DESCRIBE {table_name}")
        columns = []
        for row in result:
            # DESCRIBE: column, type, nullable, primary_key, unique,
            # field_id, default
            columns.append(
                {
                    "name": row[0],
                    "type": self._type_from_vazi(row[1]),
                    "nullable": bool(row[2]),
                    "default": row[6],
                    "primary_key": bool(row[3]),
                }
            )
        return columns

    def get_pk_constraint(self, connection, table_name, schema=None, **kw):
        cols = [
            c["name"]
            for c in self.get_columns(connection, table_name, schema=schema)
            if c["primary_key"]
        ]
        return {"constrained_columns": cols, "name": None}

    def get_foreign_keys(self, connection, table_name, schema=None, **kw):
        return []

    def get_unique_constraints(self, connection, table_name, schema=None, **kw):
        return []

    def get_indexes(self, connection, table_name, schema=None, **kw):
        return []

    def get_check_constraints(self, connection, table_name, schema=None, **kw):
        return []

    def get_view_names(self, connection, schema=None, **kw):
        return []

    @staticmethod
    def _type_from_vazi(type_name):
        upper = str(type_name).upper()
        if upper.startswith("MONEY") or upper.startswith("DECIMAL"):
            return sqltypes.Numeric()
        if "BIGINT" in upper or "UBIGINT" in upper:
            return sqltypes.BigInteger()
        if "INT" in upper:
            return sqltypes.Integer()
        if "BOOL" in upper:
            return sqltypes.Boolean()
        if "DOUBLE" in upper or "FLOAT" in upper:
            return sqltypes.Float()
        if "TIMESTAMP" in upper:
            return sqltypes.DateTime()
        if "DATE" in upper:
            return sqltypes.Date()
        if "TIME" in upper:
            return sqltypes.Time()
        if "UUID" in upper:
            return sqltypes.Uuid()
        if "JSON" in upper:
            return sqltypes.JSON()
        if "BINARY" in upper:
            return sqltypes.LargeBinary()
        return sqltypes.Text()
