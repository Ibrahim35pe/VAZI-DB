import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))  # vazi_dbapi

import vazi_dbapi  # noqa: E402
from django.db.backends.base.base import BaseDatabaseWrapper  # noqa: E402
from django.db.backends.base.client import BaseDatabaseClient  # noqa: E402
from django.db.backends.base.validation import BaseDatabaseValidation  # noqa: E402

from .creation import DatabaseCreation  # noqa: E402
from .features import DatabaseFeatures  # noqa: E402
from .introspection import DatabaseIntrospection  # noqa: E402
from .operations import DatabaseOperations  # noqa: E402
from .schema import DatabaseSchemaEditor  # noqa: E402

DatabaseError = vazi_dbapi.DatabaseError
IntegrityError = vazi_dbapi.IntegrityError


class CursorWrapper:
    """Django speaks %s placeholders; VAZI SQL speaks ?. Convert
    outside string literals (Django never embeds %s in literals it
    generates; user raw SQL with literal %s is the documented edge)."""

    def __init__(self, cursor):
        self.cursor = cursor

    def _convert(self, sql):
        out = []
        in_string = False
        i = 0
        while i < len(sql):
            ch = sql[i]
            if in_string:
                out.append(ch)
                if ch == "'":
                    if i + 1 < len(sql) and sql[i + 1] == "'":
                        out.append(sql[i + 1])
                        i += 1
                    else:
                        in_string = False
            elif ch == "'":
                in_string = True
                out.append(ch)
            elif ch == "%" and i + 1 < len(sql) and sql[i + 1] == "s":
                out.append("?")
                i += 1
            elif ch == "%" and i + 1 < len(sql) and sql[i + 1] == "%":
                out.append("%")
                i += 1
            else:
                out.append(ch)
            i += 1
        return "".join(out)

    def execute(self, sql, params=None):
        return self.cursor.execute(self._convert(sql), params)

    def executemany(self, sql, param_list):
        return self.cursor.executemany(self._convert(sql), param_list)

    def __getattr__(self, name):
        return getattr(self.cursor, name)

    def __iter__(self):
        return iter(self.cursor)


class DatabaseWrapper(BaseDatabaseWrapper):
    vendor = "vazi"
    display_name = "Vazi DB"
    data_types = DatabaseCreation.data_types
    data_types_suffix = {}
    operators = {
        "exact": "= %s",
        "iexact": "LIKE %s",
        "contains": "LIKE %s",
        "icontains": "LIKE %s",
        "regex": "LIKE %s",
        "iregex": "LIKE %s",
        "gt": "> %s",
        "gte": ">= %s",
        "lt": "< %s",
        "lte": "<= %s",
        "startswith": "LIKE %s",
        "endswith": "LIKE %s",
        "istartswith": "LIKE %s",
        "iendswith": "LIKE %s",
    }
    pattern_esc = r"REPLACE(REPLACE(REPLACE({}, '\', '\\'), '%%', '\%%'), '_', '\_')"
    pattern_ops = {
        "contains": r"LIKE '%%' || {} || '%%'",
        "icontains": r"LIKE '%%' || UPPER({}) || '%%'",
        "startswith": r"LIKE {} || '%%'",
        "istartswith": r"LIKE UPPER({}) || '%%'",
        "endswith": r"LIKE '%%' || {}",
        "iendswith": r"LIKE '%%' || UPPER({})",
    }

    Database = vazi_dbapi
    client_class = BaseDatabaseClient
    creation_class = DatabaseCreation
    features_class = DatabaseFeatures
    introspection_class = DatabaseIntrospection
    ops_class = DatabaseOperations
    validation_class = BaseDatabaseValidation
    SchemaEditorClass = DatabaseSchemaEditor

    def get_connection_params(self):
        settings = self.settings_dict
        options = settings.get("OPTIONS") or {}
        return {
            "host": settings.get("HOST") or "127.0.0.1",
            "port": int(settings.get("PORT") or 7655),
            "token": options.get("token"),
            "user": settings.get("USER") or None,
            "password": settings.get("PASSWORD") or None,
            "database": settings.get("NAME"),
        }

    def get_new_connection(self, conn_params):
        return vazi_dbapi.connect(**conn_params)

    def init_connection_state(self):
        pass

    def create_cursor(self, name=None):
        return CursorWrapper(self.connection.cursor())

    def _set_autocommit(self, autocommit):
        # Vazi DBAPI autocommits unless a REST transaction is open.
        # Django autocommit=False means: open one now.
        if not autocommit and self.connection._txn is None:
            self.connection._begin()

    def _start_transaction_under_autocommit(self):
        if self.connection._txn is None:
            self.connection._begin()

    def is_usable(self):
        try:
            with self.cursor() as cursor:
                cursor.execute("SELECT 1")
            return True
        except Exception:
            return False

    def validate_thread_sharing(self):
        pass
