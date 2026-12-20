"""Ergonomics helpers shared by the Python SDK (parity with TypeScript).

Added from the demo-game developer-friction report
(docs/DEVELOPER_FRICTION.md items 3, 5, 12): rows as objects,
migration revision prediction, and least-privilege app-user grants.
"""

from __future__ import annotations

import base64
import dataclasses
import datetime
import decimal
import re
import uuid
from typing import Any, Iterable, List, Mapping, Optional, Sequence

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
GRANT_PRIVILEGES = ("SELECT", "INSERT", "UPDATE", "DELETE", "ALL PRIVILEGES")


def _json_safe(value: Any) -> Any:
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray)):
        return {"$type": "binary", "value": base64.b64encode(bytes(value)).decode()}
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        # Tagged semantic values (Money, GeoPoint, ...): keep the type
        # name so nothing is silently flattened.
        out = {"type": type(value).__name__.lower()}
        for field in dataclasses.fields(value):
            out[field.name] = _json_safe(getattr(value, field.name))
        return out
    if isinstance(value, Mapping):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    return value


def rows_as_objects(result: Any) -> List[dict]:
    """Zip a query result's columns+rows into plain dicts.

    Accepts an VZP ``QueryResult`` or a REST response dict
    (``{"columns": [...], "rows": [[...]]}``). Values are made
    JSON-safe recursively (Decimal/UUID/datetime -> str, bytes ->
    $type binary, tagged values -> dicts with a ``type`` name),
    mirroring TypeScript ``rowsAsObjects``.
    """
    if isinstance(result, Mapping):
        columns = result.get("columns") or []
        rows = result.get("rows") or []
    else:
        columns = getattr(result, "columns", []) or []
        rows = getattr(result, "rows", []) or []
    return [
        {column: _json_safe(row[i]) if i < len(row) else None
         for i, column in enumerate(columns)}
        for row in rows
    ]


def next_revision_from_schemas(schemas: Mapping[str, Any]) -> int:
    """Next free schema revision for a migration manifest ``to_revision``.

    Every DDL commits a revision and a failed/staged migration leaves
    its draft revision behind, so this is max(existing) + 1 — not
    active_revision + 1 in general (friction report item 5).
    """
    highest = 0
    for rev in (schemas or {}).get("revisions") or []:
        number = rev if isinstance(rev, int) else (rev or {}).get("revision")
        if isinstance(number, int) and number > highest:
            highest = number
    active = (schemas or {}).get("active_revision")
    if isinstance(active, int) and active > highest:
        highest = active
    return highest + 1


def _require_ident(value: Any, what: str) -> str:
    if not isinstance(value, str) or not _IDENT_RE.match(value):
        raise ValueError(f"invalid {what} identifier: {value!r}")
    return value


def app_user_grant_statements(
    username: str, grants: Iterable[Mapping[str, Any]] = ()
) -> List[str]:
    """GRANT statements for a least-privilege app user.

    ``grants`` items: ``{"table": name or "*", "privileges": [...],
    "columns": [...] (optional)}``. Identifiers are strictly
    validated (they cannot be bound parameters in DDL), so this
    cannot inject SQL. Granting anything to a user makes them
    restricted: every table/column access then needs a matching
    grant (see docs/FEATURE_STATUS.md).
    """
    _require_ident(username, "username")
    statements = []
    for grant in grants:
        privileges = [str(p).upper() for p in grant.get("privileges") or []]
        if not privileges or any(p not in GRANT_PRIVILEGES for p in privileges):
            raise ValueError(
                f"invalid privileges {grant.get('privileges')!r}; "
                f"expected subset of {', '.join(GRANT_PRIVILEGES)}"
            )
        columns = grant.get("columns") or []
        column_sql = ""
        if columns:
            column_sql = " (" + ", ".join(
                _require_ident(c, "column") for c in columns
            ) + ")"
        table = grant.get("table")
        target = "ALL TABLES" if table == "*" else _require_ident(table, "table")
        statements.append(
            f"GRANT {', '.join(privileges)}{column_sql} ON {target} TO {username}"
        )
    return statements
