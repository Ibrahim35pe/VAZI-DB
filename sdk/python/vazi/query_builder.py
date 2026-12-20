"""Phase C query builder for the Python SDK (mirrors TS/Rust builders).

Builds parameterized SQL (`?` placeholders) — values are never
interpolated. Identifiers are validated and operators whitelisted.

    from vazi import select, insert_into, update, delete_from
    sql, params = (select("items").columns("id", "label")
                   .where("id", ">", 10).order_by("id").limit(20).build())
"""

import re

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$")
_OPERATORS = {"=", "!=", "<>", "<", "<=", ">", ">=", "LIKE", "IS", "IS NOT"}


def _ident(name):
    if not isinstance(name, str) or not _IDENT.match(name):
        raise ValueError(f"invalid identifier: {name!r}")
    return name


class _Where:
    def __init__(self):
        self.conditions = []
        self.params = []

    def where(self, column, operator, value):
        op = str(operator).upper()
        if op not in _OPERATORS:
            raise ValueError(f"unsupported operator: {operator}")
        if value is None and op in ("=", "!=", "<>"):
            self.conditions.append(
                f"{_ident(column)} IS {'' if op == '=' else 'NOT '}NULL"
            )
            return
        self.conditions.append(f"{_ident(column)} {op} ?")
        self.params.append(value)

    def where_in(self, column, values):
        values = list(values)
        if not values:
            raise ValueError("where_in needs a non-empty list")
        placeholders = ", ".join("?" for _ in values)
        self.conditions.append(f"{_ident(column)} IN ({placeholders})")
        self.params.extend(values)

    def sql(self):
        return f" WHERE {' AND '.join(self.conditions)}" if self.conditions else ""


class SelectBuilder:
    def __init__(self, table):
        self._table = table
        self._columns = []
        self._where = _Where()
        self._order = []
        self._limit = None
        self._offset = None

    def columns(self, *columns):
        self._columns = list(columns)
        return self

    def where(self, column, operator, value):
        self._where.where(column, operator, value)
        return self

    def where_eq(self, column, value):
        return self.where(column, "=", value)

    def where_in(self, column, values):
        self._where.where_in(column, values)
        return self

    def order_by(self, column, ascending=True):
        self._order.append(f"{_ident(column)}{'' if ascending else ' DESC'}")
        return self

    def limit(self, limit):
        self._limit = int(limit)
        return self

    def offset(self, offset):
        self._offset = int(offset)
        return self

    def build(self):
        columns = ", ".join(_ident(c) for c in self._columns) if self._columns else "*"
        sql = f"SELECT {columns} FROM {_ident(self._table)}{self._where.sql()}"
        params = list(self._where.params)
        if self._order:
            sql += f" ORDER BY {', '.join(self._order)}"
        if self._limit is not None:
            sql += " LIMIT ?"
            params.append(self._limit)
        if self._offset is not None:
            sql += " OFFSET ?"
            params.append(self._offset)
        return sql, params

    def execute(self, client):
        sql, params = self.build()
        return client.query(sql, params)


class InsertBuilder:
    def __init__(self, table):
        self._table = table
        self._columns = []
        self._rows = []

    def columns(self, *columns):
        self._columns = list(columns)
        return self

    def values(self, *row):
        self._rows.append(list(row))
        return self

    def build(self):
        if not self._rows:
            raise ValueError("insert builder needs at least one row")
        width = len(self._rows[0])
        if any(len(r) != width for r in self._rows):
            raise ValueError("insert rows have differing widths")
        if self._columns and len(self._columns) != width:
            raise ValueError("insert column count does not match row width")
        cols = ""
        if self._columns:
            cols = f" ({', '.join(_ident(c) for c in self._columns)})"
        tuple_sql = f"({', '.join('?' for _ in range(width))})"
        sql = f"INSERT INTO {_ident(self._table)}{cols} VALUES {', '.join(tuple_sql for _ in self._rows)}"
        return sql, [v for row in self._rows for v in row]

    def execute(self, client):
        sql, params = self.build()
        return client.query(sql, params)


class UpdateBuilder:
    def __init__(self, table):
        self._table = table
        self._sets = []
        self._where = _Where()

    def set(self, column, value):
        self._sets.append((column, value))
        return self

    def where(self, column, operator, value):
        self._where.where(column, operator, value)
        return self

    def where_eq(self, column, value):
        return self.where(column, "=", value)

    def build(self):
        if not self._sets:
            raise ValueError("update builder needs at least one SET")
        assignments = ", ".join(f"{_ident(c)} = ?" for c, _ in self._sets)
        sql = f"UPDATE {_ident(self._table)} SET {assignments}{self._where.sql()}"
        return sql, [v for _, v in self._sets] + list(self._where.params)

    def execute(self, client):
        sql, params = self.build()
        return client.query(sql, params)


class DeleteBuilder:
    def __init__(self, table):
        self._table = table
        self._where = _Where()

    def where(self, column, operator, value):
        self._where.where(column, operator, value)
        return self

    def where_eq(self, column, value):
        return self.where(column, "=", value)

    def build(self):
        return f"DELETE FROM {_ident(self._table)}{self._where.sql()}", list(self._where.params)

    def execute(self, client):
        sql, params = self.build()
        return client.query(sql, params)


def select(table):
    return SelectBuilder(table)


def insert_into(table):
    return InsertBuilder(table)


def update(table):
    return UpdateBuilder(table)


def delete_from(table):
    return DeleteBuilder(table)
