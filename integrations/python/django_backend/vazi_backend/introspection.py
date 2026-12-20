from django.db.backends.base.introspection import (
    BaseDatabaseIntrospection,
    FieldInfo,
    TableInfo,
)


class DatabaseIntrospection(BaseDatabaseIntrospection):
    data_types_reverse = {
        "BIGINT": "BigIntegerField",
        "INTEGER": "IntegerField",
        "INT": "IntegerField",
        "SMALLINT": "SmallIntegerField",
        "TEXT": "TextField",
        "VARCHAR": "CharField",
        "BOOLEAN": "BooleanField",
        "DECIMAL": "DecimalField",
        "DOUBLE": "FloatField",
        "TIMESTAMP": "DateTimeField",
        "DATE": "DateField",
        "TIME": "TimeField",
        "UUID": "UUIDField",
        "JSON": "JSONField",
        "BINARY": "BinaryField",
    }

    def get_table_list(self, cursor):
        cursor.execute("SHOW TABLES")
        return [TableInfo(row[0], "t") for row in cursor.fetchall()]

    def get_table_description(self, cursor, table_name):
        cursor.execute(f"DESCRIBE {table_name}")
        fields = []
        for row in cursor.fetchall():
            # column, type, nullable, primary_key, unique, field_id, default
            fields.append(
                FieldInfo(
                    name=row[0],
                    type_code=str(row[1]).split("(")[0].upper(),
                    display_size=None,
                    internal_size=None,
                    precision=None,
                    scale=None,
                    null_ok=bool(row[2]),
                    default=row[6],
                    collation=None,
                    pk=bool(row[3]),
                )
            )
        return fields

    def get_sequences(self, cursor, table_name, table_fields=()):
        return []

    def get_relations(self, cursor, table_name):
        return {}

    def get_key_columns(self, cursor, table_name):
        return []

    def get_constraints(self, cursor, table_name):
        return {}

    def get_indexes(self, cursor, table_name):
        return {}
