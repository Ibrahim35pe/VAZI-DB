from django.db.backends.base.operations import BaseDatabaseOperations


class DatabaseOperations(BaseDatabaseOperations):
    compiler_module = "django.db.models.sql.compiler"

    def quote_name(self, name):
        # VAZI identifiers are case-insensitive and unquoted in our
        # SQL dialect; Django table/column names are plain identifiers.
        return name

    def last_insert_id(self, cursor, table_name, pk_name):
        # No RETURNING/auto-id through REST: models must supply PKs
        # (or use UUID PKs with defaults). Returning None makes Django
        # raise rather than invent an id.
        return None

    def sql_flush(self, style, tables, *, reset_sequences=False, allow_cascade=False):
        return [f"DELETE FROM {table}" for table in tables]

    def bulk_insert_sql(self, fields, placeholder_rows):
        placeholder_rows_sql = ", ".join(
            "(" + ", ".join(row) + ")" for row in placeholder_rows
        )
        return "VALUES " + placeholder_rows_sql

    def adapt_datetimefield_value(self, value):
        return value

    def adapt_datefield_value(self, value):
        return value

    def adapt_timefield_value(self, value):
        return value

    def get_db_converters(self, expression):
        return []

    def conditional_expression_supported_in_where_clause(self, expression):
        return True
