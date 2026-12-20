from django.db.backends.base.features import BaseDatabaseFeatures


class DatabaseFeatures(BaseDatabaseFeatures):
    supports_transactions = True
    # REST transactions are flat: no savepoints. Django's atomic()
    # nesting then errors on inner rollback — stated, not hidden.
    uses_savepoints = False
    can_release_savepoints = False
    supports_savepoints = False
    # No RETURNING through the ORM (VAZI SQL supports it via raw SQL).
    can_return_columns_from_insert = False
    can_return_rows_from_bulk_insert = False
    has_bulk_insert = True
    supports_unspecified_pk = False
    supports_temporal_subtraction = False
    supports_json_field = True
    has_native_uuid_field = True
    supports_boolean_expr_in_select_clause = True
    supports_order_by_nulls_modifier = False
    supports_column_check_constraints = True
    supports_table_check_constraints = True
    can_introspect_default = False
    can_introspect_foreign_keys = False
    introspected_field_types = {
        "AutoField": "BigAutoField",
        "BigAutoField": "BigAutoField",
        "SmallAutoField": "SmallAutoField",
    }
