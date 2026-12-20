from django.db.backends.base.creation import BaseDatabaseCreation


class DatabaseCreation(BaseDatabaseCreation):
    data_types = {
        "AutoField": "BIGINT",
        "BigAutoField": "BIGINT",
        "SmallAutoField": "SMALLINT",
        "BinaryField": "BINARY",
        "BooleanField": "BOOLEAN",
        "CharField": "VARCHAR(%(max_length)s)",
        "DateField": "DATE",
        "DateTimeField": "TIMESTAMP",
        "DecimalField": "DECIMAL(%(max_digits)s, %(decimal_places)s)",
        "DurationField": "BIGINT",
        "FileField": "VARCHAR(%(max_length)s)",
        "FilePathField": "VARCHAR(%(max_length)s)",
        "FloatField": "DOUBLE",
        "IntegerField": "BIGINT",
        "BigIntegerField": "BIGINT",
        "IPAddressField": "VARCHAR(39)",
        "GenericIPAddressField": "VARCHAR(39)",
        "JSONField": "JSON",
        "OneToOneField": "BIGINT",
        "PositiveBigIntegerField": "BIGINT",
        "PositiveIntegerField": "BIGINT",
        "PositiveSmallIntegerField": "SMALLINT",
        "SlugField": "VARCHAR(%(max_length)s)",
        "SmallIntegerField": "SMALLINT",
        "TextField": "TEXT",
        "TimeField": "TIME",
        "UUIDField": "UUID",
    }
    data_types_suffix = {}
