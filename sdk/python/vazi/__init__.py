"""Vazi DB Python client SDK over VZP/1 (Phase 8).

Same conceptual API as the Rust and TypeScript SDKs: VaziClient.connect,
query, prepare/execute, begin/commit/rollback + transaction, ping, close.
Stdlib only. Plain TCP (TLS planned — see docs/VZP_PROTOCOL.md).
"""

from .client import (
    ConnectOptions,
    VaziClient,
    VaziError,
    VaziTimeoutError,
    PreparedStatement,
    QueryResult,
)
from .helpers import (
    app_user_grant_statements,
    next_revision_from_schemas,
    rows_as_objects,
)
from .pool import Pool, PooledClient
from .query_builder import delete_from, insert_into, select, update
from .rest import (
    DEFAULT_BLOB_CHUNK_SIZE,
    MAX_BLOB_CHUNK_SIZE,
    MIN_BLOB_CHUNK_SIZE,
    BlobReader,
    BlobWriter,
    ChangeEvent,
    RestClient,
    blob_crc32,
    to_json_param,
)
from .ws import ChangeFeedClient
from .values import (
    Email,
    GeoPoint,
    Int16,
    Int32,
    Json,
    Money,
    Percentage,
    Phone,
    UInt64,
)

__all__ = [
    "ConnectOptions",
    "VaziClient",
    "VaziError",
    "VaziTimeoutError",
    "rows_as_objects",
    "next_revision_from_schemas",
    "app_user_grant_statements",
    "PreparedStatement",
    "QueryResult",
    "ChangeEvent",
    "ChangeFeedClient",
    "Pool",
    "PooledClient",
    "select",
    "insert_into",
    "update",
    "delete_from",
    "RestClient",
    "BlobReader",
    "BlobWriter",
    "blob_crc32",
    "DEFAULT_BLOB_CHUNK_SIZE",
    "MIN_BLOB_CHUNK_SIZE",
    "MAX_BLOB_CHUNK_SIZE",
    "to_json_param",
    "Email",
    "GeoPoint",
    "Int16",
    "Int32",
    "Json",
    "Money",
    "Percentage",
    "Phone",
    "UInt64",
]
__version__ = "3.0.0"
