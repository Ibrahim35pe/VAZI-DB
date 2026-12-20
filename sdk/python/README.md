# vazi-python — Vazi DB Python client SDK (VZP/1 Phase 8 + REST Phase 9)

Stdlib only (`socket`), Python ≥ 3.9.

```python
import os
from vazi import ConnectOptions, VaziClient, Money

client = VaziClient.connect(ConnectOptions(
    port=7654, username="admin", password=os.environ["VAZI_PASSWORD"],
    schema_revision=4,  # optional pin
))
result = client.query("SELECT price FROM products WHERE id = ?", [some_uuid])
client.transaction(lambda tx: tx.query("UPDATE ...", [Money(1275, "USD")]))
client.close()
```

Value mapping: None/bool/int/float/str/bytes, `decimal.Decimal`,
`uuid.UUID`, `datetime.date/time/datetime`, plus `Money, Percentage,
GeoPoint, Email, Phone, Json, Int16, Int32, UInt64`. Errors are
`VaziError` with `.code`.

Example: `examples/basic.py`. Tests:
`python3 -m unittest discover -s sdk/python/tests -v` (needs built
`target/debug/vazi` + `vazi-server`). Protocol:
`docs/VZP_PROTOCOL.md`. Plain TCP by default; TLS with verification via `tls_ca_path` (Phase B).

Phase 9: `RestClient` (query/changes) with `poll_changes` /
`subscribe_changes` (polling generator; stdlib has no WebSocket
client). DB-API 2.0 module: `integrations/python/vazi_dbapi.py`.
API: `docs/HTTP_API.md`.

## Phase C additions

- **Connection pool** (`Pool`, `PooledClient`): bounded, acquire
  timeout, PING validation, rollback-on-return, context manager.
- **Query builder** (`select`, `insert_into`, `update`, `delete_from`):
  parameterized SQL, identifier/operator validation, `.execute(client)`.
- **WebSocket change feed** (`ChangeFeedClient.connect(host, port,
  token)`): stdlib RFC6455 client, Bearer header auth, resume by seq.
  Plain `ws://` only (no `wss://` yet).

## Next-wave ecosystem additions

- `rows_as_objects(result)` — JSON-safe row dicts from an VZP
  `QueryResult` or a REST response dict (parity with TS
  `rowsAsObjects`).
- `RestClient.next_revision()` — next free schema revision for a
  migration manifest `to_revision` (max existing + 1). Pure form:
  `next_revision_from_schemas(schemas)`.
- `RestClient.create_app_user(username, password, role, grants)` —
  least-privilege app user + validated GRANTs (admin identity;
  cleans up on grant failure). Recipe in `docs/INTEGRATIONS.md`.
- `RestClient.database(name=None)` — catalog of the active revision.
- Client-side statement timeout: `client.query(sql, params,
  timeout=seconds)` raises `VaziTimeoutError` (`client_side=True`)
  and discards the connection; the server has no statement
  cancellation, so the statement may still execute. `RestClient`
  already takes a `timeout` (seconds) with the same client-side
  meaning.

## Streaming blobs

Chunked upload/download for large media over the REST API, bounded
to one chunk in memory on both sides (default 1 MiB/request, server
hard cap 8 MiB; CRC-32 verified per chunk and whole-blob). See
docs/MEDIA_STORAGE.md "Streaming blobs" for the full contract and
honest limits (not replicated, plaintext files, refused under
encryption at rest).

```python
with open('clip.mp4', 'rb') as f:
    meta = rest.upload_blob(f, name='clip.mp4',
                            content_type='video/mp4',
                            chunk_size=1024 * 1024)
# store meta['id'] in a row; later, chunk by chunk:
for chunk in rest.download_blob_chunks(meta['id']):
    out.write(chunk)
```

`upload_blob` accepts a file-like object, an iterable of bytes
pieces, or lone bytes. Also: `begin_blob_writer()` (file-like
writer; context manager commits/aborts), `blob_reader(id)`
(file-like reader), `blob_meta`, `list_blobs`, `delete_blob`,
`blob_range`, and low-level `begin_blob_upload` / `put_blob_chunk`
/ `commit_blob_upload` / `abort_blob_upload`.
