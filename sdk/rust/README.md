# vazi-rs — Vazi DB Rust client SDK (VZP/1 Phase 8 + REST Phase 9)

`VaziClient::connect(ConnectOptions)`, `query(sql, params)`,
`prepare`/`execute_prepared`, `begin`/`commit`/`rollback` +
`transaction`, `ping`, `close`; errors carry stable VAZI codes.
Typed `Value` params (money/decimal/uuid/null/…). Schema-revision
pinning via `ConnectOptions::schema_revision`.

Example: `examples/basic.rs`. Tests vs live server:
`cargo test -p vazi-rs`. Protocol: `docs/VZP_PROTOCOL.md`.
Plain TCP — TLS planned; trusted networks only.

Phase 9: `RestClient` (Bearer/Basic) with `query`, `changes_since`
and `poll_changes` (at-least-once, resume token = change seq).
No WebSocket client in this crate yet. API: `docs/HTTP_API.md`.

## Phase C additions

- **Connection pool** (`Pool`, `PoolOptions`, `PooledClient`): bounded,
  acquire timeout, PING validation on checkout, rollback-on-return.
- **Query builder** (`query_builder::{select, insert_into, update,
  delete_from}`): parameterized SQL, identifier/operator validation.
- **WebSocket change feed** (`ws::ChangeFeedClient`): RFC6455 client,
  Bearer header auth, resume by seq. Plain `ws://` only (no `wss://`
  yet — use REST polling over TLS or a TLS-terminating proxy).

## Streaming blobs

Chunked upload/download for large media over the REST API, bounded
to one chunk in memory on both sides (default 1 MiB/request, server
hard cap 8 MiB; CRC-32 verified per chunk and whole-blob). See
docs/MEDIA_STORAGE.md "Streaming blobs" for the full contract and
honest limits (not replicated, plaintext files, refused under
encryption at rest).

```rust
use vazi_rs::BlobUploadOptions;
let meta = rest.upload_blob_reader(file, &BlobUploadOptions {
    name: Some("clip.mp4".into()),
    content_type: Some("video/mp4".into()),
    chunk_size: Some(1024 * 1024),
    expected_size: None,
})?;
// store meta.id in a row; later, chunk by chunk:
for chunk in rest.blob_chunks(&meta.id)? { out.write_all(&chunk?)?; }
```

Also: `begin_blob_upload` → `BlobWriter` (`Write` + `finish()` /
`abort()`), `blob_reader(id)` (`Read`), `blob_meta`, `list_blobs`,
`delete_blob`, `blob_range`.
