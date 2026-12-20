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
