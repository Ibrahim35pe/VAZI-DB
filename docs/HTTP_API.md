# VAZI HTTP REST + WebSocket API (Phases 9, 11, 12)

Own HTTP/1.1 implementation over std TCP (no external crates):
keep-alive, Content-Length and chunked request bodies, header/body
size limits. Plain HTTP by default; TLS (rustls, Phase B) via
`--tls-cert/--tls-key` or `--tls-self-signed` on server start —
without it, use on loopback/trusted networks only. Machine-readable contract:
`docs/openapi.yaml` (also served at `GET /v1/openapi.yaml`; a test
asserts it documents exactly the implemented routes).

## Starting

```sh
vazi server start --data-dir ./data --port 7654 --http-port 7655
# --http-port off disables; --pg-port 7656 enables the PG frontend
# (docs/PG_COMPATIBILITY.md). Env: VAZI_HTTP_PORT, VAZI_PG_PORT,
# VAZI_RATE_LIMIT_PER_MINUTE, VAZI_MAX_REQUEST_BYTES,
# VAZI_REST_TXN_TTL_SECS. Config file keys: http_port, pg_port,
# rate_limit_per_minute, max_request_bytes, rest_txn_ttl_secs.
```

## Auth

- `Authorization: Bearer <api-token>` — tokens are `vazi_` + 64 hex,
  shown once at creation, stored only as SHA-256 hashes in
  `<data_dir>/tokens.vazi` (0600), with role and optional expiry.
  Create via `POST /v1/admin/tokens` (admin) or
  `vazi token create <data-dir> <name> <role> [--ttl-secs N]`;
  list/revoke via the admin endpoints or `vazi token list|revoke`.
  A running server picks up CLI token/user changes without restart.
- `Authorization: Basic base64(user:password)` — same users/roles as
  VZP (`admin` / `readwrite` / `readonly`, enforced per statement).
- WebSocket also accepts `?token=` (browsers cannot set headers;
  the token then appears in URLs/logs — prefer the header elsewhere).
- `allow_anonymous` (dev only) grants admin without auth, as in VZP.
- Admin endpoints (`/v1/metrics`, `/v1/admin/*`, migration
  create/validate/plan/stage/activate/drain/retire/rollback) require the admin role.
- Rate limiting: fixed 60-second window per identity (token/user)
  and per IP, default 600/minute (`rate_limit_per_minute`, 0 =
  unlimited). Excess → `429` + `Retry-After: 60`, code 1013.
- Request bodies over `max_request_bytes` (default 192 MiB, sized
  for a 128 MiB `BINARY` media value base64-encoded in JSON;
  lower it on untrusted networks) → `413`,
  code 1014. Errors are always
  `{"error":{"code":<VAZI code>,"message":"...","status":<http>}}`.

## Endpoints

| Method | Path | Auth | Purpose |
|---|---|---|---|
| GET | `/` | public | API index |
| GET | `/v1/health` | public | status, database, active revision, uptime, change_seq |
| GET | `/v1/metrics` | admin | real counters (below) |
| GET | `/v1/openapi.yaml` | public | OpenAPI spec |
| POST | `/v1/query` | role-checked | `{sql, params?, revision?, allow_retired?}` |
| POST | `/v1/transactions` | any | begin `{revision?, isolation?}` → 201 `{id,...}` |
| GET/DELETE | `/v1/transactions/{id}` | owner | status / rollback+close |
| POST | `/v1/transactions/{id}/query` | owner | `{sql, params?}` in the txn |
| POST | `/v1/transactions/{id}/commit` | owner | commit |
| POST | `/v1/transactions/{id}/rollback` | owner | rollback |
| GET | `/v1/databases` | any | databases on this server (one per process) |
| GET | `/v1/databases/{db}` | any | tables, columns (FieldId/CanonicalId), indexes |
| GET | `/v1/schemas` | any | revisions + branches |
| GET | `/v1/schemas/{revision}` | any | revision detail |
| GET | `/v1/migrations` | any | migrations with state/progress/history |
| POST | `/v1/migrations` | admin | create `{manifest}` |
| GET | `/v1/migrations/{id}` | any | one migration |
| POST | `/v1/migrations/validate` | admin | `{id}` → validation report |
| POST | `/v1/migrations/stage` | admin | `{id, backfill?}` |
| POST | `/v1/migrations/activate` | admin | `{id}` |
| GET | `/v1/changes?since=&table=&limit=` | any | durable change log page |
| GET | `/v1/ws` | token/basic | WebSocket upgrade (below) |
| POST/GET | `/v1/admin/tokens` | admin | create (plaintext once) / list |
| DELETE | `/v1/admin/tokens/{id}` | admin | revoke by id or name |
| GET/POST | `/v1/admin/users` | admin | list / create user |
| DELETE | `/v1/admin/users/{username}` | admin | delete user |
| GET | `/v1/admin/sessions` | admin | active session leases (Studio monitoring/apps) |
| GET | `/v1/admin/audit` | admin | persisted audit log (`?limit=&category=`; Phase 13, no secrets) |
| POST | `/v1/migrations/plan` | admin | `{id}` → plan lines + rollback feasibility |
| POST | `/v1/migrations/drain` | admin | `{id}` → DRAINING + remaining old-revision leases |
| POST | `/v1/migrations/retire` | admin | `{id}` → retire (blocked by active leases) |
| POST | `/v1/migrations/rollback` | admin | `{id}` → verified-inverse rollback or BLOCKED |
| POST | `/v1/admin/backup` | admin | hot backup `{dest, encrypt?}` |
| GET | `/v1/evolution/status` | admin | Evolution Coordinator status |
| GET/POST | `/v1/evolution/clients` | admin | list / register schema-generation clients (Fabric) |
| DELETE | `/v1/evolution/clients/{id}` | admin | unregister client |
| GET | `/v1/evolution/graph` | admin | schema dependency graph |
| POST | `/v1/evolution/validate` | admin | compatibility validation for a proposed revision |
| POST | `/v1/evolution/gate/evaluate` | admin | Verified Evolution Gate run (evidence report) |
| POST | `/v1/evolution/gate/approve` | admin | record gate approval |
| POST | `/v1/evolution/gate/apply` | admin | apply only after gate approval |
| POST | `/v1/evolution/twin` | admin | Privacy-Preserving Data Twin generation + report |
| GET | `/portal[/{path}]` | public | Developer Portal (embedded static, Phase 11) |
| GET | `/studio[/{path}]` | public page | VAZI Studio admin UI (embedded static, Phase 12; API needs admin token) |

REST transactions hold a server-side session pinned at begin;
they expire after `rest_txn_ttl_secs` idle (default 300, renewed per
query) and belong to the creating identity (other identities get
403, unknown/finished/expired ids get 404 code 1015).

Metrics (`/v1/metrics`) are real counters fed by all listeners:
`queries_total`, `errors_total`, `connections_total`,
`active_connections`, `http_requests_total`,
`websocket_connections_total`, `pg_connections_total`,
`rate_limited_total`, `wal_bytes` (WAL file size), `wal_lsn`,
`commit_seq`, `change_seq`, `active_sessions`,
`active_transactions`, `rest_transactions`, `uptime_secs`.

## Values in JSON

Plain JSON for null/bool/int/float/text. Semantic types use
`$type` wrappers in both directions:

```json
{"$type":"decimal","value":"10.50"}
{"$type":"money","minor":"1050","currency":"USD","value":"10.50"}
{"$type":"uuid","value":"11111111-1111-4111-8111-111111111111"}
{"$type":"date","value":"2026-12-19"}
{"$type":"time","value":"12:30:00","micros":45000000000}
{"$type":"timestamp","value":"2026-12-19T12:30:00Z","micros":...}
{"$type":"binary","value":"<base64>"}
{"$type":"json","value":{...}}
{"$type":"email"|"phone","value":"..."}
{"$type":"percentage","basis_points":1250,"value":12.5}
{"$type":"geo","lat":30.0,"lon":31.0}
```

Query response: `{columns, rows, rows_affected, message, revision}`.

## Change feed

Every committed SQL transaction (embedded, VZP, REST, PG-wire)
appends one event per touched row to a durable change log persisted
in VAZI storage (chunked blob, same mechanism as catalog/schema
history), coalesced within the transaction (insert+update = insert
with final row; insert+delete = no event; update+delete = delete).
Event: `{seq, commit_seq, lsn, table, table_id, op, row_id,
pk:{column,value}|null, revision, row:{col:value}}`. `seq` is the
monotonic resume token. DDL emits no row events; migration backfill
(engine-direct writes) emits no per-row events — a migration-status
event is sent instead. Retention is currently unbounded and each
append rewrites the log blob (O(log size)); compaction is planned.
Durability window, honestly: the data commit and the change-log
write are two storage transactions, the log written immediately
after commit and before success is returned; a crash in that narrow
window can lose a committed transaction's events.

**Delivery guarantee: at-least-once with resume.** Persist the last
processed `seq`; reconnect/poll with `since=<seq>` to replay
everything after it. Duplicates are possible if you resume from an
older seq than you processed. No exactly-once claim.

REST polling: `GET /v1/changes?since=0&table=items&limit=100` →
`{events, next_since, latest_seq}`.

## WebSocket (`GET /v1/ws`)

Own RFC 6455 implementation: handshake (SHA-1+base64 accept key),
masked client frames (unmasked = protocol error), fragmentation,
ping/pong, close, message-size limit. Plain `ws://` only.

Client messages (JSON text):

```json
{"type":"subscribe","channel":"changes","table":"items","since":123}
{"type":"subscribe","channel":"migrations"}
{"type":"subscribe","channel":"server"}
{"type":"unsubscribe","channel":"changes"}
{"type":"ack","seq":123}
{"type":"ping"}
```

`since` omitted = only new events. Server messages: `hello`,
`subscribed` (with `resume_token`/`latest_seq` for changes),
`change` (`{event}` same shape as REST), `migration` (snapshot on
subscribe, then per REST migration action), `server` (token/user/
migration notices), `acked`, `pong`, `error` (`{code,message}`).
Ack is optional and recorded only; delivery does not depend on it —
resume is by `since` on reconnect (at-least-once, above).

SDK helpers: Rust `RestClient::changes_since/poll_changes`
(no WS client in the Rust SDK yet — documented, not stubbed),
TypeScript `RestClient.pollChanges/subscribeChanges` (global
WebSocket, Node ≥22/browser), Python `RestClient.poll_changes/
subscribe_changes` (polling generator; stdlib has no WS client).
