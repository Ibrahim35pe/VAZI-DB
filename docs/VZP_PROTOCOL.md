# VZP/1 — VAZI native wire protocol

Phase 8. Implemented by `crates/vazi-protocol` (framing/messages),
`crates/vazi-server` (TCP server), and the Rust/TypeScript/Python SDKs
under `sdk/`. This document is the contract other SDKs (Go/Java/Kotlin/
PHP/.NET/Swift/Dart, Phase 10, untested) implement against.

## Transport

Plain TCP by default, one connection = one session (own
schema-revision pin, lease, transaction state, prepared statements).
**TLS is available** (Phase B, rustls): server `--tls-cert/--tls-key`
or `--tls-self-signed`, optionally `--tls-require`; clients verify
against a CA bundle (`tls_ca` / `--tls-ca`, pin the self-signed dev
cert by passing its cert.pem). There is no insecure/skip-verify
mode. Without TLS, run on loopback or a trusted network only;
passwords cross the wire in AUTH, so never expose plain VZP/1 to an
untrusted network.

## Framing

Every message is one frame:

```
offset  size  field
0       4     magic "EVP1"
4       1     frame version (= 1)
5       1     message type
6       1     flags (0; reserved for future use)
7       1     reserved (must be 0)
8       4     payload length, u32 big-endian
12      n     payload
12+n    4     CRC-32 (IEEE) of header+payload, u32 big-endian
```

Max payload: 160 MiB by default (`max_frame` config / `VAZI_MAX_FRAME`;
sized so a 128 MiB `BINARY` media value fits — docs/MEDIA_STORAGE.md),
hard cap 1 GiB + 16 MiB. Bad magic, unknown frame version, nonzero reserved
byte, oversized length, truncated frame or CRC mismatch → `ERROR`
code 1012 (or 1004 for version), `fatal=true`, connection closed.

Payload primitives are big-endian: `u8/u16/u32/u64/i64`, `bool` (0/1),
`string`/`bytes` (u32 length + bytes, UTF-8 for strings),
`opt_u64` (bool + u64 if present). Payloads are consumed exactly —
trailing bytes are a protocol error.

## Typed values

A value is `u32 length + Phase-0 versioned encoding`
(`version u8 = 1`, `tag u8`, little-endian body):

| tag | type | body |
|---|---|---|
| 0 | null | — |
| 1 | bool | u8 |
| 2 | int16 | i16 LE |
| 3 | int32 | i32 LE |
| 4 | int64 | i64 LE |
| 5 | uint64 | u64 LE |
| 6 | float64 | f64 LE |
| 7 | decimal | scaled i128 LE + scale u8 |
| 8 | text | u32 len + UTF-8 |
| 9 | binary | u32 len + bytes |
| 10 | uuid | 16 bytes |
| 11 | json | u32 len + UTF-8 |
| 12 | date | i32 LE days since 1970-01-01 |
| 13 | time | i64 LE microseconds since midnight |
| 14 | timestamp | i64 LE microseconds since Unix epoch (UTC) |
| 15 | money | minor i128 LE + 3-byte ASCII currency |
| 16 | percentage | i64 LE hundredths of a percent |
| 17 | email | u32 len + UTF-8 |
| 18 | phone | u32 len + UTF-8 |
| 19 | geo | lat f64 LE + lon f64 LE |

A value list is `u32 count + values`. Parameters in SQL use `?` or
`$1..$n` placeholders (Phase-3 SQL); values are always typed, never
string-interpolated.

## Messages

Client → server:

| type | name | payload | reply |
|---|---|---|---|
| 1 | HELLO | min_version u16, max_version u16, database string ("" = server default), schema_revision opt_u64 (pin; absent = active head), client_name string, client_version string, allow_retired bool | HELLO_OK / ERROR |
| 2 | AUTH | username string, password string | AUTH_OK / ERROR 1010 |
| 3 | QUERY | sql string, params value-list | RESULT_BEGIN, ROW_BATCH*, RESULT_END / ERROR |
| 4 | PREPARE | sql string | PREPARED / ERROR |
| 5 | EXECUTE | prepared_id u64, params value-list | result stream / ERROR |
| 6 | BEGIN | isolation u8 (0 default, 1 read committed, 2 repeatable read, 3 serializable) | OK / ERROR |
| 7 | COMMIT | — | OK / ERROR |
| 8 | ROLLBACK | — | OK / ERROR |
| 9 | PING | nonce u64 | PONG |
| 10 | BYE | — | BYE_OK, then server closes |
| 11 | CLOSE_PREPARED | prepared_id u64 | OK / ERROR |

Server → client:

| type | name | payload |
|---|---|---|
| 101 | HELLO_OK | negotiated_version u16, server_name, server_version, database, active_revision opt_u64, auth_required bool, max_frame u32, pinned_revision opt_u64, lease_id opt_u64, role u8 (0 none, 1 admin, 2 readwrite, 3 readonly) — pin/lease/role present only when auth is not required |
| 102 | AUTH_OK | username, role u8, pinned_revision opt_u64, lease_id opt_u64 |
| 103 | RESULT_BEGIN | column_count u32, column names |
| 104 | ROW_BATCH | row_count u32 (≤ 128), each row a value-list |
| 105 | RESULT_END | rows_affected u64, message string, total_rows u64, pinned_revision opt_u64 |
| 106 | PREPARED | prepared_id u64, param_count u32 |
| 107 | OK | message string, rows_affected u64, pinned_revision opt_u64, in_transaction bool |
| 108 | PONG | nonce u64, pinned_revision opt_u64, lease_id opt_u64 |
| 109 | ERROR | code u32 (stable VAZI code), message string, fatal bool |
| 110 | BYE_OK | — |

## Handshake, negotiation, session lifecycle

1. Client sends HELLO with its supported version range. Server picks
   the highest common version (currently only 1) or replies ERROR 1004
   fatal. Database name must match the server's configured database
   (else 6002). `client_name`/`client_version` are required.
2. If auth is required (default), client sends AUTH. Only then does the
   server create the pinned session + lease (Phase-6 rules: pin must
   exist and be serving; retired revisions reject new sessions unless
   `allow_retired`; draining revisions take no new sessions). AUTH_OK
   carries role, pinned revision and lease id. In anonymous mode
   (`allow_anonymous`, local development only) the session is created
   at HELLO and HELLO_OK carries pin/lease/role=admin.
3. QUERY/PREPARE/EXECUTE/BEGIN/COMMIT/ROLLBACK run on that session:
   revision pinning, transform projection, MVCC transaction state and
   lease semantics are exactly the Phase-6/7 embedded behaviour.
   Own DDL (head-pinned admin sessions) advances the pin; RESULT_END/OK
   report the current pin.
4. PING is the heartbeat: it renews the lease (default TTL 300 s,
   `lease_ttl_millis`). Statement activity also renews. An expired
   lease errors 7005 and the client must reconnect and re-pin.
   PING before AUTH is allowed (no lease) for health checks.
5. BYE rolls back any open transaction, releases the lease (so the
   pinned revision can retire) and closes. Abrupt disconnect does the
   same cleanup server-side.

State-machine violations (QUERY before HELLO, duplicate HELLO, AUTH
twice, unknown message type) → ERROR 1012 fatal. QUERY before AUTH →
ERROR 1010 non-fatal. SQL/auth/role errors are non-fatal; the
connection stays usable (an error inside an explicit transaction puts
it in the aborted state until COMMIT/ROLLBACK, Postgres-style).

## Auth and roles

Users live in `<data_dir>/users.txt` (atomic tmp+rename writes,
0600 on Unix), one line per user:
`username \t role \t argon2id \t $argon2id$v=19$...` (PHC string).
Passwords are hashed with Argon2id (OWASP parameters m=19 MiB, t=2,
p=1; configurable); legacy PBKDF2-HMAC-SHA256 records verify and are
transparently rehashed to Argon2id on successful login. Unknown
users verify against a dummy Argon2id hash. No password is ever hardcoded: the first
admin comes from `VAZI_ADMIN_USER`/`VAZI_ADMIN_PASSWORD` at first
start (only when no users exist) or `vazi user create` (password via
`VAZI_USER_PASSWORD` or stdin). If no users exist, no admin password
is set and anonymous mode is off, the server refuses to start
(fail closed). User changes made by the CLI while the server runs are
picked up without restart (auth file reload on change).

Roles, enforced server-side per statement (multi-statement QUERY
checks every statement; EXPLAIN inherits its inner statement):

- `readonly`: SELECT / SHOW / DESCRIBE / EXPLAIN (of reads) / txn control
- `readwrite`: readonly + INSERT / UPDATE / DELETE
- `admin`: everything, including DDL

Violation → ERROR 1011. Note DDL is additionally frozen while a
migration is SERVING (Phase-6/7 rule) for every role.

## Server operation

`vazi-server` binary or `vazi server start|status|stop`
(pidfile `<data_dir>/vazi-server.pid`, `--detach` for background,
SIGTERM/SIGINT graceful shutdown: stop accepting, in-flight requests
finish, committed work is WAL-durable). Config: TOML-ish file
(`--config`, `key = value`; unknown keys and `admin_password` in the
file are rejected) + `VAZI_*` environment + CLI flags, in that
precedence order (flags win). Keys: host, port (default 7654),
data_dir, database, max_frame, max_connections (default 128),
allow_anonymous, lease_ttl_millis, pbkdf2_iterations,
read_timeout_secs, admin_username. Logs are structured
`ts_micros=… level=… event=… key=value` lines on stderr.
Thread-per-connection (std only); each session is independent.

Client CLI: `vazi query [--host --port --database --user --revision]
"<sql>"` and interactive `vazi connect` (password via
`VAZI_PASSWORD`).

## SDKs

Same conceptual API everywhere: `VaziClient`, connect, query,
prepared, transaction, ping/heartbeat, close, errors with codes.

- Rust: `sdk/rust` (`vazi-rs`) ✅ tested vs live server
- TypeScript: `sdk/typescript` (`@vazi/database`, Node `net`, `.d.ts`) ✅ tested
- Python: `sdk/python` (`vazi-python`, stdlib socket) ✅ tested
- Go/Java/.NET: compiled and passed in first GitHub CI run
  (2026-12-20). Kotlin: compile-verified locally after fixes, CI
  rerun pending. PHP/Swift/Dart: fixes applied after first CI
  failures, rerun pending — not yet claimed green.

Conformance scenario shared by the three tested SDKs:
`sdk/conformance/SCENARIO.md`; runner `sdk/conformance/run.sh`.
