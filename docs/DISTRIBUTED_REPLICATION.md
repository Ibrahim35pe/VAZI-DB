# Vazi DB — Leader–follower replication (first-class)

Status: **implemented and loopback-tested** (multi-server, real TCP/TLS on
one host; `crates/vazi-server/tests/replication.rs`, 8 tests). It has **not**
been multi-host tested. The older async WAL-shipping tool
(`tools/replication/`, [REPLICATION.md](REPLICATION.md)) is unchanged and
still available; this is the in-server replication mode. Replication and
consensus (Raft, [CONSENSUS_HA.md](CONSENSUS_HA.md)) are mutually exclusive
HA modes — enabling both is a startup error.

## Model

Logical transaction replication. Every committed write transaction on the
primary — autocommit statement or explicit transaction, on the primary
database or an extra database (`CREATE DATABASE`) — becomes one entry in a
per-database, hash-chained replication log
(`<data_dir>/replication/log-<db>.bin`, fsynced before the local commit
completes). Entries carry SQL2-encoded commands (statement + bound
parameters + authenticated actor, the same encoding consensus mode uses).
A standby applies each entry through the real storage/transaction engine,
in one local transaction together with its applied-sequence watermark
(`_vazi_replication_applied`, a reserved table in each replicated
database — do not modify or drop it).

Consequences, same as consensus mode:

- Writes must be deterministic: volatile functions (`now()`,
  `gen_random_uuid()`, `random()`, sequences via `nextval()`, …) are
  rejected on the primary, including `DEFAULT now()` in `CREATE TABLE`.
- SQL-level `PREPARE`/`EXECUTE`, server-path `COPY`, and
  `EXPLAIN ANALYZE` of a write are rejected; use protocol-level prepared
  statements / PG `COPY FROM STDIN` (which replicates).
- Schema-migration lifecycle, evolution-gate apply and streaming-blob
  mutations are refused in replication mode (they would write to one node
  only). Store media in a `BINARY` column instead of blobs.
- Users, tokens and database creation/drop/grants are **not** replicated:
  provision identities on each node; a standby auto-creates an extra
  database it is told to replicate, but `DROP DATABASE` does not propagate.

## Synchronous and asynchronous standbys

Each registered standby is `sync` or `async`, per registration:

- **Sync**: the client write is acknowledged only after **every** sync
  standby registered for that database confirms it applied the entry.
  - Standby not connected: the write is rejected *before executing*
    (`replication_sync_policy=fail`, default) or waits for it to connect
    (`block`).
  - Standby connected but paused/stalled: the write waits for the ack;
    on `replication_sync_timeout_ms` (default 5000, `fail` policy) the
    client gets an error stating the transaction **is** committed on the
    primary and will reach the standby — it is never acknowledged early.
    `block` waits indefinitely. This mirrors PostgreSQL synchronous
    replication semantics.
  - If no sync standby is registered for a database, writes do not wait.
- **Async**: entries stream in the background. Lag is exposed per standby
  and database in `GET /v1/admin/replication/status`
  (`lag_entries`, `lag_ms`, `last_ack_age_ms`) and audited while nonzero.
  Standbys serve reads (read replicas) and reject client writes as
  read-only.

## Standby registry and isolation

An admin registers each standby on the primary with an identity and the
databases it may replicate:

```bash
curl -X POST localhost:7655/v1/admin/replication/standbys \
  -H 'Authorization: Bearer <admin-token>' \
  -d '{"id":"standby1","databases":["primary_db"],"mode":"sync","secret":"…"}'
```

- `secret` is stored only as SHA-256 (`<data_dir>/replication/standbys.txt`,
  mode 0600). Omit it (and give no `cert_fingerprint`) and a secret is
  generated and returned exactly once.
- `cert_fingerprint` pins the standby's mTLS client certificate
  (SHA-256 hex of the leaf DER); a different certificate is rejected even
  with the right secret. With a fingerprint and no secret, the
  certificate is the credential.
- Unregistered identities, wrong credentials/fingerprints, and requests
  for databases outside the registration are rejected, receive no data,
  and are audited. A standby registered for database A cannot receive
  database B.

## Transport encryption

The replication listener is a dedicated TCP port. When server TLS is
configured (`tls_cert`/`tls_key` or `tls_self_signed`) the replication
port is TLS, and mTLS when `tls_client_ca` is set
(`tls_require_client_cert` to require client certificates); plaintext
connections are rejected at handshake. `replication_tls_require=true`
refuses to start a plaintext replication listener (primary) or a standby
without `replication_tls_ca` (there is no insecure mode). Without TLS the
port is plaintext and logs a warning — loopback/trusted networks only,
since the standby credential and data travel unencrypted.

Standby-side TLS: `replication_tls_ca` (verify the primary),
`replication_tls_cert`/`replication_tls_key` (client certificate),
`replication_tls_server_name` (default `localhost`).

## Configuration

Primary:

```ini
replication_port = 7656
replication_id = primary1
replication_sync_policy = fail        # or block
replication_sync_timeout_ms = 5000
replication_tls_require = true        # with server TLS configured
```

Standby:

```ini
replication_port = 7656               # listener starts on promotion
replication_id = standby1
replication_primary = primary-host:7656
replication_databases = primary_db    # comma-separated
replication_secret_file = /path/to/secret   # or VAZI_REPLICATION_SECRET
replication_tls_require = true
replication_tls_ca = /path/to/ca.pem
replication_tls_cert = /path/to/client-cert.pem
replication_tls_key = /path/to/client-key.pem
```

All keys also exist as `VAZI_REPLICATION_*` environment variables and
`vazi-server --replication-*` flags. The secret itself is never accepted
from the config file.

Role/epoch/follow-target persist in `<data_dir>/replication/state.txt`
and win over config on restart: a promoted standby does not revert to
following the old primary, and a fenced primary stays fenced. Change role
only through the admin promote/rejoin endpoints.

## Initial sync, catch-up, divergence

A standby with no base receives a consistent logical snapshot (dump taken
under the per-database write lock at a known log sequence; chunked over
the wire), installs it, then streams entries after that sequence. The
local database must be empty for a first snapshot. On reconnect the
standby reports its applied sequence and entry hash; the primary verifies
the hash chain at that sequence. Divergence (standby ahead, or hash
mismatch) is rejected — never silently merged. Recovery is an explicit
resync: `POST /v1/admin/replication/rejoin {"primary":"host:port",
"resync":true}` wipes the local replicated databases and re-snapshots.

Snapshot fidelity is that of the logical dump (tables, rows, indexes,
views, sequences): grants, triggers, RLS policies and other catalog
objects the dump does not carry are not in the snapshot (they replicate
only if created by replicated DDL after the snapshot). Treat a snapshot
standby's catalog accordingly.

## Promotion, fencing, rejoin

Promotion is manual (no automatic failover):

```bash
curl -X POST localhost:7655/v1/admin/replication/promote \
  -H 'Authorization: Bearer <admin-token>' -d '{"port":7656}'
```

The standby becomes primary at `epoch+1`, starts its replication
listener, and sends a fence message to the old primary (authenticated as
the registered standby it was). A fenced primary rejects writes with a
clear error and keeps serving reads. If the old primary is unreachable,
the fence fails (reported in the response and audit) and it will keep
accepting writes until an operator fences/demotes it — the split-brain
limit of manual promotion; confirm the old primary is stopped or fenced
before promoting when it matters. All sync-acknowledged writes are
present on the promoted node; async writes may lag (check status first).

The old primary rejoins as a standby of the new primary (register it
there first, with the credential in its own
`VAZI_REPLICATION_SECRET`/secret file):

```bash
curl -X POST old-primary:7655/v1/admin/replication/rejoin \
  -H 'Authorization: Bearer <admin-token>' \
  -d '{"primary":"new-primary:7656","databases":["primary_db"]}'
```

It catches up from its applied sequence (hash-verified) and streams.

`POST /v1/admin/replication/pause` / `resume` pause standby apply
(acks stop; sync writes then wait/fail, async lag grows) for maintenance
and testing.

## Admin surface and audit

Admin-only HTTP (also `ServerHandle` methods for embedders):
`GET /v1/admin/replication/status`,
`GET|POST /v1/admin/replication/standbys`,
`DELETE /v1/admin/replication/standbys/{id}`,
`POST /v1/admin/replication/promote|rejoin|pause|resume`.

Every register/unregister/connect/disconnect/reject/sync-ack/lag/
snapshot/promote/fence/rejoin/pause/resume event is appended to the
persisted audit log under category `replication`, with peer, database,
sequence and epoch — never secrets — queryable via
`GET /v1/admin/audit?category=replication`.

## Wire protocol

Length-prefixed frames: `u32 BE length + payload`; payload is a type byte
plus fields (text/binary = `u32 BE length + bytes`, integers BE).
Standby→primary: `HELLO(1)` id, secret, resync flag, per-database
(name, applied_seq, applied_hash_hex, has_base); `ACK(2)` database, seq;
`FENCE(3)` id, secret, new_epoch, new_primary_id.
Primary→standby: `HELLO_OK(16)` primary_id, epoch, per-database seq;
`ENTRY(17)` database, epoch, seq, ts_micros, hash_hex, commands;
`SNAPSHOT_BEGIN(18)/CHUNK(19)/END(20)`; `HEARTBEAT(21)`;
`ERROR(22)` message; `FENCE_OK(23)`.

## Honest limits

- Loopback-tested only; not multi-host, not WAN-latency tested. Sync
  ack latency is one apply round-trip per write transaction, and writes
  to one database serialize through the replication write lock.
- Snapshot capture (dump + LSN) still happens under the per-database
  write lock, but chunks are sent after the lock is released, so
  writes continue during transmission (Phase 3 WP-5). The in-memory
  dump capture itself still blocks writes briefly.
- The replication log is pruned up to the lowest LSN confirmed by
  every registered standby (see Phase 3 section below); a standby
  that never returns blocks pruning past its last ack until it is
  unregistered, so primary disk usage still needs monitoring.
- Manual promotion only; fencing is best-effort (see above). For
  automatic failover use consensus mode instead.
- One primary per database set; no multi-primary, no cascading standbys
  (a standby serves catch-up only after promotion).
- Logical replication limits above (deterministic writes, dump-fidelity
  snapshots, identities/blobs/migrations not replicated).
- A sync write that times out is committed on the primary (documented
  above); clients must not blindly retry non-idempotent writes.


## Phase 3 additions (LSN, pruning, timeline, safe promotion)

- **LSN naming.** The per-database `seq` is the LSN; admin status
  exposes `*_lsn` fields additively next to the existing `*_seq`.
- **Log pruning.** Entries are pruned only up to the lowest LSN
  confirmed applied by every registered standby for that database,
  minus `replication_log_prune_margin_entries` (default 0), always
  keeping at least `replication_log_retention_entries` recent
  entries (default 1024). Configure via config file,
  `VAZI_REPLICATION_LOG_RETENTION_ENTRIES` /
  `VAZI_REPLICATION_LOG_PRUNE_MARGIN_ENTRIES`, or
  `--replication-log-retention-entries` /
  `--replication-log-prune-margin-entries`. A standby returning
  behind the pruned base is forced into an explicit snapshot
  resync, never silently merged. Unregistering a dead standby is
  what lets pruning move past its last ack.
- **Timeline.** Each promotion opens a timeline (new epoch)
  recording parent epoch and fork LSN/hash per database; rejoin
  verifies the fork point against the hash chain.
- **Safer manual promotion.** Before promoting, the standby probes
  the old primary: promotion is refused when the standby is behind
  the old primary's committed LSN, when its history diverges, or
  while apply is paused. Disaster recovery can override the
  lag/paused refusal explicitly with `{"force": true}` on
  `POST /v1/admin/replication/promote` (admin-only, audited as
  `forced=true`); divergence is never overridden. If the old
  primary is unreachable, promotion proceeds only with no known
  lag and the response states plainly that the old primary may
  still accept writes until fenced — that split-brain window is
  inherent to manual promotion; automatic failover with
  split-brain safety is consensus mode.

Proof level remains loopback / multiple processes on one host;
not multi-host or WAN tested (see `docs/MULTI_HOST_TEST_PLAN.md`).
