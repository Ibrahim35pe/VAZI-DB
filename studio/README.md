# VAZI Studio (Phase 12)

Zero-dependency vanilla HTML/CSS/JS admin UI, no build step. Embedded
into `vazi-server` (`crates/vazi-server/src/static_files.rs`) and
served at `http://127.0.0.1:7655/studio/`.

Login is an **admin API token**, verified against the real server
(`GET /v1/metrics`) and kept in `sessionStorage` only. Create one with
`vazi token create <data-dir> studio admin`.

Panels — every number is a live REST response, no fake metrics:

- **Overview**: health, database, active revision, uptime, query/error
  counters, active sessions, change seq.
- **Schema explorer**: tables/columns with stable FieldId/CanonicalId,
  indexes, revision list (status/branch/fingerprint), and a
  revision-to-revision diff computed live by FieldId.
- **Migration center**: list with state/progress/history/blocked reason;
  create from manifest, validate, plan, stage (backfill), activate,
  drain (remaining leases), retire, rollback — all real engine calls
  (`POST /v1/migrations/{validate,plan,stage,activate,drain,retire,rollback}`).
- **Query workspace**: SQL with revision pin, EXPLAIN / EXPLAIN ANALYZE.
- **Monitoring**: all `/v1/metrics` counters (incl. WAL bytes/LSN),
  active session leases (`GET /v1/admin/sessions`), recent change log.
- **Security**: users and API tokens CRUD (tokens shown once, stored
  server-side as SHA-256 hashes).
- **Connected apps**: live session leases grouped by client
  name/version + pinned revision.

Arabic/English toggle with RTL, responsive. Plain HTTP only (no TLS
yet) — loopback/trusted networks.

Tests (spawn the real server, verify every API the UI calls):

```sh
cargo build -p vazi-server
node --test studio/tests/studio.test.mjs
```
