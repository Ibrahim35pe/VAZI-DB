# Vazi DB — Final report (v0.1.0, Phases 0–13, 2026-12-19)

Independent native Rust database: own page storage, WAL, B+Tree, MVCC
and SQL engine; zero external crates; no SQLite/Postgres underneath.
Apache-2.0. **NOT PUBLISHED** to any registry (packaging/PUBLISHING.md).

## Phase table
| phase | scope | status |
|---|---|---|
| 0 | semantic types, versioned encoding, stable FieldIDs, error codes | ✅ tested |
| 1 | pages/heap/WAL/recovery/buffer pool/checkpoint/B+Tree | ✅ tested |
| 2 | MVCC, isolation levels, no-wait locks | ✅ tested |
| 3 | SQL DDL/DML/SELECT/JOIN/GROUP BY/EXPLAIN | ✅ tested |
| 4 | versioned schema revisions, branches, diff/merge | ✅ tested |
| 5 | semantic transformation engine + classification | ✅ tested |
| 6 | multi-version compatibility runtime, pinned sessions/leases | ✅ tested |
| 7 | migration engine lifecycle + §27 demo | ✅ tested |
| 8 | VZP/1 protocol, server, auth/roles, Rust/TS/Python SDKs | ✅ tested |
| 9 | HTTP REST, WebSocket change feed, PG-wire, integrations | ✅/🟡 (JDBC/ODBC/framework sources untested, labelled) |
| 10 | SDK breadth sources, codegen, init, import, VS Code/Docker/CI | 🟡/⛔ (7 SDKs UNTESTED-NO-TOOLCHAIN; Docker/CI unbuilt) |
| 11 | Developer Portal embedded /portal | ✅ tested (Node, no browser automation) |
| 12 | VAZI Studio embedded /studio | ✅ tested (Node, no browser automation) |
| 13 | backup/restore/PITR, audit log, kill -9 crash test, benchmarks, packaging | ✅ tested (limits below) |

## §25 checklist scoring (honest)
The original specification text (§§1–27 + start of §28) was truncated
in transmission and the verbatim §25 checklist is **not in this
repository** (see SPEC.md provenance note). The table below therefore
scores the acceptance areas reconstructed from the spec summary and
phase commissions — it is not a quote of §25, and items are scored
only on implemented+tested evidence.

| acceptance area | score | evidence / gap |
|---|---|---|
| Independent engine (no wrapped DB) | ✅ | own storage/WAL/index/MVCC/SQL; zero external crates (SBOM) |
| Stable FieldIDs, rename without rewrite | ✅ | Phase 4 tests |
| Semantic types + transformations | ✅ | Phase 0/5; sample-based reversibility, not proof for arbitrary expressions |
| Self-evolving versioned schema | ✅ | revisions/branches/merge, Phase 4 |
| Old+new clients simultaneously | ✅ | pinned sessions, projection, §27 e2e both directions |
| Migration lifecycle incl. rollback | ✅ | Phase 7; rollback only with verified inverse (by design) |
| Transactions/MVCC/isolation | ✅ | Phase 2; SSI-lite exact guarantee documented, no vacuum |
| SQL surface | 🟡 | broad subset; no FK/CHECK/subqueries/UNION/CTE/views/triggers, single-column PK/index |
| Wire protocol + server + auth | 🟡 | VZP/1 + REST + WS + PG-wire tested; **no TLS**, PBKDF2 not Argon2id |
| SDKs | 🟡 | Rust/TS/Python tested + conformance; Go/Java/Kotlin/PHP/.NET/Swift/Dart UNTESTED-NO-TOOLCHAIN |
| Developer portal + Studio | ✅ | embedded, live APIs, Node tests; no real-browser test |
| Backup/restore/PITR | 🟡 | real + tested; offline/quiesced only, no incremental/hot backup, PITR not before base |
| Audit log | ✅ | persisted, admin REST/CLI, no secrets; no rotation |
| Crash recovery | ✅ | kill -9 committed-prefix test; corruption detected |
| Benchmarks | 🟡 | measured 100k rows on build VM, single run, cheap fsync |
| Packaging/release | 🟡 | dist binaries + SHA256SUMS + install.sh + SBOM; NOT PUBLISHED anywhere |
| Replication / encryption at rest / TLS | ⛔ | not implemented, not claimed |

## Test totals (2026-12-19, this VM)
- Rust workspace (`cargo test --workspace`): **132 passed, 0 failed**
  (includes Phase 13: 4 CLI backup/PITR/corruption/crash tests,
  1 server audit REST test, 2 audit unit tests)
- TypeScript SDK (`node --test sdk/typescript/test/*.test.js`): **8 passed**
- Python SDK (`python3 -m unittest discover -s sdk/python/tests`): **6 passed**
- Developer Portal + Studio (`node --test developer-portal/tests/*.test.mjs studio/tests/*.test.mjs`): **14 passed**
- Conformance (`sdk/conformance/run.sh`): Rust SDK 5 + TS 8 + Python 6, all passed
  (TS/Python counts overlap the lines above; not double-counted)
- `cargo clippy --workspace --all-targets`: clean. `cargo fmt --check`: clean.
- Benchmarks: benchmarks/RESULTS.md (100k rows, build VM label).

## Known limits (first screen, not buried)
No TLS (loopback/trusted networks only); no replication; no
encryption at rest; PBKDF2 not Argon2id; in-memory B+Tree indexes
rebuilt on open; ~8 KiB record limit (no overflow pages); no vacuum
(old versions + change-log segments accumulate, retention unbounded);
heap delete-holes in older pages not reused; single process per data
dir, one database per server; DDL non-transactional; offline backups
only; PITR only back to the base backup; 7 SDKs + JDBC/ODBC +
VS Code/Docker/CI untested/unbuilt and labelled; name/trademark
"VAZI" not cleared; nothing published.

## Delivery
`vazi-db-v0.1.0.zip` (source + docs + SDKs + portal + studio + dist,
excluding target/ and test data) is produced alongside this report;
its size and SHA-256 are stated in the delivery message (a file cannot
contain its own hash). Verify inside the zip with
`(cd dist && sha256sum -c SHA256SUMS)`, then `./install.sh`.
