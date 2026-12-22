# SDK TLS (seven SDKs) + SQL shard wiring (2026-12-22)

Follow-up to `docs/FULL_REVIEW_FIXES_2026-12-22.md`, which left two
named gaps: seven SDKs without TLS, and SQL sharding not wired into
the server client path. Both are now implemented. This page records
what exists, how it was verified, and what is still unproven.
Nothing here was pushed to the repository without Ibrahim's
approval.

## SDK TLS: one contract, seven stacks

All seven SDKs (Go, Java, Kotlin, PHP, Swift, Dart, .NET) now speak
VZP over TLS under the same contract the Rust/TypeScript/Python SDKs
already had:

- **Plain TCP remains the default.** TLS is opt-in by setting the CA
  bundle PEM path (`TLSCAPath` / `tlsCaPath` / `TlsCaPath`). There is
  no system-roots mode and **no insecure/skip-verify option**
  anywhere: verification is always on.
- The server certificate must chain to a CA in that bundle — or be
  the server's generated self-signed dev `cert.pem` itself
  (pinning) — **and** match the server name (`TLSServerName` /
  `tlsServerName` / `TlsServerName`, default: host; sent as SNI
  where the stack supports it). Minimum TLS 1.2 everywhere.
- A wrong CA, a wrong name, a missing bundle, or a bundle without a
  `CERTIFICATE` block fails before any VZP frame is sent.
- Setting **only** the server name without a CA bundle is an
  explicit error (code 1012), never silent plaintext. (This guard
  was added in the 2026-12-22 review pass; the Rust/TypeScript/
  Python SDKs still silently ignore a lone server name — same
  footgun, not yet fixed there.)

Per SDK:

| SDK | Stack | Trust anchor | Hostname check |
|---|---|---|---|
| Go | `crypto/tls`, `tls.DialWithDialer` | `x509.CertPool` from the PEM bundle only | `tls.Config.ServerName` (built-in verification) |
| Java | JSSE `SSLSocket` over the connected socket | `TrustManagerFactory` over a keystore built from the bundle only | `SSLParameters` endpoint identification `HTTPS` |
| Kotlin | same JSSE path as Java | same | same |
| PHP | `stream_socket_client("tls://…")` | `cafile` = bundle, `allow_self_signed=false` | `verify_peer` + `verify_peer_name` + `peer_name`, SNI on |
| Dart | `SecureSocket.secure` over the connected socket | `SecurityContext(withTrustedRoots: false)` + `setTrustedCertificates(bundle)`; no `onBadCertificate` | `host:` argument (SNI + name verification) |
| .NET | `SslStream.AuthenticateAsClient` | `X509ChainPolicy` `CustomRootTrust` with the bundle as the only custom trust store; revocation `NoCheck` (matches the server's documented no-CRL/OCSP limit) | `TargetHost` (built-in chain + hostname verification). The ADO.NET connection string takes `TlsCaPath=` / `TlsServerName=` keys |
| Swift (Linux) | OpenSSL via the `CVaziOpenSSL` system-library target (`shim.h`); build-time `libssl-dev` / pkg-config `openssl`, linked only on Linux | `SSL_CTX_load_verify_locations(bundle)`, `SSL_VERIFY_PEER \| SSL_VERIFY_FAIL_IF_NO_PEER_CERT`, `SSL_get_verify_result() == 0` required | `SSL_set1_host` (or `X509_VERIFY_PARAM_set1_ip_asc` for IP literals) + SNI; return values checked so hostname verification cannot be silently off |
| Swift (Apple) | Network framework `NWConnection` + Security verify block | `SecTrustSetAnchorCertificates(bundle)` + `SecTrustSetAnchorCertificatesOnly(true)` | `SecPolicyCreateSSL(true, serverName)` + `SecTrustEvaluateWithError`; SNI set when the name differs from the host |

### TLS tests (per SDK, not yet run in CI)

Each SDK gained a TLS test with the same shape: a fake VZP server
(HELLO_OK / PONG / BYE_OK) behind a real TLS listener using a
self-signed certificate shaped like the server's generated dev cert
(CA:FALSE, SAN `localhost` / `127.0.0.1` / `::1`, test-only key,
valid to 2036; .NET generates its equivalent at runtime). The tests
assert: pinned connect + ping succeeds (by name and by IP with a
server-name override); wrong CA, wrong server name, plaintext
against the TLS listener, missing bundle, garbage bundle, and
server-name-without-CA are all rejected. Files:
`sdk/go/tls_test.go`, `sdk/java/src/test/java/io/vazi/TlsTest.java`,
`sdk/kotlin/src/test/kotlin/io/vazi/TlsTest.kt`,
`sdk/php/tests/TlsTest.php`, `sdk/dart/test/tls_test.dart`,
`sdk/dotnet/Vazi.Tests/TlsTests.cs` (plus a connection-string keys
test), `sdk/swift/Tests/VaziTests/TlsTests.swift` (fake server is
OpenSSL-based, so it runs on Linux CI; on Apple platforms the test
skips loudly and the NWConnection/Security path is static-review
only). Each SDK README documents the options with an example.

### Verification status (honest)

- **No Go/Java/Kotlin/PHP/Swift/Dart/.NET toolchain exists on this
  machine** (checked 2026-12-22), so none of the seven TLS
  implementations or their tests has been compiled or run here.
  This is a **static review**; the existing CI jobs
  (`sdk-go`, `sdk-java`, `sdk-kotlin`, `sdk-php`, `sdk-dotnet`,
  `sdk-swift`, `sdk-dart` in `.github/workflows/ci.yml`, each
  running the SDK's full test suite) are the proof, and they run
  only after this work is pushed. The Swift CI job additionally
  needs `libssl-dev`/`pkg-config` on the runner; a step installing
  them was added to `ci.yml` locally — workflow files must be
  uploaded by Ibrahim himself (the GitHub connector refuses them).
- What *was* executed here: the OpenSSL design point shared by the
  PHP and Swift-Linux stacks — pinning a CA:FALSE self-signed cert
  as the trust anchor, with hostname verification — was reproduced
  against `openssl s_server` with the exact test certificate, both
  via Python's `ssl` (OpenSSL) and via a small C program calling
  the same functions as the Swift shim (`SSL_CTX_load_verify_
  locations`, `SSL_VERIFY_PEER|FAIL_IF_NO_PEER_CERT`,
  `SSL_set1_host` / `X509_VERIFY_PARAM_set1_ip_asc`, SNI,
  `SSL_get_verify_result`): pinned+`localhost` OK, pinned+IP OK,
  wrong CA rejected (verify 18), wrong name rejected (verify 62,
  hostname mismatch). That proves the OpenSSL semantics, not the
  Swift/PHP code around them.
- Known per-stack risks CI must settle: Java/Kotlin trust-anchor
  handling of a CA:FALSE leaf, .NET `CustomRootTrust` with a
  CA:FALSE leaf (expected to work on the Linux/OpenSSL backend via
  partial-chain semantics; Windows/Schannel unproven), Dart
  `SecureSocket.secure` name verification with an IP host +
  override, PHP `crypto_method` restriction on `tls://`, and the
  whole Swift Apple path (no fake-server test there).

## SQL shard wiring: router in the server client path

`crates/vazi-server/src/shard_wiring.rs` wires the `shard_router`
library into the live client paths. All three frontends — **VZP,
HTTP (query + transactions), and PostgreSQL-wire (simple and
extended protocol)** — funnel through `Shared::execute_routed`,
which routes statements on declared sharded tables through
`ShardRouterSession` and executes everything else on the local
session exactly as before.

- **Opt-in only.** `shard_members` (`id=host:port,...`) +
  `shard_num_shards` enable coordinator routing; `shard_tables`
  (`users:id,orders:user_id`) declares sharded tables (a client
  `CREATE TABLE` for a declared table is broadcast to every member;
  undeclared tables stay local). A server can also serve its own
  primary database as a shard node (`shard_node_id` +
  `shard_node_listen`); coordinator and node roles can coexist in
  one process. With no shard config, behaviour is unchanged.
- **Refusals are explicit, never silent local fallback.** A
  statement the router refuses (cross-shard JOIN, unkeyed
  UPDATE/DELETE, scatter aggregate, …) or that references a
  declared table in an unroutable way (TRUNCATE, GRANT, CREATE
  VIEW/TRIGGER/POLICY over it, COPY, EXPLAIN, DESCRIBE, mixed
  JOIN/subquery, …) is refused to the client — it never runs
  against the coordinator's local database, which does not hold
  the sharded data.
- **Transactions.** `BEGIN` opens a managed transaction (local
  engine transaction + router session pinned to one shard by its
  first keyed statement). Reads may touch both sides; writes may
  touch only one — there is no 2PC between the local database and
  a shard, nor across shards. Any statement error aborts the
  managed transaction (PostgreSQL semantics); the PG
  extended-protocol implicit batch uses the same managed
  transaction, so a failed batch rolls its shard writes back too.
- **Auth.** Authentication, per-database access and role checks run
  at the coordinator before routing, as for local statements.
  Table/column grants are **not** enforced on shard nodes (node
  sessions carry no client identity; the shared shard secret is a
  cluster credential), so GRANT/REVOKE on a sharded table is
  refused rather than recorded where it would not be enforced.
- **Degradation is surfaced.** A routed outcome with unavailable
  owners / missing scatter shards appends a
  `WARNING: shard routing degraded: …` note to the result message
  (a PG NoticeResponse on the PG path) and logs it.

### Verification

`crates/vazi-server/tests/shard_wiring.rs` — **6/6 passed** when
re-run locally on 2026-12-22 (`cargo test -p vazi-server --test
shard_wiring`, three node servers + coordinator on loopback):
`http_routing_end_to_end`,
`http_transactions_single_shard_and_mixing_refusal`,
`vzp_routing_prepared_and_transactions`,
`pg_routing_simple_extended_and_transactions`,
`degraded_write_is_surfaced_not_hidden`,
`config_validation_and_disabled_unchanged`.

### Honest limits

- **One host only.** Loopback, multiple processes on one machine.
  No multi-host / WAN / independent-device / power-loss proof for
  sharding (or consensus); still pre-production.
- The **shard channel is plaintext TCP** with an optional shared
  secret (`VAZI_SHARD_SECRET` / secret file): a gate on a trusted
  network, not encryption. No TLS on the shard channel yet.
- Routing applies to the **primary database only**; extra named
  databases (`multidb`) execute locally. Consensus mode and
  leader–follower replication are refused in combination with
  shard routing/node mode at startup — composing them is not
  proven.
- Cross-shard transactions/JOINs/subqueries/aggregates are refused
  or bounded scatter-gather with an explicit row cap; no 2PC, no
  Raft group per shard. Not a Spanner/CockroachDB-class claim.
- Membership changes are operator-driven (raise `shard_epoch` on
  every coordinator to fence stale ones); no automatic
  rebalancing proof on independent machines.
