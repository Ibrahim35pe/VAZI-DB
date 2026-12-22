# SDK TLS and SQL shard routing

Two capabilities that work together in a distributed deployment:
every language SDK can connect over TLS with certificate
verification, and the server routes SQL for declared sharded tables
to the shard nodes that own the data.

## SDK TLS: one contract, every stack

All SDKs — Rust, TypeScript, Python, Go, Java, Kotlin, PHP, Swift,
Dart and .NET — speak VZP over TLS under the same contract:

- **Plain TCP is the default; TLS is opt-in.** Set the CA bundle PEM
  path (`TLSCAPath` / `tlsCaPath` / `TlsCaPath`, per language
  convention) to enable it.
- **Verification is always on.** There is no insecure/skip-verify
  option in any SDK. The server certificate must chain to a CA in
  your bundle — or be the server's generated self-signed development
  certificate itself, pinned — and must match the server name
  (`TLSServerName` / `tlsServerName` / `TlsServerName`, default: the
  host; sent as SNI where the stack supports it). Minimum TLS 1.2
  everywhere.
- A wrong CA, a wrong name, a missing bundle, or a bundle without a
  `CERTIFICATE` block fails the connection before any VZP frame is
  sent. Setting only a server name without a CA bundle is an explicit
  error (code 1012), never silent plaintext.

Each SDK uses its platform's native TLS stack with the bundle as the
only trust anchor:

| SDK | Stack | Trust anchor | Hostname check |
|---|---|---|---|
| Go | `crypto/tls` | `x509.CertPool` from the PEM bundle only | `tls.Config.ServerName` |
| Java | JSSE `SSLSocket` | `TrustManagerFactory` over a keystore built from the bundle only | `SSLParameters` endpoint identification `HTTPS` |
| Kotlin | JSSE (as Java) | same | same |
| PHP | `stream_socket_client("tls://…")` | `cafile` = bundle, `allow_self_signed=false` | `verify_peer` + `verify_peer_name` + `peer_name`, SNI on |
| Dart | `SecureSocket.secure` | `SecurityContext(withTrustedRoots: false)` + bundle certificates | `host:` argument (SNI + name verification) |
| .NET | `SslStream.AuthenticateAsClient` | `X509ChainPolicy` `CustomRootTrust` with the bundle as the only trust store | `TargetHost`; ADO.NET connection string keys `TlsCaPath=` / `TlsServerName=` |
| Swift (Linux) | OpenSSL | `SSL_CTX_load_verify_locations(bundle)`, peer verification required | `SSL_set1_host` (IP literals via `X509_VERIFY_PARAM_set1_ip_asc`) + SNI |
| Swift (Apple) | Network framework + Security | `SecTrustSetAnchorCertificates(bundle)`, anchors only | `SecPolicyCreateSSL(true, serverName)` + trust evaluation; SNI when the name differs from the host |

Each SDK's TLS tests run a fake VZP server behind a real TLS listener
and assert the full contract: pinned connect and ping succeed (by
name and by IP with a server-name override), while a wrong CA, a
wrong server name, plaintext against the TLS listener, a missing or
invalid bundle, and a server name without a CA are all rejected.

## SQL shard routing in the server path

The server routes statements on declared sharded tables to shard
nodes, on all three frontends — VZP, HTTP (queries and transactions)
and PostgreSQL-wire (simple and extended protocol). Everything else
executes on the local session exactly as in a single-node deployment.

### Configuration (opt-in)

| Setting | Meaning |
|---|---|
| `shard_members` | Coordinator members, `id=host:port,...` |
| `shard_num_shards` | Number of shards |
| `shard_tables` | Declared sharded tables, e.g. `users:id,orders:user_id` |
| `shard_node_id` + `shard_node_listen` | Serve this process's primary database as a shard node |

Coordinator and node roles can coexist in one process. A client
`CREATE TABLE` for a declared table is broadcast to every member;
undeclared tables stay local. With no shard configuration, behaviour
is unchanged. The coordinator↔node channel itself supports mutual
TLS (`shard_tls_ca` / `shard_tls_cert` / `shard_tls_key`), with the
shared shard secret as an additional gate.

### Behaviour

- **Routing is explicit.** A statement on a declared table that the
  router cannot place (for example a cross-shard JOIN or an unkeyed
  UPDATE) returns a clear error to the client; it never runs against
  the coordinator's local database, which does not hold the sharded
  data.
- **Transactions.** `BEGIN` opens a managed transaction spanning the
  local database and the shards it touches; cross-shard writes commit
  atomically through two-phase commit. Any statement error aborts the
  managed transaction (PostgreSQL semantics), including the
  PostgreSQL extended-protocol implicit batch.
- **Auth first.** Authentication, per-database access and role checks
  run at the coordinator before routing, as for local statements.
- **Degradation is surfaced.** If some owners are unavailable for a
  routed outcome, the result carries a
  `WARNING: shard routing degraded: …` note (a NoticeResponse on the
  PostgreSQL path) and the event is logged.
- **Membership** is operator-driven: raise `shard_epoch` on every
  coordinator to fence stale ones.

### Verified behaviour

The shard-wiring suite (6/6) covers HTTP routing end to end, HTTP
transactions, VZP routing with prepared statements and transactions,
PostgreSQL simple/extended routing and transactions, degraded-write
surfacing, and configuration validation with the disabled path
unchanged.
