# WP-6 KV-channel mTLS — 2026-12-22

The WP-6 KV shard channel (`vazi-cluster::remote`: coordinator ↔
shard-node RPC carrying records, scans, fences) was plaintext TCP
gated by an optional shared secret: a gate, not encryption, and no
per-node identity. It now supports mutual TLS, mirroring the SQL
shard channel's mTLS (`docs/SHARD_MTLS_2026-12-22.md`,
`vazi-server/src/tls.rs`): rustls with the ring provider,
certificates verified on both sides, no skip-verify mode anywhere.
This closes the "WP-6 KV channel is still plaintext" limit named in
that document.

## Configuration (all-or-none)

Set on **every** coordinator and shard node — either all of
CA/cert/key, or none. Partial configuration is a startup error
naming what is missing, never a silent plaintext fallback.

Library: `ClusterTlsConfig { ca_path, cert_path, key_path,
server_name }` (build with `ClusterTlsConfig::from_parts(..)` or
`from_env()`), passed as `tls: Some(..)` in
`ShardNodeServerOptions` (node) / `NetworkClusterOptions`
(coordinator), or attached to a single stub with
`RemoteShardNode::with_tls(..)`.

Shard-node process: `--tls-ca/--tls-cert/--tls-key` flags, or the
environment when no flags are given:

| Env | Meaning |
|---|---|
| `VAZI_CLUSTER_TLS_CA` | CA bundle both sides verify against |
| `VAZI_CLUSTER_TLS_CERT` | This process's certificate (node: server cert; coordinator: client cert) |
| `VAZI_CLUSTER_TLS_KEY` | Its private key (PEM PKCS#8/EC/RSA) |
| `VAZI_CLUSTER_TLS_SERVER_NAME` | Coordinator only: name node certificates are verified against (default: each node's dialed host) |

## Behaviour

- Coordinator: verifies the node certificate chains to the CA and
  matches the expected server name (dialed host by default, so node
  certificates need that host/IP as a SAN), and presents its client
  certificate. A failed handshake is an *unavailable* error — never
  a plaintext retry.
- Node: requires a client certificate chaining to the CA
  (`WebPkiClientVerifier`, no `allow_unauthenticated`). Plaintext,
  certificate-less and wrong-CA connections fail the handshake
  before any RPC frame is read; rejections are logged to stderr
  (`cluster_mtls_rejected`). Under mTLS nothing plaintext is ever
  written, including the connection-limit courtesy frame (excess
  connections are simply dropped).
- The shared secret (`VAZI_SHARD_SECRET`) still works as an
  additional gate inside the encrypted channel; it is no longer
  the only one.
- With mTLS configured, a non-loopback node bind no longer needs
  the secret or `allow_insecure_plaintext_remote` to start.
  Without it, the previous plaintext policy is unchanged.
- Unreadable/invalid CA/cert/key files fail node startup /
  coordinator bootstrap before binding or persisting any map
  state.
- Wire protocol, framing, routing, rebalance and fencing are
  unchanged inside the encrypted channel; plaintext deployments
  keep working exactly as before (additions only). One API note:
  `ShardNodeServerOptions` and `NetworkClusterOptions` gained a
  `tls` field, so exhaustive struct literals need `tls: None` (or
  `..Default::default()`).

## Proof

`crates/vazi-cluster/tests/cluster_mtls.rs` (5/5): correct mTLS +
secret serves real RPCs (hello/put/get) directly and through a
two-node `NetworkCluster` (put/get); wrong secret over mTLS,
a plaintext client with the right secret, a wrong-CA client
certificate, a coordinator trusting the wrong CA, raw plaintext
frame bytes, and TLS with no client certificate are all refused
with no frame served and no refused write landing; partial/broken
TLS configuration refuses node startup and coordinator bootstrap;
an mTLS node may bind non-loopback without a secret; plaintext
without TLS config still works. The existing `sharding` and
`network_sharding` suites pass unchanged.

## Honest limits

- Proof is loopback/one host; no WAN/independent-device proof yet.
- No CRL/OCSP revocation checking (same documented limit as the
  server's mTLS); rotate by replacing the CA/certificates.
- Certificate issuance/rotation is the operator's job (any CA);
  there is no built-in cluster PKI bootstrap yet. The coordinator
  loads its TLS material once at bootstrap, so rotated coordinator
  certificates need a coordinator restart.
- Any client certificate chaining to the CA is accepted as a
  coordinator — there is no per-node/per-coordinator authorization
  list on top of CA membership (the shared secret can narrow this).
- Cross-shard transactions/2PC remain refused, as before.
