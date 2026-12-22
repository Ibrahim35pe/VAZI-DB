# Cluster channel mutual TLS

The KV shard channel between a coordinator and its shard nodes —
the RPC path carrying records, scans and fences — supports mutual
TLS (mTLS): both sides present certificates, both sides verify them
against a shared CA, and every frame travels encrypted. Verification
is always on; there is no skip-verify mode.

## Configuration

Set all three of CA, certificate and key on **every** coordinator and
shard node. The configuration is all-or-none: a partial set is a
startup error naming what is missing, so a node never silently falls
back to plaintext.

Shard-node process flags: `--tls-ca`, `--tls-cert`, `--tls-key`.
When no flags are given, the environment is used:

| Env | Meaning |
|---|---|
| `VAZI_CLUSTER_TLS_CA` | CA bundle both sides verify against |
| `VAZI_CLUSTER_TLS_CERT` | This process's certificate (node: server cert; coordinator: client cert) |
| `VAZI_CLUSTER_TLS_KEY` | Its private key (PEM PKCS#8/EC/RSA) |
| `VAZI_CLUSTER_TLS_SERVER_NAME` | Coordinator only: name node certificates are verified against (default: each node's dialed host) |

From the library, build a `ClusterTlsConfig { ca_path, cert_path,
key_path, server_name }` (or `ClusterTlsConfig::from_env()`) and pass
it as `tls: Some(..)` in `ShardNodeServerOptions` (node) or
`NetworkClusterOptions` (coordinator), or attach it to a single stub
with `RemoteShardNode::with_tls(..)`.

## Behaviour

- The coordinator verifies that the node certificate chains to the CA
  and matches the expected server name (the dialed host by default,
  so node certificates carry that host/IP as a SAN), and presents its
  own client certificate. A handshake that does not verify is reported as an
  unavailable error.
- The node requires a client certificate chaining to the CA.
  Plaintext, certificate-less and wrong-CA connections fail the
  handshake before any RPC frame is read, and rejections are logged
  (`cluster_mtls_rejected`).
- The shared secret (`VAZI_SHARD_SECRET`) works as an additional gate
  inside the encrypted channel.
- With mTLS configured, a node can bind a network address
  directly. Deployments without TLS configuration keep working
  exactly as before — the wire protocol, framing, routing, rebalance
  and fencing are unchanged inside the encrypted channel.
- Unreadable or invalid CA/certificate/key files fail startup before
  the node binds or the coordinator persists any map state.

## Verified behaviour

The mTLS test suite (5/5) covers: correct mTLS plus secret serving
real RPCs (hello/put/get) directly and through a two-node cluster;
rejection of a wrong secret, a plaintext client, a wrong-CA client
certificate, a coordinator trusting the wrong CA, raw plaintext frame
bytes, and TLS with no client certificate; startup rejection of partial
or invalid TLS configuration; and network-address binding under mTLS.
