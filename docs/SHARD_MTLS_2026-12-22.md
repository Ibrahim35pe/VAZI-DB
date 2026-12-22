# Shard-channel mTLS — 2026-12-22

The coordinator↔shard-node SQL channel (`shard_router.rs`) was
plaintext TCP gated by an optional shared secret: a gate, not
encryption, and no per-node identity. It now supports mutual TLS,
built on the server's existing rustls stack (`tls.rs`).

## Configuration (all-or-none)

Set on **every** coordinator and shard node:

| Key | Env | CLI | Meaning |
|---|---|---|---|
| `shard_tls_ca` | `VAZI_SHARD_TLS_CA` | `--shard-tls-ca` | CA bundle both sides verify against |
| `shard_tls_cert` | `VAZI_SHARD_TLS_CERT` | `--shard-tls-cert` | This process's certificate (node: server cert; coordinator: client cert) |
| `shard_tls_key` | `VAZI_SHARD_TLS_KEY` | `--shard-tls-key` | Its private key (PEM PKCS#8/EC/RSA) |
| `shard_tls_server_name` | `VAZI_SHARD_TLS_SERVER_NAME` | `--shard-tls-server-name` | Coordinator only: name node certificates are verified against (default: each member's host) |

Partial configuration is a startup error, never a silent
plaintext fallback. There is no skip-verify mode anywhere.

## Behaviour

- Coordinator: verifies the node certificate chains to the CA and
  matches the expected server name (member host by default, so
  node certificates need that host/IP as a SAN), and presents its
  client certificate.
- Node: requires a client certificate chaining to the CA
  (`load_server_config_with_client_auth(.., require = true)`).
  Plaintext, certificate-less and wrong-CA connections fail the
  handshake before any frame is read; rejections are logged
  (`shard_node_tls_rejected`), authenticated coordinators are
  logged with subject CN + SHA-256 fingerprint.
- The shared secret (`VAZI_SHARD_SECRET`) still works as an
  additional gate on top of mTLS; it is no longer the only one.
- With shard mTLS configured, non-loopback shard members/listeners
  no longer need the secret or `allow_insecure_plaintext_remote`
  to start, and the plaintext-remote startup warning is not
  emitted. Without it, previous plaintext policy is unchanged.
- Wire protocol, framing and routing are unchanged inside the
  encrypted channel; plaintext deployments keep working exactly
  as before (additions only).

## Proof

`crates/vazi-server/tests/shard_mtls.rs` (2/2): correct mTLS
routes real SQL (CREATE/INSERT/SELECT) end to end; a plaintext
coordinator, a wrong-CA client certificate, a coordinator
trusting the wrong CA, raw plaintext frame bytes, and TLS with no
client certificate are all refused with no frame served.
`shard_routing` 9/9 and `shard_wiring` 6/6 still pass (plaintext
path unchanged).

## Honest limits

- Proof is loopback/one host; no WAN/independent-device proof yet.
- No CRL/OCSP revocation checking (same documented limit as the
  client-listener mTLS); rotate by replacing the CA/certificates.
- Certificate issuance/rotation is the operator's job (any CA);
  there is no built-in shard PKI bootstrap yet.
- The WP-6 KV shard channel in `vazi-cluster::remote` is still
  plaintext TCP with a shared secret; this change covers the SQL
  shard channel wired into the server path.
- Cross-shard transactions/2PC remain refused, as before.
