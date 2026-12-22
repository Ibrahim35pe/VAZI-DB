# Shard-channel mutual TLS

The SQL channel between a coordinator and its shard nodes supports
mutual TLS (mTLS) on Vazi's rustls stack: both sides present
certificates, both sides verify them against a shared CA, and every
frame travels encrypted. Verification is always on; there is no
skip-verify mode.

## Configuration

Set all three of CA, certificate and key on **every** coordinator and
shard node. The configuration is all-or-none: a partial set is a
startup error naming what is missing, so a node never silently falls
back to plaintext.

| Key | Env | CLI | Meaning |
|---|---|---|---|
| `shard_tls_ca` | `VAZI_SHARD_TLS_CA` | `--shard-tls-ca` | CA bundle both sides verify against |
| `shard_tls_cert` | `VAZI_SHARD_TLS_CERT` | `--shard-tls-cert` | This process's certificate (node: server cert; coordinator: client cert) |
| `shard_tls_key` | `VAZI_SHARD_TLS_KEY` | `--shard-tls-key` | Its private key (PEM PKCS#8/EC/RSA) |
| `shard_tls_server_name` | `VAZI_SHARD_TLS_SERVER_NAME` | `--shard-tls-server-name` | Coordinator only: name node certificates are verified against (default: each member's host) |

## Behaviour

- The coordinator verifies that the node certificate chains to the CA
  and matches the expected server name (the member host by default,
  so node certificates carry that host/IP as a SAN), and presents its
  own client certificate.
- The node requires a client certificate chaining to the CA.
  Plaintext, certificate-less and wrong-CA connections fail the
  handshake before any frame is read; rejections are logged
  (`shard_node_tls_rejected`), and authenticated coordinators are
  logged with subject CN and SHA-256 fingerprint.
- The shared secret (`VAZI_SHARD_SECRET`) works as an additional gate
  on top of mTLS.
- With shard mTLS configured, shard members and listeners on
  network addresses start directly under certificate authentication.
  Deployments without TLS configuration keep working exactly as
  before — the wire protocol, framing and routing are unchanged
  inside the encrypted channel.

## Verified behaviour

The shard mTLS test suite (2/2) covers real SQL (CREATE / INSERT /
SELECT) routed end to end over mTLS, and rejection of a plaintext
coordinator, a wrong-CA client certificate, a coordinator trusting
the wrong CA, raw plaintext frame bytes, and TLS with no client
certificate. The shard routing (9/9) and shard wiring (6/6) suites
pass alongside it.
