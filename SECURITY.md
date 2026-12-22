# Security policy

Vazi DB is built with secure defaults: TLS on every listener,
Argon2id password hashing, table/column permissions, optional mTLS
and CRL revocation checking, and opt-in encryption at rest.
Misconfiguration fails closed rather than silently downgrading.

## Security features

- **Secure defaults**: binding a non-loopback host without TLS
  **refuses to start** — client listeners (VZP/HTTP/WebSocket/
  PG-wire), replication to a non-loopback primary without replication
  TLS, and consensus on a non-loopback address without a consensus
  secret or mTLS identity are all refused. Hostnames are never trusted
  to resolve to loopback. The only escape is the explicit,
  loudly-logged override `allow_insecure_plaintext_remote = true`
  (config), `VAZI_ALLOW_INSECURE_PLAINTEXT_REMOTE=1` (env) or
  `--allow-insecure-plaintext-remote` (CLI) — for trusted private
  networks or TLS-terminating proxies; with it on, the server logs a
  SECURITY WARNING at startup. The crash-test `fault_point` hook is
  behind the off-by-default `fault-injection` Cargo feature;
  production builds compile it to a no-op. Pre-auth Argon2 work is
  concurrency/rate limited so unauthenticated clients cannot exhaust
  CPU/memory through login attempts.

- **TLS** (rustls, ring provider, TLS 1.2+1.3) for VZP/1, HTTP REST,
  WebSocket and PG-wire (SSLRequest upgrade): bring your own
  certificate/key (`--tls-cert/--tls-key`, `VAZI_TLS_CERT/KEY`) or
  generate a self-signed development certificate
  (`--tls-self-signed`, stored in `<data-dir>/tls/`, key 0600).
  `--tls-require` refuses plaintext connections, including PG-wire
  startup without SSL. Clients (Rust/TS/Python SDKs, `vazi query
  --tls-ca`) always verify the server against a CA bundle; for the
  self-signed dev certificate, pass its exact `cert.pem` as the CA
  (pinning). **There is no insecure/skip-verify mode.** Optional mTLS
  client certificates (`tls_client_ca`, `VAZI_TLS_CLIENT_CA`;
  `tls_require_client_cert` to require them) are verified with rustls
  `WebPkiClientVerifier` on every TLS listener and recorded by
  subject/fingerprint; user/token auth still applies on top. Optional
  CRL revocation checking covers client certificates
  (`tls_client_crl`) and the replication primary certificate
  (`replication_tls_crl`), fail-closed and loaded at startup.
  Self-signed certificates are for development; use a CA-issued
  certificate for production identity.
- **Passwords**: Argon2id, PHC string storage, OWASP parameters
  (m=19 MiB, t=2, p=1; configurable via `VAZI_ARGON2_*`). Legacy
  PBKDF2-HMAC-SHA256 records verify and are transparently rehashed to
  Argon2id on successful login; weaker-parameter Argon2id records
  upgrade the same way. Unknown users verify against a dummy hash to
  blunt timing enumeration.
- **API tokens**: only SHA-256 hashes at rest (`tokens.txt`, 0600),
  shown once at creation, role-scoped, expirable, revocable.
- **Authorization**: roles admin/readwrite/readonly enforced
  server-side per statement and per REST endpoint, plus table/column
  `GRANT`/`REVOKE` permissions. Granting to a user makes them
  *restricted* (all access then needs matching grants). Embedded
  sessions run with local access. The first admin is created only via
  env/CLI; the server fails closed with no users. `--allow-anonymous`
  is a development convenience that grants admin — do not enable it
  on a network-facing server.
- **Encryption at rest** (opt-in): ChaCha20-Poly1305 AEAD per data
  page and per WAL frame, key from `VAZI_ENCRYPTION_PASSPHRASE`
  (Argon2id KDF) or `VAZI_ENCRYPTION_KEY_HEX` (raw 32-byte key);
  never stored in the config file. Wrong key or tampered page/frame
  fails closed; an encrypted database without the key (or a plaintext
  one with a key) refuses to open. Convert offline with
  `vazi database encrypt|decrypt` (server stopped), and rotate offline
  with `vazi database rotate-key` (old key from `VAZI_ENCRYPTION_*`,
  new key from `VAZI_NEW_ENCRYPTION_*`; crash-safe temp-file + verify
  + atomic rename, old key rejected afterwards). One process per data
  directory is enforced by an advisory `flock` on
  `<data-dir>/vazi.lock`, so a second server or CLI opener fails
  naming the holder pid. `users.txt`/`tokens.txt`/`audit.log` are
  kept at 0600 and hold hashes only. Backups can be sealed with
  `backup create|incremental --encrypt` (`VAZI_BACKUP_PASSPHRASE`);
  hot backups encrypt with the server-side passphrase.
- **Audit log** (`audit.log`, 0600, fsynced, size-rotated) records
  auth success/failure (VZP/PG/HTTP), permission denials and
  grant/revoke, schema DDL, migration lifecycle, backup/restore, and
  admin user/token actions. Secrets are never written (defensive
  redaction of `password=...` fragments; tested).
- Rate limiting and request-size limits on HTTP; frame limits on VZP/1.

## External dependencies (crypto/TLS only)

Everything except cryptography/TLS is Vazi's own code. The vetted
crates used (full list incl. transitive deps in `SBOM.spdx.json`):

| Crate | Why |
|---|---|
| `argon2` (+ `password-hash`, `blake2`) | Argon2id password hashing + passphrase KDF |
| `chacha20poly1305` (+ `aead`, `chacha20`, `polyval`, `cipher`) | AEAD encryption at rest + encrypted backups |
| `rustls` (ring provider) + `rustls-pki-types`, `rustls-webpki`, `ring`, `untrusted` | TLS 1.2/1.3 server + Rust SDK client |
| `rcgen` (+ `yasna`, `time`, `pem`) | Self-signed development certificate generation |
| `zeroize` | Wiping key material from memory |

Hand-rolling any of the above was explicitly rejected: vetted,
audited implementations only.

## Fuzzing and dependency audit

A deterministic mutation fuzz harness (`fuzz/`, see `fuzz/README.md`)
covers the SQL parser, the VZP/1 frame parser, record/value encoding
(`vazi-types` decode) and the WAL codec (compress/decompress, frame
scanners, replay). `.github/workflows/fuzz-audit.yml` runs a short
fuzz pass plus `cargo audit` on pull requests and a longer pass
weekly/manually. On 2026-12-21, `cargo audit --deny warnings` was
clean for both `Cargo.lock` (78 dependencies) and `fuzz/Cargo.lock`
(38).

## Reporting

Report vulnerabilities privately to the project owner (Ibrahim)
instead of opening a public issue, with reproduction steps and impact.
Please do not test against systems you do not own.
