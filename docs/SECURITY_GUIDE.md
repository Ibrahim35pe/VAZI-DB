# Vazi DB — Security guide (practical hardening)

> **بالعربية باختصار:** الحماية في Vazi اختيارية افتراضيًا، ففعّلها بنفسك:
> حسابات وصلاحيات، TLS للاتصال، تشفير التخزين والنسخ الاحتياطي،
> ومراجعة سجل التدقيق. هذه الصفحة خطوات عملية، وسياسة الأمان وحدودها
> الصريحة في [../SECURITY.md](../SECURITY.md).

[../SECURITY.md](../SECURITY.md) is the security policy and the honest
posture statement. This guide is the operator's checklist: what to turn
on, in what order, and what each control does and does not give you.
Vazi v0.1.0 is pre-production; treat it accordingly.

## The one-paragraph version

Plaintext/unencrypted operation is the **default**. Every protection
below is opt-in, and misconfiguration fails closed rather than silently
downgrading. Before exposing a server beyond loopback: create real
users, enable TLS with `--tls-require`, scope permissions, turn on
encryption at rest and encrypted backups, and watch the audit log.

## 1. Accounts and roles

The server fails closed with no users. Create the first admin before
first start, or via environment on first start:

```bash
vazi user create <data-dir> admin admin        # password: VAZI_USER_PASSWORD
VAZI_ADMIN_PASSWORD=… vazi server start --data-dir <dir>   # first start only
vazi user list <data-dir>
```

Roles are enforced server-side per statement and per REST endpoint:
`admin`, `readwrite`, `readonly`. Passwords are Argon2id-hashed
(OWASP parameters; legacy PBKDF2 records upgrade transparently on
login). `--allow-anonymous` is dev-only and grants admin — never use
it on a reachable network.

API tokens are role-scoped, expirable and revocable; only SHA-256
hashes are stored, and the token is shown once at creation:

```bash
vazi token create <data-dir> ci readonly --ttl-secs 86400
vazi token list <data-dir>
vazi token revoke <data-dir> <id-or-name>
```

## 2. Table/column permissions

Beyond roles, `GRANT`/`REVOKE` work at table and column level.
Granting anything to a user makes them *restricted*: from then on all
access needs matching grants. Users never granted anything keep
role-baseline access (deliberately not strict-SQL default-deny, for
backward compatibility); a strict default-deny mode exists for
deployments that want it. Embedded sessions without an identity are
unrestricted local access — protect the data directory with OS file
permissions.

Practical pattern: one least-privilege app user per application,
granted only the tables/columns it needs; admin only for operators.

## 2b. Row-level security

Table/column grants decide *whether* a user may touch a table;
row-level security (RLS) decides *which rows* they see and write:

```sql
CREATE POLICY own_notes ON notes
  USING (owner = current_user())
  WITH CHECK (owner = current_user());
ALTER TABLE notes ENABLE ROW LEVEL SECURITY;
```

Semantics that matter for hardening:

- RLS applies to **non-admin identity sessions** (the authenticated
  users behind VZP/REST/PG-wire tokens). Admin sessions and embedded
  sessions without an identity bypass RLS, exactly like grants.
  There is **no `FORCE ROW LEVEL SECURITY`** — it is rejected
  explicitly rather than silently ignored. Protect the data
  directory and admin tokens accordingly; RLS is not a barrier
  against someone with local/embedded access.
- Enabled RLS with no policy applicable to the user/command is
  **default-deny** (no rows visible, writes rejected). Permissive
  policies OR-combine; restrictive policies are not supported.
  Creating a policy does not enable RLS — both steps are required.
- Enforcement covers SELECT/UPDATE/DELETE scans, INSERT/UPDATE
  `WITH CHECK`, views (invoker-rights: the caller's policies apply,
  unlike grant owner-rights), partitioned tables (parent policy
  covers children), `graph_traverse`/`vector_search` table reads,
  and `ON CONFLICT` (an invisible conflicting row errors instead of
  leaking its existence). `TRUNCATE` on an RLS table is denied for
  non-admin identities because it would bypass policies. `COPY`
  remains admin-only for identity sessions.
- Stored functions/procedures run with **caller rights** — grants
  and RLS apply as the calling user; there is no `SECURITY DEFINER`
  escape hatch. Policy, schema, function and procedure DDL requires
  the admin role for identity sessions.
- Known leak surfaces (same class as PostgreSQL): unique-index and
  foreign-key violations can reveal that *some* row with a key
  exists, and error timing/counts are not masked. Policy expressions
  cannot contain subqueries/aggregates/volatile functions, so they
  cannot be turned into covert channels that way.
- Pinning an old schema revision does not bypass RLS: policies are
  catalog-level and apply to old-revision sessions too.

## 3. TLS for every wire

TLS (rustls, TLS 1.2+1.3) covers VZP/1, HTTP REST, WebSocket and
PG-wire (SSLRequest upgrade):

```bash
vazi server start --data-dir <dir> \
  --tls-cert cert.pem --tls-key key.pem --tls-require
# development only:
vazi server start --data-dir <dir> --tls-self-signed --tls-require
```

- `--tls-require` refuses plaintext connections, including PG-wire
  startup without SSL. Use it whenever the server is reachable.
- Clients (Rust/TS/Python SDKs, `vazi query --tls-ca cert.pem`) always
  verify the server against a CA bundle. For a self-signed dev
  certificate, pin its exact `cert.pem` as the CA. **There is no
  insecure/skip-verify mode.**
- Without TLS, passwords and tokens cross the wire in cleartext:
  loopback or trusted network only.
- **mTLS client certificates** (optional): point `tls_client_ca`
  (config, `VAZI_TLS_CLIENT_CA`, or `--tls-client-ca`) at a PEM CA
  bundle; clients presenting a certificate chaining to it are
  verified on every TLS listener (VZP, HTTP/WS, PG-wire) and
  recorded (subject CN + SHA-256 fingerprint in the log,
  `mtls_connections_total` in metrics). Add
  `tls_require_client_cert = true` (`VAZI_TLS_REQUIRE_CLIENT_CERT`
  / `--tls-require-client-cert`) to reject connections without a
  valid client certificate at handshake time; without it,
  certificate-less clients may still connect, but a presented
  certificate is always verified. mTLS authenticates the
  connection — user/token auth still applies on top.
- Revocation: set `tls_client_crl = <pem>` (`VAZI_TLS_CLIENT_CRL`)
  to a PEM bundle of X.509 CRLs issued by the client CA; listed
  client certificates are rejected at handshake time, and
  unknown status or an expired CRL fails closed. CRLs load once
  at startup, so rotating a CRL means restarting the server.
  The replication standby has the mirror option
  (`replication_tls_crl`) for the primary's certificate. There
  is no OCSP checking. Self-signed certificates are for
  development identity, not production.

## 4. Encryption at rest and encrypted backups

Opt-in ChaCha20-Poly1305 AEAD per data page and per WAL frame. The key
comes from the environment, never the config file:

```bash
VAZI_ENCRYPTION_PASSPHRASE=… vazi server start --data-dir <dir>
# or a raw 32-byte key: VAZI_ENCRYPTION_KEY_HEX=…
vazi database encrypt <data-dir>    # convert offline, server stopped
vazi database decrypt <data-dir>    # back to plaintext
# rotate the key (passphrase/raw in any combination, server stopped):
VAZI_ENCRYPTION_PASSPHRASE=<old> VAZI_NEW_ENCRYPTION_PASSPHRASE=<new> \
  vazi database rotate-key <data-dir>
#   old key: VAZI_ENCRYPTION_PASSPHRASE | VAZI_ENCRYPTION_KEY_HEX
#   new key: VAZI_NEW_ENCRYPTION_PASSPHRASE | VAZI_NEW_ENCRYPTION_KEY_HEX
```

Wrong key or a tampered page/frame fails closed; an encrypted database
without the key (or a plaintext one with a key) refuses to open.
`users`/`tokens`/`audit.log` files are not encrypted (0600, hashes
only). Seal backups with `vazi backup create|incremental --encrypt`
(`VAZI_BACKUP_PASSPHRASE`); hot backups encrypt with the server-side
passphrase only. Key rotation is offline and crash-safe: the old
key is verified read-only first (a wrong old key modifies
nothing), the database is checkpointed under the old key, the new
data file is written to a temp file, fsynced and fully verified
under the new key (fresh KDF salt), then atomically renamed; the
WAL is reset header-only, and the command reopens the database
with the new key, counts catalog rows, and confirms the old key
is rejected before reporting success. A crash before the rename
leaves the old key valid; after it, the new key. Rotation refuses
while a server is running (pidfile check plus the data-directory
lock). Rotate on a schedule and after any suspected key exposure;
backups taken under the old key still need the old key — re-take
or re-seal them.

## 5. Audit, rate limits, request limits

- `audit.log` (0600, fsynced, size-rotated via
  `VAZI_AUDIT_MAX_BYTES`/`VAZI_AUDIT_KEEP`) records auth
  success/failure, permission denials and grant/revoke, schema DDL,
  migration lifecycle, backup/restore and admin actions. Secrets are
  never written (defensive redaction, tested). Read it with
  `vazi audit list <data-dir> [--category …] [--limit N]` or
  `GET /v1/admin/audit` (admin). See [OBSERVABILITY.md](OBSERVABILITY.md).
- HTTP has rate limiting and request-size limits; VZP/1 has frame
  limits (raised to accept 128 MiB media values; see
  [MEDIA_STORAGE.md](MEDIA_STORAGE.md)). Connection limits are
  configurable; statement timeout/cancellation protect against runaway
  queries.

## 6. Deployment checklist

- [ ] Real admin created; `--allow-anonymous` nowhere in production.
- [ ] One least-privilege user/token per application; grants scoped.
- [ ] TLS on with `--tls-require`; real certificate for production.
- [ ] Encryption at rest on; passphrase/key in a secret manager, not
      in config files or shell history.
- [ ] Encrypted backups, verified (`vazi backup verify`), restore
      rehearsed — see [OPERATIONS.md](OPERATIONS.md).
- [ ] Data directory permissions tight (0600 files, private dir);
      one server process per data directory.
- [ ] Audit log reviewed; `/v1/health` + `/v1/metrics` monitored.
- [ ] Schema changes go through the Verified Evolution Gate
      ([EVOLUTION_FABRIC.md](EVOLUTION_FABRIC.md)) before activation.

## Reporting vulnerabilities

Privately to the project owner (Ibrahim), with reproduction steps and
impact — not as a public issue. Do not test against systems you do
not own. Full policy: [../SECURITY.md](../SECURITY.md).
