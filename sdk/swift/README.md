# Vazi DB Swift SDK — UNTESTED-NO-TOOLCHAIN

> **Status: UNTESTED-NO-TOOLCHAIN.** Source-complete VZP/1 client
> mirroring the tested Rust/TypeScript/Python SDKs (framing + CRC-32,
> HELLO/AUTH, typed query params/results incl. money/decimal/uuid/
> null, prepared statements, transactions, ping, coded errors), but
> **no Swift toolchain exists on the build machine**, so it has never
> been compiled or run. Unproven until `swift test` passes, including
> the live test. Hand-reviewed + brace-balance checked only.

## Install

SwiftPM (once published; today use a local path dependency):

```swift
dependencies: [
    .package(path: "../vazi-db/sdk/swift")
]
```

No third-party dependencies; POSIX sockets for plain TCP
(Darwin/Linux), TLS via OpenSSL on Linux / Network+Security on
Apple platforms (see TLS below).

## Usage

```swift
import Vazi

var options = ConnectOptions()
options.username = "admin"
options.password = ProcessInfo.processInfo.environment["VAZI_PASSWORD"]
// options.schemaRevision = 2 // pin a schema revision
let client = try VaziClient.connect(options)
defer { client.close() }
let res = try client.query(
    "SELECT id, balance FROM users WHERE id = ?", [.int64(1)])
let stmt = try client.prepare("INSERT INTO users VALUES (?, ?, ?)")
_ = try stmt.execute([.int64(2), .text("Sara"), .money(minor: 20000, currency: "USD")])
_ = try client.transaction(.serializable) { tx in
    try tx.query(
        "UPDATE users SET balance = ? WHERE id = ?",
        [.money(minor: 1, currency: "USD"), .int64(2)])
}
try client.ping() // heartbeat: renews the session lease
```

Errors are `VaziError` with the stable numeric `code`. Values are
the `VaziValue` enum (money/decimal carry exact decimal strings for
the i128 wire form).

Plain TCP is the default. For TLS (VZP over TLS, as on the server's
`tls_require` listener), set the CA bundle PEM path: the server
certificate must chain to a CA in that bundle and match the server
name (host, or the server-name override). For the server's
generated self-signed dev certificate, pass its `cert.pem` itself
(pinning). There is no insecure/skip-verify option; a wrong CA or
wrong name fails the handshake before any VZP frame is sent.
Setting only the server name without a CA bundle is an error,
never silent plaintext.

```swift
var options = ConnectOptions()
options.host = "db.example.com"
options.username = "admin"
options.password = ProcessInfo.processInfo.environment["VAZI_PASSWORD"]
options.tlsCaPath = "/path/to/ca.pem" // or the server's cert.pem (pinning)
// options.tlsServerName = "db.example.com" // default: host
let client = try VaziClient.connect(options)
```

TLS stack: OpenSSL via the `CVaziOpenSSL` system-library target on
Linux (build-time headers: `libssl-dev` / pkg-config `openssl`;
linked only on Linux), Network + Security frameworks on Apple
platforms. No third-party dependencies either way.

## Tests (not yet run anywhere)

```bash
swift test                                                  # unit round-trips
VAZI_TEST_PORT=7654 VAZI_PASSWORD=... swift test          # + live conformance
```
