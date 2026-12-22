# Vazi DB Kotlin SDK — UNTESTED-NO-TOOLCHAIN

> **Status: UNTESTED-NO-TOOLCHAIN.** Source-complete VZP/1 client
> mirroring the tested Rust/TypeScript/Python SDKs (framing + CRC-32,
> HELLO/AUTH, typed query params/results incl. money/decimal/uuid/
> null, prepared statements, transactions, ping, coded errors), but
> **no Kotlin/JVM toolchain exists on the build machine**, so it has
> never been compiled or run. Unproven until `./gradlew test` passes,
> including the live test. Hand-reviewed + brace-balance checked only.

## Install

Gradle (once published; today build from this directory):

```kotlin
dependencies {
    implementation("io.vazi:vazi-kotlin:0.1.0")
}
```

Zero runtime dependencies beyond the Kotlin standard library, JVM 17+.

## Usage

```kotlin
VaziClient.connect(
    VaziClient.ConnectOptions(
        username = "admin",
        password = System.getenv("VAZI_PASSWORD"),
        // schemaRevision = 2, // pin a schema revision
    )
).use { client ->
    val res = client.query("SELECT id, balance FROM users WHERE id = ?", 1L)
    client.prepare("INSERT INTO users VALUES (?, ?, ?)").use { stmt ->
        stmt.execute(2L, "Sara", Money.of(20000, "USD"))
    }
    client.transaction(VaziClient.Isolation.SERIALIZABLE) { tx ->
        tx.query("UPDATE users SET balance = ? WHERE id = ?", Money.of(1, "USD"), 2L)
    }
    client.ping() // heartbeat: renews the session lease
}
```

Errors are `VaziClient.VaziError` with the stable numeric `code`.
Plain Kotlin values map as: null/Boolean/Short/Int/Long/Double/
BigDecimal/String/ByteArray/UUID/LocalDate/LocalTime/Instant;
semantic types are `Money/Json/Email/Phone/Percentage/GeoPoint/UInt64`.
Plain TCP is the default. For TLS (VZP over TLS, as on the server's
`tls_require` listener), set the CA bundle PEM path: the server
certificate must chain to a CA in that bundle and match the server
name (host, or the server-name override). For the server's
generated self-signed dev certificate, pass its `cert.pem` itself
(pinning). There is no insecure/skip-verify option; a wrong CA or
wrong name fails the handshake before any VZP frame is sent.
Setting only the server name without a CA bundle is an error,
never silent plaintext.

```kotlin
VaziClient.ConnectOptions(
    host = "db.example.com",
    username = "admin",
    password = System.getenv("VAZI_PASSWORD"),
    tlsCaPath = "/path/to/ca.pem", // or the server's cert.pem (pinning)
    // tlsServerName = "db.example.com", // default: host
)
```

## Tests (not yet run anywhere)

```bash
./gradlew test                                          # unit round-trips
VAZI_TEST_PORT=7654 VAZI_PASSWORD=... ./gradlew test  # + live conformance
```
