# Vazi DB Java SDK — UNTESTED-NO-TOOLCHAIN

> **Status: UNTESTED-NO-TOOLCHAIN.** Source-complete VZP/1 client
> mirroring the tested Rust/TypeScript/Python SDKs (framing + CRC-32,
> HELLO/AUTH, typed query params/results incl. money/decimal/uuid/
> null, prepared statements, transactions, ping, coded errors), but
> **no Java toolchain exists on the build machine**, so it has never
> been compiled or run. Unproven until `mvn test` (or
> `./gradlew test`) passes, including the live test. Hand-reviewed +
> brace-balance checked only.

## Install

Maven (once published; today build from this directory):

```xml
<dependency>
  <groupId>io.vazi</groupId>
  <artifactId>vazi-java</artifactId>
  <version>0.1.0</version>
</dependency>
```

Gradle: `implementation("io.vazi:vazi-java:0.1.0")`.
Zero runtime dependencies, Java 17+.

## Usage

```java
VaziClient.ConnectOptions options = new VaziClient.ConnectOptions();
options.username = "admin";
options.password = System.getenv("VAZI_PASSWORD");
// options.schemaRevision = 2L; // pin a schema revision
try (VaziClient client = VaziClient.connect(options)) {
    VaziClient.QueryResult res =
        client.query("SELECT id, balance FROM users WHERE id = ?", 1L);
    try (var stmt = client.prepare("INSERT INTO users VALUES (?, ?, ?)")) {
        stmt.execute(2L, "Sara", Values.Money.of(20000, "USD"));
    }
    client.transaction(VaziClient.Isolation.SERIALIZABLE, () -> {
        client.query("UPDATE users SET balance = ? WHERE id = ?",
                Values.Money.of(1, "USD"), 2L);
        return null;
    });
    client.ping(); // heartbeat: renews the session lease
}
```

Errors are `VaziClient.VaziError` with the stable numeric `code`.
Plain Java values map as: null/Boolean/Short/Integer/Long/Double/
BigDecimal/String/byte[]/UUID/LocalDate/LocalTime/Instant; semantic
types are `Values.Money/Json/Email/Phone/Percentage/GeoPoint/UInt64`.
Plain TCP is the default. For TLS (VZP over TLS, as on the server's
`tls_require` listener), set the CA bundle PEM path: the server
certificate must chain to a CA in that bundle and match the server
name (host, or the server-name override). For the server's
generated self-signed dev certificate, pass its `cert.pem` itself
(pinning). There is no insecure/skip-verify option; a wrong CA or
wrong name fails the handshake before any VZP frame is sent.
Setting only the server name without a CA bundle is an error,
never silent plaintext.

```java
options.host = "db.example.com";
options.tlsCaPath = "/path/to/ca.pem"; // or the server's cert.pem (pinning)
// options.tlsServerName = "db.example.com"; // default: host
```

## Tests (not yet run anywhere)

```bash
mvn test                                                # unit round-trips
VAZI_TEST_PORT=7654 VAZI_PASSWORD=... mvn test        # + live conformance
```
