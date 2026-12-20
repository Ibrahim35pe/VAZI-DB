# VAZI JDBC driver — UNTESTED-NO-TOOLCHAIN

**Status: source-complete, never compiled or run.** No Java compiler
or Maven was available on the build machine (Phase 9, 2026-12-19:
`which java javac` → nothing). The VZP/1 framing and value codec
mirror `docs/VZP_PROTOCOL.md` and the tested Rust/TypeScript/Python
SDKs, but until someone builds it with a JDK and runs it against a
server, treat every claim here as unverified.

## Build (where a JDK exists)

```sh
cd drivers/jdbc && mvn package   # target/vazi-jdbc-0.1.0.jar
```

## Use

```java
String url = "jdbc:vazi://127.0.0.1:7654";
try (Connection conn = DriverManager.getConnection(url, "admin", password);
     PreparedStatement ps = conn.prepareStatement(
             "SELECT id, label FROM items WHERE id = ?")) {
    ps.setLong(1, 1);
    try (ResultSet rs = ps.executeQuery()) {
        while (rs.next()) {
            System.out.println(rs.getLong(1) + " " + rs.getString(2));
        }
    }
}
```

URL properties: `user`, `password`, `revision` (schema revision pin),
e.g. `jdbc:vazi://127.0.0.1:7654?revision=2`. An optional path
segment (`/dbname`) names the database and must equal the server's
configured database name, else HELLO fails with VAZI-6002; omit it
to use the server default.

## Coverage (by source inspection, not by test)

- Driver registration (ServiceLoader + DriverManager), Connection,
  Statement, PreparedStatement (VZP PREPARE/EXECUTE), forward-only
  read-only ResultSet (materialized), ResultSetMetaData (inferred),
  DatabaseMetaData (proxy: real product/driver/table/column answers,
  JDBC defaults elsewhere).
- Transactions: auto-commit toggle, commit/rollback, isolation levels
  read-committed/repeatable-read/serializable.
- Types: null/bool/int16/32/64/uint64(BigInteger)/float64/decimal
  (BigDecimal)/text/binary/uuid/date/time/timestamp/money
  (`VaziMoney`)/percentage(double)/email/phone(text)/json(text)/
  geo(text).
- Not supported (throws SQLFeatureNotSupportedException): callable
  statements, savepoints, LOBs/streams, updatable result sets,
  generated keys, query cancellation, custom type maps.
