# Vazi DB Dart SDK — UNTESTED-NO-TOOLCHAIN

> **Status: UNTESTED-NO-TOOLCHAIN.** Source-complete VZP/1 client
> mirroring the tested Rust/TypeScript/Python SDKs (framing + CRC-32,
> HELLO/AUTH, typed query params/results incl. money/decimal/uuid/
> null, prepared statements, transactions, ping, coded errors), but
> **no Dart SDK exists on the build machine**, so it has never been
> analyzed or run. Unproven until `dart test` passes, including the
> live test. Hand-reviewed + brace-balance checked only.

## Install

```yaml
dependencies:
  vazi: ^0.1.0   # once published; today use a path dependency
```

Dart 3+, zero runtime dependencies.

## Usage

```dart
import 'package:vazi/vazi.dart';

final client = await VaziClient.connect(ConnectOptions(
  username: 'admin',
  password: Platform.environment['VAZI_PASSWORD'],
  // schemaRevision: 2, // pin a schema revision
));
final res = await client.query(
    'SELECT id, balance FROM users WHERE id = ?', [1]);
final stmt = await client.prepare('INSERT INTO users VALUES (?, ?, ?)');
await stmt.execute([2, 'Sara', Money.of(20000, 'USD')]);
await client.transaction((tx) async {
  await tx.query('UPDATE users SET balance = ? WHERE id = ?',
      [Money.of(1, 'USD'), 2]);
}, isolation: Isolation.serializable);
await client.ping(); // heartbeat: renews the session lease
await client.close();
```

Errors are `VaziError` with the stable numeric `code`. Plain Dart
values map as: null/bool/int/double/String/Uint8List/DateTime;
semantic types are `Money/DecimalValue/Uuid/Json/Email/Phone/
Percentage/GeoPoint/Int16/Int32/UInt64/VaziDate/TimeOfDay`.

Plain TCP is the default. For TLS (VZP over TLS, as on the server's
`tls_require` listener), set the CA bundle PEM path: the server
certificate must chain to a CA in that bundle and match the server
name (host, or the server-name override). For the server's
generated self-signed dev certificate, pass its `cert.pem` itself
(pinning). There is no insecure/skip-verify option; a wrong CA or
wrong name fails the handshake before any VZP frame is sent.
Setting only the server name without a CA bundle is an error,
never silent plaintext.

```dart
final client = await VaziClient.connect(ConnectOptions(
  host: 'db.example.com',
  username: 'admin',
  password: Platform.environment['VAZI_PASSWORD'],
  tlsCaPath: '/path/to/ca.pem', // or the server's cert.pem (pinning)
  // tlsServerName: 'db.example.com', // default: host
));
```

## Tests (not yet run anywhere)

```bash
dart test                                                  # unit round-trips
VAZI_TEST_PORT=7654 VAZI_PASSWORD=... dart test          # + live conformance
dart run example/main.dart
```
