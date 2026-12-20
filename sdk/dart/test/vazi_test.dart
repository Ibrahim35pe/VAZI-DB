// UNTESTED-NO-TOOLCHAIN: written, never run (no Dart SDK here).

import 'dart:io';
import 'dart:typed_data';

import 'package:vazi/vazi.dart';
import 'package:test/test.dart';

void main() {
  test('value round trip', () {
    final cases = <Object?>[
      null,
      true,
      -9007199254740993,
      3.25,
      'مرحبا',
      Uint8List.fromList([1, 2, 3]),
      Money.of(-1050, 'USD'),
      DecimalValue.of(12345, 2),
      Uuid.parse('550e8400-e29b-41d4-a716-446655440000'),
      const Json('{"a":1}'),
      const Percentage(1250),
      VaziDate.of(2026, 12, 19),
      // i128 beyond Dart int, via BigInt: -(2^100)
      Money(-(BigInt.one << 100), 'EGP'),
    ];
    for (final value in cases) {
      final decoded = Values.decode(Values.encode(value));
      if (value is Uint8List) {
        expect(decoded, equals(value));
      } else {
        expect(decoded, equals(value), reason: '$value');
      }
    }
  });

  test('frame header', () {
    final frame = VaziClient.encodeFrame(9, Uint8List(8));
    expect(String.fromCharCodes(frame.sublist(0, 4)), 'EVP1');
    expect(frame[5], 9);
  });

  // Live conformance: VAZI_TEST_PORT + VAZI_PASSWORD with a server up.
  test('live conformance', () async {
    final port = Platform.environment['VAZI_TEST_PORT'];
    if (port == null) {
      return; // skipped without a live server
    }
    final client = await VaziClient.connect(ConnectOptions(
      port: int.parse(port),
      username: 'admin',
      password: Platform.environment['VAZI_PASSWORD'],
    ));
    try {
      await client.query(
          'CREATE TABLE IF NOT EXISTS dart_items '
          '(id BIGINT PRIMARY KEY, price MONEY(USD), note TEXT)');
      await client.query('DELETE FROM dart_items');
      final stmt =
          await client.prepare('INSERT INTO dart_items VALUES (?, ?, ?)');
      await stmt.execute([1, Money.of(1050, 'USD'), null]);
      await stmt.close();
      final res = await client
          .query('SELECT price, note FROM dart_items WHERE id = ?', [1]);
      expect(res.rows.length, 1);
      expect(res.rows[0][0], equals(Money.of(1050, 'USD')));
      expect(res.rows[0][1], isNull);
      await client.ping();
    } finally {
      await client.close();
    }
  });
}
