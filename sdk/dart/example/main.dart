// UNTESTED-NO-TOOLCHAIN example. Start a server first, then:
//   VAZI_PASSWORD=<redacted>

import 'dart:io';

import 'package:vazi/vazi.dart';

Future<void> main() async {
  final client = await VaziClient.connect(ConnectOptions(
    port: int.tryParse(Platform.environment['VAZI_PORT'] ?? '') ?? 7654,
    username: 'admin',
    password: Platform.environment['VAZI_PASSWORD'],
  ));
  try {
    print('connected database=${client.database} '
        'revision=${client.pinnedRevision} role=${client.role}');
    await client.query(
        'CREATE TABLE IF NOT EXISTS users '
        '(id BIGINT PRIMARY KEY, name TEXT, balance MONEY(USD))');
    await client.transaction((tx) async {
      await tx.query('INSERT INTO users VALUES (?, ?, ?)',
          [1, 'Ibrahim', Money.of(1050, 'USD')]);
    });
    final res =
        await client.query('SELECT id, name, balance FROM users ORDER BY id');
    for (final row in res.rows) {
      print(row);
    }
    await client.ping();
  } finally {
    await client.close();
  }
}
