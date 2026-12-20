'use strict';
/** @vazi/database example. Start a server first:
 *   VAZI_ADMIN_PASSWORD=... vazi server start --data-dir /tmp/vazi-demo --detach
 * Then: VAZI_PASSWORD=... node sdk/typescript/examples/basic.js */
const { VaziClient, money, rowsAsObjects } = require('../index.js');

(async () => {
  const client = await VaziClient.connect({
    host: '127.0.0.1',
    port: Number(process.env.VAZI_PORT || 7654),
    username: 'admin',
    password: process.env.VAZI_PASSWORD,
  });
  console.log(`connected database=${client.database} revision=${client.pinnedRevision} role=${client.role}`);
  await client.query(
    'CREATE TABLE IF NOT EXISTS users (id BIGINT PRIMARY KEY, name TEXT, balance MONEY(USD))',
  );
  // Idempotent so the example can be re-run (no ON CONFLICT in VAZI SQL).
  await client.transaction(async (tx) => {
    await tx.query('DELETE FROM users WHERE id = ?', [1]);
    await tx.query('INSERT INTO users VALUES (?, ?, ?)', [1, 'Ibrahim', money(1050n, 'USD')]);
  });
  const result = await client.query('SELECT id, name, balance FROM users ORDER BY id');
  for (const row of rowsAsObjects(result)) console.log(row);
  await client.ping();
  await client.close();
})().catch((err) => {
  console.error(err);
  process.exit(1);
});
