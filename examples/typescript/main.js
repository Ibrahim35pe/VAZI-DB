'use strict';
/** VAZI TypeScript example (Phase C): connection pool, query
 * builder, and the WebSocket change feed against a live server. */
const { Pool, select, insertInto, RestClient } = require('@vazi/database');

async function main() {
  const pool = new Pool({
    host: process.env.VAZI_HOST || '127.0.0.1',
    port: Number(process.env.VAZI_PORT || 7654),
    username: process.env.VAZI_USER || 'admin',
    password: process.env.VAZI_PASSWORD || '',
  }, { maxSize: 4 });
  await pool.withConnection((c) => c.query(
    'CREATE TABLE IF NOT EXISTS example_items (id BIGINT PRIMARY KEY, label TEXT, pts BIGINT)'));
  await pool.withConnection((c) => c.query('DELETE FROM example_items'));
  await pool.withConnection((c) => insertInto('example_items')
    .values([{ id: 1, label: 'alpha', pts: 10 }, { id: 2, label: 'beta', pts: 20 }])
    .execute(c));
  const rows = await pool.withConnection((c) => select('example_items')
    .columns('id', 'label', 'pts').where('pts', '>=', 10).orderBy('id').execute(c));
  console.log('rows:', JSON.stringify(rows.rows, (k, v) => (typeof v === 'bigint' ? Number(v) : v)));
  console.log('pool stats:', JSON.stringify(pool.stats()));
  await pool.close();

  if (process.env.VAZI_TOKEN) {
    const rest = new RestClient({
      port: Number(process.env.VAZI_HTTP_PORT || 7655),
      token: process.env.VAZI_TOKEN,
    });
    const changes = await rest.changesSince(0, { table: 'example_items', limit: 5 });
    console.log('recent changes:', changes.events.length);
  }
  console.log('example ok');
}

main().catch((err) => { console.error(err); process.exit(1); });
