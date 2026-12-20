'use strict';
/** VAZI + Drizzle ORM integration — Phase C: real drizzle-orm via its
 * pg-proxy driver, tested against a live server
 * (test/integrations.test.js). VAZI SQL accepts Postgres-style $n
 * placeholders, which is exactly what Drizzle's pg dialect emits.
 *
 *   const { drizzle } = require('./drizzle'); // or @vazi/integrations
 *   const { pgTable, bigint, text } = require('drizzle-orm/pg-core');
 *   const items = pgTable('items', {
 *     id: bigint('id', { mode: 'number' }).primaryKey(),
 *     label: text('label'),
 *   });
 *   const db = drizzle(restClient);           // RestClient or Pool
 *   const rows = await db.select().from(items).orderBy(items.id);
 *
 * Honest limits: this is Drizzle's remote-proxy mode — each statement
 * is one REST round trip; db.transaction() maps to an VAZI REST
 * transaction when given a RestClient (see below), and Drizzle
 * features that emit Postgres-only SQL (e.g. ON CONFLICT, some DDL, arrays,
 * jsonb operators) will fail with VAZI's SQL error, not silently.
 * Values come back as JSON scalars (numbers/strings/booleans/null);
 * semantic VAZI types (Money etc.) arrive as {$type: …} objects.
 */
const { drizzle: pgProxyDrizzle } = require('drizzle-orm/pg-proxy');

function isRestClient(client) {
  return client && client.isRestClient === true;
}

async function runQuery(client, sql, params) {
  if (isRestClient(client)) {
    return client.query(sql, params);
  }
  // Pool / VaziClient: VZP query returns the same {columns, rows} shape.
  if (typeof client.withConnection === 'function') {
    return client.withConnection((conn) => conn.query(sql, params));
  }
  return client.query(sql, params);
}

function drizzle(client, config) {
  const callback = async (sql, params, _method) => {
    const result = await runQuery(client, sql, params);
    return { rows: result.rows || [] };
  };
  const db = pgProxyDrizzle(callback, config);
  // Transaction support via VAZI REST transactions (RestClient only;
  // with a Pool, use pool.withConnection + BEGIN/COMMIT manually).
  if (isRestClient(client)) {
    db.transaction = async (fn) => {
      const txn = await client.beginTransaction();
      const txCallback = async (sql, params) => {
        const result = await txn.query(sql, params);
        return { rows: result.rows || [] };
      };
      const tx = pgProxyDrizzle(txCallback, config);
      try {
        const out = await fn(tx);
        await txn.commit();
        return out;
      } catch (err) {
        await txn.rollback().catch(() => {});
        throw err;
      }
    };
  }
  return db;
}

module.exports = { drizzle };
