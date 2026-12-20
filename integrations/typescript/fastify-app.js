'use strict';
/** VAZI + Fastify integration — Phase C: implemented + tested with
 * real Fastify against a live server (test/integrations.test.js).
 *   VAZI_HTTP_PORT=7655 VAZI_TOKEN=vazi_… node fastify-app.js
 */
const Fastify = require('fastify');
const { RestClient, select, insertInto } = require('@vazi/database');

function createApp(client) {
  const rest = client || new RestClient({
    port: Number(process.env.VAZI_HTTP_PORT || 7655),
    token: process.env.VAZI_TOKEN || null,
  });
  const app = Fastify({ logger: false });

  app.setErrorHandler((err, req, reply) => {
    reply.code(400).send({ error: { code: err.code || 9002, message: err.message } });
  });

  app.get('/health', async () => rest.health());

  app.get('/items', async () => {
    const { sql, params } = select('items')
      .columns('id', 'label', 'pts').orderBy('id').build();
    return rest.query(sql, params);
  });

  app.post('/items', async (req, reply) => {
    const { id, label, pts = 0 } = req.body;
    const { sql, params } = insertInto('items').values({ id, label, pts }).build();
    const result = await rest.query(sql, params);
    reply.code(201);
    return result;
  });

  app.post('/query', async (req) => {
    const { sql, params = [], revision = null } = req.body;
    return rest.query(sql, params, revision);
  });

  return app;
}

if (require.main === module) {
  const port = Number(process.env.PORT || 3000);
  createApp().listen({ port, host: '127.0.0.1' })
    .then(() => console.log(`VAZI fastify app on :${port}`));
}

module.exports = { createApp };
