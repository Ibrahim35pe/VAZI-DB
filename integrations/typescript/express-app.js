'use strict';
/** VAZI + Express integration — Phase C: implemented + tested with
 * real Express against a live server (test/integrations.test.js).
 *   VAZI_HTTP_PORT=7655 VAZI_TOKEN=vazi_… node express-app.js
 */
const express = require('express');
const { RestClient, vaziMiddleware, vaziQueryHandler } = require('@vazi/database');

function createApp(client) {
  const rest = client || new RestClient({
    port: Number(process.env.VAZI_HTTP_PORT || 7655),
    token: process.env.VAZI_TOKEN || null,
  });
  const app = express();
  app.use(express.json());
  app.use(vaziMiddleware({ client: rest }));

  app.get('/health', async (req, res, next) => {
    try { res.json(await rest.health()); } catch (err) { next(err); }
  });

  app.get('/items', async (req, res, next) => {
    try {
      const result = await req.vazi.select('items')
        .columns('id', 'label', 'pts').orderBy('id').execute(req.vazi.client);
      res.json(result);
    } catch (err) { next(err); }
  });

  app.post('/items', async (req, res, next) => {
    try {
      const { id, label, pts = 0 } = req.body;
      const result = await req.vazi.insertInto('items').values({ id, label, pts })
        .execute(req.vazi.client);
      res.status(201).json(result);
    } catch (err) { next(err); }
  });

  app.post('/query', vaziQueryHandler());

  // VAZI errors -> 400 with the stable code, never a bare 500.
  app.use((err, req, res, _next) => {
    res.status(400).json({ error: { code: err.code || 9002, message: err.message } });
  });
  return app;
}

if (require.main === module) {
  const port = Number(process.env.PORT || 3000);
  createApp().listen(port, () => console.log(`VAZI express app on :${port}`));
}

module.exports = { createApp };
