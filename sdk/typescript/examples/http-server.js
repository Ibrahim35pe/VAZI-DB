'use strict';
/** Runnable plain-http example (no Express): VAZI middleware +
 * query handler + query builder over Node's http module.
 * Usage: VAZI_TOKEN=vazi_... node examples/http-server.js
 * Then:  curl localhost:3000/items
 *        curl -X POST localhost:3000/query -d '{"sql":"SELECT 1"}'
 */
const http = require('node:http');
const { RestClient, vaziMiddleware, vaziQueryHandler } = require('../index.js');

const client = new RestClient({
  port: Number(process.env.VAZI_HTTP_PORT || 7655),
  token: process.env.VAZI_TOKEN,
  username: process.env.VAZI_USER,
  password: process.env.VAZI_PASSWORD,
});
const middleware = vaziMiddleware({ client });
const queryHandler = vaziQueryHandler();

const server = http.createServer((req, res) => {
  middleware(req, res, async () => {
    try {
      if (req.url === '/items') {
        const result = await req.vazi.select('items').orderBy('id').execute(req.vazi.client);
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify(result));
      } else if (req.url === '/query' && req.method === 'POST') {
        await queryHandler(req, res);
      } else {
        res.writeHead(404, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: { code: 1001, message: 'not found' } }));
      }
    } catch (error) {
      res.writeHead(error.status || 500, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: { code: error.code || 9002, message: error.message } }));
    }
  });
});

server.listen(Number(process.env.PORT || 3000), () => {
  console.log(`VAZI http example on :${process.env.PORT || 3000}`);
});
