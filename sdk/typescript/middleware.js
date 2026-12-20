'use strict';
/** Vazi DB Phase 9: Express-style middleware + plain-http adapter.
 *
 * No Express dependency: the middleware follows the (req, res, next)
 * signature, so it drops into Express if you have it, and the plain
 * `http` example (examples/http-server.js) shows the same handlers
 * with zero dependencies. Runnable/tested here with plain http;
 * Express itself is not installed in this repo's test environment,
 * so the Express integration is "compatible by signature", labelled
 * as such in docs/INTEGRATIONS.md.
 *
 *   const express = require('express');           // your dependency
 *   const { RestClient, vaziMiddleware, vaziQueryHandler } = require('@vazi/database');
 *   const app = express();
 *   app.use(express.json());
 *   app.use(vaziMiddleware({ client: new RestClient({ token: process.env.VAZI_TOKEN }) }));
 *   app.get('/items', async (req, res) => {
 *     const result = await req.vazi.select('items').orderBy('id').execute(req.vazi.client);
 *     res.json(result);
 *   });
 *   app.post('/query', vaziQueryHandler());  // {sql, params, revision} -> result JSON
 */
const { select, insertInto, update, deleteFrom } = require('./query-builder');

/** Attach req.vazi = {client, query(sql,params), select, insertInto, update, deleteFrom}. */
function vaziMiddleware({ client, revision = null } = {}) {
  if (!client) throw new Error('vaziMiddleware requires {client}');
  return function vazi(req, res, next) {
    req.vazi = {
      client,
      revision,
      query(sql, params = []) {
        return client.isRestClient
          ? client.query(sql, params, revision)
          : client.query(sql, params);
      },
      select,
      insertInto,
      update,
      deleteFrom,
    };
    if (typeof next === 'function') next();
  };
}

function readJsonBody(req) {
  if (req.body && typeof req.body === 'object') return Promise.resolve(req.body);
  return new Promise((resolve, reject) => {
    const chunks = [];
    req.on('data', (chunk) => chunks.push(chunk));
    req.on('end', () => {
      const text = Buffer.concat(chunks).toString('utf8');
      if (!text) return resolve({});
      try {
        resolve(JSON.parse(text));
      } catch (error) {
        reject(error);
      }
    });
    req.on('error', reject);
  });
}

function sendJson(res, status, body) {
  const text = JSON.stringify(body);
  if (typeof res.status === 'function' && typeof res.json === 'function') {
    // Express response.
    res.status(status).json(body);
    return;
  }
  res.writeHead(status, { 'Content-Type': 'application/json' });
  res.end(text);
}

/** Handler executing {sql, params?, revision?} from the JSON body.
 * Requires vaziMiddleware upstream (or pass {client}). Errors keep
 * the VAZI numeric code: {error:{code,message}}. */
function vaziQueryHandler(options = {}) {
  return async function handler(req, res, next) {
    try {
      const client = options.client || (req.vazi && req.vazi.client);
      if (!client) throw new Error('vaziQueryHandler needs vaziMiddleware upstream or {client}');
      const body = await readJsonBody(req);
      if (!body.sql || typeof body.sql !== 'string') {
        return sendJson(res, 400, { error: { code: 1001, message: 'body.sql (string) is required' } });
      }
      const revision = body.revision !== undefined
        ? body.revision
        : (req.vazi ? req.vazi.revision : null);
      const result = client.isRestClient
        ? await client.query(body.sql, body.params || [], revision)
        : await client.query(body.sql, body.params || []);
      return sendJson(res, 200, result);
    } catch (error) {
      if (typeof next === 'function' && options.forwardErrors) return next(error);
      const status = error.status || 500;
      return sendJson(res, status, {
        error: { code: error.code || 9002, message: error.message },
      });
    }
  };
}

module.exports = { vaziMiddleware, vaziQueryHandler };
