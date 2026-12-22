'use strict';
/** REST total-timeout + response-body cap regressions. */
const { test } = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');
const { RestClient } = require('../rest.js');

async function withServer(handler, fn) {
  const server = http.createServer(handler);
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  try {
    return await fn(server.address().port);
  } finally {
    server.closeAllConnections();
    await new Promise((r) => server.close(r));
  }
}

test('default timeout is 30s total; explicit null disables', () => {
  assert.equal(new RestClient({}).timeoutMs, 30000);
  assert.equal(new RestClient({ timeoutMs: null }).timeoutMs, null);
  assert.equal(new RestClient({ timeoutMs: 0 }).timeoutMs, 0);
});

test('trickling response hits total deadline, not inactivity', async () => {
  await withServer((req, res) => {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    const timer = setInterval(() => res.write(' '), 50);
    req.on('close', () => clearInterval(timer));
  }, async (port) => {
    const client = new RestClient({ host: '127.0.0.1', port, timeoutMs: 300 });
    const started = Date.now();
    await assert.rejects(client.health(), /timeout after 300ms/);
    assert.ok(Date.now() - started < 2000, 'total deadline not enforced');
  });
});

test('oversize response body rejected at cap', async () => {
  await withServer((req, res) => {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(Buffer.alloc(100_000, 0x61));
  }, async (port) => {
    const client = new RestClient({
      host: '127.0.0.1', port, maxResponseBytes: 1024,
    });
    await assert.rejects(client.health(), /exceeds client bound 1024/);
  });
});
