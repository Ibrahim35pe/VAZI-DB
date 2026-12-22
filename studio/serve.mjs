#!/usr/bin/env node
// Standalone VAZI Studio static server + /v1 reverse proxy.
//
// Studio is normally embedded in vazi-server at /studio/ (same
// origin, no proxy needed). This server exists for docker-compose,
// where Studio runs as its own service: it serves studio/ statically
// and proxies /v1/* to the vazi service, because the REST API sends
// no CORS headers and a cross-origin Studio could not call it.
//
// Env: STUDIO_PORT (8078), STUDIO_HOST (0.0.0.0),
//      VAZI_HTTP_URL (http://127.0.0.1:7655)
// Zero dependencies (node:http only).
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const root = path.dirname(fileURLToPath(import.meta.url));
const port = Number(process.env.STUDIO_PORT || 8078);
const host = process.env.STUDIO_HOST || '0.0.0.0';
const upstream = new URL(process.env.VAZI_HTTP_URL || 'http://127.0.0.1:7655');

const types = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.mjs': 'text/javascript; charset=utf-8',
  '.json': 'application/json',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
};

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://studio.local');
  if (url.pathname.startsWith('/v1/')) {
    const proxyReq = http.request(
      {
        hostname: upstream.hostname,
        port: upstream.port,
        path: url.pathname + url.search,
        method: req.method,
        headers: { ...req.headers, host: upstream.host },
      },
      (proxyRes) => {
        res.writeHead(proxyRes.statusCode, proxyRes.headers);
        proxyRes.pipe(res);
      },
    );
    proxyReq.on('error', (err) => {
      res.writeHead(502, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: { message: `vazi upstream unreachable: ${err.message}` } }));
    });
    req.pipe(proxyReq);
    return;
  }
  const rel = url.pathname === '/' ? 'index.html' : url.pathname.slice(1);
  const file = path.normalize(path.join(root, rel));
  // Prefix check on a path boundary: a sibling like
  // `<root>-evil/...` also starts with the root string.
  if (
    !(file === root || file.startsWith(root + path.sep)) ||
    !fs.existsSync(file) ||
    fs.statSync(file).isDirectory()
  ) {
    res.writeHead(404, { 'content-type': 'text/plain' });
    res.end('not found');
    return;
  }
  res.writeHead(200, { 'content-type': types[path.extname(file)] || 'application/octet-stream' });
  fs.createReadStream(file).pipe(res);
});

server.listen(port, host, () => {
  console.log(`VAZI Studio at http://${host}:${port}/ (proxying /v1 to ${upstream.origin})`);
});
