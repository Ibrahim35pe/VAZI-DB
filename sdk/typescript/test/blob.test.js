'use strict';
/** Streaming blob client unit tests: rechunking bounds, CRC-32, and
 * upload/download flows against an in-memory fake of the blob HTTP
 * API (the real server path is covered by the Rust SDK e2e test). */
const { test } = require('node:test');
const assert = require('node:assert/strict');
const {
  RestClient, blobCrc32, rechunkBlobSource,
} = require('../rest.js');

function crcHex(buf) {
  return blobCrc32(buf).toString(16).padStart(8, '0');
}

test('blobCrc32 known vectors', () => {
  assert.equal(blobCrc32(Buffer.alloc(0)), 0);
  assert.equal(blobCrc32(Buffer.from('123456789')), 0xCBF43926);
});

test('rechunkBlobSource bounds every piece and preserves bytes', async () => {
  const pieces = [Buffer.alloc(10, 1), Buffer.alloc(10, 2), Buffer.alloc(3, 3)];
  const out = [];
  for await (const chunk of rechunkBlobSource(pieces, 16)) out.push(chunk);
  assert.deepEqual(out.map((c) => c.length), [16, 7]);
  assert.deepEqual(Buffer.concat(out), Buffer.concat(pieces));

  // One large piece is sliced, not copied whole per chunk.
  const big = Buffer.alloc(100, 9);
  const sizes = [];
  for await (const chunk of rechunkBlobSource(big, 32)) sizes.push(chunk.length);
  assert.deepEqual(sizes, [32, 32, 32, 4]);

  // Async iterable source.
  async function* gen() { yield Buffer.alloc(5, 1); yield Buffer.alloc(5, 2); }
  const asyncOut = [];
  for await (const chunk of rechunkBlobSource(gen(), 8)) asyncOut.push(chunk.length);
  assert.deepEqual(asyncOut, [8, 2]);

  // Empty source yields nothing.
  const empty = [];
  for await (const chunk of rechunkBlobSource([], 16)) empty.push(chunk);
  assert.equal(empty.length, 0);
});

/** Minimal in-memory fake of the server blob endpoints. */
function fakeClient() {
  const client = new RestClient({ host: '127.0.0.1', port: 1, token: 't' });
  const uploads = new Map();
  const blobs = new Map();
  const calls = [];
  client._rawRequest = async (method, path, payload, headers = {}) => {
    calls.push({ method, path, payloadLength: payload ? payload.length : 0 });
    const json = (status, obj) => ({
      status, headers: {}, body: Buffer.from(JSON.stringify(obj)),
    });
    let m;
    if (method === 'POST' && path === '/v1/blobs/uploads') {
      const body = JSON.parse(payload.toString());
      const session = {
        upload_id: 'upl_test', blob_id: 'blob_test',
        chunk_size: body.chunk_size || 1024 * 1024,
        chunks: [],
      };
      uploads.set(session.upload_id, session);
      return json(201, session);
    }
    if (method === 'PUT' && (m = path.match(/^\/v1\/blobs\/uploads\/(\w+)\/chunks\/(\d+)$/))) {
      const session = uploads.get(m[1]);
      assert.equal(Number(m[2]), session.chunks.length, 'sequential chunks');
      assert.ok(payload.length <= session.chunk_size, 'chunk bound');
      assert.equal(headers['X-Vazi-Chunk-Crc32'], crcHex(payload));
      session.chunks.push(Buffer.from(payload));
      return json(200, { next_chunk: session.chunks.length });
    }
    if (method === 'POST' && (m = path.match(/^\/v1\/blobs\/uploads\/(\w+)\/commit$/))) {
      const session = uploads.get(m[1]);
      const data = Buffer.concat(session.chunks);
      const body = JSON.parse(payload.toString());
      assert.equal(body.expected_crc32, crcHex(data), 'whole-blob crc at commit');
      const meta = {
        id: session.blob_id, size: data.length,
        chunk_size: session.chunk_size, chunk_count: session.chunks.length,
        crc32: crcHex(data),
      };
      blobs.set(meta.id, { meta, chunks: session.chunks });
      uploads.delete(m[1]);
      return json(201, meta);
    }
    if (method === 'DELETE' && (m = path.match(/^\/v1\/blobs\/uploads\/(\w+)$/))) {
      uploads.delete(m[1]);
      return json(200, { aborted: true });
    }
    if (method === 'GET' && (m = path.match(/^\/v1\/blobs\/(\w+)\/chunks\/(\d+)$/))) {
      const blob = blobs.get(m[1]);
      const chunk = blob.chunks[Number(m[2])];
      return {
        status: 200,
        headers: { 'x-vazi-chunk-crc32': crcHex(chunk) },
        body: chunk,
      };
    }
    if (method === 'GET' && (m = path.match(/^\/v1\/blobs\/(\w+)$/))) {
      return json(200, blobs.get(m[1]).meta);
    }
    throw new Error(`unexpected fake call ${method} ${path}`);
  };
  return { client, uploads, blobs, calls };
}

test('uploadBlob rechunks an async source; downloadBlobChunks verifies', async () => {
  const { client, calls } = fakeClient();
  const data = Buffer.alloc(16 * 1024 * 2 + 100, 7);
  async function* source() {
    yield data.subarray(0, 5000);
    yield data.subarray(5000, 20000);
    yield data.subarray(20000);
  }
  const meta = await client.uploadBlob(source(), { chunkSize: 16 * 1024 });
  assert.equal(meta.size, data.length);
  assert.equal(meta.chunk_count, 3);
  assert.equal(meta.crc32, crcHex(data));
  const puts = calls.filter((c) => c.method === 'PUT');
  assert.deepEqual(puts.map((c) => c.payloadLength), [16384, 16384, 100]);

  const parts = [];
  for await (const chunk of client.downloadBlobChunks(meta.id)) {
    assert.ok(chunk.length <= 16 * 1024, 'download chunk bound');
    parts.push(chunk);
  }
  assert.deepEqual(Buffer.concat(parts), data);
});

test('uploadBlob aborts the session when the source fails', async () => {
  const { client, uploads } = fakeClient();
  async function* bad() {
    yield Buffer.alloc(16 * 1024, 1);
    throw new Error('source died');
  }
  await assert.rejects(
    client.uploadBlob(bad(), { chunkSize: 16 * 1024 }), /source died/);
  assert.equal(uploads.size, 0, 'session aborted, nothing left behind');
});

test('downloadBlobChunks rejects a corrupted chunk', async () => {
  const { client, blobs } = fakeClient();
  const meta = await client.uploadBlob(Buffer.alloc(100, 3), { chunkSize: 16 * 1024 });
  blobs.get(meta.id).chunks[0] = Buffer.alloc(100, 4); // corrupt after commit
  await assert.rejects(async () => {
    for await (const chunk of client.downloadBlobChunks(meta.id)) { void chunk; }
  }, /crc32 mismatch/);
});
