'use strict';
/** Vazi DB Phase 9: REST + change-feed client (@vazi/database).
 *
 * Delivery guarantee: at-least-once with resume token = change seq.
 * Persist the last processed seq and pass it as `since` on reconnect;
 * duplicates are possible if you resume from an older seq.
 * Push delivery uses the WebSocket API (subscribeChanges) when a
 * global WebSocket is available (Node >= 22 / browsers); polling
 * (pollChanges) works everywhere.
 */
const http = require('node:http');
const https = require('node:https');
const fs = require('node:fs');

class VaziRestError extends Error {
  constructor(code, message, status) {
    super(message);
    this.name = 'VaziRestError';
    this.code = code;
    this.status = status;
  }
}

/** Client-side statement timeout/abort. The server has no statement
 * cancellation API yet, so this only stops the client waiting: the
 * statement may still execute server-side. `clientSide` is always true
 * so callers do not mistake it for a server-confirmed cancellation. */
class VaziTimeoutError extends Error {
  constructor(message) {
    super(message);
    this.name = 'VaziTimeoutError';
    this.code = 'CLIENT_TIMEOUT';
    this.clientSide = true;
  }
}

const IDENT_RE = /^[A-Za-z_][A-Za-z0-9_]*$/;
function requireIdent(value, what) {
  if (typeof value !== 'string' || !IDENT_RE.test(value)) {
    throw new VaziRestError(1001, `invalid ${what} identifier: ${JSON.stringify(value)}`, 400);
  }
  return value;
}

/** Next free schema revision for a migration manifest's `to_revision`.
 * Every DDL commits a revision and a failed/staged migration leaves its
 * draft revision behind, so the next number is max(existing)+1 — NOT
 * active_revision+1 in general (friction report item 5). Pure function
 * over a GET /v1/schemas response; see RestClient.nextRevision(). */
function nextRevisionFromSchemas(schemas) {
  const revisions = (schemas && schemas.revisions) || [];
  let max = 0;
  for (const rev of revisions) {
    const n = typeof rev === 'number' ? rev : rev && rev.revision;
    if (typeof n === 'number' && n > max) max = n;
  }
  const active = schemas && typeof schemas.active_revision === 'number'
    ? schemas.active_revision : 0;
  return Math.max(max, active) + 1;
}

const GRANT_PRIVILEGES = ['SELECT', 'INSERT', 'UPDATE', 'DELETE', 'ALL PRIVILEGES'];

/** Build the GRANT statements for a least-privilege app user.
 * grants: [{table, privileges: ['SELECT','INSERT',...], columns?: [...]}]
 * table may be '*' for ALL TABLES. Identifiers are strictly validated
 * (they cannot be bound parameters in DDL), so this cannot inject SQL.
 * Granting anything to a user makes them restricted: every table/column
 * access then needs a matching grant (see docs/FEATURE_STATUS.md). */
function appUserGrantStatements({ username, grants = [] } = {}) {
  requireIdent(username, 'username');
  return grants.map((grant) => {
    const privileges = (grant.privileges || []).map((p) => String(p).toUpperCase());
    if (!privileges.length || privileges.some((p) => !GRANT_PRIVILEGES.includes(p))) {
      throw new VaziRestError(1001,
        `invalid privileges ${JSON.stringify(grant.privileges)}; expected subset of ${GRANT_PRIVILEGES.join(', ')}`, 400);
    }
    const columns = grant.columns && grant.columns.length
      ? ` (${grant.columns.map((c) => requireIdent(c, 'column')).join(', ')})`
      : '';
    const target = grant.table === '*'
      ? 'ALL TABLES'
      : requireIdent(grant.table, 'table');
    return `GRANT ${privileges.join(', ')}${columns} ON ${target} TO ${username}`;
  });
}

/** Convert an SDK tagged value ({type:'money',...}) or plain JS value
 * to the REST JSON parameter form ($type wrappers). */
function toJsonParam(value) {
  if (value === null || value === undefined) return null;
  if (typeof value === 'bigint') return Number(value);
  if (value instanceof Uint8Array) {
    return { $type: 'binary', value: Buffer.from(value).toString('base64') };
  }
  if (value instanceof Date) {
    return { $type: 'timestamp', micros: value.getTime() * 1000 };
  }
  if (typeof value === 'object' && typeof value.type === 'string') {
    switch (value.type) {
      case 'money':
        return { $type: 'money', minor: String(value.minor), currency: value.currency };
      case 'decimal':
        return { $type: 'decimal', value: value.value };
      case 'uuid':
      case 'date':
      case 'email':
      case 'phone':
        return { $type: value.type, value: value.value };
      case 'time':
        return value.micros !== undefined
          ? { $type: 'time', micros: Number(value.micros) }
          : { $type: 'time', value: value.value };
      case 'timestamp':
        return { $type: 'timestamp', micros: Number(value.micros) };
      case 'percentage':
        return { $type: 'percentage', basis_points: Number(value.percentX100) };
      case 'geo':
        return { $type: 'geo', lat: value.lat, lon: value.lon };
      case 'json':
        return { $type: 'json', value: value.value };
      case 'int16':
      case 'int32':
      case 'uint64':
        return Number(value.value);
      default:
        return value;
    }
  }
  return value;
}


// --- Streaming blobs (chunked upload/download; docs/MEDIA_STORAGE.md) ---
// Memory contract: upload/download hold at most one negotiated chunk
// (default 1 MiB, server hard cap 8 MiB), never the whole blob.
const DEFAULT_BLOB_CHUNK_SIZE = 1024 * 1024;
const MIN_BLOB_CHUNK_SIZE = 16 * 1024;
const MAX_BLOB_CHUNK_SIZE = 8 * 1024 * 1024;

const CRC_TABLE = (() => {
  const table = new Int32Array(256);
  for (let i = 0; i < 256; i += 1) {
    let c = i;
    for (let k = 0; k < 8; k += 1) c = (c & 1) ? (0xEDB88320 ^ (c >>> 1)) : (c >>> 1);
    table[i] = c;
  }
  return table;
})();

/** Incremental CRC-32 (IEEE): state starts at 0xFFFFFFFF, finish with ^ 0xFFFFFFFF. */
function crc32Update(state, buf) {
  let crc = state;
  for (let i = 0; i < buf.length; i += 1) {
    crc = CRC_TABLE[(crc ^ buf[i]) & 0xFF] ^ (crc >>> 8);
  }
  return crc;
}
function blobCrc32(buf) {
  return (crc32Update(0xFFFFFFFF, buf) ^ 0xFFFFFFFF) >>> 0;
}
function crc32Hex(crc) {
  return (crc >>> 0).toString(16).padStart(8, '0');
}

function asBuffer(piece) {
  if (Buffer.isBuffer(piece)) return piece;
  if (piece instanceof Uint8Array) {
    return Buffer.from(piece.buffer, piece.byteOffset, piece.byteLength);
  }
  throw new VaziRestError(1001, `blob source pieces must be Uint8Array/Buffer, got ${typeof piece}`, 400);
}

/** Rechunk an async/sync iterable of byte pieces into exact
 * chunkSize pieces (last piece may be short). Holds at most one
 * chunk plus the caller's current piece; large pieces are sliced
 * as views, not copied. A lone Buffer/Uint8Array source is treated
 * as one piece (the caller already holds it whole). */
async function* rechunkBlobSource(source, chunkSize) {
  const iterable = (source instanceof Uint8Array) ? [source] : source;
  let pending = Buffer.alloc(0);
  for await (const piece of iterable) {
    let buf = asBuffer(piece);
    while (buf.length > 0) {
      if (pending.length === 0 && buf.length >= chunkSize) {
        yield buf.subarray(0, chunkSize);
        buf = buf.subarray(chunkSize);
      } else {
        const take = Math.min(chunkSize - pending.length, buf.length);
        pending = pending.length === 0
          ? Buffer.from(buf.subarray(0, take))
          : Buffer.concat([pending, buf.subarray(0, take)]);
        buf = buf.subarray(take);
        if (pending.length === chunkSize) {
          yield pending;
          pending = Buffer.alloc(0);
        }
      }
    }
  }
  if (pending.length > 0) yield pending;
}

class RestClient {
  constructor(options = {}) {
    this.host = options.host || '127.0.0.1';
    this.port = options.port || 7655;
    this.token = options.token || null;
    this.username = options.username || null;
    this.password = options.password || null;
    // Phase B TLS: options.tlsCaPath enables HTTPS with verification.
    this.tlsCaPath = options.tlsCaPath || null;
    this.tlsServerName = options.tlsServerName || null;
    // Client-side TOTAL request timeout (ms): DNS/connect/write/
    // read under one deadline (socket inactivity alone lets a
    // trickling peer extend it indefinitely). Default 30s; pass
    // 0 or null explicitly to disable. The server has no statement
    // cancellation API: on timeout the HTTP request is aborted
    // locally and the statement may still execute server-side.
    this.timeoutMs = options.timeoutMs === undefined ? 30000 : options.timeoutMs;
    // Largest response body buffered. Default 512 MiB.
    this.maxResponseBytes = options.maxResponseBytes ?? 512 * 1024 * 1024;
    this.isRestClient = true;
  }

  authorization() {
    if (this.token) return `Bearer ${this.token}`;
    if (this.username) {
      return `Basic ${Buffer.from(`${this.username}:${this.password || ''}`).toString('base64')}`;
    }
    return null;
  }

  request(method, path, body, options = {}) {
    const payload = body === undefined ? null : Buffer.from(JSON.stringify(body));
    return this._rawRequest(method, path, payload,
      { 'Content-Type': 'application/json' }, options)
      .then(({ status, body: responseBody }) => {
        const text = responseBody.toString('utf8');
        let json = null;
        try { json = JSON.parse(text); } catch { /* non-JSON */ }
        if (status >= 400) {
          const error = json && json.error ? json.error : {};
          throw new VaziRestError(
            error.code || 9002,
            error.message || `HTTP ${status}`,
            status,
          );
        }
        return json;
      });
  }

  /** Raw binary request (blob chunks): resolves {status, headers,
   * body: Buffer} without interpreting the status. Response is
   * buffered whole, so use only for bounded payloads (blob chunks
   * are capped at 8 MiB by the server). */
  _rawRequest(method, path, payload, headers = {}, options = {}) {
    const timeoutMs = 'timeoutMs' in options ? options.timeoutMs : this.timeoutMs;
    const maxResponseBytes = options.maxResponseBytes ?? this.maxResponseBytes;
    const signal = options.signal || null;
    return new Promise((resolve, reject) => {
      let settled = false;
      let timer = null;
      const done = (fn, value) => {
        if (!settled) {
          settled = true;
          if (timer) clearTimeout(timer);
          fn(value);
        }
      };
      const transport = this.tlsCaPath ? https : http;
      const req = transport.request(
        {
          host: this.host,
          port: this.port,
          path,
          method,
          ...(this.tlsCaPath
            ? {
                ca: fs.readFileSync(this.tlsCaPath),
                servername: this.tlsServerName || this.host,
              }
            : {}),
          headers: {
            ...headers,
            ...(payload ? { 'Content-Length': payload.length } : {}),
            ...(this.authorization() ? { Authorization: this.authorization() } : {}),
          },
        },
        (res) => {
          const chunks = [];
          let received = 0;
          res.on('data', (chunk) => {
            received += chunk.length;
            if (received > maxResponseBytes) {
              req.destroy();
              done(reject, new VaziRestError(1014,
                `HTTP response body exceeds client bound ${maxResponseBytes} bytes`,
                res.statusCode));
              return;
            }
            chunks.push(chunk);
          });
          res.on('error', (err) => done(reject, err));
          res.on('end', () => done(resolve, {
            status: res.statusCode,
            headers: res.headers,
            body: Buffer.concat(chunks),
          }));
        },
      );
      req.on('error', (err) => done(reject, err));
      if (timeoutMs) {
        // Total deadline timer (not socket inactivity).
        timer = setTimeout(() => {
          req.destroy();
          done(reject, new VaziTimeoutError(
            `client-side timeout after ${timeoutMs}ms waiting for ${method} ${path}; `
            + 'the server has no statement cancellation, so the statement may still execute'));
        }, timeoutMs);
        if (timer.unref) timer.unref();
      }
      if (signal) {
        const onAbort = () => {
          req.destroy();
          done(reject, new VaziTimeoutError(
            `client-side abort waiting for ${method} ${path}; `
            + 'the server has no statement cancellation, so the statement may still execute'));
        };
        if (signal.aborted) onAbort();
        else signal.addEventListener('abort', onAbort, { once: true });
      }
      if (payload) req.write(payload);
      req.end();
    });
  }

  health() { return this.request('GET', '/v1/health'); }
  metrics() { return this.request('GET', '/v1/metrics'); }
  databases() { return this.request('GET', '/v1/databases'); }
  schemas() { return this.request('GET', '/v1/schemas'); }
  migrations() { return this.request('GET', '/v1/migrations'); }

  /** POST /v1/query. Params: plain JS or SDK tagged values.
   * options: {timeoutMs, signal} — client-side only (see
   * VaziTimeoutError); there is no server statement cancellation. */
  query(sql, params = [], revision = null, options = {}) {
    return this.request('POST', '/v1/query', {
      sql,
      params: params.map(toJsonParam),
      ...(revision !== null && revision !== undefined ? { revision } : {}),
    }, options);
  }

  /** GET /v1/databases/{name} — tables/columns/indexes of the active
   * revision. Omit name to use the server's only database. */
  async database(name = null) {
    const dbName = name || (await this.databases()).databases[0].name;
    return this.request('GET', `/v1/databases/${encodeURIComponent(dbName)}`);
  }

  /** Next free schema revision for a migration manifest `to_revision`
   * (max existing revision + 1). See nextRevisionFromSchemas. Note a
   * concurrent DDL/migration can still take the number first — if
   * staging then fails, recompute and retry with a fresh manifest. */
  async nextRevision() {
    return nextRevisionFromSchemas(await this.schemas());
  }

  /** Create a least-privilege app user (friction report item 12):
   * creates the user via the admin API, then applies GRANTs so the
   * app never holds admin credentials. Requires an admin identity on
   * this client. Example:
   *   await admin.createAppUser({ username: 'game_app', password,
   *     role: 'readwrite',
   *     grants: [{ table: 'players',
   *                privileges: ['SELECT', 'INSERT', 'UPDATE'] }] });
   * If a grant fails, the just-created user is deleted again (best
   * effort) so no half-configured account is left behind. */
  async createAppUser({ username, password, role = 'readwrite', grants = [] } = {}) {
    requireIdent(username, 'username');
    if (!['admin', 'readwrite', 'readonly'].includes(role)) {
      throw new VaziRestError(1001, `invalid role: ${role}`, 400);
    }
    const statements = appUserGrantStatements({ username, grants });
    await this.request('POST', '/v1/admin/users', { username, password, role });
    try {
      for (const statement of statements) await this.query(statement);
    } catch (err) {
      try {
        await this.request('DELETE', `/v1/admin/users/${encodeURIComponent(username)}`);
      } catch { /* keep the original grant error */ }
      throw err;
    }
    return { username, role, grantStatements: statements };
  }

  async beginTransaction(options = {}) {
    const txn = await this.request('POST', '/v1/transactions', options);
    const client = this;
    return {
      id: txn.id,
      revision: txn.revision,
      query(sql, params = []) {
        return client.request('POST', `/v1/transactions/${txn.id}/query`, {
          sql,
          params: params.map(toJsonParam),
        });
      },
      commit() { return client.request('POST', `/v1/transactions/${txn.id}/commit`, {}); },
      rollback() { return client.request('POST', `/v1/transactions/${txn.id}/rollback`, {}); },
    };
  }

  /** One page of the durable change log. */
  changesSince(since = 0, { table = null, limit = 100 } = {}) {
    const qs = new URLSearchParams({ since: String(since), limit: String(limit) });
    if (table) qs.set('table', table);
    return this.request('GET', `/v1/changes?${qs.toString()}`);
  }

  /** Poll the change feed. onEvent(event) may return false to stop.
   * Resolves with the last delivered seq (your resume token). */
  async pollChanges({ since = 0, table = null, intervalMs = 250, maxEvents = null, onEvent }) {
    let cursor = since;
    let delivered = 0;
    for (;;) {
      const page = await this.changesSince(cursor, { table, limit: 256 });
      if (page.events.length === 0) {
        if (maxEvents !== null && delivered >= maxEvents) return cursor;
        await new Promise((r) => setTimeout(r, intervalMs));
        continue;
      }
      for (const event of page.events) {
        cursor = event.seq;
        delivered += 1;
        if (onEvent && (await onEvent(event)) === false) return cursor;
        if (maxEvents !== null && delivered >= maxEvents) return cursor;
      }
      cursor = Math.max(cursor, page.next_since);
    }
  }

  // --- Streaming blobs ---
  // A committed blob is referenced by id; store the id in a row.
  // No transaction spans blob commit + row insert: upload first,
  // then insert the row referencing the id.

  /** One blob HTTP call with bounded 429 retries (Retry-After,
   * capped at 65 s, 3 attempts). Throws VaziRestError on >= 400. */
  async _blobCall(method, path, payload, headers = {}) {
    for (let attempt = 1; ; attempt += 1) {
      const result = await this._rawRequest(method, path, payload, headers);
      if (result.status === 429 && attempt < 3) {
        const wait = Math.min(Number(result.headers['retry-after']) || 5, 65);
        await new Promise((r) => setTimeout(r, wait * 1000));
        continue;
      }
      if (result.status >= 400) {
        let error = {};
        try { error = JSON.parse(result.body.toString('utf8')).error || {}; } catch { /* raw */ }
        throw new VaziRestError(
          error.code || 9002,
          error.message || `HTTP ${result.status}`,
          result.status,
        );
      }
      return result;
    }
  }

  async _blobJson(method, path, body) {
    const payload = body === undefined ? null : Buffer.from(JSON.stringify(body));
    const { body: responseBody } = await this._blobCall(
      method, path, payload, { 'Content-Type': 'application/json' });
    return JSON.parse(responseBody.toString('utf8'));
  }

  /** Begin a chunked upload session. Returns the session metadata
   * ({upload_id, blob_id, chunk_size, ...}); drive it with
   * putBlobChunk/commitBlobUpload/abortBlobUpload, or use
   * uploadBlob() for the whole flow. */
  async beginBlobUpload({ name = null, contentType = null, chunkSize = null, expectedSize = null } = {}) {
    if (chunkSize !== null
      && (chunkSize < MIN_BLOB_CHUNK_SIZE || chunkSize > MAX_BLOB_CHUNK_SIZE)) {
      throw new VaziRestError(1001,
        `chunkSize must be ${MIN_BLOB_CHUNK_SIZE}..${MAX_BLOB_CHUNK_SIZE}, got ${chunkSize}`, 400);
    }
    return this._blobJson('POST', '/v1/blobs/uploads', {
      ...(name !== null ? { name } : {}),
      ...(contentType !== null ? { content_type: contentType } : {}),
      ...(chunkSize !== null ? { chunk_size: chunkSize } : {}),
      ...(expectedSize !== null ? { expected_size: expectedSize } : {}),
    });
  }

  blobUploadStatus(uploadId) {
    return this._blobJson('GET', `/v1/blobs/uploads/${uploadId}`);
  }

  /** PUT one sequential chunk (<= session chunk_size). Retrying the
   * most recent chunk with identical bytes is idempotent. */
  async putBlobChunk(uploadId, index, chunk) {
    const buf = asBuffer(chunk);
    const { body } = await this._blobCall(
      'PUT', `/v1/blobs/uploads/${uploadId}/chunks/${index}`, buf,
      {
        'Content-Type': 'application/octet-stream',
        'X-Vazi-Chunk-Crc32': crc32Hex(blobCrc32(buf)),
      });
    return JSON.parse(body.toString('utf8'));
  }

  commitBlobUpload(uploadId, expectedCrc32 = null) {
    return this._blobJson('POST', `/v1/blobs/uploads/${uploadId}/commit`, {
      ...(expectedCrc32 !== null ? { expected_crc32: crc32Hex(expectedCrc32) } : {}),
    });
  }

  abortBlobUpload(uploadId) {
    return this._blobJson('DELETE', `/v1/blobs/uploads/${uploadId}`);
  }

  /** Upload from an async iterable / iterable of Uint8Array pieces
   * (a Node Readable works), a lone Buffer, rechunked to the
   * negotiated chunk size. Holds at most one chunk (+ the caller's
   * current piece). On error the session is aborted best-effort.
   * Resolves the committed blob metadata. */
  async uploadBlob(source, options = {}) {
    const session = await this.beginBlobUpload(options);
    let state = 0xFFFFFFFF;
    let index = 0;
    try {
      for await (const chunk of rechunkBlobSource(source, session.chunk_size)) {
        state = crc32Update(state, chunk);
        await this.putBlobChunk(session.upload_id, index, chunk);
        index += 1;
      }
      return await this.commitBlobUpload(
        session.upload_id, (state ^ 0xFFFFFFFF) >>> 0);
    } catch (err) {
      try { await this.abortBlobUpload(session.upload_id); } catch { /* keep original */ }
      throw err;
    }
  }

  blobMeta(id) { return this._blobJson('GET', `/v1/blobs/${id}`); }

  async listBlobs(limit = 100) {
    const result = await this._blobJson('GET', `/v1/blobs?limit=${limit}`);
    return result.blobs;
  }

  deleteBlob(id) { return this._blobJson('DELETE', `/v1/blobs/${id}`); }

  /** One bounded byte range (span <= MAX_BLOB_CHUNK_SIZE). */
  async blobRange(id, start, endInclusive) {
    const { body } = await this._blobCall('GET', `/v1/blobs/${id}`, null,
      { Range: `bytes=${start}-${endInclusive}` });
    return body;
  }

  /** Async generator over a blob's chunks (each <= chunk_size).
   * Per-chunk CRC-32 is verified as chunks arrive; the whole-blob
   * CRC-32 is verified after the last chunk, so consume the
   * generator fully to get that guarantee (a mismatch throws
   * after the final yield). */
  async *downloadBlobChunks(id) {
    const meta = await this.blobMeta(id);
    let state = 0xFFFFFFFF;
    for (let index = 0; index < meta.chunk_count; index += 1) {
      const { headers, body } = await this._blobCall(
        'GET', `/v1/blobs/${id}/chunks/${index}`, null);
      const declared = headers['x-vazi-chunk-crc32'];
      const actual = crc32Hex(blobCrc32(body));
      if (declared && declared !== actual) {
        throw new VaziRestError(2003,
          `blob ${id} chunk ${index} crc32 mismatch in transit: header ${declared} but body hashes to ${actual}`,
          200);
      }
      state = crc32Update(state, body);
      yield body;
    }
    const whole = crc32Hex((state ^ 0xFFFFFFFF) >>> 0);
    if (whole !== meta.crc32) {
      throw new VaziRestError(2003,
        `blob ${id} whole-blob crc32 mismatch: metadata ${meta.crc32} but downloaded data hashes to ${whole}`,
        200);
    }
  }

  /** Push subscription over WebSocket (global WebSocket, Node >= 22
   * or browser). Requires a token (browsers/Node cannot set the
   * Authorization header on WebSocket). Returns {close, ready}. */
  subscribeChanges({ since = null, table = null, onEvent, onError = null } = {}) {
    if (typeof WebSocket === 'undefined') {
      throw new Error('global WebSocket is not available in this runtime; use pollChanges()');
    }
    if (!this.token) {
      throw new Error('subscribeChanges requires a token (WebSocket cannot set Authorization headers)');
    }
    const ws = new WebSocket(`ws://${this.host}:${this.port}/v1/ws?token=${encodeURIComponent(this.token)}`);
    let resolveReady;
    let rejectReady;
    const ready = new Promise((resolve, reject) => { resolveReady = resolve; rejectReady = reject; });
    ws.addEventListener('open', () => {
      ws.send(JSON.stringify({
        type: 'subscribe',
        channel: 'changes',
        ...(table ? { table } : {}),
        ...(since !== null && since !== undefined ? { since } : {}),
      }));
    });
    ws.addEventListener('message', (message) => {
      let data;
      try { data = JSON.parse(message.data); } catch { return; }
      if (data.type === 'subscribed') resolveReady(data);
      else if (data.type === 'change' && onEvent) onEvent(data.event);
      else if (data.type === 'error' && onError) onError(data);
    });
    ws.addEventListener('error', (event) => {
      rejectReady(event);
      if (onError) onError(event);
    });
    return { ready, close: () => ws.close(), socket: ws };
  }
}

module.exports = {
  RestClient, VaziRestError, VaziTimeoutError, toJsonParam,
  nextRevisionFromSchemas, appUserGrantStatements,
  blobCrc32, rechunkBlobSource,
  DEFAULT_BLOB_CHUNK_SIZE, MIN_BLOB_CHUNK_SIZE, MAX_BLOB_CHUNK_SIZE,
};
