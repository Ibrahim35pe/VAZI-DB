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
    // Client-side request timeout (ms). The server has no statement
    // cancellation API: on timeout the HTTP request is aborted locally
    // and the statement may still execute server-side.
    this.timeoutMs = options.timeoutMs || null;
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
    const payload = body === undefined ? null : JSON.stringify(body);
    const timeoutMs = options.timeoutMs ?? this.timeoutMs;
    const signal = options.signal || null;
    return new Promise((resolve, reject) => {
      let settled = false;
      const done = (fn, value) => { if (!settled) { settled = true; fn(value); } };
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
            'Content-Type': 'application/json',
            ...(payload ? { 'Content-Length': Buffer.byteLength(payload) } : {}),
            ...(this.authorization() ? { Authorization: this.authorization() } : {}),
          },
        },
        (res) => {
          const chunks = [];
          res.on('data', (chunk) => chunks.push(chunk));
          res.on('end', () => {
            const text = Buffer.concat(chunks).toString('utf8');
            let json = null;
            try { json = JSON.parse(text); } catch { /* non-JSON */ }
            if (res.statusCode >= 400) {
              const error = json && json.error ? json.error : {};
              done(reject, new VaziRestError(
                error.code || 9002,
                error.message || `HTTP ${res.statusCode}`,
                res.statusCode,
              ));
            } else {
              done(resolve, json);
            }
          });
        },
      );
      req.on('error', (err) => done(reject, err));
      if (timeoutMs) {
        req.setTimeout(timeoutMs, () => {
          req.destroy();
          done(reject, new VaziTimeoutError(
            `client-side timeout after ${timeoutMs}ms waiting for ${method} ${path}; `
            + 'the server has no statement cancellation, so the statement may still execute'));
        });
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
};
