'use strict';
/**
 * @vazi/database — Vazi DB TypeScript/Node client SDK over VZP/1 (Phase 8).
 * Same conceptual API as the Rust and Python SDKs: VaziClient.connect,
 * query, prepare/execute, begin/commit/rollback + transaction, ping, close.
 * Plain TCP by default; TLS with verification via `tlsCaPath` (Phase B —
 * see docs/VZP_PROTOCOL.md). No dependencies; uses node:net/node:tls only.
 * Types are in index.d.ts.
 */
const net = require('node:net');
const tls = require('node:tls');
const fs = require('node:fs');

const MAGIC = Buffer.from('EVP1', 'ascii');
const PROTOCOL_VERSION = 1;
const DEFAULT_MAX_FRAME = 160 * 1024 * 1024;
const MSG = {
  HELLO: 1, AUTH: 2, QUERY: 3, PREPARE: 4, EXECUTE: 5, BEGIN: 6,
  COMMIT: 7, ROLLBACK: 8, PING: 9, BYE: 10, CLOSE_PREPARED: 11,
  HELLO_OK: 101, AUTH_OK: 102, RESULT_BEGIN: 103, ROW_BATCH: 104,
  RESULT_END: 105, PREPARED: 106, OK: 107, PONG: 108, ERROR: 109, BYE_OK: 110,
};
const ROLE_NAMES = { 1: 'admin', 2: 'readwrite', 3: 'readonly' };

class VaziError extends Error {
  constructor(code, message) {
    super(`[VAZI-${code}] ${message}`);
    this.name = 'VaziError';
    this.code = code;
  }
}

// CRC-32 (IEEE), table-driven — same checksum as the Rust implementation.
const CRC_TABLE = (() => {
  const table = new Int32Array(256);
  for (let i = 0; i < 256; i++) {
    let c = i;
    for (let k = 0; k < 8; k++) c = c & 1 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
    table[i] = c;
  }
  return table;
})();
function crc32(buf) {
  let crc = 0xffffffff;
  for (let i = 0; i < buf.length; i++) {
    crc = CRC_TABLE[(crc ^ buf[i]) & 0xff] ^ (crc >>> 8);
  }
  return (crc ^ 0xffffffff) >>> 0;
}

class Writer {
  constructor() { this.parts = []; }
  raw(b) { this.parts.push(b); return this; }
  u8(v) { const b = Buffer.alloc(1); b.writeUInt8(v); return this.raw(b); }
  bool(v) { return this.u8(v ? 1 : 0); }
  u16(v) { const b = Buffer.alloc(2); b.writeUInt16BE(v); return this.raw(b); }
  u32(v) { const b = Buffer.alloc(4); b.writeUInt32BE(v >>> 0); return this.raw(b); }
  u64(v) { const b = Buffer.alloc(8); b.writeBigUInt64BE(BigInt(v)); return this.raw(b); }
  bytes(b) { this.u32(b.length); return this.raw(Buffer.isBuffer(b) ? b : Buffer.from(b)); }
  string(s) { return this.bytes(Buffer.from(String(s), 'utf8')); }
  optU64(v) { if (v === null || v === undefined) return this.bool(false); this.bool(true); return this.u64(v); }
  value(v) { return this.bytes(encodeValue(v)); }
  values(vs) { this.u32(vs.length); for (const v of vs) this.value(v); return this; }
  build() { return Buffer.concat(this.parts); }
}

class Reader {
  constructor(buf) { this.buf = buf; this.pos = 0; }
  take(n) {
    if (this.pos + n > this.buf.length) throw new VaziError(1012, 'truncated message payload');
    const s = this.buf.subarray(this.pos, this.pos + n);
    this.pos += n;
    return s;
  }
  u8() { return this.take(1)[0]; }
  bool() { const v = this.u8(); if (v > 1) throw new VaziError(1012, `invalid bool byte ${v}`); return v === 1; }
  u16() { return this.take(2).readUInt16BE(0); }
  u32() { return this.take(4).readUInt32BE(0); }
  u64() { return this.take(8).readBigUInt64BE(0); }
  bytes() { const len = this.u32(); return this.take(len); }
  string() { return this.bytes().toString('utf8'); }
  optU64() { return this.bool() ? Number(this.u64()) : null; }
  value() { return decodeValue(this.bytes()); }
  values() { const n = this.u32(); const out = []; for (let i = 0; i < n; i++) out.push(this.value()); return out; }
  finish() { if (this.pos !== this.buf.length) throw new VaziError(1012, 'trailing bytes in message payload'); }
}

// ---------------------------------------------------------------------------
// Typed values (Phase-0 encoding: version byte + tag + little-endian body)
// ---------------------------------------------------------------------------
function i128ToBuffer(v) {
  let x = BigInt(v);
  const b = Buffer.alloc(16);
  for (let i = 0; i < 16; i++) { b[i] = Number(x & 0xffn); x >>= 8n; }
  return b;
}
function bufferToI128(b) {
  let x = 0n;
  for (let i = 15; i >= 0; i--) x = (x << 8n) | BigInt(b[i]);
  if (x >= (1n << 127n)) x -= (1n << 128n);
  return x;
}
function decimalToScaled(value) {
  const m = /^([+-]?)(\d*)(?:\.(\d*))?$/.exec(String(value).trim());
  if (!m || (m[2] === '' && !m[3])) throw new VaziError(1001, `invalid decimal: ${value}`);
  const frac = m[3] || '';
  let scaled = BigInt((m[2] || '0') + frac);
  if (m[1] === '-') scaled = -scaled;
  return { scaled, scale: frac.length };
}
function scaledToDecimal(scaled, scale) {
  const neg = scaled < 0n;
  let digits = (neg ? -scaled : scaled).toString().padStart(scale + 1, '0');
  if (scale === 0) return (neg ? '-' : '') + digits;
  return `${neg ? '-' : ''}${digits.slice(0, -scale)}.${digits.slice(-scale)}`;
}
// days-from-civil (Howard Hinnant), same as vazi-types.
function dateToDays(y, m, d) {
  const yy = m <= 2 ? y - 1 : y;
  const era = Math.floor((yy >= 0 ? yy : yy - 399) / 400);
  const yoe = yy - era * 400;
  const mp = (m + 9) % 12;
  const doy = Math.floor((153 * mp + 2) / 5) + d - 1;
  const doe = yoe * 365 + Math.floor(yoe / 4) - Math.floor(yoe / 100) + doy;
  return era * 146097 + doe - 719468;
}
function daysToDate(days) {
  const z = days + 719468;
  const era = Math.floor((z >= 0 ? z : z - 146096) / 146097);
  const doe = z - era * 146097;
  const yoe = Math.floor((doe - Math.floor(doe / 1460) + Math.floor(doe / 36524) - Math.floor(doe / 146096)) / 365);
  const y = yoe + era * 400;
  const doy = doe - (365 * yoe + Math.floor(yoe / 4) - Math.floor(yoe / 100));
  const mp = Math.floor((5 * doy + 2) / 153);
  const d = doy - Math.floor((153 * mp + 2) / 5) + 1;
  const m = mp < 10 ? mp + 3 : mp - 9;
  const year = m <= 2 ? y + 1 : y;
  const pad = (n, w) => String(n).padStart(w, '0');
  return `${pad(year, 4)}-${pad(m, 2)}-${pad(d, 2)}`;
}

// Value helpers (tagged objects). Plain JS mapping: null, boolean,
// number (integer -> Int64, else Float64), BigInt -> Int64,
// string -> Text, Uint8Array/Buffer -> Binary, Date -> Timestamp.
const money = (minor, currency) => ({ type: 'money', minor: BigInt(minor), currency, amount: scaledToDecimal(BigInt(minor), 2) });
const decimal = (value) => { const { scaled, scale } = decimalToScaled(value); return { type: 'decimal', value: scaledToDecimal(scaled, scale), scaled, scale }; };
const uuid = (value) => ({ type: 'uuid', value: String(value).toLowerCase() });
const date = (value) => ({ type: 'date', value });
const time = (value) => ({ type: 'time', value });
const timestamp = (micros) => ({ type: 'timestamp', micros: BigInt(micros) });
const percentage = (percentX100) => ({ type: 'percentage', percentX100: BigInt(percentX100), value: Number(percentX100) / 100 });
const geo = (lat, lon) => ({ type: 'geo', lat, lon });
const email = (value) => ({ type: 'email', value });
const phone = (value) => ({ type: 'phone', value });
const json = (value) => ({ type: 'json', value: typeof value === 'string' ? value : JSON.stringify(value) });
const int16 = (value) => ({ type: 'int16', value });
const int32 = (value) => ({ type: 'int32', value });
const uint64 = (value) => ({ type: 'uint64', value: BigInt(value) });

function encodeValue(v) {
  const parts = [Buffer.from([1])]; // encoding version
  const tag = (t) => parts.push(Buffer.from([t]));
  const lenBytes = (b) => { const h = Buffer.alloc(4); h.writeUInt32LE(b.length); parts.push(h, b); };
  const le = (size, write) => { const b = Buffer.alloc(size); write(b); parts.push(b); };
  if (v === null || v === undefined) { tag(0); }
  else if (typeof v === 'boolean') { tag(1); parts.push(Buffer.from([v ? 1 : 0])); }
  else if (typeof v === 'bigint') { tag(4); le(8, (b) => b.writeBigInt64LE(v)); }
  else if (typeof v === 'number') {
    if (Number.isInteger(v)) { tag(4); le(8, (b) => b.writeBigInt64LE(BigInt(v))); }
    else { tag(6); le(8, (b) => b.writeDoubleLE(v)); }
  }
  else if (typeof v === 'string') { tag(8); lenBytes(Buffer.from(v, 'utf8')); }
  else if (v instanceof Uint8Array) { tag(9); lenBytes(Buffer.from(v)); }
  else if (v instanceof Date) { tag(14); le(8, (b) => b.writeBigInt64LE(BigInt(v.getTime()) * 1000n)); }
  else if (typeof v === 'object' && v.type) {
    switch (v.type) {
      case 'int16': tag(2); le(2, (b) => b.writeInt16LE(v.value)); break;
      case 'int32': tag(3); le(4, (b) => b.writeInt32LE(v.value)); break;
      case 'int64': tag(4); le(8, (b) => b.writeBigInt64LE(BigInt(v.value))); break;
      case 'uint64': tag(5); le(8, (b) => b.writeBigUInt64LE(BigInt(v.value))); break;
      case 'float64': tag(6); le(8, (b) => b.writeDoubleLE(v.value)); break;
      case 'decimal': { const d = v.scaled !== undefined ? v : decimal(v.value); tag(7); parts.push(i128ToBuffer(d.scaled), Buffer.from([d.scale])); break; }
      case 'text': tag(8); lenBytes(Buffer.from(v.value, 'utf8')); break;
      case 'binary': tag(9); lenBytes(Buffer.from(v.value)); break;
      case 'uuid': {
        const hex = String(v.value).replace(/-/g, '');
        if (!/^[0-9a-fA-F]{32}$/.test(hex)) throw new VaziError(1001, `invalid uuid: ${v.value}`);
        tag(10); parts.push(Buffer.from(hex, 'hex')); break;
      }
      case 'json': tag(11); lenBytes(Buffer.from(typeof v.value === 'string' ? v.value : JSON.stringify(v.value), 'utf8')); break;
      case 'date': {
        const m = /^(\d{4})-(\d{2})-(\d{2})$/.exec(v.value);
        if (!m) throw new VaziError(1001, `invalid date: ${v.value}`);
        tag(12); le(4, (b) => b.writeInt32LE(dateToDays(+m[1], +m[2], +m[3]))); break;
      }
      case 'time': {
        const micros = v.micros !== undefined ? BigInt(v.micros) : (() => {
          const m = /^(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,6}))?$/.exec(v.value);
          if (!m) throw new VaziError(1001, `invalid time: ${v.value}`);
          return BigInt(((+m[1] * 60 + +m[2]) * 60 + +m[3]) * 1e6 + Number((m[4] || '').padEnd(6, '0')));
        })();
        tag(13); le(8, (b) => b.writeBigInt64LE(micros)); break;
      }
      case 'timestamp': tag(14); le(8, (b) => b.writeBigInt64LE(BigInt(v.micros))); break;
      case 'money': {
        if (!/^[A-Z]{3}$/.test(v.currency)) throw new VaziError(1001, `invalid currency: ${v.currency}`);
        tag(15); parts.push(i128ToBuffer(v.minor), Buffer.from(v.currency, 'ascii')); break;
      }
      case 'percentage': tag(16); le(8, (b) => b.writeBigInt64LE(BigInt(v.percentX100))); break;
      case 'email': tag(17); lenBytes(Buffer.from(v.value, 'utf8')); break;
      case 'phone': tag(18); lenBytes(Buffer.from(v.value, 'utf8')); break;
      case 'geo': tag(19); le(8, (b) => b.writeDoubleLE(v.lat)); le(8, (b) => b.writeDoubleLE(v.lon)); break;
      default: throw new VaziError(1001, `unknown value type: ${v.type}`);
    }
  } else {
    throw new VaziError(1001, `cannot encode value: ${String(v)}`);
  }
  return Buffer.concat(parts);
}

function decodeValue(buf) {
  let pos = 0;
  const take = (n) => { const s = buf.subarray(pos, pos + n); if (s.length < n) throw new VaziError(1003, 'truncated value encoding'); pos += n; return s; };
  const version = take(1)[0];
  if (version !== 1) throw new VaziError(1004, `unsupported value encoding version ${version}`);
  const tagByte = take(1)[0];
  const text = () => { const len = take(4).readUInt32LE(0); return take(len).toString('utf8'); };
  switch (tagByte) {
    case 0: return null;
    case 1: return take(1)[0] !== 0;
    case 2: return take(2).readInt16LE(0);
    case 3: return take(4).readInt32LE(0);
    case 4: return take(8).readBigInt64LE(0);
    case 5: return uint64(take(8).readBigUInt64LE(0));
    case 6: return take(8).readDoubleLE(0);
    case 7: { const scaled = bufferToI128(take(16)); const scale = take(1)[0]; return { type: 'decimal', value: scaledToDecimal(scaled, scale), scaled, scale }; }
    case 8: return text();
    case 9: { const len = take(4).readUInt32LE(0); return Buffer.from(take(len)); }
    case 10: {
      const h = take(16).toString('hex');
      return uuid(`${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`);
    }
    case 11: return json(text());
    case 12: return date(daysToDate(take(4).readInt32LE(0)));
    case 13: {
      const micros = take(8).readBigInt64LE(0);
      const secs = Number(micros / 1000000n);
      const pad = (n) => String(n).padStart(2, '0');
      return { type: 'time', value: `${pad(Math.floor(secs / 3600))}:${pad(Math.floor(secs / 60) % 60)}:${pad(secs % 60)}`, micros };
    }
    case 14: {
      const micros = take(8).readBigInt64LE(0);
      return { type: 'timestamp', micros, iso: new Date(Number(micros / 1000n)).toISOString() };
    }
    case 15: { const minor = bufferToI128(take(16)); const currency = take(3).toString('ascii'); return money(minor, currency); }
    case 16: return percentage(take(8).readBigInt64LE(0));
    case 17: return email(text());
    case 18: return phone(text());
    case 19: { const lat = take(8).readDoubleLE(0); const lon = take(8).readDoubleLE(0); return geo(lat, lon); }
    default: throw new VaziError(1003, `unknown value tag ${tagByte}`);
  }
}

function encodeFrame(type, payload) {
  const header = Buffer.alloc(12);
  MAGIC.copy(header, 0);
  header[4] = PROTOCOL_VERSION;
  header[5] = type;
  header[6] = 0;
  header[7] = 0;
  header.writeUInt32BE(payload.length, 8);
  const body = Buffer.concat([header, payload]);
  const crc = Buffer.alloc(4);
  crc.writeUInt32BE(crc32(body), 0);
  return Buffer.concat([body, crc]);
}

class VaziClient {
  constructor(socket, options) {
    this.socket = socket;
    this.options = options;
    this.maxFrame = options.maxFrame || DEFAULT_MAX_FRAME;
    this.buffer = Buffer.alloc(0);
    this.waiters = [];
    this.frameQueue = []; // parsed frames awaiting a waiter (batch arrivals)
    this.queue = Promise.resolve();
    this.closed = false;
    this.database = null;
    this.serverName = null;
    this.serverVersion = null;
    this.negotiatedVersion = null;
    this.username = null;
    this.role = null;
    this.pinnedRevision = null;
    this.leaseId = null;
    this.inTransaction = false;
    socket.on('data', (chunk) => this._onData(chunk));
    socket.on('error', (err) => this._failAll(err));
    socket.on('close', () => this._failAll(new VaziError(1012, 'connection closed by server')));
  }

  static async connect(options = {}) {
    const host = options.host || '127.0.0.1';
    const port = options.port || 7654;
    // Phase B TLS: options.tlsCaPath (CA bundle PEM) enables TLS with
    // verification; for the server's self-signed dev cert pass its
    // cert.pem. No insecure/skip-verify option exists.
    const socket = await new Promise((resolve, reject) => {
      const s = options.tlsCaPath
        ? tls.connect({
            host,
            port,
            ca: fs.readFileSync(options.tlsCaPath),
            servername: options.tlsServerName || host,
          })
        : net.connect(port, host);
      s.once(options.tlsCaPath ? 'secureConnect' : 'connect', () => resolve(s));
      s.once('error', reject);
    });
    socket.setNoDelay(true);
    const client = new VaziClient(socket, options);
    try {
      const hello = new Writer()
        .u16(1).u16(1)
        .string(options.database || '')
        .optU64(options.schemaRevision ?? null)
        .string(options.clientName || 'vazi-typescript')
        .string(options.clientVersion || '3.0.0')
        .bool(!!options.allowRetired)
        .build();
      const helloOkFrame = await client._request(MSG.HELLO, hello, [MSG.HELLO_OK]);
      const r = new Reader(helloOkFrame.payload);
      client.negotiatedVersion = r.u16();
      client.serverName = r.string();
      client.serverVersion = r.string();
      client.database = r.string();
      client.activeRevision = r.optU64();
      const authRequired = r.bool();
      client.maxFrame = Math.min(client.maxFrame, r.u32());
      const pinned = r.optU64();
      const lease = r.optU64();
      const roleCode = r.u8();
      r.finish();
      if (authRequired) {
        if (!options.username) throw new VaziError(1010, 'server requires AUTH but no username was given');
        const auth = new Writer().string(options.username).string(options.password || '').build();
        const authFrame = await client._request(MSG.AUTH, auth, [MSG.AUTH_OK]);
        const ar = new Reader(authFrame.payload);
        client.username = ar.string();
        client.role = ROLE_NAMES[ar.u8()] || null;
        client.pinnedRevision = ar.optU64();
        client.leaseId = ar.optU64();
        ar.finish();
      } else {
        client.username = 'anonymous';
        client.role = ROLE_NAMES[roleCode] || null;
        client.pinnedRevision = pinned;
        client.leaseId = lease;
      }
      return client;
    } catch (err) {
      socket.destroy();
      throw err;
    }
  }

  _onData(chunk) {
    this.buffer = Buffer.concat([this.buffer, chunk]);
    while (this.buffer.length >= 12) {
      if (!this.buffer.subarray(0, 4).equals(MAGIC)) return this._failAll(new VaziError(1012, 'bad frame magic (not VZP/1)'));
      if (this.buffer[4] !== PROTOCOL_VERSION) return this._failAll(new VaziError(1004, `unsupported VZP frame version ${this.buffer[4]}`));
      const len = this.buffer.readUInt32BE(8);
      if (len > this.maxFrame) return this._failAll(new VaziError(1012, `frame payload ${len} exceeds max_frame ${this.maxFrame}`));
      if (this.buffer.length < 12 + len + 4) return;
      const frameBytes = this.buffer.subarray(0, 12 + len + 4);
      const expectedCrc = frameBytes.readUInt32BE(12 + len);
      if (crc32(frameBytes.subarray(0, 12 + len)) !== expectedCrc) {
        return this._failAll(new VaziError(1012, 'frame CRC32 mismatch'));
      }
      const frame = { type: frameBytes[5], payload: Buffer.from(frameBytes.subarray(12, 12 + len)) };
      this.buffer = this.buffer.subarray(12 + len + 4);
      const waiter = this.waiters.shift();
      if (waiter) waiter.resolve(frame);
      else this.frameQueue.push(frame); // e.g. RESULT_BEGIN+RESULT_END in one chunk
    }
  }

  _failAll(err) {
    const waiters = this.waiters.splice(0);
    for (const w of waiters) w.reject(err);
  }

  _nextFrame() {
    if (this.frameQueue.length > 0) return Promise.resolve(this.frameQueue.shift());
    return new Promise((resolve, reject) => this.waiters.push({ resolve, reject }));
  }

  async _expect(types) {
    const frame = await this._nextFrame();
    if (frame.type === MSG.ERROR) {
      const r = new Reader(frame.payload);
      const code = r.u32();
      const message = r.string();
      r.bool();
      throw new VaziError(code, message);
    }
    if (!types.includes(frame.type)) {
      throw new VaziError(1012, `unexpected message type ${frame.type} (expected ${types})`);
    }
    return frame;
  }

  _send(type, payload) {
    if (this.closed) throw new VaziError(1012, 'client is closed');
    this.socket.write(encodeFrame(type, payload));
  }

  /** Serialize requests: VZP/1 has one in-flight request per connection. */
  _serialized(fn) {
    const run = this.queue.then(fn, fn);
    this.queue = run.catch(() => {});
    return run;
  }

  async _request(type, payload, expected) {
    this._send(type, payload);
    return this._expect(expected);
  }

  async _readResult() {
    const begin = await this._expect([MSG.RESULT_BEGIN]);
    const r = new Reader(begin.payload);
    const columnCount = r.u32();
    const columns = [];
    for (let i = 0; i < columnCount; i++) columns.push(r.string());
    r.finish();
    const rows = [];
    for (;;) {
      const frame = await this._expect([MSG.ROW_BATCH, MSG.RESULT_END]);
      const fr = new Reader(frame.payload);
      if (frame.type === MSG.ROW_BATCH) {
        const count = fr.u32();
        for (let i = 0; i < count; i++) rows.push(fr.values());
        fr.finish();
      } else {
        const rowsAffected = Number(fr.u64());
        const message = fr.string();
        const totalRows = Number(fr.u64());
        const pinnedRevision = fr.optU64();
        fr.finish();
        if (totalRows !== rows.length) {
          throw new VaziError(1012, `result row count mismatch: streamed ${rows.length}, RESULT_END says ${totalRows}`);
        }
        if (pinnedRevision !== null) this.pinnedRevision = pinnedRevision;
        return { columns, rows, rowsAffected, message, pinnedRevision };
      }
    }
  }

  /** Client-side timeout/abort wrapper. The server has no statement
   * cancellation API, so on timeout the connection is discarded (its
   * protocol state is unknowable) and the statement may still execute
   * server-side. Queued requests behind it fail with it. Reconnect to
   * continue. options: {timeoutMs, signal}. */
  _withClientTimeout(promise, options = {}) {
    const { timeoutMs = null, signal = null } = options || {};
    if (!timeoutMs && !signal) return promise;
    const { VaziTimeoutError } = require('./rest');
    return new Promise((resolve, reject) => {
      let settled = false;
      const fail = (message) => {
        if (settled) return;
        settled = true;
        this.closed = true;
        this.socket.destroy();
        this._failAll(new VaziTimeoutError(message));
        reject(new VaziTimeoutError(message));
      };
      const timer = timeoutMs
        ? setTimeout(() => fail(
          `client-side timeout after ${timeoutMs}ms; connection discarded, `
          + 'the server has no statement cancellation so the statement may still execute'),
        timeoutMs)
        : null;
      if (signal) {
        if (signal.aborted) {
          fail('client-side abort; connection discarded, '
            + 'the server has no statement cancellation so the statement may still execute');
          return;
        }
        signal.addEventListener('abort', () => fail(
          'client-side abort; connection discarded, '
          + 'the server has no statement cancellation so the statement may still execute'),
        { once: true });
      }
      promise.then(
        (value) => { if (!settled) { settled = true; if (timer) clearTimeout(timer); resolve(value); } },
        (err) => { if (!settled) { settled = true; if (timer) clearTimeout(timer); reject(err); } },
      );
    });
  }

  /** Run SQL with typed parameters (`?` / `$1`).
   * options: {timeoutMs, signal} — client-side only, see above. */
  query(sql, params = [], options = {}) {
    return this._withClientTimeout(this._serialized(async () => {
      this._send(MSG.QUERY, new Writer().string(sql).values(params).build());
      return this._readResult();
    }), options);
  }

  prepare(sql) {
    return this._serialized(async () => {
      const frame = await this._request(MSG.PREPARE, new Writer().string(sql).build(), [MSG.PREPARED]);
      const r = new Reader(frame.payload);
      const id = r.u64();
      const paramCount = r.u32();
      r.finish();
      const client = this;
      return {
        id, paramCount, sql,
        execute(params = [], options = {}) {
          return client._withClientTimeout(client._serialized(async () => {
            client._send(MSG.EXECUTE, new Writer().u64(id).values(params).build());
            return client._readResult();
          }), options);
        },
        close() {
          return client._serialized(async () => {
            await client._request(MSG.CLOSE_PREPARED, new Writer().u64(id).build(), [MSG.OK]);
            client._readOkState();
          });
        },
      };
    });
  }

  _readOkState() { /* state updated in _ok() */ }

  async _ok(type, payload) {
    const frame = await this._request(type, payload, [MSG.OK]);
    const r = new Reader(frame.payload);
    const message = r.string();
    const rowsAffected = Number(r.u64());
    const pinnedRevision = r.optU64();
    const inTransaction = r.bool();
    r.finish();
    if (pinnedRevision !== null) this.pinnedRevision = pinnedRevision;
    this.inTransaction = inTransaction;
    return { message, rowsAffected };
  }

  begin(isolation = 'default') {
    const codes = { default: 0, readCommitted: 1, repeatableRead: 2, serializable: 3 };
    if (!(isolation in codes)) return Promise.reject(new VaziError(1001, `unknown isolation: ${isolation}`));
    return this._serialized(() => this._ok(MSG.BEGIN, Buffer.from([codes[isolation]])));
  }
  commit() { return this._serialized(() => this._ok(MSG.COMMIT, Buffer.alloc(0))); }
  rollback() { return this._serialized(() => this._ok(MSG.ROLLBACK, Buffer.alloc(0))); }

  /** Run fn(client) in a transaction: commit on success, rollback on throw. */
  async transaction(fn, isolation = 'default') {
    await this.begin(isolation);
    try {
      const result = await fn(this);
      await this.commit();
      return result;
    } catch (err) {
      try { await this.rollback(); } catch { /* keep original error */ }
      throw err;
    }
  }

  ping() {
    return this._serialized(async () => {
      const nonce = BigInt(Date.now()) * 1000000n;
      const frame = await this._request(MSG.PING, new Writer().u64(nonce).build(), [MSG.PONG]);
      const r = new Reader(frame.payload);
      const echoed = r.u64();
      const pinnedRevision = r.optU64();
      const leaseId = r.optU64();
      r.finish();
      if (echoed !== nonce) throw new VaziError(1012, 'PONG nonce mismatch');
      if (pinnedRevision !== null) this.pinnedRevision = pinnedRevision;
      if (leaseId !== null) this.leaseId = leaseId;
    });
  }

  async close() {
    if (this.closed) return;
    this.closed = true;
    try {
      const bye = this._nextFrame();
      this.socket.write(encodeFrame(MSG.BYE, Buffer.alloc(0)));
      await Promise.race([bye, new Promise((res) => setTimeout(res, 1000))]);
    } catch { /* socket already gone */ }
    this.socket.destroy();
  }
}

/**
 * Zip a QueryResult's columns+rows into plain objects — the shape most
 * app code (and JSON.stringify) actually wants. Rows come back as arrays
 * and Int64 values as bigint, which JSON.stringify refuses; here a
 * bigint becomes a Number when it fits the safe-integer range and a
 * string otherwise. Tagged semantic values (money/decimal/uuid/…) pass
 * through, with their bigint fields converted the same way.
 * (Added in Phase E from the demo-game developer-friction report.)
 */
function rowsAsObjects(result) {
  const convert = (value) => {
    if (typeof value === 'bigint') {
      return value >= BigInt(Number.MIN_SAFE_INTEGER)
        && value <= BigInt(Number.MAX_SAFE_INTEGER)
        ? Number(value)
        : value.toString();
    }
    if (value && typeof value === 'object' && !Array.isArray(value)
      && !(value instanceof Uint8Array) && !(value instanceof Date)) {
      const out = {};
      for (const [k, v] of Object.entries(value)) out[k] = convert(v);
      return out;
    }
    return value;
  };
  return (result.rows || []).map((row) => {
    const obj = {};
    (result.columns || []).forEach((column, i) => { obj[column] = convert(row[i]); });
    return obj;
  });
}

const {
  RestClient, VaziRestError, VaziTimeoutError, toJsonParam,
  nextRevisionFromSchemas, appUserGrantStatements,
  blobCrc32, rechunkBlobSource,
  DEFAULT_BLOB_CHUNK_SIZE, MIN_BLOB_CHUNK_SIZE, MAX_BLOB_CHUNK_SIZE,
} = require('./rest');
const { select, insertInto, update, deleteFrom } = require('./query-builder');
const { vaziMiddleware, vaziQueryHandler } = require('./middleware');
const { Pool, PooledClient } = require('./pool');

module.exports = {
  VaziClient, VaziError,
  RestClient, VaziRestError, VaziTimeoutError, toJsonParam,
  nextRevisionFromSchemas, appUserGrantStatements,
  blobCrc32, rechunkBlobSource,
  DEFAULT_BLOB_CHUNK_SIZE, MIN_BLOB_CHUNK_SIZE, MAX_BLOB_CHUNK_SIZE,
  select, insertInto, update, deleteFrom,
  vaziMiddleware, vaziQueryHandler,
  Pool, PooledClient,
  money, decimal, uuid, date, time, timestamp, percentage, geo,
  email, phone, json, int16, int32, uint64,
  rowsAsObjects,
  _internals: { crc32, encodeValue, decodeValue, encodeFrame },
};
