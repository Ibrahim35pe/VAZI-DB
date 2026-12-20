'use strict';
/**
 * Vazi DB Prisma driver adapter (runtime) — @vazi/prisma-adapter.
 *
 * Implements the Prisma SQL driver-adapter contract shape
 * (@prisma/driver-adapter-utils, Prisma 6/7 style):
 *
 *   class PrismaVazi extends SqlDriverAdapterFactory {
 *     provider, adapterName, async connect() -> SqlDriverAdapter
 *   }
 *   SqlDriverAdapter: queryRaw({sql,args,argTypes}) -> {columnNames,
 *     columnTypes, rows}, executeRaw(...) -> number,
 *     executeScript(script), startTransaction(isolationLevel?) ->
 *     Transaction {queryRaw, executeRaw, commit, rollback, options},
 *     getConnectionInfo(), dispose()
 *
 * Transport is the VAZI REST API via @vazi/database's RestClient
 * (POST /v1/query, /v1/transactions...). Prisma's Postgres dialect is
 * the target dialect (provider: 'postgres'): VAZI SQL accepts
 * Postgres-style $n placeholders and RETURNING, which is what Prisma
 * emits for that provider.
 *
 * HONEST STATUS (see ../PRISMA.md): Prisma is NOT installed in this
 * repo and @prisma/driver-adapter-utils is not in the local npm cache
 * (only prisma/@prisma/client 5.3.1 tarballs are), so this adapter is
 * tested here against a real vazi-server through the adapter's own
 * public interface, NOT through a real Prisma Client. If the real
 * @prisma/driver-adapter-utils package is present at runtime, its
 * DriverAdapterError / ColumnTypeEnum are used; otherwise local
 * mirrors with identical shapes/values are used. End-to-end Prisma
 * Client verification requires CI with Prisma installed.
 */
const { RestClient } = require('@vazi/database');

let PrismaUtils = null;
try {
  // Optional peer: use Prisma's own error class / enum when installed.
  PrismaUtils = require('@prisma/driver-adapter-utils');
} catch { /* not installed: local mirrors below */ }

const ColumnTypeEnum = (PrismaUtils && PrismaUtils.ColumnTypeEnum) || Object.freeze({
  Int32: 0, Int64: 1, Float: 2, Double: 3, Numeric: 4, Boolean: 5,
  Character: 6, Text: 7, Date: 8, Time: 9, DateTime: 10, Json: 11,
  Enum: 12, Bytes: 13, Set: 14, Uuid: 15,
  Int32Array: 64, Int64Array: 65, FloatArray: 66, DoubleArray: 67,
  NumericArray: 68, BooleanArray: 69, CharacterArray: 70, TextArray: 71,
  DateArray: 72, TimeArray: 73, DateTimeArray: 74, JsonArray: 75,
  EnumArray: 76, BytesArray: 77, UuidArray: 78, UnknownNumber: 128,
});

class LocalDriverAdapterError extends Error {
  constructor(cause) {
    super(cause && cause.originalMessage ? cause.originalMessage : 'VAZI driver adapter error');
    this.name = 'DriverAdapterError';
    this.cause = cause;
  }
}
const DriverAdapterError = (PrismaUtils && PrismaUtils.DriverAdapterError)
  || LocalDriverAdapterError;

/** VAZI error code -> Prisma MappedError kind (best-effort, documented
 * in ../PRISMA.md). originalCode/originalMessage are always preserved
 * so unmapped errors still surface usefully (Prisma P2039). */
function mapVaziError(err) {
  const code = err && typeof err.code === 'number' ? err.code : null;
  const message = (err && err.message) || String(err);
  const base = {
    originalCode: code !== null ? String(code) : undefined,
    originalMessage: message,
  };
  const tableMatch = /(?:table|relation)\s+"?([A-Za-z_][\w]*)"?/i.exec(message);
  const columnMatch = /column\s+"?([A-Za-z_][\w]*)"?/i.exec(message);
  switch (code) {
    case 4001: // DuplicateKey
      return { ...base, kind: 'UniqueConstraintViolation', constraint: { fields: columnMatch ? [columnMatch[1]] : undefined } };
    case 6004: // ConstraintViolation (FK / CHECK / NOT NULL family)
      if (/foreign key/i.test(message)) return { ...base, kind: 'ForeignKeyConstraintViolation', constraint: undefined };
      if (/not null|null/i.test(message)) return { ...base, kind: 'NullConstraintViolation', constraint: { fields: columnMatch ? [columnMatch[1]] : undefined } };
      return { ...base, kind: 'postgres', code: String(code), severity: 'ERROR', message, detail: undefined, column: columnMatch ? columnMatch[1] : undefined, hint: undefined };
    case 6002: // UndefinedTable
      return { ...base, kind: 'TableDoesNotExist', table: tableMatch ? tableMatch[1] : undefined };
    case 6003: // UndefinedColumn
      return { ...base, kind: 'ColumnDoesNotExist', column: columnMatch ? columnMatch[1] : undefined };
    case 1010: // AuthenticationFailed
      return { ...base, kind: 'AuthenticationFailed' };
    case 5003: // SerializationFailure
    case 5004: // LockConflict
      return { ...base, kind: 'TransactionWriteConflict' };
    case 5001: // TxnNotFound
    case 5002: // TxnAlreadyFinished
    case 1015: // REST transaction unknown/finished/expired
      return { ...base, kind: 'TransactionAlreadyClosed' };
    case 1001: // InvalidValue
    case 1002: // TypeMismatch
      return { ...base, kind: 'InvalidInputValue', message };
    default:
      if (err && (err.code === 'ECONNREFUSED' || err.code === 'ENOTFOUND' || err.code === 'ETIMEDOUT')) {
        return { ...base, originalCode: String(err.code), kind: 'DatabaseNotReachable', host: undefined, port: undefined };
      }
      // Provider-raw fallback (provider is 'postgres'), preserving detail.
      return {
        ...base, kind: 'postgres',
        code: code !== null ? String(code) : 'N/A',
        severity: 'ERROR', message,
        detail: undefined, column: columnMatch ? columnMatch[1] : undefined, hint: undefined,
      };
  }
}

function throwMapped(err) {
  if (err instanceof DriverAdapterError) throw err;
  throw new DriverAdapterError(mapVaziError(err));
}

/** Prisma arg (value + ArgType) -> VAZI REST JSON parameter.
 * $type wrappers pass through RestClient untouched. */
function mapArg(value, argType) {
  if (value === null || value === undefined) return null;
  const scalar = argType && argType.scalarType;
  if (argType && argType.arity === 'list' && Array.isArray(value)) {
    return { $type: 'array', value: value.map((v) => mapArg(v, { ...argType, arity: 'scalar' })) };
  }
  if (typeof value === 'bigint') {
    if (value > BigInt(Number.MAX_SAFE_INTEGER) || value < BigInt(Number.MIN_SAFE_INTEGER)) {
      // REST JSON numbers cannot carry >2^53 integers exactly and VAZI
      // has no int64 $type wrapper; fail loudly instead of truncating.
      throw new DriverAdapterError({
        kind: 'ValueOutOfRange',
        originalMessage: `bigint argument ${value} exceeds the exact JSON number range of the VAZI REST transport`,
      });
    }
    return Number(value);
  }
  if (value instanceof Date) {
    return { $type: 'timestamp', micros: value.getTime() * 1000 };
  }
  if (value instanceof Uint8Array) {
    return { $type: 'binary', value: Buffer.from(value).toString('base64') };
  }
  switch (scalar) {
    case 'decimal':
      return { $type: 'decimal', value: String(value) };
    case 'datetime':
      return { $type: 'timestamp', value: String(value) };
    case 'bytes':
      return Array.isArray(value)
        ? { $type: 'binary', value: Buffer.from(value).toString('base64') }
        : value;
    case 'json':
      return { $type: 'json', value: typeof value === 'string' ? value : JSON.stringify(value) };
    case 'bigint':
      return mapArg(BigInt(value), null);
    default:
      // Decimal.js-like objects and other class instances: stringify
      // only when they are not plain JSON values.
      if (typeof value === 'object' && !Array.isArray(value)
        && value.constructor && value.constructor.name !== 'Object') {
        return { $type: 'decimal', value: String(value) };
      }
      return value;
  }
}

function mapArgs(query) {
  const args = (query && query.args) || [];
  const argTypes = (query && query.argTypes) || [];
  return args.map((value, i) => mapArg(value, argTypes[i]));
}

/** VAZI catalog type string -> Prisma ColumnType. */
function columnTypeForVaziType(rawType) {
  const base = String(rawType || '').toUpperCase().replace(/\(.*\)$/, '').trim();
  switch (base) {
    case 'BIGINT': case 'INT64': case 'UINT64': return ColumnTypeEnum.Int64;
    case 'INTEGER': case 'INT': case 'INT32': case 'SMALLINT': case 'INT16':
      return ColumnTypeEnum.Int32;
    case 'FLOAT': case 'FLOAT32': case 'REAL': return ColumnTypeEnum.Float;
    case 'DOUBLE': case 'FLOAT64': case 'PERCENTAGE': return ColumnTypeEnum.Double;
    case 'DECIMAL': case 'NUMERIC': case 'MONEY': return ColumnTypeEnum.Numeric;
    case 'BOOLEAN': case 'BOOL': return ColumnTypeEnum.Boolean;
    case 'DATE': return ColumnTypeEnum.Date;
    case 'TIME': return ColumnTypeEnum.Time;
    case 'TIMESTAMP': case 'TIMESTAMPTZ': return ColumnTypeEnum.DateTime;
    case 'JSON': case 'GEO': case 'GEOPOINT': return ColumnTypeEnum.Json;
    case 'BINARY': case 'BLOB': case 'BYTEA': return ColumnTypeEnum.Bytes;
    case 'UUID': return ColumnTypeEnum.Uuid;
    case 'ENUM': return ColumnTypeEnum.Enum;
    case 'ARRAY': return ColumnTypeEnum.TextArray;
    default: return ColumnTypeEnum.Text;
  }
}

/** Infer a ColumnType from one REST result value (fallback when the
 * catalog has no such column, e.g. expression/alias columns). */
function inferColumnType(value) {
  if (typeof value === 'boolean') return ColumnTypeEnum.Boolean;
  if (typeof value === 'number') {
    return Number.isInteger(value) ? ColumnTypeEnum.Int64 : ColumnTypeEnum.Double;
  }
  if (value && typeof value === 'object' && typeof value.$type === 'string') {
    return columnTypeForVaziType(value.$type === 'money' ? 'MONEY' : value.$type);
  }
  return ColumnTypeEnum.Text;
}

/** REST result value -> value Prisma's engine expects for the type. */
function mapResultValue(value, columnType) {
  if (value === null || value === undefined) return null;
  if (value && typeof value === 'object' && typeof value.$type === 'string') {
    switch (value.$type) {
      case 'decimal': return String(value.value);
      case 'money': return String(value.value); // major units, as Decimal
      case 'percentage': return value.value;
      case 'uuid': case 'date': case 'time': case 'email': case 'phone':
      case 'enum': return String(value.value);
      case 'timestamp': case 'timestamptz': return String(value.value);
      case 'binary': return new Uint8Array(Buffer.from(String(value.value), 'base64'));
      case 'json': return value.value;
      case 'geo': return { lat: value.lat, lon: value.lon };
      case 'array': return (value.value || []).map((v) => mapResultValue(v, null));
      case 'float32': return value.value;
      default: return value.value !== undefined ? value.value : value;
    }
  }
  if (columnType === ColumnTypeEnum.Int64 && typeof value === 'number') {
    // Prisma Int64 results travel as strings to avoid JS truncation.
    return String(value);
  }
  return value;
}

class VaziQueryable {
  constructor(rest, catalog) {
    this.provider = 'postgres';
    this.adapterName = '@vazi/prisma-adapter';
    this._rest = rest;
    this._catalog = catalog; // {columnNameLower: ColumnType} | null
  }

  async _runQuery(query) {
    // Overridden by adapter (plain) and transaction (in-txn) variants.
    throw new Error('abstract');
  }

  async queryRaw(query) {
    try {
      const result = await this._runQuery(query);
      const columnNames = result.columns || [];
      const rawRows = result.rows || [];
      const columnTypes = columnNames.map((name, i) => {
        const fromCatalog = this._catalog
          ? this._catalog[String(name).toLowerCase()] : undefined;
        if (fromCatalog !== undefined) return fromCatalog;
        for (const row of rawRows) {
          if (row[i] !== null && row[i] !== undefined) return inferColumnType(row[i]);
        }
        return ColumnTypeEnum.Text;
      });
      const rows = rawRows.map((row) => row.map((v, i) => mapResultValue(v, columnTypes[i])));
      return { columnNames, columnTypes, rows };
    } catch (err) { throwMapped(err); }
  }

  async executeRaw(query) {
    try {
      const result = await this._runQuery(query);
      return typeof result.rows_affected === 'number' ? result.rows_affected : 0;
    } catch (err) { throwMapped(err); }
  }
}

class VaziTransaction extends VaziQueryable {
  constructor(rest, catalog, txn) {
    super(rest, catalog);
    this._txn = txn;
    this.options = { usePhantomQuery: false };
    this._closed = false;
  }

  async _runQuery(query) {
    if (this._closed) {
      throw new DriverAdapterError({ kind: 'TransactionAlreadyClosed', originalMessage: 'transaction already closed' });
    }
    return this._txn.query(query.sql, mapArgs(query));
  }

  async commit() {
    try { await this._txn.commit(); } catch (err) { throwMapped(err); }
    this._closed = true;
  }

  async rollback() {
    try { await this._txn.rollback(); } catch (err) { throwMapped(err); }
    this._closed = true;
  }
}

const ISOLATION_MAP = {
  'READ COMMITTED': 'read_committed',
  'REPEATABLE READ': 'repeatable_read',
  SERIALIZABLE: 'serializable',
  // VAZI has no READ UNCOMMITTED / SNAPSHOT; rejected loudly below.
};

class VaziDriverAdapter extends VaziQueryable {
  constructor(rest, catalog) {
    super(rest, catalog);
    this._disposed = false;
  }

  async _runQuery(query) {
    return this._rest.query(query.sql, mapArgs(query));
  }

  async executeScript(script) {
    // Prisma migrate scripts: VAZI schema evolution is revision/
    // manifest based, not Prisma migrations (see ../PRISMA.md). We
    // still execute statements sequentially so the contract is real;
    // Postgres-only DDL will fail with VAZI's SQL error, loudly.
    const statements = String(script).split(/;\s*(?:\n|$)/)
      .map((s) => s.trim()).filter(Boolean);
    try {
      for (const sql of statements) await this._rest.query(sql, []);
    } catch (err) { throwMapped(err); }
  }

  async startTransaction(isolationLevel) {
    let isolation;
    if (isolationLevel !== undefined && isolationLevel !== null) {
      isolation = ISOLATION_MAP[String(isolationLevel).toUpperCase()];
      if (!isolation) {
        throw new DriverAdapterError({
          kind: 'InvalidInputValue',
          originalMessage: `VAZI does not support isolation level ${isolationLevel}; supported: READ COMMITTED, REPEATABLE READ, SERIALIZABLE`,
        });
      }
    }
    try {
      const txn = await this._rest.beginTransaction(
        isolation ? { isolation } : {});
      return new VaziTransaction(this._rest, this._catalog, txn);
    } catch (err) { throwMapped(err); }
  }

  getConnectionInfo() {
    return { schemaName: 'public' };
  }

  async dispose() {
    // REST transport holds no socket pool to close.
    this._disposed = true;
  }
}

/** Parse vazi://user:pass@host:port/db or http(s)://... into
 * RestClient options. Port is the VAZI HTTP port (default 7655). */
function parseConnectionString(url) {
  const parsed = new URL(url);
  const options = {
    host: parsed.hostname || '127.0.0.1',
    port: parsed.port ? Number(parsed.port) : 7655,
  };
  if (parsed.username) options.username = decodeURIComponent(parsed.username);
  if (parsed.password) options.password = decodeURIComponent(parsed.password);
  const token = parsed.searchParams.get('token');
  if (token) options.token = token;
  return options;
}

/**
 * Prisma driver adapter factory.
 *   const { PrismaVazi } = require('@vazi/prisma-adapter');
 *   const adapter = new PrismaVazi({ host, port, username, password });
 *   // or: new PrismaVazi('vazi://admin:pw@127.0.0.1:7655')
 *   const prisma = new PrismaClient({ adapter });
 */
class PrismaVazi {
  constructor(config = {}) {
    this.provider = 'postgres';
    this.adapterName = '@vazi/prisma-adapter';
    this._config = typeof config === 'string'
      ? parseConnectionString(config) : config;
  }

  async connect() {
    const rest = this._config.restClient || new RestClient(this._config);
    // Catalog snapshot for columnTypes (best effort: inference is the
    // fallback, and a fresh connect() picks up schema changes).
    let catalog = null;
    try {
      const detail = await rest.database(this._config.database || null);
      catalog = {};
      for (const table of detail.tables || []) {
        for (const column of table.columns || []) {
          catalog[String(column.name).toLowerCase()] =
            columnTypeForVaziType(column.type);
        }
      }
    } catch { catalog = null; }
    return new VaziDriverAdapter(rest, catalog);
  }
}

module.exports = {
  PrismaVazi,
  VaziDriverAdapter,
  VaziTransaction,
  ColumnTypeEnum,
  DriverAdapterError,
  // Exported for tests / advanced use:
  mapArg, mapArgs, mapVaziError, mapResultValue,
  columnTypeForVaziType, parseConnectionString,
  usingRealPrismaUtils: Boolean(PrismaUtils),
};
