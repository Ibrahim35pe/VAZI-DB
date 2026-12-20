'use strict';
/**
 * Vazi DB GraphQL API layer — zero dependencies (Node >= 18 stdlib).
 *
 * The GraphQL schema is GENERATED from the live VAZI catalog
 * (GET /v1/databases/{db}): one object type per table, list + by-PK
 * queries, create/update/delete mutations. Execution runs
 * parameterized SQL through the REST client, so VAZI roles/grants,
 * schema-revision pinning and error codes apply exactly as they do
 * for REST. If the incoming HTTP request carries an Authorization
 * header it is forwarded to VAZI (per-caller least privilege);
 * otherwise the configured RestClient's credentials are used.
 *
 * Implemented GraphQL surface (tested in test/graphql.test.js):
 * queries/mutations, aliases, variables + defaults, named/inline
 * fragments, @include/@skip, where-filters (eq/ne/gt/gte/lt/lte/in),
 * limit/offset/orderBy, input objects, enums, custom scalars
 * (BigInt, Decimal, Money, DateTime, Date, Time, JSON, GeoPoint),
 * basic introspection (__schema/__type/__typename) and SDL printing.
 *
 * Honest limits: no subscriptions, no federation, no persisted
 * queries, no DataLoader-style batching (there are no relation
 * fields — VAZI foreign keys are not exposed as GraphQL edges),
 * BigInt inputs/outputs beyond JS safe integers travel as strings
 * but REST parameters are JSON numbers, so >2^53 writes lose
 * precision through this layer. Money input accepts
 * {minor, currency} exactly, or {value: "12.50", currency} assuming
 * a 2-digit minor-unit exponent.
 */
const http = require('node:http');
const { RestClient } = require('@vazi/database');

const NAME_RE = /^[_A-Za-z][_0-9A-Za-z]*$/;

// ---------------------------------------------------------------------------
// Type references
// ---------------------------------------------------------------------------
const named = (name) => ({ kind: 'NAMED', name });
const nonNull = (ofType) => ({ kind: 'NON_NULL', ofType });
const listOf = (ofType) => ({ kind: 'LIST', ofType });
function printTypeRef(ref) {
  if (ref.kind === 'NON_NULL') return `${printTypeRef(ref.ofType)}!`;
  if (ref.kind === 'LIST') return `[${printTypeRef(ref.ofType)}]`;
  return ref.name;
}
function unwrapNamed(ref) {
  let cur = ref;
  while (cur.kind !== 'NAMED') cur = cur.ofType;
  return cur.name;
}
function isNonNull(ref) { return ref.kind === 'NON_NULL'; }

// ---------------------------------------------------------------------------
// VAZI column type -> GraphQL scalar
// ---------------------------------------------------------------------------
function scalarForColumn(column) {
  const type = String(column.type || 'TEXT').toUpperCase();
  const base = type.replace(/\(.*\)$/, '').trim();
  switch (base) {
    case 'BIGINT': case 'INT64': case 'UINT64': return 'BigInt';
    case 'INTEGER': case 'INT': case 'INT32': case 'SMALLINT': case 'INT16': return 'Int';
    case 'FLOAT': case 'DOUBLE': case 'REAL': case 'FLOAT64': return 'Float';
    case 'BOOLEAN': case 'BOOL': return 'Boolean';
    case 'UUID': return 'ID';
    case 'DECIMAL': case 'NUMERIC': return 'Decimal';
    case 'MONEY': return 'Money';
    case 'TIMESTAMP': return 'DateTime';
    case 'DATE': return 'Date';
    case 'TIME': return 'Time';
    case 'JSON': return 'JSON';
    case 'GEO': case 'GEOPOINT': return 'GeoPoint';
    case 'PERCENTAGE': return 'Float';
    case 'BINARY': case 'BLOB': case 'BYTEA': return 'String';
    default: return 'String'; // TEXT/VARCHAR/EMAIL/PHONE/unknown
  }
}

function pascalCase(name) {
  return name.split(/[^A-Za-z0-9]+/).filter(Boolean)
    .map((part) => part.charAt(0).toUpperCase() + part.slice(1)).join('');
}
function singular(tableName) {
  if (/ies$/.test(tableName)) return `${tableName.slice(0, -3)}y`;
  if (/(s|x|z|ch|sh)es$/.test(tableName)) return tableName.slice(0, -2);
  if (/s$/.test(tableName) && !/ss$/.test(tableName)) return tableName.slice(0, -1);
  return tableName;
}
function fieldNameFor(columnName) {
  if (NAME_RE.test(columnName)) return columnName;
  const cleaned = columnName.replace(/[^A-Za-z0-9_]/g, '_');
  return /^[0-9]/.test(cleaned) ? `_${cleaned}` : cleaned;
}

// ---------------------------------------------------------------------------
// Schema generation from a GET /v1/databases/{db} response
// ---------------------------------------------------------------------------
function buildGraphQLSchema(databaseDetail) {
  const warnings = [];
  const types = new Map();
  const addType = (type) => { types.set(type.name, type); return type; };
  for (const scalar of ['String', 'Int', 'Float', 'Boolean', 'ID',
    'BigInt', 'Decimal', 'Money', 'DateTime', 'Date', 'Time', 'JSON', 'GeoPoint']) {
    addType({ kind: 'SCALAR', name: scalar });
  }
  addType({
    kind: 'ENUM', name: 'OrderDirection',
    enumValues: ['ASC', 'DESC'],
    description: 'Sort direction for orderBy.',
  });

  const queryFields = new Map();
  const mutationFields = new Map();
  const tables = new Map(); // graphql type name -> table metadata

  for (const table of databaseDetail.tables || []) {
    if (!NAME_RE.test(table.name)) {
      warnings.push(`table ${JSON.stringify(table.name)} skipped: not a valid GraphQL name`);
      continue;
    }
    let typeName = pascalCase(singular(table.name)) || 'Table';
    if (types.has(typeName)) typeName = `${typeName}Table`;
    const columns = (table.columns || []).map((column) => ({
      ...column,
      field: fieldNameFor(column.name),
      scalar: scalarForColumn(column),
    }));
    const pkColumns = columns.filter((c) => c.primary_key);
    const meta = { table: table.name, typeName, columns, pkColumns };
    tables.set(typeName, meta);

    const fields = new Map();
    for (const column of columns) {
      const ref = named(column.scalar);
      fields.set(column.field, {
        name: column.field,
        type: column.nullable ? ref : nonNull(ref),
        args: new Map(),
        column: column.name,
        description: `VAZI ${column.type}${column.primary_key ? ' PRIMARY KEY' : ''}`,
      });
    }
    addType({
      kind: 'OBJECT', name: typeName, fields,
      description: `VAZI table ${table.name}`,
      tableMeta: meta,
    });

    // Where input: eq/ne/gt/gte/lt/lte/in per column.
    const whereName = `${typeName}WhereInput`;
    const whereFields = new Map();
    for (const column of columns) {
      for (const suffix of ['', '_ne', '_gt', '_gte', '_lt', '_lte']) {
        whereFields.set(`${column.field}${suffix}`, {
          name: `${column.field}${suffix}`, type: named(column.scalar),
          column: column.name, op: suffix || '_eq',
        });
      }
      whereFields.set(`${column.field}_in`, {
        name: `${column.field}_in`, type: listOf(nonNull(named(column.scalar))),
        column: column.name, op: '_in',
      });
    }
    addType({ kind: 'INPUT_OBJECT', name: whereName, inputFields: whereFields });

    const createName = `Create${typeName}Input`;
    const updateName = `Update${typeName}Input`;
    const createFields = new Map();
    const updateFields = new Map();
    for (const column of columns) {
      // The catalog does not expose column defaults, so PK columns are
      // optional on create (a DEFAULT gen_random_uuid() may fill them;
      // if none exists the server error surfaces as a field error).
      const required = !column.nullable && !column.primary_key;
      createFields.set(column.field, {
        name: column.field,
        type: required ? nonNull(named(column.scalar)) : named(column.scalar),
        column: column.name,
      });
      if (!column.primary_key) {
        updateFields.set(column.field, {
          name: column.field, type: named(column.scalar), column: column.name,
        });
      }
    }
    addType({ kind: 'INPUT_OBJECT', name: createName, inputFields: createFields });
    addType({ kind: 'INPUT_OBJECT', name: updateName, inputFields: updateFields });

    // Query: list
    queryFields.set(table.name, {
      name: table.name,
      type: nonNull(listOf(nonNull(named(typeName)))),
      args: new Map([
        ['where', { name: 'where', type: named(whereName) }],
        ['limit', { name: 'limit', type: named('Int'), defaultValue: 50 }],
        ['offset', { name: 'offset', type: named('Int'), defaultValue: 0 }],
        ['orderBy', { name: 'orderBy', type: named('String') }],
        ['orderDirection', { name: 'orderDirection', type: named('OrderDirection'), defaultValue: 'ASC' }],
      ]),
      resolve: (parent, args, ctx, selection) => resolveList(meta, args, ctx, selection),
      description: `Rows of VAZI table ${table.name} (limit capped at 1000).`,
    });

    // Query: by primary key (single-column PK only)
    if (pkColumns.length === 1) {
      const pk = pkColumns[0];
      const singularName = singular(table.name);
      if (!queryFields.has(singularName)) {
        queryFields.set(singularName, {
          name: singularName,
          type: named(typeName),
          args: new Map([[pk.field, {
            name: pk.field, type: nonNull(named(pk.scalar)),
          }]]),
          resolve: (parent, args, ctx, selection) => resolveByPk(meta, args[pk.field], ctx, selection),
          description: `One ${table.name} row by primary key, or null.`,
        });
      }
      mutationFields.set(`update${typeName}`, {
        name: `update${typeName}`,
        type: named(typeName),
        args: new Map([
          [pk.field, { name: pk.field, type: nonNull(named(pk.scalar)) }],
          ['input', { name: 'input', type: nonNull(named(updateName)) }],
        ]),
        resolve: (parent, args, ctx, selection) => resolveUpdate(meta, args[pk.field], args.input, ctx, selection),
        description: `Update one ${table.name} row by primary key; null if absent.`,
      });
      mutationFields.set(`delete${typeName}`, {
        name: `delete${typeName}`,
        type: nonNull(named('Boolean')),
        args: new Map([[pk.field, {
          name: pk.field, type: nonNull(named(pk.scalar)),
        }]]),
        resolve: (parent, args, ctx) => resolveDelete(meta, args[pk.field], ctx),
        description: `Delete one ${table.name} row by primary key.`,
      });
    } else if (pkColumns.length > 1) {
      warnings.push(`table ${table.name}: composite PK — by-PK query/update/delete not generated (list + create only)`);
    }

    mutationFields.set(`create${typeName}`, {
      name: `create${typeName}`,
      type: nonNull(named(typeName)),
      args: new Map([['input', { name: 'input', type: nonNull(named(createName)) }]]),
      resolve: (parent, args, ctx, selection) => resolveCreate(meta, args.input, ctx, selection),
      description: `Insert one row into ${table.name}.`,
    });
  }

  addType({ kind: 'OBJECT', name: 'Query', fields: queryFields });
  addType({ kind: 'OBJECT', name: 'Mutation', fields: mutationFields });
  const schema = {
    types,
    queryType: 'Query',
    mutationType: mutationFields.size ? 'Mutation' : null,
    tables,
    warnings,
    database: databaseDetail.name || null,
    activeRevision: databaseDetail.active_revision ?? null,
  };
  addIntrospectionTypes(schema);
  return schema;
}

function printSchema(schema) {
  const lines = [];
  lines.push('schema {');
  lines.push(`  query: ${schema.queryType}`);
  if (schema.mutationType) lines.push(`  mutation: ${schema.mutationType}`);
  lines.push('}', '');
  const customScalars = ['BigInt', 'Decimal', 'Money', 'DateTime', 'Date', 'Time', 'JSON', 'GeoPoint'];
  for (const scalar of customScalars) lines.push(`scalar ${scalar}`);
  lines.push('');
  const names = [...schema.types.keys()].sort();
  for (const name of names) {
    const type = schema.types.get(name);
    if (type.kind === 'SCALAR' || name.startsWith('__')) continue;
    if (type.description) lines.push(`"""${type.description}"""`);
    if (type.kind === 'ENUM') {
      lines.push(`enum ${name} {`);
      for (const value of type.enumValues) lines.push(`  ${value}`);
      lines.push('}', '');
    } else if (type.kind === 'INPUT_OBJECT') {
      lines.push(`input ${name} {`);
      for (const field of type.inputFields.values()) {
        lines.push(`  ${field.name}: ${printTypeRef(field.type)}`);
      }
      lines.push('}', '');
    } else if (type.kind === 'OBJECT') {
      lines.push(`type ${name} {`);
      for (const field of type.fields.values()) {
        const args = [...(field.args || new Map()).values()]
          .map((arg) => `${arg.name}: ${printTypeRef(arg.type)}`
            + (arg.defaultValue !== undefined
              ? ` = ${unwrapNamed(arg.type) === 'OrderDirection' ? arg.defaultValue : JSON.stringify(arg.defaultValue)}`
              : ''))
          .join(', ');
        lines.push(`  ${field.name}${args ? `(${args})` : ''}: ${printTypeRef(field.type)}`);
      }
      lines.push('}', '');
    }
  }
  return lines.join('\n');
}

// ---------------------------------------------------------------------------
// Value conversion between GraphQL and VAZI REST params/results
// ---------------------------------------------------------------------------
function toRestParam(column, value) {
  if (value === null || value === undefined) return null;
  const base = String(column.type || '').toUpperCase().replace(/\(.*\)$/, '').trim();
  switch (base) {
    case 'UUID': return { $type: 'uuid', value: String(value) };
    case 'DECIMAL': case 'NUMERIC': return { $type: 'decimal', value: String(value) };
    case 'DATE': return { $type: 'date', value: String(value) };
    case 'TIME': return { $type: 'time', value: String(value) };
    case 'TIMESTAMP': {
      const micros = typeof value === 'number' ? value : Date.parse(String(value)) * 1000;
      if (!Number.isFinite(micros)) throw new Error(`invalid DateTime value: ${value}`);
      return { $type: 'timestamp', micros };
    }
    case 'MONEY': {
      if (typeof value === 'object' && value.currency) {
        const minor = value.minor !== undefined
          ? String(value.minor)
          : String(Math.round(Number(value.value) * 100));
        return { $type: 'money', minor, currency: value.currency };
      }
      throw new Error('Money input must be {minor, currency} or {value, currency}');
    }
    case 'JSON': return { $type: 'json', value: typeof value === 'string' ? value : JSON.stringify(value) };
    case 'GEO': case 'GEOPOINT': return { $type: 'geo', lat: value.lat, lon: value.lon };
    case 'EMAIL': return { $type: 'email', value: String(value) };
    case 'PHONE': return { $type: 'phone', value: String(value) };
    case 'BIGINT': case 'INT64': case 'UINT64': return Number(value);
    default: return value;
  }
}

function fromRestValue(value) {
  if (value === null || value === undefined) return null;
  if (typeof value === 'object' && value.$type) {
    switch (value.$type) {
      case 'money': return { minor: value.minor, currency: value.currency, value: value.value };
      case 'geo': return { lat: value.lat, lon: value.lon };
      case 'percentage': return value.value;
      case 'json': return value.value;
      default: return value.value !== undefined ? value.value : value;
    }
  }
  return value;
}

function rowsToObjects(result) {
  return (result.rows || []).map((row) => {
    const obj = {};
    (result.columns || []).forEach((column, i) => { obj[column] = fromRestValue(row[i]); });
    return obj;
  });
}

/** Column names a selection set actually needs (fragments expanded),
 * so column-level grants are honoured instead of SELECT *. */
function selectedColumns(meta, selection, fragments) {
  const wanted = new Set();
  const visit = (selSet, typeName) => {
    for (const sel of selSet || []) {
      if (sel.kind === 'Field') {
        const column = meta.columns.find((c) => c.field === sel.name);
        if (column) wanted.add(column.name);
      } else if (sel.kind === 'FragmentSpread') {
        const fragment = fragments.get(sel.name);
        if (fragment) visit(fragment.selectionSet, fragment.typeCondition);
      } else if (sel.kind === 'InlineFragment') {
        visit(sel.selectionSet, sel.typeCondition);
      }
    }
  };
  visit(selection, meta.typeName);
  if (!wanted.size) {
    const fallback = meta.pkColumns[0] || meta.columns[0];
    if (fallback) wanted.add(fallback.name);
  }
  return meta.columns.filter((c) => wanted.has(c.name)).map((c) => c.name);
}

const WHERE_OPS = { _eq: '=', _ne: '<>', _gt: '>', _gte: '>=', _lt: '<', _lte: '<=' };

async function resolveList(meta, args, ctx, selection) {
  const columns = selectedColumns(meta, selection, ctx.fragments);
  const params = [];
  const clauses = [];
  const whereType = ctx.schema.types.get(`${meta.typeName}WhereInput`);
  for (const [key, value] of Object.entries(args.where || {})) {
    if (value === null || value === undefined) continue;
    const field = whereType.inputFields.get(key);
    const column = meta.columns.find((c) => c.name === field.column);
    if (field.op === '_in') {
      if (!value.length) { clauses.push('1 = 0'); continue; }
      const placeholders = value.map((item) => {
        params.push(toRestParam(column, item));
        return `$${params.length}`;
      });
      clauses.push(`${column.name} IN (${placeholders.join(', ')})`);
    } else {
      params.push(toRestParam(column, value));
      clauses.push(`${column.name} ${WHERE_OPS[field.op]} $${params.length}`);
    }
  }
  let sql = `SELECT ${columns.join(', ')} FROM ${meta.table}`;
  if (clauses.length) sql += ` WHERE ${clauses.join(' AND ')}`;
  if (args.orderBy) {
    const column = meta.columns.find((c) => c.field === args.orderBy || c.name === args.orderBy);
    if (!column) throw new Error(`orderBy: unknown column ${JSON.stringify(args.orderBy)} on ${meta.table}`);
    sql += ` ORDER BY ${column.name} ${args.orderDirection === 'DESC' ? 'DESC' : 'ASC'}`;
  }
  const limit = Math.max(0, Math.min(1000, args.limit ?? 50));
  const offset = Math.max(0, args.offset ?? 0);
  params.push(limit, offset);
  sql += ` LIMIT $${params.length - 1} OFFSET $${params.length}`;
  const result = await ctx.rest.query(sql, params);
  return rowsToObjects(result);
}

async function resolveByPk(meta, pkValue, ctx, selection) {
  const pk = meta.pkColumns[0];
  const columns = selectedColumns(meta, selection, ctx.fragments);
  const result = await ctx.rest.query(
    `SELECT ${columns.join(', ')} FROM ${meta.table} WHERE ${pk.name} = $1`,
    [toRestParam(pk, pkValue)],
  );
  const rows = rowsToObjects(result);
  return rows.length ? rows[0] : null;
}

function inputEntries(meta, input) {
  return Object.entries(input || {})
    .filter(([, value]) => value !== undefined)
    .map(([field, value]) => ({
      column: meta.columns.find((c) => c.field === field),
      value,
    }))
    .filter((entry) => entry.column);
}

async function resolveCreate(meta, input, ctx, selection) {
  const entries = inputEntries(meta, input);
  const columns = selectedColumns(meta, selection, ctx.fragments);
  let sql;
  let params;
  if (!entries.length) {
    sql = `INSERT INTO ${meta.table} DEFAULT VALUES RETURNING ${columns.join(', ')}`;
    params = [];
  } else {
    params = entries.map((e) => toRestParam(e.column, e.value));
    sql = `INSERT INTO ${meta.table} (${entries.map((e) => e.column.name).join(', ')})`
      + ` VALUES (${entries.map((_, i) => `$${i + 1}`).join(', ')})`
      + ` RETURNING ${columns.join(', ')}`;
  }
  const result = await ctx.rest.query(sql, params);
  const rows = rowsToObjects(result);
  if (!rows.length) throw new Error(`create${meta.typeName}: insert returned no row`);
  return rows[0];
}

async function resolveUpdate(meta, pkValue, input, ctx, selection) {
  const entries = inputEntries(meta, input);
  if (!entries.length) throw new Error(`update${meta.typeName}: input must set at least one field`);
  const pk = meta.pkColumns[0];
  const columns = selectedColumns(meta, selection, ctx.fragments);
  const params = entries.map((e) => toRestParam(e.column, e.value));
  params.push(toRestParam(pk, pkValue));
  const sql = `UPDATE ${meta.table} SET ${entries.map((e, i) => `${e.column.name} = $${i + 1}`).join(', ')}`
    + ` WHERE ${pk.name} = $${params.length} RETURNING ${columns.join(', ')}`;
  const result = await ctx.rest.query(sql, params);
  const rows = rowsToObjects(result);
  return rows.length ? rows[0] : null;
}

async function resolveDelete(meta, pkValue, ctx) {
  const pk = meta.pkColumns[0];
  const result = await ctx.rest.query(
    `DELETE FROM ${meta.table} WHERE ${pk.name} = $1`,
    [toRestParam(pk, pkValue)],
  );
  return (result.rows_affected ?? result.rowsAffected ?? 0) > 0;
}

// ---------------------------------------------------------------------------
// Parser (executable documents)
// ---------------------------------------------------------------------------
class GraphQLSyntaxError extends Error {
  constructor(message, position) {
    super(message);
    this.name = 'GraphQLSyntaxError';
    this.position = position;
  }
}

function tokenize(source) {
  const tokens = [];
  let i = 0;
  const isNameStart = (c) => /[_A-Za-z]/.test(c);
  const isNameChar = (c) => /[_0-9A-Za-z]/.test(c);
  while (i < source.length) {
    const c = source[i];
    if (c === ' ' || c === '\t' || c === '\n' || c === '\r' || c === ',') { i += 1; continue; }
    if (c === '#') { while (i < source.length && source[i] !== '\n') i += 1; continue; }
    if (source.startsWith('...', i)) { tokens.push({ kind: '...', pos: i }); i += 3; continue; }
    if ('!$():=@[]{|}&'.includes(c)) { tokens.push({ kind: c, pos: i }); i += 1; continue; }
    if (c === '"') {
      if (source.startsWith('"""', i)) {
        const end = source.indexOf('"""', i + 3);
        if (end === -1) throw new GraphQLSyntaxError('unterminated block string', i);
        tokens.push({ kind: 'String', value: source.slice(i + 3, end), pos: i });
        i = end + 3;
        continue;
      }
      let j = i + 1;
      let value = '';
      while (j < source.length && source[j] !== '"') {
        if (source[j] === '\\') {
          const esc = source[j + 1];
          const map = { '"': '"', '/': '/', '\\': '\\', b: '\b', f: '\f', n: '\n', r: '\r', t: '\t' };
          if (esc === 'u') {
            value += String.fromCharCode(parseInt(source.slice(j + 2, j + 6), 16));
            j += 6;
          } else if (map[esc] !== undefined) {
            value += map[esc];
            j += 2;
          } else {
            throw new GraphQLSyntaxError(`invalid escape \\${esc}`, j);
          }
        } else {
          value += source[j];
          j += 1;
        }
      }
      if (j >= source.length) throw new GraphQLSyntaxError('unterminated string', i);
      tokens.push({ kind: 'String', value, pos: i });
      i = j + 1;
      continue;
    }
    if (isNameStart(c)) {
      let j = i;
      while (j < source.length && isNameChar(source[j])) j += 1;
      tokens.push({ kind: 'Name', value: source.slice(i, j), pos: i });
      i = j;
      continue;
    }
    if (/[-0-9]/.test(c)) {
      const match = /^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?/.exec(source.slice(i));
      if (!match) throw new GraphQLSyntaxError(`invalid number at ${i}`, i);
      const isFloat = Boolean(match[2] || match[3]);
      tokens.push({
        kind: isFloat ? 'Float' : 'Int',
        value: isFloat ? parseFloat(match[0]) : parseInt(match[0], 10),
        pos: i,
      });
      i += match[0].length;
      continue;
    }
    throw new GraphQLSyntaxError(`unexpected character ${JSON.stringify(c)}`, i);
  }
  tokens.push({ kind: 'EOF', pos: source.length });
  return tokens;
}

function parseGraphQL(source) {
  const tokens = tokenize(String(source));
  let index = 0;
  const peek = () => tokens[index];
  const next = () => tokens[index++];
  const expect = (kind) => {
    const token = next();
    if (token.kind !== kind) {
      throw new GraphQLSyntaxError(`expected ${kind}, found ${token.kind}`, token.pos);
    }
    return token;
  };
  const expectName = (value) => {
    const token = expect('Name');
    if (value && token.value !== value) {
      throw new GraphQLSyntaxError(`expected "${value}", found "${token.value}"`, token.pos);
    }
    return token.value;
  };

  function parseValue(isConst) {
    const token = next();
    switch (token.kind) {
      case '$': {
        if (isConst) throw new GraphQLSyntaxError('variable not allowed in constant value', token.pos);
        return { kind: 'Variable', name: expectName() };
      }
      case 'Int': return { kind: 'IntValue', value: token.value };
      case 'Float': return { kind: 'FloatValue', value: token.value };
      case 'String': return { kind: 'StringValue', value: token.value };
      case 'Name':
        if (token.value === 'true') return { kind: 'BooleanValue', value: true };
        if (token.value === 'false') return { kind: 'BooleanValue', value: false };
        if (token.value === 'null') return { kind: 'NullValue', value: null };
        return { kind: 'EnumValue', value: token.value };
      case '[': {
        const values = [];
        while (peek().kind !== ']') values.push(parseValue(isConst));
        expect(']');
        return { kind: 'ListValue', values };
      }
      case '{': {
        const fields = [];
        while (peek().kind !== '}') {
          const name = expectName();
          expect(':');
          fields.push({ name, value: parseValue(isConst) });
        }
        expect('}');
        return { kind: 'ObjectValue', fields };
      }
      default:
        throw new GraphQLSyntaxError(`unexpected token ${token.kind} in value`, token.pos);
    }
  }

  function parseTypeRef() {
    let ref;
    if (peek().kind === '[') {
      next();
      ref = listOf(parseTypeRef());
      expect(']');
    } else {
      ref = named(expectName());
    }
    if (peek().kind === '!') { next(); ref = nonNull(ref); }
    return ref;
  }

  function parseDirectives(isConst) {
    const directives = [];
    while (peek().kind === '@') {
      next();
      const name = expectName();
      const args = {};
      if (peek().kind === '(') {
        next();
        while (peek().kind !== ')') {
          const argName = expectName();
          expect(':');
          args[argName] = parseValue(isConst);
        }
        expect(')');
      }
      directives.push({ name, args });
    }
    return directives;
  }

  function parseSelectionSet() {
    expect('{');
    const selections = [];
    while (peek().kind !== '}') selections.push(parseSelection());
    expect('}');
    if (!selections.length) throw new GraphQLSyntaxError('selection set must not be empty', peek().pos);
    return selections;
  }

  function parseSelection() {
    if (peek().kind === '...') {
      next();
      if (peek().kind === 'Name' && peek().value !== 'on') {
        const name = expectName();
        return { kind: 'FragmentSpread', name, directives: parseDirectives(false) };
      }
      let typeCondition = null;
      if (peek().kind === 'Name' && peek().value === 'on') {
        next();
        typeCondition = expectName();
      }
      const directives = parseDirectives(false);
      return {
        kind: 'InlineFragment', typeCondition, directives,
        selectionSet: parseSelectionSet(),
      };
    }
    let name = expectName();
    let alias = null;
    if (peek().kind === ':') {
      next();
      alias = name;
      name = expectName();
    }
    const args = {};
    if (peek().kind === '(') {
      next();
      while (peek().kind !== ')') {
        const argName = expectName();
        expect(':');
        args[argName] = parseValue(false);
      }
      expect(')');
    }
    const directives = parseDirectives(false);
    const selectionSet = peek().kind === '{' ? parseSelectionSet() : null;
    return { kind: 'Field', name, alias, args, directives, selectionSet };
  }

  const definitions = [];
  while (peek().kind !== 'EOF') {
    if (peek().kind === '{') {
      definitions.push({
        kind: 'Operation', operation: 'query', name: null,
        variableDefinitions: [], directives: [],
        selectionSet: parseSelectionSet(),
      });
      continue;
    }
    const keyword = expectName();
    if (keyword === 'query' || keyword === 'mutation' || keyword === 'subscription') {
      const name = peek().kind === 'Name' ? expectName() : null;
      const variableDefinitions = [];
      if (peek().kind === '(') {
        next();
        while (peek().kind !== ')') {
          expect('$');
          const varName = expectName();
          expect(':');
          const type = parseTypeRef();
          let defaultValue;
          if (peek().kind === '=') { next(); defaultValue = parseValue(true); }
          parseDirectives(true);
          variableDefinitions.push({ name: varName, type, defaultValue });
        }
        expect(')');
      }
      const directives = parseDirectives(false);
      definitions.push({
        kind: 'Operation', operation: keyword, name,
        variableDefinitions, directives,
        selectionSet: parseSelectionSet(),
      });
    } else if (keyword === 'fragment') {
      const name = expectName();
      expectName('on');
      const typeCondition = expectName();
      const directives = parseDirectives(false);
      definitions.push({
        kind: 'Fragment', name, typeCondition, directives,
        selectionSet: parseSelectionSet(),
      });
    } else {
      throw new GraphQLSyntaxError(
        `unexpected definition "${keyword}" (only executable documents are accepted)`,
        peek().pos,
      );
    }
  }
  if (!definitions.length) throw new GraphQLSyntaxError('empty document', 0);
  return { definitions };
}

// ---------------------------------------------------------------------------
// Introspection types (__schema / __type / __typename)
// ---------------------------------------------------------------------------
function addIntrospectionTypes(schema) {
  const { types } = schema;
  const field = (name, type, resolve, args) => ({
    name, type, args: args || new Map(), resolve,
  });
  const typeRefOf = (type) => ({ __typeRef: type });
  const namedType = (name) => ({ __namedType: name });

  types.set('__TypeKind', {
    kind: 'ENUM', name: '__TypeKind',
    enumValues: ['SCALAR', 'OBJECT', 'INTERFACE', 'UNION', 'ENUM', 'INPUT_OBJECT', 'LIST', 'NON_NULL'],
  });
  types.set('__DirectiveLocation', {
    kind: 'ENUM', name: '__DirectiveLocation',
    enumValues: ['QUERY', 'MUTATION', 'FIELD_DEFINITION', 'FRAGMENT_SPREAD', 'INLINE_FRAGMENT'],
  });

  types.set('__Type', {
    kind: 'OBJECT', name: '__Type',
    fields: new Map([
      ['kind', field('kind', nonNull(named('__TypeKind')), (parent) => {
        if (parent.__typeRef) return parent.__typeRef.kind === 'NAMED'
          ? (types.get(parent.__typeRef.name) || {}).kind || 'SCALAR'
          : parent.__typeRef.kind;
        return (types.get(parent.__namedType) || {}).kind || null;
      })],
      ['name', field('name', named('String'), (parent) => {
        if (parent.__typeRef) {
          return parent.__typeRef.kind === 'NAMED' ? parent.__typeRef.name : null;
        }
        return parent.__namedType;
      })],
      ['description', field('description', named('String'), (parent) => {
        const name = parent.__namedType || (parent.__typeRef && parent.__typeRef.name);
        return (types.get(name) || {}).description || null;
      })],
      ['fields', field('fields', listOf(nonNull(named('__Field'))), (parent, args) => {
        const name = parent.__namedType || (parent.__typeRef && parent.__typeRef.name);
        const type = types.get(name);
        if (!type || type.kind !== 'OBJECT') return null;
        return [...type.fields.values()]
          .filter((f) => args.includeDeprecated || !f.name.startsWith('__'))
          .map((f) => ({ __field: f, __parentType: name }));
      }, new Map([['includeDeprecated', {
        name: 'includeDeprecated', type: named('Boolean'), defaultValue: false,
      }]]))],
      ['inputFields', field('inputFields', listOf(nonNull(named('__InputValue'))), (parent) => {
        const name = parent.__namedType || (parent.__typeRef && parent.__typeRef.name);
        const type = types.get(name);
        if (!type || type.kind !== 'INPUT_OBJECT') return null;
        return [...type.inputFields.values()].map((f) => ({ __inputValue: f }));
      })],
      ['enumValues', field('enumValues', listOf(nonNull(named('__EnumValue'))), (parent) => {
        const name = parent.__namedType || (parent.__typeRef && parent.__typeRef.name);
        const type = types.get(name);
        if (!type || type.kind !== 'ENUM') return null;
        return type.enumValues.map((value) => ({ __enumValue: value }));
      })],
      ['ofType', field('ofType', named('__Type'), (parent) => {
        if (parent.__typeRef && parent.__typeRef.kind !== 'NAMED') {
          return typeRefOf(parent.__typeRef.ofType);
        }
        return null;
      })],
      ['possibleTypes', field('possibleTypes', listOf(nonNull(named('__Type'))), () => null)],
      ['interfaces', field('interfaces', listOf(nonNull(named('__Type'))), () => [])],
      ['specifiedByURL', field('specifiedByURL', named('String'), () => null)],
    ]),
  });
  types.set('__Field', {
    kind: 'OBJECT', name: '__Field',
    fields: new Map([
      ['name', field('name', nonNull(named('String')), (p) => p.__field.name)],
      ['description', field('description', named('String'), (p) => p.__field.description || null)],
      ['args', field('args', nonNull(listOf(nonNull(named('__InputValue')))),
        (p) => [...(p.__field.args || new Map()).values()].map((a) => ({ __inputValue: a })))],
      ['type', field('type', nonNull(named('__Type')), (p) => typeRefOf(p.__field.type))],
      ['isDeprecated', field('isDeprecated', nonNull(named('Boolean')), () => false)],
      ['deprecationReason', field('deprecationReason', named('String'), () => null)],
    ]),
  });
  types.set('__InputValue', {
    kind: 'OBJECT', name: '__InputValue',
    fields: new Map([
      ['name', field('name', nonNull(named('String')), (p) => p.__inputValue.name)],
      ['description', field('description', named('String'), () => null)],
      ['type', field('type', nonNull(named('__Type')), (p) => typeRefOf(p.__inputValue.type))],
      ['defaultValue', field('defaultValue', named('String'), (p) => (
        p.__inputValue.defaultValue !== undefined
          ? JSON.stringify(p.__inputValue.defaultValue) : null
      ))],
      ['isDeprecated', field('isDeprecated', nonNull(named('Boolean')), () => false)],
      ['deprecationReason', field('deprecationReason', named('String'), () => null)],
    ]),
  });
  types.set('__EnumValue', {
    kind: 'OBJECT', name: '__EnumValue',
    fields: new Map([
      ['name', field('name', nonNull(named('String')), (p) => p.__enumValue)],
      ['description', field('description', named('String'), () => null)],
      ['isDeprecated', field('isDeprecated', nonNull(named('Boolean')), () => false)],
      ['deprecationReason', field('deprecationReason', named('String'), () => null)],
    ]),
  });
  types.set('__Directive', {
    kind: 'OBJECT', name: '__Directive',
    fields: new Map([
      ['name', field('name', nonNull(named('String')), (p) => p.__directive.name)],
      ['description', field('description', named('String'), (p) => p.__directive.description)],
      ['locations', field('locations', nonNull(listOf(nonNull(named('__DirectiveLocation')))),
        (p) => p.__directive.locations)],
      ['args', field('args', nonNull(listOf(nonNull(named('__InputValue')))),
        (p) => p.__directive.args.map((a) => ({ __inputValue: a })))],
      ['isRepeatable', field('isRepeatable', nonNull(named('Boolean')), () => false)],
    ]),
  });
  const directives = [
    {
      name: 'include', description: 'Include field/fragment when if=true.',
      locations: ['FIELD_DEFINITION', 'FRAGMENT_SPREAD', 'INLINE_FRAGMENT'],
      args: [{ name: 'if', type: nonNull(named('Boolean')) }],
    },
    {
      name: 'skip', description: 'Skip field/fragment when if=true.',
      locations: ['FIELD_DEFINITION', 'FRAGMENT_SPREAD', 'INLINE_FRAGMENT'],
      args: [{ name: 'if', type: nonNull(named('Boolean')) }],
    },
  ];
  types.set('__Schema', {
    kind: 'OBJECT', name: '__Schema',
    fields: new Map([
      ['description', field('description', named('String'),
        () => `Vazi DB GraphQL schema generated from database ${schema.database || ''}`
          + ` (active revision ${schema.activeRevision})`)],
      ['queryType', field('queryType', nonNull(named('__Type')), () => namedType(schema.queryType))],
      ['mutationType', field('mutationType', named('__Type'),
        () => (schema.mutationType ? namedType(schema.mutationType) : null))],
      ['subscriptionType', field('subscriptionType', named('__Type'), () => null)],
      ['types', field('types', nonNull(listOf(nonNull(named('__Type')))),
        () => [...types.keys()].map((name) => namedType(name)))],
      ['directives', field('directives', nonNull(listOf(nonNull(named('__Directive')))),
        () => directives.map((d) => ({ __directive: d })))],
    ]),
  });
}

// ---------------------------------------------------------------------------
// Validation + execution
// ---------------------------------------------------------------------------
function gqlError(message, path, code) {
  return { message, ...(path ? { path } : {}), extensions: { code: code || 'GRAPHQL_VALIDATION_FAILED' } };
}

function valueFromAST(node, variables) {
  switch (node.kind) {
    case 'Variable': return variables[node.name];
    case 'IntValue': case 'FloatValue': case 'StringValue':
    case 'BooleanValue': case 'EnumValue': return node.value;
    case 'NullValue': return null;
    case 'ListValue': return node.values.map((v) => valueFromAST(v, variables));
    case 'ObjectValue': {
      const obj = {};
      for (const f of node.fields) obj[f.name] = valueFromAST(f.value, variables);
      return obj;
    }
    default: return undefined;
  }
}

function coerceInput(schema, ref, value, pathLabel, errors) {
  if (value === null || value === undefined) {
    if (isNonNull(ref)) errors.push(gqlError(`${pathLabel} must not be null`, null, 'BAD_USER_INPUT'));
    return value ?? null;
  }
  if (ref.kind === 'NON_NULL') return coerceInput(schema, ref.ofType, value, pathLabel, errors);
  if (ref.kind === 'LIST') {
    const items = Array.isArray(value) ? value : [value];
    return items.map((item, i) => coerceInput(schema, ref.ofType, item, `${pathLabel}[${i}]`, errors));
  }
  const type = schema.types.get(ref.name);
  if (!type) {
    errors.push(gqlError(`${pathLabel}: unknown type ${ref.name}`, null, 'BAD_USER_INPUT'));
    return value;
  }
  if (type.kind === 'INPUT_OBJECT') {
    if (typeof value !== 'object' || Array.isArray(value)) {
      errors.push(gqlError(`${pathLabel} must be an object`, null, 'BAD_USER_INPUT'));
      return value;
    }
    const out = {};
    for (const key of Object.keys(value)) {
      if (!type.inputFields.has(key)) {
        errors.push(gqlError(`${pathLabel}: unknown field "${key}" on ${ref.name}`, null, 'BAD_USER_INPUT'));
      }
    }
    for (const field of type.inputFields.values()) {
      if (value[field.name] === undefined) {
        if (isNonNull(field.type)) {
          errors.push(gqlError(`${pathLabel}.${field.name} is required`, null, 'BAD_USER_INPUT'));
        }
      } else {
        out[field.name] = coerceInput(schema, field.type, value[field.name], `${pathLabel}.${field.name}`, errors);
      }
    }
    return out;
  }
  if (type.kind === 'ENUM') {
    if (!type.enumValues.includes(value)) {
      errors.push(gqlError(`${pathLabel}: "${value}" is not a valid ${ref.name}`, null, 'BAD_USER_INPUT'));
    }
    return value;
  }
  switch (ref.name) {
    case 'Int':
      if (!Number.isInteger(value)) errors.push(gqlError(`${pathLabel} must be an Int`, null, 'BAD_USER_INPUT'));
      return value;
    case 'Float':
      if (typeof value !== 'number') errors.push(gqlError(`${pathLabel} must be a Float`, null, 'BAD_USER_INPUT'));
      return value;
    case 'Boolean':
      if (typeof value !== 'boolean') errors.push(gqlError(`${pathLabel} must be a Boolean`, null, 'BAD_USER_INPUT'));
      return value;
    case 'String': case 'ID':
      if (typeof value !== 'string' && typeof value !== 'number') {
        errors.push(gqlError(`${pathLabel} must be a String`, null, 'BAD_USER_INPUT'));
      }
      return String(value);
    case 'BigInt':
      if (typeof value === 'string' && /^-?[0-9]+$/.test(value)) return value;
      if (Number.isInteger(value)) return value;
      errors.push(gqlError(`${pathLabel} must be a BigInt (integer or integer string)`, null, 'BAD_USER_INPUT'));
      return value;
    case 'Decimal':
      if (typeof value !== 'string' && typeof value !== 'number') {
        errors.push(gqlError(`${pathLabel} must be a Decimal string`, null, 'BAD_USER_INPUT'));
      }
      return String(value);
    default:
      return value; // Money/DateTime/Date/Time/JSON/GeoPoint: checked at SQL conversion
  }
}

function collectFields(schema, typeName, selectionSet, fragments, variables, visited, errors) {
  const grouped = new Map();
  const visit = (selections, currentType) => {
    for (const sel of selections) {
      if (!shouldInclude(sel.directives, variables)) continue;
      if (sel.kind === 'Field') {
        const key = sel.alias || sel.name;
        if (!grouped.has(key)) grouped.set(key, []);
        grouped.get(key).push({ node: sel, typeName: currentType });
      } else if (sel.kind === 'InlineFragment') {
        if (!sel.typeCondition || sel.typeCondition === currentType) {
          visit(sel.selectionSet, sel.typeCondition || currentType);
        }
      } else if (sel.kind === 'FragmentSpread') {
        if (visited.has(sel.name)) {
          errors.push(gqlError(`fragment cycle involving "${sel.name}"`));
          continue;
        }
        const fragment = fragments.get(sel.name);
        if (!fragment) {
          errors.push(gqlError(`unknown fragment "${sel.name}"`));
          continue;
        }
        if (fragment.typeCondition === currentType) {
          visited.add(sel.name);
          visit(fragment.selectionSet, fragment.typeCondition);
          visited.delete(sel.name);
        }
      }
    }
  };
  visit(selectionSet, typeName);
  return grouped;
}

function shouldInclude(directives, variables) {
  for (const directive of directives || []) {
    if (directive.name === 'skip' && valueFromAST(directive.args.if, variables) === true) return false;
    if (directive.name === 'include' && valueFromAST(directive.args.if, variables) !== true) return false;
  }
  return true;
}

function validateSelectionSet(schema, typeName, selectionSet, fragments, errors, visitedFragments) {
  const type = schema.types.get(typeName);
  if (!type) {
    errors.push(gqlError(`unknown type "${typeName}"`));
    return;
  }
  for (const sel of selectionSet) {
    for (const directive of sel.directives || []) {
      if (!['include', 'skip'].includes(directive.name)) {
        errors.push(gqlError(`unknown directive "@${directive.name}"`));
      }
    }
    if (sel.kind === 'Field') {
      if (sel.name === '__typename') continue;
      if (sel.name === '__schema' || sel.name === '__type') {
        if (typeName !== schema.queryType) {
          errors.push(gqlError(`"${sel.name}" is only available on the query root`));
          continue;
        }
        const target = sel.name === '__schema' ? '__Schema' : '__Type';
        if (!sel.selectionSet) errors.push(gqlError(`field "${sel.name}" requires a selection set`));
        else validateSelectionSet(schema, target, sel.selectionSet, fragments, errors, visitedFragments);
        continue;
      }
      const field = type.fields && type.fields.get(sel.name);
      if (!field) {
        errors.push(gqlError(`cannot query field "${sel.name}" on type "${typeName}"`));
        continue;
      }
      for (const argName of Object.keys(sel.args)) {
        if (!field.args.has(argName)) {
          errors.push(gqlError(`unknown argument "${argName}" on field "${typeName}.${sel.name}"`));
        }
      }
      for (const arg of field.args.values()) {
        if (isNonNull(arg.type) && arg.defaultValue === undefined && sel.args[arg.name] === undefined) {
          errors.push(gqlError(`field "${sel.name}" argument "${arg.name}" is required`));
        }
      }
      const fieldTypeName = unwrapNamed(field.type);
      const fieldType = schema.types.get(fieldTypeName);
      if (fieldType && fieldType.kind === 'OBJECT') {
        if (!sel.selectionSet) {
          errors.push(gqlError(`field "${sel.name}" of type "${printTypeRef(field.type)}" requires a selection set`));
        } else {
          validateSelectionSet(schema, fieldTypeName, sel.selectionSet, fragments, errors, visitedFragments);
        }
      } else if (sel.selectionSet) {
        errors.push(gqlError(`field "${sel.name}" of type "${printTypeRef(field.type)}" must not have a selection set`));
      }
    } else if (sel.kind === 'InlineFragment') {
      const target = sel.typeCondition || typeName;
      if (sel.typeCondition && !schema.types.has(sel.typeCondition)) {
        errors.push(gqlError(`unknown type "${sel.typeCondition}" in inline fragment`));
      } else if (target === typeName) {
        validateSelectionSet(schema, target, sel.selectionSet, fragments, errors, visitedFragments);
      }
    } else if (sel.kind === 'FragmentSpread') {
      const fragment = fragments.get(sel.name);
      if (!fragment) {
        errors.push(gqlError(`unknown fragment "${sel.name}"`));
      } else if (!visitedFragments.has(sel.name)) {
        visitedFragments.add(sel.name);
        if (fragment.typeCondition === typeName) {
          validateSelectionSet(schema, typeName, fragment.selectionSet, fragments, errors, visitedFragments);
        }
        visitedFragments.delete(sel.name);
      }
    }
  }
}

async function completeValue(schema, ref, value, selectionSet, ctx, path, errors) {
  if (value === null || value === undefined) {
    if (isNonNull(ref)) {
      errors.push(gqlError(`non-nullable field at ${path.join('.')} resolved to null`, path, 'NON_NULL_VIOLATION'));
    }
    return null;
  }
  if (ref.kind === 'NON_NULL') {
    return completeValue(schema, ref.ofType, value, selectionSet, ctx, path, errors);
  }
  if (ref.kind === 'LIST') {
    const items = Array.isArray(value) ? value : [value];
    const out = [];
    for (let i = 0; i < items.length; i += 1) {
      out.push(await completeValue(schema, ref.ofType, items[i], selectionSet, ctx, [...path, i], errors));
    }
    return out;
  }
  const type = schema.types.get(ref.name);
  if (type && type.kind === 'OBJECT') {
    return executeSelectionSet(schema, ref.name, value, selectionSet || [], ctx, path, errors);
  }
  if (ref.name === 'BigInt' && typeof value === 'number' && Number.isSafeInteger(value)) {
    return value;
  }
  return value;
}

async function executeSelectionSet(schema, typeName, parent, selectionSet, ctx, path, errors) {
  const type = schema.types.get(typeName);
  const grouped = collectFields(schema, typeName, selectionSet, ctx.fragments, ctx.variables, new Set(), errors);
  const out = {};
  for (const [responseKey, fieldNodes] of grouped) {
    const { node } = fieldNodes[0];
    const fieldPath = [...path, responseKey];
    if (node.name === '__typename') { out[responseKey] = typeName; continue; }
    let field;
    let resolved;
    try {
      if (node.name === '__schema' || node.name === '__type') {
        if (node.name === '__schema') {
          field = { type: nonNull(named('__Schema')), args: new Map() };
          resolved = {};
        } else {
          field = {
            type: named('__Type'),
            args: new Map([['name', { name: 'name', type: nonNull(named('String')) }]]),
          };
          const typeNameArg = valueFromAST(node.args.name, ctx.variables);
          resolved = schema.types.has(typeNameArg) ? { __namedType: typeNameArg } : null;
        }
      } else {
        field = type.fields.get(node.name);
        const args = {};
        const argErrors = [];
        for (const arg of field.args.values()) {
          let raw = node.args[arg.name] !== undefined
            ? valueFromAST(node.args[arg.name], ctx.variables)
            : undefined;
          if (raw === undefined) raw = arg.defaultValue;
          if (raw !== undefined) {
            args[arg.name] = coerceInput(schema, arg.type, raw, `argument ${arg.name}`, argErrors);
          }
        }
        if (argErrors.length) throw Object.assign(new Error(argErrors[0].message), { gqlErrors: argErrors });
        const mergedSelection = fieldNodes.flatMap((entry) => entry.node.selectionSet || []);
        if (field.resolve) {
          resolved = await field.resolve(parent, args, ctx, mergedSelection);
        } else if (field.column) {
          resolved = parent ? parent[field.column] ?? null : null;
        } else {
          resolved = parent ? parent[node.name] ?? null : null;
        }
        var selectionForCompletion = mergedSelection;
      }
      out[responseKey] = await completeValue(
        schema, field.type, resolved,
        node.name === '__schema' || node.name === '__type'
          ? node.selectionSet : selectionForCompletion,
        ctx, fieldPath, errors,
      );
    } catch (err) {
      out[responseKey] = null;
      if (err.gqlErrors) errors.push(...err.gqlErrors.map((e) => ({ ...e, path: fieldPath })));
      else {
        errors.push(gqlError(
          err.message || String(err), fieldPath,
          err.code !== undefined ? `VAZI_${err.code}` : 'FIELD_ERROR',
        ));
      }
    }
  }
  return out;
}

/**
 * Execute a GraphQL document against VAZI.
 * Provide either `schema` (from buildGraphQLSchema) or let it be
 * generated from `rest.database()`. Returns {data, errors?}.
 */
async function executeGraphQL({ rest, schema = null, query, variables = {}, operationName = null }) {
  let document;
  try {
    document = parseGraphQL(query);
  } catch (err) {
    return { errors: [gqlError(err.message, null, 'GRAPHQL_PARSE_FAILED')] };
  }
  const operations = document.definitions.filter((d) => d.kind === 'Operation');
  const fragments = new Map(
    document.definitions.filter((d) => d.kind === 'Fragment').map((f) => [f.name, f]),
  );
  let operation;
  if (operationName) {
    operation = operations.find((op) => op.name === operationName);
    if (!operation) return { errors: [gqlError(`unknown operation "${operationName}"`)] };
  } else if (operations.length === 1) {
    operation = operations[0];
  } else {
    return { errors: [gqlError('operationName is required when the document has multiple operations')] };
  }
  if (operation.operation === 'subscription') {
    return { errors: [gqlError('subscriptions are not supported by the VAZI GraphQL layer (use the change feed: RestClient.pollChanges/subscribeChanges)', null, 'NOT_SUPPORTED')] };
  }

  const effectiveSchema = schema || buildGraphQLSchema(await rest.database());

  // Coerce variables.
  const coercedVariables = {};
  const variableErrors = [];
  for (const definition of operation.variableDefinitions) {
    let value = variables ? variables[definition.name] : undefined;
    if (value === undefined && definition.defaultValue !== undefined) {
      value = valueFromAST(definition.defaultValue, {});
    }
    if (value === undefined) {
      if (isNonNull(definition.type)) {
        variableErrors.push(gqlError(`variable "$${definition.name}" is required`, null, 'BAD_USER_INPUT'));
      }
      continue;
    }
    coercedVariables[definition.name] = coerceInput(
      effectiveSchema, definition.type, value, `variable $${definition.name}`, variableErrors,
    );
  }
  if (variableErrors.length) return { errors: variableErrors };

  const rootType = operation.operation === 'mutation'
    ? effectiveSchema.mutationType : effectiveSchema.queryType;
  if (!rootType) return { errors: [gqlError('schema has no mutation root')] };

  const validationErrors = [];
  validateSelectionSet(
    effectiveSchema, rootType, operation.selectionSet, fragments, validationErrors, new Set(),
  );
  if (validationErrors.length) return { errors: validationErrors };

  const errors = [];
  const ctx = { rest, schema: effectiveSchema, fragments, variables: coercedVariables };
  const data = await executeSelectionSet(
    effectiveSchema, rootType, {}, operation.selectionSet, ctx, [], errors,
  );
  return errors.length ? { data, errors } : { data };
}

// ---------------------------------------------------------------------------
// HTTP handler / server
// ---------------------------------------------------------------------------
function restForRequest(baseRest, req) {
  const header = req.headers && req.headers.authorization;
  if (!header) return baseRest;
  const options = {
    host: baseRest.host, port: baseRest.port,
    tlsCaPath: baseRest.tlsCaPath, tlsServerName: baseRest.tlsServerName,
    timeoutMs: baseRest.timeoutMs,
  };
  if (/^Bearer\s+/i.test(header)) {
    options.token = header.replace(/^Bearer\s+/i, '');
  } else if (/^Basic\s+/i.test(header)) {
    const decoded = Buffer.from(header.replace(/^Basic\s+/i, ''), 'base64').toString('utf8');
    const separator = decoded.indexOf(':');
    options.username = separator === -1 ? decoded : decoded.slice(0, separator);
    options.password = separator === -1 ? '' : decoded.slice(separator + 1);
  } else {
    return baseRest;
  }
  return new RestClient(options);
}

/**
 * Express-compatible (req, res) handler; also works on plain
 * node:http. The generated schema is cached and regenerated when
 * older than refreshMs (default 5s), so new tables appear without a
 * restart. handler.refresh() forces regeneration; handler.schema()
 * returns the current generated schema (or null before first load).
 */
function createGraphQLHandler({ rest, refreshMs = 5000 } = {}) {
  if (!rest) throw new Error('createGraphQLHandler requires {rest} (a RestClient)');
  let cachedSchema = null;
  let cachedAt = 0;
  async function currentSchema(force = false) {
    if (force || !cachedSchema || Date.now() - cachedAt > refreshMs) {
      cachedSchema = buildGraphQLSchema(await rest.database());
      cachedAt = Date.now();
    }
    return cachedSchema;
  }
  async function handler(req, res) {
    const send = (status, payload) => {
      const body = JSON.stringify(payload);
      res.writeHead(status, { 'Content-Type': 'application/json' });
      res.end(body);
    };
    try {
      let query;
      let variables = {};
      let operationName = null;
      if (req.method === 'GET') {
        const url = new URL(req.url, 'http://localhost');
        query = url.searchParams.get('query');
        operationName = url.searchParams.get('operationName');
        const rawVariables = url.searchParams.get('variables');
        if (rawVariables) variables = JSON.parse(rawVariables);
      } else if (req.method === 'POST') {
        const chunks = [];
        for await (const chunk of req) chunks.push(chunk);
        const text = Buffer.concat(chunks).toString('utf8');
        const contentType = String(req.headers['content-type'] || '');
        if (contentType.includes('application/graphql')) {
          query = text;
        } else {
          const body = text ? JSON.parse(text) : {};
          query = body.query;
          variables = body.variables || {};
          operationName = body.operationName || null;
        }
      } else {
        send(405, { errors: [gqlError(`method ${req.method} not allowed`, null, 'METHOD_NOT_ALLOWED')] });
        return;
      }
      if (!query || typeof query !== 'string') {
        send(400, { errors: [gqlError('request must include a GraphQL "query" string', null, 'BAD_REQUEST')] });
        return;
      }
      const schema = await currentSchema();
      const result = await executeGraphQL({
        rest: restForRequest(rest, req), schema, query, variables, operationName,
      });
      const isRequestError = result.errors && !result.data;
      send(isRequestError ? 400 : 200, result);
    } catch (err) {
      send(500, {
        errors: [gqlError(err.message || String(err), null,
          err.code !== undefined ? `VAZI_${err.code}` : 'INTERNAL_ERROR')],
      });
    }
  }
  handler.refresh = () => currentSchema(true);
  handler.schema = () => cachedSchema;
  return handler;
}

function createGraphQLServer(options = {}) {
  const handler = createGraphQLHandler(options);
  const pathName = options.path || '/graphql';
  const server = http.createServer((req, res) => {
    const url = new URL(req.url, 'http://localhost');
    if (url.pathname === pathName) {
      handler(req, res);
    } else if (url.pathname === '/health') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ status: 'ok', graphql: pathName }));
    } else {
      res.writeHead(404, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ errors: [gqlError('not found', null, 'NOT_FOUND')] }));
    }
  });
  server.graphqlHandler = handler;
  return server;
}

module.exports = {
  buildGraphQLSchema,
  printSchema,
  parseGraphQL,
  executeGraphQL,
  createGraphQLHandler,
  createGraphQLServer,
  GraphQLSyntaxError,
};
