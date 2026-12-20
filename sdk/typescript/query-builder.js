'use strict';
/** Vazi DB Phase 9: small SQL query builder (@vazi/database).
 *
 * Builds parameterized SQL (`?` placeholders) — values are never
 * interpolated into the SQL text. Identifiers are validated
 * (letters/digits/underscore, optional table.column) and operators
 * are whitelisted, so builder output is injection-safe by
 * construction. Works with both the VZP VaziClient and RestClient
 * via .execute(client).
 *
 *   const { select, insertInto, update, deleteFrom } = require('@vazi/database');
 *   const rows = await select('items').columns('id', 'label')
 *     .where('id', '>', 10).orderBy('id').limit(20).execute(client);
 */

const IDENT = /^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$/;
const OPERATORS = new Set(['=', '!=', '<>', '<', '<=', '>', '>=', 'LIKE', 'IS', 'IS NOT']);

function ident(name) {
  if (typeof name !== 'string' || !IDENT.test(name)) {
    throw new Error(`invalid identifier: ${JSON.stringify(name)}`);
  }
  return name;
}

class WhereClause {
  constructor() {
    this.conditions = [];
    this.params = [];
  }

  where(column, operator, value) {
    if (value === undefined) {
      value = operator;
      operator = '=';
    }
    const op = String(operator).toUpperCase();
    if (!OPERATORS.has(op)) throw new Error(`unsupported operator: ${operator}`);
    if (value === null && (op === '=' || op === '!=' || op === '<>')) {
      this.conditions.push(`${ident(column)} IS ${op === '=' ? '' : 'NOT '}NULL`);
      return this;
    }
    this.conditions.push(`${ident(column)} ${op} ?`);
    this.params.push(value);
    return this;
  }

  whereIn(column, values) {
    if (!Array.isArray(values) || values.length === 0) {
      throw new Error('whereIn needs a non-empty array');
    }
    this.conditions.push(`${ident(column)} IN (${values.map(() => '?').join(', ')})`);
    this.params.push(...values);
    return this;
  }

  sql() {
    return this.conditions.length ? ` WHERE ${this.conditions.join(' AND ')}` : '';
  }
}

class SelectBuilder extends WhereClause {
  constructor(table) {
    super();
    this.table = ident(table);
    this.cols = ['*'];
    this.order = null;
    this.limitValue = null;
    this.offsetValue = null;
  }

  columns(...cols) {
    this.cols = cols.flat().map((c) => (c === '*' ? '*' : ident(c)));
    return this;
  }

  orderBy(column, direction = 'ASC') {
    const dir = String(direction).toUpperCase();
    if (dir !== 'ASC' && dir !== 'DESC') throw new Error(`invalid direction: ${direction}`);
    this.order = `${ident(column)} ${dir}`;
    return this;
  }

  limit(n) {
    if (!Number.isInteger(n) || n < 0) throw new Error('limit must be a non-negative integer');
    this.limitValue = n;
    return this;
  }

  offset(n) {
    if (!Number.isInteger(n) || n < 0) throw new Error('offset must be a non-negative integer');
    this.offsetValue = n;
    return this;
  }

  build() {
    let sql = `SELECT ${this.cols.join(', ')} FROM ${this.table}${this.sql()}`;
    const params = [...this.params];
    if (this.order) sql += ` ORDER BY ${this.order}`;
    if (this.limitValue !== null) {
      sql += ' LIMIT ?';
      params.push(this.limitValue);
    }
    if (this.offsetValue !== null) {
      sql += ' OFFSET ?';
      params.push(this.offsetValue);
    }
    return { sql, params };
  }

  execute(client, revision = null) {
    const { sql, params } = this.build();
    return client.isRestClient
      ? client.query(sql, params, revision)
      : client.query(sql, params);
  }
}

class InsertBuilder {
  constructor(table) {
    this.table = ident(table);
    this.rows = [];
  }

  /** values({id:1,label:'a'}) or values([{...},{...}]) */
  values(rowOrRows) {
    const rows = Array.isArray(rowOrRows) ? rowOrRows : [rowOrRows];
    for (const row of rows) {
      if (!row || typeof row !== 'object' || Array.isArray(row)) {
        throw new Error('insert values must be objects');
      }
      this.rows.push(row);
    }
    return this;
  }

  build() {
    if (this.rows.length === 0) throw new Error('insert needs at least one row');
    const columns = Object.keys(this.rows[0]).map(ident);
    const params = [];
    const tuples = this.rows.map((row) => {
      const keys = Object.keys(row);
      if (keys.length !== columns.length || keys.some((k, i) => k !== columns[i])) {
        throw new Error('all inserted rows must have the same columns in the same order');
      }
      params.push(...columns.map((c) => row[c]));
      return `(${columns.map(() => '?').join(', ')})`;
    });
    return {
      sql: `INSERT INTO ${this.table} (${columns.join(', ')}) VALUES ${tuples.join(', ')}`,
      params,
    };
  }

  execute(client, revision = null) {
    const { sql, params } = this.build();
    return client.isRestClient
      ? client.query(sql, params, revision)
      : client.query(sql, params);
  }
}

class UpdateBuilder extends WhereClause {
  constructor(table) {
    super();
    this.table = ident(table);
    this.assignments = {};
  }

  set(values) {
    for (const [column, value] of Object.entries(values)) {
      this.assignments[ident(column)] = value;
    }
    return this;
  }

  build() {
    const columns = Object.keys(this.assignments);
    if (columns.length === 0) throw new Error('update needs at least one SET column');
    const sql = `UPDATE ${this.table} SET ${columns.map((c) => `${c} = ?`).join(', ')}${this.sql()}`;
    return { sql, params: [...columns.map((c) => this.assignments[c]), ...this.params] };
  }

  execute(client, revision = null) {
    const { sql, params } = this.build();
    return client.isRestClient
      ? client.query(sql, params, revision)
      : client.query(sql, params);
  }
}

class DeleteBuilder extends WhereClause {
  constructor(table) {
    super();
    this.table = ident(table);
  }

  build() {
    return { sql: `DELETE FROM ${this.table}${this.sql()}`, params: [...this.params] };
  }

  execute(client, revision = null) {
    const { sql, params } = this.build();
    return client.isRestClient
      ? client.query(sql, params, revision)
      : client.query(sql, params);
  }
}

const select = (table) => new SelectBuilder(table);
const insertInto = (table) => new InsertBuilder(table);
const update = (table) => new UpdateBuilder(table);
const deleteFrom = (table) => new DeleteBuilder(table);

module.exports = {
  select,
  insertInto,
  update,
  deleteFrom,
  SelectBuilder,
  InsertBuilder,
  UpdateBuilder,
  DeleteBuilder,
};
