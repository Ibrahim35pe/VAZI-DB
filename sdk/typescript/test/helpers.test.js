'use strict';
/** Pure-unit tests for SDK helpers (Phase E): no server needed. */
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { rowsAsObjects, decimal, money } = require('../index.js');

test('rowsAsObjects zips columns and converts bigint JSON-safely', () => {
  const result = {
    columns: ['name', 'score', 'points', 'big', 'note'],
    rows: [
      ['سارة', 1250n, decimal('12.50'), 9007199254740993n, null],
      ['عمر', 980n, money(980n, 'EGP'), -5n, 'x'],
    ],
    rowsAffected: 2,
    message: '',
    pinnedRevision: 3,
  };
  const objects = rowsAsObjects(result);
  assert.equal(objects[0].name, 'سارة');
  assert.equal(objects[0].score, 1250);
  assert.equal(objects[0].points.value, '12.50');
  assert.equal(objects[0].points.scaled, 1250);
  assert.equal(objects[0].big, '9007199254740993');
  assert.equal(objects[0].note, null);
  assert.equal(objects[1].points.minor, 980);
  assert.doesNotThrow(() => JSON.stringify(objects));
  assert.deepEqual(rowsAsObjects({ columns: [], rows: [] }), []);
});
