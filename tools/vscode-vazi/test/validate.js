'use strict';
/** Phase C validation for the VS Code extension — as far as possible
 * without a VS Code host:
 *  1. manifest/grammar/snippets/language-configuration JSON parses;
 *  2. contributed paths exist; command ids in package.json match the
 *     registerCommand calls in extension.js;
 *  3. grammar regexes compile (JS RegExp approximation of Oniguruma);
 *  4. extension.js activates against a mock `vscode` module, registers
 *     every command, and a command invocation builds the expected CLI
 *     line in a mock terminal.
 * NOT covered: real VS Code host loading/rendering (no VS Code here).
 * Packaging validation: `npx @vscode/vsce package` (run in Phase C).
 */
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const Module = require('node:module');

const root = path.join(__dirname, '..');
const manifest = JSON.parse(fs.readFileSync(path.join(root, 'package.json'), 'utf8'));
assert.equal(manifest.engines.vscode, '^1.85.0');
assert.ok(fs.existsSync(path.join(root, manifest.main)), 'main exists');
for (const lang of manifest.contributes.languages) {
  assert.ok(fs.existsSync(path.join(root, lang.configuration)), 'language config exists');
  JSON.parse(fs.readFileSync(path.join(root, lang.configuration), 'utf8'));
}
for (const grammar of manifest.contributes.grammars) {
  const file = path.join(root, grammar.path);
  assert.ok(fs.existsSync(file), 'grammar exists');
  const tm = JSON.parse(fs.readFileSync(file, 'utf8'));
  assert.equal(tm.scopeName, grammar.scopeName);
  let regexes = 0;
  const walk = (node) => {
    if (Array.isArray(node)) return node.forEach(walk);
    if (node && typeof node === 'object') {
      for (const [key, value] of Object.entries(node)) {
        if (['match', 'begin', 'end'].includes(key) && typeof value === 'string') {
          // Oniguruma-only constructs JS cannot compile are reported,
          // not silently skipped.
          // (?i) is valid Oniguruma (VS Code's engine) but not JS:
          // translate the inline flag for this approximation.
          const jsPattern = value.replace(/^\(\?i\)/, '');
          const flags = value.startsWith('(?i)') ? 'i' : '';
          try { new RegExp(jsPattern, flags); regexes += 1; } catch (err) {
            throw new Error(`grammar regex does not compile: ${value} (${err.message})`);
          }
        } else walk(value);
      }
    }
  };
  walk(tm);
  assert.ok(regexes > 0, 'grammar has patterns');
  console.log(`grammar: ${regexes} regexes compile`);
}
for (const snippet of manifest.contributes.snippets) {
  const file = path.join(root, snippet.path);
  assert.ok(fs.existsSync(file), 'snippets exist');
  const snippets = JSON.parse(fs.readFileSync(file, 'utf8'));
  assert.ok(Object.keys(snippets).length > 0);
  console.log(`snippets: ${Object.keys(snippets).length} defined`);
}

// Mock vscode module + activation.
const registered = new Map();
const terminalLines = [];
const mockVscode = {
  workspace: {
    getConfiguration: () => ({
      get: (key, fallback) => ({
        cliPath: 'vazi', dataDir: './vazi-data', host: '127.0.0.1',
        port: 7654, username: 'admin',
      }[key] ?? fallback),
    }),
  },
  window: {
    activeTextEditor: {
      selection: { isEmpty: false },
      document: { getText: () => 'SELECT 1', fileName: '/tmp/q.evsql' },
    },
    createTerminal: () => ({
      show() {},
      sendText: (line) => terminalLines.push(line),
    }),
    showErrorMessage: (msg) => { throw new Error(msg); },
    showInformationMessage: () => {},
    showInputBox: async () => undefined,
  },
  commands: {
    registerCommand: (id, fn) => { registered.set(id, fn); return { dispose() {} }; },
  },
};
const originalLoad = Module._load;
Module._load = function (request, ...rest) {
  if (request === 'vscode') return mockVscode;
  return originalLoad.call(this, request, ...rest);
};
const extension = require(path.join(root, 'extension.js'));
const context = { subscriptions: [] };
extension.activate(context);
const manifestCommands = manifest.contributes.commands.map((c) => c.command).sort();
assert.deepEqual([...registered.keys()].sort(), manifestCommands,
  'registered commands match manifest');
console.log(`commands: ${manifestCommands.length} registered, match manifest`);

(async () => {
  await registered.get('vazi.query')();
  assert.ok(terminalLines.some((line) => line.includes('SELECT 1')),
    `query command builds CLI line: ${terminalLines}`);
  console.log(`vazi.query terminal line: ${terminalLines[0]}`);
  if (typeof extension.deactivate === 'function') extension.deactivate();
  console.log('VSCODE EXTENSION VALIDATION: PASS (no real VS Code host)');
})().catch((err) => { console.error(err); process.exit(1); });
