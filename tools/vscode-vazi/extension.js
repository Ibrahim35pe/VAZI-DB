// Phase C: manifest/grammar/snippets validated, activation + command
// registration tested against a mock vscode module
// (test/validate.js), and `vsce package` succeeds. Still NOT loaded
// in a real VS Code host (none on the build machine) — verify with
// `code --extensionDevelopmentPath=tools/vscode-vazi`.
'use strict';

const vscode = require('vscode');

function config() {
  return vscode.workspace.getConfiguration('vazi');
}

function runInTerminal(title, commandLine) {
  const terminal = vscode.window.createTerminal({ name: title });
  terminal.show();
  terminal.sendText(commandLine);
}

function shellQuote(value) {
  return "'" + String(value).replace(/'/g, "'\\''") + "'";
}

function activate(context) {
  const cli = () => config().get('cliPath', 'vazi');
  const dataDir = () => config().get('dataDir', './vazi-data');

  context.subscriptions.push(
    vscode.commands.registerCommand('vazi.query', async () => {
      const editor = vscode.window.activeTextEditor;
      const selection = editor && !editor.selection.isEmpty
        ? editor.document.getText(editor.selection)
        : editor
          ? editor.document.getText()
          : '';
      const sql = selection.trim()
        || await vscode.window.showInputBox({ prompt: 'VAZI SQL query' });
      if (!sql) return;
      const host = config().get('host', '127.0.0.1');
      const port = config().get('port', 7654);
      const user = config().get('username', 'admin');
      // Password comes from the VAZI_PASSWORD environment variable.
      runInTerminal('VAZI query',
        `${shellQuote(cli())} query --host ${shellQuote(host)} --port ${port} ` +
        `--user ${shellQuote(user)} ${shellQuote(sql)}`);
    }),

    vscode.commands.registerCommand('vazi.schemaList', () => {
      runInTerminal('VAZI schema',
        `${shellQuote(cli())} schema list ${shellQuote(dataDir())}`);
    }),

    vscode.commands.registerCommand('vazi.schemaDiff', async () => {
      const from = await vscode.window.showInputBox({ prompt: 'From revision' });
      if (!from) return;
      const to = await vscode.window.showInputBox({ prompt: 'To revision' });
      if (!to) return;
      runInTerminal('VAZI schema diff',
        `${shellQuote(cli())} schema diff ${shellQuote(dataDir())} ` +
        `${shellQuote(from)} ${shellQuote(to)}`);
    }),

    vscode.commands.registerCommand('vazi.generateTypes', async () => {
      const lang = await vscode.window.showQuickPick(
        ['typescript', 'rust', 'python', 'go', 'java', 'kotlin', 'php',
         'csharp', 'swift', 'dart'],
        { placeHolder: 'Generate types for language' });
      if (!lang) return;
      runInTerminal('VAZI generate types',
        `${shellQuote(cli())} generate types ${shellQuote(dataDir())} ` +
        `--lang ${shellQuote(lang)}`);
    }),

    vscode.commands.registerCommand('vazi.migrationCheck', () => {
      runInTerminal('VAZI migration check',
        `${shellQuote(cli())} migration check ${shellQuote(dataDir())}`);
    }),

    vscode.commands.registerCommand('vazi.importPlan', () => {
      const editor = vscode.window.activeTextEditor;
      if (!editor) return;
      runInTerminal('VAZI import plan',
        `${shellQuote(cli())} import plan ` +
        shellQuote(editor.document.fileName));
    }),

    vscode.commands.registerCommand('vazi.configValidate', () => {
      runInTerminal('VAZI config',
        `${shellQuote(cli())} config validate vazi.yaml`);
    })
  );
}

function deactivate() {}

module.exports = { activate, deactivate };
