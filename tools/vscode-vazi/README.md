# Vazi DB VS Code extension — UNTESTED

> **Status: UNTESTED.** No VS Code exists on the build machine, so
> this extension has never been loaded or packaged. The commands
> only shell out to the tested `vazi` CLI; the grammar/snippets are
> declarative JSON (syntax-checked as JSON only).

Features: VAZI SQL syntax highlighting (`.vazi.sql`, `.evsql`),
snippets (create table, parameterized insert/select, transaction,
migration manifest), and commands: Run Query, Schema List/Diff,
Generate Types, Migration Check, Import Plan, Validate vazi.yaml.
Settings: `vazi.cliPath`, `vazi.dataDir`, `vazi.host`,
`vazi.port`, `vazi.username` (password via `VAZI_PASSWORD` env).

Try it (on a machine with VS Code):

```bash
code --extensionDevelopmentPath=tools/vscode-vazi
```
