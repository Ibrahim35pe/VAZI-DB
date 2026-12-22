# Vazi DB — Examples index

> **بالعربية باختصار:** أمثلة حقيقية شغالة: لعبة كاملة بياناتها في Vazi،
> وبداية سريعة موقوتة، وأمثلة مكتبات وتكاملات أطر. كل مثال يتصل بسيرفر
> حقيقي، من غير بيانات وهمية.

Every example talks to a real Vazi server with real data — no mocks.
Start a server first (see [../INSTALL.md](../INSTALL.md)):

```bash
VAZI_ADMIN_PASSWORD=… ./dist/vazi server start --data-dir ./data --detach
# VZP on :7654, REST/WS/Portal/Studio on :7655
```

## Start here

| Example | What it proves | Run |
|---|---|---|
| One-command demo | Two schema versions on one dataset, seeded and printed | `./dist/vazi demo` |
| `examples/quickstart-timed/` | Fresh directory → server → table → SDK rows → least-privilege app user → next revision → GraphQL, timed per step | `node examples/quickstart-timed/run.js` |
| `examples/demo-game/` | صيّاد النجوم (Star Hunter): playable Arabic RTL web game — players, scores, leaderboard and achievements in Vazi — plus live V1→V2 schema evolution while an old client keeps working | `bash examples/demo-game/run.sh` |

The demo game was built the way an outside developer would build on
Vazi, through the official TypeScript SDK.

## SDK examples

| Example | Shows |
|---|---|
| `examples/rust/` | Connection pool + query builder + WebSocket change feed |
| `examples/typescript/` | Connection pool + query builder + WebSocket change feed |
| `examples/python/` | Connection pool + query builder + WebSocket change feed |

Environment: `VAZI_HOST` (127.0.0.1), `VAZI_PORT` (7654),
`VAZI_HTTP_PORT` (7655), `VAZI_USER` (admin), `VAZI_PASSWORD`,
`VAZI_TOKEN` (change feed; create with
`vazi token create <data-dir> example admin`). See
[INTEGRATIONS.md](INTEGRATIONS.md) for the full integration list.

## Framework and ORM integrations

Tested with real packages against a live server:

- TypeScript (`integrations/typescript/`): Express, Fastify, Drizzle,
  GraphQL layer, Prisma schema generator + runtime adapter
  (see `integrations/typescript/PRISMA.md`).
- Python (`integrations/python/`): SQLAlchemy dialect, Django backend,
  FastAPI, Flask, DB-API 2.0 module.

## Guided walkthroughs in the docs

- [MIGRATION_EXAMPLES.md](MIGRATION_EXAMPLES.md) — migration manifests
  and lifecycle walkthroughs.
- [SCHEMA_EVOLUTION.md](SCHEMA_EVOLUTION.md) — revisions, identity,
  transforms, with a rename walkthrough.
- [EVOLUTION_FABRIC.md](EVOLUTION_FABRIC.md) — Fabric/Gate/Twin/
  Coordinator CLI walkthroughs.
- [MEDIA_STORAGE.md](MEDIA_STORAGE.md) — storing images/audio/video,
  including 128 MiB values.
- [REPLICATION.md](REPLICATION.md) / [CONSENSUS_HA.md](CONSENSUS_HA.md)
  — standby + failover and Raft consensus.
- README "Connect from code" — Rust/TypeScript/Python/REST/GraphQL
  connection snippets.

## Scaffolding your own project

```bash
vazi init my-app --language typescript --framework express
vazi generate types <db-dir> --lang typescript   # types preserving FieldIds
vazi generate client <db-dir> --lang python
```

Code generation preserves field identity and semantic types, so
generated code evolves with the schema instead of breaking on renames.
See [DEVELOPER_TOOLS.md](DEVELOPER_TOOLS.md).
