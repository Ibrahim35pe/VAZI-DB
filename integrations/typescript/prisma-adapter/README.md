# @vazi/prisma-adapter

Vazi DB Prisma driver adapter (runtime): implements the Prisma SQL
driver-adapter contract (`@prisma/driver-adapter-utils` shape) over
the VAZI REST API via `@vazi/database`.

**Status: private, NOT PUBLISHED, and not yet verified through a real
Prisma Client** (Prisma is not installed in this repo). It is tested
against a real `vazi-server` through the adapter's public interface.
Full honest breakdown — what is tested here vs what needs CI with
Prisma installed: see [`../PRISMA.md`](../PRISMA.md).

```js
const { PrismaClient } = require('@prisma/client');
const { PrismaVazi } = require('@vazi/prisma-adapter');

const adapter = new PrismaVazi({
  host: '127.0.0.1', port: 7655, // VAZI HTTP port
  username: 'admin', password: process.env.VAZI_PASSWORD,
});
const prisma = new PrismaClient({ adapter });
```

Tests: `node --test test/*.test.js` (spawns `target/debug/vazi-server`,
or `$VAZI_SERVER_BIN`).
