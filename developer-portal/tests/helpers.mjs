// Shared harness: spawn the real vazi-server binary on ephemeral ports
// with a temp data dir, wait for /v1/health, mint an admin API token.
import { spawn } from "node:child_process";
import { mkdtempSync, rmSync, existsSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import net from "node:net";

const root = join(dirname(fileURLToPath(import.meta.url)), "..", "..");
export const SERVER_BIN =
  process.env.VAZI_SERVER_BIN || join(root, "target", "debug", "vazi-server");

function freePort() {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.listen(0, "127.0.0.1", () => {
      const port = srv.address().port;
      srv.close(() => resolve(port));
    });
    srv.on("error", reject);
  });
}

export async function startServer() {
  if (!existsSync(SERVER_BIN)) {
    throw new Error(
      `vazi-server binary not found at ${SERVER_BIN} — run: cargo build -p vazi-server (or set VAZI_SERVER_BIN)`);
  }
  const httpPort = await freePort();
  const evpPort = await freePort();
  const dataDir = mkdtempSync(join(tmpdir(), "vazi-web-test-"));
  const child = spawn(SERVER_BIN, [
    "--host", "127.0.0.1", "--port", String(evpPort),
    "--http-port", String(httpPort), "--data-dir", dataDir,
    "--database", "vazi_web_test", "--rate-limit", "0",
  ], {
    env: { ...process.env, VAZI_ADMIN_PASSWORD: "web-test-admin-password",
           VAZI_PBKDF2_ITERATIONS: "1000" },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let log = "";
  child.stdout.on("data", (d) => { log += d; });
  child.stderr.on("data", (d) => { log += d; });
  const base = `http://127.0.0.1:${httpPort}`;
  const deadline = Date.now() + 15000;
  for (;;) {
    try {
      const res = await fetch(`${base}/v1/health`);
      if (res.ok) break;
    } catch {}
    if (Date.now() > deadline) {
      child.kill("SIGKILL");
      throw new Error(`server did not start. log:\n${log}`);
    }
    await new Promise((r) => setTimeout(r, 100));
  }
  const basic = "Basic " + Buffer.from("admin:web-test-admin-password").toString("base64");
  const tokenRes = await fetch(`${base}/v1/admin/tokens`, {
    method: "POST",
    headers: { "Content-Type": "application/json", Authorization: basic },
    body: JSON.stringify({ name: "web-test", role: "admin" }),
  });
  if (!tokenRes.ok) throw new Error(`token create failed: ${tokenRes.status}`);
  const { token } = await tokenRes.json();

  async function api(method, path, body, auth = `Bearer ${token}`) {
    const res = await fetch(base + path, {
      method,
      headers: { "Content-Type": "application/json",
                 ...(auth ? { Authorization: auth } : {}) },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    const data = await res.json().catch(() => ({}));
    return { status: res.status, data, headers: res.headers };
  }
  async function query(sql, revision) {
    const body = { sql };
    if (revision) body.revision = revision;
    const { status, data } = await api("POST", "/v1/query", body);
    if (status !== 200) throw new Error(`query failed ${status}: ${JSON.stringify(data)} sql=${sql}`);
    return data;
  }
  return {
    base, token, basic, api, query, dataDir,
    async stop() {
      child.kill("SIGTERM");
      await Promise.race([
        new Promise((r) => child.on("exit", r)),
        new Promise((r) => setTimeout(r, 3000)),
      ]);
      child.kill("SIGKILL");
      rmSync(dataDir, { recursive: true, force: true });
    },
  };
}
