"""Real-browser test (Phase C): headless Chrome loads the Developer
Portal (Playground + API Explorer) and VAZI Studio from a running
vazi-server, drives them through the DevTools protocol, asserts on
the rendered DOM, and saves screenshots as evidence.

Stdlib only (own minimal RFC6455 client for CDP). Usage:

  VAZI_BROWSER_BASE=http://127.0.0.1:7655 VAZI_TOKEN=vazi_… \
    python3 tests/browser/browser_test.py [--out docs/evidence/phase-c-browser]

The server must already be running with an admin token; the test
seeds/uses the playground sandbox table through the UI itself.
"""
import argparse
import base64
import hashlib
import json
import os
import socket
import struct
import subprocess
import sys
import time
import urllib.request

CHROME = os.environ.get("CHROME_BIN", "/opt/meta-chromium/chrome")


class CdpWs:
    """Minimal RFC6455 client sufficient for Chrome DevTools."""

    def __init__(self, url):
        assert url.startswith("ws://")
        rest = url[5:]
        hostport, _, path = rest.partition("/")
        host, _, port = hostport.partition(":")
        self.sock = socket.create_connection((host, int(port)), timeout=15)
        key = base64.b64encode(os.urandom(16)).decode()
        self.sock.sendall((
            f"GET /{path} HTTP/1.1\r\nHost: {hostport}\r\n"
            "Upgrade: websocket\r\nConnection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n"
        ).encode())
        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise ConnectionError("CDP handshake closed")
            buf += chunk
        head, _, self._buf = buf.partition(b"\r\n\r\n")
        if b" 101 " not in head.split(b"\r\n")[0]:
            raise ConnectionError(f"CDP handshake failed: {head[:200]!r}")
        self._id = 0

    def _send(self, payload: bytes):
        mask = os.urandom(4)
        header = bytearray([0x81])
        n = len(payload)
        if n < 126:
            header.append(0x80 | n)
        elif n < 65536:
            header.append(0x80 | 126)
            header += struct.pack(">H", n)
        else:
            header.append(0x80 | 127)
            header += struct.pack(">Q", n)
        header += mask
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        self.sock.sendall(bytes(header) + masked)

    def _recv_exact(self, n):
        while len(self._buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("CDP socket closed")
            self._buf += chunk
        out, self._buf = self._buf[:n], self._buf[n:]
        return out

    def _recv_msg(self):
        payload = b""
        while True:
            b0, b1 = self._recv_exact(2)
            fin, opcode = b0 & 0x80, b0 & 0x0F
            length = b1 & 0x7F
            if length == 126:
                length = struct.unpack(">H", self._recv_exact(2))[0]
            elif length == 127:
                length = struct.unpack(">Q", self._recv_exact(8))[0]
            data = self._recv_exact(length) if length else b""
            if opcode == 0x9:  # ping -> pong
                continue
            payload += data
            if fin:
                return payload

    def call(self, method, **params):
        self._id += 1
        msg_id = self._id
        self._send(json.dumps(
            {"id": msg_id, "method": method, "params": params}).encode())
        while True:
            msg = json.loads(self._recv_msg())
            if msg.get("id") == msg_id:
                if "error" in msg:
                    raise RuntimeError(f"{method}: {msg['error']}")
                return msg.get("result", {})

    def eval(self, expression):
        result = self.call(
            "Runtime.evaluate", expression=expression,
            awaitPromise=True, returnByValue=True)
        if "exceptionDetails" in result:
            raise RuntimeError(
                f"JS error: {result['exceptionDetails'].get('text')} "
                f"in {expression[:120]}")
        return result["result"].get("value")


def wait_for(cdp, expression, timeout=15.0, what="condition"):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if cdp.eval(expression):
            return
        time.sleep(0.2)
    raise AssertionError(f"timed out waiting for {what}: {expression}")


def screenshot(cdp, path):
    shot = cdp.call("Page.captureScreenshot", format="png")
    with open(path, "wb") as fh:
        fh.write(base64.b64decode(shot["data"]))
    print(f"screenshot: {path} ({os.path.getsize(path)} bytes)")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default="docs/evidence/phase-c-browser")
    args = parser.parse_args()
    base = os.environ.get("VAZI_BROWSER_BASE", "http://127.0.0.1:7655")
    token = os.environ.get("VAZI_TOKEN", "")
    if not token:
        sys.exit("VAZI_TOKEN (admin) is required")
    os.makedirs(args.out, exist_ok=True)
    version = subprocess.run(
        [CHROME, "--version"], capture_output=True, text=True).stdout.strip()
    print(f"chrome: {version}")
    print(f"base: {base}")

    proc = subprocess.Popen(
        [CHROME, "--headless=new", "--disable-gpu", "--no-sandbox",
         "--remote-debugging-port=0", "--window-size=1280,900",
         "--user-data-dir=" + os.path.abspath(
             os.path.join(args.out, ".chrome-profile")),
         "about:blank"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        ws_url = None
        for line in proc.stdout:
            if "DevTools listening on" in line:
                ws_url = line.split("on", 1)[1].strip()
                break
        if not ws_url:
            sys.exit("chrome did not report a DevTools endpoint")
        # Browser-level WS -> create a target/page session.
        browser = CdpWs(ws_url)
        target = browser.call("Target.createTarget", url="about:blank")
        session = browser.call(
            "Target.attachToTarget", targetId=target["targetId"], flatten=True)
        session_id = session["sessionId"]

        class Page(CdpWs):
            pass

        page = browser  # same socket, sessionId routing below

        def call(method, **params):
            page._id += 1
            msg_id = page._id
            page._send(json.dumps({
                "id": msg_id, "method": method, "params": params,
                "sessionId": session_id}).encode())
            while True:
                msg = json.loads(page._recv_msg())
                if msg.get("id") == msg_id:
                    if "error" in msg:
                        raise RuntimeError(f"{method}: {msg['error']}")
                    return msg.get("result", {})

        page.call = call  # type: ignore[method-assign]
        page.call("Page.enable")
        page.call("Runtime.enable")

        def goto(url):
            page.call("Page.navigate", url=url)
            wait_for(page, "document.readyState === 'complete'",
                     what=f"load {url}")
            time.sleep(0.5)

        checks = []

        def check(name, condition):
            checks.append((name, bool(condition)))
            print(f"{'PASS' if condition else 'FAIL'}: {name}")
            if not condition:
                raise AssertionError(name)

        # --- Playground: real query through the UI -------------------
        goto(f"{base}/portal/playground.html")
        page.eval(
            f"document.getElementById('token').value = {json.dumps(token)};"
            "document.getElementById('token').dispatchEvent(new Event('change'));")
        wait_for(page,
                 "document.getElementById('connStatus').textContent.includes('connected')",
                 what="playground connected status")
        check("playground shows connected to live server", True)
        page.eval("document.getElementById('setupBtn').click()")
        wait_for(page,
                 "document.getElementById('result').textContent.includes('Ibrahim')",
                 what="playground sample data rendered")
        result_text = page.eval(
            "document.getElementById('result').textContent")
        check("playground setup rendered Ibrahim/Cairo rows",
              "Ibrahim" in result_text and "Cairo" in result_text)
        check("playground rendered money value",
              "1500.5" in result_text or "1500.50" in result_text)
        page.eval(
            "document.getElementById('sql').value = " + json.dumps(
                "SELECT name, balance FROM playground_users "
                "WHERE city = 'Cairo' ORDER BY balance DESC") + ";"
            "document.getElementById('runBtn').click();")
        wait_for(page,
                 "document.getElementById('result').textContent.includes('Omar')",
                 what="playground custom query result")
        check("playground custom SQL executed on live server", True)
        screenshot(page, os.path.join(args.out, "playground.png"))

        # --- API Explorer: try-it against live endpoints -------------
        goto(f"{base}/portal/api-explorer.html")
        page.eval(
            f"document.getElementById('token').value = {json.dumps(token)};"
            "document.getElementById('token').dispatchEvent(new Event('change'));")
        options = page.eval(
            "document.getElementById('endpoint').options.length")
        check(f"api explorer catalogue has {options} endpoints", options >= 10)
        page.eval("document.getElementById('send').click()")  # GET /v1/health
        wait_for(page,
                 "document.getElementById('response').textContent.includes('active_revision')",
                 what="api explorer health response")
        status = page.eval("document.getElementById('status').textContent")
        check(f"api explorer health try-it ({status})", "200" in status)
        page.eval(
            "const sel = document.getElementById('endpoint');"
            "sel.value = '2'; sel.dispatchEvent(new Event('change'));"
            "document.getElementById('send').click();")  # POST /v1/query
        wait_for(page,
                 "document.getElementById('response').textContent.includes('\"one\"')",
                 what="api explorer query response")
        check("api explorer POST /v1/query try-it", True)
        screenshot(page, os.path.join(args.out, "api-explorer.png"))

        # --- Studio: login + live overview/schema/query --------------
        goto(f"{base}/studio/")
        page.eval(
            f"document.getElementById('token').value = {json.dumps(token)};"
            "document.getElementById('loginBtn').click();")
        wait_for(page,
                 "!document.getElementById('app').hidden && "
                 "document.getElementById('overviewCards').textContent.includes('active revision')",
                 what="studio overview after login")
        overview = page.eval(
            "document.getElementById('overviewCards').textContent")
        check("studio overview shows live metrics",
              "queries total" in overview and "change seq" in overview)
        screenshot(page, os.path.join(args.out, "studio-overview.png"))
        page.eval(
            "document.querySelector('[data-tab=\"schema\"]').click()")
        wait_for(page,
                 "document.getElementById('schemaTables').textContent.includes('playground_users')",
                 what="studio schema explorer live table")
        check("studio schema explorer shows live table", True)
        screenshot(page, os.path.join(args.out, "studio-schema.png"))
        page.eval(
            "document.querySelector('[data-tab=\"query\"]').click();"
            "document.getElementById('sql').value = " + json.dumps(
                "SELECT COUNT(*) AS n FROM playground_users") + ";"
            "document.getElementById('runBtn').click();")
        wait_for(page,
                 "document.getElementById('queryResult').textContent.includes('3')",
                 what="studio query result")
        check("studio query workspace executed live SQL", True)
        screenshot(page, os.path.join(args.out, "studio-query.png"))

        passed = sum(1 for _, ok in checks if ok)
        print(f"\nBROWSER TEST: {passed}/{len(checks)} checks passed")
        with open(os.path.join(args.out, "RESULT.md"), "w") as fh:
            fh.write(
                "# Phase C real-browser evidence\n\n"
                f"- Chrome: {version} (headless, CDP-driven)\n"
                f"- Server: {base} (real vazi-server, admin token)\n"
                f"- Date: {time.strftime('%Y-%m-%d %H:%M %Z')}\n"
                f"- Checks: {passed}/{len(checks)} passed\n\n"
                + "\n".join(
                    f"- {'PASS' if ok else 'FAIL'}: {name}"
                    for name, ok in checks)
                + "\n\nScreenshots: playground.png, api-explorer.png, "
                  "studio-overview.png, studio-schema.png, studio-query.png\n"
                  "Reproduce: `VAZI_BROWSER_BASE=<base> VAZI_TOKEN=<admin> "
                  "python3 tests/browser/browser_test.py`\n")
        return 0
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


if __name__ == "__main__":
    sys.exit(main())
