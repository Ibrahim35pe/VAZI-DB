#!/usr/bin/env python3
"""Local tests for tools/fault-proxy/fault_proxy.py (Phase 3, WP-8).

These tests run the real proxy as a separate process in front of a
real TCP echo server process and drive faults through the proxy's
control protocol: passthrough, injected latency, TCP cut (existing
connection killed + new connections refused), heal/reconnect,
blackhole freeze + resume, drop fault, upstream down -> up
reconnect, and per-link selectivity with two forwards (cutting one
link must not disturb the other -- the property partition tests rely
on).

Scope honesty: everything here is loopback on one machine.  Passing
these tests proves the proxy tool works; it proves nothing about
multi-host behaviour.  See docs/MULTI_HOST_TEST_PLAN.md.

Run:  python3 -m unittest discover -s tests/fault_proxy -v
  or: python3 tests/fault_proxy/test_fault_proxy.py
"""

import json
import os
import socket
import subprocess
import sys
import time
import unittest

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
PROXY = os.path.join(REPO, "tools", "fault-proxy", "fault_proxy.py")

ECHO_SERVER = r"""
import socket, sys, threading
port = int(sys.argv[1])
srv = socket.socket()
srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
srv.bind(("127.0.0.1", port))
srv.listen(64)
print("READY", flush=True)
def handle(conn):
    try:
        while True:
            data = conn.recv(65536)
            if not data:
                return
            conn.sendall(data)
    except OSError:
        pass
    finally:
        conn.close()
while True:
    conn, _ = srv.accept()
    threading.Thread(target=handle, args=(conn,), daemon=True).start()
"""


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def recv_exact(sock, n, timeout=5.0):
    sock.settimeout(timeout)
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError(f"EOF after {len(buf)}/{n} bytes")
        buf += chunk
    return buf


def echo_roundtrip(port, payload=b"ping", timeout=5.0):
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as s:
        s.sendall(payload)
        return recv_exact(s, len(payload), timeout)


class FaultProxyTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.echo_port = free_port()
        cls.echo2_port = free_port()
        cls.link_a_port = free_port()   # -> echo
        cls.link_b_port = free_port()   # -> echo2
        cls.dead_target_port = free_port()  # nothing listens (yet)
        cls.link_c_port = free_port()   # -> dead target
        cls.control_port = free_port()

        cls.echo = cls._spawn_echo(cls.echo_port)
        cls.echo2 = cls._spawn_echo(cls.echo2_port)
        cls.proxy = subprocess.Popen(
            [sys.executable, PROXY, "serve",
             "--forward", f"a=127.0.0.1:{cls.link_a_port}>127.0.0.1:{cls.echo_port}",
             "--forward", f"b=127.0.0.1:{cls.link_b_port}>127.0.0.1:{cls.echo2_port}",
             "--forward", f"c=127.0.0.1:{cls.link_c_port}>127.0.0.1:{cls.dead_target_port}",
             "--control", f"127.0.0.1:{cls.control_port}"],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        line = cls.proxy.stdout.readline()
        if line.strip() != "READY":
            raise RuntimeError(f"proxy did not start: {line!r} "
                               f"{cls.proxy.stderr.read()}")
        cls.ctl("ping")

    @classmethod
    def _spawn_echo(cls, port):
        proc = subprocess.Popen(
            [sys.executable, "-c", ECHO_SERVER, str(port)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        if proc.stdout.readline().strip() != "READY":
            raise RuntimeError("echo server did not start")
        return proc

    @classmethod
    def tearDownClass(cls):
        try:
            cls.ctl("quit")
            cls.proxy.wait(timeout=5)
        except Exception:
            cls.proxy.kill()
        for proc in (cls.echo, cls.echo2):
            proc.kill()
            proc.wait(timeout=5)
            proc.stdout.close()
            proc.stderr.close()
        cls.proxy.stdout.close()
        cls.proxy.stderr.close()

    @classmethod
    def ctl(cls, command):
        with socket.create_connection(("127.0.0.1", cls.control_port),
                                      timeout=5) as s:
            s.sendall((command + "\n").encode())
            buf = b""
            while b"\n" not in buf:
                chunk = s.recv(65536)
                if not chunk:
                    break
                buf += chunk
        reply = buf.decode().strip()
        if not reply.startswith("OK"):
            raise AssertionError(f"ctl {command!r} -> {reply!r}")
        return reply

    def setUp(self):
        self.ctl("heal-all")

    def stats(self, name):
        return json.loads(self.ctl(f"stats {name}")[3:])

    # ---- tests ------------------------------------------------------

    def test_passthrough_and_stats(self):
        payload = b"x" * 100_000  # larger than one recv chunk
        self.assertEqual(echo_roundtrip(self.link_a_port, payload), payload)
        st = self.stats("a")
        self.assertEqual(st["mode"], "pass")
        self.assertGreaterEqual(st["bytes_client_to_target"], len(payload))
        self.assertGreaterEqual(st["bytes_target_to_client"], len(payload))
        self.assertGreaterEqual(st["conns_total"], 1)

    def test_injected_latency(self):
        base_start = time.monotonic()
        echo_roundtrip(self.link_a_port)
        baseline = time.monotonic() - base_start

        self.ctl("latency a 150")
        start = time.monotonic()
        echo_roundtrip(self.link_a_port)
        slowed = time.monotonic() - start
        # 150ms one-way each direction => >= ~300ms round trip.
        self.assertGreaterEqual(slowed, 0.28)
        self.assertLess(slowed, 3.0)
        self.assertGreater(slowed, baseline + 0.2)

        self.ctl("heal a")
        start = time.monotonic()
        echo_roundtrip(self.link_a_port)
        self.assertLess(time.monotonic() - start, 0.28)

    def test_cut_kills_existing_refuses_new_then_heal_reconnects(self):
        conn = socket.create_connection(("127.0.0.1", self.link_a_port),
                                        timeout=5)
        try:
            conn.sendall(b"before")
            self.assertEqual(recv_exact(conn, 6), b"before")

            self.ctl("cut a")
            # Existing connection must die (RST or EOF), not hang.
            conn.settimeout(3)
            try:
                conn.sendall(b"after")
                data = conn.recv(64)
                self.assertEqual(data, b"", "cut connection still delivered")
            except (ConnectionResetError, BrokenPipeError):
                pass
            # New connections must not reach the echo server.
            with self.assertRaises((ConnectionError, OSError)):
                echo_roundtrip(self.link_a_port, b"nope", timeout=3)
            st = self.stats("a")
            self.assertEqual(st["mode"], "cut")
            self.assertGreaterEqual(st["cuts"], 1)
            self.assertGreaterEqual(st["conns_refused_cut"], 1)
        finally:
            conn.close()

        self.ctl("heal a")
        self.assertEqual(echo_roundtrip(self.link_a_port, b"back"), b"back")

    def test_blackhole_freezes_then_heal_resumes(self):
        conn = socket.create_connection(("127.0.0.1", self.link_a_port),
                                        timeout=5)
        try:
            conn.sendall(b"one")
            self.assertEqual(recv_exact(conn, 3), b"one")

            self.ctl("mode a blackhole")
            conn.sendall(b"two")
            conn.settimeout(0.6)
            with self.assertRaises(socket.timeout):
                conn.recv(64)

            self.ctl("heal a")
            self.assertEqual(recv_exact(conn, 3, timeout=3), b"two")
        finally:
            conn.close()

    def test_blackhole_holds_new_connection_until_heal(self):
        self.ctl("mode a blackhole")
        conn = socket.create_connection(("127.0.0.1", self.link_a_port),
                                        timeout=5)
        try:
            conn.sendall(b"held")
            conn.settimeout(0.6)
            with self.assertRaises(socket.timeout):
                conn.recv(64)
            self.assertGreaterEqual(
                self.stats("a")["conns_held_blackhole"], 1)
            self.ctl("heal a")
            self.assertEqual(recv_exact(conn, 4, timeout=3), b"held")
        finally:
            conn.close()

    def test_drop_rate_kills_connection(self):
        self.ctl("drop-rate a 1.0")
        self.ctl("mode a drop")
        with self.assertRaises((ConnectionError, OSError)):
            echo_roundtrip(self.link_a_port, b"drop-me", timeout=3)
        self.assertGreaterEqual(self.stats("a")["chunks_dropped_kill"], 1)
        self.ctl("heal a")
        self.assertEqual(echo_roundtrip(self.link_a_port, b"ok"), b"ok")

    def test_upstream_down_then_up_reconnects_without_proxy_restart(self):
        # Link c points at a port where nothing listens yet.
        with self.assertRaises((ConnectionError, OSError)):
            echo_roundtrip(self.link_c_port, b"early", timeout=3)
        self.assertGreaterEqual(
            self.stats("c")["upstream_connect_failures"], 1)
        late_echo = self._spawn_echo(self.dead_target_port)
        try:
            self.assertEqual(
                echo_roundtrip(self.link_c_port, b"late"), b"late")
        finally:
            late_echo.kill()
            late_echo.wait(timeout=5)
            late_echo.stdout.close()
            late_echo.stderr.close()

    def test_cut_is_per_link(self):
        self.ctl("cut a")
        with self.assertRaises((ConnectionError, OSError)):
            echo_roundtrip(self.link_a_port, b"a", timeout=3)
        # Link b is untouched: this selectivity is what makes
        # minority/majority partition tests possible.
        self.assertEqual(echo_roundtrip(self.link_b_port, b"b"), b"b")
        self.ctl("heal a")
        self.assertEqual(echo_roundtrip(self.link_a_port, b"a"), b"a")


if __name__ == "__main__":
    unittest.main(verbosity=2)
