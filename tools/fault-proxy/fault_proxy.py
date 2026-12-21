#!/usr/bin/env python3
"""VAZI fault-injection TCP proxy (Phase 3, WP-8 test tooling).

A real TCP proxy that sits between two endpoints (e.g. between Raft
peers, or between a replication primary and a standby) and injects
network faults on command:

  pass       forward normally (default)
  latency    forward with injected one-way delay (+ optional jitter)
  cut        kill existing connections with RST and refuse new ones
             (accept + immediate RST) until healed
  blackhole  freeze existing connections (data is buffered, nothing is
             delivered) and hold new connections without connecting
             upstream; healing resumes delivery of buffered data
  drop       kill a connection with a given probability per chunk
             (flaky-link simulation)

One proxy process can carry several named forwards, each with its own
fault state, so a single process can model every directed link of a
cluster (link 1->2, 1->3, 2->1, ...) and faults can be applied to one
link without touching the others.  Faults are controlled at runtime
over a small line-based control protocol (see `ctl` below), which is
what test scripts use to partition / heal / slow a link mid-test.

This is test tooling only.  It is not part of the database, it does
not inspect or modify payload bytes, and results obtained through it
on one machine prove loopback behaviour only -- not multi-host, WAN,
or independent-power behaviour.  See docs/MULTI_HOST_TEST_PLAN.md.

Usage:
  fault_proxy.py serve --forward NAME=LISTEN>TARGET [--forward ...]
                       [--control HOST:PORT] [--latency-ms N]
                       [--jitter-ms N] [--mode MODE]
  fault_proxy.py ctl [--control HOST:PORT] <command> [args...]

Control commands (also the ctl subcommands):
  ping
  list
  stats [NAME]
  mode NAME pass|cut|blackhole|drop
  latency NAME MS [JITTER_MS]
  drop-rate NAME RATE          (0.0 .. 1.0, used by mode=drop)
  cut NAME                     (mode=cut)
  heal NAME                    (mode=pass, latency=0, drop-rate=0)
  heal-all
  quit                         (stop the proxy process)

Examples:
  # one directed link, Raft peer 1 -> peer 2
  fault_proxy.py serve --forward 1to2=127.0.0.1:7812>127.0.0.1:7702

  # whole 3-node cluster: six directed links in one process
  fault_proxy.py serve \
    --forward 1to2=127.0.0.1:7812>127.0.0.1:7702 \
    --forward 1to3=127.0.0.1:7813>127.0.0.1:7703 \
    --forward 2to1=127.0.0.1:7821>127.0.0.1:7701 \
    --forward 2to3=127.0.0.1:7823>127.0.0.1:7703 \
    --forward 3to1=127.0.0.1:7831>127.0.0.1:7701 \
    --forward 3to2=127.0.0.1:7832>127.0.0.1:7702

  fault_proxy.py ctl cut 1to2
  fault_proxy.py ctl latency 2to1 200 50
  fault_proxy.py ctl heal-all
  fault_proxy.py ctl stats

Python 3.9+, standard library only.
"""

import argparse
import json
import random
import socket
import struct
import sys
import threading
import time

MODES = ("pass", "cut", "blackhole", "drop")
RECV_SIZE = 65536
MAX_QUEUED_BYTES = 64 * 1024 * 1024  # per direction; backpressure beyond this
CONNECT_TIMEOUT_S = 5.0


def log(msg):
    ts = time.strftime("%H:%M:%S")
    print(f"[{ts}] fault-proxy: {msg}", file=sys.stderr, flush=True)


def parse_addr(text):
    host, sep, port = text.rpartition(":")
    if not sep or not host:
        raise ValueError(f"expected HOST:PORT, got {text!r}")
    return host, int(port)


def rst_close(sock):
    """Close with RST (SO_LINGER 0) so the peer sees a severed link,
    not a clean FIN."""
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER,
                        struct.pack("ii", 1, 0))
    except OSError:
        pass
    try:
        sock.close()
    except OSError:
        pass


def quiet_close(sock):
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass
    try:
        sock.close()
    except OSError:
        pass


class LinkState:
    """Fault state + counters for one named forward."""

    def __init__(self, name, listen, target):
        self.name = name
        self.listen = listen          # (host, port)
        self.target = target          # (host, port)
        self.mode = "pass"
        self.latency_ms = 0.0
        self.jitter_ms = 0.0
        self.drop_rate = 0.0
        self.cond = threading.Condition()
        self.pairs = set()            # live ConnectionPair objects
        self.pending = []             # client socks held by blackhole
        self.stats = {
            "conns_total": 0,
            "conns_refused_cut": 0,
            "conns_held_blackhole": 0,
            "upstream_connect_failures": 0,
            "bytes_client_to_target": 0,
            "bytes_target_to_client": 0,
            "chunks_dropped_kill": 0,
            "cuts": 0,
        }

    def snapshot(self):
        with self.cond:
            out = {
                "name": self.name,
                "listen": f"{self.listen[0]}:{self.listen[1]}",
                "target": f"{self.target[0]}:{self.target[1]}",
                "mode": self.mode,
                "latency_ms": self.latency_ms,
                "jitter_ms": self.jitter_ms,
                "drop_rate": self.drop_rate,
                "conns_active": len(self.pairs),
                "conns_pending_blackhole": len(self.pending),
            }
            out.update(self.stats)
            return out

    def set_mode(self, mode):
        """Apply a mode; returns list of (pair, rst) to kill and list of
        held client sockets to release (connect upstream now)."""
        kill = []
        release = []
        with self.cond:
            old = self.mode
            self.mode = mode
            if mode == "cut":
                self.stats["cuts"] += 1
                kill = [(p, True) for p in list(self.pairs)]
                held, self.pending = self.pending, []
                release = [("rst", s) for s in held]
            elif old == "blackhole" and mode != "blackhole":
                held, self.pending = self.pending, []
                release = [("connect", s) for s in held]
            self.cond.notify_all()
        return kill, release

    def heal(self):
        with self.cond:
            self.latency_ms = 0.0
            self.jitter_ms = 0.0
            self.drop_rate = 0.0
        return self.set_mode("pass")


class ConnectionPair:
    """One proxied connection: client sock <-> target sock.

    Each direction has a reader thread feeding a delay queue and a
    sender thread that releases chunks at their scheduled time.  The
    queue preserves byte order and pipelines reads, so injected
    latency delays delivery without collapsing throughput to
    chunk-size/latency.
    """

    def __init__(self, link, client_sock, target_sock):
        self.link = link
        self.client = client_sock
        self.target = target_sock
        self.dead = threading.Event()
        self._close_lock = threading.Lock()
        self._closed = False

    def start(self):
        for src, dst, direction in (
            (self.client, self.target, "bytes_client_to_target"),
            (self.target, self.client, "bytes_target_to_client"),
        ):
            queue = _DelayQueue()
            t = threading.Thread(
                target=self._reader, args=(src, queue, direction),
                daemon=True, name=f"{self.link.name}-reader")
            t.start()
            t = threading.Thread(
                target=self._sender, args=(dst, queue),
                daemon=True, name=f"{self.link.name}-sender")
            t.start()

    def close(self, rst=False):
        with self._close_lock:
            if self._closed:
                return
            self._closed = True
        self.dead.set()
        with self.link.cond:
            self.link.pairs.discard(self)
            self.link.cond.notify_all()
        if rst:
            rst_close(self.client)
            rst_close(self.target)
        else:
            quiet_close(self.client)
            quiet_close(self.target)

    def _reader(self, src, queue, direction):
        link = self.link
        try:
            while not self.dead.is_set():
                data = src.recv(RECV_SIZE)
                if not data:
                    queue.put_eof()
                    return
                with link.cond:
                    mode = link.mode
                    latency = link.latency_ms
                    jitter = link.jitter_ms
                    drop_rate = link.drop_rate
                    link.stats[direction] += len(data)
                if mode == "cut":
                    self.close(rst=True)
                    return
                if mode == "drop" and random.random() < drop_rate:
                    with link.cond:
                        link.stats["chunks_dropped_kill"] += 1
                    log(f"{link.name}: drop fault killed connection")
                    self.close(rst=True)
                    return
                delay = latency / 1000.0
                if jitter > 0:
                    delay += random.uniform(0, jitter / 1000.0)
                queue.put(time.monotonic() + delay, data)
                queue.wait_room(MAX_QUEUED_BYTES, self.dead)
        except OSError:
            queue.put_eof()
            self.close()

    def _sender(self, dst, queue):
        link = self.link
        try:
            while not self.dead.is_set():
                item = queue.get(self.dead)
                if item is None:        # dead
                    return
                release_at, data = item
                if data is None:        # EOF: half-close downstream
                    try:
                        dst.shutdown(socket.SHUT_WR)
                    except OSError:
                        pass
                    return
                # Wait for the scheduled release, frozen while the
                # link is blackholed, aborted if cut.
                while True:
                    if self.dead.is_set():
                        return
                    with link.cond:
                        mode = link.mode
                        if mode == "cut":
                            self.close(rst=True)
                            return
                        if mode == "blackhole":
                            link.cond.wait(timeout=0.2)
                            continue
                    remaining = release_at - time.monotonic()
                    if remaining <= 0:
                        break
                    time.sleep(min(remaining, 0.05))
                dst.sendall(data)
                queue.sent(len(data))
        except OSError:
            self.close()


class _DelayQueue:
    """Ordered queue of (release_time, bytes); release times are
    clamped to be non-decreasing so jitter cannot reorder bytes."""

    def __init__(self):
        self._cond = threading.Condition()
        self._items = []
        self._queued_bytes = 0
        self._last_release = 0.0
        self._eof = False

    def put(self, release_at, data):
        with self._cond:
            release_at = max(release_at, self._last_release)
            self._last_release = release_at
            self._items.append((release_at, data))
            self._queued_bytes += len(data)
            self._cond.notify_all()

    def put_eof(self):
        with self._cond:
            if not self._eof:
                self._eof = True
                self._items.append((self._last_release, None))
                self._cond.notify_all()

    def get(self, dead):
        with self._cond:
            while not self._items:
                if dead.is_set():
                    return None
                self._cond.wait(timeout=0.2)
            return self._items.pop(0)

    def sent(self, n):
        with self._cond:
            self._queued_bytes -= n
            self._cond.notify_all()

    def wait_room(self, cap, dead):
        with self._cond:
            while self._queued_bytes > cap and not dead.is_set():
                self._cond.wait(timeout=0.2)


class FaultProxy:
    def __init__(self, forwards, control_addr):
        self.links = {}
        for name, listen, target in forwards:
            if name in self.links:
                raise ValueError(f"duplicate forward name {name!r}")
            self.links[name] = LinkState(name, listen, target)
        self.control_addr = control_addr
        self.shutdown = threading.Event()
        self._listeners = []

    # ---- data plane -------------------------------------------------

    def _listen(self, addr):
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind(addr)
        srv.listen(128)
        srv.settimeout(0.5)
        self._listeners.append(srv)
        return srv

    def serve_forever(self):
        threads = []
        for link in self.links.values():
            srv = self._listen(link.listen)
            log(f"{link.name}: {link.listen[0]}:{link.listen[1]} -> "
                f"{link.target[0]}:{link.target[1]} mode={link.mode} "
                f"latency={link.latency_ms}ms jitter={link.jitter_ms}ms")
            t = threading.Thread(target=self._accept_loop,
                                 args=(link, srv), daemon=True,
                                 name=f"{link.name}-accept")
            t.start()
            threads.append(t)
        ctl = self._listen(self.control_addr)
        log(f"control: {self.control_addr[0]}:{self.control_addr[1]}")
        t = threading.Thread(target=self._control_loop, args=(ctl,),
                             daemon=True, name="control")
        t.start()
        threads.append(t)
        # Readiness line for test harnesses waiting on stdout.
        print("READY", flush=True)
        try:
            while not self.shutdown.wait(timeout=0.5):
                pass
        except KeyboardInterrupt:
            pass
        log("shutting down")
        for srv in self._listeners:
            quiet_close(srv)
        for link in self.links.values():
            with link.cond:
                pairs = list(link.pairs)
                held, link.pending = link.pending, []
            for pair in pairs:
                pair.close()
            for sock in held:
                quiet_close(sock)

    def _accept_loop(self, link, srv):
        while not self.shutdown.is_set():
            try:
                client, _peer = srv.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            with link.cond:
                mode = link.mode
                link.stats["conns_total"] += 1
                if mode == "cut":
                    link.stats["conns_refused_cut"] += 1
                elif mode == "blackhole":
                    link.stats["conns_held_blackhole"] += 1
                    link.pending.append(client)
            if mode == "cut":
                rst_close(client)
            elif mode == "blackhole":
                pass  # held; released on heal, RST on cut
            else:
                threading.Thread(target=self._connect_upstream,
                                 args=(link, client), daemon=True).start()

    def _connect_upstream(self, link, client):
        try:
            target = socket.create_connection(link.target,
                                              timeout=CONNECT_TIMEOUT_S)
        except OSError as exc:
            with link.cond:
                link.stats["upstream_connect_failures"] += 1
            log(f"{link.name}: upstream connect to "
                f"{link.target[0]}:{link.target[1]} failed: {exc}")
            rst_close(client)
            return
        target.settimeout(None)
        target.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        # The mode may have changed while connecting.
        with link.cond:
            mode = link.mode
            if mode == "blackhole":
                link.pending.append(client)
                link.stats["conns_held_blackhole"] += 1
        if mode == "cut":
            rst_close(client)
            rst_close(target)
            return
        if mode == "blackhole":
            quiet_close(target)
            return
        pair = ConnectionPair(link, client, target)
        with link.cond:
            link.pairs.add(pair)
        pair.start()

    def _apply_mode_change(self, kill, release):
        for pair, rst in kill:
            pair.close(rst=rst)
        for action, sock in release:
            if action == "rst":
                rst_close(sock)

    def _release_held(self, link, release):
        for action, sock in release:
            if action == "connect":
                threading.Thread(target=self._connect_upstream,
                                 args=(link, sock), daemon=True).start()
            elif action == "rst":
                rst_close(sock)

    # ---- control plane ----------------------------------------------

    def _control_loop(self, srv):
        while not self.shutdown.is_set():
            try:
                conn, _peer = srv.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            threading.Thread(target=self._control_conn, args=(conn,),
                             daemon=True).start()

    def _control_conn(self, conn):
        try:
            buf = b""
            while not self.shutdown.is_set():
                chunk = conn.recv(4096)
                if not chunk:
                    return
                buf += chunk
                while b"\n" in buf:
                    line, buf = buf.split(b"\n", 1)
                    reply = self.handle_command(
                        line.decode("utf-8", "replace").strip())
                    conn.sendall((reply + "\n").encode())
                    if self.shutdown.is_set():
                        return
        except OSError:
            pass
        finally:
            quiet_close(conn)

    def handle_command(self, line):
        parts = line.split()
        if not parts:
            return "ERR empty command"
        cmd, args = parts[0].lower(), parts[1:]
        try:
            if cmd == "ping":
                return "OK pong"
            if cmd == "list":
                return "OK " + " ".join(sorted(self.links))
            if cmd == "stats":
                if args:
                    link = self._link(args[0])
                    return "OK " + json.dumps(link.snapshot())
                return "OK " + json.dumps(
                    {n: l.snapshot() for n, l in sorted(self.links.items())})
            if cmd == "mode" and len(args) == 2:
                link = self._link(args[0])
                mode = args[1].lower()
                if mode not in MODES:
                    return f"ERR mode must be one of {', '.join(MODES)}"
                kill, release = link.set_mode(mode)
                self._apply_mode_change(kill, [])
                self._release_held(link, release)
                log(f"{link.name}: mode={mode}")
                return f"OK {link.name} mode={mode}"
            if cmd == "latency" and len(args) in (2, 3):
                link = self._link(args[0])
                ms = float(args[1])
                jitter = float(args[2]) if len(args) == 3 else 0.0
                if ms < 0 or jitter < 0:
                    return "ERR latency/jitter must be >= 0"
                with link.cond:
                    link.latency_ms = ms
                    link.jitter_ms = jitter
                    link.cond.notify_all()
                log(f"{link.name}: latency={ms}ms jitter={jitter}ms")
                return f"OK {link.name} latency_ms={ms} jitter_ms={jitter}"
            if cmd == "drop-rate" and len(args) == 2:
                link = self._link(args[0])
                rate = float(args[1])
                if not 0.0 <= rate <= 1.0:
                    return "ERR drop-rate must be within 0.0..1.0"
                with link.cond:
                    link.drop_rate = rate
                return f"OK {link.name} drop_rate={rate}"
            if cmd == "cut" and len(args) == 1:
                return self.handle_command(f"mode {args[0]} cut")
            if cmd == "heal" and len(args) == 1:
                link = self._link(args[0])
                kill, release = link.heal()
                self._apply_mode_change(kill, [])
                self._release_held(link, release)
                log(f"{link.name}: healed")
                return f"OK {link.name} healed"
            if cmd == "heal-all":
                for link in self.links.values():
                    kill, release = link.heal()
                    self._apply_mode_change(kill, [])
                    self._release_held(link, release)
                log("all links healed")
                return "OK healed-all"
            if cmd == "quit":
                self.shutdown.set()
                return "OK bye"
            return f"ERR unknown or malformed command: {line!r}"
        except KeyError as exc:
            return f"ERR {exc.args[0]}"
        except ValueError as exc:
            return f"ERR {exc}"

    def _link(self, name):
        try:
            return self.links[name]
        except KeyError:
            raise KeyError(
                f"no forward named {name!r} (have: "
                f"{', '.join(sorted(self.links))})")


# ---- CLI -------------------------------------------------------------

def parse_forward(text):
    name, sep, rest = text.partition("=")
    listen, sep2, target = rest.partition(">")
    if not sep or not sep2 or not name:
        raise argparse.ArgumentTypeError(
            f"forward must be NAME=LISTEN_HOST:PORT>TARGET_HOST:PORT, "
            f"got {text!r}")
    return name, parse_addr(listen), parse_addr(target)


def cmd_serve(args):
    proxy = FaultProxy(args.forward, parse_addr(args.control))
    for link in proxy.links.values():
        link.mode = args.mode
        link.latency_ms = args.latency_ms
        link.jitter_ms = args.jitter_ms
        link.drop_rate = args.drop_rate
    proxy.serve_forever()
    return 0


def cmd_ctl(args):
    host, port = parse_addr(args.control)
    command = " ".join(args.command)
    with socket.create_connection((host, port), timeout=10) as sock:
        sock.sendall((command + "\n").encode())
        buf = b""
        while b"\n" not in buf:
            chunk = sock.recv(65536)
            if not chunk:
                break
            buf += chunk
    reply = buf.decode("utf-8", "replace").strip()
    print(reply)
    return 0 if reply.startswith("OK") else 1


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="VAZI fault-injection TCP proxy (test tooling)")
    sub = parser.add_subparsers(dest="subcommand", required=True)

    serve = sub.add_parser("serve", help="run the proxy")
    serve.add_argument("--forward", action="append", required=True,
                       type=parse_forward,
                       help="NAME=LISTEN_HOST:PORT>TARGET_HOST:PORT "
                            "(repeatable)")
    serve.add_argument("--control", default="127.0.0.1:7799",
                       help="control listen HOST:PORT (default "
                            "127.0.0.1:7799; keep it on loopback -- "
                            "the control protocol is unauthenticated)")
    serve.add_argument("--mode", choices=MODES, default="pass",
                       help="initial mode for every forward")
    serve.add_argument("--latency-ms", type=float, default=0.0,
                       help="initial one-way latency for every forward")
    serve.add_argument("--jitter-ms", type=float, default=0.0,
                       help="initial jitter for every forward")
    serve.add_argument("--drop-rate", type=float, default=0.0,
                       help="initial drop rate for mode=drop")
    serve.set_defaults(func=cmd_serve)

    ctl = sub.add_parser("ctl", help="send one control command")
    ctl.add_argument("--control", default="127.0.0.1:7799")
    ctl.add_argument("command", nargs="+",
                     help="e.g. cut 1to2 | latency 2to1 200 50 | "
                          "heal-all | stats")
    ctl.set_defaults(func=cmd_ctl)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
