#!/usr/bin/env python3
"""Vazi DB single-VM WAL-shipping replication (async standby + manual failover).

Built only on existing, supported surfaces:
  * `vazi backup create`      (offline base snapshot; checkpoints primary)
  * `vazi backup hot`         (online base snapshot via running server;
                                also checkpoints primary)
  * `vazi backup incremental` (WAL frames above a previous backup's
                                through_lsn; reads primary wal.log directly,
                                fails loudly if a checkpoint truncated the
                                needed frames)
  * `vazi backup restore`     (install base snapshot as the replica)
  * appending shipped WAL segment bytes to replica/wal.log. Opening the
    replica replays committed frames idempotently and does not truncate
    the WAL (only checkpoint does), so segments can be applied
    continuously to a standby directory that is NOT being served.
  * `vazi sql <replica> "SELECT ..."` for read-only standby queries
    between syncs (verified: a SELECT does not append to replica WAL),
    and `vazi checkpoint <replica>` at promotion time.

Honest limits (see docs/REPLICATION.md for the full list):
  * Asynchronous only. No synchronous commit ack, no automatic failover,
    no fencing. RPO = whatever had not been shipped when primary died.
  * The replica must not be served by `vazi server` while segments are
    applied: there is no multi-process locking and a running server will
    not see externally appended WAL frames. Query the standby with this
    tool's `query` command between syncs, or serve a copy.
  * Never checkpoint / vacuum / hot-backup / `backup create` the primary
    between syncs: checkpoint truncates primary WAL, the next incremental
    then has a gap and this tool stops and demands a re-init (rebase).
  * Transport is the filesystem. Segment directories are self-describing
    (manifest + SHA256SUMS) and can be copied with rsync/scp to another
    host and applied there with `apply-segment`.

Exit codes: 0 ok, 1 error, 2 usage/refused-safety-check, 3 WAL gap
(re-init required), 4 replica proof failed after apply.
"""

import argparse
import binascii
import http.client
import fcntl
import hashlib
import json
import os
import re
import shutil
import struct
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ENC_WAL_HEADER = b"EVORA-ENC-WAL1\0\0"
MARKER = ".vazi-replica.json"
STATE_FILE = "state.json"
MAX_FRAME = 64 * 1024 * 1024


class ReplError(Exception):
    def __init__(self, message, code=1):
        super().__init__(message)
        self.code = code


def now_iso():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def find_vazi(explicit=None):
    candidates = []
    if explicit:
        candidates.append(explicit)
    if os.environ.get("VAZI_BIN"):
        candidates.append(os.environ["VAZI_BIN"])
    repo = Path(__file__).resolve().parents[2]
    candidates += [str(repo / "target/debug/vazi"),
                   str(repo / "target/release/vazi"), "vazi"]
    for cand in candidates:
        if cand == "vazi":
            found = shutil.which("vazi")
            if found:
                return found
        elif Path(cand).is_file() and os.access(cand, os.X_OK):
            return cand
    raise ReplError("vazi binary not found; build it (cargo build -p vazi-cli) "
                    "or pass --vazi / set VAZI_BIN")


def run_vazi(vazi, args, timeout=300, env_extra=None):
    env = dict(os.environ)
    if env_extra:
        env.update(env_extra)
    proc = subprocess.run([vazi] + [str(a) for a in args],
                          capture_output=True, text=True, timeout=timeout, env=env)
    return proc.returncode, (proc.stdout or "") + (proc.stderr or "")


def fsync_file(path):
    fd = os.open(path, os.O_RDWR)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def fsync_dir(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def read_manifest(backup_dir):
    manifest_path = Path(backup_dir) / "manifest.txt"
    if not manifest_path.is_file():
        raise ReplError(f"no manifest.txt in {backup_dir} (not an VAZI backup/segment?)")
    manifest = {}
    for line in manifest_path.read_text().splitlines():
        if "=" in line:
            key, value = line.split("=", 1)
            manifest[key.strip()] = value.strip()
    return manifest


def verify_checksums(backup_dir):
    backup_dir = Path(backup_dir)
    manifest = read_manifest(backup_dir)
    sums_path = backup_dir / "SHA256SUMS"
    if not sums_path.is_file():
        raise ReplError(f"no SHA256SUMS in {backup_dir}")
    checked = 0
    for line in sums_path.read_text().splitlines():
        if not line.strip():
            continue
        parts = line.split("  ", 1)
        if len(parts) != 2:
            raise ReplError(f"malformed SHA256SUMS line in {backup_dir}: {line!r}")
        expected, name = parts
        target = backup_dir / name
        if not target.is_file():
            raise ReplError(f"backup file {name} missing in {backup_dir}")
        actual = sha256_file(target)
        if actual != expected:
            raise ReplError(
                f"checksum mismatch for {name} in {backup_dir}: "
                f"expected {expected}, got {actual} (corrupt segment; refusing)")
        checked += 1
    if checked == 0:
        raise ReplError(f"SHA256SUMS is empty in {backup_dir}")
    if manifest.get("encrypted") == "true":
        raise ReplError(
            f"{backup_dir} is an encrypted backup; vazi-replicate does not "
            "handle --encrypt backups (database at-rest encryption is separate "
            "and passes through via VAZI_ENCRYPTION_PASSPHRASE)")
    return manifest


def scan_wal(path):
    """Scan a plaintext WAL. Returns dict with frames=[(lsn,start,end)],
    valid_len, torn_bytes, encrypted flag. Stops at first torn/corrupt
    frame exactly like engine replay."""
    path = Path(path)
    if not path.is_file():
        return {"frames": [], "valid_len": 0, "torn_bytes": 0,
                "encrypted": False, "size": 0}
    data = path.read_bytes()
    if data[:16] == ENC_WAL_HEADER:
        return {"frames": [], "valid_len": len(data), "torn_bytes": 0,
                "encrypted": True, "size": len(data)}
    frames = []
    pos = 0
    while pos < len(data):
        if len(data) - pos < 8:
            break
        length, crc = struct.unpack_from("<II", data, pos)
        if length > MAX_FRAME or length < 17 or pos + 8 + length > len(data):
            break
        payload = data[pos + 8:pos + 8 + length]
        if binascii.crc32(payload) & 0xFFFFFFFF != crc:
            break
        lsn = struct.unpack_from("<Q", payload, 0)[0]
        frames.append((lsn, pos, pos + 8 + length))
        pos += 8 + length
    return {"frames": frames, "valid_len": pos,
            "torn_bytes": len(data) - pos, "encrypted": False,
            "size": len(data)}


def server_pid(data_dir):
    pidfile = Path(data_dir) / "vazi-server.pid"
    if not pidfile.is_file():
        return None
    pid = None
    for line in pidfile.read_text(errors="replace").splitlines():
        if line.startswith("pid="):
            try:
                pid = int(line[4:].strip())
            except ValueError:
                pid = None
    if pid is None:
        return None
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return None
    except PermissionError:
        return pid
    return pid


class State:
    def __init__(self, state_dir):
        self.dir = Path(state_dir).resolve()
        self.path = self.dir / STATE_FILE
        self.data = None
        self._lock_fh = None

    def exists(self):
        return self.path.is_file()

    def load(self):
        if not self.exists():
            raise ReplError(f"no replication state at {self.path}; run init first")
        self.data = json.loads(self.path.read_text())
        return self.data

    def save(self):
        self.dir.mkdir(parents=True, exist_ok=True)
        tmp = self.dir / (STATE_FILE + ".tmp")
        tmp.write_text(json.dumps(self.data, indent=2, sort_keys=True) + "\n")
        fsync_file(tmp)
        os.replace(tmp, self.path)
        fsync_dir(self.dir)

    def lock(self):
        self.dir.mkdir(parents=True, exist_ok=True)
        self._lock_fh = open(self.dir / "replicate.lock", "a+")
        try:
            fcntl.flock(self._lock_fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ReplError("another vazi-replicate operation holds the state lock",
                            code=2)

    @property
    def replica(self):
        return Path(self.data["replica_dir"])

    @property
    def primary(self):
        return Path(self.data["primary_dir"])


def guard_rmtree(path, what, must_contain=None):
    path = Path(path).resolve()
    if str(path) in ("/", str(Path.home())) or len(path.parts) < 3:
        raise ReplError(f"refusing to delete {what} at {path}", code=2)
    if must_contain and not any((path / name).exists() for name in must_contain):
        raise ReplError(
            f"refusing to delete {what} at {path}: none of {must_contain} present "
            "(does not look like an vazi-replicate directory)", code=2)
    shutil.rmtree(path)


def dir_nonempty(path):
    path = Path(path)
    return path.is_dir() and any(path.iterdir())


def proof_open(vazi, replica, proof_sql=None):
    """Open the replica (replays shipped WAL) and run a read-only proof."""
    sql = proof_sql or "SELECT 1"
    rc, out = run_vazi(vazi, ["sql", str(replica), sql])
    if rc != 0:
        raise ReplError(f"replica proof query failed ({sql!r}): {out.strip()}", code=4)
    return out.strip()


# ---------------------------------------------------------------------------
# init
# ---------------------------------------------------------------------------

def cmd_init(args):
    vazi = find_vazi(args.vazi)
    primary = Path(args.primary).resolve()
    replica = Path(args.replica).resolve()
    state = State(args.state)
    if primary == replica:
        raise ReplError("primary and replica must be different directories", code=2)
    if state.dir in (primary, replica) or primary in state.dir.parents \
            or replica in state.dir.parents:
        raise ReplError("state dir must not be inside primary/replica", code=2)
    if not (primary / "data.vazi").is_file():
        raise ReplError(f"no VAZI database at {primary} (data.vazi missing)")
    state.lock()

    if state.exists() or dir_nonempty(replica):
        if not args.force:
            raise ReplError(
                "replica/state already exists; pass --force to re-init (rebase). "
                "This discards the current replica.", code=2)
        if dir_nonempty(replica):
            guard_rmtree(replica, "replica", must_contain=[MARKER, "data.vazi"])
        if state.exists():
            for name in ("base", "segments"):
                target = state.dir / name
                if target.is_dir():
                    guard_rmtree(target, f"state/{name}")
            state.path.unlink()

    base_dir = state.dir / "base"
    (state.dir / "segments").mkdir(parents=True, exist_ok=True)
    if base_dir.is_dir() and not state.exists():
        # Leftover from a failed init attempt; no state was recorded.
        guard_rmtree(base_dir, "leftover base backup",
                     must_contain=["manifest.txt", "data.vazi"])
    pid = server_pid(primary)
    if args.hot:
        token = os.environ.get("VAZI_TOKEN")
        if not token:
            raise ReplError("--hot needs an admin API token in VAZI_TOKEN", code=2)
        # Call POST /v1/admin/backup directly: the `vazi backup hot` CLI
        # client currently rejects the server's 201 Created response
        # (it only accepts 200), so it cannot be used here.
        conn = http.client.HTTPConnection(args.http_host, args.http_port,
                                          timeout=120)
        try:
            conn.request("POST", "/v1/admin/backup",
                         body=json.dumps({"dest": str(base_dir),
                                          "encrypt": False}),
                         headers={"Authorization": f"Bearer {token}",
                                  "Content-Type": "application/json"})
            response = conn.getresponse()
            payload = response.read().decode(errors="replace")
        except OSError as exc:
            raise ReplError(f"hot backup request failed: {exc}")
        finally:
            conn.close()
        if response.status not in (200, 201):
            raise ReplError(f"hot backup failed: HTTP {response.status} {payload}")
        rc, out = 0, f"hot backup created by server: {payload}"
        mode = "hot (running server; primary was checkpointed)"
    else:
        if pid is not None:
            raise ReplError(
                f"primary server is running (pid {pid}); offline base backup "
                "would open the database from a second process. Use --hot, "
                "or stop the primary server first.", code=2)
        rc, out = run_vazi(vazi, ["backup", "create", str(primary), str(base_dir)])
        mode = "offline (primary checkpointed)"
    if rc != 0:
        raise ReplError(f"base backup failed: {out.strip()}")
    print(out.strip())
    manifest = verify_checksums(base_dir)
    if manifest.get("type") != "full":
        raise ReplError(f"base backup type is {manifest.get('type')!r}, expected full")
    base_lsn = int(manifest["base_lsn"])

    rc, out = run_vazi(vazi, ["backup", "restore", str(base_dir), str(replica)])
    if rc != 0:
        raise ReplError(f"installing replica from base backup failed: {out.strip()}")
    print(out.strip())

    epoch = int(time.time() * 1000)
    state.data = {
        "version": 1,
        "role": "replica",
        "epoch": epoch,
        "database": manifest.get("database", "?"),
        "primary_dir": str(primary),
        "replica_dir": str(replica),
        "base_backup": str(base_dir),
        "base_lsn": base_lsn,
        "applied_through_lsn": base_lsn,
        "last_segment": None,
        "segments": [],
        "pruned_through_lsn": None,
        "needs_reinit": False,
        "needs_reinit_reason": None,
        "last_error": None,
        "created_at": now_iso(),
        "base_mode": mode,
        "last_sync_at": None,
        "last_sync_result": None,
        "promoted_at": None,
    }
    state.save()
    (replica / MARKER).write_text(json.dumps(
        {"role": "replica", "epoch": epoch, "base_lsn": base_lsn,
         "state_dir": str(state.dir)}, indent=2) + "\n")
    proof = proof_open(vazi, replica, args.proof_sql)
    print(f"replica initialized: base_lsn={base_lsn} mode={mode}")
    print(f"replica={replica} state={state.dir}")
    print(f"proof query ok: {proof.splitlines()[-1] if proof else ''}")
    print("next: write to primary, then `vazi-replicate sync --state <state>` "
          "(or `loop`). Do NOT checkpoint/vacuum/hot-backup the primary "
          "between syncs.")
    return 0


# ---------------------------------------------------------------------------
# sync / apply
# ---------------------------------------------------------------------------

def apply_segment(vazi, state, segment_dir, proof_sql=None, copy_into_state=False):
    """Verify + append one incremental segment to the replica WAL.
    Returns (applied_through, wal_bytes_appended)."""
    d = state.data
    if d["role"] != "replica":
        raise ReplError(f"role is {d['role']!r}; only a replica applies segments",
                        code=2)
    pid = server_pid(state.replica)
    if pid is not None:
        raise ReplError(
            f"a server is running on the replica (pid {pid}); applying WAL "
            "under a running server is unsafe and it would not see the new "
            "frames. Stop it first.", code=2)
    segment_dir = Path(segment_dir).resolve()
    manifest = verify_checksums(segment_dir)
    if manifest.get("type") != "incremental":
        raise ReplError(f"{segment_dir} is not an incremental segment "
                        f"(type={manifest.get('type')!r})")
    seg_base = int(manifest["base_lsn"])
    seg_through = int(manifest["through_lsn"])
    applied = int(d["applied_through_lsn"])
    if seg_base != applied:
        raise ReplError(
            f"segment continuity broken: segment starts at LSN {seg_base} but "
            f"replica has applied through {applied} "
            f"({'already applied' if seg_through <= applied else 'gap'}); refusing",
            code=3 if seg_base > applied else 2)
    segment_bytes = (segment_dir / "wal-incremental.log").read_bytes()

    replica_wal = state.replica / "wal.log"
    replica_scan = scan_wal(replica_wal)
    if not replica_scan["encrypted"]:
        # Validate the segment frame-by-frame before touching the replica.
        tmp_scan = scan_wal_bytes(segment_bytes)
        lsns = [f[0] for f in tmp_scan["frames"]]
        expected = list(range(seg_base + 1, seg_through + 1))
        if lsns != expected or tmp_scan["torn_bytes"]:
            raise ReplError(
                f"segment WAL frames are not exactly LSN {seg_base + 1}.."
                f"{seg_through} contiguous/CRC-valid (found "
                f"{lsns[:3]}...{lsns[-3:] if lsns else []}, "
                f"torn_bytes={tmp_scan['torn_bytes']}); refusing")
    expected_offset = manifest.get("wal_offset_start")
    if segment_bytes and expected_offset is not None:
        current_len = replica_wal.stat().st_size if replica_wal.exists() else 0
        if current_len != int(expected_offset):
            raise ReplError(
                f"replica WAL offset mismatch: segment frames belong at byte "
                f"{expected_offset} of the WAL stream but replica wal.log is "
                f"{current_len} bytes (partial earlier apply, local writes on "
                "the replica, a replica checkpoint, or a torn tail). "
                "See `truncate-torn-tail` for crash-mid-apply recovery; "
                "otherwise re-init.", code=2)

    if segment_bytes:
        with open(replica_wal, "ab") as fh:
            fh.write(segment_bytes)
            fh.flush()
            os.fsync(fh.fileno())
        fsync_dir(state.replica)
    # Auth state travels with the segment so a promoted replica accepts the
    # same users/tokens. audit.log deliberately does NOT overwrite the
    # replica's own audit trail.
    for name in ("users.vazi", "tokens.vazi"):
        src = segment_dir / name
        if src.is_file():
            tmp = state.replica / (name + ".tmp-repl")
            shutil.copyfile(src, tmp)
            os.replace(tmp, state.replica / name)
    fsync_dir(state.replica)

    try:
        proof_open(vazi, state.replica, proof_sql)
    except ReplError as exc:
        d["needs_reinit"] = True
        d["needs_reinit_reason"] = (
            f"segment LSN {seg_base + 1}..{seg_through} was appended but the "
            f"replica failed its proof open: {exc}")
        d["last_error"] = str(exc)
        state.save()
        raise

    if copy_into_state:
        stored = state.dir / "segments" / f"seg-{seg_base + 1}-{seg_through}"
        if segment_dir != stored.resolve():
            if stored.exists():
                guard_rmtree(stored, "stored segment", must_contain=["manifest.txt"])
            shutil.copytree(segment_dir, stored)
        segment_dir = stored
    d["applied_through_lsn"] = seg_through
    d["last_segment"] = str(segment_dir)
    if str(segment_dir) not in d["segments"]:
        d["segments"].append(str(segment_dir))
    d["needs_reinit"] = False
    d["needs_reinit_reason"] = None
    d["last_error"] = None
    state.save()
    return seg_through, len(segment_bytes)


def scan_wal_bytes(data):
    frames = []
    pos = 0
    while pos < len(data):
        if len(data) - pos < 8:
            break
        length, crc = struct.unpack_from("<II", data, pos)
        if length > MAX_FRAME or length < 17 or pos + 8 + length > len(data):
            break
        payload = data[pos + 8:pos + 8 + length]
        if binascii.crc32(payload) & 0xFFFFFFFF != crc:
            break
        frames.append((struct.unpack_from("<Q", payload, 0)[0],
                       pos, pos + 8 + length))
        pos += 8 + length
    return {"frames": frames, "valid_len": pos, "torn_bytes": len(data) - pos}


def primary_lag(state):
    """(primary_max_lsn or None, lag_frames or None, note)"""
    scan = scan_wal(state.primary / "wal.log")
    applied = int(state.data["applied_through_lsn"])
    if scan["encrypted"]:
        return None, None, "primary WAL encrypted; lag unknown from frame scan"
    if not scan["frames"]:
        # Empty primary WAL means primary checkpointed at/after applied,
        # or no writes since base. Cannot distinguish from here.
        return None, None, "primary WAL empty (no unshipped frames visible)"
    first, last = scan["frames"][0][0], scan["frames"][-1][0]
    if first > applied + 1:
        return last, None, (f"GAP: primary WAL starts at LSN {first}, replica "
                            f"applied through {applied}; frames "
                            f"{applied + 1}..{first - 1} were checkpointed away")
    return last, max(0, last - applied), ""


def do_sync(vazi, state, proof_sql=None):
    d = state.data
    if d["role"] != "replica":
        raise ReplError(f"role is {d['role']!r}; sync only applies to a replica",
                        code=2)
    pid = server_pid(state.replica)
    if pid is not None:
        raise ReplError(f"server running on replica (pid {pid}); stop it before sync",
                        code=2)
    prev = d["last_segment"] or d["base_backup"]
    applied = int(d["applied_through_lsn"])
    seg_name = f"seg-{applied + 1}-{int(time.time() * 1000)}-{os.getpid()}"
    segment_dir = state.dir / "segments" / seg_name
    rc, out = run_vazi(vazi, ["backup", "incremental", str(state.primary),
                                str(segment_dir), "--base", prev])
    if rc != 0:
        if segment_dir.is_dir():
            shutil.rmtree(segment_dir, ignore_errors=True)
        if "missing" in out and "checkpoint" in out:
            d["needs_reinit"] = True
            d["needs_reinit_reason"] = out.strip()
            d["last_sync_at"] = now_iso()
            d["last_sync_result"] = "gap"
            state.save()
            raise ReplError(
                "WAL gap: " + out.strip() + "\nThe primary was checkpointed "
                "(checkpoint/vacuum/hot-backup/backup-create) before those "
                "frames shipped. The replica is unchanged and still valid "
                f"through LSN {applied}, but it can never catch up from "
                "here. Rebase with `init --force`.", code=3)
        d["last_error"] = out.strip()
        state.save()
        raise ReplError(f"incremental segment creation failed: {out.strip()}")
    manifest = read_manifest(segment_dir)
    through = int(manifest["through_lsn"])
    if through == applied:
        shutil.rmtree(segment_dir, ignore_errors=True)
        d["last_sync_at"] = now_iso()
        d["last_sync_result"] = "up-to-date"
        state.save()
        _, lag, note = primary_lag(state)
        print(f"up to date: applied_through_lsn={applied} "
              f"lag_frames={lag if lag is not None else 'unknown'} {note}".rstrip())
        return applied
    try:
        through, nbytes = apply_segment(vazi, state, segment_dir, proof_sql)
    except ReplError:
        # Keep the segment dir for forensics / manual apply-segment retry.
        raise
    d["last_sync_at"] = now_iso()
    d["last_sync_result"] = "applied"
    state.save()
    _, lag, note = primary_lag(state)
    print(f"synced: applied LSN {applied + 1}..{through} ({nbytes} WAL bytes), "
          f"applied_through_lsn={through} "
          f"lag_frames={lag if lag is not None else 'unknown'} {note}".rstrip())
    return through


def cmd_sync(args):
    vazi = find_vazi(args.vazi)
    state = State(args.state)
    state.lock()
    state.load()
    do_sync(vazi, state, args.proof_sql)
    return 0


def cmd_loop(args):
    vazi = find_vazi(args.vazi)
    state = State(args.state)
    state.lock()
    state.load()
    failures = 0
    iteration = 0
    while True:
        iteration += 1
        try:
            do_sync(vazi, state, args.proof_sql)
            failures = 0
        except ReplError as exc:
            if exc.code == 3:
                print(f"loop stopping: {exc}", file=sys.stderr)
                return 3
            failures += 1
            print(f"sync failed ({failures}/{args.max_failures}): {exc}",
                  file=sys.stderr)
            if failures >= args.max_failures:
                return exc.code
        if args.iterations and iteration >= args.iterations:
            print(f"loop done: {iteration} iteration(s)")
            return 0
        time.sleep(args.interval)


def cmd_apply_segment(args):
    vazi = find_vazi(args.vazi)
    state = State(args.state)
    state.lock()
    state.load()
    through, nbytes = apply_segment(vazi, state, args.segment, args.proof_sql,
                                    copy_into_state=True)
    state.data["last_sync_at"] = now_iso()
    state.data["last_sync_result"] = "applied (manual segment)"
    state.save()
    print(f"applied segment: applied_through_lsn={through} ({nbytes} WAL bytes)")
    return 0


# ---------------------------------------------------------------------------
# status / query / verify / promote / repair / prune
# ---------------------------------------------------------------------------

def status_dict(state):
    d = state.data
    replica_scan = scan_wal(state.replica / "wal.log")
    primary_max, lag, note = (None, None, "")
    if d["role"] == "replica":
        primary_max, lag, note = primary_lag(state)
    return {
        "role": d["role"],
        "epoch": d["epoch"],
        "database": d["database"],
        "primary_dir": d["primary_dir"],
        "replica_dir": d["replica_dir"],
        "base_lsn": d["base_lsn"],
        "applied_through_lsn": d["applied_through_lsn"],
        "primary_max_lsn": primary_max,
        "lag_frames": lag,
        "lag_note": note,
        "replica_wal_bytes": replica_scan["size"],
        "replica_wal_encrypted": replica_scan["encrypted"],
        "replica_wal_torn_bytes": replica_scan["torn_bytes"],
        "replica_server_pid": server_pid(state.replica),
        "primary_server_pid": server_pid(state.primary),
        "segments_applied": len(d["segments"]),
        "needs_reinit": d["needs_reinit"],
        "needs_reinit_reason": d["needs_reinit_reason"],
        "last_sync_at": d["last_sync_at"],
        "last_sync_result": d["last_sync_result"],
        "last_error": d["last_error"],
    }


def cmd_status(args):
    state = State(args.state)
    state.load()
    info = status_dict(state)
    if args.json:
        print(json.dumps(info, indent=2, sort_keys=True))
    else:
        for key, value in info.items():
            if value not in (None, "", False):
                print(f"{key}={value}")
        if info["needs_reinit"]:
            print("ACTION: rebase with `init --force` (replica cannot catch up)")
    return 3 if info["needs_reinit"] else 0


READ_ONLY_FIRST = {"SELECT", "WITH", "EXPLAIN"}
WRITE_KEYWORDS = re.compile(
    r"\b(INSERT|UPDATE|DELETE|CREATE|DROP|ALTER|TRUNCATE|GRANT|REVOKE|"
    r"BEGIN|COMMIT|ROLLBACK|VACUUM|REPLACE|MERGE|CALL|COPY)\b", re.IGNORECASE)


def check_read_only(sql):
    stripped = sql.strip().rstrip(";").strip()
    if not stripped:
        raise ReplError("empty query", code=2)
    if ";" in stripped:
        raise ReplError("only a single statement is allowed on the replica", code=2)
    first = re.split(r"[\s(]+", stripped, maxsplit=1)[0].upper()
    if first not in READ_ONLY_FIRST:
        raise ReplError(
            f"replica queries must start with SELECT/WITH/EXPLAIN, not {first}; "
            "writes belong on the primary (or promote first)", code=2)
    # Crude but effective second line of defence; string literals could
    # false-positive, which fails safe.
    if WRITE_KEYWORDS.search(stripped):
        raise ReplError("query contains a write/DDL keyword; refusing on replica",
                        code=2)
    return stripped


def cmd_query(args):
    vazi = find_vazi(args.vazi)
    state = State(args.state)
    state.load()
    if state.data["role"] != "replica":
        raise ReplError("role is not replica; query the promoted database "
                        "with vazi sql/query directly", code=2)
    pid = server_pid(state.replica)
    if pid is not None:
        raise ReplError(f"server running on replica (pid {pid}); query it via "
                        "`vazi query` instead of opening a second process",
                        code=2)
    sql = check_read_only(args.sql)
    wal = state.replica / "wal.log"
    before_bytes = wal.read_bytes() if wal.exists() else b""
    scan = scan_wal(wal)
    rc, out = run_vazi(vazi, ["sql", str(state.replica), sql])
    after_bytes = wal.read_bytes() if wal.exists() else b""
    sys.stdout.write(out if out.endswith("\n") else out + "\n")
    # Opening the DB truncates a torn WAL tail to the last valid frame;
    # that exact truncation is expected and safe. Anything else means a
    # read-only query appended frames, which must never happen.
    expected_after = before_bytes[:scan["valid_len"]] \
        if scan["torn_bytes"] and not scan["encrypted"] else before_bytes
    if after_bytes != expected_after:
        print("WARNING: replica WAL changed during a read-only query; "
              "replication state may be inconsistent — verify before next sync",
              file=sys.stderr)
        return 4
    if scan["torn_bytes"]:
        print(f"note: torn WAL tail ({scan['torn_bytes']} bytes) was truncated "
              "by replica open", file=sys.stderr)
    return rc


def cmd_verify(args):
    vazi = find_vazi(args.vazi)
    state = State(args.state)
    state.load()
    d = state.data
    manifest = verify_checksums(d["base_backup"])
    chain_through = int(manifest["base_lsn"])
    pruned = d.get("pruned_through_lsn")
    for segment in d["segments"]:
        seg = verify_checksums(segment)
        seg_base, seg_through = int(seg["base_lsn"]), int(seg["through_lsn"])
        if seg_base != chain_through and not (pruned and seg_base <= pruned):
            raise ReplError(f"segment chain broken at {segment}: starts "
                            f"{seg_base}, chain at {chain_through}")
        chain_through = max(chain_through, seg_through)
    applied = int(d["applied_through_lsn"])
    if chain_through != applied:
        raise ReplError(f"segment chain ends at {chain_through} but state "
                        f"applied_through_lsn={applied}")
    scan = scan_wal(state.replica / "wal.log")
    if not scan["encrypted"]:
        lsns = [f[0] for f in scan["frames"]]
        expected_first = int(d["base_lsn"]) + 1
        if lsns and (lsns[0] != expected_first or lsns[-1] != applied
                     or lsns != list(range(expected_first, applied + 1))):
            raise ReplError(
                f"replica WAL frames {lsns[:3]}...{lsns[-3:] if lsns else []} "
                f"are not contiguous LSN {expected_first}..{applied}")
        if scan["torn_bytes"]:
            raise ReplError(f"replica WAL has {scan['torn_bytes']} torn tail "
                            "bytes; see truncate-torn-tail")
    # Query proof on a throwaway copy so verify never mutates the replica.
    with tempfile.TemporaryDirectory(prefix="vazi-repl-verify-") as tmp:
        copy_dir = Path(tmp) / "db"
        copy_dir.mkdir()
        for name in ("data.vazi", "wal.log"):
            src = state.replica / name
            if src.exists():
                shutil.copyfile(src, copy_dir / name)
        proof = proof_open(vazi, copy_dir, args.proof_sql)
    print(f"verify OK: base_lsn={d['base_lsn']} applied_through_lsn={applied} "
          f"segments={len(d['segments'])} checksums+continuity+copy-proof passed")
    print(f"proof: {proof.splitlines()[-1] if proof else ''}")
    return 0


def cmd_promote(args):
    vazi = find_vazi(args.vazi)
    state = State(args.state)
    state.lock()
    state.load()
    d = state.data
    if d["role"] != "replica":
        raise ReplError(f"role is {d['role']!r}; only a replica can be promoted",
                        code=2)
    if not args.confirm_old_primary_stopped and not args.force:
        raise ReplError(
            "promotion is manual failover with no fencing: stop/fence the old "
            "primary first, then pass --confirm-old-primary-stopped "
            "(or --force to accept split-brain risk)", code=2)
    pid = server_pid(state.replica)
    if pid is not None:
        raise ReplError(f"server running on replica (pid {pid}); stop it first",
                        code=2)
    primary_pid = server_pid(state.primary)
    if primary_pid is not None and not args.force:
        raise ReplError(
            f"old primary server still appears running (pid {primary_pid}); "
            "stop it or pass --force (split-brain risk)", code=2)
    if args.sync_first:
        try:
            do_sync(vazi, state, args.proof_sql)
        except ReplError as exc:
            if not args.force:
                raise ReplError(f"final sync before promotion failed: {exc}",
                                code=exc.code)
            print(f"WARNING: final sync failed, promoting anyway (--force): {exc}",
                  file=sys.stderr)
    _, lag, note = primary_lag(state)
    if lag and not args.force:
        raise ReplError(
            f"replica is {lag} WAL frame(s) behind the primary ({note}); "
            "sync first or pass --force to accept losing them", code=2)
    if d["needs_reinit"] and not args.force:
        raise ReplError(
            "replica is marked needs_reinit (it is valid through "
            f"LSN {d['applied_through_lsn']} but cannot catch up); pass "
            "--force to promote it as-is", code=2)
    proof_open(vazi, state.replica, args.proof_sql)
    rc, out = run_vazi(vazi, ["checkpoint", str(state.replica)])
    if rc != 0:
        raise ReplError(f"checkpoint at promotion failed: {out.strip()}")
    print(out.strip())
    d["role"] = "primary"
    d["epoch"] = int(d["epoch"]) + 1
    d["promoted_at"] = now_iso()
    d["needs_reinit"] = False
    d["needs_reinit_reason"] = None
    state.save()
    marker = state.replica / MARKER
    if marker.exists():
        marker.write_text(json.dumps(
            {"role": "primary", "epoch": d["epoch"],
             "promoted_from_applied_lsn": d["applied_through_lsn"],
             "state_dir": str(state.dir)}, indent=2) + "\n")
    print(f"promoted: {state.replica} is now primary at "
          f"applied_through_lsn={d['applied_through_lsn']} epoch={d['epoch']}")
    print("next: start the server on the promoted dir; do NOT restart the old "
          "primary as a writer (split brain); re-init a fresh replica from "
          "the promoted database if you still want a standby.")
    return 0


def cmd_truncate_torn_tail(args):
    state = State(args.state)
    state.lock()
    state.load()
    d = state.data
    if d["role"] != "replica":
        raise ReplError("only a replica WAL can be repaired this way", code=2)
    if server_pid(state.replica) is not None:
        raise ReplError("server running on replica; stop it first", code=2)
    wal = state.replica / "wal.log"
    scan = scan_wal(wal)
    if scan["encrypted"]:
        raise ReplError("encrypted WAL: frame scan unavailable; re-init instead",
                        code=2)
    applied = int(d["applied_through_lsn"])
    keep_end = 0
    for lsn, _start, end in scan["frames"]:
        if lsn <= applied:
            keep_end = end
    extra_frames = [f for f in scan["frames"] if f[0] > applied]
    if scan["size"] == keep_end:
        print("replica WAL already ends exactly at applied LSN; nothing to do")
        return 0
    if extra_frames and not args.discard_unapplied:
        raise ReplError(
            f"replica WAL contains {len(extra_frames)} valid frame(s) beyond "
            f"applied LSN {applied} (crash mid-apply?); pass "
            "--discard-unapplied to truncate them and re-apply the segment",
            code=2)
    if not args.confirm:
        raise ReplError(
            f"would truncate replica wal.log from {scan['size']} to {keep_end} "
            f"bytes (applied_through_lsn={applied}); pass --confirm", code=2)
    with open(wal, "r+b") as fh:
        fh.truncate(keep_end)
        fh.flush()
        os.fsync(fh.fileno())
    fsync_dir(state.replica)
    print(f"truncated replica wal.log to {keep_end} bytes "
          f"(applied_through_lsn={applied}); next sync can proceed")
    return 0


def cmd_prune(args):
    state = State(args.state)
    state.lock()
    state.load()
    d = state.data
    segments = d["segments"]
    if len(segments) <= args.keep:
        print(f"nothing to prune: {len(segments)} segment(s), keep={args.keep}")
        return 0
    removable = segments[:-args.keep] if args.keep else segments[:]
    pruned_through = d.get("pruned_through_lsn") or 0
    for segment in removable:
        manifest = read_manifest(segment)
        pruned_through = max(pruned_through, int(manifest["through_lsn"]))
        guard_rmtree(segment, "segment", must_contain=["manifest.txt"])
    d["segments"] = segments[len(removable):]
    d["pruned_through_lsn"] = pruned_through
    state.save()
    print(f"pruned {len(removable)} segment(s) through LSN {pruned_through}; "
          f"kept {len(d['segments'])} (last segment is the incremental base)")
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(
        prog="vazi-replicate",
        description="VAZI async WAL-shipping standby + manual failover "
                    "(see docs/REPLICATION.md)")
    parser.add_argument("--vazi", help="path to vazi binary (or VAZI_BIN)")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("init", help="base snapshot primary -> replica")
    p.add_argument("--primary", required=True)
    p.add_argument("--replica", required=True)
    p.add_argument("--state", required=True)
    p.add_argument("--hot", action="store_true",
                   help="base via running server (VAZI_TOKEN admin token)")
    p.add_argument("--http-host", default="127.0.0.1")
    p.add_argument("--http-port", type=int, default=7655)
    p.add_argument("--force", action="store_true", help="rebase existing replica")
    p.add_argument("--proof-sql")
    p.set_defaults(fn=cmd_init)

    for name, fn, help_text in [
            ("sync", cmd_sync, "ship+apply one WAL segment"),
            ("status", cmd_status, "role/applied/lag"),
            ("verify", cmd_verify, "checksums, continuity, copy query proof"),
            ("promote", cmd_promote, "manual failover: replica -> primary")]:
        p = sub.add_parser(name, help=help_text)
        p.add_argument("--state", required=True)
        if name == "status":
            p.add_argument("--json", action="store_true")
        if name in ("sync", "verify", "promote"):
            p.add_argument("--proof-sql",
                           help="read-only SQL proof (default SELECT 1)")
        if name == "promote":
            p.add_argument("--sync-first", action="store_true")
            p.add_argument("--confirm-old-primary-stopped", action="store_true")
            p.add_argument("--force", action="store_true")
        p.set_defaults(fn=fn)

    p = sub.add_parser("loop", help="repeated sync (shipping loop)")
    p.add_argument("--state", required=True)
    p.add_argument("--interval", type=float, default=5.0)
    p.add_argument("--iterations", type=int, default=0, help="0 = forever")
    p.add_argument("--max-failures", type=int, default=5)
    p.add_argument("--proof-sql")
    p.set_defaults(fn=cmd_loop)

    p = sub.add_parser("apply-segment",
                       help="apply a segment dir shipped by other means")
    p.add_argument("--state", required=True)
    p.add_argument("--segment", required=True)
    p.add_argument("--proof-sql")
    p.set_defaults(fn=cmd_apply_segment)

    p = sub.add_parser("query", help="read-only query on the standby")
    p.add_argument("--state", required=True)
    p.add_argument("sql")
    p.set_defaults(fn=cmd_query)

    p = sub.add_parser("truncate-torn-tail",
                       help="repair replica WAL after crash mid-apply")
    p.add_argument("--state", required=True)
    p.add_argument("--confirm", action="store_true")
    p.add_argument("--discard-unapplied", action="store_true")
    p.set_defaults(fn=cmd_truncate_torn_tail)

    p = sub.add_parser("prune", help="delete old applied segments")
    p.add_argument("--state", required=True)
    p.add_argument("--keep", type=int, default=1)
    p.set_defaults(fn=cmd_prune)

    args = parser.parse_args(argv)
    try:
        return args.fn(args)
    except ReplError as exc:
        print(f"vazi-replicate: {exc}", file=sys.stderr)
        return exc.code
    except subprocess.TimeoutExpired as exc:
        print(f"vazi-replicate: vazi command timed out: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
