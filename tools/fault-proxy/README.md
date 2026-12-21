# Fault-injection TCP proxy (WP-8 test tooling)

`fault_proxy.py` is a real TCP proxy that sits between two endpoints —
Raft peers, a replication primary and standby, a client and a server —
and injects network faults on command at runtime. It does not inspect
or modify payload bytes. Python 3.9+, standard library only.

It exists because the Phase 3 design (`docs/PHASE3_DISTRIBUTED_DESIGN.md`)
requires disconnect / latency / reconnect / partition evidence that
in-process partition simulation cannot provide: actual TCP cuts
mid-RPC, injected delay, and reconnect after a long absence.

**Scope honesty:** results obtained through this proxy on one machine
prove loopback, multi-process behaviour only. They are not multi-host
or WAN evidence. For real hosts, see `docs/MULTI_HOST_TEST_PLAN.md`
(the same proxy is used there, one instance per host).

## Fault modes (per named forward)

| Mode | Effect |
|---|---|
| `pass` | Forward normally (default). |
| `latency N [J]` | One-way delay of N ms plus uniform jitter up to J ms, both directions. Byte order is preserved; reads pipeline through a delay queue, so throughput does not collapse to chunk/latency. Set with the `latency` command; combines with `pass`/`drop`. |
| `cut` | Kill existing connections with RST and refuse new ones (accept + immediate RST) until healed. Models a severed link / crashed middlebox. |
| `blackhole` | Freeze existing connections (data buffered, nothing delivered) and hold new connections without connecting upstream. Healing resumes delivery of buffered data. Models a silent partition where packets vanish but sockets stay open. |
| `drop` | Kill a connection with probability `drop-rate` per chunk. Models a flaky link. |

`heal NAME` returns a link to `pass` with zero latency/drop;
`heal-all` heals every link. Healing after `cut` does not resurrect
killed connections — endpoints must reconnect, which is exactly the
behaviour under test.

## Usage

One directed link:

```sh
python3 tools/fault-proxy/fault_proxy.py serve \
  --forward 1to2=127.0.0.1:7812>127.0.0.1:7702
```

A whole 3-node cluster (six directed links, one process) is wired up
for you by `scripts/cluster-local.sh`; each node dials its peers at
proxy ports `78ij` and the proxy forwards to the real listen ports
`770j`, so any single link can be cut without touching the others:

```sh
scripts/cluster-local.sh start
scripts/cluster-local.sh fault cut 1to2
scripts/cluster-local.sh fault cut 1to3     # node 1 is now a minority
scripts/cluster-local.sh fault latency 2to3 200 50
scripts/cluster-local.sh fault heal-all
scripts/cluster-local.sh stop
```

Control commands (line protocol on `--control`, default
`127.0.0.1:7799`; the `ctl` subcommand wraps it):

```
ping | list | stats [NAME]
mode NAME pass|cut|blackhole|drop
latency NAME MS [JITTER_MS]
drop-rate NAME RATE
cut NAME | heal NAME | heal-all | quit
```

`stats` returns JSON per link: mode, latency, connection counts,
bytes forwarded each way, refused/held/killed counts, upstream
connect failures — the counters to attach to a test report.

**Security note:** the control protocol is unauthenticated by design
(it is a test tool). Keep `--control` on loopback; on a real host,
reach it through an SSH tunnel, never expose it on a network
interface. The data-plane listen ports likewise belong on a test
network only.

## Tests

```sh
python3 tests/fault_proxy/test_fault_proxy.py
```

Eight tests run the proxy as a separate process in front of real TCP
echo-server processes: passthrough (100 KiB), injected latency
(measured round trip), cut killing an existing connection and
refusing new ones then heal/reconnect, blackhole freeze + resume,
blackhole holding a new connection until heal, drop-rate kill,
upstream-down → upstream-up reconnect without proxy restart, and
per-link selectivity (cutting link `a` leaves link `b` untouched).

## Known modelling limits

- `cut` RSTs from the proxy; a real partition often drops packets
  silently instead (use `blackhole` for that shape).
- `blackhole` buffers up to 64 MiB per direction, then applies
  backpressure; a real partition loses the data. Buffered delivery
  on heal models delayed packets, not loss.
- Latency is applied per chunk with order-preserving release times;
  it does not model packet reordering, duplication, or MTU effects.
- The proxy is a single process: killing it kills every link it
  carries. On multi-host runs, place one proxy per host so a proxy
  crash cannot masquerade as a full partition.
