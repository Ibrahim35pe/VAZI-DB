# vazi-cluster

Vazi DB sharding layer: consistent-hash shard map with epochs, replication,
online rebalancing and epoch fencing.

Two coordinators share the same placement/routing core:

- `Cluster` — nodes are local `VaziDb` instances in one process.
- `NetworkCluster` — owners are independent shard-node processes reached
  over TCP RPC (`vazi-shard-node --id <id> --dir <dir> [--addr host:port]`,
  optional shared secret via `VAZI_SHARD_SECRET`, optional mutual TLS via
  `--tls-ca/--tls-cert/--tls-key` or `VAZI_CLUSTER_TLS_CA/CERT/KEY` —
  all-or-none, certificates verified on both sides, no skip-verify; see
  `docs/CLUSTER_MTLS_2026-12-22.md`). The shard map is
  persistent on the coordinator's disk (`shard-map.vmap`), so its epoch is
  monotonic across coordinator restarts, and a rebalance interrupted by a
  coordinator crash resumes from its persisted intent instead of leaving
  placement ambiguous. Unreachable owners degrade writes (reported per
  owner) and make reads fail with a clear error rather than returning
  fabricated data.

Honest limits: one coordinator (the map is locally persistent, not
Raft-replicated), plaintext TCP with an optional shared secret when mTLS
is not configured (a gate on a trusted network, not encryption or
per-node identity), synchronous
replication to reachable owners, key→bytes records. Proven on loopback /
multiple processes on one host, not across independent machines.

Part of [Vazi DB](https://github.com/Ibrahim35pe/VAZI-DB) — an independent
database engine with versioned, self-evolving schema. Apache-2.0.
