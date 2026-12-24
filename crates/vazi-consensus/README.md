# vazi-consensus

Vazi DB consensus HA: Raft-style leader election and log replication across processes, with snapshot log compaction + InstallSnapshot catch-up, shared-secret AEAD wire authentication, single-server membership changes, and atomic batch entries. See docs/CONSENSUS_HA.md for guarantees and limits (including: not wired into the vazi-server write path; plaintext wire unless a shared secret is configured).

Part of [Vazi DB](https://github.com/Ibrahim35pe/VAZI-DB) — an independent database engine with
versioned, self-evolving schema. Apache-2.0. Published on [crates.io](https://crates.io/crates/vazi-consensus).
