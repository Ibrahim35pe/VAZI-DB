# Vazi DB — Specification

This document presents the Vazi DB specification, **version 1.1,
dated 19 December 2026**, in structured form. The decisions below are
recorded as settled.

## 1. Identity and goal
Vazi DB is an independent, native database system — its own storage
engine, WAL, indexing and schema machinery, written in Rust. It is not a
wrapper over SQLite, PostgreSQL, or any other database; nothing of the
sort sits underneath. Licence: Apache-2.0.

## 2. Core idea: self-evolving versioned schema
The schema is versioned and evolves with the application instead of
requiring destructive migrations. Old records remain readable under new
schema versions; evolution steps are explicit, recorded, and reversible
where the transformation allows.

## 3. Stable FieldIDs
Every field has a stable numeric FieldID that never changes. Renaming a
field, reordering fields, or adding fields does not rewrite stored
records: records are keyed by FieldID, not by name. Names are schema
metadata, not storage identity.

## 4. Semantic types and transformations
Fields carry semantic types (money, email, phone, geo, percentage, …),
not just physical storage types. Transformations between semantic types
(e.g. text → email, amount+currency → money) are first-class, typed,
previewable operations with validation and rollback — not ad-hoc scripts.

## 5. Data types
bool, int16/32/64, uint64, float, decimal (exact), text, binary, uuid,
json, date, time, timestamp, money, percentage, email, phone, geo.
Values use a versioned binary encoding so future format changes are
detectable, never silently misread.

## 6. Storage engine
Own page storage: fixed-size pages (8192 bytes) with headers carrying
page id, type, format version, LSN and checksum; slotted heap pages for
records; a buffer pool with pin/unpin, dirty tracking and bounded size;
free-space management.

## 7. WAL and recovery
Write-ahead log with monotonic LSNs and per-record checksums; commit
records define durability; replay recovery restores committed work and
discards uncommitted work after a crash; checkpoints bound replay time.
Corruption is detected (checksums), never silently accepted.

## 8. Indexing
Own B+Tree implementation: insert/search/delete/range scans and unique
enforcement, keyed by order-preserving encodings of typed values.

## 9. Transactions and MVCC
Multi-version concurrency control with isolation levels, built on
WAL-backed durable transactions.

## 10. Catalog and schema registry
Collections, field registry and schema-version history live in a catalog
stored in Vazi itself, keyed by the same stable identifiers.

## 11. Protocol and server
A versioned wire protocol and network server, plus client SDKs for major
languages, each built and tested with its own toolchain.

## 12. Error model
Stable numeric error codes by category (validation, storage, WAL/
recovery, index, transaction, internal) so clients can react
programmatically across versions and languages.

## 13. Implementation principles
- A feature is "done" when implemented and tested on the real path.
- Data is never silently truncated, rounded, overwritten or downgraded;
  lossy operations require an explicit recorded policy.
- Backups before destructive/large steps; git history from day one.

## 14. Phase plan
- **Phase 0:** core types, versioned encoding, error model.
- **Phase 1:** page manager, heap store, WAL + recovery, buffer pool,
  checkpoint, B+Tree, minimal CLI.
- **Phase 2+:** catalog, schema evolution, semantic transformations,
  MVCC, query layer, protocol/server, SDKs.
