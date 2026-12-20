//! Phase 9: durable change log + change-feed API.
//!
//! Every committed SQL transaction that inserts/updates/deletes rows
//! appends one event per touched row (coalesced within the transaction:
//! insert+update = one insert with the final row, insert+delete = no
//! event, update+delete = one delete). Events are captured in the
//! session layer, so they are produced identically for embedded, VZP/1,
//! REST, WebSocket-triggering and PostgreSQL-wire writes. Migration
//! backfill writes go through the engine directly and do NOT emit
//! per-row events (a migration-status event is emitted instead by the
//! server layer); DDL emits no row events.
//!
//! Durability: the log is persisted as a chunked blob in VAZI storage
//! (`evora-changes-v1`, same WAL-committed blob mechanism as the
//! catalog/schema history) immediately after the data transaction
//! commits and before the committing call returns success. Honest
//! limit: the data commit and the change-log blob are two storage
//! transactions, so a crash in the narrow window between them can lose
//! the events of a transaction whose data is durable. Delivery is
//! therefore at-least-once for events that reached the log (resume by
//! `seq`), not exactly-once end to end. Retention is currently
//! unbounded; since Phase 13 each append persists only its own segment
//! blob (`evora-changes-v1#<first_seq>`, O(new events) instead of
//! rewriting the whole log), but log compaction/retention policy is
//! still planned, not implemented. Pre-Phase-13 single-blob logs
//! (`evora-changes-v1`) are still read.
//!
//! Media storage: values larger than
//! [`CHANGE_LOG_MAX_INLINE_BYTES`] (1 MiB) are NOT copied into the
//! log — the event carries a placeholder text value with the byte
//! length and CRC-32 instead (see [`redact_large_value`]). Without
//! this, every 128 MiB video insert would also persist a 256 MiB
//! hex copy in the change log. Subscribers that need the payload
//! fetch the row by primary key; the placeholder tells them exactly
//! how large it is and lets them verify what they fetched.

use crate::compat::{escape, hex, unescape, unhex};
use std::sync::{Condvar, Mutex};
use std::time::Duration;
use vazi_core::{Result, VaziError};
use vazi_types::{decode_value, encode_value, Value};

pub const CHANGES_BLOB_KEY: &str = "evora-changes-v1";

/// Largest single value copied inline into a change event. Bigger
/// `BINARY`/`TEXT`/`JSON` values (media) are redacted to a
/// placeholder — see module docs.
pub const CHANGE_LOG_MAX_INLINE_BYTES: usize = 1024 * 1024;

/// Placeholder prefix for redacted large values in change events:
/// `<vazi:large-value-omitted type=binary bytes=N crc32=xxxxxxxx>`.
pub const LARGE_VALUE_PLACEHOLDER_PREFIX: &str = "<vazi:large-value-omitted";

/// Value as stored in a change event: itself when small, a
/// length+CRC placeholder text when it exceeds
/// [`CHANGE_LOG_MAX_INLINE_BYTES`]. Never clones a large value.
pub fn redact_large_value(value: &Value) -> Value {
    let (kind, bytes): (&str, &[u8]) = match value {
        Value::Binary(b) if b.len() > CHANGE_LOG_MAX_INLINE_BYTES => ("binary", b),
        Value::Text(t) if t.len() > CHANGE_LOG_MAX_INLINE_BYTES => ("text", t.as_bytes()),
        Value::Json(t) if t.len() > CHANGE_LOG_MAX_INLINE_BYTES => ("json", t.as_bytes()),
        other => return other.clone(),
    };
    Value::Text(format!(
        "{LARGE_VALUE_PLACEHOLDER_PREFIX} type={kind} bytes={} crc32={:08x}>",
        bytes.len(),
        vazi_core::crc32(bytes)
    ))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeOp {
    Insert,
    Update,
    Delete,
}

impl ChangeOp {
    pub fn as_str(self) -> &'static str {
        match self {
            ChangeOp::Insert => "insert",
            ChangeOp::Update => "update",
            ChangeOp::Delete => "delete",
        }
    }
    pub fn parse(s: &str) -> Result<Self> {
        Ok(match s {
            "insert" => ChangeOp::Insert,
            "update" => ChangeOp::Update,
            "delete" => ChangeOp::Delete,
            other => {
                return Err(VaziError::encoding(format!(
                    "bad change op {other:?} in change log"
                )))
            }
        })
    }
}

/// One committed row change. `seq` is the global resume token
/// (monotonic, starts at 1, never reused). `commit_seq` is the MVCC
/// commit sequence of the transaction; `lsn` is the WAL LSN at append
/// time (informational; `seq` is the ordering/resume key).
#[derive(Debug, Clone, PartialEq)]
pub struct ChangeEvent {
    pub seq: u64,
    pub commit_seq: u64,
    pub lsn: u64,
    pub table: String,
    pub table_id: u64,
    pub op: ChangeOp,
    pub row_id: u64,
    /// Primary-key column name + value, if the table has a PK.
    pub pk: Option<(String, Value)>,
    /// Schema revision the writing session was pinned to, if any.
    pub revision: Option<u64>,
    /// Wall-clock commit time (micros since epoch); 0 for legacy logs.
    pub committed_at_micros: i64,
    /// Row image: new row for insert/update, last known row for delete.
    /// Column names are those of the writing session's revision.
    pub row: Vec<(String, Value)>,
}

/// A change captured inside an open transaction, before commit assigns
/// `seq`/`commit_seq`/`lsn`.
#[derive(Debug, Clone)]
pub struct PendingChange {
    pub table: String,
    pub table_id: u64,
    pub op: ChangeOp,
    pub row_id: u64,
    pub pk: Option<(String, Value)>,
    pub row: Vec<(String, Value)>,
}

/// Coalesce `next` into the pending list for one transaction.
pub fn push_pending(pending: &mut Vec<PendingChange>, next: PendingChange) {
    if let Some(existing) = pending
        .iter_mut()
        .find(|p| p.table_id == next.table_id && p.row_id == next.row_id)
    {
        match (existing.op, next.op) {
            (ChangeOp::Insert, ChangeOp::Delete) => {
                // Inserted and deleted in one txn: never visible.
                let (t, r) = (next.table_id, next.row_id);
                pending.retain(|p| !(p.table_id == t && p.row_id == r));
            }
            (ChangeOp::Insert, _) => {
                existing.row = next.row;
                existing.pk = next.pk;
            }
            (_, ChangeOp::Delete) => {
                existing.op = ChangeOp::Delete;
                existing.row = next.row;
                existing.pk = next.pk;
            }
            _ => {
                existing.row = next.row;
                existing.pk = next.pk;
            }
        }
        return;
    }
    pending.push(next);
}

#[derive(Default)]
struct ChangeState {
    events: Vec<ChangeEvent>,
    next_seq: u64,
}

/// In-memory view of the durable log + wait/notify for subscribers.
pub struct ChangeLog {
    state: Mutex<ChangeState>,
    changed: Condvar,
}

impl ChangeLog {
    pub fn from_blob(text: Option<&str>) -> Result<Self> {
        Self::from_segments(text, &[])
    }

    /// Load the legacy single blob (if any) plus append segments
    /// (`evora-changes-v1#<first_seq>` keys, any order).
    pub fn from_segments(legacy: Option<&str>, segments: &[(String, String)]) -> Result<Self> {
        let mut events = match legacy {
            Some(text) if !text.is_empty() => deserialize(text)?,
            _ => Vec::new(),
        };
        let mut segment_events: Vec<ChangeEvent> = Vec::new();
        for (_, text) in segments {
            segment_events.extend(deserialize(text)?);
        }
        segment_events.sort_by_key(|e| e.seq);
        events.extend(segment_events);
        events.sort_by_key(|e| e.seq);
        events.dedup_by_key(|e| e.seq);
        let next_seq = events.last().map(|e| e.seq + 1).unwrap_or(1);
        Ok(Self {
            state: Mutex::new(ChangeState { events, next_seq }),
            changed: Condvar::new(),
        })
    }

    pub fn latest_seq(&self) -> u64 {
        let state = self.state.lock().unwrap();
        state.events.last().map(|e| e.seq).unwrap_or(0)
    }

    pub fn commit_seq_at_timestamp(&self, micros: i64) -> u64 {
        let state = self.state.lock().unwrap();
        state
            .events
            .iter()
            .filter(|e| e.committed_at_micros > 0 && e.committed_at_micros <= micros)
            .map(|e| e.commit_seq)
            .max()
            .unwrap_or(0)
    }

    pub fn len(&self) -> usize {
        self.state.lock().unwrap().events.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Events with `seq > since`, optionally filtered by table
    /// (case-insensitive), oldest first, at most `limit`.
    pub fn since(&self, since: u64, table: Option<&str>, limit: usize) -> Vec<ChangeEvent> {
        let state = self.state.lock().unwrap();
        state
            .events
            .iter()
            .filter(|e| e.seq > since)
            .filter(|e| {
                table
                    .map(|t| e.table.eq_ignore_ascii_case(t))
                    .unwrap_or(true)
            })
            .take(limit)
            .cloned()
            .collect()
    }

    /// Block until at least one event with `seq > since` exists or the
    /// timeout elapses; returns whatever is available then.
    pub fn wait_since(
        &self,
        since: u64,
        table: Option<&str>,
        limit: usize,
        timeout: Duration,
    ) -> Vec<ChangeEvent> {
        let deadline = std::time::Instant::now() + timeout;
        let mut state = self.state.lock().unwrap();
        loop {
            let out: Vec<ChangeEvent> = state
                .events
                .iter()
                .filter(|e| e.seq > since)
                .filter(|e| {
                    table
                        .map(|t| e.table.eq_ignore_ascii_case(t))
                        .unwrap_or(true)
                })
                .take(limit)
                .cloned()
                .collect();
            if !out.is_empty() {
                return out;
            }
            let now = std::time::Instant::now();
            if now >= deadline {
                return Vec::new();
            }
            let (guard, _) = self.changed.wait_timeout(state, deadline - now).unwrap();
            state = guard;
        }
    }

    /// Assign seqs to `pending`, persist only the new segment via
    /// `persist(segment_key, text)` (storage blob write), then publish
    /// and wake subscribers. If persistence fails nothing is published
    /// and seqs are not consumed in memory (the caller decides how to
    /// report it; the data transaction has already committed — see
    /// module docs).
    pub fn append<F>(
        &self,
        pending: Vec<PendingChange>,
        commit_seq: u64,
        lsn: u64,
        revision: Option<u64>,
        persist: F,
    ) -> Result<Vec<ChangeEvent>>
    where
        F: FnOnce(&str, &str) -> Result<()>,
    {
        if pending.is_empty() {
            return Ok(Vec::new());
        }
        let mut state = self.state.lock().unwrap();
        let mut seq = state.next_seq;
        let new_events: Vec<ChangeEvent> = pending
            .into_iter()
            .map(|p| {
                let event = ChangeEvent {
                    seq,
                    commit_seq,
                    lsn,
                    table: p.table,
                    table_id: p.table_id,
                    op: p.op,
                    row_id: p.row_id,
                    pk: p.pk,
                    revision,
                    committed_at_micros: vazi_schema::now_micros(),
                    row: p.row,
                };
                seq += 1;
                event
            })
            .collect();
        let segment_key = format!("{CHANGES_BLOB_KEY}#{:020}", new_events[0].seq);
        persist(&segment_key, &serialize(&new_events))?;
        state.events.extend(new_events.iter().cloned());
        state.next_seq = seq;
        drop(state);
        self.changed.notify_all();
        Ok(new_events)
    }
}

// Line format (tab-separated, names %-escaped, values hex of the
// versioned binary encoding):
// seq \t commit_seq \t lsn \t table_id \t row_id \t op \t revision|- \t
// table \t pk_name|- \t pk_value_hex|- \t col_count (\t col_name \t value_hex)*
pub fn serialize(events: &[ChangeEvent]) -> String {
    let mut out = String::from("# VAZI change log v1\n");
    for e in events {
        let (pk_name, pk_value) = match &e.pk {
            Some((name, value)) => (escape(name), hex(&encode_value(value))),
            None => ("-".to_string(), "-".to_string()),
        };
        out.push_str(&format!(
            "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            e.seq,
            e.commit_seq,
            e.lsn,
            e.table_id,
            e.row_id,
            e.op.as_str(),
            e.revision
                .map(|r| r.to_string())
                .unwrap_or_else(|| "-".into()),
            escape(&e.table),
            pk_name,
            pk_value,
            e.row.len(),
        ));
        for (name, value) in &e.row {
            out.push_str(&format!(
                "\t{}\t{}",
                escape(name),
                hex(&encode_value(value))
            ));
        }
        out.push_str(&format!("\t{}", e.committed_at_micros));
        out.push('\n');
    }
    out
}

pub fn deserialize(text: &str) -> Result<Vec<ChangeEvent>> {
    let mut events = Vec::new();
    for line in text.lines() {
        let line = line.trim_end();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let parts: Vec<&str> = line.split('\t').collect();
        if parts.len() < 11 {
            return Err(VaziError::encoding(format!(
                "corrupt change log line: {line:?}"
            )));
        }
        let num = |i: usize| -> Result<u64> {
            parts[i]
                .parse()
                .map_err(|_| VaziError::encoding("corrupt number in change log"))
        };
        let col_count = num(10)? as usize;
        if parts.len() != 11 + col_count * 2 && parts.len() != 12 + col_count * 2 {
            return Err(VaziError::encoding(
                "corrupt change log line: column count mismatch",
            ));
        }
        let pk = if parts[8] == "-" {
            None
        } else {
            Some((unescape(parts[8]), decode_value(&unhex(parts[9])?)?))
        };
        let mut row = Vec::with_capacity(col_count);
        for i in 0..col_count {
            row.push((
                unescape(parts[11 + i * 2]),
                decode_value(&unhex(parts[12 + i * 2])?)?,
            ));
        }
        events.push(ChangeEvent {
            seq: num(0)?,
            commit_seq: num(1)?,
            lsn: num(2)?,
            table_id: num(3)?,
            row_id: num(4)?,
            op: ChangeOp::parse(parts[5])?,
            revision: if parts[6] == "-" { None } else { Some(num(6)?) },
            committed_at_micros: if parts.len() == 12 + col_count * 2 {
                parts[11 + col_count * 2].parse().unwrap_or(0)
            } else {
                0
            },
            table: unescape(parts[7]),
            pk,
            row,
        });
    }
    events.sort_by_key(|e| e.seq);
    Ok(events)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pending(op: ChangeOp, row_id: u64, v: i64) -> PendingChange {
        PendingChange {
            table: "items".into(),
            table_id: 7,
            op,
            row_id,
            pk: Some(("id".into(), Value::Int64(row_id as i64))),
            row: vec![
                ("id".into(), Value::Int64(row_id as i64)),
                ("n".into(), Value::Int64(v)),
            ],
        }
    }

    #[test]
    fn coalescing_rules() {
        let mut p = Vec::new();
        push_pending(&mut p, pending(ChangeOp::Insert, 1, 10));
        push_pending(&mut p, pending(ChangeOp::Update, 1, 11));
        assert_eq!(p.len(), 1);
        assert_eq!(p[0].op, ChangeOp::Insert);
        assert_eq!(p[0].row[1].1, Value::Int64(11));
        push_pending(&mut p, pending(ChangeOp::Delete, 1, 11));
        assert!(p.is_empty(), "insert+delete in one txn emits nothing");

        let mut p = vec![pending(ChangeOp::Update, 2, 20)];
        push_pending(&mut p, pending(ChangeOp::Delete, 2, 20));
        assert_eq!(p.len(), 1);
        assert_eq!(p[0].op, ChangeOp::Delete);
    }

    #[test]
    fn serialize_roundtrip_and_resume() {
        let log = ChangeLog::from_blob(None).unwrap();
        let mut saved = String::new();
        let events = log
            .append(
                vec![
                    pending(ChangeOp::Insert, 1, 10),
                    pending(ChangeOp::Update, 2, 20),
                ],
                5,
                99,
                Some(3),
                |key, text| {
                    assert!(key.starts_with("evora-changes-v1#"));
                    saved = text.to_string();
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(events[0].seq, 1);
        assert_eq!(events[1].seq, 2);
        assert_eq!(log.latest_seq(), 2);
        assert_eq!(log.since(1, None, 10).len(), 1);
        assert_eq!(log.since(0, Some("ITEMS"), 10).len(), 2);
        assert_eq!(log.since(0, Some("other"), 10).len(), 0);
        // Reopen from the persisted blob: seq continues, never reused.
        let reopened = ChangeLog::from_segments(
            None,
            &[(
                "evora-changes-v1#00000000000000000001".to_string(),
                saved.clone(),
            )],
        )
        .unwrap();
        assert_eq!(reopened.latest_seq(), 2);
        assert_eq!(reopened.since(0, None, 10), events);
        let more = reopened
            .append(
                vec![pending(ChangeOp::Delete, 1, 10)],
                6,
                100,
                None,
                |_, _| Ok(()),
            )
            .unwrap();
        assert_eq!(more[0].seq, 3);
        // Persistence failure publishes nothing.
        let failed = reopened.append(
            vec![pending(ChangeOp::Insert, 9, 1)],
            7,
            101,
            None,
            |_, _| Err(VaziError::internal("disk full")),
        );
        assert!(failed.is_err());
        assert_eq!(reopened.latest_seq(), 3);
    }
}
