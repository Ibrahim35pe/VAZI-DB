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
//! unbounded on disk; in RAM only segment metadata plus a bounded
//! tail of recent events are kept (older events load from their
//! segment blob on demand). Since Phase 13 each append persists only its own segment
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

/// One persisted segment's seq range. Segment text lives in a
/// storage blob and is loaded on demand; only this metadata (and a
/// bounded tail of recent events) stays in RAM. Retaining every
/// event in memory was a second RAM ceiling (~1 KiB/row measured
/// during bulk load) on top of MVCC version payloads.
#[derive(Debug, Clone)]
struct SegmentMeta {
    key: String,
    first_seq: u64,
    last_seq: u64,
}

/// Recent events kept in RAM; older events load from segments.
const TAIL_CAPACITY: usize = 8192;

#[derive(Default)]
struct ChangeState {
    segments: Vec<SegmentMeta>,
    tail: Vec<ChangeEvent>,
    next_seq: u64,
    total: usize,
}

/// Segment fetch: `Ok(None)` = absent, `Err` = present but
/// corrupt/unreadable (must never be treated as absent or panic).
type SegmentLoader = std::sync::Arc<dyn Fn(&str) -> Result<Option<String>> + Send + Sync>;

/// Disk-backed view of the durable log + wait/notify for
/// subscribers. Events are persisted as segment blobs before
/// publish (see `append`); reads older than the in-RAM tail load
/// the covering segments through `loader`.
pub struct ChangeLog {
    state: Mutex<ChangeState>,
    changed: Condvar,
    loader: SegmentLoader,
}

/// (first_seq, last_seq, count) of a segment text, scanning only
/// the seq field of each line (no value decoding).
fn seq_range(text: &str) -> Option<(u64, u64, usize)> {
    let mut first = None;
    let mut last = 0u64;
    let mut count = 0usize;
    for line in text.lines() {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some(seq) = line.split('\t').next().and_then(|f| f.parse::<u64>().ok()) {
            if first.is_none() {
                first = Some(seq);
            }
            last = last.max(seq);
            count += 1;
        }
    }
    first.map(|f| (f, last, count))
}

impl ChangeLog {
    pub fn from_blob(text: Option<&str>) -> Result<Self> {
        Self::from_segments(text, &[])
    }

    /// Compatibility constructor from in-memory texts (tests and
    /// legacy callers); production open uses `from_disk` so segment
    /// texts are never all materialised.
    pub fn from_segments(legacy: Option<&str>, segments: &[(String, String)]) -> Result<Self> {
        let mut map: std::collections::HashMap<String, String> = segments.iter().cloned().collect();
        if let Some(text) = legacy {
            map.insert(CHANGES_BLOB_KEY.to_string(), text.to_string());
        }
        let keys: Vec<String> = segments.iter().map(|(k, _)| k.clone()).collect();
        Self::from_disk(
            legacy.is_some_and(|t| !t.is_empty()),
            keys,
            std::sync::Arc::new(move |key| Ok(map.get(key).cloned())),
        )
    }

    /// Open from segment keys only: the loader fetches one
    /// segment's text by blob key on demand. Only the legacy blob
    /// (if any) and the last segment are scanned (seq fields only)
    /// to establish `next_seq`; earlier segment ranges derive from
    /// the next segment's first seq (seqs are contiguous).
    pub fn from_disk(
        legacy_present: bool,
        mut segment_keys: Vec<String>,
        loader: SegmentLoader,
    ) -> Result<Self> {
        segment_keys.sort();
        segment_keys.dedup();
        let mut segments: Vec<SegmentMeta> = Vec::new();
        let mut total = 0usize;
        if legacy_present {
            if let Some(text) = loader(CHANGES_BLOB_KEY)? {
                if let Some((first, last, count)) = seq_range(&text) {
                    segments.push(SegmentMeta {
                        key: CHANGES_BLOB_KEY.to_string(),
                        first_seq: first,
                        last_seq: last,
                    });
                    total += count;
                }
            }
        }
        let firsts: Vec<u64> = segment_keys
            .iter()
            .filter_map(|key| {
                key.rsplit('#')
                    .next()
                    .and_then(|suffix| suffix.parse::<u64>().ok())
                    .map(|first| (key.clone(), first))
            })
            .map(|(_, first)| first)
            .collect();
        let parsed_keys: Vec<String> = segment_keys
            .into_iter()
            .filter(|key| {
                key.rsplit('#')
                    .next()
                    .is_some_and(|suffix| suffix.parse::<u64>().is_ok())
            })
            .collect();
        for (i, (key, first)) in parsed_keys.iter().zip(firsts.iter()).enumerate() {
            let last = if i + 1 < firsts.len() {
                firsts[i + 1].saturating_sub(1)
            } else {
                // Last segment: scan its seq fields for the true end.
                match loader(key)?.and_then(|text| seq_range(&text)) {
                    Some((_, last, _)) => last,
                    None => *first,
                }
            };
            if last >= *first {
                total += (last - first + 1) as usize;
            }
            segments.push(SegmentMeta {
                key: key.clone(),
                first_seq: *first,
                last_seq: last,
            });
        }
        segments.sort_by_key(|s| s.first_seq);
        // Legacy blob and segments should not overlap (segments start
        // after the legacy log ends), but a crash-era duplicate range
        // must not double-count: `since` dedups by seq, and total is
        // corrected for a contiguous overlap here.
        if segments.len() > 1 {
            let legacy = &segments[0];
            let next = &segments[1];
            if legacy.key == CHANGES_BLOB_KEY && next.first_seq <= legacy.last_seq {
                let overlap = legacy.last_seq.min(next.last_seq) - next.first_seq + 1;
                total = total.saturating_sub(overlap as usize);
            }
        }
        let next_seq = segments.iter().map(|s| s.last_seq + 1).max().unwrap_or(1);
        Ok(Self {
            state: Mutex::new(ChangeState {
                segments,
                tail: Vec::new(),
                next_seq,
                total,
            }),
            changed: Condvar::new(),
            loader,
        })
    }

    pub fn latest_seq(&self) -> u64 {
        let state = self.state.lock().unwrap();
        state.next_seq.saturating_sub(1)
    }

    pub fn commit_seq_at_timestamp(&self, micros: i64) -> u64 {
        // Flashback path: scan segment texts on demand (transient),
        // plus the in-RAM tail.
        let (segments, tail) = {
            let state = self.state.lock().unwrap();
            (state.segments.clone(), state.tail.clone())
        };
        let tail_first = tail.first().map(|e| e.seq).unwrap_or(u64::MAX);
        let mut best = 0u64;
        for segment in &segments {
            if segment.first_seq >= tail_first {
                continue;
            }
            if let Ok(Some(text)) = (self.loader)(&segment.key) {
                if let Ok(events) = deserialize(&text) {
                    for e in events {
                        if e.committed_at_micros > 0 && e.committed_at_micros <= micros {
                            best = best.max(e.commit_seq);
                        }
                    }
                }
            }
        }
        for e in &tail {
            if e.committed_at_micros > 0 && e.committed_at_micros <= micros {
                best = best.max(e.commit_seq);
            }
        }
        best
    }

    pub fn len(&self) -> usize {
        self.state.lock().unwrap().total
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Infallible compatibility wrapper over [`Self::try_since`]:
    /// a corrupt segment is logged loudly and the events collected
    /// before it are returned — never a panic, and never an empty
    /// page masquerading as "no events" when earlier events exist.
    /// The error itself cannot be surfaced through this signature,
    /// so new callers must use `try_since`.
    pub fn since(&self, since: u64, table: Option<&str>, limit: usize) -> Vec<ChangeEvent> {
        let (events, error) = self.since_partial(since, table, limit);
        if let Some(e) = error {
            eprintln!(
                "vazi: change log read failed after {} event(s): {}",
                events.len(),
                e.message
            );
        }
        events
    }

    /// Events with `seq > since`, optionally filtered by table
    /// (case-insensitive), oldest first, at most `limit`. Segments
    /// older than the in-RAM tail are loaded on demand, in order,
    /// stopping once `limit` matches are collected. A
    /// missing/corrupt segment is an error, not a panic and not
    /// silently skipped events.
    pub fn try_since(
        &self,
        since: u64,
        table: Option<&str>,
        limit: usize,
    ) -> Result<Vec<ChangeEvent>> {
        let (events, error) = self.since_partial(since, table, limit);
        match error {
            Some(e) => Err(e),
            None => Ok(events),
        }
    }

    /// [`Self::try_since`] keeping the events collected before a
    /// corrupt/missing segment, for the infallible compatibility
    /// wrappers. The error is returned alongside, never swallowed
    /// here.
    fn since_partial(
        &self,
        since: u64,
        table: Option<&str>,
        limit: usize,
    ) -> (Vec<ChangeEvent>, Option<VaziError>) {
        let (segments, tail) = {
            let state = self.state.lock().unwrap();
            (state.segments.clone(), state.tail.clone())
        };
        let tail_first = tail.first().map(|e| e.seq).unwrap_or(u64::MAX);
        let matches = |e: &ChangeEvent| {
            e.seq > since
                && table
                    .map(|t| e.table.eq_ignore_ascii_case(t))
                    .unwrap_or(true)
        };
        let mut out: Vec<ChangeEvent> = Vec::new();
        for segment in &segments {
            if out.len() >= limit {
                break;
            }
            if segment.last_seq <= since || segment.first_seq >= tail_first {
                continue;
            }
            let text = match (self.loader)(&segment.key) {
                Ok(Some(text)) => text,
                Ok(None) => {
                    return (
                        out,
                        Some(VaziError::corrupt(format!(
                            "change log segment {} missing from storage (corrupt database)",
                            segment.key
                        ))),
                    );
                }
                Err(e) => return (out, Some(e)),
            };
            let events = match deserialize(&text) {
                Ok(events) => events,
                Err(e) => {
                    return (
                        out,
                        Some(VaziError::corrupt(format!(
                            "change log segment {} unreadable: {}",
                            segment.key, e.message
                        ))),
                    );
                }
            };
            for event in events {
                // Segment may overlap the in-RAM tail (tail holds the
                // newest events, which also live in their segments):
                // segment copies at/after tail_first are served from
                // the tail below, never twice. Seq dedup also covers
                // a legacy/segment overlap range.
                if event.seq >= tail_first {
                    continue;
                }
                if out.last().is_some_and(|last| event.seq <= last.seq) {
                    continue;
                }
                if matches(&event) {
                    out.push(event);
                    if out.len() >= limit {
                        break;
                    }
                }
            }
        }
        for event in tail {
            if out.len() >= limit {
                break;
            }
            if matches(&event) {
                out.push(event);
            }
        }
        (out, None)
    }

    /// Infallible compatibility wrapper over [`Self::try_wait_since`]:
    /// a corrupt segment is logged loudly and the events collected
    /// before it are returned. Client-facing callers must use
    /// `try_wait_since` so corruption is never mistaken for
    /// "no events".
    pub fn wait_since(
        &self,
        since: u64,
        table: Option<&str>,
        limit: usize,
        timeout: Duration,
    ) -> Vec<ChangeEvent> {
        let (events, error) = self.wait_partial(since, table, limit, timeout);
        if let Some(e) = error {
            eprintln!(
                "vazi: change log read failed after {} event(s): {}",
                events.len(),
                e.message
            );
        }
        events
    }

    /// Block until at least one event with `seq > since` exists or the
    /// timeout elapses; returns whatever is available then. A
    /// missing/corrupt segment is an error (see [`Self::try_since`]).
    pub fn try_wait_since(
        &self,
        since: u64,
        table: Option<&str>,
        limit: usize,
        timeout: Duration,
    ) -> Result<Vec<ChangeEvent>> {
        let (events, error) = self.wait_partial(since, table, limit, timeout);
        match error {
            Some(e) => Err(e),
            None => Ok(events),
        }
    }

    fn wait_partial(
        &self,
        since: u64,
        table: Option<&str>,
        limit: usize,
        timeout: Duration,
    ) -> (Vec<ChangeEvent>, Option<VaziError>) {
        let deadline = std::time::Instant::now() + timeout;
        // Latest seq already checked by since() and found to have no
        // matching event (e.g. table filter): waiting must not
        // busy-spin re-checking it until the deadline.
        let mut checked_latest = since;
        loop {
            let (out, error) = self.since_partial(since, table, limit);
            if error.is_some() || !out.is_empty() {
                return (out, error);
            }
            let now = std::time::Instant::now();
            if now >= deadline {
                return (Vec::new(), None);
            }
            let state = self.state.lock().unwrap();
            // Re-check under the lock so an append between since()
            // and waiting cannot be missed (append notifies after
            // publishing under the same lock).
            let latest = state.next_seq.saturating_sub(1);
            if latest > checked_latest {
                checked_latest = latest;
                drop(state);
                continue;
            }
            let _ = self.changed.wait_timeout(state, deadline - now).unwrap();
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
        state.segments.push(SegmentMeta {
            key: segment_key,
            first_seq: new_events[0].seq,
            last_seq: seq - 1,
        });
        state.total += new_events.len();
        state.tail.extend(new_events.iter().cloned());
        if state.tail.len() > TAIL_CAPACITY {
            let excess = state.tail.len() - TAIL_CAPACITY;
            state.tail.drain(..excess);
        }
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

    #[test]
    fn tail_eviction_reads_old_events_from_segments() {
        // Disk-backed log: after the bounded tail evicts, old events
        // still read correctly from their segment blobs, and reopen
        // needs only segment keys.
        let store = std::sync::Arc::new(Mutex::new(
            std::collections::HashMap::<String, String>::new(),
        ));
        let loader_store = std::sync::Arc::clone(&store);
        let log = ChangeLog::from_disk(
            false,
            Vec::new(),
            std::sync::Arc::new(move |key| Ok(loader_store.lock().unwrap().get(key).cloned())),
        )
        .unwrap();
        for batch in 0..10u64 {
            let pending: Vec<PendingChange> = (0..1000u64)
                .map(|i| pending(ChangeOp::Insert, batch * 1000 + i + 1, i as i64))
                .collect();
            let store2 = std::sync::Arc::clone(&store);
            log.append(pending, batch + 1, batch + 1, None, |key, text| {
                store2
                    .lock()
                    .unwrap()
                    .insert(key.to_string(), text.to_string());
                Ok(())
            })
            .unwrap();
        }
        assert_eq!(log.len(), 10_000);
        assert_eq!(log.latest_seq(), 10_000);
        assert!(log.state.lock().unwrap().tail.len() <= TAIL_CAPACITY);
        let first = log.since(0, None, 5);
        assert_eq!(first.len(), 5);
        assert_eq!(first[0].seq, 1);
        let middle = log.since(5_000, None, 3);
        assert_eq!(middle[0].seq, 5_001);
        // Reopen from keys only.
        let keys: Vec<String> = store.lock().unwrap().keys().cloned().collect();
        let loader_store = std::sync::Arc::clone(&store);
        let reopened = ChangeLog::from_disk(
            false,
            keys,
            std::sync::Arc::new(move |key| Ok(loader_store.lock().unwrap().get(key).cloned())),
        )
        .unwrap();
        assert_eq!(reopened.len(), 10_000);
        assert_eq!(reopened.latest_seq(), 10_000);
        assert_eq!(reopened.since(9_998, None, 10).len(), 2);
        assert_eq!(reopened.since(0, None, 2)[1].seq, 2);
        // No duplicates across segment/tail boundary.
        let all = log.since(0, None, 20_000);
        assert_eq!(all.len(), 10_000);
        assert!(all.windows(2).all(|w| w[1].seq == w[0].seq + 1));
        // Table filter with newer non-matching events must wait out
        // the timeout, not busy-spin (returns empty either way; the
        // spin would burn CPU for the whole timeout).
        let waited = log.wait_since(0, Some("other"), 10, Duration::from_millis(50));
        assert!(waited.is_empty());
    }
    #[test]
    fn try_wait_since_surfaces_corruption_not_empty_page() {
        // Regression: client feeds used the infallible wait, so a
        // corrupt segment looked exactly like "no events" forever.
        let store = std::sync::Arc::new(Mutex::new(
            std::collections::HashMap::<String, String>::new(),
        ));
        let loader_store = std::sync::Arc::clone(&store);
        let log = ChangeLog::from_disk(
            false,
            Vec::new(),
            std::sync::Arc::new(move |key| Ok(loader_store.lock().unwrap().get(key).cloned())),
        )
        .unwrap();
        for batch in 0..2u64 {
            let store2 = std::sync::Arc::clone(&store);
            log.append(
                vec![pending(ChangeOp::Insert, batch + 1, batch as i64)],
                batch + 1,
                batch + 1,
                None,
                |key, text| {
                    store2
                        .lock()
                        .unwrap()
                        .insert(key.to_string(), text.to_string());
                    Ok(())
                },
            )
            .unwrap();
        }
        // Corrupt the first segment, reopen from keys (last segment
        // is intact, so open succeeds; reading from seq 0 must fail).
        let first_key = format!("{CHANGES_BLOB_KEY}#{:020}", 1);
        store
            .lock()
            .unwrap()
            .insert(first_key, "1\tgarbage".to_string());
        let keys: Vec<String> = store.lock().unwrap().keys().cloned().collect();
        let loader_store = std::sync::Arc::clone(&store);
        let reopened = ChangeLog::from_disk(
            false,
            keys,
            std::sync::Arc::new(move |key| Ok(loader_store.lock().unwrap().get(key).cloned())),
        )
        .unwrap();
        assert!(reopened.try_since(0, None, 10).is_err());
        assert!(reopened
            .try_wait_since(0, None, 10, Duration::from_millis(10))
            .is_err());
        // Compatibility wrapper still never panics.
        assert!(reopened
            .wait_since(0, None, 10, Duration::from_millis(10))
            .is_empty());
    }

    #[test]
    fn corrupt_segment_is_an_error_not_a_panic() {
        // Segment key exists but its blob is corrupt: open (last
        // segment scan) and try_since must error, since() must not
        // panic.
        let log = ChangeLog::from_disk(
            false,
            vec![format!("{CHANGES_BLOB_KEY}#1")],
            std::sync::Arc::new(|_| Err(VaziError::corrupt("chunk missing"))),
        );
        assert!(log.is_err(), "corrupt last segment fails open");
        let log = ChangeLog::from_segments(
            None,
            &[(format!("{CHANGES_BLOB_KEY}#1"), "not-a-segment".to_string())],
        )
        .unwrap();
        assert!(log.try_since(0, None, 10).is_err());
        assert!(log.since(0, None, 10).is_empty());
    }
    #[test]
    fn compatibility_wrappers_return_events_before_corrupt_segment() {
        // Regression: since()/wait_since() discarded every event
        // collected before a corrupt segment and returned an empty
        // page, contradicting their own docs and looking exactly
        // like "no events". They now return the partial page (and
        // log loudly); try_* still surfaces the error.
        let store = std::sync::Arc::new(Mutex::new(
            std::collections::HashMap::<String, String>::new(),
        ));
        let loader_store = std::sync::Arc::clone(&store);
        let log = ChangeLog::from_disk(
            false,
            Vec::new(),
            std::sync::Arc::new(move |key| Ok(loader_store.lock().unwrap().get(key).cloned())),
        )
        .unwrap();
        for batch in 0..3u64 {
            let store2 = std::sync::Arc::clone(&store);
            log.append(
                vec![pending(ChangeOp::Insert, batch + 1, batch as i64)],
                batch + 1,
                batch + 1,
                None,
                |key, text| {
                    store2
                        .lock()
                        .unwrap()
                        .insert(key.to_string(), text.to_string());
                    Ok(())
                },
            )
            .unwrap();
        }
        // Corrupt the middle segment; first and last stay intact.
        let middle_key = format!("{CHANGES_BLOB_KEY}#{:020}", 2);
        store
            .lock()
            .unwrap()
            .insert(middle_key, "2\tgarbage".to_string());
        let keys: Vec<String> = store.lock().unwrap().keys().cloned().collect();
        let loader_store = std::sync::Arc::clone(&store);
        let reopened = ChangeLog::from_disk(
            false,
            keys,
            std::sync::Arc::new(move |key| Ok(loader_store.lock().unwrap().get(key).cloned())),
        )
        .unwrap();
        assert!(reopened.try_since(0, None, 10).is_err());
        assert!(reopened
            .try_wait_since(0, None, 10, Duration::from_millis(10))
            .is_err());
        let partial = reopened.since(0, None, 10);
        assert_eq!(partial.len(), 1, "events before corruption: {partial:?}");
        assert_eq!(partial[0].seq, 1);
        let waited = reopened.wait_since(0, None, 10, Duration::from_millis(10));
        assert_eq!(waited.len(), 1);
        assert_eq!(waited[0].seq, 1);
    }
}
