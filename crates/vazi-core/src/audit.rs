//! Phase 13: persisted append-only audit log (`<data_dir>/audit.log`).
//!
//! One tab-separated line per event:
//! `ts_micros \t category \t actor \t action \t outcome \t detail`
//! Fields are escaped (`\\`, `\t`, `\n`, `\r`) so a line never spans
//! records. Secrets must never be written: callers pass only names,
//! roles, ids and outcomes, and [`sanitize`] additionally redacts any
//! `password=…` / `token=…` / `secret=…` style fragment defensively.
//! Appends are fsynced; the file is created 0600 on Unix.
//!
//! Phase B rotation: when `audit.log` exceeds the size cap
//! (`VAZI_AUDIT_MAX_BYTES`, default 10 MiB; 0 disables), it is
//! renamed to `audit.log.1`, older files shift up, and at most
//! `VAZI_AUDIT_KEEP` (default 5) rotated files are kept. `read`
//! spans rotated files oldest-first so history is not lost at the
//! rotation boundary.

use crate::{Result, VaziError};
use std::io::Write;
use std::path::Path;

pub const AUDIT_FILE: &str = "audit.log";
pub const DEFAULT_MAX_BYTES: u64 = 10 * 1024 * 1024;
pub const DEFAULT_KEEP: usize = 5;

fn rotation_limits() -> (u64, usize) {
    let max = std::env::var("VAZI_AUDIT_MAX_BYTES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(DEFAULT_MAX_BYTES);
    let keep = std::env::var("VAZI_AUDIT_KEEP")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(DEFAULT_KEEP);
    (max, keep)
}

/// Rotate audit.log -> audit.log.1 -> ... keeping `keep` files.
pub fn rotate_if_needed(data_dir: &Path, max_bytes: u64, keep: usize) {
    if max_bytes == 0 || keep == 0 {
        return;
    }
    let path = data_dir.join(AUDIT_FILE);
    let size = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
    if size < max_bytes {
        return;
    }
    // Shift older files up, dropping the oldest beyond `keep`.
    for i in (1..=keep).rev() {
        let src = if i == 1 {
            path.clone()
        } else {
            data_dir.join(format!("{AUDIT_FILE}.{}", i - 1))
        };
        let dst = data_dir.join(format!("{AUDIT_FILE}.{i}"));
        if src.exists() {
            let _ = std::fs::rename(&src, &dst);
        }
    }
}

/// Current audit.log size in bytes (metrics).
pub fn audit_bytes(data_dir: &Path) -> u64 {
    std::fs::metadata(data_dir.join(AUDIT_FILE))
        .map(|m| m.len())
        .unwrap_or(0)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditEvent {
    pub ts_micros: i64,
    pub category: String,
    pub actor: String,
    pub action: String,
    pub outcome: String,
    pub detail: String,
}

pub fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

/// Redact secret-looking fragments and bound field length.
pub fn sanitize(text: &str) -> String {
    let mut out = String::with_capacity(text.len().min(512));
    let lower = text.to_ascii_lowercase();
    let mut i = 0usize;
    let bytes = text.as_bytes();
    while i < bytes.len() && out.len() < 512 {
        let mut redacted = false;
        for key in [
            "password",
            "passwd",
            "token",
            "secret",
            "authorization",
            "api_key",
            "apikey",
        ] {
            if lower[i..].starts_with(key) {
                let after = i + key.len();
                let rest = &text[after..];
                let rest_trim = rest.trim_start_matches([' ', '\t']);
                if rest_trim.starts_with('=') || rest_trim.starts_with(':') {
                    out.push_str(&text[i..after]);
                    out.push_str("=<redacted>");
                    // Skip the value: up to whitespace/comma/semicolon.
                    let mut j = after + (rest.len() - rest_trim.len()) + 1;
                    while j < bytes.len() && matches!(bytes[j], b' ' | b'\t') {
                        j += 1;
                    }
                    while j < bytes.len() && !matches!(bytes[j], b' ' | b'\t' | b',' | b';' | b'\n')
                    {
                        j += 1;
                    }
                    i = j;
                    redacted = true;
                    break;
                }
            }
        }
        if redacted {
            continue;
        }
        // Push one full UTF-8 char.
        let ch_len = utf8_len(bytes[i]);
        let end = (i + ch_len).min(bytes.len());
        out.push_str(&text[i..end]);
        i = end;
    }
    out
}

fn utf8_len(first: u8) -> usize {
    if first < 0x80 {
        1
    } else if first >> 5 == 0b110 {
        2
    } else if first >> 4 == 0b1110 {
        3
    } else {
        4
    }
}

fn escape(field: &str) -> String {
    let mut out = String::with_capacity(field.len());
    for ch in field.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            other => out.push(other),
        }
    }
    out
}

fn unescape(field: &str) -> String {
    let mut out = String::with_capacity(field.len());
    let mut chars = field.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            match chars.next() {
                Some('t') => out.push('\t'),
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('\\') => out.push('\\'),
                Some(other) => {
                    out.push('\\');
                    out.push(other);
                }
                None => out.push('\\'),
            }
        } else {
            out.push(ch);
        }
    }
    out
}

/// Append one event to `<data_dir>/audit.log` (fsync before returning).
/// Best-effort callers may ignore errors, but the error is returned so
/// admin/backup paths can surface it.
pub fn append(
    data_dir: &Path,
    category: &str,
    actor: &str,
    action: &str,
    outcome: &str,
    detail: &str,
) -> Result<AuditEvent> {
    std::fs::create_dir_all(data_dir)?;
    let event = AuditEvent {
        ts_micros: now_micros(),
        category: sanitize(category),
        actor: sanitize(actor),
        action: sanitize(action),
        outcome: sanitize(outcome),
        detail: sanitize(detail),
    };
    let line = format!(
        "{}\t{}\t{}\t{}\t{}\t{}\n",
        event.ts_micros,
        escape(&event.category),
        escape(&event.actor),
        escape(&event.action),
        escape(&event.outcome),
        escape(&event.detail)
    );
    let (max_bytes, keep) = rotation_limits();
    rotate_if_needed(data_dir, max_bytes, keep);
    let path = data_dir.join(AUDIT_FILE);
    let mut options = std::fs::OpenOptions::new();
    options.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&path)?;
    file.write_all(line.as_bytes())?;
    file.sync_all()?;
    Ok(event)
}

/// Read events (oldest first), optionally filtered by category,
/// returning at most the most recent `limit`.
pub fn read(data_dir: &Path, category: Option<&str>, limit: usize) -> Result<Vec<AuditEvent>> {
    // Oldest rotated file first, current file last.
    let (_, keep) = rotation_limits();
    let mut text = String::new();
    for i in (1..=keep.max(1)).rev() {
        if let Ok(part) = std::fs::read_to_string(data_dir.join(format!("{AUDIT_FILE}.{i}"))) {
            text.push_str(&part);
        }
    }
    match std::fs::read_to_string(data_dir.join(AUDIT_FILE)) {
        Ok(part) => text.push_str(&part),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound && text.is_empty() => {
            return Ok(Vec::new())
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    let mut events = Vec::new();
    for line in text.lines() {
        let parts: Vec<&str> = line.split('\t').collect();
        if parts.len() != 6 {
            continue; // torn tail after a crash: skip, never guess
        }
        let Ok(ts_micros) = parts[0].parse::<i64>() else {
            continue;
        };
        let event = AuditEvent {
            ts_micros,
            category: unescape(parts[1]),
            actor: unescape(parts[2]),
            action: unescape(parts[3]),
            outcome: unescape(parts[4]),
            detail: unescape(parts[5]),
        };
        if category.is_none_or(|c| c == event.category) {
            events.push(event);
        }
    }
    if events.len() > limit {
        events.drain(..events.len() - limit);
    }
    Ok(events)
}

impl AuditEvent {
    pub fn describe(&self) -> String {
        format!(
            "{} {} actor={} action={} outcome={} {}",
            self.ts_micros, self.category, self.actor, self.action, self.outcome, self.detail
        )
    }
}

pub fn invalid_category(category: &str) -> VaziError {
    VaziError::invalid(format!(
        "unknown audit category {category:?}; expected auth|permission|schema|migration|backup|restore|admin|replication"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("vazi-audit-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn append_read_roundtrip_and_filter() {
        let dir = temp_dir("roundtrip");
        append(&dir, "auth", "alice", "login", "success", "role=admin").unwrap();
        append(
            &dir,
            "backup",
            "cli",
            "create",
            "success",
            "lsn=42\tpath=/tmp/x",
        )
        .unwrap();
        let all = read(&dir, None, 100).unwrap();
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].actor, "alice");
        assert!(all[1].detail.contains('\t'));
        assert_eq!(read(&dir, Some("auth"), 100).unwrap().len(), 1);
        assert_eq!(read(&dir, None, 1).unwrap().len(), 1);
        assert_eq!(read(&dir, None, 1).unwrap()[0].category, "backup");
    }

    #[test]
    fn secrets_are_redacted() {
        let dir = temp_dir("redact");
        append(
            &dir,
            "auth",
            "bob",
            "login",
            "failure",
            "password=hunter2 token: abc123 secret=xyz role=readonly",
        )
        .unwrap();
        let raw = std::fs::read_to_string(dir.join(AUDIT_FILE)).unwrap();
        assert!(!raw.contains("hunter2"), "{raw}");
        assert!(!raw.contains("abc123"), "{raw}");
        assert!(!raw.contains("xyz"), "{raw}");
        assert!(raw.contains("<redacted>"));
        assert!(raw.contains("role=readonly"));
    }

    #[test]
    fn rotation_keeps_history_readable() {
        let dir = temp_dir("rotation");
        std::env::set_var("VAZI_AUDIT_MAX_BYTES", "200");
        std::env::set_var("VAZI_AUDIT_KEEP", "3");
        for i in 0..30 {
            append(
                &dir,
                "auth",
                "alice",
                "login",
                "success",
                &format!("seq={i}"),
            )
            .unwrap();
        }
        std::env::remove_var("VAZI_AUDIT_MAX_BYTES");
        std::env::remove_var("VAZI_AUDIT_KEEP");
        assert!(dir.join("audit.log.1").exists(), "rotated file exists");
        let events = read(&dir, Some("auth"), 1000).unwrap();
        assert!(!events.is_empty());
        // Most recent event survives and is last.
        assert!(
            events.last().unwrap().detail.contains("seq=29"),
            "{events:?}"
        );
        // No file exceeds cap by more than one line.
        assert!(audit_bytes(&dir) < 400);
    }
}
