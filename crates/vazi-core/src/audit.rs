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
use std::io::{BufRead, BufReader, Read, Write};
use std::path::Path;
use std::sync::Mutex;

pub const AUDIT_FILE: &str = "audit.log";
pub const DEFAULT_MAX_BYTES: u64 = 10 * 1024 * 1024;
pub const DEFAULT_KEEP: usize = 5;

fn rotation_limits() -> (u64, usize) {
    let max = std::env::var("VAZI_AUDIT_MAX_BYTES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(DEFAULT_MAX_BYTES);
    // Cap `keep`: it drives rename/read loops over audit.log.<i>,
    // so an absurd env value must not turn one append into a
    // million filesystem operations.
    let keep = std::env::var("VAZI_AUDIT_KEEP")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(DEFAULT_KEEP)
        .min(1000);
    (max, keep)
}

/// Serialises append+rotation within this process; the lock file
/// below extends that across processes (CLI + server appending to
/// the same data dir). Without it, two concurrent appends could
/// both rotate (one rename clobbering the other's rotated file)
/// or append into a file being renamed away, losing events.
static APPEND_LOCK: Mutex<()> = Mutex::new(());

struct AuditLock {
    _guard: std::sync::MutexGuard<'static, ()>,
    #[cfg(unix)]
    _file: Option<std::fs::File>,
}

fn acquire_audit_lock(data_dir: &Path) -> Result<AuditLock> {
    let guard = APPEND_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    #[cfg(unix)]
    let file = {
        use std::os::unix::io::AsRawFd;
        extern "C" {
            fn flock(fd: i32, operation: i32) -> i32;
        }
        const LOCK_EX: i32 = 2;
        // A stable lock-file inode: flocking audit.log itself would
        // not exclude a process that opens the path after rotation
        // renamed it. Best-effort: if the lock file cannot be
        // created (read-only dir), the append below surfaces the
        // real error; the in-process mutex still applies.
        match std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(data_dir.join("audit.lock"))
        {
            Ok(f) => {
                // SAFETY: plain libc flock on our own open fd;
                // released by the kernel when the fd closes.
                let _ = unsafe { flock(f.as_raw_fd(), LOCK_EX) };
                Some(f)
            }
            Err(_) => None,
        }
    };
    Ok(AuditLock {
        _guard: guard,
        #[cfg(unix)]
        _file: file,
    })
}

/// Rotate audit.log -> audit.log.1 -> ... keeping `keep` files.
/// Serialised with appends (see `APPEND_LOCK`).
pub fn rotate_if_needed(data_dir: &Path, max_bytes: u64, keep: usize) {
    let _lock = acquire_audit_lock(data_dir);
    rotate_if_needed_locked(data_dir, max_bytes, keep);
}

fn rotate_if_needed_locked(data_dir: &Path, max_bytes: u64, keep: usize) {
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
///
/// Covers `key=value`, `key: value`, JSON (`"password": "…"`,
/// `'token':'…'`), quoted values with spaces (`password="a b"`),
/// `Authorization: Bearer <token>` (the token after the scheme,
/// not just the word Bearer), and a bare `Bearer <token>`.
pub fn sanitize(text: &str) -> String {
    let mut out = String::with_capacity(text.len().min(512));
    let lower = text.to_ascii_lowercase();
    let mut i = 0usize;
    let bytes = text.as_bytes();
    // Skip a secret value starting at `j`: a quoted string to its
    // closing quote, otherwise up to a delimiter. A leading
    // "Bearer " scheme word is skipped too, so the credential
    // after it is what gets redacted.
    let skip_value = |mut j: usize| -> usize {
        while j < bytes.len() && matches!(bytes[j], b' ' | b'\t') {
            j += 1;
        }
        if lower[j..].starts_with("bearer")
            && bytes
                .get(j + 6)
                .map(|b| matches!(b, b' ' | b'\t'))
                .unwrap_or(false)
        {
            j += 6;
            while j < bytes.len() && matches!(bytes[j], b' ' | b'\t') {
                j += 1;
            }
        }
        if j < bytes.len() && matches!(bytes[j], b'"' | b'\'') {
            let quote = bytes[j];
            j += 1;
            while j < bytes.len() && bytes[j] != quote {
                if bytes[j] == b'\\' {
                    j += 1;
                }
                j += 1;
            }
            return (j + 1).min(bytes.len());
        }
        while j < bytes.len()
            && !matches!(
                bytes[j],
                b' ' | b'\t' | b',' | b';' | b'\n' | b'\r' | b'"' | b'\'' | b'}' | b']' | b'&'
            )
        {
            j += 1;
        }
        j
    };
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
            "api-key",
            "x-api-key",
            "bearer",
        ] {
            if !lower[i..].starts_with(key) {
                continue;
            }
            let after = i + key.len();
            if key == "bearer" {
                // Bare scheme: "Bearer <credential>".
                if bytes
                    .get(after)
                    .map(|b| matches!(b, b' ' | b'\t'))
                    .unwrap_or(false)
                {
                    out.push_str(&text[i..after]);
                    out.push_str(" <redacted>");
                    i = skip_value(after);
                    redacted = true;
                }
                break;
            }
            // Between key and separator JSON puts a quote:
            // "password": "…" — allow quote/space padding, then
            // require '=' or ':' so ordinary words ("token count
            // is 5") are not redacted.
            let mut j = after;
            while j < bytes.len() && matches!(bytes[j], b' ' | b'\t' | b'"' | b'\'') {
                j += 1;
            }
            if j < bytes.len() && matches!(bytes[j], b'=' | b':') {
                out.push_str(&text[i..after]);
                out.push_str("=<redacted>");
                i = skip_value(j + 1);
                redacted = true;
            }
            break;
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
    let _lock = acquire_audit_lock(data_dir)?;
    rotate_if_needed_locked(data_dir, max_bytes, keep);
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

/// Longest audit line accepted when reading. Written fields are
/// sanitised to <=512 bytes each, so a legitimate line is a few
/// KiB; anything longer is corruption and is skipped without
/// allocating it whole.
const MAX_AUDIT_LINE_BYTES: u64 = 64 * 1024;

/// Read events (oldest first), optionally filtered by category,
/// returning at most the most recent `limit`.
///
/// Bounded: files are streamed line by line and only the last
/// `limit` matching events are retained (the old implementation
/// read every rotated file wholly into one String). Read errors
/// other than a missing file propagate — rotated-file errors used
/// to be silently swallowed, hiding lost history.
pub fn read(data_dir: &Path, category: Option<&str>, limit: usize) -> Result<Vec<AuditEvent>> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let (_, keep) = rotation_limits();
    let mut events: std::collections::VecDeque<AuditEvent> = std::collections::VecDeque::new();
    // Oldest rotated file first, current file last.
    let mut paths: Vec<std::path::PathBuf> = (1..=keep.max(1))
        .rev()
        .map(|i| data_dir.join(format!("{AUDIT_FILE}.{i}")))
        .collect();
    paths.push(data_dir.join(AUDIT_FILE));
    for path in paths {
        let file = match std::fs::File::open(&path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        let mut reader = BufReader::new(file);
        loop {
            let mut line = String::new();
            let n = reader
                .by_ref()
                .take(MAX_AUDIT_LINE_BYTES)
                .read_line(&mut line)?;
            if n == 0 {
                break;
            }
            if !line.ends_with('\n') && n as u64 >= MAX_AUDIT_LINE_BYTES {
                // Over-long line: discard through its newline in
                // bounded chunks, then skip it as corrupt.
                loop {
                    let buf = reader.fill_buf()?;
                    if buf.is_empty() {
                        break;
                    }
                    match buf.iter().position(|b| *b == b'\n') {
                        Some(pos) => {
                            reader.consume(pos + 1);
                            break;
                        }
                        None => {
                            let len = buf.len();
                            reader.consume(len);
                        }
                    }
                }
                continue;
            }
            let line = line.trim_end_matches(['\n', '\r']);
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
                if events.len() >= limit {
                    events.pop_front();
                }
                events.push_back(event);
            }
        }
    }
    Ok(events.into_iter().collect())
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

    /// Audit tests share process env (rotation limits): serialise.
    static ENV_LOCK: Mutex<()> = Mutex::new(());

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("vazi-audit-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn append_read_roundtrip_and_filter() {
        let _env = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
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
        let _env = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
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
        let _env = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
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
    #[test]
    fn secrets_redacted_in_json_bearer_and_quoted_forms() {
        for (input, secret) in [
            (r#"{"password": "hunter2", "user": "bob"}"#, "hunter2"),
            (r#"{'token':'abc123'}"#, "abc123"),
            ("Authorization: Bearer abc123 role=admin", "abc123"),
            ("bearer abc123", "abc123"),
            ("password=\"correct horse\" user=bob", "correct"),
            ("x-api-key: abc123", "abc123"),
            ("api-key=abc123", "abc123"),
        ] {
            let out = sanitize(input);
            assert!(!out.contains(secret), "{input:?} -> {out:?}");
            assert!(out.contains("<redacted>"), "{input:?} -> {out:?}");
        }
        // Ordinary prose mentioning a key word is not redacted.
        assert_eq!(sanitize("token count is 5"), "token count is 5");
    }

    #[test]
    fn concurrent_appends_lose_no_events() {
        let _env = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = temp_dir("concurrent");
        let dir = std::sync::Arc::new(dir);
        let mut handles = Vec::new();
        for t in 0..8 {
            let dir = dir.clone();
            handles.push(std::thread::spawn(move || {
                for i in 0..25 {
                    append(
                        &dir,
                        "auth",
                        "alice",
                        "login",
                        "success",
                        &format!("t={t} seq={i}"),
                    )
                    .unwrap();
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(read(&dir, Some("auth"), 1000).unwrap().len(), 200);
    }

    #[test]
    fn read_is_bounded_and_skips_overlong_lines() {
        let _env = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = temp_dir("bounded");
        append(&dir, "auth", "alice", "login", "success", "seq=1").unwrap();
        // Corrupt over-long line between valid events.
        {
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(dir.join(AUDIT_FILE))
                .unwrap();
            f.write_all(&vec![b'x'; 200_000]).unwrap();
            f.write_all(b"\n").unwrap();
        }
        append(&dir, "auth", "alice", "login", "success", "seq=2").unwrap();
        let events = read(&dir, Some("auth"), 100).unwrap();
        assert_eq!(events.len(), 2);
        assert!(events[1].detail.contains("seq=2"));
        // limit keeps only the most recent.
        assert_eq!(read(&dir, Some("auth"), 1).unwrap().len(), 1);
    }
}
