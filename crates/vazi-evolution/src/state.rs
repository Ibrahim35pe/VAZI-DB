//! Persisted Evolution Fabric state + the evolution lock.
//!
//! State lives in `<db-dir>/evora-evolution.txt` (versioned, escaped
//! tab-separated records, written atomically via tmp+rename), mirroring
//! the Phase-D sidecar approach: it rides along with CoW branches and
//! backups, and never touches the engine's own meta blob, so existing
//! databases open unchanged.
//!
//! The evolution lock is `<db-dir>/evora-evolution.lock`, created with
//! `create_new` (atomic on POSIX and Windows): exactly one evolution
//! operation runs at a time, across threads *and* processes. A second
//! attempt is rejected immediately with the current holder named
//! (fail-closed), or can wait with a timeout
//! ([`EvolutionLockGuard::acquire_wait`]). The guard removes the file
//! on drop only if it still holds our token. Honest limit: a crashed
//! holder leaves a stale lock file; it is never stolen silently —
//! `status` shows the holder and an operator removes the file after
//! confirming no evolution operation is running.

use crate::fabric::RegisteredClient;
use crate::{check_id, now_micros};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;
use vazi_core::{ErrorCode, Result, VaziError};

pub const EVOLUTION_FILE: &str = "evora-evolution.txt";
pub const EVOLUTION_LOCK_FILE: &str = "evora-evolution.lock";
pub const EVIDENCE_DIR: &str = "evora-evolution-evidence";

/// One gate approval, bound to the exact change + baseline revision
/// the evidence was proven against.
#[derive(Debug, Clone, PartialEq)]
pub struct GateApproval {
    pub evidence_id: String,
    pub change_hash: String,
    pub baseline_revision: Option<u64>,
    pub approver: String,
    pub approved_at_micros: i64,
    /// Set once the approved change has been activated (single-use).
    pub consumed_at_micros: Option<i64>,
}

/// Summary of one gate evidence report (full JSON+text on disk).
#[derive(Debug, Clone, PartialEq)]
pub struct EvidenceSummary {
    pub id: String,
    pub description: String,
    pub passed: bool,
    pub change_hash: String,
    pub baseline_revision: Option<u64>,
    pub created_at_micros: i64,
    pub json_path: String,
    pub text_path: String,
}

/// Summary of one data-twin generation.
#[derive(Debug, Clone, PartialEq)]
pub struct TwinSummary {
    pub dest: String,
    pub tables: u64,
    pub rows: u64,
    pub epsilon_budget: f64,
    pub epsilon_spent: f64,
    pub created_at_micros: i64,
    pub detail: String,
}

/// One ordered evolution operation in the coordinator log.
#[derive(Debug, Clone, PartialEq)]
pub struct EvolutionOperation {
    pub seq: u64,
    pub kind: String,
    pub description: String,
    /// submitted | running | approved | activated | rejected | failed | completed
    pub status: String,
    pub actor: String,
    pub at_micros: i64,
    pub detail: String,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct EvolutionState {
    pub clients: Vec<RegisteredClient>,
    pub approvals: Vec<GateApproval>,
    pub evidence: Vec<EvidenceSummary>,
    pub twins: Vec<TwinSummary>,
    pub operations: Vec<EvolutionOperation>,
    pub next_seq: u64,
}

fn esc(s: &str) -> String {
    let mut out = String::new();
    for &b in s.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn unesc(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn esc_list(items: &[String]) -> String {
    format!(
        "{}:{}",
        items.len(),
        items.iter().map(|i| esc(i)).collect::<Vec<_>>().join(",")
    )
}

fn unesc_list(s: &str) -> Vec<String> {
    let Some((count, rest)) = s.split_once(':') else {
        return Vec::new();
    };
    let count: usize = count.parse().unwrap_or(0);
    if count == 0 {
        return Vec::new();
    }
    rest.split(',').take(count).map(unesc).collect()
}

fn opt_u64(v: Option<u64>) -> String {
    v.map(|n| n.to_string()).unwrap_or_else(|| "-".into())
}
fn parse_opt_u64(s: &str) -> Option<u64> {
    s.parse().ok()
}

impl EvolutionState {
    pub fn load(dir: &Path) -> Result<Self> {
        let path = dir.join(EVOLUTION_FILE);
        let text = match std::fs::read_to_string(&path) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(e) => return Err(e.into()),
        };
        let mut state = Self::default();
        for line in text.lines() {
            let f: Vec<&str> = line.split('\t').collect();
            match f.as_slice() {
                ["evora-evolution", "1"] => {}
                ["seq", n] => state.next_seq = n.parse().unwrap_or(0),
                ["client", id, name, version, revision, queries, contracts, at] => {
                    state.clients.push(RegisteredClient {
                        id: unesc(id),
                        name: unesc(name),
                        version: unesc(version),
                        revision: revision.parse().unwrap_or(0),
                        queries: unesc_list(queries),
                        contracts: unesc_list(contracts),
                        registered_at_micros: at.parse().unwrap_or(0),
                    });
                }
                ["approval", evidence, hash, baseline, approver, at, consumed] => {
                    state.approvals.push(GateApproval {
                        evidence_id: unesc(evidence),
                        change_hash: unesc(hash),
                        baseline_revision: parse_opt_u64(baseline),
                        approver: unesc(approver),
                        approved_at_micros: at.parse().unwrap_or(0),
                        consumed_at_micros: parse_opt_u64(consumed).map(|n| n as i64),
                    });
                }
                ["evidence", id, desc, passed, hash, baseline, at, json, txt] => {
                    state.evidence.push(EvidenceSummary {
                        id: unesc(id),
                        description: unesc(desc),
                        passed: *passed == "1",
                        change_hash: unesc(hash),
                        baseline_revision: parse_opt_u64(baseline),
                        created_at_micros: at.parse().unwrap_or(0),
                        json_path: unesc(json),
                        text_path: unesc(txt),
                    });
                }
                ["twin", dest, tables, rows, budget, spent, at, detail] => {
                    state.twins.push(TwinSummary {
                        dest: unesc(dest),
                        tables: tables.parse().unwrap_or(0),
                        rows: rows.parse().unwrap_or(0),
                        epsilon_budget: budget.parse().unwrap_or(0.0),
                        epsilon_spent: spent.parse().unwrap_or(0.0),
                        created_at_micros: at.parse().unwrap_or(0),
                        detail: unesc(detail),
                    });
                }
                ["op", seq, kind, desc, status, actor, at, detail] => {
                    state.operations.push(EvolutionOperation {
                        seq: seq.parse().unwrap_or(0),
                        kind: unesc(kind),
                        description: unesc(desc),
                        status: unesc(status),
                        actor: unesc(actor),
                        at_micros: at.parse().unwrap_or(0),
                        detail: unesc(detail),
                    });
                }
                [] | [""] => {}
                _ => {
                    return Err(VaziError::encoding(format!(
                        "corrupt {EVOLUTION_FILE} line: {line:?}"
                    )))
                }
            }
        }
        Ok(state)
    }

    pub fn save(&self, dir: &Path) -> Result<()> {
        std::fs::create_dir_all(dir)?;
        let mut out = String::from("evora-evolution\t1\n");
        out.push_str(&format!("seq\t{}\n", self.next_seq));
        for c in &self.clients {
            out.push_str(&format!(
                "client\t{}\t{}\t{}\t{}\t{}\t{}\t{}\n",
                esc(&c.id),
                esc(&c.name),
                esc(&c.version),
                c.revision,
                esc_list(&c.queries),
                esc_list(&c.contracts),
                c.registered_at_micros
            ));
        }
        for a in &self.approvals {
            out.push_str(&format!(
                "approval\t{}\t{}\t{}\t{}\t{}\t{}\n",
                esc(&a.evidence_id),
                esc(&a.change_hash),
                opt_u64(a.baseline_revision),
                esc(&a.approver),
                a.approved_at_micros,
                opt_u64(a.consumed_at_micros.map(|n| n as u64))
            ));
        }
        for e in &self.evidence {
            out.push_str(&format!(
                "evidence\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\n",
                esc(&e.id),
                esc(&e.description),
                u8::from(e.passed),
                esc(&e.change_hash),
                opt_u64(e.baseline_revision),
                e.created_at_micros,
                esc(&e.json_path),
                esc(&e.text_path)
            ));
        }
        for t in &self.twins {
            out.push_str(&format!(
                "twin\t{}\t{}\t{}\t{}\t{}\t{}\t{}\n",
                esc(&t.dest),
                t.tables,
                t.rows,
                t.epsilon_budget,
                t.epsilon_spent,
                t.created_at_micros,
                esc(&t.detail)
            ));
        }
        for op in &self.operations {
            out.push_str(&format!(
                "op\t{}\t{}\t{}\t{}\t{}\t{}\t{}\n",
                op.seq,
                esc(&op.kind),
                esc(&op.description),
                esc(&op.status),
                esc(&op.actor),
                op.at_micros,
                esc(&op.detail)
            ));
        }
        let tmp = dir.join(format!(
            ".evora-evolution.tmp-{}-{}",
            std::process::id(),
            now_micros()
        ));
        std::fs::write(&tmp, out)?;
        std::fs::rename(&tmp, dir.join(EVOLUTION_FILE))?;
        Ok(())
    }

    /// Append an ordered operation record; returns its sequence number.
    pub fn record_op(
        &mut self,
        kind: &str,
        description: &str,
        status: &str,
        actor: &str,
        detail: &str,
    ) -> u64 {
        self.next_seq += 1;
        let seq = self.next_seq;
        self.operations.push(EvolutionOperation {
            seq,
            kind: kind.to_string(),
            description: description.to_string(),
            status: status.to_string(),
            actor: actor.to_string(),
            at_micros: now_micros(),
            detail: detail.to_string(),
        });
        seq
    }

    pub fn client(&self, id: &str) -> Option<&RegisteredClient> {
        self.clients.iter().find(|c| c.id == id)
    }
}

/// RAII evolution lock. See module docs for semantics and limits.
#[derive(Debug)]
pub struct EvolutionLockGuard {
    path: PathBuf,
    token: String,
    pub owner: String,
}

impl EvolutionLockGuard {
    /// Try to take the lock once; reject clearly if held.
    pub fn try_acquire(dir: &Path, owner: &str) -> Result<Self> {
        check_id("lock owner", owner)?;
        std::fs::create_dir_all(dir)?;
        let path = dir.join(EVOLUTION_LOCK_FILE);
        let token = format!("{}:{}:{}", owner, std::process::id(), now_micros());
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
        {
            Ok(mut file) => {
                writeln!(file, "{token}")?;
                file.sync_all()?;
                Ok(Self {
                    path,
                    token,
                    owner: owner.to_string(),
                })
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                let holder = std::fs::read_to_string(&path)
                    .unwrap_or_else(|_| "unknown".into())
                    .trim()
                    .to_string();
                Err(VaziError::new(
                    ErrorCode::LockConflict,
                    format!(
                        "evolution operation already in progress (lock held by {holder}); \
                         this attempt is rejected — retry after it finishes, or if that \
                         holder crashed, verify nothing is running and remove {}",
                        path.display()
                    ),
                ))
            }
            Err(e) => Err(e.into()),
        }
    }

    /// Wait up to `timeout` for the lock, then reject clearly.
    pub fn acquire_wait(dir: &Path, owner: &str, timeout: Duration) -> Result<Self> {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            match Self::try_acquire(dir, owner) {
                Ok(guard) => return Ok(guard),
                Err(e) => {
                    if std::time::Instant::now() >= deadline {
                        return Err(e);
                    }
                    std::thread::sleep(Duration::from_millis(25));
                }
            }
        }
    }

    /// Current lock holder token, if the lock file exists.
    pub fn holder(dir: &Path) -> Option<String> {
        std::fs::read_to_string(dir.join(EVOLUTION_LOCK_FILE))
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    }
}

impl Drop for EvolutionLockGuard {
    fn drop(&mut self) {
        // Only remove our own lock (token match), never someone else's.
        if let Ok(current) = std::fs::read_to_string(&self.path) {
            if current.trim() == self.token {
                let _ = std::fs::remove_file(&self.path);
            }
        }
    }
}
