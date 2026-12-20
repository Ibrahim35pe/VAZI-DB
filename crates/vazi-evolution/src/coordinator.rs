//! 4. Evolution Coordinator / منسّق التطوّر.
//!
//! Coordinates Fabric + Gate + Twin over one database:
//!
//! - **Manages/orders operations**: every evolution action (register,
//!   gate evaluate/approve/apply, twin generate, retire) is appended
//!   to a persisted, monotonically sequenced operation log in the
//!   evolution state.
//! - **Serializes**: all mutating coordinator operations hold the
//!   evolution lock ([`EvolutionLockGuard`], atomic lock file) for
//!   their whole duration, so concurrent attempts — threads or
//!   processes — are rejected clearly naming the holder, or wait with
//!   [`EvolutionCoordinator::submit_gate_wait`]. The lock is held
//!   across branch proof + activation, so an evolution operation can
//!   never interleave with another; engine MVCC/DDL serialization
//!   continues to govern ordinary transactions, and retirement paths
//!   additionally respect registered consumers (Fabric guard) and
//!   live session leases (existing runtime check). Status reports
//!   live leases so operators can see running clients.
//! - **Tracks approvals**: gate approvals are recorded in state,
//!   bound to evidence id + change hash + baseline revision,
//!   single-use.
//! - **Gate approval required**: [`EvolutionCoordinator::activate`]
//!   refuses without a passing evidence *and* a recorded approval for
//!   the exact change — there is no coordinator path that applies a
//!   structural change without the gate.
//! - **Monitors status**: [`EvolutionCoordinator::status`] aggregates
//!   fabric (clients, dependency edges), gate (evidence, approvals),
//!   twin (last reports), lock holder, active revision, live sessions
//!   and the recent operation log; JSON + human (EN/AR) renderings.

use crate::fabric::SchemaCompatibilityFabric;
use crate::gate::{EvidenceReport, GateRequest, VerifiedEvolutionGate};
use crate::state::{EvolutionLockGuard, EvolutionOperation, EvolutionState};
use crate::twin::{SchemaAwareGenerator, TwinOptions, TwinReport};
use crate::{json_escape, json_f64};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use vazi_core::Result;
use vazi_sql::VaziDb;

/// Per-component status snapshot.
#[derive(Debug, Clone, PartialEq)]
pub struct ComponentStatus {
    pub name: String,
    pub detail_en: String,
    pub detail_ar: String,
}

/// Whole-coordinator status view (CLI/API).
#[derive(Debug, Clone, PartialEq)]
pub struct CoordinatorStatus {
    pub database: String,
    pub active_revision: Option<u64>,
    pub lock_holder: Option<String>,
    pub registered_clients: usize,
    pub dependency_edges: usize,
    pub evidence_total: usize,
    pub evidence_passed: usize,
    pub approvals_pending: usize,
    pub twins_generated: usize,
    pub live_sessions: usize,
    pub components: Vec<ComponentStatus>,
    pub recent_operations: Vec<EvolutionOperation>,
}

impl CoordinatorStatus {
    pub fn render(&self) -> String {
        let mut lines = vec![
            format!(
                "Evolution Coordinator / منسّق التطوّر — database {} active_revision={} lock={}",
                self.database,
                self.active_revision
                    .map(|r| r.to_string())
                    .unwrap_or_else(|| "-".into()),
                self.lock_holder.as_deref().unwrap_or("free")
            ),
            format!(
                "fabric: {} registered client(s), {} dependency edge(s); gate: {}/{} evidence passed, {} approval(s) pending; twin: {} generated; live sessions: {}",
                self.registered_clients,
                self.dependency_edges,
                self.evidence_passed,
                self.evidence_total,
                self.approvals_pending,
                self.twins_generated,
                self.live_sessions
            ),
        ];
        for c in &self.components {
            lines.push(format!("  [{}] {}", c.name, c.detail_en));
            lines.push(format!("  [{}] {}", c.name, c.detail_ar));
        }
        for op in &self.recent_operations {
            lines.push(format!(
                "  op #{} {} {} [{}] by {} — {}",
                op.seq, op.kind, op.description, op.status, op.actor, op.detail
            ));
        }
        lines.join("\n")
    }
    pub fn to_json(&self) -> String {
        let ops: Vec<String> = self
            .recent_operations
            .iter()
            .map(|op| {
                format!(
                    "{{\"seq\":{},\"kind\":{},\"description\":{},\"status\":{},\"actor\":{},\"at_micros\":{},\"detail\":{}}}",
                    op.seq,
                    json_escape(&op.kind),
                    json_escape(&op.description),
                    json_escape(&op.status),
                    json_escape(&op.actor),
                    op.at_micros,
                    json_escape(&op.detail)
                )
            })
            .collect();
        format!(
            "{{\"database\":{},\"active_revision\":{},\"lock_holder\":{},\"registered_clients\":{},\"dependency_edges\":{},\"evidence_total\":{},\"evidence_passed\":{},\"approvals_pending\":{},\"twins_generated\":{},\"live_sessions\":{},\"recent_operations\":[{}]}}",
            json_escape(&self.database),
            self.active_revision
                .map(|r| r.to_string())
                .unwrap_or_else(|| "null".into()),
            self.lock_holder
                .as_deref()
                .map(json_escape)
                .unwrap_or_else(|| "null".into()),
            self.registered_clients,
            self.dependency_edges,
            self.evidence_total,
            self.evidence_passed,
            self.approvals_pending,
            self.twins_generated,
            self.live_sessions,
            ops.join(",")
        )
    }
}

/// Outcome of a coordinator activation.
#[derive(Debug, Clone, PartialEq)]
pub struct ActivationOutcome {
    pub evidence_id: String,
    pub active_revision: Option<u64>,
    pub detail_en: String,
    pub detail_ar: String,
}

/// The Evolution Coordinator over one database.
pub struct EvolutionCoordinator {
    db: Arc<VaziDb>,
}

impl EvolutionCoordinator {
    pub fn new(db: Arc<VaziDb>) -> Self {
        Self { db }
    }
    pub fn db(&self) -> &Arc<VaziDb> {
        &self.db
    }
    pub fn fabric(&self) -> SchemaCompatibilityFabric {
        SchemaCompatibilityFabric::new(self.db.clone())
    }
    pub fn gate(&self) -> VerifiedEvolutionGate {
        VerifiedEvolutionGate::new(self.db.clone())
    }
    pub fn twin_generator(&self) -> SchemaAwareGenerator {
        SchemaAwareGenerator::new(self.db.clone())
    }

    /// Take the evolution lock (exposed so operators/tests can hold an
    /// evolution slot; concurrent attempts are then rejected clearly).
    pub fn try_lock(&self, owner: &str) -> Result<EvolutionLockGuard> {
        EvolutionLockGuard::try_acquire(self.db.dir(), owner)
    }
    pub fn lock_wait(&self, owner: &str, timeout: Duration) -> Result<EvolutionLockGuard> {
        EvolutionLockGuard::acquire_wait(self.db.dir(), owner, timeout)
    }

    /// Submit a change to the gate (serialized; rejected clearly if
    /// another evolution operation is running).
    pub fn submit_gate(&self, request: &GateRequest) -> Result<EvidenceReport> {
        let _lock = EvolutionLockGuard::try_acquire(self.db.dir(), "coordinator-gate")?;
        self.gate().evaluate_locked(request)
    }

    /// Like [`Self::submit_gate`] but waits up to `timeout` for the
    /// evolution slot instead of rejecting immediately.
    pub fn submit_gate_wait(
        &self,
        request: &GateRequest,
        timeout: Duration,
    ) -> Result<EvidenceReport> {
        let _lock = EvolutionLockGuard::acquire_wait(self.db.dir(), "coordinator-gate", timeout)?;
        self.gate().evaluate_locked(request)
    }

    /// Record approval for a passing gate evidence (serialized).
    pub fn approve(&self, evidence_id: &str, approver: &str) -> Result<()> {
        let _lock = EvolutionLockGuard::try_acquire(self.db.dir(), "coordinator-approve")?;
        self.gate().approve_locked(evidence_id, approver)
    }

    /// Activate a proven change. Refuses without passing evidence +
    /// recorded approval for the exact change hash + unchanged
    /// baseline revision (enforced in the gate; serialized here).
    pub fn activate(&self, request: &GateRequest) -> Result<ActivationOutcome> {
        let _lock = EvolutionLockGuard::try_acquire(self.db.dir(), "coordinator-activate")?;
        self.gate().apply_locked(request)?;
        let active = self.db.active_schema_revision().map(|r| r.id.0);
        Ok(ActivationOutcome {
            evidence_id: request.id.clone(),
            active_revision: active,
            detail_en: format!(
                "activated {} via gate evidence {}; active revision now {:?}",
                request.description, request.id, active
            ),
            detail_ar: format!(
                "تم تفعيل {} عبر أدلة البوابة {}؛ النسخة النشطة الآن {:?}",
                request.description, request.id, active
            ),
        })
    }

    /// Generate a data twin through the coordinator (serialized).
    pub fn generate_twin(&self, dest: &Path, options: &TwinOptions) -> Result<TwinReport> {
        let _lock = EvolutionLockGuard::try_acquire(self.db.dir(), "coordinator-twin")?;
        self.twin_generator().generate_locked(dest, options)
    }

    /// Aggregated component status (read-only; no lock needed).
    pub fn status(&self) -> Result<CoordinatorStatus> {
        let state = EvolutionState::load(self.db.dir())?;
        let fabric = self.fabric();
        let edges = fabric
            .dependency_graph()
            .map(|g| g.edges.len())
            .unwrap_or(0);
        let evidence_passed = state.evidence.iter().filter(|e| e.passed).count();
        let approvals_pending = state
            .approvals
            .iter()
            .filter(|a| a.consumed_at_micros.is_none())
            .count();
        let last_twin = state.twins.last();
        let components = vec![
            ComponentStatus {
                name: "fabric".into(),
                detail_en: format!(
                    "{} registered client(s) pinned to revisions [{}], {} dependency edge(s)",
                    state.clients.len(),
                    state
                        .clients
                        .iter()
                        .map(|c| format!("{}@{}", c.id, c.revision))
                        .collect::<Vec<_>>()
                        .join(", "),
                    edges
                ),
                detail_ar: format!(
                    "{} عميل مسجَّل مثبَّت على نسخ، {} حافة اعتماد",
                    state.clients.len(),
                    edges
                ),
            },
            ComponentStatus {
                name: "gate".into(),
                detail_en: format!(
                    "{}/{} evidence passed, {} approval(s) pending{}",
                    evidence_passed,
                    state.evidence.len(),
                    approvals_pending,
                    state
                        .evidence
                        .last()
                        .map(|e| format!(
                            "; last: {} {}",
                            e.id,
                            if e.passed { "PASSED" } else { "BLOCKED" }
                        ))
                        .unwrap_or_default()
                ),
                detail_ar: format!(
                    "{}/{} من الأدلة ناجحة، {} موافقة معلّقة",
                    evidence_passed,
                    state.evidence.len(),
                    approvals_pending
                ),
            },
            ComponentStatus {
                name: "twin".into(),
                detail_en: match last_twin {
                    Some(t) => format!(
                        "{} twin(s) generated; last {} ({} rows, epsilon {}/{})",
                        state.twins.len(),
                        t.dest,
                        t.rows,
                        json_f64(t.epsilon_spent),
                        json_f64(t.epsilon_budget)
                    ),
                    None => "no twin generated yet".to_string(),
                },
                detail_ar: format!("{} توأم تم إنتاجه", state.twins.len()),
            },
            ComponentStatus {
                name: "coordinator".into(),
                detail_en: format!(
                    "{} operation(s) logged, lock {}",
                    state.operations.len(),
                    EvolutionLockGuard::holder(self.db.dir())
                        .map(|h| format!("held by {h}"))
                        .unwrap_or_else(|| "free".into())
                ),
                detail_ar: format!("{} عملية مسجَّلة", state.operations.len()),
            },
        ];
        let recent_operations = state
            .operations
            .iter()
            .rev()
            .take(20)
            .rev()
            .cloned()
            .collect();
        Ok(CoordinatorStatus {
            database: self.db.database_name().to_string(),
            active_revision: self.db.active_schema_revision().map(|r| r.id.0),
            lock_holder: EvolutionLockGuard::holder(self.db.dir()),
            registered_clients: state.clients.len(),
            dependency_edges: edges,
            evidence_total: state.evidence.len(),
            evidence_passed,
            approvals_pending,
            twins_generated: state.twins.len(),
            live_sessions: self.db.list_sessions().len(),
            components,
            recent_operations,
        })
    }
}
