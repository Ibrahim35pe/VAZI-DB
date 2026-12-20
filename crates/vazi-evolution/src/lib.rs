//! Vazi DB Evolution Fabric (see `docs/EVOLUTION_FABRIC_SPEC.md` for
//! Ibrahim's specification and `docs/EVOLUTION_FABRIC.md` for usage and
//! honest limits).
//!
//! Four components, all additions on top of the existing runtime
//! (revision pinning/leases, CoW branches, workload replay,
//! compatibility report, lineage, REST API):
//!
//! 1. [`fabric`] — Schema Compatibility Fabric: registered clients
//!    pinned to revisions, a schema dependency graph derived from
//!    registered queries/contracts, a compatibility mapper extending
//!    the existing projection, a retirement guard, and a
//!    pre-activation compatibility validator.
//! 2. [`gate`] — Verified Evolution Gate: prove a dangerous structural
//!    change on an isolated CoW branch (replay recorded queries,
//!    compare before/after, integrity checks, perf/resource impact,
//!    evidence report) and apply it for real only when configurable
//!    safety thresholds pass. Fail-closed.
//! 3. [`twin`] — Privacy-Preserving Data Twin: synthetic database
//!    preserving relations/FKs, distributions, correlations,
//!    record-size variance, rare values and constraints, with a
//!    measurable epsilon noise budget. Honest label: DP-*style* noise
//!    accounting, **not** a formal differential-privacy guarantee.
//! 4. [`coordinator`] — Evolution Coordinator: orders/serializes
//!    evolution operations behind a lock, tracks approvals and
//!    component status; activation through the coordinator requires a
//!    passing gate evidence + approval.
//!
//! State (registered clients, gate evidence summaries, approvals,
//! operation log, twin summaries) persists in a sidecar file in the
//! database directory (`evora-evolution.txt`), like the Phase-D
//! sidecar. Evidence reports are written as JSON + human text under
//! `evora-evolution-evidence/`.

//! Wave-2 self-evolving expansion lives in [`self_evolving`]:
//! impact analysis, migration planning, shadow migration,
//! auto-rollback and workload-aware schema recommendations, all built
//! on the four components above.

pub mod advisor;
pub mod coordinator;
pub mod fabric;
pub mod gate;
pub mod self_evolving;
pub mod state;
pub mod twin;
pub mod verify;

pub use advisor::{
    analyze_workload, recommend_tiers, AdvisorReport, IndexRecommendation, ShardKeyRecommendation,
    TierRecommendation,
};
pub use coordinator::{
    ActivationOutcome, ComponentStatus, CoordinatorStatus, EvolutionCoordinator,
};
pub use fabric::{
    ClientDependency, CompatibilityMapper, CompatibilityValidator, ConsumerValidation,
    DependencyGraph, MappedExecution, RegisteredClient, RetirementGuard, RetirementVerdict,
    SchemaCompatibilityFabric, ValidationReport,
};
pub use gate::{
    EvidenceReport, GateChange, GateRequest, GateThresholds, IntegrityReport, QueryEvidence,
    VerifiedEvolutionGate, WorkloadQuery,
};
pub use self_evolving::{
    activate_shadow, activate_with_rollback, analyze_impact, dry_run_plan, dry_run_plan_on,
    parse_proposed_change, plan_migration, recommend_schema_changes, shadow_migration,
    ActivationReport, AffectedClient, ImpactClass, ImpactReport, MigrationPlan, PlanDryRunReport,
    PlanPhase, PlanStep, PlanStepResult, ProposedChange, RecommendationKind, RecommendationOptions,
    SchemaRecommendation, SchemaRecommendationReport, ShadowReport, VerificationReport,
    VerificationSpec,
};
pub use state::{
    EvidenceSummary, EvolutionLockGuard, EvolutionOperation, EvolutionState, GateApproval,
    TwinSummary, EVOLUTION_FILE, EVOLUTION_LOCK_FILE,
};
pub use twin::{
    ColumnSimilarity, DataSimilarityAnalyzer, PrivacyBudgetManager, PrivacyReport,
    RelationalDependencyPreserver, SchemaAwareGenerator, StatisticalDistributionLearner,
    SyntheticDataValidator, TwinOptions, TwinReport,
};
pub use verify::{
    branch_diff, verify_index_recommendation, AdvisorVerificationReport, AdvisorVerifyOptions,
    BranchDiffReport, TableDiff,
};

use vazi_core::{Result, VaziError};

/// JSON string escaping (the workspace is zero-dependency by design;
/// the server has its own JSON module, this is the evolution crate's).
pub(crate) fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

pub(crate) fn json_f64(x: f64) -> String {
    if x.is_finite() {
        format!("{x:.6}")
    } else {
        "null".to_string()
    }
}

/// FNV-1a 64 hash, hex. Used to bind a gate approval to the exact
/// change text + baseline revision it was proven against (tamper
/// evidence for the approval record, not a cryptographic signature).
pub(crate) fn fnv1a_hex(bytes: &[u8]) -> String {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{h:016x}")
}

/// Deterministic seeded RNG (xoshiro-style xorshift64*). The twin must
/// be reproducible for a given seed; this is not cryptographic.
pub(crate) struct Rng(u64);

impl Rng {
    pub(crate) fn new(seed: u64) -> Self {
        // Avoid the all-zero fixed point.
        Self(seed ^ 0x9e37_79b9_7f4a_7c15 | 1)
    }
    pub(crate) fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    /// Uniform in [0, 1).
    pub(crate) fn unit(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }
    /// Uniform in [lo, hi).
    pub(crate) fn range_f64(&mut self, lo: f64, hi: f64) -> f64 {
        lo + self.unit() * (hi - lo)
    }
    /// Standard normal via Box–Muller.
    pub(crate) fn normal(&mut self) -> f64 {
        let u1 = self.unit().max(1e-12);
        let u2 = self.unit();
        (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos()
    }
    /// Laplace(0, scale) via inverse CDF.
    pub(crate) fn laplace(&mut self, scale: f64) -> f64 {
        if scale <= 0.0 || !scale.is_finite() {
            return 0.0;
        }
        let u = self.unit() - 0.5;
        if u < 0.0 {
            scale * (1.0 + 2.0 * u).max(1e-12).ln()
        } else {
            -scale * (1.0 - 2.0 * u).max(1e-12).ln()
        }
    }
}

pub(crate) fn now_micros() -> i64 {
    vazi_schema::now_micros()
}

pub(crate) fn invalid_id(kind: &str, id: &str) -> VaziError {
    VaziError::invalid(format!("{kind} id {id:?} must be non-empty [A-Za-z0-9._-]"))
}

pub(crate) fn check_id(kind: &str, id: &str) -> Result<()> {
    if id.is_empty()
        || !id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
    {
        return Err(invalid_id(kind, id));
    }
    Ok(())
}

/// Split SQL text into identifier tokens outside string literals.
/// Returns (start, end, token) byte ranges for `[A-Za-z_][A-Za-z0-9_]*`.
pub(crate) fn identifier_tokens(sql: &str) -> Vec<(usize, usize, String)> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'"' => {
                // Quoted identifier: treat its contents as one token.
                let start = i + 1;
                i += 1;
                while i < bytes.len() && bytes[i] != b'"' {
                    i += 1;
                }
                if i > start {
                    out.push((start, i, sql[start..i].to_string()));
                }
                i += 1;
            }
            b if b.is_ascii_alphabetic() || b == b'_' => {
                let start = i;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                out.push((start, i, sql[start..i].to_string()));
            }
            _ => i += 1,
        }
    }
    out
}
