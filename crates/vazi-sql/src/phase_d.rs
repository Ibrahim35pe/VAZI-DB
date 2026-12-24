//! Phase D: original, schema-version-aware features built on VAZI's core
//! (immutable revisions, stable FieldIds, semantic transforms, multi-version
//! sessions, change feed). Everything here is additive: no existing API,
//! format, or behaviour is removed or changed, except that errors gain an
//! appended bilingual hint (see `enrich_error`) and `SELECT` gains an
//! optional `AS OF REVISION n` clause.
//!
//! Shipped in this module:
//! 1. Compatibility report (`compat_check` / `compat_check_migration`):
//!    "what breaks if I ship this schema?" vs serving revisions + live leases.
//! 2. Semantic diff in plain language, English + Arabic (`explain_diff`).
//! 3. Schema time-travel (`query_as_of_revision`, `query_as_of_timestamp`,
//!    SQL `... AS OF REVISION n`). Honest scope: this travels the *schema*
//!    (names/types/projection through transforms) over *current* row data;
//!    it is not historical row-value time travel. Revisions are retained
//!    indefinitely (never pruned), so any committed revision can be queried.
//! 4. Deterministic workload replay (`replay_workload`) + capture
//!    (`start_workload_capture` / `stop_workload_capture`).
//! 5. Change feed translated to a subscriber's pinned revision
//!    (`changes_since_as`).
//! 6. Branchable databases (`fork_branch`, `discard_branch`,
//!    `promote_branch`): consistent hot snapshot into a sibling directory.
//! 7. Data-quality contracts (`add_contract`, `evaluate_contracts`).
//! 8. Self-describing errors with EN+AR fix hints (`enrich_error`).
//! 9. Plain-language EXPLAIN, EN+AR (`explain_plain`, SQL `EXPLAIN AR ..`).
//! 10. Embedded mode is the existing `VaziDb`/`Session` API; see
//!     `examples/embedded.rs` and `docs/EMBEDDED.md`.
//! 11. From other databases, VAZI's own versions: full-text search
//!     (`full_text_search`), TTL/expiring rows (`register_ttl`,
//!     `sweep_expired_rows`), geospatial radius search (`geo_near`), and
//!     materialized views with refresh + schema-revision staleness
//!     (`create_materialized_view`, `refresh_materialized_view`).
//!
//! Contracts, TTL policies and materialized-view snapshots persist in a
//! sidecar file (`evora-phase-d.txt` (legacy sidecar name, kept for compatibility)) inside the data directory, so older
//! binaries simply ignore it and branch forks copy it with the data.

use crate::changes::ChangeEvent;
use crate::compat::{project_row, LeaseInfo, ProjectionMode};
use crate::parser::{Expr, Projection, SelectStmt, Statement};
use crate::{QueryResult, Session, VaziDb};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use vazi_catalog::SqlType;
use vazi_core::{ErrorCode, Result, RevisionId, TableId, VaziError};
use vazi_schema::{diff_revisions, RevisionStatus, SchemaRevision};
use vazi_transform::Classification;
use vazi_types::{decode_value, encode_value, Record, Value};

/// Output language for plain-language reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lang {
    En,
    Ar,
}

impl Lang {
    pub fn parse(s: &str) -> Result<Self> {
        match s.to_ascii_lowercase().as_str() {
            "en" | "english" => Ok(Lang::En),
            "ar" | "arabic" | "عربي" => Ok(Lang::Ar),
            other => Err(VaziError::invalid(format!(
                "unknown language {other:?} (use en or ar)"
            ))),
        }
    }
    fn pick<'a>(&self, en: &'a str, ar: &'a str) -> &'a str {
        match self {
            Lang::En => en,
            Lang::Ar => ar,
        }
    }
}

// ---------------------------------------------------------------------------
// 2. Semantic diff in plain language (EN+AR)
// ---------------------------------------------------------------------------

/// Human sentences describing the change from one revision to another,
/// keyed by stable identity (a rename is explained as a rename, with the
/// FieldId/canonical identity kept — never as drop+add).
pub fn explain_diff(from: &SchemaRevision, to: &SchemaRevision, lang: Lang) -> Vec<String> {
    let d = diff_revisions(from, to);
    let mut out = Vec::new();
    if d.is_empty() {
        out.push(
            lang.pick(
                "No schema changes: both revisions describe the same tables and fields.",
                "لا توجد تغييرات في المخطط: النسختان تصفان نفس الجداول والحقول.",
            )
            .to_string(),
        );
        return out;
    }
    for (_, name) in &d.added_tables {
        out.push(match lang {
            Lang::En => format!("A new table '{name}' appears. Old clients simply never see it."),
            Lang::Ar => format!("يظهر جدول جديد '{name}'. العملاء القدامى لن يروه أصلًا."),
        });
    }
    for (_, name) in &d.removed_tables {
        out.push(match lang {
            Lang::En => format!(
                "Table '{name}' is retired. Its history is kept, but new clients cannot use it; old clients pinned to an earlier revision still can until they disconnect."
            ),
            Lang::Ar => format!(
                "يُحال الجدول '{name}' إلى التقاعد. يبقى تاريخه محفوظًا، لكن العملاء الجدد لا يستطيعون استخدامه؛ والعملاء القدامى المثبّتون على نسخة أقدم يظل بإمكانهم استخدامه حتى ينقطع اتصالهم."
            ),
        });
    }
    for (_, old, new) in &d.renamed_tables {
        out.push(match lang {
            Lang::En => format!(
                "Table '{old}' is renamed to '{new}'. It is the same table (identity kept), so no data moves."
            ),
            Lang::Ar => format!(
                "يُعاد تسمية الجدول '{old}' إلى '{new}'. هو نفس الجدول (الهوية محفوظة)، فلا تتحرك أي بيانات."
            ),
        });
    }
    for f in &d.added_fields {
        // Skip fields of a wholly new table (already covered above).
        if d.added_tables.iter().any(|(id, _)| *id == f.table_id) {
            continue;
        }
        out.push(match lang {
            Lang::En => format!(
                "Table '{}' gains a new field '{}' of type {}. Old clients ignore it; rows they write get the field's default (or NULL).",
                f.table_name,
                f.name,
                f.ty.display()
            ),
            Lang::Ar => format!(
                "يكتسب الجدول '{}' حقلًا جديدًا '{}' من نوع {}. العملاء القدامى يتجاهلونه؛ والصفوف التي يكتبونها تأخذ القيمة الافتراضية للحقل (أو NULL).",
                f.table_name,
                f.name,
                f.ty.display()
            ),
        });
    }
    for f in &d.removed_fields {
        if d.removed_tables.iter().any(|(id, _)| *id == f.table_id) {
            continue;
        }
        out.push(match lang {
            Lang::En => format!(
                "Field '{}.{}' is retired. New clients no longer see it; its stored values and identity are kept for old clients and history.",
                f.table_name, f.name
            ),
            Lang::Ar => format!(
                "يُحال الحقل '{}.{}' إلى التقاعد. العملاء الجدد لم يعودوا يرونه؛ وتبقى قيمه المخزنة وهويته محفوظة للعملاء القدامى وللتاريخ.",
                f.table_name, f.name
            ),
        });
    }
    for f in &d.renamed_fields {
        out.push(match lang {
            Lang::En => format!(
                "Field '{}.{}' is renamed to '{}'. Same field, same identity ({}), same stored values — only the name each client version uses changes.",
                f.table_name, f.old_name, f.new_name, f.field_id
            ),
            Lang::Ar => format!(
                "يُعاد تسمية الحقل '{}.{}' إلى '{}'. نفس الحقل ونفس الهوية ({}) ونفس القيم المخزنة — يتغير فقط الاسم الذي تستخدمه كل نسخة من العميل.",
                f.table_name, f.old_name, f.new_name, f.field_id
            ),
        });
    }
    for f in &d.type_changed_fields {
        out.push(match lang {
            Lang::En => format!(
                "Field '{}.{}' changes type from {} to {}. This needs a semantic transform so old and new clients each read/write their own representation of the same property ({}).",
                f.table_name,
                f.name,
                f.old_ty.display(),
                f.new_ty.display(),
                f.canonical_id
            ),
            Lang::Ar => format!(
                "يتغير نوع الحقل '{}.{}' من {} إلى {}. يحتاج هذا إلى تحويل دلالي حتى يقرأ ويكتب كلٌّ من العملاء القدامى والجدد تمثيله الخاص لنفس الخاصية ({}).",
                f.table_name,
                f.name,
                f.old_ty.display(),
                f.new_ty.display(),
                f.canonical_id
            ),
        });
    }
    for f in &d.nullable_changed_fields {
        let now_nullable = to
            .table_by_id(f.table_id)
            .and_then(|t| t.field(f.field_id))
            .map(|x| x.nullable)
            .unwrap_or(true);
        out.push(match (lang, now_nullable) {
            (Lang::En, true) => format!(
                "Field '{}.{}' may now be NULL. Old clients that assumed a value is always present should be checked.",
                f.table_name, f.name
            ),
            (Lang::En, false) => format!(
                "Field '{}.{}' may no longer be NULL. Writes that leave it empty will now be rejected.",
                f.table_name, f.name
            ),
            (Lang::Ar, true) => format!(
                "يمكن أن يكون الحقل '{}.{}' الآن NULL. يجب مراجعة العملاء القدامى الذين افترضوا أن القيمة موجودة دائمًا.",
                f.table_name, f.name
            ),
            (Lang::Ar, false) => format!(
                "لم يعد مسموحًا أن يكون الحقل '{}.{}' فارغًا (NULL). الكتابات التي تتركه فارغًا ستُرفض الآن.",
                f.table_name, f.name
            ),
        });
    }
    out
}

// ---------------------------------------------------------------------------
// 1. Compatibility report
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Severity {
    Info,
    Warning,
    Breaking,
}

impl Severity {
    pub fn as_str(&self) -> &'static str {
        match self {
            Severity::Info => "info",
            Severity::Warning => "warning",
            Severity::Breaking => "breaking",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct CompatFinding {
    pub severity: Severity,
    /// Stable machine-readable code, e.g. "field-retired".
    pub code: &'static str,
    pub en: String,
    pub ar: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompatVerdict {
    /// Safe to ship: old and new clients keep working.
    Safe,
    /// Ship with care: warnings (lossy transforms, clients to watch).
    Caution,
    /// Something breaks for a serving revision / live client.
    Breaking,
}

impl CompatVerdict {
    pub fn as_str(&self) -> &'static str {
        match self {
            CompatVerdict::Safe => "safe",
            CompatVerdict::Caution => "caution",
            CompatVerdict::Breaking => "breaking",
        }
    }
}

#[derive(Debug, Clone)]
pub struct CompatCheckReport {
    pub target_revision: Option<RevisionId>,
    /// Serving/active revisions the target was compared against.
    pub compared_revisions: Vec<RevisionId>,
    pub findings: Vec<CompatFinding>,
    /// Live leases pinned to a compared revision (clients in the blast radius).
    pub affected_clients: Vec<LeaseInfo>,
    /// Descriptions of lossy transforms touching the target.
    pub lossy_transforms: Vec<String>,
    pub verdict: CompatVerdict,
}

impl CompatCheckReport {
    pub fn render(&self, lang: Lang) -> String {
        let mut lines = Vec::new();
        let target = self
            .target_revision
            .map(|r| r.0.to_string())
            .unwrap_or_else(|| "-".into());
        lines.push(match lang {
            Lang::En => format!(
                "Compatibility check for revision {target} (compared with serving revision(s): {})",
                self.compared_revisions
                    .iter()
                    .map(|r| r.0.to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            Lang::Ar => format!(
                "فحص التوافق للنسخة {target} (مقارنةً بالنسخ العاملة: {})",
                self.compared_revisions
                    .iter()
                    .map(|r| r.0.to_string())
                    .collect::<Vec<_>>()
                    .join("، ")
            ),
        });
        if self.findings.is_empty() {
            lines.push(
                lang.pick("No compatibility findings.", "لا توجد ملاحظات على التوافق.")
                    .to_string(),
            );
        }
        for f in &self.findings {
            lines.push(format!(
                "[{}] {}",
                f.severity.as_str(),
                lang.pick(&f.en, &f.ar)
            ));
        }
        if !self.affected_clients.is_empty() {
            let clients = self
                .affected_clients
                .iter()
                .map(|l| {
                    format!(
                        "{} {} (revision {})",
                        l.client_name,
                        l.client_version,
                        l.revision.map(|r| r.0.to_string()).unwrap_or_default()
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            lines.push(match lang {
                Lang::En => format!("Live clients in the blast radius: {clients}"),
                Lang::Ar => format!("عملاء متصلون حاليًا ضمن نطاق التأثير: {clients}"),
            });
        }
        lines.push(match (lang, self.verdict) {
            (Lang::En, CompatVerdict::Safe) => {
                "Verdict: SAFE to ship — old and new clients keep working.".into()
            }
            (Lang::En, CompatVerdict::Caution) => {
                "Verdict: CAUTION — shippable, but review the warnings above first.".into()
            }
            (Lang::En, CompatVerdict::Breaking) => {
                "Verdict: BREAKING — do not ship as-is; something above breaks a serving client."
                    .into()
            }
            (Lang::Ar, CompatVerdict::Safe) => {
                "الحكم: آمن للنشر — العملاء القدامى والجدد يظلون يعملون.".into()
            }
            (Lang::Ar, CompatVerdict::Caution) => {
                "الحكم: بحذر — قابل للنشر، لكن راجع التحذيرات أعلاه أولًا.".into()
            }
            (Lang::Ar, CompatVerdict::Breaking) => {
                "الحكم: كاسر — لا تنشر كما هو؛ شيء مما سبق يكسر عميلًا عاملًا.".into()
            }
        });
        lines.join("\n")
    }
}

fn finding(severity: Severity, code: &'static str, en: String, ar: String) -> CompatFinding {
    CompatFinding {
        severity,
        code,
        en,
        ar,
    }
}

impl VaziDb {
    /// Plain-language semantic diff between two revisions (EN or AR).
    pub fn explain_schema_diff(
        &self,
        from: RevisionId,
        to: RevisionId,
        lang: Lang,
    ) -> Result<Vec<String>> {
        let from_rev = self.schema_revision(from)?;
        let to_rev = self.schema_revision(to)?;
        Ok(explain_diff(&from_rev, &to_rev, lang))
    }

    /// "What breaks if I ship this schema?" Analyse `target` (draft, staged,
    /// serving or active) against every other serving/active revision and
    /// the live session leases pinned to them.
    pub fn compat_check(
        self: &std::sync::Arc<Self>,
        target: RevisionId,
    ) -> Result<CompatCheckReport> {
        let target_rev = self.schema_revision(target)?;
        let revisions = self.schema_revisions();
        let compared: Vec<&SchemaRevision> = revisions
            .iter()
            .filter(|r| {
                r.id != target
                    && matches!(r.status, RevisionStatus::Active | RevisionStatus::Serving)
            })
            .collect();
        let transforms = self.transforms();
        let mut findings = Vec::new();
        let mut lossy = Vec::new();

        if target_rev.status == RevisionStatus::Retired {
            findings.push(finding(
                Severity::Breaking,
                "target-retired",
                format!(
                    "Revision {} is retired; new clients cannot pin it. Shipping it means un-retiring it first.",
                    target.0
                ),
                format!(
                    "النسخة {} متقاعدة؛ لا يستطيع العملاء الجدد التثبيت عليها. نشرها يعني إلغاء تقاعدها أولًا.",
                    target.0
                ),
            ));
        }

        for base in &compared {
            let d = diff_revisions(base, &target_rev);
            for (_, name) in &d.removed_tables {
                findings.push(finding(
                    Severity::Breaking,
                    "table-retired",
                    format!(
                        "Table '{name}' (used by revision {}) is retired in revision {}. Clients on revision {} lose the table once they upgrade or it retires.",
                        base.id.0, target.0, base.id.0
                    ),
                    format!(
                        "الجدول '{name}' (المستخدم في النسخة {}) يُحال إلى التقاعد في النسخة {}. عملاء النسخة {} يفقدون الجدول عند الترقية أو عند تقاعده.",
                        base.id.0, target.0, base.id.0
                    ),
                ));
            }
            for f in &d.removed_fields {
                if d.removed_tables.iter().any(|(id, _)| *id == f.table_id) {
                    continue;
                }
                // A retired field with a registered transform / retained slot
                // keeps old readers working; without one it breaks them.
                let covered = transforms.iter().any(|t| {
                    t.active
                        && t.table_id == f.table_id.0
                        && t.sources.iter().any(|s| s.field_id == f.field_id)
                });
                if covered {
                    findings.push(finding(
                        Severity::Info,
                        "field-retired-covered",
                        format!(
                            "Field '{}.{}' is retired in revision {}, but a transform keeps revision-{} clients reading it.",
                            f.table_name, f.name, target.0, base.id.0
                        ),
                        format!(
                            "الحقل '{}.{}' متقاعد في النسخة {}، لكن تحويلًا مسجلًا يُبقي عملاء النسخة {} قادرين على قراءته.",
                            f.table_name, f.name, target.0, base.id.0
                        ),
                    ));
                } else {
                    findings.push(finding(
                        Severity::Breaking,
                        "field-retired",
                        format!(
                            "Field '{}.{}' exists in revision {} but is retired in revision {} with no transform covering it. Clients that read/write it break.",
                            f.table_name, f.name, base.id.0, target.0
                        ),
                        format!(
                            "الحقل '{}.{}' موجود في النسخة {} لكنه متقاعد في النسخة {} دون تحويل يغطيه. العملاء الذين يقرأونه أو يكتبونه سينكسرون.",
                            f.table_name, f.name, base.id.0, target.0
                        ),
                    ));
                }
            }
            for f in &d.type_changed_fields {
                let covering: Vec<_> = transforms
                    .iter()
                    .filter(|t| {
                        t.active
                            && t.table_id == f.table_id.0
                            && (t.sources.iter().any(|s| s.field_id == f.field_id)
                                || t.targets.iter().any(|s| s.field_id == f.field_id))
                    })
                    .collect();
                if covering.is_empty() {
                    findings.push(finding(
                        Severity::Breaking,
                        "type-change-no-transform",
                        format!(
                            "Field '{}.{}' changes type {} -> {} with no registered semantic transform. Old and new clients cannot share the stored values.",
                            f.table_name,
                            f.name,
                            f.old_ty.display(),
                            f.new_ty.display()
                        ),
                        format!(
                            "يتغير نوع الحقل '{}.{}' من {} إلى {} دون تحويل دلالي مسجل. لا يستطيع العملاء القدامى والجدد مشاركة القيم المخزنة.",
                            f.table_name,
                            f.name,
                            f.old_ty.display(),
                            f.new_ty.display()
                        ),
                    ));
                } else {
                    for t in covering {
                        match t.classification {
                            Classification::Lossy => {
                                lossy.push(t.describe());
                                findings.push(finding(
                                    Severity::Warning,
                                    "lossy-transform",
                                    format!(
                                        "Transform for '{}.{}' is LOSSY ({}). Some values will not round-trip; check the lossy policy before shipping.",
                                        f.table_name, f.name, t.note
                                    ),
                                    format!(
                                        "تحويل الحقل '{}.{}' فاقد للمعلومات ({}). بعض القيم لن تعود كما كانت؛ راجع سياسة الفقد قبل النشر.",
                                        f.table_name, f.name, t.note
                                    ),
                                ));
                            }
                            Classification::ConditionallyLossless => findings.push(finding(
                                Severity::Warning,
                                "conditionally-lossless-transform",
                                format!(
                                    "Transform for '{}.{}' is conditionally lossless: it errors instead of losing data on some values. Old/new writes of those values will be rejected.",
                                    f.table_name, f.name
                                ),
                                format!(
                                    "تحويل الحقل '{}.{}' بلا فقد مشروطًا: يرفض بعض القيم بخطأ بدل فقدان البيانات. كتابات تلك القيم من أي نسخة ستُرفض.",
                                    f.table_name, f.name
                                ),
                            )),
                            Classification::Unsupported
                            | Classification::NonDeterministic => findings.push(finding(
                                Severity::Breaking,
                                "unsupported-transform",
                                format!(
                                    "Transform for '{}.{}' is classified {} and cannot serve both versions.",
                                    f.table_name,
                                    f.name,
                                    t.classification.as_str()
                                ),
                                format!(
                                    "تحويل الحقل '{}.{}' مصنّف {} ولا يستطيع خدمة النسختين.",
                                    f.table_name,
                                    f.name,
                                    t.classification.as_str()
                                ),
                            )),
                            _ => findings.push(finding(
                                Severity::Info,
                                "type-change-covered",
                                format!(
                                    "Field '{}.{}' changes type {} -> {} with a {} transform; both client versions keep working.",
                                    f.table_name,
                                    f.name,
                                    f.old_ty.display(),
                                    f.new_ty.display(),
                                    t.classification.as_str()
                                ),
                                format!(
                                    "يتغير نوع الحقل '{}.{}' من {} إلى {} بتحويل {}؛ تظل نسختا العميل تعملان.",
                                    f.table_name,
                                    f.name,
                                    f.old_ty.display(),
                                    f.new_ty.display(),
                                    t.classification.as_str()
                                ),
                            )),
                        }
                    }
                }
            }
            for f in &d.renamed_fields {
                findings.push(finding(
                    Severity::Info,
                    "field-renamed",
                    format!(
                        "Field '{}.{}' is renamed to '{}' (identity kept). Each client version uses its own name; no breakage.",
                        f.table_name, f.old_name, f.new_name
                    ),
                    format!(
                        "يُعاد تسمية الحقل '{}.{}' إلى '{}' (الهوية محفوظة). كل نسخة عميل تستخدم اسمها؛ لا كسر.",
                        f.table_name, f.old_name, f.new_name
                    ),
                ));
            }
            for f in &d.added_fields {
                if d.added_tables.iter().any(|(id, _)| *id == f.table_id) {
                    continue;
                }
                let field = target_rev
                    .table_by_id(f.table_id)
                    .and_then(|t| t.field(f.field_id));
                let risky = field
                    .map(|x| !x.nullable && x.default.is_none() && x.default_expr.is_none())
                    .unwrap_or(false);
                if risky {
                    findings.push(finding(
                        Severity::Breaking,
                        "added-required-field",
                        format!(
                            "New field '{}.{}' is NOT NULL with no default. Old clients (revision {}) insert without it and will be rejected.",
                            f.table_name, f.name, base.id.0
                        ),
                        format!(
                            "الحقل الجديد '{}.{}' إلزامي (NOT NULL) بلا قيمة افتراضية. العملاء القدامى (النسخة {}) يُدخلون بدونه وسيُرفضون.",
                            f.table_name, f.name, base.id.0
                        ),
                    ));
                } else {
                    findings.push(finding(
                        Severity::Info,
                        "field-added",
                        format!(
                            "New field '{}.{}' ({}) is safe for revision-{} clients (nullable or defaulted).",
                            f.table_name,
                            f.name,
                            f.ty.display(),
                            base.id.0
                        ),
                        format!(
                            "الحقل الجديد '{}.{}' ({}) آمن لعملاء النسخة {} (قابل للفراغ أو له قيمة افتراضية).",
                            f.table_name,
                            f.name,
                            f.ty.display(),
                            base.id.0
                        ),
                    ));
                }
            }
            for f in &d.nullable_changed_fields {
                let now_nullable = target_rev
                    .table_by_id(f.table_id)
                    .and_then(|t| t.field(f.field_id))
                    .map(|x| x.nullable)
                    .unwrap_or(true);
                if !now_nullable {
                    findings.push(finding(
                        Severity::Breaking,
                        "field-became-required",
                        format!(
                            "Field '{}.{}' becomes NOT NULL. Revision-{} clients that write NULL (or omit it) will be rejected.",
                            f.table_name, f.name, base.id.0
                        ),
                        format!(
                            "يصبح الحقل '{}.{}' إلزاميًا (NOT NULL). عملاء النسخة {} الذين يكتبون NULL (أو يحذفونه) سيُرفضون.",
                            f.table_name, f.name, base.id.0
                        ),
                    ));
                } else {
                    findings.push(finding(
                        Severity::Warning,
                        "field-became-nullable",
                        format!(
                            "Field '{}.{}' becomes nullable. Check revision-{} clients that assume it is always present.",
                            f.table_name, f.name, base.id.0
                        ),
                        format!(
                            "يصبح الحقل '{}.{}' قابلًا للفراغ. راجع عملاء النسخة {} الذين يفترضون وجوده دائمًا.",
                            f.table_name, f.name, base.id.0
                        ),
                    ));
                }
            }
        }

        // Live clients pinned to compared revisions are in the blast radius;
        // if anything breaks, name them as a warning of their own.
        let compared_ids: Vec<RevisionId> = compared.iter().map(|r| r.id).collect();
        let affected: Vec<LeaseInfo> = self
            .list_sessions()
            .into_iter()
            .filter(|l| {
                l.revision
                    .map(|r| compared_ids.contains(&r))
                    .unwrap_or(false)
            })
            .collect();
        let worst = findings.iter().map(|f| f.severity).max();
        if !affected.is_empty() && worst == Some(Severity::Breaking) {
            findings.push(finding(
                Severity::Warning,
                "live-clients-affected",
                format!(
                    "{} live client session(s) are pinned to a revision this change breaks; they keep working only until they reconnect or their revision retires.",
                    affected.len()
                ),
                format!(
                    "{} جلسة عميل متصلة مثبّتة على نسخة يكسرها هذا التغيير؛ ستظل تعمل فقط حتى إعادة الاتصال أو تقاعد نسختها.",
                    affected.len()
                ),
            ));
        }
        // Data-quality contracts ride along: a schema that ships over
        // already-violating data is a caution, not a silent pass.
        for result in self.evaluate_contracts()? {
            if !result.passed {
                findings.push(finding(
                    Severity::Warning,
                    "contract-violated",
                    format!(
                        "Data-quality contract '{}' is currently violated: {}",
                        result.contract.name, result.detail_en
                    ),
                    format!(
                        "عقد جودة البيانات '{}' منتهك حاليًا: {}",
                        result.contract.name, result.detail_ar
                    ),
                ));
            }
        }
        // Stale materialized views (refreshed under another revision).
        for mv in self.materialized_views() {
            if mv.refreshed_revision != Some(target) && mv.refreshed_at_micros.is_some() {
                findings.push(finding(
                    Severity::Info,
                    "materialized-view-stale",
                    format!(
                        "Materialized view '{}' was refreshed under revision {}; refresh it after shipping revision {}.",
                        mv.name,
                        mv.refreshed_revision.map(|r| r.0.to_string()).unwrap_or_default(),
                        target.0
                    ),
                    format!(
                        "العرض المادي '{}' حُدّث تحت النسخة {}؛ حدّثه بعد نشر النسخة {}.",
                        mv.name,
                        mv.refreshed_revision.map(|r| r.0.to_string()).unwrap_or_default(),
                        target.0
                    ),
                ));
            }
        }

        let verdict = match findings.iter().map(|f| f.severity).max() {
            Some(Severity::Breaking) => CompatVerdict::Breaking,
            Some(Severity::Warning) => CompatVerdict::Caution,
            _ => CompatVerdict::Safe,
        };
        Ok(CompatCheckReport {
            target_revision: Some(target),
            compared_revisions: compared_ids,
            findings,
            affected_clients: affected,
            lossy_transforms: lossy,
            verdict,
        })
    }

    /// Compatibility check for a migration: staged/serving migrations are
    /// checked by their target revision; a draft migration is checked from
    /// its manifest operations + validation report (before anything stages).
    pub fn compat_check_migration(
        self: &std::sync::Arc<Self>,
        migration_id: &str,
    ) -> Result<CompatCheckReport> {
        let migration = self.migration(migration_id)?;
        if let Some(to) = migration.to_revision {
            return self.compat_check(to);
        }
        let mut findings = Vec::new();
        if let Some(report) = &migration.validation {
            for e in &report.errors {
                findings.push(finding(
                    Severity::Breaking,
                    "migration-validation-error",
                    format!("Migration validation error: {e}"),
                    format!("خطأ في التحقق من الترحيل: {e}"),
                ));
            }
            for op in &report.operations {
                if op.classification == Some(Classification::Lossy) {
                    findings.push(finding(
                        Severity::Warning,
                        "lossy-transform",
                        format!("Lossy operation: {} ({})", op.description, op.note),
                        format!("عملية فاقدة للمعلومات: {} ({})", op.description, op.note),
                    ));
                }
            }
        } else {
            findings.push(finding(
                Severity::Warning,
                "migration-not-validated",
                "Migration has not been validated yet; validate it before trusting this report."
                    .into(),
                "لم يتم التحقق من الترحيل بعد؛ تحقق منه قبل الوثوق بهذا التقرير.".into(),
            ));
        }
        for op in &migration.manifest.operations {
            use crate::migration::OpKind;
            match op.kind {
                OpKind::Drop if !op.retain_data => findings.push(finding(
                    Severity::Breaking,
                    "drop-without-retain",
                    format!(
                        "Dropping '{}.{}' without retaining data breaks old clients that still read it.",
                        op.table, op.field
                    ),
                    format!(
                        "حذف '{}.{}' دون الاحتفاظ بالبيانات يكسر العملاء القدامى الذين ما زالوا يقرأونه.",
                        op.table, op.field
                    ),
                )),
                OpKind::Add if !op.nullable && op.default_raw.is_none() => {
                    findings.push(finding(
                        Severity::Breaking,
                        "added-required-field",
                        format!(
                            "Adding NOT NULL field '{}.{}' with no default breaks old clients' inserts.",
                            op.table, op.field
                        ),
                        format!(
                            "إضافة الحقل الإلزامي '{}.{}' بلا قيمة افتراضية تكسر إدخالات العملاء القدامى.",
                            op.table, op.field
                        ),
                    ))
                }
                OpKind::TypeChange if op.forward.is_none() => findings.push(finding(
                    Severity::Breaking,
                    "type-change-no-transform",
                    format!(
                        "Type change on '{}.{}' declares no forward transform.",
                        op.table, op.field
                    ),
                    format!(
                        "تغيير نوع '{}.{}' لا يعلن أي تحويل أمامي.",
                        op.table, op.field
                    ),
                )),
                _ => {}
            }
        }
        let compared = vec![migration.manifest.from_revision];
        let affected = self.sessions_for_revision(migration.manifest.from_revision);
        let verdict = match findings.iter().map(|f| f.severity).max() {
            Some(Severity::Breaking) => CompatVerdict::Breaking,
            Some(Severity::Warning) => CompatVerdict::Caution,
            _ => CompatVerdict::Safe,
        };
        Ok(CompatCheckReport {
            target_revision: migration.manifest.to_revision,
            compared_revisions: compared,
            findings,
            affected_clients: affected,
            lossy_transforms: Vec::new(),
            verdict,
        })
    }
}

// ---------------------------------------------------------------------------
// 3. Schema time-travel + 4. workload capture/replay
// ---------------------------------------------------------------------------

impl Session {
    /// Run a read-only SELECT as if pinned to `revision` (any committed
    /// revision, including retired/draft — this is an inspection tool, not
    /// a client connection, so lease rules do not apply). The session's own
    /// pin is restored afterwards. Row data is current data projected
    /// through transforms into that revision's shape.
    pub fn execute_as_of_revision(
        &mut self,
        sql: &str,
        params: &[Value],
        revision: RevisionId,
    ) -> Result<QueryResult> {
        let statements = crate::parser::parse_all(sql)?;
        if statements.len() != 1 || !matches!(statements[0], Statement::Select(_)) {
            return Err(VaziError::invalid(
                "AS OF REVISION time-travel is read-only: exactly one SELECT statement",
            ));
        }
        // Revision must exist (clear error instead of a silent head query).
        self.db.schema_revision(revision)?;
        let saved = self.pinned_revision;
        self.pinned_revision = Some(revision);
        let result = self.execute_statement(statements.into_iter().next().unwrap(), params);
        self.pinned_revision = saved;
        let _ = self.touch_lease(false);
        result
    }
}

impl VaziDb {
    /// Schema time-travel by revision id (see `Session::execute_as_of_revision`).
    pub fn query_as_of_revision(
        self: &std::sync::Arc<Self>,
        sql: &str,
        params: &[Value],
        revision: RevisionId,
    ) -> Result<QueryResult> {
        let mut session = self.session();
        let result = session.execute_as_of_revision(sql, params, revision);
        session.disconnect();
        result
    }

    /// Schema time-travel by wall-clock timestamp (microseconds since epoch):
    /// resolves to the newest revision created at or before `micros`.
    /// Revisions are retained indefinitely, so this never expires; it
    /// travels the schema, not historical row values.
    pub fn revision_at_timestamp(&self, micros: i64) -> Result<RevisionId> {
        self.schema_revisions()
            .into_iter()
            .filter(|r| r.created_at_micros <= micros)
            .max_by_key(|r| (r.created_at_micros, r.id.0))
            .map(|r| r.id)
            .ok_or_else(|| {
                VaziError::new(
                    ErrorCode::RevisionNotFound,
                    format!("no schema revision existed at timestamp {micros}"),
                )
            })
    }

    pub fn query_as_of_timestamp(
        self: &std::sync::Arc<Self>,
        sql: &str,
        params: &[Value],
        micros: i64,
    ) -> Result<QueryResult> {
        let revision = self.revision_at_timestamp(micros)?;
        self.query_as_of_revision(sql, params, revision)
    }

    // -- workload capture ---------------------------------------------------
    /// Start recording SELECT statements executed by any session on this
    /// database (in-memory; for replay against a draft schema). Recording
    /// is off by default and capped to keep memory bounded.
    pub fn start_workload_capture(&self) {
        let mut state = self.phase_d.lock().unwrap();
        state.capturing = true;
        state.captured.clear();
    }

    /// Stop recording and return the captured SELECT statements, in order.
    pub fn stop_workload_capture(&self) -> Vec<String> {
        let mut state = self.phase_d.lock().unwrap();
        state.capturing = false;
        std::mem::take(&mut state.captured)
    }

    pub(crate) fn record_workload(&self, sql: &str) {
        let mut state = self.phase_d.lock().unwrap();
        if state.capturing && state.captured.len() < 10_000 {
            state.captured.push(sql.to_string());
        }
    }
}

/// One replayed query's outcome on the baseline vs the target revision.
#[derive(Debug, Clone, PartialEq)]
pub enum ReplayOutcome {
    /// Same columns and same rows (exact, ordered comparison).
    Unchanged,
    /// Runs on both, but columns or rows differ.
    Changed { detail: String },
    /// Ran on the baseline, fails on the target revision.
    Broken { error: String },
    /// Failed on the baseline too (not the target's fault).
    BaselineError { error: String },
    /// Not a SELECT: replay is read-only by design.
    Skipped { reason: String },
}

#[derive(Debug, Clone)]
pub struct ReplayEntry {
    pub sql: String,
    pub outcome: ReplayOutcome,
}

#[derive(Debug, Clone)]
pub struct ReplayReport {
    pub baseline_revision: Option<RevisionId>,
    pub target_revision: RevisionId,
    pub entries: Vec<ReplayEntry>,
}

impl ReplayReport {
    pub fn broken(&self) -> usize {
        self.entries
            .iter()
            .filter(|e| matches!(e.outcome, ReplayOutcome::Broken { .. }))
            .count()
    }
    pub fn changed(&self) -> usize {
        self.entries
            .iter()
            .filter(|e| matches!(e.outcome, ReplayOutcome::Changed { .. }))
            .count()
    }
    pub fn render(&self, lang: Lang) -> String {
        let mut lines = vec![match lang {
            Lang::En => format!(
                "Workload replay against revision {} ({} quer{}, {} broken, {} changed)",
                self.target_revision.0,
                self.entries.len(),
                if self.entries.len() == 1 { "y" } else { "ies" },
                self.broken(),
                self.changed()
            ),
            Lang::Ar => format!(
                "إعادة تشغيل عبء العمل مقابل النسخة {} ({} استعلام، {} منكسر، {} متغير)",
                self.target_revision.0,
                self.entries.len(),
                self.broken(),
                self.changed()
            ),
        }];
        for e in &self.entries {
            let tag = match &e.outcome {
                ReplayOutcome::Unchanged => lang.pick("unchanged", "دون تغيير").to_string(),
                ReplayOutcome::Changed { detail } => {
                    format!("{}: {detail}", lang.pick("CHANGED", "تغيّر"))
                }
                ReplayOutcome::Broken { error } => {
                    format!("{}: {error}", lang.pick("BROKEN", "انكسر"))
                }
                ReplayOutcome::BaselineError { error } => {
                    format!("{}: {error}", lang.pick("baseline error", "خطأ في الأساس"))
                }
                ReplayOutcome::Skipped { reason } => {
                    format!("{}: {reason}", lang.pick("skipped", "تُخطي"))
                }
            };
            lines.push(format!("[{tag}] {}", e.sql.trim()));
        }
        lines.join("\n")
    }
}

impl VaziDb {
    /// Deterministic workload replay: run each captured/file workload query
    /// on the current active revision and on `target` (e.g. a staged draft
    /// before activation), over the same current data, and report which
    /// queries break or change results. Read-only: non-SELECT statements
    /// are skipped, never executed. Comparison is exact (columns + ordered
    /// rows), so add ORDER BY to workload queries for stable diffs.
    pub fn replay_workload(
        self: &std::sync::Arc<Self>,
        queries: &[String],
        target: RevisionId,
    ) -> Result<ReplayReport> {
        self.schema_revision(target)?;
        let baseline = self.active_schema_revision().map(|r| r.id);
        let mut session = self.session();
        let mut entries = Vec::new();
        for sql in queries {
            let trimmed = sql.trim().trim_end_matches(';').trim();
            if trimmed.is_empty() || trimmed.starts_with("--") {
                continue;
            }
            let is_select = crate::parser::parse_all(trimmed)
                .map(|s| s.len() == 1 && matches!(s[0], Statement::Select(_)))
                .unwrap_or(false);
            if !is_select {
                entries.push(ReplayEntry {
                    sql: sql.clone(),
                    outcome: ReplayOutcome::Skipped {
                        reason: "replay is read-only (SELECT only)".into(),
                    },
                });
                continue;
            }
            let base_result = session.execute(trimmed, &[]);
            let outcome = match base_result {
                Err(e) => ReplayOutcome::BaselineError { error: e.message },
                Ok(base) => match session.execute_as_of_revision(trimmed, &[], target) {
                    Err(e) => ReplayOutcome::Broken { error: e.message },
                    Ok(next) => {
                        if base.columns == next.columns && base.rows == next.rows {
                            ReplayOutcome::Unchanged
                        } else if base.columns != next.columns {
                            ReplayOutcome::Changed {
                                detail: format!("columns {:?} -> {:?}", base.columns, next.columns),
                            }
                        } else {
                            ReplayOutcome::Changed {
                                detail: format!(
                                    "rows differ ({} row(s) -> {} row(s))",
                                    base.rows.len(),
                                    next.rows.len()
                                ),
                            }
                        }
                    }
                },
            };
            entries.push(ReplayEntry {
                sql: sql.clone(),
                outcome,
            });
        }
        session.disconnect();
        Ok(ReplayReport {
            baseline_revision: baseline,
            target_revision: target,
            entries,
        })
    }
}

// ---------------------------------------------------------------------------
// 5. Change feed with schema-version translation
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct TranslatedChanges {
    /// Events rewritten into the target revision's table/field names and
    /// types (transforms applied). `event.revision` is the target revision.
    pub events: Vec<ChangeEvent>,
    /// Events whose table does not exist in the target revision.
    pub omitted: usize,
    /// Human notes (e.g. a type changed with no transform to convert with).
    pub notes: Vec<String>,
}

impl VaziDb {
    /// Change feed for a subscriber pinned to `target`: events written by
    /// any revision are translated into the target's shape — renames follow
    /// stable FieldIds, type changes run through registered transforms
    /// (forward or inverse), fields the target does not have are dropped,
    /// fields the writer did not have appear as their default/NULL, and
    /// events for tables absent in the target are omitted (counted).
    pub fn changes_since_as(
        &self,
        since: u64,
        table: Option<&str>,
        limit: usize,
        target: RevisionId,
    ) -> Result<TranslatedChanges> {
        let target_rev = self.schema_revision(target)?;
        let raw = self.try_changes_since(since, None, limit)?;
        let meta = self.meta.lock().unwrap();
        let compat_state = meta.compat.clone();
        let schema = meta.schema.clone();
        drop(meta);
        let mut events = Vec::new();
        let mut omitted = 0usize;
        let mut notes = Vec::new();
        for event in raw {
            let Some(target_table) = target_rev.table_by_id(TableId(event.table_id)) else {
                omitted += 1;
                continue;
            };
            if target_table.retired {
                omitted += 1;
                continue;
            }
            if let Some(want) = table {
                if !target_table.name.eq_ignore_ascii_case(want) {
                    continue;
                }
            }
            let writer_rev_id = event.revision.map(RevisionId);
            // Build a FieldId-keyed record from the writer's row image.
            let mut record = Record::new();
            if let Some(writer_id) = writer_rev_id {
                if let Ok(writer_rev) = schema.revision(writer_id) {
                    if let Some(writer_table) = writer_rev.table_by_id(TableId(event.table_id)) {
                        for (name, value) in &event.row {
                            if let Some(field) = writer_table
                                .fields
                                .iter()
                                .find(|f| f.name.eq_ignore_ascii_case(name))
                            {
                                record.fields.insert(field.field_id, value.clone());
                            }
                        }
                    }
                }
            }
            if record.fields.is_empty() && !event.row.is_empty() {
                // Writer revision unknown (pre-revision event): fall back to
                // matching names against the target table directly.
                for (name, value) in &event.row {
                    if let Some(field) = target_table
                        .fields
                        .iter()
                        .find(|f| !f.dropped && f.name.eq_ignore_ascii_case(name))
                    {
                        record.fields.insert(field.field_id, value.clone());
                    }
                }
            }
            // Project through transforms writer -> target.
            let projected = match writer_rev_id {
                Some(writer_id) if writer_id != target => project_row(
                    &compat_state,
                    event.table_id,
                    &record,
                    writer_id,
                    target,
                    ProjectionMode::Read,
                )
                .unwrap_or_else(|e| {
                    notes.push(format!(
                        "seq {}: transform projection failed ({e}); values passed through unconverted",
                        event.seq
                    ));
                    record.clone()
                }),
                _ => record.clone(),
            };
            let mut row: Vec<(String, Value)> = Vec::new();
            for field in target_table.active_fields() {
                let value = projected
                    .get(field.field_id)
                    .cloned()
                    .unwrap_or_else(|| field.default.clone().unwrap_or(Value::Null));
                row.push((field.name.clone(), value));
            }
            let pk = target_table
                .active_fields()
                .into_iter()
                .find(|f| f.primary_key)
                .and_then(|f| {
                    projected
                        .get(f.field_id)
                        .map(|v| (f.name.clone(), v.clone()))
                });
            events.push(ChangeEvent {
                seq: event.seq,
                commit_seq: event.commit_seq,
                lsn: event.lsn,
                table: target_table.name.clone(),
                table_id: event.table_id,
                op: event.op,
                row_id: event.row_id,
                pk,
                revision: Some(target.0),
                committed_at_micros: event.committed_at_micros,
                row,
            });
        }
        Ok(TranslatedChanges {
            events,
            omitted,
            notes,
        })
    }
}

// ---------------------------------------------------------------------------
// 6. Branchable databases
// ---------------------------------------------------------------------------

pub const BRANCH_MARKER: &str = "evora-branch.txt";

#[derive(Debug, Clone, PartialEq)]
pub struct BranchInfo {
    pub path: PathBuf,
    pub source: String,
    pub created_at_micros: i64,
}

fn copy_dir_contents(src: &Path, dest: &Path) -> Result<()> {
    std::fs::create_dir_all(dest)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let from = entry.path();
        let to = dest.join(entry.file_name());
        if from.is_dir() {
            copy_dir_contents(&from, &to)?;
        } else if !to.exists() {
            // Try a reflink (copy-on-write) first where the filesystem
            // supports it; fall back to a plain copy. Hard links are NOT
            // used: in-place page writes would corrupt the source.
            let reflinked = std::process::Command::new("cp")
                .args(["--reflink=always", "--"])
                .arg(&from)
                .arg(&to)
                .output()
                .map(|o| o.status.success())
                .unwrap_or(false);
            if !reflinked {
                std::fs::copy(&from, &to)?;
            }
        }
    }
    Ok(())
}

impl VaziDb {
    /// Fork this database into `dest` as an independent branch: a
    /// consistent hot snapshot (checkpoint under the engine lock, writers
    /// block briefly) plus sidecar/auth/audit files, marked with
    /// `evora-branch.txt`. Open the branch with `VaziDb::open(dest)`;
    /// writes there never touch the source. `dest` must not already hold a
    /// database. Test migrations on the branch, then `discard_branch` it or
    /// `promote_branch` it over a closed target.
    pub fn fork_branch(&self, dest: &Path) -> Result<BranchInfo> {
        if dest.join("data.vazi").exists() {
            return Err(VaziError::invalid(format!(
                "branch destination {} already contains a database",
                dest.display()
            )));
        }
        self.engine.hot_snapshot(dest)?;
        // Sidecars (contracts/TTL/MV, auth, audit) ride along; data/WAL were
        // already copied consistently by hot_snapshot.
        for entry in std::fs::read_dir(self.dir())? {
            let entry = entry?;
            let name = entry.file_name();
            let name_str = name.to_string_lossy();
            if name_str == "data.vazi" || name_str == "wal.log" || name_str == BRANCH_MARKER {
                continue;
            }
            // Transient tmp files (lease/meta/state saves in flight
            // on another thread) are not sidecars: copying one can
            // fail with ENOENT when its writer renames it away, and
            // a stale copy in the branch would be meaningless.
            if name_str.contains(".tmp") {
                continue;
            }
            let from = entry.path();
            let to = dest.join(&name);
            if from.is_dir() {
                copy_dir_contents(&from, &to)?;
            } else if !to.exists() {
                std::fs::copy(&from, &to)?;
            }
        }
        let info = BranchInfo {
            path: dest.to_path_buf(),
            source: self.dir().display().to_string(),
            created_at_micros: vazi_schema::now_micros(),
        };
        std::fs::write(
            dest.join(BRANCH_MARKER),
            format!(
                "source={}\ncreated_at_micros={}\n",
                info.source, info.created_at_micros
            ),
        )?;
        self.audit(
            "branch",
            "embedded",
            "fork_branch",
            "success",
            &format!("dest={}", dest.display()),
        );
        Ok(info)
    }
}

/// Read branch metadata; errors if `dir` is not a marked branch.
pub fn branch_info(dir: &Path) -> Result<BranchInfo> {
    let text = std::fs::read_to_string(dir.join(BRANCH_MARKER)).map_err(|_| {
        VaziError::invalid(format!(
            "{} is not an VAZI branch (no marker)",
            dir.display()
        ))
    })?;
    let mut source = String::new();
    let mut created = 0i64;
    for line in text.lines() {
        if let Some(v) = line.strip_prefix("source=") {
            source = v.to_string();
        }
        if let Some(v) = line.strip_prefix("created_at_micros=") {
            created = v.parse().unwrap_or(0);
        }
    }
    Ok(BranchInfo {
        path: dir.to_path_buf(),
        source,
        created_at_micros: created,
    })
}

/// Delete a branch directory. Refuses anything without the branch marker,
/// so it can never delete a primary database by mistake.
pub fn discard_branch(dir: &Path) -> Result<()> {
    branch_info(dir)?;
    std::fs::remove_dir_all(dir)?;
    Ok(())
}

/// Promote a branch over `target`: the current target is first moved aside
/// to `<target>.pre-promote-<micros>` (kept, never deleted), then the
/// branch directory is moved into place and its marker removed. The target
/// database must be closed (no open `VaziDb`/server on it) — this is a
/// file-level swap. Returns the backup path of the old target, if any.
pub fn promote_branch(branch: &Path, target: &Path) -> Result<Option<PathBuf>> {
    branch_info(branch)?;
    if branch == target {
        return Err(VaziError::invalid(
            "branch and target are the same directory",
        ));
    }
    let backup = if target.exists() {
        let backup = PathBuf::from(format!(
            "{}.pre-promote-{}",
            target.display(),
            vazi_schema::now_micros()
        ));
        std::fs::rename(target, &backup)?;
        Some(backup)
    } else {
        None
    };
    match std::fs::rename(branch, target) {
        Ok(()) => {}
        Err(_) => {
            // Cross-filesystem: copy then remove the branch.
            copy_dir_contents(branch, target)?;
            std::fs::remove_dir_all(branch)?;
        }
    }
    let _ = std::fs::remove_file(target.join(BRANCH_MARKER));
    Ok(backup)
}

// ---------------------------------------------------------------------------
// Phase D sidecar state (contracts, TTL policies, materialized views)
// ---------------------------------------------------------------------------

pub const PHASE_D_FILE: &str = "evora-phase-d.txt";

#[derive(Debug, Clone, PartialEq)]
pub enum ContractKind {
    /// Fraction of rows where the field is not NULL must be >= ratio (0..=1).
    NonNullRatio { min_ratio: f64 },
    /// Distinct non-null values / non-null values must be >= ratio.
    UniqueRatio { min_ratio: f64 },
    /// Numeric values must lie within [min, max] (either bound optional).
    Range { min: Option<f64>, max: Option<f64> },
    /// Newest value of a timestamp/micros field must be younger than this.
    Freshness { max_age_micros: i64 },
    /// Table must hold at least this many rows.
    MinRows { min: u64 },
}

#[derive(Debug, Clone, PartialEq)]
pub struct DataContract {
    pub name: String,
    pub table: String,
    pub field: Option<String>,
    pub kind: ContractKind,
    /// When true, violations are only reported (default). Enforcement on
    /// write is intentionally not silent: see docs/PHASE_D.md.
    pub report_only: bool,
}

#[derive(Debug, Clone)]
pub struct ContractResult {
    pub contract: DataContract,
    pub passed: bool,
    pub measured: String,
    pub detail_en: String,
    pub detail_ar: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TtlPolicy {
    pub table: String,
    /// TIMESTAMP or integer-micros column holding each row's expiry.
    pub expiry_column: String,
}

#[derive(Debug, Clone)]
pub struct MaterializedView {
    pub name: String,
    pub sql: String,
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
    pub refreshed_at_micros: Option<i64>,
    pub refreshed_revision: Option<RevisionId>,
}

impl MaterializedView {
    pub fn row_count(&self) -> usize {
        self.rows.len()
    }
    /// Stale = never refreshed, or refreshed under a different schema
    /// revision than `active` (VAZI's revision-aware twist on MVs).
    pub fn is_stale(&self, active: Option<RevisionId>) -> bool {
        self.refreshed_at_micros.is_none() || self.refreshed_revision != active
    }
}

#[derive(Default)]
pub(crate) struct PhaseDState {
    pub contracts: Vec<DataContract>,
    pub ttl_policies: Vec<TtlPolicy>,
    pub materialized_views: Vec<MaterializedView>,
    pub capturing: bool,
    pub captured: Vec<String>,
}

fn hex_encode(s: &str) -> String {
    s.bytes().map(|b| format!("{b:02x}")).collect()
}
fn hex_decode(s: &str) -> Result<String> {
    let bytes = (0..s.len())
        .step_by(2)
        .map(|i| {
            u8::from_str_radix(s.get(i..i + 2).unwrap_or(""), 16)
                .map_err(|_| VaziError::encoding("corrupt phase-d sidecar (hex)"))
        })
        .collect::<Result<Vec<u8>>>()?;
    String::from_utf8(bytes).map_err(|_| VaziError::encoding("corrupt phase-d sidecar (utf8)"))
}
fn bytes_hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}
fn hex_bytes(s: &str) -> Result<Vec<u8>> {
    (0..s.len())
        .step_by(2)
        .map(|i| {
            u8::from_str_radix(s.get(i..i + 2).unwrap_or(""), 16)
                .map_err(|_| VaziError::encoding("corrupt phase-d sidecar (value hex)"))
        })
        .collect()
}

impl PhaseDState {
    /// Load the sidecar. A missing file is a fresh database; a
    /// present-but-corrupt file is an error, never a silent reset
    /// to empty (which would drop contracts/TTL/MVs unnoticed and
    /// then overwrite the evidence on the next save).
    pub fn load(dir: &Path) -> Result<Self> {
        let text = match std::fs::read_to_string(dir.join(PHASE_D_FILE)) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(e) => return Err(e.into()),
        };
        Self::deserialize(&text)
    }

    fn serialize(&self) -> String {
        let mut out = String::from("evora-phase-d v1\n");
        for c in &self.contracts {
            let (kind, a, b) = match &c.kind {
                ContractKind::NonNullRatio { min_ratio } => {
                    ("nonnull", min_ratio.to_string(), "-".into())
                }
                ContractKind::UniqueRatio { min_ratio } => {
                    ("unique", min_ratio.to_string(), "-".into())
                }
                ContractKind::Range { min, max } => (
                    "range",
                    min.map(|v| v.to_string()).unwrap_or_else(|| "-".into()),
                    max.map(|v| v.to_string()).unwrap_or_else(|| "-".into()),
                ),
                ContractKind::Freshness { max_age_micros } => {
                    ("fresh", max_age_micros.to_string(), "-".into())
                }
                ContractKind::MinRows { min } => ("minrows", min.to_string(), "-".into()),
            };
            out.push_str(&format!(
                "contract {} {} {} {} {} {} {}\n",
                hex_encode(&c.name),
                hex_encode(&c.table),
                c.field
                    .as_deref()
                    .map(hex_encode)
                    .unwrap_or_else(|| "-".into()),
                kind,
                a,
                b,
                u8::from(c.report_only)
            ));
        }
        for t in &self.ttl_policies {
            out.push_str(&format!(
                "ttl {} {}\n",
                hex_encode(&t.table),
                hex_encode(&t.expiry_column)
            ));
        }
        for mv in &self.materialized_views {
            out.push_str(&format!(
                "mv {} {} {} {} {}\n",
                hex_encode(&mv.name),
                hex_encode(&mv.sql),
                mv.refreshed_at_micros
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| "-".into()),
                mv.refreshed_revision
                    .map(|r| r.0.to_string())
                    .unwrap_or_else(|| "-".into()),
                mv.columns
                    .iter()
                    .map(|c| hex_encode(c))
                    .collect::<Vec<_>>()
                    .join(",")
            ));
            for row in &mv.rows {
                out.push_str(&format!(
                    "mvrow {} {}\n",
                    hex_encode(&mv.name),
                    row.iter()
                        .map(|v| bytes_hex(&encode_value(v)))
                        .collect::<Vec<_>>()
                        .join(",")
                ));
            }
        }
        out
    }

    fn deserialize(text: &str) -> Result<Self> {
        let corrupt =
            |line: &str| VaziError::encoding(format!("corrupt phase-d sidecar line: {line:?}"));
        let mut lines = text.lines();
        match lines.next() {
            Some("evora-phase-d v1") => {}
            other => {
                return Err(VaziError::encoding(format!(
                    "corrupt phase-d sidecar header: {other:?}"
                )))
            }
        }
        let mut state = Self::default();
        for line in lines {
            if line.is_empty() {
                continue;
            }
            let parts: Vec<&str> = line.split(' ').collect();
            match parts.first().copied() {
                Some("contract") if parts.len() == 8 => {
                    let num =
                        |i: usize| -> Result<f64> { parts[i].parse().map_err(|_| corrupt(line)) };
                    let opt_num = |i: usize| -> Result<Option<f64>> {
                        if parts[i] == "-" {
                            Ok(None)
                        } else {
                            Ok(Some(num(i)?))
                        }
                    };
                    let kind = match parts[4] {
                        "nonnull" => ContractKind::NonNullRatio { min_ratio: num(5)? },
                        "unique" => ContractKind::UniqueRatio { min_ratio: num(5)? },
                        "range" => ContractKind::Range {
                            min: opt_num(5)?,
                            max: opt_num(6)?,
                        },
                        "fresh" => ContractKind::Freshness {
                            max_age_micros: parts[5].parse().map_err(|_| corrupt(line))?,
                        },
                        "minrows" => ContractKind::MinRows {
                            min: parts[5].parse().map_err(|_| corrupt(line))?,
                        },
                        _ => return Err(corrupt(line)),
                    };
                    state.contracts.push(DataContract {
                        name: hex_decode(parts[1])?,
                        table: hex_decode(parts[2])?,
                        field: if parts[3] == "-" {
                            None
                        } else {
                            Some(hex_decode(parts[3])?)
                        },
                        kind,
                        report_only: match parts[7] {
                            "1" => true,
                            "0" => false,
                            _ => return Err(corrupt(line)),
                        },
                    });
                }
                Some("ttl") if parts.len() == 3 => state.ttl_policies.push(TtlPolicy {
                    table: hex_decode(parts[1])?,
                    expiry_column: hex_decode(parts[2])?,
                }),
                Some("mv") if parts.len() == 6 => state.materialized_views.push(MaterializedView {
                    name: hex_decode(parts[1])?,
                    sql: hex_decode(parts[2])?,
                    refreshed_at_micros: if parts[3] == "-" {
                        None
                    } else {
                        Some(parts[3].parse().map_err(|_| corrupt(line))?)
                    },
                    refreshed_revision: if parts[4] == "-" {
                        None
                    } else {
                        Some(RevisionId(parts[4].parse().map_err(|_| corrupt(line))?))
                    },
                    columns: if parts[5].is_empty() {
                        Vec::new()
                    } else {
                        parts[5]
                            .split(',')
                            .map(hex_decode)
                            .collect::<Result<Vec<_>>>()?
                    },
                    rows: Vec::new(),
                }),
                Some("mvrow") if parts.len() == 3 => {
                    let name = hex_decode(parts[1])?;
                    let row = if parts[2].is_empty() {
                        Vec::new()
                    } else {
                        parts[2]
                            .split(',')
                            .map(|h| decode_value(&hex_bytes(h)?))
                            .collect::<Result<Vec<_>>>()?
                    };
                    match state.materialized_views.iter_mut().find(|m| m.name == name) {
                        Some(mv) => mv.rows.push(row),
                        None => return Err(corrupt(line)),
                    }
                }
                _ => return Err(corrupt(line)),
            }
        }
        Ok(state)
    }
}
fn valid_ident(name: &str) -> bool {
    !name.is_empty()
        && name.chars().all(|c| c.is_alphanumeric() || c == '_')
        && !name.chars().next().unwrap().is_numeric()
}

fn numeric(v: &Value) -> Option<f64> {
    match v {
        Value::Int16(x) => Some(*x as f64),
        Value::Int32(x) => Some(*x as f64),
        Value::Int64(x) => Some(*x as f64),
        Value::UInt64(x) => Some(*x as f64),
        Value::Float64(x) => Some(*x),
        Value::Float32(x) => Some(*x as f64),
        Value::Decimal(d) => d.to_string().parse().ok(),
        Value::Money(m) => Some(m.minor as f64 / 100.0),
        Value::Percentage(p) => Some(p.0 as f64 / 100.0),
        Value::Timestamp(t) => Some(t.0 as f64),
        _ => None,
    }
}

impl VaziDb {
    fn save_phase_d(&self) -> Result<()> {
        // Hold the state lock across serialize+write+rename and use
        // a unique tmp name: concurrent saves can neither interleave
        // on one tmp file nor rename an older snapshot over a newer
        // one.
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let state = self.phase_d.lock().unwrap();
        let text = state.serialize();
        let tmp = self.dir().join(format!(
            "{PHASE_D_FILE}.tmp-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let result = std::fs::write(&tmp, text)
            .and_then(|_| std::fs::rename(&tmp, self.dir().join(PHASE_D_FILE)));
        if result.is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
        result?;
        Ok(())
    }

    fn check_table_field(&self, table: &str, field: Option<&str>) -> Result<()> {
        let catalog = self.catalog_snapshot();
        let t = catalog.table(table).ok_or_else(|| {
            VaziError::new(
                ErrorCode::UndefinedTable,
                format!("table {table} does not exist"),
            )
        })?;
        if let Some(f) = field {
            if t.column(f).is_none() {
                return Err(VaziError::new(
                    ErrorCode::UndefinedColumn,
                    format!("column {f} does not exist on {table}"),
                ));
            }
        }
        Ok(())
    }

    // -- 7. data-quality contracts -------------------------------------------
    pub fn add_contract(&self, contract: DataContract) -> Result<()> {
        if !valid_ident(&contract.table)
            || contract
                .field
                .as_deref()
                .map(|f| !valid_ident(f))
                .unwrap_or(false)
        {
            return Err(VaziError::invalid(
                "contract table/field must be plain identifiers",
            ));
        }
        self.check_table_field(&contract.table, contract.field.as_deref())?;
        {
            let mut state = self.phase_d.lock().unwrap();
            state.contracts.retain(|c| c.name != contract.name);
            state.contracts.push(contract);
        }
        self.save_phase_d()
    }

    pub fn contracts(&self) -> Vec<DataContract> {
        self.phase_d.lock().unwrap().contracts.clone()
    }

    pub fn remove_contract(&self, name: &str) -> Result<bool> {
        let removed = {
            let mut state = self.phase_d.lock().unwrap();
            let before = state.contracts.len();
            state.contracts.retain(|c| c.name != name);
            state.contracts.len() != before
        };
        if removed {
            self.save_phase_d()?;
        }
        Ok(removed)
    }

    /// Evaluate every contract against current data. Violations are
    /// reported, never silently enforced on write.
    pub fn evaluate_contracts(self: &std::sync::Arc<Self>) -> Result<Vec<ContractResult>> {
        let contracts = self.contracts();
        let mut out = Vec::new();
        for contract in contracts {
            out.push(self.evaluate_contract(&contract)?);
        }
        Ok(out)
    }

    pub fn evaluate_contract(
        self: &std::sync::Arc<Self>,
        contract: &DataContract,
    ) -> Result<ContractResult> {
        let mut session = self.session();
        let values: Vec<Value> = match &contract.field {
            Some(field) => {
                let r = session.execute(&format!("SELECT {field} FROM {}", contract.table), &[])?;
                r.rows.into_iter().map(|row| row[0].clone()).collect()
            }
            None => {
                let r = session.execute(&format!("SELECT * FROM {}", contract.table), &[])?;
                vec![Value::Int64(r.rows.len() as i64)]
            }
        };
        session.disconnect();
        let total = values.len() as f64;
        let non_null: Vec<&Value> = values.iter().filter(|v| **v != Value::Null).collect();
        let (passed, measured, detail_en, detail_ar) = match &contract.kind {
            ContractKind::NonNullRatio { min_ratio } => {
                let ratio = if total == 0.0 {
                    1.0
                } else {
                    non_null.len() as f64 / total
                };
                (
                    ratio + 1e-12 >= *min_ratio,
                    format!("{ratio:.3}"),
                    format!(
                        "{:.1}% of rows have a value (contract: at least {:.1}%)",
                        ratio * 100.0,
                        min_ratio * 100.0
                    ),
                    format!(
                        "{:.1}% من الصفوف لها قيمة (العقد: على الأقل {:.1}%)",
                        ratio * 100.0,
                        min_ratio * 100.0
                    ),
                )
            }
            ContractKind::UniqueRatio { min_ratio } => {
                let distinct: HashSet<String> =
                    non_null.iter().map(|v| crate::format_value(v)).collect();
                let ratio = if non_null.is_empty() {
                    1.0
                } else {
                    distinct.len() as f64 / non_null.len() as f64
                };
                (
                    ratio + 1e-12 >= *min_ratio,
                    format!("{ratio:.3}"),
                    format!(
                        "{} distinct values among {} non-null rows ({:.1}% unique, contract: at least {:.1}%)",
                        distinct.len(),
                        non_null.len(),
                        ratio * 100.0,
                        min_ratio * 100.0
                    ),
                    format!(
                        "{} قيمة مميزة بين {} صف غير فارغ ({:.1}% تفرّد، العقد: على الأقل {:.1}%)",
                        distinct.len(),
                        non_null.len(),
                        ratio * 100.0,
                        min_ratio * 100.0
                    ),
                )
            }
            ContractKind::Range { min, max } => {
                let mut bad = 0usize;
                let mut seen = 0usize;
                for v in &non_null {
                    if let Some(x) = numeric(v) {
                        seen += 1;
                        if min.map(|m| x < m).unwrap_or(false)
                            || max.map(|m| x > m).unwrap_or(false)
                        {
                            bad += 1;
                        }
                    }
                }
                (
                    bad == 0,
                    format!("{bad} out of range"),
                    format!(
                        "{bad} of {seen} numeric values fall outside [{}, {}]",
                        min.map(|m| m.to_string()).unwrap_or_else(|| "-inf".into()),
                        max.map(|m| m.to_string()).unwrap_or_else(|| "+inf".into())
                    ),
                    format!(
                        "{bad} من {seen} قيمة رقمية تقع خارج النطاق [{}, {}]",
                        min.map(|m| m.to_string()).unwrap_or_else(|| "-inf".into()),
                        max.map(|m| m.to_string()).unwrap_or_else(|| "+inf".into())
                    ),
                )
            }
            ContractKind::Freshness { max_age_micros } => {
                let newest = non_null
                    .iter()
                    .filter_map(|v| numeric(v))
                    .fold(f64::NEG_INFINITY, f64::max);
                let now = vazi_schema::now_micros() as f64;
                let age = now - newest;
                let passed = newest.is_finite() && age <= *max_age_micros as f64;
                (
                    passed,
                    if newest.is_finite() {
                        format!("age {:.1}s", age / 1e6)
                    } else {
                        "no values".into()
                    },
                    if newest.is_finite() {
                        format!(
                            "newest value is {:.1}s old (contract: at most {:.1}s)",
                            age / 1e6,
                            *max_age_micros as f64 / 1e6
                        )
                    } else {
                        "no values at all; freshness cannot hold".into()
                    },
                    if newest.is_finite() {
                        format!(
                            "أحدث قيمة عمرها {:.1} ثانية (العقد: على الأكثر {:.1} ثانية)",
                            age / 1e6,
                            *max_age_micros as f64 / 1e6
                        )
                    } else {
                        "لا توجد قيم أصلًا؛ لا يمكن أن تتحقق الحداثة".into()
                    },
                )
            }
            ContractKind::MinRows { min } => {
                let count = match values.first() {
                    Some(Value::Int64(n)) => *n as u64,
                    _ => values.len() as u64,
                };
                (
                    count >= *min,
                    format!("{count} rows"),
                    format!("table holds {count} rows (contract: at least {min})"),
                    format!("يحتوي الجدول على {count} صف (العقد: على الأقل {min})"),
                )
            }
        };
        Ok(ContractResult {
            contract: contract.clone(),
            passed,
            measured,
            detail_en,
            detail_ar,
        })
    }

    // -- 11a. TTL / expiring rows ---------------------------------------------
    pub fn register_ttl(&self, policy: TtlPolicy) -> Result<()> {
        if !valid_ident(&policy.table) || !valid_ident(&policy.expiry_column) {
            return Err(VaziError::invalid(
                "TTL table/column must be plain identifiers",
            ));
        }
        self.check_table_field(&policy.table, Some(&policy.expiry_column))?;
        {
            let mut state = self.phase_d.lock().unwrap();
            state
                .ttl_policies
                .retain(|p| !(p.table == policy.table && p.expiry_column == policy.expiry_column));
            state.ttl_policies.push(policy);
        }
        self.save_phase_d()
    }

    pub fn ttl_policies(&self) -> Vec<TtlPolicy> {
        self.phase_d.lock().unwrap().ttl_policies.clone()
    }

    /// Delete rows whose expiry column is in the past (NULL = never
    /// expires). Explicit sweep, like other databases' TTL jobs: rows are
    /// not hidden on read before a sweep runs. Returns rows deleted.
    pub fn sweep_expired_rows(self: &std::sync::Arc<Self>) -> Result<u64> {
        self.sweep_expired_rows_at(vazi_schema::now_micros())
    }

    pub fn sweep_expired_rows_at(self: &std::sync::Arc<Self>, now_micros: i64) -> Result<u64> {
        let policies = self.ttl_policies();
        let catalog = self.catalog_snapshot();
        let mut deleted = 0u64;
        let mut session = self.session();
        for policy in &policies {
            let ty = catalog
                .table(&policy.table)
                .and_then(|t| t.column(&policy.expiry_column))
                .map(|c| c.ty.clone());
            let param = match ty {
                Some(SqlType::Timestamp) | Some(SqlType::Timestamptz) => {
                    Value::Timestamp(vazi_types::Timestamp(now_micros))
                }
                _ => Value::Int64(now_micros),
            };
            let result = session.execute(
                &format!(
                    "DELETE FROM {} WHERE {} < $1",
                    policy.table, policy.expiry_column
                ),
                &[param],
            )?;
            deleted += result.rows_affected;
        }
        session.disconnect();
        Ok(deleted)
    }

    // -- 11b. full-text search -------------------------------------------------
    /// Ranked full-text search over a text column. Builds an inverted index
    /// on demand from current rows (honest scope: not a persisted index;
    /// for large corpora this is a scan + index build per call). Arabic
    /// text is normalised (diacritics/tatweel stripped, إأآ→ا, ة→ه, ى→ي)
    /// so queries match across common spelling variants.
    pub fn full_text_search(
        self: &std::sync::Arc<Self>,
        table: &str,
        column: &str,
        query: &str,
        limit: usize,
    ) -> Result<Vec<FtsHit>> {
        if !valid_ident(table) || !valid_ident(column) {
            return Err(VaziError::invalid("table/column must be plain identifiers"));
        }
        self.check_table_field(table, Some(column))?;
        let catalog = self.catalog_snapshot();
        let pk = catalog
            .table(table)
            .and_then(|t| t.pk_column().map(|c| c.name.clone()));
        let select = match &pk {
            Some(pk_name) if pk_name != column => {
                format!("SELECT {pk_name}, {column} FROM {table}")
            }
            _ => format!("SELECT {column} FROM {table}"),
        };
        let mut session = self.session();
        let result = session.execute(&select, &[])?;
        session.disconnect();
        let docs: Vec<(Option<Value>, String)> = result
            .rows
            .into_iter()
            .map(|row| {
                if pk.is_some() && row.len() == 2 {
                    (Some(row[0].clone()), text_of(&row[1]))
                } else {
                    (None, text_of(&row[0]))
                }
            })
            .collect();
        Ok(rank_full_text(&docs, query, limit))
    }

    // -- 11c. geospatial radius search -----------------------------------------
    /// Rows whose GEO column lies within `radius_km` of a point, nearest
    /// first (haversine). Scan-based; no spatial index is claimed.
    pub fn geo_near(
        self: &std::sync::Arc<Self>,
        table: &str,
        column: &str,
        lat: f64,
        lon: f64,
        radius_km: f64,
        limit: usize,
    ) -> Result<Vec<GeoHit>> {
        if !valid_ident(table) || !valid_ident(column) {
            return Err(VaziError::invalid("table/column must be plain identifiers"));
        }
        self.check_table_field(table, Some(column))?;
        let catalog = self.catalog_snapshot();
        let pk = catalog
            .table(table)
            .and_then(|t| t.pk_column().map(|c| c.name.clone()));
        let select = match &pk {
            Some(pk_name) if pk_name != column => {
                format!("SELECT {pk_name}, {column} FROM {table}")
            }
            _ => format!("SELECT {column} FROM {table}"),
        };
        let mut session = self.session();
        let result = session.execute(&select, &[])?;
        session.disconnect();
        let mut hits = Vec::new();
        for row in result.rows {
            let (pk_value, geo_value) = if pk.is_some() && row.len() == 2 {
                (Some(row[0].clone()), &row[1])
            } else {
                (None, &row[0])
            };
            if let Value::Geo(point) = geo_value {
                let distance = haversine_km(lat, lon, point.lat, point.lon);
                if distance <= radius_km {
                    hits.push(GeoHit {
                        pk: pk_value,
                        lat: point.lat,
                        lon: point.lon,
                        distance_km: distance,
                    });
                }
            }
        }
        hits.sort_by(|a, b| a.distance_km.partial_cmp(&b.distance_km).unwrap());
        hits.truncate(limit);
        Ok(hits)
    }

    // -- 11d. materialized views ------------------------------------------------
    pub fn create_materialized_view(&self, name: &str, sql: &str) -> Result<()> {
        let statements = crate::parser::parse_all(sql)?;
        if statements.len() != 1 || !matches!(statements[0], Statement::Select(_)) {
            return Err(VaziError::invalid(
                "a materialized view definition must be exactly one SELECT",
            ));
        }
        {
            let mut state = self.phase_d.lock().unwrap();
            state.materialized_views.retain(|m| m.name != name);
            state.materialized_views.push(MaterializedView {
                name: name.to_string(),
                sql: sql.to_string(),
                columns: Vec::new(),
                rows: Vec::new(),
                refreshed_at_micros: None,
                refreshed_revision: None,
            });
        }
        self.save_phase_d()
    }

    /// Re-run the view's SELECT and store the snapshot, stamped with the
    /// schema revision it was refreshed under.
    pub fn refresh_materialized_view(
        self: &std::sync::Arc<Self>,
        name: &str,
    ) -> Result<MaterializedView> {
        let sql = {
            let state = self.phase_d.lock().unwrap();
            state
                .materialized_views
                .iter()
                .find(|m| m.name == name)
                .map(|m| m.sql.clone())
                .ok_or_else(|| {
                    VaziError::new(
                        ErrorCode::UndefinedTable,
                        format!("materialized view {name} does not exist"),
                    )
                })?
        };
        let mut session = self.session();
        let result = session.execute(&sql, &[])?;
        session.disconnect();
        let refreshed = {
            let mut state = self.phase_d.lock().unwrap();
            let mv = state
                .materialized_views
                .iter_mut()
                .find(|m| m.name == name)
                .unwrap();
            mv.columns = result.columns;
            mv.rows = result.rows;
            mv.refreshed_at_micros = Some(vazi_schema::now_micros());
            mv.refreshed_revision = self.active_schema_revision().map(|r| r.id);
            mv.clone()
        };
        self.save_phase_d()?;
        Ok(refreshed)
    }

    /// Read the stored snapshot (never recomputes). Check `is_stale`
    /// against the active revision before trusting it after a migration.
    pub fn query_materialized_view(&self, name: &str) -> Result<QueryResult> {
        let state = self.phase_d.lock().unwrap();
        let mv = state
            .materialized_views
            .iter()
            .find(|m| m.name == name)
            .ok_or_else(|| {
                VaziError::new(
                    ErrorCode::UndefinedTable,
                    format!("materialized view {name} does not exist"),
                )
            })?;
        Ok(QueryResult {
            columns: mv.columns.clone(),
            rows_affected: mv.rows.len() as u64,
            rows: mv.rows.clone(),
            message: match mv.refreshed_revision {
                Some(r) => format!(
                    "materialized view {name} (refreshed under revision {})",
                    r.0
                ),
                None => format!("materialized view {name} (never refreshed)"),
            },
        })
    }

    pub fn materialized_views(&self) -> Vec<MaterializedView> {
        self.phase_d.lock().unwrap().materialized_views.clone()
    }

    pub fn drop_materialized_view(&self, name: &str) -> Result<bool> {
        let removed = {
            let mut state = self.phase_d.lock().unwrap();
            let before = state.materialized_views.len();
            state.materialized_views.retain(|m| m.name != name);
            state.materialized_views.len() != before
        };
        if removed {
            self.save_phase_d()?;
        }
        Ok(removed)
    }
}

fn text_of(v: &Value) -> String {
    match v {
        Value::Text(s) | Value::Enum(s) | Value::Email(s) | Value::Phone(s) | Value::Json(s) => {
            s.clone()
        }
        Value::Null => String::new(),
        other => crate::format_value(other),
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct FtsHit {
    pub pk: Option<Value>,
    pub score: f64,
    pub snippet: String,
}

/// Normalise a token for matching: lowercase, strip Arabic diacritics and
/// tatweel, fold إأآ→ا, ة→ه, ى→ي, ؤ→و, ئ→ي.
pub fn normalize_token(raw: &str) -> String {
    let folded: String = raw
        .chars()
        .filter(|c| !matches!(c, '\u{0640}' | '\u{064b}'..='\u{0652}' | '\u{0670}'))
        .map(|c| match c {
            'إ' | 'أ' | 'آ' => 'ا',
            'ة' => 'ه',
            'ى' | 'ئ' => 'ي',
            'ؤ' => 'و',
            other => other,
        })
        .collect::<String>()
        .to_lowercase();
    // Fold the Arabic definite article: المدرسة / مدرسة match.
    match folded.strip_prefix("ال") {
        Some(rest) if rest.chars().count() >= 3 => rest.to_string(),
        _ => folded,
    }
}

pub fn tokenize(text: &str) -> Vec<String> {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|t| !t.is_empty())
        .map(normalize_token)
        .filter(|t| !t.is_empty())
        .collect()
}

/// TF-IDF ranking over an on-demand inverted index. Documents matching
/// more distinct query terms rank above single-term matches.
pub fn rank_full_text(docs: &[(Option<Value>, String)], query: &str, limit: usize) -> Vec<FtsHit> {
    let query_terms: Vec<String> = {
        let mut seen = HashSet::new();
        tokenize(query)
            .into_iter()
            .filter(|t| seen.insert(t.clone()))
            .collect()
    };
    if query_terms.is_empty() || docs.is_empty() {
        return Vec::new();
    }
    // Inverted index: term -> [(doc, tf)].
    let mut index: HashMap<String, Vec<(usize, usize)>> = HashMap::new();
    let mut doc_len = vec![0usize; docs.len()];
    for (i, (_, text)) in docs.iter().enumerate() {
        let tokens = tokenize(text);
        doc_len[i] = tokens.len().max(1);
        let mut counts: HashMap<String, usize> = HashMap::new();
        for t in tokens {
            *counts.entry(t).or_default() += 1;
        }
        for (term, tf) in counts {
            index.entry(term).or_default().push((i, tf));
        }
    }
    let n = docs.len() as f64;
    let mut scores: BTreeMap<usize, (f64, usize)> = BTreeMap::new();
    for term in &query_terms {
        if let Some(postings) = index.get(term) {
            let idf = (1.0 + n / postings.len() as f64).ln();
            for (doc, tf) in postings {
                let entry = scores.entry(*doc).or_default();
                entry.0 += (1.0 + (*tf as f64).ln()) * idf / (doc_len[*doc] as f64).sqrt();
                entry.1 += 1;
            }
        }
    }
    let mut hits: Vec<FtsHit> = scores
        .into_iter()
        .map(|(doc, (score, matched))| FtsHit {
            pk: docs[doc].0.clone(),
            // Reward covering more of the query.
            score: score * (matched as f64 / query_terms.len() as f64),
            snippet: docs[doc].1.chars().take(120).collect(),
        })
        .collect();
    hits.sort_by(|a, b| b.score.partial_cmp(&a.score).unwrap());
    hits.truncate(limit);
    hits
}

#[derive(Debug, Clone, PartialEq)]
pub struct GeoHit {
    pub pk: Option<Value>,
    pub lat: f64,
    pub lon: f64,
    pub distance_km: f64,
}

pub fn haversine_km(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    let r = 6371.0088;
    let dlat = (lat2 - lat1).to_radians();
    let dlon = (lon2 - lon1).to_radians();
    let a = (dlat / 2.0).sin().powi(2)
        + lat1.to_radians().cos() * lat2.to_radians().cos() * (dlon / 2.0).sin().powi(2);
    2.0 * r * a.sqrt().asin()
}

// ---------------------------------------------------------------------------
// 8. Self-describing errors with fix suggestions (EN+AR)
// ---------------------------------------------------------------------------

fn levenshtein(a: &str, b: &str) -> usize {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    for (i, ca) in a.iter().enumerate() {
        let mut cur = vec![i + 1];
        for (j, cb) in b.iter().enumerate() {
            cur.push(
                (prev[j] + usize::from(ca != cb))
                    .min(prev[j + 1] + 1)
                    .min(cur[j] + 1),
            );
        }
        prev = cur;
    }
    prev[b.len()]
}

fn did_you_mean<'a>(name: &str, candidates: &[&'a str]) -> Option<&'a str> {
    candidates
        .iter()
        .map(|c| (levenshtein(&name.to_lowercase(), &c.to_lowercase()), *c))
        .filter(|(d, c)| *d >= 1 && *d <= 3 && *d < c.len().max(name.len()))
        .min_by_key(|(d, _)| *d)
        .map(|(_, c)| c)
}

/// Append a bilingual fix hint to common errors. The original message and
/// error code are preserved verbatim (prefix), so existing matching on
/// messages/codes keeps working; the hint is additive.
pub fn enrich_error(db: &VaziDb, pinned: Option<RevisionId>, err: VaziError) -> VaziError {
    if err.message.contains("\nHint:") {
        return err;
    }
    let hint = error_hint(db, pinned, &err);
    match hint {
        Some((en, ar)) => VaziError::new(
            err.code,
            format!("{}\nHint: {en}\nتلميح: {ar}", err.message),
        ),
        None => err,
    }
}

fn error_hint(
    db: &VaziDb,
    pinned: Option<RevisionId>,
    err: &VaziError,
) -> Option<(String, String)> {
    let msg = &err.message;
    match err.code {
        ErrorCode::UndefinedColumn => {
            // "column [qual.]name does not exist" / "column name does not exist on table"
            let rest = msg.strip_prefix("column ")?;
            let name = rest
                .split(" does not exist")
                .next()?
                .rsplit('.')
                .next()?
                .trim()
                .to_string();
            let catalog = db.effective_catalog(pinned);
            let mut columns: Vec<&str> = Vec::new();
            for t in &catalog.tables {
                for c in t.active_columns() {
                    columns.push(&c.name);
                }
            }
            // Which other revision has this column? (schema-aware hint)
            let mut elsewhere: Vec<String> = Vec::new();
            for rev in db.schema_revisions() {
                if Some(rev.id) == pinned {
                    continue;
                }
                for t in &rev.tables {
                    if t.retired {
                        continue;
                    }
                    for f in t.active_fields() {
                        if f.name.eq_ignore_ascii_case(&name) {
                            elsewhere.push(format!(
                                "'{}.{}' exists in revision {} ({})",
                                t.name,
                                f.name,
                                rev.id.0,
                                f.ty.display()
                            ));
                        }
                    }
                }
            }
            // A renamed field keeps its identity: point at the new name.
            let mut renamed: Option<(String, String, u64)> = None;
            if let Some(pin) = pinned {
                if let Ok(pin_rev) = db.schema_revision(pin) {
                    for rev in db.schema_revisions() {
                        if rev.id == pin {
                            continue;
                        }
                        for t in &rev.tables {
                            for f in t.active_fields() {
                                if f.name.eq_ignore_ascii_case(&name) {
                                    if let Some((pt, pf)) = pin_rev.field(f.field_id) {
                                        if !pf.dropped
                                            && !pf.name.eq_ignore_ascii_case(&name)
                                        {
                                            renamed = Some((
                                                pt.name.clone(),
                                                pf.name.clone(),
                                                rev.id.0,
                                            ));
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
            let mut en_parts = Vec::new();
            let mut ar_parts = Vec::new();
            if let Some((table, new_name, from_rev)) = renamed {
                en_parts.push(format!(
                    "'{name}' was renamed to '{new_name}' on table '{table}' (same field identity); in your pinned revision use '{new_name}', or pin revision {from_rev} to keep using '{name}'."
                ));
                ar_parts.push(format!(
                    "أُعيدت تسمية '{name}' إلى '{new_name}' في الجدول '{table}' (نفس هوية الحقل)؛ في نسختك المثبّتة استخدم '{new_name}'، أو ثبّت على النسخة {from_rev} لتظل تستخدم '{name}'."
                ));
            } else if let Some(suggestion) = did_you_mean(&name, &columns) {
                en_parts.push(format!("did you mean '{suggestion}'?"));
                ar_parts.push(format!("هل تقصد '{suggestion}'؟"));
            }
            if !elsewhere.is_empty() && en_parts.is_empty() {
                en_parts.push(format!(
                    "this column exists in another schema revision: {}. Pin that revision (connect with --revision) or use AS OF REVISION to query it.",
                    elsewhere.join("; ")
                ));
                ar_parts.push(format!(
                    "هذا العمود موجود في نسخة مخطط أخرى: {}. ثبّت على تلك النسخة أو استخدم AS OF REVISION للاستعلام عنه.",
                    elsewhere.join("؛ ")
                ));
            }
            if en_parts.is_empty() {
                en_parts.push(
                    "check the spelling, or run DESCRIBE <table> to list the columns of your pinned revision."
                        .into(),
                );
                ar_parts.push(
                    "تحقق من الإملاء، أو نفّذ DESCRIBE <table> لعرض أعمدة نسختك المثبّتة.".into(),
                );
            }
            Some((en_parts.join(" "), ar_parts.join(" ")))
        }
        ErrorCode::UndefinedTable => {
            let rest = msg.strip_prefix("table ")?;
            let name = rest.split(" does not exist").next()?.trim().to_string();
            let catalog = db.effective_catalog(pinned);
            let tables: Vec<&str> = catalog.tables.iter().map(|t| t.name.as_str()).collect();
            let mut en = String::new();
            let mut ar = String::new();
            if let Some(suggestion) = did_you_mean(&name, &tables) {
                en.push_str(&format!("did you mean table '{suggestion}'? "));
                ar.push_str(&format!("هل تقصد الجدول '{suggestion}'؟ "));
            }
            let elsewhere: Vec<u64> = db
                .schema_revisions()
                .into_iter()
                .filter(|r| Some(r.id) != pinned && r.table(&name).is_some())
                .map(|r| r.id.0)
                .collect();
            if !elsewhere.is_empty() {
                en.push_str(&format!(
                    "Table '{name}' exists in revision(s) {}; pin one of them or query AS OF REVISION {}.",
                    elsewhere
                        .iter()
                        .map(|r| r.to_string())
                        .collect::<Vec<_>>()
                        .join(", "),
                    elsewhere[0]
                ));
                ar.push_str(&format!(
                    "الجدول '{name}' موجود في النسخة/النسخ {}؛ ثبّت على إحداها أو استعلم بـ AS OF REVISION {}.",
                    elsewhere
                        .iter()
                        .map(|r| r.to_string())
                        .collect::<Vec<_>>()
                        .join("، "),
                    elsewhere[0]
                ));
            }
            if en.is_empty() {
                en = "run SHOW TABLES to list tables in your pinned revision.".into();
                ar = "نفّذ SHOW TABLES لعرض جداول نسختك المثبّتة.".into();
            }
            Some((en, ar))
        }
        ErrorCode::TypeMismatch => Some((
            "the value's type does not match the column. Cast it explicitly (CAST(x AS type)), or — if this field changed type between schema revisions — check the registered transform with `vazi compat check`; old and new clients should each send their own representation.".into(),
            "نوع القيمة لا يطابق العمود. حوّلها صراحةً (CAST(x AS type))، أو — إن تغيّر نوع هذا الحقل بين نسخ المخطط — راجع التحويل المسجل بأمر `vazi compat check`؛ يجب أن يرسل كلٌّ من العملاء القدامى والجدد تمثيله الخاص.".into(),
        )),
        ErrorCode::DuplicateKey => Some((
            "a row with this primary/unique key already exists. UPDATE it instead, or pick a new key.".into(),
            "يوجد صف بهذا المفتاح الأساسي/الفريد بالفعل. حدّثه بدلًا من ذلك، أو اختر مفتاحًا جديدًا.".into(),
        )),
        ErrorCode::RevisionRetired => Some((
            "this schema revision is retired and takes no new sessions. Reconnect pinned to the active revision (see `vazi schema list`).".into(),
            "نسخة المخطط هذه متقاعدة ولا تقبل جلسات جديدة. أعد الاتصال مثبّتًا على النسخة النشطة (راجع `vazi schema list`).".into(),
        )),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// 9. Plain-language EXPLAIN (EN+AR)
// ---------------------------------------------------------------------------

fn expr_columns(expr: &Expr, out: &mut Vec<String>) {
    match expr {
        Expr::Column { name, .. } => {
            if !out.contains(name) {
                out.push(name.clone());
            }
        }
        Expr::Unary { expr, .. } | Expr::IsNull { expr, .. } | Expr::Cast { expr, .. } => {
            expr_columns(expr, out)
        }
        Expr::Binary { left, right, .. } => {
            expr_columns(left, out);
            expr_columns(right, out);
        }
        Expr::Func { args, .. } => {
            for a in args {
                expr_columns(a, out);
            }
        }
        Expr::In { expr, list, .. } => {
            expr_columns(expr, out);
            for a in list {
                expr_columns(a, out);
            }
        }
        Expr::Like { expr, pattern, .. } => {
            expr_columns(expr, out);
            expr_columns(pattern, out);
        }
        Expr::Between { expr, lo, hi, .. } => {
            expr_columns(expr, out);
            expr_columns(lo, out);
            expr_columns(hi, out);
        }
        _ => {}
    }
}

/// Plain-language sentences for a SELECT, in English or Arabic.
pub fn explain_plain_select(select: &SelectStmt, lang: Lang) -> Vec<String> {
    let mut lines = Vec::new();
    let table = if select.from.name.is_empty() {
        lang.pick("(no table)", "(بدون جدول)").to_string()
    } else {
        select.from.name.clone()
    };
    let mut columns: Vec<String> = Vec::new();
    let mut star = false;
    for p in &select.projections {
        match p {
            Projection::Star(_) => star = true,
            Projection::Expr(e, alias) => {
                if let Some(a) = alias {
                    columns.push(a.clone());
                } else {
                    expr_columns(e, &mut columns);
                }
            }
        }
    }
    lines.push(match lang {
        Lang::En => {
            if star {
                format!("Read every column from table '{table}'.")
            } else if columns.is_empty() {
                format!("Read computed values from table '{table}'.")
            } else {
                format!(
                    "Read {} from table '{table}'.",
                    columns
                        .iter()
                        .map(|c| format!("'{c}'"))
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            }
        }
        Lang::Ar => {
            if star {
                format!("اقرأ كل الأعمدة من الجدول '{table}'.")
            } else if columns.is_empty() {
                format!("اقرأ قيمًا محسوبة من الجدول '{table}'.")
            } else {
                format!(
                    "اقرأ {} من الجدول '{table}'.",
                    columns
                        .iter()
                        .map(|c| format!("'{c}'"))
                        .collect::<Vec<_>>()
                        .join("، ")
                )
            }
        }
    });
    if let Some(rev) = select.as_of_revision {
        lines.push(match lang {
            Lang::En => format!(
                "Use the schema as of revision {rev} (that revision's names/types, current data projected into its shape)."
            ),
            Lang::Ar => format!(
                "استخدم المخطط كما في النسخة {rev} (أسماء وأنواع تلك النسخة، والبيانات الحالية مُسقَطة على شكلها)."
            ),
        });
    }
    for join in &select.joins {
        let kind_en = match join.kind {
            crate::parser::JoinKind::Inner => "only rows that match on both sides",
            crate::parser::JoinKind::Left => {
                "every left row, with NULLs where the right side has no match"
            }
            crate::parser::JoinKind::Right => {
                "every right row, with NULLs where the left side has no match"
            }
            crate::parser::JoinKind::Full => {
                "every row from both sides, with NULLs where there is no match"
            }
            crate::parser::JoinKind::Cross => "every combination of left and right rows",
        };
        let kind_ar = match join.kind {
            crate::parser::JoinKind::Inner => "الصفوف المتطابقة في الطرفين فقط",
            crate::parser::JoinKind::Left => {
                "كل صفوف الطرف الأيسر، مع NULL حيث لا يوجد تطابق في الطرف الأيمن"
            }
            crate::parser::JoinKind::Right => {
                "كل صفوف الطرف الأيمن، مع NULL حيث لا يوجد تطابق في الطرف الأيسر"
            }
            crate::parser::JoinKind::Full => "كل صفوف الطرفين، مع NULL حيث لا يوجد تطابق",
            crate::parser::JoinKind::Cross => "كل تركيبات صفوف الطرفين",
        };
        lines.push(match lang {
            Lang::En => format!("Join table '{}' keeping {kind_en}.", join.table.name),
            Lang::Ar => format!("اربط الجدول '{}' مع الاحتفاظ بـ{kind_ar}.", join.table.name),
        });
    }
    if let Some(where_) = &select.where_ {
        let mut cols = Vec::new();
        expr_columns(where_, &mut cols);
        lines.push(match lang {
            Lang::En => format!(
                "Keep only rows where the condition on {} holds.",
                if cols.is_empty() {
                    "the filter".to_string()
                } else {
                    cols.iter()
                        .map(|c| format!("'{c}'"))
                        .collect::<Vec<_>>()
                        .join(", ")
                }
            ),
            Lang::Ar => format!(
                "احتفظ فقط بالصفوف التي يتحقق فيها الشرط على {}.",
                if cols.is_empty() {
                    "المرشّح".to_string()
                } else {
                    cols.iter()
                        .map(|c| format!("'{c}'"))
                        .collect::<Vec<_>>()
                        .join("، ")
                }
            ),
        });
    }
    if !select.group_by.is_empty() {
        lines.push(
            lang.pick(
                "Group rows and compute aggregates per group.",
                "جمّع الصفوف واحسب التجميعات لكل مجموعة.",
            )
            .to_string(),
        );
    }
    if select.distinct {
        lines.push(
            lang.pick(
                "Remove duplicate result rows.",
                "أزل الصفوف المكررة من النتيجة.",
            )
            .to_string(),
        );
    }
    if !select.order_by.is_empty() {
        lines.push(
            lang.pick("Sort the result rows.", "رتّب صفوف النتيجة.")
                .to_string(),
        );
    }
    if select.limit.is_some() {
        lines.push(
            lang.pick(
                "Return at most the LIMIT number of rows.",
                "أعد على الأكثر عدد الصفوف المحدد في LIMIT.",
            )
            .to_string(),
        );
    }
    lines
}

impl VaziDb {
    /// Plain-language explanation of a SQL statement (EN or AR), without
    /// executing it.
    pub fn explain_plain(&self, sql: &str, lang: Lang) -> Result<Vec<String>> {
        let statements = crate::parser::parse_all(sql)?;
        match statements.first() {
            Some(Statement::Select(select)) => Ok(explain_plain_select(select, lang)),
            Some(Statement::Explain { inner, .. }) => match &**inner {
                Statement::Select(select) => Ok(explain_plain_select(select, lang)),
                _ => Ok(vec![lang
                    .pick(
                        "A non-SELECT statement; see EXPLAIN for the execution plan.",
                        "عبارة غير SELECT؛ راجع EXPLAIN لخطة التنفيذ.",
                    )
                    .to_string()]),
            },
            Some(Statement::Insert { table, .. }) => Ok(vec![match lang {
                Lang::En => format!("Insert new rows into table '{table}'."),
                Lang::Ar => format!("أدخل صفوفًا جديدة في الجدول '{table}'."),
            }]),
            Some(Statement::Update {
                table,
                sets,
                where_,
                ..
            }) => Ok(vec![match lang {
                Lang::En => format!(
                    "Update {} on table '{table}'{}.",
                    sets.iter()
                        .map(|(c, _)| format!("'{c}'"))
                        .collect::<Vec<_>>()
                        .join(", "),
                    if where_.is_some() {
                        " for rows matching the condition"
                    } else {
                        " for every row"
                    }
                ),
                Lang::Ar => format!(
                    "حدّث {} في الجدول '{table}'{}.",
                    sets.iter()
                        .map(|(c, _)| format!("'{c}'"))
                        .collect::<Vec<_>>()
                        .join("، "),
                    if where_.is_some() {
                        " للصفوف المطابقة للشرط"
                    } else {
                        " لكل الصفوف"
                    }
                ),
            }]),
            Some(Statement::Delete { table, where_, .. }) => Ok(vec![match lang {
                Lang::En => format!(
                    "Delete rows from table '{table}'{}.",
                    if where_.is_some() {
                        " that match the condition"
                    } else {
                        " (all of them)"
                    }
                ),
                Lang::Ar => format!(
                    "احذف صفوفًا من الجدول '{table}'{}.",
                    if where_.is_some() {
                        " المطابقة للشرط"
                    } else {
                        " (كلها)"
                    }
                ),
            }]),
            _ => Ok(vec![lang
                .pick(
                    "A schema/administrative statement; see EXPLAIN for details.",
                    "عبارة مخطط/إدارية؛ راجع EXPLAIN للتفاصيل.",
                )
                .to_string()]),
        }
    }
}
