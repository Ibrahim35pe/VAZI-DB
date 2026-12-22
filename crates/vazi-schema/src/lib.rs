//! Vazi DB Phase 4: versioned schema foundation.
//!
//! Every DDL change commits a new **immutable schema revision**: a full
//! snapshot of tables/fields with stable [`TableId`] / [`FieldId`] /
//! [`CanonicalPropertyId`], a content fingerprint, a parent link, a
//! status (`Draft` / `Active` / `Retired`) and an optional branch name.
//! Old revisions stay queryable as metadata forever; a rename keeps the
//! FieldId, a drop retires the field (history kept, id never reused), an
//! add allocates a fresh FieldId + CanonicalPropertyId, and a type change
//! keeps identity but flags the field `transform_required` (Phase 5
//! decides how values convert — nothing is silently rewritten).
//!
//! Branches: `main` is the live line (head `Active`, ancestors
//! `Retired`). Experimental branches are named heads whose revisions are
//! `Draft`. [`SchemaStore::merge_branch`] fast-forwards when possible and
//! otherwise merges only if both sides' diffs from their common ancestor
//! are compatible; a conflicting merge changes nothing. Limits are
//! documented on that method.
//!
//! Persistence: versioned text form; the SQL layer persists it atomically
//! with the catalog in VAZI storage/WAL (chunked blob records), so
//! reopening preserves every revision. Fingerprints are verified on
//! load — a tampered revision fails to load, never silently accepted.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{SystemTime, UNIX_EPOCH};
use vazi_catalog::{Catalog, SqlType};
use vazi_core::{CanonicalPropertyId, ErrorCode, FieldId, Result, RevisionId, TableId, VaziError};
use vazi_types::{decode_value, encode_value, Value};

pub const MAIN_BRANCH: &str = "main";
pub const STATUS: &str = "implemented: Phase 4 versioned schema";

pub fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RevisionStatus {
    Draft,
    Active,
    /// Phase 6: superseded by a migration but still serving pinned (and
    /// new) client sessions until drained + retired.
    Serving,
    Retired,
}

impl RevisionStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Draft => "draft",
            Self::Active => "active",
            Self::Serving => "serving",
            Self::Retired => "retired",
        }
    }
    fn parse(s: &str) -> Result<Self> {
        Ok(match s {
            "draft" => Self::Draft,
            "active" => Self::Active,
            "serving" => Self::Serving,
            "retired" => Self::Retired,
            other => return Err(VaziError::encoding(format!("bad revision status {other}"))),
        })
    }
}

/// One field as it existed in one revision.
#[derive(Debug, Clone, PartialEq)]
pub struct FieldSnapshot {
    pub field_id: FieldId,
    pub canonical_id: CanonicalPropertyId,
    pub name: String,
    pub ty: SqlType,
    pub nullable: bool,
    pub primary_key: bool,
    pub unique: bool,
    /// Retired by DROP COLUMN / DROP TABLE; history kept, id never reused.
    pub dropped: bool,
    /// Type changed vs parent: stored values need a semantic transform
    /// (Phase 5) before they can be read as the new type.
    pub transform_required: bool,
    /// Column default as of this revision (Phase 6: pinned sessions and
    /// added-column projection need the default of *their* revision).
    pub default: Option<Value>,
    /// Dynamic default: "now" or "uuid".
    pub default_expr: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TableSnapshot {
    pub table_id: TableId,
    pub name: String,
    pub retired: bool,
    pub fields: Vec<FieldSnapshot>,
}

impl TableSnapshot {
    pub fn active_fields(&self) -> Vec<&FieldSnapshot> {
        self.fields.iter().filter(|f| !f.dropped).collect()
    }
    pub fn field(&self, field_id: FieldId) -> Option<&FieldSnapshot> {
        self.fields.iter().find(|f| f.field_id == field_id)
    }
}

/// An immutable committed revision. Drafts are the only editable form,
/// and only through `SchemaStore::replace_draft` before commit.
#[derive(Debug, Clone, PartialEq)]
pub struct SchemaRevision {
    pub id: RevisionId,
    pub parent: Option<RevisionId>,
    pub second_parent: Option<RevisionId>,
    pub branch: Option<String>,
    pub status: RevisionStatus,
    pub created_at_micros: i64,
    pub message: String,
    /// FNV-1a 64 over canonical snapshot encoding + parent ids.
    pub fingerprint: u64,
    pub tables: Vec<TableSnapshot>,
}

impl SchemaRevision {
    pub fn fingerprint_hex(&self) -> String {
        format!("{:016x}", self.fingerprint)
    }
    pub fn table(&self, name: &str) -> Option<&TableSnapshot> {
        self.tables
            .iter()
            .find(|t| !t.retired && t.name.eq_ignore_ascii_case(name))
    }
    pub fn table_by_id(&self, id: TableId) -> Option<&TableSnapshot> {
        self.tables.iter().find(|t| t.table_id == id)
    }
    pub fn field(&self, field_id: FieldId) -> Option<(&TableSnapshot, &FieldSnapshot)> {
        self.tables
            .iter()
            .find_map(|t| t.field(field_id).map(|f| (t, f)))
    }
    fn compute_fingerprint(&self) -> u64 {
        fingerprint_of(self.parent, self.second_parent, &self.tables)
    }
}

fn fingerprint_of(
    parent: Option<RevisionId>,
    second_parent: Option<RevisionId>,
    tables: &[TableSnapshot],
) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let mut mix = |bytes: &[u8]| {
        for &b in bytes {
            h ^= b as u64;
            h = h.wrapping_mul(0x0000_0100_0000_01b3);
        }
    };
    mix(&parent.map(|p| p.0).unwrap_or(0).to_le_bytes());
    mix(&second_parent.map(|p| p.0).unwrap_or(0).to_le_bytes());
    let mut tables: Vec<&TableSnapshot> = tables.iter().collect();
    tables.sort_by_key(|t| t.table_id.0);
    for t in tables {
        mix(&t.table_id.0.to_le_bytes());
        mix(t.name.as_bytes());
        mix(&[u8::from(t.retired)]);
        let mut fields: Vec<&FieldSnapshot> = t.fields.iter().collect();
        fields.sort_by_key(|f| f.field_id.0);
        for f in fields {
            mix(&f.field_id.0.to_le_bytes());
            mix(&f.canonical_id.0.to_le_bytes());
            mix(f.name.as_bytes());
            mix(f.ty.encode().as_bytes());
            mix(&[
                u8::from(f.nullable),
                u8::from(f.primary_key),
                u8::from(f.unique),
                u8::from(f.dropped),
                u8::from(f.transform_required),
            ]);
            if let Some(d) = &f.default {
                mix(&encode_value(d));
            }
            if let Some(e) = &f.default_expr {
                mix(e.as_bytes());
            }
        }
    }
    h
}

/// Snapshot the live catalog, carrying retired tables/fields forward from
/// `prev` so dropped history is never lost, and flagging type changes.
/// `transform_required` is sticky: it stays set while the field's type
/// differs from the type its stored values were written under; it clears
/// if the type is changed back. (There is no data-conversion marker yet,
/// so a converted field keeps the flag until then — conservative.)
pub fn snapshot_from_catalog(
    catalog: &Catalog,
    prev: Option<&SchemaRevision>,
) -> Vec<TableSnapshot> {
    let mut tables: Vec<TableSnapshot> = Vec::new();
    for t in &catalog.tables {
        let prev_table = prev.and_then(|p| p.table_by_id(TableId(t.id)));
        let mut fields: Vec<FieldSnapshot> = t
            .columns
            .iter()
            .map(|c| {
                let prev_field = prev_table.and_then(|pt| pt.field(c.field_id));
                let transform_required = match prev_field {
                    Some(pf) if !pf.dropped && pf.ty != c.ty => true,
                    Some(pf) => pf.transform_required && pf.ty == c.ty,
                    None => false,
                };
                FieldSnapshot {
                    field_id: c.field_id,
                    canonical_id: c.canonical_id,
                    name: c.name.clone(),
                    ty: c.ty.clone(),
                    nullable: c.nullable,
                    primary_key: c.primary_key,
                    unique: c.unique,
                    dropped: c.dropped,
                    transform_required: transform_required && !c.dropped,
                    default: c.default.clone(),
                    default_expr: c.default_expr.clone(),
                }
            })
            .collect();
        if let Some(pt) = prev_table {
            for pf in &pt.fields {
                if !fields.iter().any(|f| f.field_id == pf.field_id) {
                    let mut retired = pf.clone();
                    retired.dropped = true;
                    retired.transform_required = false;
                    fields.push(retired);
                }
            }
        }
        tables.push(TableSnapshot {
            table_id: TableId(t.id),
            name: t.name.clone(),
            retired: false,
            fields,
        });
    }
    if let Some(prev) = prev {
        for pt in &prev.tables {
            if !tables.iter().any(|t| t.table_id == pt.table_id) {
                let mut retired = pt.clone();
                retired.retired = true;
                for f in &mut retired.fields {
                    f.dropped = true;
                    f.transform_required = false;
                }
                tables.push(retired);
            }
        }
    }
    tables.sort_by_key(|t| t.table_id.0);
    tables
}

// ---------------------------------------------------------------------------
// Diff
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldRef {
    pub table_id: TableId,
    pub table_name: String,
    pub field_id: FieldId,
    pub canonical_id: CanonicalPropertyId,
    pub name: String,
    pub ty: SqlType,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenamedField {
    pub table_id: TableId,
    pub table_name: String,
    pub field_id: FieldId,
    pub canonical_id: CanonicalPropertyId,
    pub old_name: String,
    pub new_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypeChangedField {
    pub table_id: TableId,
    pub table_name: String,
    pub field_id: FieldId,
    pub canonical_id: CanonicalPropertyId,
    pub name: String,
    pub old_ty: SqlType,
    pub new_ty: SqlType,
    /// Always true: a type change requires a semantic transform decision.
    pub transform_required: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SchemaDiff {
    pub added_tables: Vec<(TableId, String)>,
    pub removed_tables: Vec<(TableId, String)>,
    pub renamed_tables: Vec<(TableId, String, String)>,
    pub added_fields: Vec<FieldRef>,
    /// Fields retired (dropped) in `to` that were active in `from`.
    pub removed_fields: Vec<FieldRef>,
    pub renamed_fields: Vec<RenamedField>,
    pub type_changed_fields: Vec<TypeChangedField>,
    pub nullable_changed_fields: Vec<FieldRef>,
}

impl SchemaDiff {
    pub fn is_empty(&self) -> bool {
        self.added_tables.is_empty()
            && self.removed_tables.is_empty()
            && self.renamed_tables.is_empty()
            && self.added_fields.is_empty()
            && self.removed_fields.is_empty()
            && self.renamed_fields.is_empty()
            && self.type_changed_fields.is_empty()
            && self.nullable_changed_fields.is_empty()
    }
    /// FieldIds this diff touches (for merge-compatibility disjointness).
    fn touched_fields(&self) -> BTreeSet<FieldId> {
        let mut s = BTreeSet::new();
        for f in self
            .added_fields
            .iter()
            .chain(&self.removed_fields)
            .chain(&self.nullable_changed_fields)
        {
            s.insert(f.field_id);
        }
        for f in &self.renamed_fields {
            s.insert(f.field_id);
        }
        for f in &self.type_changed_fields {
            s.insert(f.field_id);
        }
        s
    }
    pub fn describe(&self) -> Vec<String> {
        let mut out = Vec::new();
        for (id, n) in &self.added_tables {
            out.push(format!("+ table {n} ({id})"));
        }
        for (id, n) in &self.removed_tables {
            out.push(format!("- table {n} ({id}) [retired, history kept]"));
        }
        for (id, o, n) in &self.renamed_tables {
            out.push(format!("~ table {o} -> {n} ({id}, identity kept)"));
        }
        for f in &self.added_fields {
            out.push(format!(
                "+ field {}.{} {} ({}, {})",
                f.table_name,
                f.name,
                f.ty.display(),
                f.field_id,
                f.canonical_id
            ));
        }
        for f in &self.removed_fields {
            out.push(format!(
                "- field {}.{} {} ({}, {}) [retired, history kept]",
                f.table_name,
                f.name,
                f.ty.display(),
                f.field_id,
                f.canonical_id
            ));
        }
        for f in &self.renamed_fields {
            out.push(format!(
                "~ field {}.{} -> {} ({}, {}, identity kept)",
                f.table_name, f.old_name, f.new_name, f.field_id, f.canonical_id
            ));
        }
        for f in &self.type_changed_fields {
            out.push(format!(
                "~ field {}.{} type {} -> {} ({}, {}, transform_required)",
                f.table_name,
                f.name,
                f.old_ty.display(),
                f.new_ty.display(),
                f.field_id,
                f.canonical_id
            ));
        }
        for f in &self.nullable_changed_fields {
            out.push(format!(
                "~ field {}.{} nullability changed ({})",
                f.table_name, f.name, f.field_id
            ));
        }
        out
    }
}

fn field_ref(t: &TableSnapshot, f: &FieldSnapshot) -> FieldRef {
    FieldRef {
        table_id: t.table_id,
        table_name: t.name.clone(),
        field_id: f.field_id,
        canonical_id: f.canonical_id,
        name: f.name.clone(),
        ty: f.ty.clone(),
    }
}

/// Diff two revisions by stable identity (TableId/FieldId), so a rename
/// is reported as a rename — never as drop+add.
pub fn diff_revisions(from: &SchemaRevision, to: &SchemaRevision) -> SchemaDiff {
    let mut d = SchemaDiff::default();
    for tt in &to.tables {
        match from.table_by_id(tt.table_id) {
            None => {
                if !tt.retired {
                    d.added_tables.push((tt.table_id, tt.name.clone()));
                    for f in tt.active_fields() {
                        d.added_fields.push(field_ref(tt, f));
                    }
                }
            }
            Some(ft) => {
                if ft.retired && !tt.retired {
                    d.added_tables.push((tt.table_id, tt.name.clone()));
                } else if !ft.retired && tt.retired {
                    d.removed_tables.push((tt.table_id, ft.name.clone()));
                } else if !tt.retired && ft.name != tt.name {
                    d.renamed_tables
                        .push((tt.table_id, ft.name.clone(), tt.name.clone()));
                }
                for tf in &tt.fields {
                    match ft.field(tf.field_id) {
                        None => {
                            if !tf.dropped && !tt.retired {
                                d.added_fields.push(field_ref(tt, tf));
                            }
                        }
                        Some(ff) => {
                            if ff.dropped && !tf.dropped && !tt.retired {
                                d.added_fields.push(field_ref(tt, tf));
                            } else if !ff.dropped && tf.dropped && !ft.retired {
                                // Table-level removal already covers the
                                // table-retired case; report field drops
                                // only within surviving tables to avoid
                                // double-reporting, unless table survived.
                                if !tt.retired {
                                    d.removed_fields.push(field_ref(ft, ff));
                                }
                            } else if !tf.dropped && !tt.retired {
                                if ff.name != tf.name {
                                    d.renamed_fields.push(RenamedField {
                                        table_id: tt.table_id,
                                        table_name: tt.name.clone(),
                                        field_id: tf.field_id,
                                        canonical_id: tf.canonical_id,
                                        old_name: ff.name.clone(),
                                        new_name: tf.name.clone(),
                                    });
                                }
                                if ff.ty != tf.ty {
                                    d.type_changed_fields.push(TypeChangedField {
                                        table_id: tt.table_id,
                                        table_name: tt.name.clone(),
                                        field_id: tf.field_id,
                                        canonical_id: tf.canonical_id,
                                        name: tf.name.clone(),
                                        old_ty: ff.ty.clone(),
                                        new_ty: tf.ty.clone(),
                                        transform_required: true,
                                    });
                                }
                                if ff.nullable != tf.nullable {
                                    d.nullable_changed_fields.push(field_ref(tt, tf));
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    for ft in &from.tables {
        if to.table_by_id(ft.table_id).is_none() && !ft.retired {
            d.removed_tables.push((ft.table_id, ft.name.clone()));
        }
    }
    d
}

// ---------------------------------------------------------------------------
// Store
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct SchemaStore {
    revisions: BTreeMap<RevisionId, SchemaRevision>,
    /// Branch name -> head revision. Always contains `main` once non-empty.
    branches: BTreeMap<String, RevisionId>,
    next_revision_id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompatibilityReport {
    pub compatible: bool,
    pub conflicts: Vec<String>,
    pub base: Option<RevisionId>,
}

impl SchemaStore {
    pub fn new() -> Self {
        Self {
            revisions: BTreeMap::new(),
            branches: BTreeMap::new(),
            next_revision_id: 1,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.revisions.is_empty()
    }
    pub fn revisions(&self) -> Vec<&SchemaRevision> {
        self.revisions.values().collect()
    }
    pub fn revision(&self, id: RevisionId) -> Result<&SchemaRevision> {
        self.revisions.get(&id).ok_or_else(|| {
            VaziError::new(
                ErrorCode::RevisionNotFound,
                format!("schema revision {} does not exist", id.0),
            )
        })
    }
    pub fn branches(&self) -> Vec<(String, RevisionId)> {
        self.branches.iter().map(|(n, h)| (n.clone(), *h)).collect()
    }
    pub fn branch_head(&self, branch: &str) -> Result<RevisionId> {
        self.branches.get(branch).copied().ok_or_else(|| {
            VaziError::new(
                ErrorCode::RevisionNotFound,
                format!("schema branch {branch} does not exist"),
            )
        })
    }
    pub fn active(&self) -> Option<&SchemaRevision> {
        self.branches
            .get(MAIN_BRANCH)
            .and_then(|h| self.revisions.get(h))
    }
    pub fn active_id(&self) -> Option<RevisionId> {
        self.branches.get(MAIN_BRANCH).copied()
    }

    fn validate_identity(&self, tables: &[TableSnapshot]) -> Result<()> {
        // A FieldId must never be recycled for a different canonical
        // property, and a TableId never for a different set of identities
        // than history knows. (Same canonical on several fields is allowed:
        // representations of one property.)
        let mut known: BTreeMap<FieldId, CanonicalPropertyId> = BTreeMap::new();
        for rev in self.revisions.values() {
            for t in &rev.tables {
                for f in &t.fields {
                    known.insert(f.field_id, f.canonical_id);
                }
            }
        }
        let mut seen_fields = BTreeSet::new();
        for t in tables {
            for f in &t.fields {
                if !seen_fields.insert(f.field_id) {
                    return Err(VaziError::new(
                        ErrorCode::SchemaConflict,
                        format!("duplicate {} in schema snapshot", f.field_id),
                    ));
                }
                if let Some(prev) = known.get(&f.field_id) {
                    if *prev != f.canonical_id {
                        return Err(VaziError::new(
                            ErrorCode::SchemaConflict,
                            format!(
                                "{} was {} in history and cannot be reused for {}",
                                f.field_id, prev, f.canonical_id
                            ),
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn insert_revision(
        &mut self,
        parent: Option<RevisionId>,
        second_parent: Option<RevisionId>,
        branch: Option<String>,
        status: RevisionStatus,
        message: &str,
        created_at_micros: i64,
        tables: Vec<TableSnapshot>,
    ) -> Result<RevisionId> {
        self.validate_identity(&tables)?;
        let id = RevisionId(self.next_revision_id);
        self.next_revision_id += 1;
        let fingerprint = fingerprint_of(parent, second_parent, &tables);
        self.revisions.insert(
            id,
            SchemaRevision {
                id,
                parent,
                second_parent,
                branch,
                status,
                created_at_micros,
                message: message.to_string(),
                fingerprint,
                tables,
            },
        );
        Ok(id)
    }

    /// Commit the live catalog as the next `main` revision. If the schema
    /// snapshot is unchanged (e.g. CREATE INDEX, which is not part of the
    /// table/field snapshot) the current head is returned and no revision
    /// is created.
    pub fn commit_catalog(
        &mut self,
        catalog: &Catalog,
        message: &str,
        created_at_micros: i64,
    ) -> Result<RevisionId> {
        let prev = self.active().cloned();
        let tables = snapshot_from_catalog(catalog, prev.as_ref());
        if let Some(prev) = &prev {
            if prev.tables == tables {
                return Ok(prev.id);
            }
        }
        let parent = prev.as_ref().map(|p| p.id);
        let id = self.insert_revision(
            parent,
            None,
            Some(MAIN_BRANCH.to_string()),
            RevisionStatus::Active,
            message,
            created_at_micros,
            tables,
        )?;
        if let Some(prev) = prev {
            if let Some(old) = self.revisions.get_mut(&prev.id) {
                old.status = RevisionStatus::Retired;
            }
        }
        self.branches.insert(MAIN_BRANCH.to_string(), id);
        Ok(id)
    }

    /// Create an experimental branch pointing at an existing revision
    /// (default: current main head). The branch shares history; committing
    /// to it creates `Draft` revisions that do not affect the live catalog.
    pub fn create_branch(&mut self, name: &str, from: Option<RevisionId>) -> Result<RevisionId> {
        if name.is_empty() || name == MAIN_BRANCH {
            return Err(VaziError::invalid(format!(
                "invalid branch name {name:?} (main already exists)"
            )));
        }
        if self.branches.contains_key(name) {
            return Err(VaziError::new(
                ErrorCode::SchemaConflict,
                format!("schema branch {name} already exists"),
            ));
        }
        let head = match from {
            Some(id) => {
                self.revision(id)?;
                id
            }
            None => self.active_id().ok_or_else(|| {
                VaziError::new(
                    ErrorCode::RevisionNotFound,
                    "no schema revisions yet; cannot branch",
                )
            })?,
        };
        self.branches.insert(name.to_string(), head);
        Ok(head)
    }

    /// Commit a catalog snapshot onto an experimental branch as a Draft
    /// revision. Used to model/prototype schema changes off the live line.
    pub fn commit_catalog_to_branch(
        &mut self,
        branch: &str,
        catalog: &Catalog,
        message: &str,
        created_at_micros: i64,
    ) -> Result<RevisionId> {
        if branch == MAIN_BRANCH {
            return self.commit_catalog(catalog, message, created_at_micros);
        }
        let head = self.branch_head(branch)?;
        let prev = self.revision(head)?.clone();
        let tables = snapshot_from_catalog(catalog, Some(&prev));
        if prev.tables == tables {
            return Ok(head);
        }
        let id = self.insert_revision(
            Some(head),
            None,
            Some(branch.to_string()),
            RevisionStatus::Draft,
            message,
            created_at_micros,
            tables,
        )?;
        self.branches.insert(branch.to_string(), id);
        Ok(id)
    }

    /// Commit an explicit snapshot onto a branch (merge/test building block).
    pub fn commit_snapshot_to_branch(
        &mut self,
        branch: &str,
        tables: Vec<TableSnapshot>,
        message: &str,
        created_at_micros: i64,
    ) -> Result<RevisionId> {
        let head = self.branch_head(branch)?;
        let status = if branch == MAIN_BRANCH {
            RevisionStatus::Active
        } else {
            RevisionStatus::Draft
        };
        let id = self.insert_revision(
            Some(head),
            None,
            Some(branch.to_string()),
            status,
            message,
            created_at_micros,
            tables,
        )?;
        if branch == MAIN_BRANCH {
            if let Some(old) = self.revisions.get_mut(&head) {
                if old.status == RevisionStatus::Active {
                    old.status = RevisionStatus::Retired;
                }
            }
        }
        self.branches.insert(branch.to_string(), id);
        Ok(id)
    }

    /// Committed revisions are immutable. This is the only mutation entry
    /// point and it refuses anything but a Draft head revision, whose
    /// snapshot may be replaced before it is merged/committed to main.
    pub fn replace_draft(
        &mut self,
        id: RevisionId,
        tables: Vec<TableSnapshot>,
        message: &str,
    ) -> Result<()> {
        let rev = self.revision(id)?.clone();
        if rev.status != RevisionStatus::Draft {
            return Err(VaziError::new(
                ErrorCode::SchemaConflict,
                format!(
                    "revision {} is {} and immutable; create a new revision instead",
                    id.0,
                    rev.status.as_str()
                ),
            ));
        }
        self.validate_identity(&tables)?;
        let fingerprint = fingerprint_of(rev.parent, rev.second_parent, &tables);
        let entry = self.revisions.get_mut(&id).unwrap();
        entry.tables = tables;
        entry.message = message.to_string();
        entry.fingerprint = fingerprint;
        Ok(())
    }

    /// Phase 6/7: change a revision's lifecycle status (snapshot itself
    /// stays immutable; status is serving metadata, not fingerprinted).
    pub fn set_revision_status(&mut self, id: RevisionId, status: RevisionStatus) -> Result<()> {
        let rev = self.revisions.get_mut(&id).ok_or_else(|| {
            VaziError::new(
                ErrorCode::RevisionNotFound,
                format!("schema revision {} does not exist", id.0),
            )
        })?;
        rev.status = status;
        Ok(())
    }

    /// Phase 7 stage: commit a planned snapshot as a Draft revision whose
    /// parent is `parent`, without moving the main head or touching the
    /// live catalog. Activation is a separate, explicit step.
    pub fn commit_draft_snapshot(
        &mut self,
        parent: RevisionId,
        tables: Vec<TableSnapshot>,
        message: &str,
        created_at_micros: i64,
    ) -> Result<RevisionId> {
        self.revision(parent)?;
        self.insert_revision(
            Some(parent),
            None,
            None,
            RevisionStatus::Draft,
            message,
            created_at_micros,
            tables,
        )
    }

    /// Snapshot tables for a planned catalog relative to a parent revision
    /// (retired history carried forward, transform flags computed).
    pub fn snapshot_for(
        &self,
        parent: RevisionId,
        catalog: &Catalog,
    ) -> Result<Vec<TableSnapshot>> {
        let prev = self.revision(parent)?;
        Ok(snapshot_from_catalog(catalog, Some(prev)))
    }

    /// Phase 7 activate: move the main head to a staged Draft revision.
    /// The previous head keeps `previous_status` (Serving for migration
    /// overlap, so old clients keep working until drain + retire).
    pub fn activate_revision(
        &mut self,
        id: RevisionId,
        previous_status: RevisionStatus,
    ) -> Result<()> {
        let rev = self.revision(id)?.clone();
        if rev.status != RevisionStatus::Draft {
            return Err(VaziError::new(
                ErrorCode::SchemaConflict,
                format!(
                    "revision {} is {} and cannot be activated (only a staged draft can)",
                    id.0,
                    rev.status.as_str()
                ),
            ));
        }
        if let Some(head) = self.active_id() {
            if head != id {
                if let Some(old) = self.revisions.get_mut(&head) {
                    old.status = previous_status;
                }
            }
        }
        let rev = self.revisions.get_mut(&id).unwrap();
        rev.status = RevisionStatus::Active;
        rev.branch = Some(MAIN_BRANCH.to_string());
        self.branches.insert(MAIN_BRANCH.to_string(), id);
        Ok(())
    }

    /// Phase 7 rollback: move the main head back to `id` (Active again)
    /// and retire `retire` (the rolled-back revision). History is kept.
    pub fn restore_head(&mut self, id: RevisionId, retire: RevisionId) -> Result<()> {
        self.revision(id)?;
        self.revision(retire)?;
        if let Some(rev) = self.revisions.get_mut(&retire) {
            rev.status = RevisionStatus::Retired;
        }
        self.revisions.get_mut(&id).unwrap().status = RevisionStatus::Active;
        self.branches.insert(MAIN_BRANCH.to_string(), id);
        Ok(())
    }

    pub fn diff(&self, from: RevisionId, to: RevisionId) -> Result<SchemaDiff> {
        Ok(diff_revisions(self.revision(from)?, self.revision(to)?))
    }

    /// Every appearance of a field across revisions, oldest first.
    pub fn field_history(&self, field_id: FieldId) -> Vec<(RevisionId, String, FieldSnapshot)> {
        let mut out = Vec::new();
        for rev in self.revisions.values() {
            if let Some((t, f)) = rev.field(field_id) {
                out.push((rev.id, t.name.clone(), f.clone()));
            }
        }
        out
    }

    /// Every representation of a canonical property across revisions.
    pub fn canonical_history(
        &self,
        canonical_id: CanonicalPropertyId,
    ) -> Vec<(RevisionId, String, FieldSnapshot)> {
        let mut out = Vec::new();
        for rev in self.revisions.values() {
            for t in &rev.tables {
                for f in &t.fields {
                    if f.canonical_id == canonical_id {
                        out.push((rev.id, t.name.clone(), f.clone()));
                    }
                }
            }
        }
        out
    }

    fn ancestors(&self, mut id: RevisionId) -> Vec<RevisionId> {
        let mut out = Vec::new();
        let mut seen = BTreeSet::new();
        let mut stack = vec![id];
        while let Some(cur) = stack.pop() {
            if !seen.insert(cur) {
                continue;
            }
            out.push(cur);
            if let Some(rev) = self.revisions.get(&cur) {
                if let Some(p) = rev.parent {
                    stack.push(p);
                }
                if let Some(p) = rev.second_parent {
                    stack.push(p);
                }
            }
            id = cur;
        }
        let _ = id;
        out
    }

    pub fn common_ancestor(&self, a: RevisionId, b: RevisionId) -> Option<RevisionId> {
        let anc_a: BTreeSet<RevisionId> = self.ancestors(a).into_iter().collect();
        // Walk b's ancestry breadth-first-ish (parent chain order) and take
        // the first shared revision: the nearest common ancestor on b's line.
        let mut queue = vec![b];
        let mut seen = BTreeSet::new();
        while let Some(cur) = queue.first().copied() {
            queue.remove(0);
            if !seen.insert(cur) {
                continue;
            }
            if anc_a.contains(&cur) {
                return Some(cur);
            }
            if let Some(rev) = self.revisions.get(&cur) {
                if let Some(p) = rev.parent {
                    queue.push(p);
                }
                if let Some(p) = rev.second_parent {
                    queue.push(p);
                }
            }
        }
        None
    }

    /// Can `branch` merge into `into` (default main)? Compatible iff the
    /// diffs from the common ancestor touch disjoint fields/tables, with
    /// no rename-vs-drop, no divergent rename/type-change of the same
    /// field, and no same-name additions under different ids.
    pub fn check_merge(&self, branch: &str, into: &str) -> Result<CompatibilityReport> {
        let branch_head = self.branch_head(branch)?;
        let into_head = self.branch_head(into)?;
        let base = self.common_ancestor(branch_head, into_head);
        let Some(base_id) = base else {
            return Ok(CompatibilityReport {
                compatible: false,
                conflicts: vec!["branches share no common ancestor".to_string()],
                base: None,
            });
        };
        if base_id == branch_head || base_id == into_head {
            return Ok(CompatibilityReport {
                compatible: true,
                conflicts: Vec::new(),
                base,
            });
        }
        let base_rev = self.revision(base_id)?.clone();
        let d_branch = diff_revisions(&base_rev, self.revision(branch_head)?);
        let d_into = diff_revisions(&base_rev, self.revision(into_head)?);
        let mut conflicts = Vec::new();
        let overlap: Vec<FieldId> = d_branch
            .touched_fields()
            .intersection(&d_into.touched_fields())
            .copied()
            .collect();
        for f in overlap {
            // Identical change on both sides is not a conflict.
            let same_rename = d_branch
                .renamed_fields
                .iter()
                .any(|r| r.field_id == f && d_into.renamed_fields.contains(r));
            let same_type = d_branch
                .type_changed_fields
                .iter()
                .any(|r| r.field_id == f && d_into.type_changed_fields.contains(r));
            let both_removed = d_branch.removed_fields.iter().any(|r| r.field_id == f)
                && d_into.removed_fields.iter().any(|r| r.field_id == f);
            if !(same_rename || same_type || both_removed) {
                conflicts.push(format!(
                    "{f} changed on both branches (rename/drop/type-change divergence)"
                ));
            }
        }
        // Same table+field name added under different FieldIds.
        for bf in &d_branch.added_fields {
            for mf in &d_into.added_fields {
                if bf.table_id == mf.table_id
                    && bf.name.eq_ignore_ascii_case(&mf.name)
                    && bf.field_id != mf.field_id
                {
                    conflicts.push(format!(
                        "field {}.{} added on both branches with different ids ({} vs {})",
                        bf.table_name, bf.name, bf.field_id, mf.field_id
                    ));
                }
            }
        }
        // Table removed on one side, field changed on the other.
        for (tid, name) in &d_branch.removed_tables {
            if d_into.touched_fields().iter().any(|f| {
                self.revision(into_head)
                    .map(|r| r.field(*f).map(|(t, _)| t.table_id) == Some(*tid))
                    .unwrap_or(false)
            }) {
                conflicts.push(format!(
                    "table {name} ({tid}) removed on {branch} but changed on {into}"
                ));
            }
        }
        for (tid, name) in &d_into.removed_tables {
            if d_branch.touched_fields().iter().any(|f| {
                self.revision(branch_head)
                    .map(|r| r.field(*f).map(|(t, _)| t.table_id) == Some(*tid))
                    .unwrap_or(false)
            }) {
                conflicts.push(format!(
                    "table {name} ({tid}) removed on {into} but changed on {branch}"
                ));
            }
        }
        Ok(CompatibilityReport {
            compatible: conflicts.is_empty(),
            conflicts,
            base,
        })
    }

    /// Merge `branch` into `into` (default main). Returns the new head of
    /// `into`. Fast-forward when `into` is an ancestor of the branch;
    /// otherwise creates a merge revision (two parents) whose snapshot is
    /// `into`'s snapshot with the branch diff applied.
    ///
    /// Limits (explicit): metadata merge only — no row data is migrated
    /// or rewritten; a merged type change still carries
    /// `transform_required`; conflicting edits to the same field/table
    /// (see `check_merge`) are rejected whole, never partially applied;
    /// indexes/defaults are catalog concerns reconciled by the caller.
    pub fn merge_branch(
        &mut self,
        branch: &str,
        into: &str,
        created_at_micros: i64,
    ) -> Result<RevisionId> {
        if branch == into {
            return Err(VaziError::invalid("cannot merge a branch into itself"));
        }
        let report = self.check_merge(branch, into)?;
        if !report.compatible {
            return Err(VaziError::new(
                ErrorCode::IncompatibleBranch,
                format!(
                    "branch {branch} cannot merge into {into}: {}",
                    report.conflicts.join("; ")
                ),
            ));
        }
        let branch_head = self.branch_head(branch)?;
        let into_head = self.branch_head(into)?;
        if branch_head == into_head {
            return Ok(into_head);
        }
        let base = report.base.unwrap();
        if base == into_head {
            // Fast-forward: promote branch revisions onto the target line.
            let mut path = Vec::new();
            let mut cur = branch_head;
            while cur != into_head {
                path.push(cur);
                cur = self
                    .revision(cur)?
                    .parent
                    .ok_or_else(|| VaziError::internal("broken revision parent chain"))?;
            }
            if into == MAIN_BRANCH {
                if let Some(old) = self.revisions.get_mut(&into_head) {
                    old.status = RevisionStatus::Retired;
                }
                for (i, id) in path.iter().enumerate() {
                    if let Some(rev) = self.revisions.get_mut(id) {
                        rev.status = if i == 0 {
                            RevisionStatus::Active
                        } else {
                            RevisionStatus::Retired
                        };
                        rev.branch = Some(MAIN_BRANCH.to_string());
                    }
                }
            }
            self.branches.insert(into.to_string(), branch_head);
            return Ok(branch_head);
        }
        if base == branch_head {
            return Ok(into_head); // already contained
        }
        // Diverged but compatible: apply branch diff onto into snapshot.
        let base_rev = self.revision(base)?.clone();
        let branch_rev = self.revision(branch_head)?.clone();
        let into_rev = self.revision(into_head)?.clone();
        let merged = apply_snapshot_diff(&into_rev.tables, &base_rev, &branch_rev);
        let status = if into == MAIN_BRANCH {
            RevisionStatus::Active
        } else {
            RevisionStatus::Draft
        };
        let id = self.insert_revision(
            Some(into_head),
            Some(branch_head),
            Some(into.to_string()),
            status,
            &format!("merge {branch} into {into}"),
            created_at_micros,
            merged,
        )?;
        if into == MAIN_BRANCH {
            if let Some(old) = self.revisions.get_mut(&into_head) {
                old.status = RevisionStatus::Retired;
            }
        }
        self.branches.insert(into.to_string(), id);
        Ok(id)
    }
}

/// Apply the changes `base -> branch` onto `target` tables (merge helper).
fn apply_snapshot_diff(
    target: &[TableSnapshot],
    base: &SchemaRevision,
    branch: &SchemaRevision,
) -> Vec<TableSnapshot> {
    let mut out: Vec<TableSnapshot> = target.to_vec();
    for bt in &branch.tables {
        match base.table_by_id(bt.table_id) {
            None => {
                if !out.iter().any(|t| t.table_id == bt.table_id) {
                    out.push(bt.clone());
                }
            }
            Some(base_t) => {
                if let Some(ot) = out.iter_mut().find(|t| t.table_id == bt.table_id) {
                    if bt.retired && !base_t.retired {
                        ot.retired = true;
                        for f in &mut ot.fields {
                            f.dropped = true;
                            f.transform_required = false;
                        }
                        continue;
                    }
                    if bt.name != base_t.name {
                        ot.name = bt.name.clone();
                    }
                    for bf in &bt.fields {
                        match base_t.field(bf.field_id) {
                            None => {
                                if !ot.fields.iter().any(|f| f.field_id == bf.field_id) {
                                    ot.fields.push(bf.clone());
                                }
                            }
                            Some(base_f) => {
                                if bf != base_f {
                                    if let Some(of) =
                                        ot.fields.iter_mut().find(|f| f.field_id == bf.field_id)
                                    {
                                        *of = bf.clone();
                                    }
                                }
                            }
                        }
                    }
                } else {
                    out.push(bt.clone());
                }
            }
        }
    }
    out.sort_by_key(|t| t.table_id.0);
    out
}

// ---------------------------------------------------------------------------
// Serialisation (versioned text; persisted by the SQL layer in storage/WAL)
// ---------------------------------------------------------------------------

fn escape(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    if out.is_empty() {
        out.push_str("%00");
    }
    out
}

fn unescape(s: &str) -> String {
    if s == "%00" {
        return String::new();
    }
    let bytes = s.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(b) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(b);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(s: &str) -> Result<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return Err(VaziError::encoding("odd hex in schema store"));
    }
    (0..s.len() / 2)
        .map(|i| {
            u8::from_str_radix(&s[i * 2..i * 2 + 2], 16)
                .map_err(|_| VaziError::encoding("bad hex in schema store"))
        })
        .collect()
}

impl SchemaStore {
    pub fn serialize(&self) -> String {
        let mut out = String::from("VAZI-SCHEMA 2\n");
        out.push_str(&format!("next {}\n", self.next_revision_id));
        for (name, head) in &self.branches {
            out.push_str(&format!("branch {} {}\n", escape(name), head.0));
        }
        for rev in self.revisions.values() {
            out.push_str(&format!(
                "revision {} {} {} {} {} {} {:016x} {}\n",
                rev.id.0,
                rev.parent.map(|p| p.0).unwrap_or(0),
                rev.second_parent.map(|p| p.0).unwrap_or(0),
                rev.branch
                    .as_deref()
                    .map(escape)
                    .unwrap_or_else(|| "-".into()),
                rev.status.as_str(),
                rev.created_at_micros,
                rev.fingerprint,
                escape(&rev.message),
            ));
            for t in &rev.tables {
                out.push_str(&format!(
                    "table {} {} {} {}\n",
                    rev.id.0,
                    t.table_id.0,
                    escape(&t.name),
                    u8::from(t.retired)
                ));
                for f in &t.fields {
                    let default = match &f.default {
                        Some(v) => hex(&encode_value(v)),
                        None => "-".to_string(),
                    };
                    out.push_str(&format!(
                        "field {} {} {} {} {} {} {} {} {} {} {} {} {}\n",
                        rev.id.0,
                        t.table_id.0,
                        f.field_id.0,
                        f.canonical_id.0,
                        escape(&f.name),
                        f.ty.encode(),
                        u8::from(f.nullable),
                        u8::from(f.primary_key),
                        u8::from(f.unique),
                        u8::from(f.dropped),
                        u8::from(f.transform_required),
                        default,
                        // Same rule as the catalog: raw only when the
                        // space-separated format can represent it,
                        // else "-" plus an escaped `fielddef` line.
                        f.default_expr
                            .as_deref()
                            .filter(|e| {
                                !e.is_empty()
                                    && *e != "-"
                                    && !e.chars().any(|ch| ch.is_whitespace())
                            })
                            .unwrap_or("-"),
                    ));
                    if let Some(expr) = &f.default_expr {
                        if expr.is_empty()
                            || expr == "-"
                            || expr.chars().any(|ch| ch.is_whitespace())
                        {
                            out.push_str(&format!(
                                "fielddef {} {} {} {}\n",
                                rev.id.0,
                                t.table_id.0,
                                f.field_id.0,
                                escape(expr)
                            ));
                        }
                    }
                }
            }
        }
        out
    }

    pub fn deserialize(text: &str) -> Result<Self> {
        let mut lines = text.lines();
        let version = match lines.next() {
            Some("VAZI-SCHEMA 1" | "EVORA-SCHEMA 1") => 1,
            Some("VAZI-SCHEMA 2" | "EVORA-SCHEMA 2") => 2,
            other => return Err(VaziError::encoding(format!("bad schema header: {other:?}"))),
        };
        let mut store = SchemaStore::new();
        let num = |s: &str| -> Result<u64> {
            s.parse()
                .map_err(|_| VaziError::encoding(format!("bad number in schema store: {s}")))
        };
        for line in lines {
            let parts: Vec<&str> = line.split(' ').collect();
            match parts.first().copied() {
                Some("next") if parts.len() == 2 => store.next_revision_id = num(parts[1])?,
                Some("branch") if parts.len() == 3 => {
                    store
                        .branches
                        .insert(unescape(parts[1]), RevisionId(num(parts[2])?));
                }
                Some("revision") if parts.len() == 9 => {
                    let id = RevisionId(num(parts[1])?);
                    let parent = num(parts[2])?;
                    let second = num(parts[3])?;
                    store.revisions.insert(
                        id,
                        SchemaRevision {
                            id,
                            parent: (parent != 0).then_some(RevisionId(parent)),
                            second_parent: (second != 0).then_some(RevisionId(second)),
                            branch: (parts[4] != "-").then(|| unescape(parts[4])),
                            status: RevisionStatus::parse(parts[5])?,
                            created_at_micros: parts[6].parse().map_err(|_| {
                                VaziError::encoding("bad created_at in schema store")
                            })?,
                            fingerprint: u64::from_str_radix(parts[7], 16).map_err(|_| {
                                VaziError::encoding("bad fingerprint in schema store")
                            })?,
                            message: unescape(parts[8]),
                            tables: Vec::new(),
                        },
                    );
                }
                Some("table") if parts.len() == 5 => {
                    let rev_id = RevisionId(num(parts[1])?);
                    let rev = store
                        .revisions
                        .get_mut(&rev_id)
                        .ok_or_else(|| VaziError::encoding("schema table for unknown revision"))?;
                    rev.tables.push(TableSnapshot {
                        table_id: TableId(num(parts[2])?),
                        name: unescape(parts[3]),
                        retired: parts[4] == "1",
                        fields: Vec::new(),
                    });
                }
                Some("field")
                    if (version == 1 && parts.len() == 12)
                        || (version == 2 && parts.len() == 14) =>
                {
                    let rev_id = RevisionId(num(parts[1])?);
                    let table_id = TableId(num(parts[2])?);
                    let rev = store
                        .revisions
                        .get_mut(&rev_id)
                        .ok_or_else(|| VaziError::encoding("schema field for unknown revision"))?;
                    let table = rev
                        .tables
                        .iter_mut()
                        .find(|t| t.table_id == table_id)
                        .ok_or_else(|| VaziError::encoding("schema field for unknown table"))?;
                    table.fields.push(FieldSnapshot {
                        field_id: FieldId(num(parts[3])?),
                        canonical_id: CanonicalPropertyId(num(parts[4])?),
                        name: unescape(parts[5]),
                        ty: SqlType::decode(parts[6])?,
                        nullable: parts[7] == "1",
                        primary_key: parts[8] == "1",
                        unique: parts[9] == "1",
                        dropped: parts[10] == "1",
                        transform_required: parts[11] == "1",
                        default: if version == 2 && parts[12] != "-" {
                            Some(decode_value(&unhex(parts[12])?)?)
                        } else {
                            None
                        },
                        default_expr: if version == 2 && parts[13] != "-" {
                            Some(parts[13].to_string())
                        } else {
                            None
                        },
                    });
                }
                Some("fielddef") if parts.len() == 5 => {
                    let rev_id = RevisionId(num(parts[1])?);
                    let table_id = TableId(num(parts[2])?);
                    let field_id = FieldId(num(parts[3])?);
                    let rev = store.revisions.get_mut(&rev_id).ok_or_else(|| {
                        VaziError::encoding("schema fielddef for unknown revision")
                    })?;
                    let table = rev
                        .tables
                        .iter_mut()
                        .find(|t| t.table_id == table_id)
                        .ok_or_else(|| VaziError::encoding("schema fielddef for unknown table"))?;
                    let field = table
                        .fields
                        .iter_mut()
                        .find(|f| f.field_id == field_id)
                        .ok_or_else(|| VaziError::encoding("schema fielddef for unknown field"))?;
                    field.default_expr = Some(unescape(parts[4]));
                }
                _ => return Err(VaziError::encoding(format!("bad schema line: {line}"))),
            }
        }
        // Immutability check: every fingerprint must match its content.
        for rev in store.revisions.values() {
            if rev.compute_fingerprint() != rev.fingerprint {
                return Err(VaziError::new(
                    ErrorCode::SchemaConflict,
                    format!(
                        "schema revision {} fingerprint mismatch (stored {:016x}, computed {:016x}): revision was modified after commit",
                        rev.id.0,
                        rev.fingerprint,
                        rev.compute_fingerprint()
                    ),
                ));
            }
            store.next_revision_id = store.next_revision_id.max(rev.id.0 + 1);
        }
        for head in store.branches.values() {
            if !store.revisions.contains_key(head) {
                return Err(VaziError::encoding(
                    "schema branch points at unknown revision",
                ));
            }
        }
        Ok(store)
    }
}

/// Rebuild a live catalog from a revision snapshot (used after a merge).
/// Counters advance past every id in the snapshot so nothing is reused;
/// existing indexes whose field survives active are kept, PK/unique
/// auto-indexes are recreated if missing. Defaults are part of the
/// snapshot since Phase 6 (v1 snapshots fall back to the previous catalog).
pub fn catalog_from_revision(rev: &SchemaRevision, previous: &Catalog) -> Catalog {
    use vazi_catalog::{ColumnDef, IndexDef, TableDef};
    let mut catalog = Catalog {
        next_table_id: previous.next_table_id,
        next_field_id: previous.next_field_id,
        next_index_id: previous.next_index_id,
        next_canonical_id: previous.next_canonical_id,
        ..Catalog::default()
    };
    for t in &rev.tables {
        catalog.next_table_id = catalog.next_table_id.max(t.table_id.0 + 1);
        for f in &t.fields {
            catalog.next_field_id = catalog.next_field_id.max(f.field_id.0 + 1);
            catalog.next_canonical_id = catalog.next_canonical_id.max(f.canonical_id.0 + 1);
        }
        if t.retired {
            continue;
        }
        // Preserve defaults from the previous catalog where the field lives.
        let prev_table = previous.table_by_id(t.table_id.0);
        catalog.tables.push(TableDef {
            id: t.table_id.0,
            name: t.name.clone(),
            columns: t
                .fields
                .iter()
                .map(|f| {
                    let prev_col = prev_table.and_then(|pt| pt.column_by_field(f.field_id));
                    ColumnDef {
                        field_id: f.field_id,
                        canonical_id: f.canonical_id,
                        name: f.name.clone(),
                        ty: f.ty.clone(),
                        nullable: f.nullable,
                        primary_key: f.primary_key,
                        unique: f.unique,
                        default: f
                            .default
                            .clone()
                            .or_else(|| prev_col.and_then(|c| c.default.clone())),
                        default_expr: f
                            .default_expr
                            .clone()
                            .or_else(|| prev_col.and_then(|c| c.default_expr.clone())),
                        dropped: f.dropped,
                        generated_expr: prev_col.and_then(|c| c.generated_expr.clone()),
                        identity: prev_col.map(|c| c.identity).unwrap_or(false),
                        identity_always: prev_col.map(|c| c.identity_always).unwrap_or(false),
                    }
                })
                .collect(),
            // FK/CHECK definitions are catalog-level (not revisioned yet);
            // preserve them from the previous catalog for the same table.
            foreign_keys: prev_table
                .map(|pt| pt.foreign_keys.clone())
                .unwrap_or_default(),
            checks: prev_table.map(|pt| pt.checks.clone()).unwrap_or_default(),
        });
    }
    let active_field = |field_id: FieldId| {
        catalog.tables.iter().any(|t| {
            t.columns
                .iter()
                .any(|c| c.field_id == field_id && !c.dropped)
        })
    };
    catalog.views = previous.views.clone();
    catalog.sequences = previous.sequences.clone();
    catalog.table_stats = previous.table_stats.clone();
    catalog.partitions = previous.partitions.clone();
    catalog.strict_permissions = previous.strict_permissions;
    // Triggers are catalog-level (not revisioned); old-revision sessions
    // still fire the live trigger set, like FK/CHECK above.
    catalog.triggers = previous.triggers.clone();
    for idx in &previous.indexes {
        if idx.field_ids.iter().all(|f| active_field(*f)) {
            catalog.indexes.push(idx.clone());
        }
    }
    let tables = catalog.tables.clone();
    for t in &tables {
        for c in &t.columns {
            if (c.primary_key || c.unique)
                && !c.dropped
                && !catalog.indexes.iter().any(|i| i.field_id == c.field_id)
            {
                let prefix = if c.primary_key { "pk" } else { "uq" };
                catalog.indexes.push(IndexDef {
                    id: catalog.next_index_id,
                    name: format!("{prefix}_{}_{}", t.name, c.name),
                    table_id: t.id,
                    field_id: c.field_id,
                    field_ids: vec![c.field_id],
                    unique: true,
                    predicate_sql: None,
                    expression_sql: None,
                    include_field_ids: Vec::new(),
                });
                catalog.next_index_id += 1;
            }
        }
    }
    catalog
}

#[cfg(test)]
mod tests {
    use super::*;
    use vazi_catalog::NewColumn;

    fn col(name: &str, ty: SqlType) -> NewColumn {
        NewColumn {
            name: name.into(),
            ty,
            nullable: true,
            primary_key: false,
            unique: false,
            default: None,
            default_expr: None,
            generated_expr: None,
            identity: false,
            identity_always: false,
        }
    }

    fn users_catalog() -> Catalog {
        let mut cat = Catalog::default();
        let mut id = col("id", SqlType::Int64);
        id.primary_key = true;
        cat.create_table(
            "users",
            vec![
                id,
                col("name", SqlType::Text),
                col("price_cents", SqlType::Int64),
            ],
        )
        .unwrap();
        cat
    }

    #[test]
    fn revisions_immutable_and_identity_stable() {
        let mut cat = users_catalog();
        let mut store = SchemaStore::new();
        let r1 = store.commit_catalog(&cat, "create users", 100).unwrap();
        let name_field = store.revision(r1).unwrap().table("users").unwrap().fields[1].field_id;
        let name_canon = store.revision(r1).unwrap().table("users").unwrap().fields[1].canonical_id;

        cat.rename_column("users", "name", "full_name").unwrap();
        let r2 = store.commit_catalog(&cat, "rename name", 200).unwrap();
        let f = &store.revision(r2).unwrap().table("users").unwrap().fields[1];
        assert_eq!(f.field_id, name_field, "rename keeps FieldId");
        assert_eq!(f.canonical_id, name_canon, "rename keeps canonical id");
        assert_eq!(store.revision(r1).unwrap().status, RevisionStatus::Retired);
        assert_eq!(store.revision(r2).unwrap().status, RevisionStatus::Active);
        assert_eq!(store.revision(r2).unwrap().parent, Some(r1));

        // Diff reports a rename, not drop+add.
        let d = store.diff(r1, r2).unwrap();
        assert_eq!(d.renamed_fields.len(), 1);
        assert!(d.added_fields.is_empty() && d.removed_fields.is_empty());

        // Committed revisions cannot be mutated through the API.
        let err = store.replace_draft(r2, Vec::new(), "tamper").unwrap_err();
        assert_eq!(err.code, ErrorCode::SchemaConflict);
        // ... nor by editing the persisted form (fingerprint check).
        let text = store.serialize();
        let tampered = text.replacen("full%5Fname", "evil%5Fname", 1);
        if tampered != text {
            assert!(SchemaStore::deserialize(&tampered).is_err());
        }
        let tampered2 = text.replacen("full_name", "evil_name", 1);
        assert!(
            SchemaStore::deserialize(&tampered2).is_err(),
            "fingerprint catches edits"
        );

        // No-op commit (index-only DDL) creates no revision.
        assert_eq!(store.commit_catalog(&cat, "noop", 300).unwrap(), r2);
    }

    #[test]
    fn drop_retires_add_allocates_type_change_flags_transform() {
        let mut cat = users_catalog();
        let mut store = SchemaStore::new();
        let r1 = store.commit_catalog(&cat, "create", 1).unwrap();
        let price_field = store.revision(r1).unwrap().table("users").unwrap().fields[2].field_id;

        cat.change_column_type(
            "users",
            "price_cents",
            SqlType::Decimal {
                precision: 12,
                scale: 2,
            },
        )
        .unwrap();
        let r2 = store.commit_catalog(&cat, "price to decimal", 2).unwrap();
        let f = store.revision(r2).unwrap().field(price_field).unwrap().1;
        assert!(f.transform_required, "type change flags transform");
        let d = store.diff(r1, r2).unwrap();
        assert_eq!(d.type_changed_fields.len(), 1);
        assert!(d.type_changed_fields[0].transform_required);

        let dropped = cat.drop_column("users", "price_cents").unwrap();
        assert_eq!(dropped, price_field);
        let added = cat
            .add_column("users", col("price", SqlType::Text))
            .unwrap();
        assert!(added.field_id.0 > dropped.0, "ids never reused");
        assert_ne!(added.canonical_id, f.canonical_id);
        let r3 = store.commit_catalog(&cat, "drop+add", 3).unwrap();
        // History kept: old revision still shows the field, new one retired.
        assert!(
            !store
                .revision(r1)
                .unwrap()
                .field(price_field)
                .unwrap()
                .1
                .dropped
        );
        assert!(
            store
                .revision(r3)
                .unwrap()
                .field(price_field)
                .unwrap()
                .1
                .dropped
        );
        assert_eq!(store.field_history(price_field).len(), 3);
        let d = store.diff(r2, r3).unwrap();
        assert_eq!(d.removed_fields.len(), 1);
        assert_eq!(d.added_fields.len(), 1);

        // Drop table: retired in snapshot, recreating gets fresh ids.
        cat.drop_table("users").unwrap();
        let r4 = store.commit_catalog(&cat, "drop users", 4).unwrap();
        assert!(store.revision(r4).unwrap().table("users").is_none());
        assert!(store.revision(r4).unwrap().tables.iter().any(|t| t.retired));
    }

    #[test]
    fn branch_diff_and_merge_compatible_and_conflicting() {
        let mut cat = users_catalog();
        let mut store = SchemaStore::new();
        let r1 = store.commit_catalog(&cat, "create", 1).unwrap();
        store.create_branch("exp", None).unwrap();

        // Branch: add email. Main: rename name -> full_name. Disjoint.
        let mut branch_cat = cat.clone();
        branch_cat
            .add_column("users", col("email", SqlType::Email))
            .unwrap();
        let rb = store
            .commit_catalog_to_branch("exp", &branch_cat, "add email", 2)
            .unwrap();
        assert_eq!(store.revision(rb).unwrap().status, RevisionStatus::Draft);
        cat.rename_column("users", "name", "full_name").unwrap();
        let r2 = store.commit_catalog(&cat, "rename", 3).unwrap();

        let d = store.diff(r1, rb).unwrap();
        assert_eq!(d.added_fields.len(), 1);
        let report = store.check_merge("exp", MAIN_BRANCH).unwrap();
        assert!(report.compatible, "conflicts: {:?}", report.conflicts);
        let merged = store.merge_branch("exp", MAIN_BRANCH, 4).unwrap();
        let rev = store.revision(merged).unwrap();
        assert_eq!(rev.parent, Some(r2));
        assert_eq!(rev.second_parent, Some(rb));
        let users = rev.table("users").unwrap();
        assert!(users.fields.iter().any(|f| f.name == "email" && !f.dropped));
        assert!(users.fields.iter().any(|f| f.name == "full_name"));
        // Merged catalog rebuild keeps identity + counters.
        let rebuilt = catalog_from_revision(rev, &cat);
        assert!(rebuilt.table("users").unwrap().column("email").is_some());
        assert!(rebuilt.next_field_id > cat.next_field_id);

        // Conflicting branch: rename same field differently on both sides.
        store.create_branch("exp2", Some(merged)).unwrap();
        let mut bcat = rebuilt.clone();
        bcat.rename_column("users", "full_name", "display_name")
            .unwrap();
        store
            .commit_catalog_to_branch("exp2", &bcat, "rename on branch", 5)
            .unwrap();
        let mut mcat = rebuilt.clone();
        mcat.rename_column("users", "full_name", "legal_name")
            .unwrap();
        store.commit_catalog(&mcat, "rename on main", 6).unwrap();
        let report = store.check_merge("exp2", MAIN_BRANCH).unwrap();
        assert!(!report.compatible);
        let err = store.merge_branch("exp2", MAIN_BRANCH, 7).unwrap_err();
        assert_eq!(err.code, ErrorCode::IncompatibleBranch);
    }

    #[test]
    fn fast_forward_merge_and_persistence_roundtrip() {
        let mut cat = users_catalog();
        let mut store = SchemaStore::new();
        store.commit_catalog(&cat, "create", 1).unwrap();
        store.create_branch("feat", None).unwrap();
        cat.add_column("users", col("age", SqlType::Int32)).unwrap();
        let rb = store
            .commit_catalog_to_branch("feat", &cat, "add age", 2)
            .unwrap();
        let head = store.merge_branch("feat", MAIN_BRANCH, 3).unwrap();
        assert_eq!(head, rb, "fast-forward");
        assert_eq!(store.revision(rb).unwrap().status, RevisionStatus::Active);

        let text = store.serialize();
        let back = SchemaStore::deserialize(&text).unwrap();
        assert_eq!(back.revisions().len(), store.revisions().len());
        assert_eq!(back.active_id(), store.active_id());
        assert_eq!(back.branches(), store.branches());
        for (a, b) in store.revisions().iter().zip(back.revisions()) {
            assert_eq!(a.fingerprint, b.fingerprint);
            assert_eq!(a.tables, b.tables);
        }
    }
}
