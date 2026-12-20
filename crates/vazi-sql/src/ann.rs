//! Approximate nearest-neighbour (ANN) vector search: an IVF
//! (inverted-file) index over the existing VECTOR columns.
//!
//! How it fits the existing design:
//! - `vector_search(...)` remains EXACT and is never silently
//!   approximated. ANN is opt-in only: `vector_search_ann('t','c',q,k
//!   [, metric [, nprobe]])` or `vector_search('t','c',q,k,metric,
//!   nprobe)` (the 6th argument turns on IVF probing).
//! - Centroids come from the persisted vector index definition when
//!   one exists (`CREATE INDEX .. USING ivfflat|hnsw|vector WITH
//!   (lists = N, metric = ..)` — deterministic k-means centroids are
//!   already persisted in the catalog); otherwise they are trained
//!   here (deterministic seed) and persisted with the assignments.
//! - Inverted-list assignments (list -> row ids) persist as an
//!   engine blob (`vazi-ann-<table>-<field>`), the same chunked-blob
//!   persistence the catalog/meta use. The blob is stamped with the
//!   engine commit sequence and row count at build time.
//! - DML maintenance is rebuild-on-stale: any committed write bumps
//!   the commit sequence, so the next ANN search rebuilds assignments
//!   from a fresh scan before probing (insert/update/delete are
//!   therefore always reflected; the cost is a rebuild after writes,
//!   documented rather than hidden). Uncommitted own writes are
//!   unioned into the candidate set directly and never persisted.
//! - Candidates from the `nprobe` nearest lists are re-ranked with
//!   exact distances, RLS predicates apply exactly as in exact
//!   search, and the result label reports lists/nprobe/candidates
//!   examined so EXPLAIN never disguises approximation as exactness.
//!
//! Recall is data-dependent: clustered embeddings recall well at
//! small nprobe, uniform random vectors do not. `nprobe = lists`
//! degenerates to exact search. The benchmark test in
//! `tests/wave2_ann_adaptive_tiered.rs` measures recall@10 and
//! latency against exact search on a synthetic clustered dataset.

use crate::advanced::{apply_column_aliases, ctx_value, int_arg, rls_scan_predicate, text_arg};
use crate::parser::TableRef;
use crate::query::{eval, row_ctx, truthy, Materialized};
use crate::VaziDb;
use std::collections::{HashMap, HashSet};
use vazi_catalog::Catalog;
use vazi_core::{ErrorCode, Result, TxnId, VaziError};
use vazi_storage::codec::XorShift64;
use vazi_types::{Record, Value, Vector};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnnMetric {
    Cosine,
    L2,
    InnerProduct,
}

impl AnnMetric {
    pub fn parse(name: &str) -> Result<Self> {
        match name.to_ascii_lowercase().as_str() {
            "cosine" => Ok(Self::Cosine),
            "l2" | "euclidean" => Ok(Self::L2),
            "inner_product" | "ip" | "dot" => Ok(Self::InnerProduct),
            other => Err(VaziError::invalid(format!(
                "unknown vector metric {other} (cosine, l2, inner_product)"
            ))),
        }
    }
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Cosine => "cosine",
            Self::L2 => "l2",
            Self::InnerProduct => "inner_product",
        }
    }
}

fn dot(a: &[f32], b: &[f32]) -> f64 {
    let mut sum = 0f64;
    for i in 0..a.len().min(b.len()) {
        sum += a[i] as f64 * b[i] as f64;
    }
    sum
}

fn norm(a: &[f32]) -> f64 {
    dot(a, a).sqrt()
}

/// Distance where smaller is nearer, matching `vector_search`
/// semantics: cosine distance, L2 distance, negative dot product.
/// Zero vectors under cosine return +inf here (the SQL layer scores
/// candidates through `Vector` methods and errors exactly like the
/// exact path; this core function is for centroid ranking/bench).
pub fn ann_distance(metric: AnnMetric, a: &[f32], b: &[f32]) -> f64 {
    match metric {
        AnnMetric::L2 => a
            .iter()
            .zip(b)
            .map(|(x, y)| {
                let d = *x as f64 - *y as f64;
                d * d
            })
            .sum::<f64>()
            .sqrt(),
        AnnMetric::InnerProduct => -dot(a, b),
        AnnMetric::Cosine => {
            let (na, nb) = (norm(a), norm(b));
            if na == 0.0 || nb == 0.0 {
                f64::INFINITY
            } else {
                1.0 - dot(a, b) / (na * nb)
            }
        }
    }
}

fn squared_l2(a: &[f32], b: &[f32]) -> f32 {
    // Manual loop: this is the k-means/assignment hot path.
    let mut sum = 0f32;
    for i in 0..a.len().min(b.len()) {
        let d = a[i] - b[i];
        sum += d * d;
    }
    sum
}

/// Deterministic k-means training (k-means++ seeding from a fixed
/// seed, Lloyd iterations on a bounded stride sample). Same data +
/// same seed always trains the same centroids. For cosine, training
/// vectors and centroids are unit-normalised (spherical k-means).
pub fn train_centroids(
    vectors: &[Vec<f32>],
    lists: usize,
    metric: AnnMetric,
    seed: u64,
) -> Vec<Vec<f32>> {
    if vectors.is_empty() || lists == 0 {
        return Vec::new();
    }
    let dim = vectors[0].len();
    let usable: Vec<&Vec<f32>> = vectors.iter().filter(|v| v.len() == dim).collect();
    if usable.is_empty() {
        return Vec::new();
    }
    let k = lists.min(usable.len());
    // Bounded training sample (stride, deterministic).
    const MAX_TRAIN: usize = 4096;
    let stride = (usable.len() / MAX_TRAIN).max(1);
    let mut sample: Vec<Vec<f32>> = usable
        .iter()
        .step_by(stride)
        .take(MAX_TRAIN)
        .map(|v| (*v).clone())
        .collect();
    if metric == AnnMetric::Cosine {
        for v in &mut sample {
            let n = norm(v);
            if n > 0.0 {
                for x in v.iter_mut() {
                    *x = (*x as f64 / n) as f32;
                }
            }
        }
    }
    let mut rng = XorShift64::new(seed);
    // k-means++ seeding.
    let mut centroids: Vec<Vec<f32>> = Vec::with_capacity(k);
    let first = (rng.next_u64() as usize) % sample.len();
    centroids.push(sample[first].clone());
    let mut nearest: Vec<f32> = sample
        .iter()
        .map(|v| squared_l2(v, &centroids[0]))
        .collect();
    while centroids.len() < k {
        let total: f64 = nearest.iter().map(|d| *d as f64).sum();
        if total <= 0.0 {
            break; // fewer distinct points than lists
        }
        let mut pick = rng.next_f64() * total;
        let mut chosen = sample.len() - 1;
        for (i, d) in nearest.iter().enumerate() {
            pick -= *d as f64;
            if pick <= 0.0 {
                chosen = i;
                break;
            }
        }
        centroids.push(sample[chosen].clone());
        for (i, v) in sample.iter().enumerate() {
            let d = squared_l2(v, &sample[chosen]);
            if d < nearest[i] {
                nearest[i] = d;
            }
        }
    }
    // Lloyd iterations with early stop.
    for _ in 0..12 {
        let mut sums = vec![vec![0f64; dim]; centroids.len()];
        let mut counts = vec![0usize; centroids.len()];
        let mut farthest: (usize, f32) = (0, -1.0);
        for (i, v) in sample.iter().enumerate() {
            let mut best = 0usize;
            let mut best_d = f32::INFINITY;
            for (c, centroid) in centroids.iter().enumerate() {
                let d = squared_l2(v, centroid);
                if d < best_d {
                    best_d = d;
                    best = c;
                }
            }
            if best_d > farthest.1 {
                farthest = (i, best_d);
            }
            counts[best] += 1;
            for (j, x) in v.iter().enumerate() {
                sums[best][j] += *x as f64;
            }
        }
        let mut moved = false;
        for c in 0..centroids.len() {
            if counts[c] == 0 {
                // Re-seed empty cluster at the worst-served point.
                centroids[c] = sample[farthest.0].clone();
                moved = true;
                continue;
            }
            for j in 0..dim {
                let next = (sums[c][j] / counts[c] as f64) as f32;
                if (next - centroids[c][j]).abs() > 1e-6 {
                    moved = true;
                }
                centroids[c][j] = next;
            }
            if metric == AnnMetric::Cosine {
                let n = norm(&centroids[c]);
                if n > 0.0 {
                    for x in centroids[c].iter_mut() {
                        *x = (*x as f64 / n) as f32;
                    }
                }
            }
        }
        if !moved {
            break;
        }
    }
    centroids
}

/// In-memory IVF index over `(key, vector)` entries. The SQL layer
/// uses `(table_id, row_id)` keys; benchmarks use plain row ids.
pub struct IvfIndex<K: Clone> {
    pub metric: AnnMetric,
    pub centroids: Vec<Vec<f32>>,
    pub lists: Vec<Vec<(K, Vec<f32>)>>,
}

impl<K: Clone> IvfIndex<K> {
    pub fn train(entries: &[(K, Vec<f32>)], lists: usize, metric: AnnMetric, seed: u64) -> Self {
        let vectors: Vec<Vec<f32>> = entries.iter().map(|(_, v)| v.clone()).collect();
        let centroids = train_centroids(&vectors, lists, metric, seed);
        Self::from_centroids(centroids, entries, metric)
    }

    pub fn from_centroids(
        centroids: Vec<Vec<f32>>,
        entries: &[(K, Vec<f32>)],
        metric: AnnMetric,
    ) -> Self {
        let mut lists: Vec<Vec<(K, Vec<f32>)>> = vec![Vec::new(); centroids.len()];
        if !centroids.is_empty() {
            for (key, vector) in entries {
                let list = nearest_centroid(&centroids, vector, metric);
                lists[list].push((key.clone(), vector.clone()));
            }
        }
        Self {
            metric,
            centroids,
            lists,
        }
    }

    /// List indices ordered by centroid distance to `query`
    /// (nearest first); probing takes the first `nprobe`.
    pub fn probe_order(&self, query: &[f32]) -> Vec<usize> {
        let mut order: Vec<(f64, usize)> = self
            .centroids
            .iter()
            .enumerate()
            .map(|(i, c)| (ann_distance(self.metric, query, c), i))
            .collect();
        order.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
        order.into_iter().map(|(_, i)| i).collect()
    }

    /// Approximate top-k: exact re-ranking over the candidates in
    /// the `nprobe` nearest lists. Returns `(key, distance)` sorted
    /// by distance, plus how many candidates were examined.
    pub fn search(&self, query: &[f32], k: usize, nprobe: usize) -> (Vec<(K, f64)>, usize) {
        let order = self.probe_order(query);
        let mut scored: Vec<(K, f64)> = Vec::new();
        for list_idx in order.into_iter().take(nprobe.max(1)) {
            for (key, vector) in &self.lists[list_idx] {
                scored.push((key.clone(), ann_distance(self.metric, query, vector)));
            }
        }
        let examined = scored.len();
        scored.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
        scored.truncate(k);
        (scored, examined)
    }

    pub fn assignments(&self) -> Vec<Vec<K>> {
        self.lists
            .iter()
            .map(|list| list.iter().map(|(key, _)| key.clone()).collect())
            .collect()
    }
}

fn nearest_centroid(centroids: &[Vec<f32>], vector: &[f32], metric: AnnMetric) -> usize {
    let mut best = 0usize;
    let mut best_d = f64::INFINITY;
    for (i, centroid) in centroids.iter().enumerate() {
        let d = ann_distance(metric, vector, centroid);
        if d < best_d {
            best_d = d;
            best = i;
        }
    }
    best
}

/// Exact top-k over all entries (the recall oracle).
pub fn exact_search<K: Clone>(
    entries: &[(K, Vec<f32>)],
    query: &[f32],
    k: usize,
    metric: AnnMetric,
) -> Vec<(K, f64)> {
    let mut scored: Vec<(K, f64)> = entries
        .iter()
        .map(|(key, v)| (key.clone(), ann_distance(metric, query, v)))
        .collect();
    scored.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
    scored.truncate(k);
    scored
}

/// recall@k of an ANN result against the exact result (key sets).
pub fn recall_at_k<K: PartialEq>(ann: &[(K, f64)], exact: &[(K, f64)]) -> f64 {
    if exact.is_empty() {
        return 1.0;
    }
    let hits = ann
        .iter()
        .filter(|(key, _)| exact.iter().any(|(e, _)| e == key))
        .count();
    hits as f64 / exact.len() as f64
}

// ---------------------------------------------------------------------------
// Persisted assignments (engine blob)
// ---------------------------------------------------------------------------

const ANN_SEED: u64 = 0x7661_7a69_616e_6e31; // "vaziann1"

fn ann_blob_key(table_id: u64, field_id: vazi_core::FieldId) -> String {
    format!("vazi-ann-{table_id}-{}", field_id.0)
}

struct PersistedAnn {
    index_id: u64,
    metric: AnnMetric,
    built_commit_seq: u64,
    built_rows: u64,
    centroids: Vec<Vec<f32>>,
    /// list -> (source_table_id, row_id)
    assignments: Vec<Vec<(u64, u64)>>,
}

impl PersistedAnn {
    fn serialize(&self) -> String {
        let mut out = String::from("vazi-ann-v1\n");
        out.push_str(&format!(
            "meta {} {} {} {}\n",
            self.index_id,
            self.metric.as_str(),
            self.built_commit_seq,
            self.built_rows
        ));
        for centroid in &self.centroids {
            out.push_str("centroid ");
            out.push_str(
                &centroid
                    .iter()
                    .map(|x| format!("{:08x}", x.to_bits()))
                    .collect::<Vec<_>>()
                    .join("."),
            );
            out.push('\n');
        }
        for (i, list) in self.assignments.iter().enumerate() {
            out.push_str(&format!("list {i} "));
            out.push_str(
                &list
                    .iter()
                    .map(|(t, r)| format!("{t}:{r}"))
                    .collect::<Vec<_>>()
                    .join(","),
            );
            out.push('\n');
        }
        out
    }

    fn deserialize(text: &str) -> Option<Self> {
        let mut lines = text.lines();
        if lines.next()? != "vazi-ann-v1" {
            return None;
        }
        let mut index_id = 0u64;
        let mut metric = AnnMetric::Cosine;
        let mut built_commit_seq = 0u64;
        let mut built_rows = 0u64;
        let mut centroids: Vec<Vec<f32>> = Vec::new();
        let mut assignments: Vec<Vec<(u64, u64)>> = Vec::new();
        for line in lines {
            let mut parts = line.splitn(2, ' ');
            match (parts.next(), parts.next()) {
                (Some("meta"), Some(rest)) => {
                    let fields: Vec<&str> = rest.split_whitespace().collect();
                    if fields.len() != 4 {
                        return None;
                    }
                    index_id = fields[0].parse().ok()?;
                    metric = AnnMetric::parse(fields[1]).ok()?;
                    built_commit_seq = fields[2].parse().ok()?;
                    built_rows = fields[3].parse().ok()?;
                }
                (Some("centroid"), Some(rest)) => {
                    let centroid = rest
                        .split('.')
                        .map(|bits| u32::from_str_radix(bits, 16).map(f32::from_bits).ok())
                        .collect::<Option<Vec<f32>>>()?;
                    centroids.push(centroid);
                }
                (Some("list"), Some(rest)) => {
                    let (idx, ids) = rest.split_once(' ').unwrap_or((rest, ""));
                    let idx: usize = idx.parse().ok()?;
                    let mut list = Vec::new();
                    if !ids.is_empty() {
                        for pair in ids.split(',') {
                            let (t, r) = pair.split_once(':')?;
                            list.push((t.parse().ok()?, r.parse().ok()?));
                        }
                    }
                    if assignments.len() <= idx {
                        assignments.resize_with(idx + 1, Vec::new);
                    }
                    assignments[idx] = list;
                }
                _ => return None,
            }
        }
        if centroids.is_empty() || assignments.len() != centroids.len() {
            return None;
        }
        Some(Self {
            index_id,
            metric,
            built_commit_seq,
            built_rows,
            centroids,
            assignments,
        })
    }
}

/// Observable state of the persisted ANN assignments for a column
/// (None when never built). Used by tests/diagnostics.
#[derive(Debug, Clone, PartialEq)]
pub struct AnnInfo {
    pub lists: usize,
    pub built_rows: u64,
    pub built_commit_seq: u64,
    pub metric: String,
    pub assigned_rows: u64,
}

pub fn ann_info(db: &VaziDb, table: &str, column: &str) -> Option<AnnInfo> {
    let catalog = db.catalog_snapshot();
    let table_def = catalog.table(table)?;
    let column_def = table_def.column(column)?;
    let blob = db
        .engine()
        .load_blob(&ann_blob_key(table_def.id, column_def.field_id))?;
    let persisted = PersistedAnn::deserialize(&blob)?;
    Some(AnnInfo {
        lists: persisted.centroids.len(),
        built_rows: persisted.built_rows,
        built_commit_seq: persisted.built_commit_seq,
        metric: persisted.metric.as_str().to_string(),
        assigned_rows: persisted.assignments.iter().map(|l| l.len() as u64).sum(),
    })
}

/// Source tables for a (possibly partitioned) table: itself, or its
/// partition children.
fn source_tables(catalog: &Catalog, table: &vazi_catalog::TableDef) -> Vec<vazi_catalog::TableDef> {
    if catalog.is_partitioned(table.id) {
        let children: Vec<_> = catalog
            .partitions_of(table.id)
            .into_iter()
            .filter(|p| p.child_table_id != 0)
            .filter_map(|p| catalog.table_by_id(p.child_table_id).cloned())
            .collect();
        if !children.is_empty() {
            return children;
        }
    }
    vec![table.clone()]
}

/// Remap a source (partition child) record onto parent columns.
fn remap_record(
    parent: &vazi_catalog::TableDef,
    source: &vazi_catalog::TableDef,
    record: &Record,
) -> Record {
    if source.id == parent.id {
        return record.clone();
    }
    let mut remapped = Record::new();
    for col in parent.active_columns() {
        if let Some(child_col) = source.column(&col.name) {
            if let Some(v) = record.get(child_col.field_id) {
                remapped.fields.insert(col.field_id, v.clone());
            }
        }
    }
    remapped
}

/// `vector_search_ann('table','col',query,k[,metric[,nprobe]])`
/// entry point from the SRF dispatcher (args not yet evaluated).
pub fn vector_search_ann_srf(
    db: &VaziDb,
    txn: TxnId,
    catalog: &Catalog,
    table_ref: &TableRef,
    params: &[Value],
) -> Result<Materialized> {
    let vals = crate::advanced::srf_arg_values(table_ref, params)?;
    vector_search_ann_vals(db, txn, catalog, table_ref, &vals, params)
}

/// Shared ANN implementation; `vals` are the evaluated arguments.
/// Also reached from `vector_search(..., nprobe)` (6-arg form).
pub fn vector_search_ann_vals(
    db: &VaziDb,
    txn: TxnId,
    catalog: &Catalog,
    table_ref: &TableRef,
    vals: &[Value],
    params: &[Value],
) -> Result<Materialized> {
    if vals.len() < 4 || vals.len() > 6 {
        return Err(VaziError::invalid(
            "vector_search_ann('table', 'vector_col', query, k[, 'cosine'|'l2'|'inner_product'[, nprobe]])",
        ));
    }
    let table_name = text_arg(&vals[0], "vector_search_ann table")?;
    let table = catalog.table(&table_name).ok_or_else(|| {
        VaziError::new(
            ErrorCode::UndefinedTable,
            format!("table {table_name} does not exist"),
        )
    })?;
    let column_name = text_arg(&vals[1], "vector_search_ann vector_col")?;
    let column = table.column(&column_name).ok_or_else(|| {
        VaziError::new(
            ErrorCode::UndefinedColumn,
            format!("column {column_name} does not exist on {}", table.name),
        )
    })?;
    if vals[2] == Value::Null {
        return Err(VaziError::invalid(
            "vector_search_ann query vector must not be NULL",
        ));
    }
    let query = Vector::from_value(&vals[2])?;
    if let vazi_catalog::SqlType::Vector(Some(dim)) = column.ty {
        if query.dim() != dim as usize {
            return Err(VaziError::new(
                ErrorCode::TypeMismatch,
                format!(
                    "query vector dimension {} does not match column {} VECTOR({dim})",
                    query.dim(),
                    column.name
                ),
            ));
        }
    }
    let k = int_arg(&vals[3], "vector_search_ann k")?;
    if !(1..=100_000).contains(&k) {
        return Err(VaziError::invalid(
            "vector_search_ann k must be between 1 and 100000",
        ));
    }
    let metric = if vals.len() >= 5 {
        AnnMetric::parse(&text_arg(&vals[4], "vector_search_ann metric")?)?
    } else {
        AnnMetric::Cosine
    };
    if metric == AnnMetric::Cosine && query.norm() == 0.0 {
        return Err(VaziError::invalid(
            "cosine similarity is undefined for a zero vector",
        ));
    }
    let vindex = catalog.vector_index_for(table.id, column.field_id);
    if let Some(vindex) = vindex {
        if vindex.metric != metric.as_str() {
            return Err(VaziError::invalid(format!(
                "vector index on {}.{} uses metric {}; vector_search_ann requested {}",
                table.name,
                column.name,
                vindex.metric,
                metric.as_str()
            )));
        }
    }
    let sources = source_tables(catalog, table);
    let engine = db.engine();
    // Own uncommitted writes per source table (unioned directly,
    // never persisted into assignments).
    let mut own: HashMap<(u64, u64), Option<Record>> = HashMap::new();
    for source in &sources {
        for (row_id, record) in engine.own_writes(txn, source.id)? {
            own.insert((source.id, row_id), record);
        }
    }
    let commit_seq = engine.commit_seq();
    let snapshot_current = engine.snapshot_seq(txn)? >= commit_seq;
    let index_id = vindex.map(|v| v.index_id).unwrap_or(0);
    let blob_key = ann_blob_key(table.id, column.field_id);

    // Load persisted assignments when fresh; otherwise rebuild.
    let persisted = engine
        .load_blob(&blob_key)
        .and_then(|blob| PersistedAnn::deserialize(&blob))
        .filter(|p| {
            p.index_id == index_id
                && p.metric == metric
                && p.built_commit_seq == commit_seq
                && p.centroids.first().map(|c| c.len()) == Some(query.dim())
        });
    let (centroids, assignments, rebuilt) = match persisted {
        Some(p) => (p.centroids, p.assignments, false),
        None => {
            // Rebuild from a fresh scan (all rows, no RLS filter:
            // assignments are shared; RLS applies at probe time).
            let mut entries: Vec<((u64, u64), Vec<f32>)> = Vec::new();
            let mut total_rows: u64 = 0;
            for source in &sources {
                let child_field = source
                    .column(&column.name)
                    .map(|c| c.field_id)
                    .unwrap_or(column.field_id);
                for (row_id, record) in engine.scan(txn, source.id)? {
                    total_rows += 1;
                    if own.contains_key(&(source.id, row_id)) {
                        continue; // own version scored directly below
                    }
                    if let Some(value) = record.get(child_field) {
                        if *value != Value::Null {
                            let vector = Vector::from_value(value)?;
                            if vector.dim() == query.dim() {
                                entries.push(((source.id, row_id), vector.0));
                            }
                        }
                    }
                }
            }
            let lists_wanted = vindex
                .map(|v| v.lists as usize)
                .unwrap_or_else(|| ((entries.len() as f64).sqrt() as usize).clamp(4, 128));
            let centroids = match vindex {
                Some(v)
                    if !v.centroids.is_empty()
                        && v.centroids.first().map(|c| c.len()) == Some(query.dim()) =>
                {
                    v.centroids.clone()
                }
                _ => {
                    let vectors: Vec<Vec<f32>> = entries.iter().map(|(_, v)| v.clone()).collect();
                    train_centroids(&vectors, lists_wanted, metric, ANN_SEED)
                }
            };
            let index = IvfIndex::from_centroids(centroids.clone(), &entries, metric);
            let assignments = index.assignments();
            // Persist only a clean snapshot build (current snapshot,
            // no own writes mixed in); otherwise this build is
            // in-memory only and the next clean search persists.
            if snapshot_current && own.is_empty() && !centroids.is_empty() {
                let persisted = PersistedAnn {
                    index_id,
                    metric,
                    built_commit_seq: commit_seq,
                    built_rows: total_rows,
                    centroids: centroids.clone(),
                    assignments: assignments.clone(),
                };
                engine.save_blob(&blob_key, &persisted.serialize())?;
            }
            (centroids, assignments, true)
        }
    };

    let lists = centroids.len();
    let nprobe = if vals.len() >= 6 {
        let n = int_arg(&vals[5], "vector_search_ann nprobe")?;
        if n < 1 {
            return Err(VaziError::invalid("vector_search_ann nprobe must be >= 1"));
        }
        (n as usize).min(lists.max(1))
    } else {
        (lists / 4).max(1)
    };

    // Probe: rank centroids, gather candidate row ids.
    let probe_index: IvfIndex<(u64, u64)> = IvfIndex {
        metric,
        centroids: centroids.clone(),
        lists: assignments
            .iter()
            .map(|list| list.iter().map(|key| (*key, Vec::new())).collect())
            .collect(),
    };
    let order = probe_index.probe_order(&query.0);
    let mut candidate_keys: Vec<(u64, u64)> = Vec::new();
    let mut seen: HashSet<(u64, u64)> = HashSet::new();
    for list_idx in order.into_iter().take(nprobe) {
        if let Some(list) = assignments.get(list_idx) {
            for key in list {
                if seen.insert(*key) {
                    candidate_keys.push(*key);
                }
            }
        }
    }
    // Union own writes (inserts/updates scored directly; deletes
    // excluded at fetch time).
    for (key, record) in &own {
        if record.is_some() && seen.insert(*key) {
            candidate_keys.push(*key);
        }
    }

    let predicate = rls_scan_predicate(catalog, table);
    let source_by_id: HashMap<u64, &vazi_catalog::TableDef> =
        sources.iter().map(|s| (s.id, s)).collect();
    let mut scored: Vec<(f64, f64, Vec<Value>)> = Vec::new();
    let mut examined = 0usize;
    for (source_id, row_id) in candidate_keys {
        let Some(source) = source_by_id.get(&source_id) else {
            continue;
        };
        let record = match own.get(&(source_id, row_id)) {
            Some(Some(record)) => Some(record.clone()),
            Some(None) => None,
            None => engine.get(txn, source_id, row_id)?,
        };
        let Some(record) = record else { continue };
        let parent_record = remap_record(table, source, &record);
        let ctx = row_ctx(table, &parent_record);
        if let Some(pred) = &predicate {
            if truthy(&eval(pred, Some(&ctx), None, params)?)? != Some(true) {
                continue;
            }
        }
        let raw = ctx_value(&ctx, &column.name);
        if raw == Value::Null {
            continue;
        }
        let candidate = Vector::from_value(&raw)?;
        if candidate.dim() != query.dim() {
            continue;
        }
        examined += 1;
        let (distance, similarity) = match metric {
            AnnMetric::Cosine => (
                query.cosine_distance(&candidate)?,
                query.cosine_similarity(&candidate)?,
            ),
            AnnMetric::L2 => {
                let d = query.l2_distance(&candidate)?;
                (d, 1.0 / (1.0 + d))
            }
            AnnMetric::InnerProduct => {
                let dot = query.dot(&candidate)?;
                (-dot, dot)
            }
        };
        let mut values: Vec<Value> = table
            .active_columns()
            .iter()
            .map(|c| ctx_value(&ctx, &c.name))
            .collect();
        values.push(Value::Float64(distance));
        values.push(Value::Float64(similarity));
        scored.push((distance, similarity, values));
    }
    scored.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
    scored.truncate(k as usize);
    let mut columns: Vec<String> = table
        .active_columns()
        .iter()
        .map(|c| c.name.clone())
        .collect();
    columns.push("distance".to_string());
    columns.push("similarity".to_string());
    Ok(Materialized {
        columns: apply_column_aliases(table_ref, columns)?,
        rows: scored.into_iter().map(|(_, _, row)| row).collect(),
        label: format!(
            "Vector ANN Search (IVF lists={lists} nprobe={nprobe} candidates={examined}{})",
            if rebuilt { " rebuilt" } else { "" }
        ),
    })
}
