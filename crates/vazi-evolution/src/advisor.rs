//! Adaptive intelligence layer (no external AI service required).
//!
//! Deterministic workload analysis over recorded SQL text: recommends
//! candidate indexes from equality/range predicates and ordering, shard
//! keys from frequent equality filters, and storage-tier placement from
//! caller-supplied access statistics. Recommendations are advisory: this
//! module never creates indexes, moves shards, or changes tiers by itself.
//! A human/operator (or a future gated automation) must apply them through
//! the normal DDL/migration path so the Verified Evolution Gate can prove
//! the change first.

use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq)]
pub struct IndexRecommendation {
    pub table: String,
    pub columns: Vec<String>,
    pub score: f64,
    pub reason_en: String,
    pub reason_ar: String,
    pub ddl: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ShardKeyRecommendation {
    pub table: String,
    pub column: String,
    pub score: f64,
    pub reason_en: String,
    pub reason_ar: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TierRecommendation {
    pub object: String,
    pub tier: &'static str,
    pub reason_en: String,
    pub reason_ar: String,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct AdvisorReport {
    pub indexes: Vec<IndexRecommendation>,
    pub shard_keys: Vec<ShardKeyRecommendation>,
    pub tiers: Vec<TierRecommendation>,
}

impl AdvisorReport {
    pub fn render(&self) -> String {
        let mut lines = vec!["adaptive advisor (advisory only; nothing was applied)".to_string()];
        for rec in &self.indexes {
            lines.push(format!(
                "index score={:.1} {} -- {} / {}",
                rec.score, rec.ddl, rec.reason_en, rec.reason_ar
            ));
        }
        for rec in &self.shard_keys {
            lines.push(format!(
                "shard-key score={:.1} {}.{} -- {} / {}",
                rec.score, rec.table, rec.column, rec.reason_en, rec.reason_ar
            ));
        }
        for rec in &self.tiers {
            lines.push(format!(
                "tier {} -> {} -- {} / {}",
                rec.object, rec.tier, rec.reason_en, rec.reason_ar
            ));
        }
        if self.indexes.is_empty() && self.shard_keys.is_empty() && self.tiers.is_empty() {
            lines.push("no recommendations from the supplied workload/statistics".to_string());
        }
        lines.join("\n")
    }
}

fn tokens(sql: &str) -> Vec<String> {
    crate::identifier_tokens(sql)
        .into_iter()
        .map(|(_, _, t)| t.to_ascii_lowercase())
        .collect()
}

fn is_keyword(t: &str) -> bool {
    matches!(
        t,
        "select"
            | "from"
            | "where"
            | "join"
            | "left"
            | "right"
            | "inner"
            | "outer"
            | "on"
            | "and"
            | "or"
            | "group"
            | "order"
            | "by"
            | "limit"
            | "offset"
            | "having"
            | "union"
            | "all"
            | "as"
            | "asc"
            | "desc"
            | "in"
            | "is"
            | "not"
            | "null"
            | "between"
            | "like"
            | "exists"
            | "case"
            | "when"
            | "then"
            | "else"
            | "end"
    )
}

/// Analyze recorded workload SQL. `existing_indexes` contains
/// `(table, columns)` pairs already present; exact duplicates and
/// left-prefix-covered candidates are suppressed.
pub fn analyze_workload(
    queries: &[String],
    existing_indexes: &[(String, Vec<String>)],
) -> AdvisorReport {
    // (table, columns) -> weighted score
    let mut index_scores: BTreeMap<(String, Vec<String>), f64> = BTreeMap::new();
    let mut shard_scores: BTreeMap<(String, String), f64> = BTreeMap::new();

    for sql in queries {
        let toks = tokens(sql);
        if toks.is_empty() {
            continue;
        }
        // Tables after FROM/JOIN.
        let mut tables: Vec<String> = Vec::new();
        for w in toks.windows(2) {
            if (w[0] == "from" || w[0] == "join") && !is_keyword(&w[1]) {
                tables.push(w[1].clone());
            }
        }
        if tables.is_empty() {
            continue;
        }
        let primary = tables[0].clone();
        // Equality/range predicate columns: identifier followed in the
        // raw SQL by =, <, >, <=, >=. Token stream loses operators, so
        // scan the lowercased SQL for `col <op>` patterns per token.
        // The match must start at an identifier boundary: without
        // that, `customer_id = 7` also credits a column named `id`
        // (substring), producing a wrong leading index column.
        let lower = sql.to_ascii_lowercase();
        let predicate_op = |tok: &str| -> Option<&'static str> {
            let bytes = lower.as_bytes();
            let mut from = 0;
            while let Some(pos) = lower[from..].find(tok) {
                let start = from + pos;
                let end = start + tok.len();
                let before_ok = start == 0
                    || !(bytes[start - 1].is_ascii_alphanumeric() || bytes[start - 1] == b'_');
                if before_ok {
                    let rest = lower[end..].trim_start();
                    // Two-character operators first.
                    for op in ["<=", ">=", "=", "<", ">"] {
                        if rest.starts_with(op) {
                            // `==`/`<>`/`!=` are not plain predicates here.
                            if op == "=" && rest.starts_with("==") {
                                break;
                            }
                            return Some(op);
                        }
                    }
                }
                from = end;
            }
            None
        };
        let mut eq_cols: Vec<String> = Vec::new();
        let mut range_cols: Vec<String> = Vec::new();
        for tok in &toks {
            if is_keyword(tok) || tables.contains(tok) {
                continue;
            }
            if let Some(op) = predicate_op(tok) {
                if op == "=" {
                    if !eq_cols.contains(tok) {
                        eq_cols.push(tok.clone());
                    }
                } else if !range_cols.contains(tok) {
                    range_cols.push(tok.clone());
                }
            }
        }
        // ORDER BY / GROUP BY columns.
        let mut sort_cols: Vec<String> = Vec::new();
        for w in toks.windows(3) {
            if (w[0] == "order" || w[0] == "group") && w[1] == "by" && !is_keyword(&w[2]) {
                sort_cols.push(w[2].clone());
            }
        }

        if !eq_cols.is_empty() {
            let mut cols = eq_cols.clone();
            for c in range_cols.iter().chain(sort_cols.iter()) {
                if !cols.contains(c) {
                    cols.push(c.clone());
                }
            }
            *index_scores.entry((primary.clone(), cols)).or_default() += 3.0 + eq_cols.len() as f64;
            for c in &eq_cols {
                *shard_scores
                    .entry((primary.clone(), c.clone()))
                    .or_default() += 2.0;
            }
        } else if !range_cols.is_empty() || !sort_cols.is_empty() {
            let mut cols = range_cols.clone();
            for c in &sort_cols {
                if !cols.contains(c) {
                    cols.push(c.clone());
                }
            }
            *index_scores.entry((primary.clone(), cols)).or_default() += 1.5;
        }
        // Join keys: ON a.x = b.y patterns appear as equality columns on
        // joined tables; credit the joined table's first equality column.
        for table in tables.iter().skip(1) {
            if let Some(col) = eq_cols.first() {
                *index_scores
                    .entry((table.clone(), vec![col.clone()]))
                    .or_default() += 2.0;
            }
        }
    }

    let covered = |table: &str, cols: &[String]| {
        existing_indexes.iter().any(|(t, existing)| {
            t.eq_ignore_ascii_case(table)
                && existing.len() >= cols.len()
                && existing
                    .iter()
                    .zip(cols.iter())
                    .all(|(a, b)| a.eq_ignore_ascii_case(b))
        })
    };

    let mut indexes: Vec<IndexRecommendation> = index_scores
        .into_iter()
        .filter(|((table, cols), score)| *score >= 3.0 && !covered(table, cols))
        .map(|((table, columns), score)| {
            let ddl = format!(
                "CREATE INDEX idx_{}_{} ON {} ({})",
                table,
                columns.join("_"),
                table,
                columns.join(", ")
            );
            IndexRecommendation {
                table,
                columns,
                score,
                reason_en: "frequent equality/range predicates in recorded workload".into(),
                reason_ar: "شروط مساواة/مدى متكررة في عبء العمل المسجل".into(),
                ddl,
            }
        })
        .collect();
    indexes.sort_by(|a, b| {
        b.score
            .partial_cmp(&a.score)
            .unwrap_or(std::cmp::Ordering::Equal)
    });

    let mut shard_keys: Vec<ShardKeyRecommendation> = shard_scores
        .into_iter()
        .filter(|(_, score)| *score >= 4.0)
        .map(|((table, column), score)| ShardKeyRecommendation {
            table,
            column,
            score,
            reason_en: "frequent equality filter; candidate shard key if cardinality is high"
                .into(),
            reason_ar: "فلتر مساواة متكرر؛ مرشح لمفتاح تقسيم إذا كانت القيم المميزة كثيرة".into(),
        })
        .collect();
    shard_keys.sort_by(|a, b| {
        b.score
            .partial_cmp(&a.score)
            .unwrap_or(std::cmp::Ordering::Equal)
    });

    AdvisorReport {
        indexes,
        shard_keys,
        tiers: Vec::new(),
    }
}

/// Tier placement from access statistics: `(object, accesses_per_day,
/// age_days, size_bytes)`. Hot = frequent recent access; cold = old and
/// rarely accessed; warm otherwise. Advisory only.
pub fn recommend_tiers(stats: &[(String, f64, f64, u64)]) -> Vec<TierRecommendation> {
    stats
        .iter()
        .map(|(object, per_day, age_days, _size)| {
            let (tier, en, ar) = if *per_day >= 1000.0 && *age_days <= 30.0 {
                ("hot", "frequent recent access", "وصول متكرر وحديث")
            } else if *per_day < 1.0 && *age_days > 180.0 {
                ("cold", "old and rarely accessed", "قديم ونادر الوصول")
            } else {
                ("warm", "moderate access pattern", "نمط وصول متوسط")
            };
            TierRecommendation {
                object: object.clone(),
                tier,
                reason_en: en.into(),
                reason_ar: ar.into(),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recommends_index_and_shard_key_from_workload() {
        let queries = vec![
            "SELECT * FROM orders WHERE customer_id = 7 AND created_at > 100 ORDER BY created_at"
                .to_string(),
            "SELECT * FROM orders WHERE customer_id = 9".to_string(),
            "SELECT * FROM orders WHERE customer_id = 11 AND status = 'paid'".to_string(),
        ];
        let report = analyze_workload(&queries, &[]);
        assert!(report
            .indexes
            .iter()
            .any(|r| r.table == "orders"
                && r.columns.first().map(String::as_str) == Some("customer_id")));
        assert!(report
            .shard_keys
            .iter()
            .any(|r| r.table == "orders" && r.column == "customer_id"));
        assert!(report.render().contains("advisory only"));
    }

    #[test]
    fn predicate_match_respects_identifier_boundaries() {
        // `customer_id =` must not credit the selected column `id`.
        let queries = vec!["SELECT id, total FROM orders WHERE customer_id = 7".to_string(); 3];
        let report = analyze_workload(&queries, &[]);
        assert_eq!(report.indexes.len(), 1, "{}", report.render());
        assert_eq!(report.indexes[0].columns, vec!["customer_id".to_string()]);
        assert!(report.shard_keys.iter().all(|r| r.column != "id"));
    }

    #[test]
    fn suppresses_existing_index_prefix() {
        let queries = vec!["SELECT * FROM t WHERE a = 1".to_string(); 3];
        let existing = vec![("t".to_string(), vec!["a".to_string(), "b".to_string()])];
        let report = analyze_workload(&queries, &existing);
        assert!(report.indexes.is_empty());
    }

    #[test]
    fn tier_recommendations() {
        let tiers = recommend_tiers(&[
            ("recent".into(), 5000.0, 2.0, 10),
            ("archive".into(), 0.1, 400.0, 10),
            ("mid".into(), 10.0, 40.0, 10),
        ]);
        assert_eq!(tiers[0].tier, "hot");
        assert_eq!(tiers[1].tier, "cold");
        assert_eq!(tiers[2].tier, "warm");
    }
}
