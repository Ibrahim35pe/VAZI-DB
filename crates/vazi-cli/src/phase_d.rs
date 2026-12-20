//! Phase D CLI: compat check, semantic diff --explain, workload replay,
//! database branches, data-quality contracts, TTL, full-text/geo search,
//! materialized views, translated change feed, plain-language explain.

use std::path::Path;
use vazi_core::RevisionId;
use vazi_sql::{
    branch_info, discard_branch, promote_branch, ContractKind, DataContract, Lang, TtlPolicy,
    VaziDb,
};

pub const HELP: &str = "vazi compat check <data-dir> <revision|migration:<id>> [--lang en|ar]\n  \
    vazi schema diff <data-dir> <from> <to> --explain [--lang en|ar]\n  \
    vazi replay <data-dir> <target-revision> <workload-file> [--lang en|ar]\n  \
    vazi branch create <data-dir> <branch-dir> | info <branch-dir> | discard <branch-dir> | promote <branch-dir> <target-dir>\n  \
    vazi contract add <data-dir> <name> <table> <field|-> <nonnull|unique|range|fresh|minrows> [args] | list <data-dir> | eval <data-dir> [--lang en|ar] | remove <data-dir> <name>\n  \
    vazi ttl register <data-dir> <table> <expiry-column> | sweep <data-dir> | list <data-dir>\n  \
    vazi fts <data-dir> <table> <column> <query...>\n  \
    vazi geo near <data-dir> <table> <column> <lat> <lon> <radius-km>\n  \
    vazi mv create <data-dir> <name> \"<select>\" | refresh <data-dir> <name> | query <data-dir> <name> | list <data-dir> | drop <data-dir> <name>\n  \
    vazi changes <data-dir> --as-revision N [--since SEQ] [--table T] [--limit N]\n  \
    vazi explain <data-dir> [--lang en|ar] \"<sql>\"";

type CmdResult = Result<(), String>;

fn lang_of(args: &[String]) -> Result<Lang, String> {
    let mut lang = Lang::En;
    let mut i = 0;
    while i < args.len() {
        if args[i] == "--lang" {
            let value = args.get(i + 1).ok_or("--lang needs en or ar")?;
            lang = Lang::parse(value).map_err(|e| e.message)?;
            i += 1;
        }
        i += 1;
    }
    Ok(lang)
}

fn positional(args: &[String]) -> Vec<&String> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < args.len() {
        if args[i] == "--lang" {
            i += 2;
            continue;
        }
        if !args[i].starts_with("--") {
            out.push(&args[i]);
        }
        i += 1;
    }
    out
}

fn open(dir: &str) -> Result<std::sync::Arc<VaziDb>, String> {
    VaziDb::open(Path::new(dir)).map_err(|e| e.message)
}

fn parse_rev(s: &str) -> Result<RevisionId, String> {
    s.parse::<u64>()
        .map(RevisionId)
        .map_err(|_| format!("invalid revision id: {s}"))
}

pub fn dispatch(args: &[String]) -> Option<CmdResult> {
    match args.first().map(|s| s.as_str()) {
        Some("compat") => Some(compat(args)),
        Some("replay") => Some(replay(args)),
        Some("branch") => Some(branch(args)),
        Some("contract") => Some(contract(args)),
        Some("ttl") => Some(ttl(args)),
        Some("fts") => Some(fts(args)),
        Some("geo") => Some(geo(args)),
        Some("mv") => Some(mv(args)),
        Some("changes") => Some(changes(args)),
        Some("explain") => Some(explain(args)),
        Some("schema")
            if args.get(1).map(|s| s.as_str()) == Some("diff")
                && args.iter().any(|a| a == "--explain") =>
        {
            Some(schema_diff_explain(args))
        }
        _ => None,
    }
}

fn compat(args: &[String]) -> CmdResult {
    // compat check <dir> <revision|migration:<id>> [--lang ..]
    if args.get(1).map(|s| s.as_str()) != Some("check") {
        return Err(
            "usage: vazi compat check <data-dir> <revision|migration:<id>> [--lang en|ar]".into(),
        );
    }
    let pos = positional(&args[2..]);
    if pos.len() != 2 {
        return Err(
            "usage: vazi compat check <data-dir> <revision|migration:<id>> [--lang en|ar]".into(),
        );
    }
    let db = open(pos[0])?;
    let report = if let Some(id) = pos[1].strip_prefix("migration:") {
        db.compat_check_migration(id)
    } else {
        db.compat_check(parse_rev(pos[1])?)
    }
    .map_err(|e| e.message)?;
    println!("{}", report.render(lang_of(args)?));
    if report.verdict == vazi_sql::CompatVerdict::Breaking {
        return Err("compatibility verdict: breaking".into());
    }
    Ok(())
}

fn schema_diff_explain(args: &[String]) -> CmdResult {
    let pos = positional(&args[2..]);
    if pos.len() != 3 {
        return Err(
            "usage: vazi schema diff <data-dir> <from> <to> --explain [--lang en|ar]".into(),
        );
    }
    let db = open(pos[0])?;
    let lines = db
        .explain_schema_diff(parse_rev(pos[1])?, parse_rev(pos[2])?, lang_of(args)?)
        .map_err(|e| e.message)?;
    for line in lines {
        println!("{line}");
    }
    Ok(())
}

fn replay(args: &[String]) -> CmdResult {
    let pos = positional(&args[1..]);
    if pos.len() != 3 {
        return Err(
            "usage: vazi replay <data-dir> <target-revision> <workload-file> [--lang en|ar]".into(),
        );
    }
    let db = open(pos[0])?;
    let text = std::fs::read_to_string(pos[2]).map_err(|e| e.to_string())?;
    // Workload file: one query per line, or ;-separated statements.
    let queries: Vec<String> = text
        .split(';')
        .map(|q| q.trim().to_string())
        .filter(|q| !q.is_empty())
        .collect();
    let report = db
        .replay_workload(&queries, parse_rev(pos[1])?)
        .map_err(|e| e.message)?;
    println!("{}", report.render(lang_of(args)?));
    if report.broken() > 0 {
        return Err(format!(
            "{} workload quer(ies) break on the target revision",
            report.broken()
        ));
    }
    Ok(())
}

fn branch(args: &[String]) -> CmdResult {
    match args.get(1).map(|s| s.as_str()) {
        Some("create") if args.len() == 4 => {
            let db = open(&args[2])?;
            let info = db
                .fork_branch(Path::new(&args[3]))
                .map_err(|e| e.message)?;
            println!(
                "branch created at {} (source {}, created_at_micros {})",
                info.path.display(),
                info.source,
                info.created_at_micros
            );
            Ok(())
        }
        Some("info") if args.len() == 3 => {
            let info = branch_info(Path::new(&args[2])).map_err(|e| e.message)?;
            println!(
                "branch {} source={} created_at_micros={}",
                info.path.display(),
                info.source,
                info.created_at_micros
            );
            Ok(())
        }
        Some("discard") if args.len() == 3 => {
            discard_branch(Path::new(&args[2])).map_err(|e| e.message)?;
            println!("branch {} discarded", args[2]);
            Ok(())
        }
        Some("promote") if args.len() == 4 => {
            let backup = promote_branch(Path::new(&args[2]), Path::new(&args[3]))
                .map_err(|e| e.message)?;
            match backup {
                Some(path) => println!(
                    "promoted {} over {}; previous target kept at {}",
                    args[2],
                    args[3],
                    path.display()
                ),
                None => println!("promoted {} to {}", args[2], args[3]),
            }
            Ok(())
        }
        _ => Err("usage: vazi branch create <data-dir> <branch-dir> | info <branch-dir> | discard <branch-dir> | promote <branch-dir> <target-dir>".into()),
    }
}

fn contract(args: &[String]) -> CmdResult {
    match args.get(1).map(|s| s.as_str()) {
        Some("add") if args.len() >= 7 => {
            let db = open(&args[2])?;
            let kind = match args[6].as_str() {
                "nonnull" => ContractKind::NonNullRatio {
                    min_ratio: parse_f64(args.get(7), "min ratio")?,
                },
                "unique" => ContractKind::UniqueRatio {
                    min_ratio: parse_f64(args.get(7), "min ratio")?,
                },
                "range" => ContractKind::Range {
                    min: args.get(7).and_then(|s| s.parse().ok()),
                    max: args.get(8).and_then(|s| s.parse().ok()),
                },
                "fresh" => ContractKind::Freshness {
                    max_age_micros: args
                        .get(7)
                        .and_then(|s| s.parse().ok())
                        .ok_or("fresh needs <max-age-seconds>")?,
                },
                "minrows" => ContractKind::MinRows {
                    min: args
                        .get(7)
                        .and_then(|s| s.parse().ok())
                        .ok_or("minrows needs <count>")?,
                },
                other => return Err(format!("unknown contract kind {other}")),
            };
            // CLI freshness is given in seconds for humans.
            let kind = match kind {
                ContractKind::Freshness { max_age_micros } => ContractKind::Freshness {
                    max_age_micros: max_age_micros * 1_000_000,
                },
                other => other,
            };
            db.add_contract(DataContract {
                name: args[3].clone(),
                table: args[4].clone(),
                field: if args[5] == "-" {
                    None
                } else {
                    Some(args[5].clone())
                },
                kind,
                report_only: true,
            })
            .map_err(|e| e.message)?;
            println!("contract {} added (report-only)", args[3]);
            Ok(())
        }
        Some("list") if args.len() == 3 => {
            let db = open(&args[2])?;
            for c in db.contracts() {
                println!(
                    "{} {}.{} {:?}",
                    c.name,
                    c.table,
                    c.field.as_deref().unwrap_or("-"),
                    c.kind
                );
            }
            Ok(())
        }
        Some("eval") if args.len() >= 3 => {
            let db = open(&args[2])?;
            let lang = lang_of(args)?;
            let mut failed = 0;
            for result in db.evaluate_contracts().map_err(|e| e.message)? {
                if !result.passed {
                    failed += 1;
                }
                println!(
                    "[{}] {}: {}",
                    if result.passed { "pass" } else { "FAIL" },
                    result.contract.name,
                    match lang {
                        Lang::En => &result.detail_en,
                        Lang::Ar => &result.detail_ar,
                    }
                );
            }
            if failed > 0 {
                return Err(format!("{failed} contract(s) violated"));
            }
            Ok(())
        }
        Some("remove") if args.len() == 4 => {
            let db = open(&args[2])?;
            let removed = db.remove_contract(&args[3]).map_err(|e| e.message)?;
            println!("contract {} {}", args[3], if removed { "removed" } else { "not found" });
            Ok(())
        }
        _ => Err("usage: vazi contract add <data-dir> <name> <table> <field|-> <nonnull|unique|range|fresh|minrows> [args] | list <data-dir> | eval <data-dir> [--lang en|ar] | remove <data-dir> <name>".into()),
    }
}

fn parse_f64(value: Option<&String>, what: &str) -> Result<f64, String> {
    value
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| format!("expected {what}"))
}

fn ttl(args: &[String]) -> CmdResult {
    match args.get(1).map(|s| s.as_str()) {
        Some("register") if args.len() == 5 => {
            let db = open(&args[2])?;
            db.register_ttl(TtlPolicy {
                table: args[3].clone(),
                expiry_column: args[4].clone(),
            })
            .map_err(|e| e.message)?;
            println!("TTL policy registered: {}.{}", args[3], args[4]);
            Ok(())
        }
        Some("sweep") if args.len() == 3 => {
            let db = open(&args[2])?;
            let deleted = db.sweep_expired_rows().map_err(|e| e.message)?;
            println!("TTL sweep deleted {deleted} expired row(s)");
            Ok(())
        }
        Some("list") if args.len() == 3 => {
            let db = open(&args[2])?;
            for policy in db.ttl_policies() {
                println!("{}.{}", policy.table, policy.expiry_column);
            }
            Ok(())
        }
        _ => Err("usage: vazi ttl register <data-dir> <table> <expiry-column> | sweep <data-dir> | list <data-dir>".into()),
    }
}

fn fts(args: &[String]) -> CmdResult {
    if args.len() < 5 {
        return Err("usage: vazi fts <data-dir> <table> <column> <query...>".into());
    }
    let db = open(&args[1])?;
    let query = args[4..].join(" ");
    let hits = db
        .full_text_search(&args[2], &args[3], &query, 20)
        .map_err(|e| e.message)?;
    for hit in &hits {
        println!(
            "{:.3} pk={} {}",
            hit.score,
            hit.pk
                .as_ref()
                .map(vazi_sql::format_value)
                .unwrap_or_else(|| "-".into()),
            hit.snippet
        );
    }
    println!("({} hit(s))", hits.len());
    Ok(())
}

fn geo(args: &[String]) -> CmdResult {
    if args.get(1).map(|s| s.as_str()) != Some("near") || args.len() != 8 {
        return Err(
            "usage: vazi geo near <data-dir> <table> <column> <lat> <lon> <radius-km>".into(),
        );
    }
    let db = open(&args[2])?;
    let hits = db
        .geo_near(
            &args[3],
            &args[4],
            parse_f64(args.get(5), "lat")?,
            parse_f64(args.get(6), "lon")?,
            parse_f64(args.get(7), "radius-km")?,
            20,
        )
        .map_err(|e| e.message)?;
    for hit in &hits {
        println!(
            "{:.2} km pk={} ({}, {})",
            hit.distance_km,
            hit.pk
                .as_ref()
                .map(vazi_sql::format_value)
                .unwrap_or_else(|| "-".into()),
            hit.lat,
            hit.lon
        );
    }
    println!("({} hit(s))", hits.len());
    Ok(())
}

fn mv(args: &[String]) -> CmdResult {
    match args.get(1).map(|s| s.as_str()) {
        Some("create") if args.len() == 5 => {
            let db = open(&args[2])?;
            db.create_materialized_view(&args[3], &args[4])
                .map_err(|e| e.message)?;
            println!("materialized view {} created (refresh to populate)", args[3]);
            Ok(())
        }
        Some("refresh") if args.len() == 4 => {
            let db = open(&args[2])?;
            let view = db
                .refresh_materialized_view(&args[3])
                .map_err(|e| e.message)?;
            println!(
                "materialized view {} refreshed: {} row(s), revision {}",
                view.name,
                view.row_count(),
                view.refreshed_revision
                    .map(|r| r.0.to_string())
                    .unwrap_or_else(|| "-".into())
            );
            Ok(())
        }
        Some("query") if args.len() == 4 => {
            let db = open(&args[2])?;
            let result = db.query_materialized_view(&args[3]).map_err(|e| e.message)?;
            println!("{}", result.columns.join(" | "));
            for row in &result.rows {
                println!(
                    "{}",
                    row.iter()
                        .map(vazi_sql::format_value)
                        .collect::<Vec<_>>()
                        .join(" | ")
                );
            }
            println!("({} row(s)) {}", result.rows.len(), result.message);
            Ok(())
        }
        Some("list") if args.len() == 3 => {
            let db = open(&args[2])?;
            let active = db.active_schema_revision().map(|r| r.id);
            for view in db.materialized_views() {
                println!(
                    "{} rows={} refreshed_revision={} stale={} sql={}",
                    view.name,
                    view.row_count(),
                    view.refreshed_revision
                        .map(|r| r.0.to_string())
                        .unwrap_or_else(|| "-".into()),
                    view.is_stale(active),
                    view.sql
                );
            }
            Ok(())
        }
        Some("drop") if args.len() == 4 => {
            let db = open(&args[2])?;
            let removed = db.drop_materialized_view(&args[3]).map_err(|e| e.message)?;
            println!(
                "materialized view {} {}",
                args[3],
                if removed { "dropped" } else { "not found" }
            );
            Ok(())
        }
        _ => Err("usage: vazi mv create <data-dir> <name> \"<select>\" | refresh <data-dir> <name> | query <data-dir> <name> | list <data-dir> | drop <data-dir> <name>".into()),
    }
}

fn changes(args: &[String]) -> CmdResult {
    // changes <dir> --as-revision N [--since SEQ] [--table T] [--limit N]
    let dir = args.get(1).ok_or(
        "usage: vazi changes <data-dir> --as-revision N [--since SEQ] [--table T] [--limit N]",
    )?;
    let mut revision = None;
    let mut since = 0u64;
    let mut table: Option<String> = None;
    let mut limit = 100usize;
    let mut i = 2;
    while i < args.len() {
        let value = args.get(i + 1).cloned().unwrap_or_default();
        match args[i].as_str() {
            "--as-revision" => revision = Some(parse_rev(&value)?),
            "--since" => since = value.parse().map_err(|_| "invalid --since")?,
            "--table" => table = Some(value),
            "--limit" => limit = value.parse().map_err(|_| "invalid --limit")?,
            other => return Err(format!("unknown flag {other}")),
        }
        i += 2;
    }
    let revision = revision.ok_or("--as-revision is required")?;
    let db = open(dir)?;
    let translated = db
        .changes_since_as(since, table.as_deref(), limit, revision)
        .map_err(|e| e.message)?;
    for event in &translated.events {
        println!(
            "seq={} {} {} pk={} row=[{}]",
            event.seq,
            event.op.as_str(),
            event.table,
            event
                .pk
                .as_ref()
                .map(|(k, v)| format!("{k}={}", vazi_sql::format_value(v)))
                .unwrap_or_else(|| "-".into()),
            event
                .row
                .iter()
                .map(|(k, v)| format!("{k}={}", vazi_sql::format_value(v)))
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
    for note in &translated.notes {
        eprintln!("note: {note}");
    }
    println!(
        "({} event(s) as revision {}, {} omitted)",
        translated.events.len(),
        revision.0,
        translated.omitted
    );
    Ok(())
}

fn explain(args: &[String]) -> CmdResult {
    let pos = positional(&args[1..]);
    if pos.len() != 2 {
        return Err("usage: vazi explain <data-dir> [--lang en|ar] \"<sql>\"".into());
    }
    let db = open(pos[0])?;
    for line in db
        .explain_plain(pos[1], lang_of(args)?)
        .map_err(|e| e.message)?
    {
        println!("{line}");
    }
    Ok(())
}
