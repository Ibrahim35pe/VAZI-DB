//! Self-evolving expansion CLI (`vazi evolution impact|plan|shadow|
//! activate-rollback|recommend ...`), wired into the existing
//! `vazi evolution` dispatch. See `vazi_evolution::self_evolving`.

use std::path::Path;
use std::sync::Arc;
use vazi_evolution::{
    activate_with_rollback, analyze_impact, dry_run_plan, parse_proposed_change, plan_migration,
    recommend_schema_changes, shadow_migration, GateChange, GateRequest, RecommendationOptions,
    VerificationSpec, WorkloadQuery,
};
use vazi_sql::VaziDb;

pub const HELP: &str = "vazi evolution impact <data-dir> --sql \"<alter-table-ddl>\" [--workload <file>] [--json]\n  \
    vazi evolution plan <data-dir> <from-revision> <to-revision> [--dry-run] [--json]\n  \
    vazi evolution shadow <data-dir> <evidence-id> --sql \"<ddl>\" [--sql \"<ddl>\"]... [--workload <file>] [--json]\n  \
    vazi evolution activate-rollback <data-dir> <evidence-id> --sql \"<ddl>\" [--sql \"<ddl>\"]... [--workload <file>] [--assert \"<select>\"]... [--json]\n  \
    vazi evolution recommend <data-dir> --workload <file> [--min-occurrences N] [--json]";

type CmdResult = Result<(), String>;

fn open(dir: &str) -> Result<Arc<VaziDb>, String> {
    VaziDb::open(Path::new(dir)).map_err(|e| e.message)
}

fn flag_values<'a>(args: &'a [String], flag: &str) -> Vec<&'a String> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < args.len() {
        if args[i] == flag {
            if let Some(v) = args.get(i + 1) {
                out.push(v);
            }
            i += 2;
        } else {
            i += 1;
        }
    }
    out
}

fn flag_value<'a>(args: &'a [String], flag: &str) -> Option<&'a String> {
    flag_values(args, flag).into_iter().next()
}

fn positional(args: &[String]) -> Vec<&String> {
    let flags_with_value = ["--sql", "--workload", "--assert", "--min-occurrences"];
    let mut out = Vec::new();
    let mut i = 0;
    while i < args.len() {
        if flags_with_value.contains(&args[i].as_str()) {
            i += 2;
        } else if args[i].starts_with("--") {
            i += 1;
        } else {
            out.push(&args[i]);
            i += 1;
        }
    }
    out
}

fn workload_lines(args: &[String]) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    if let Some(file) = flag_value(args, "--workload") {
        let text = std::fs::read_to_string(file)
            .map_err(|e| format!("cannot read workload {file}: {e}"))?;
        for line in text.lines() {
            let line = line.trim();
            if !line.is_empty() && !line.starts_with('#') {
                out.push(line.to_string());
            }
        }
    }
    Ok(out)
}

fn gate_request(id: &str, args: &[String]) -> Result<GateRequest, String> {
    let sqls: Vec<String> = flag_values(args, "--sql").into_iter().cloned().collect();
    if sqls.is_empty() {
        return Err("at least one --sql \"<ddl>\" is required".into());
    }
    let mut request = GateRequest::new(id, id, GateChange::Sql(sqls));
    request.workload = workload_lines(args)?
        .into_iter()
        .map(|line| {
            if let Some(rest) = line.strip_prefix('@') {
                if let Some((rev, sql)) = rest.split_once(char::is_whitespace) {
                    if let Ok(revision) = rev.parse::<u64>() {
                        return WorkloadQuery::pinned(sql.trim(), revision, None);
                    }
                }
            }
            WorkloadQuery::active(&line)
        })
        .collect();
    request.actor = "vazi-cli".to_string();
    Ok(request)
}

pub fn run(args: &[String]) -> CmdResult {
    match args.first().map(|s| s.as_str()) {
        Some("impact") => impact(&args[1..]),
        Some("plan") => plan(&args[1..]),
        Some("shadow") => shadow(&args[1..]),
        Some("activate-rollback") => activate_rollback(&args[1..]),
        Some("recommend") => recommend(&args[1..]),
        _ => Err(format!("usage:\n  {HELP}")),
    }
}

fn impact(args: &[String]) -> CmdResult {
    let pos = positional(args);
    let (Some(dir), Some(sql)) = (pos.first(), flag_value(args, "--sql")) else {
        return Err(format!("usage:\n  {HELP}"));
    };
    let db = open(dir)?;
    let change = parse_proposed_change(sql).map_err(|e| e.message)?;
    let report = analyze_impact(&db, &change, &workload_lines(args)?).map_err(|e| e.message)?;
    if args.iter().any(|a| a == "--json") {
        println!("{}", report.to_json());
    } else {
        println!("{}", report.render());
    }
    Ok(())
}

fn plan(args: &[String]) -> CmdResult {
    let pos = positional(args);
    if pos.len() != 3 {
        return Err(format!("usage:\n  {HELP}"));
    }
    let from: u64 = pos[1].parse().map_err(|_| "invalid from-revision")?;
    let to: u64 = pos[2].parse().map_err(|_| "invalid to-revision")?;
    let db = open(pos[0])?;
    let plan = plan_migration(&db, from, to).map_err(|e| e.message)?;
    if args.iter().any(|a| a == "--json") {
        println!("{}", plan.to_json());
    } else {
        println!("{}", plan.render());
    }
    if args.iter().any(|a| a == "--dry-run") {
        let dry = dry_run_plan(&db, &plan).map_err(|e| e.message)?;
        if args.iter().any(|a| a == "--json") {
            println!("{}", dry.to_json());
        } else {
            println!("{}", dry.render());
        }
        if !dry.passed {
            return Err("plan dry-run FAILED on shadow branch".into());
        }
    }
    Ok(())
}

fn shadow(args: &[String]) -> CmdResult {
    let pos = positional(args);
    if pos.len() != 2 {
        return Err(format!("usage:\n  {HELP}"));
    }
    let db = open(pos[0])?;
    let request = gate_request(pos[1], args)?;
    let proposed = match &request.change {
        GateChange::Sql(sqls) if sqls.len() == 1 => parse_proposed_change(&sqls[0]).ok(),
        _ => None,
    };
    let report = shadow_migration(&db, &request, proposed.as_ref()).map_err(|e| e.message)?;
    if args.iter().any(|a| a == "--json") {
        println!("{}", report.to_json());
    } else {
        println!("{}", report.render());
    }
    if report.ready_for_approval {
        Ok(())
    } else {
        Err(format!(
            "shadow migration {} BLOCKED (fail-closed; real database untouched)",
            pos[1]
        ))
    }
}

fn activate_rollback(args: &[String]) -> CmdResult {
    let pos = positional(args);
    if pos.len() != 2 {
        return Err(format!("usage:\n  {HELP}"));
    }
    let db = open(pos[0])?;
    let request = gate_request(pos[1], args)?;
    let spec = VerificationSpec {
        assertions: flag_values(args, "--assert").into_iter().cloned().collect(),
        ..Default::default()
    };
    let report = activate_with_rollback(&db, &request, &spec).map_err(|e| e.message)?;
    if args.iter().any(|a| a == "--json") {
        println!("{}", report.to_json());
    } else {
        println!("{}", report.render());
    }
    if report.activated {
        Ok(())
    } else if report.rolled_back {
        Err(format!(
            "activation {} failed verification and was automatically rolled back (verified)",
            pos[1]
        ))
    } else {
        Err(format!(
            "activation {} failed verification and rollback did NOT fully verify; snapshot kept at {}",
            pos[1], report.snapshot_path
        ))
    }
}

fn recommend(args: &[String]) -> CmdResult {
    let pos = positional(args);
    let Some(dir) = pos.first() else {
        return Err(format!("usage:\n  {HELP}"));
    };
    let workload = workload_lines(args)?;
    if workload.is_empty() {
        return Err("recommend needs --workload <file> with recorded queries".into());
    }
    let mut options = RecommendationOptions::default();
    if let Some(v) = flag_value(args, "--min-occurrences") {
        options.min_occurrences = v.parse().map_err(|_| "invalid --min-occurrences")?;
    }
    let db = open(dir)?;
    let report = recommend_schema_changes(&db, &workload, &options).map_err(|e| e.message)?;
    if args.iter().any(|a| a == "--json") {
        println!("{}", report.to_json());
    } else {
        println!("{}", report.render());
    }
    Ok(())
}
