//! Evolution Fabric CLI (`vazi evolution ...`): Fabric registration /
//! dependency graph / validator / retirement guard / mapper, Verified
//! Evolution Gate, Data Twin, Coordinator status.
//! See docs/EVOLUTION_FABRIC.md.

use std::path::Path;
use std::sync::Arc;
use vazi_evolution::{
    EvolutionCoordinator, GateChange, GateRequest, GateThresholds, RegisteredClient, TwinOptions,
    WorkloadQuery,
};
use vazi_sql::VaziDb;

pub const HELP: &str = "vazi evolution status <data-dir> [--json]\n  \
    vazi evolution fabric register <data-dir> <client-id> <name> <version> <revision> [--query \"<sql>\"]... [--contract table.column]...\n  \
    vazi evolution fabric list|graph <data-dir> [--json] | deregister <data-dir> <client-id>\n  \
    vazi evolution fabric validate <data-dir> <target-revision> [--retiring N]...\n  \
    vazi evolution fabric retire-column <data-dir> <table> <column> | retire-revision <data-dir> <revision>\n  \
    vazi evolution fabric exec <data-dir> <client-id> \"<sql>\"\n  \
    vazi evolution gate evaluate|apply <data-dir> <evidence-id> (--manifest <file> | --sql \"<ddl>\" [--sql \"<ddl>\"]...) [--workload <file>] [--description <text>] [--max-broken N] [--max-changed N] [--max-perf-ratio F]\n  \
    vazi evolution gate approve <data-dir> <evidence-id> <approver>\n  \
    vazi evolution twin <data-dir> <dest-dir> [--seed N] [--epsilon F] [--scale F]\n  \
    vazi evolution impact <data-dir> --sql \"<alter-table-ddl>\" [--workload <file>] [--json]\n  \
    vazi evolution plan <data-dir> <from-revision> <to-revision> [--dry-run] [--json]\n  \
    vazi evolution shadow <data-dir> <evidence-id> --sql \"<ddl>\" [--workload <file>] [--json]\n  \
    vazi evolution activate-rollback <data-dir> <evidence-id> --sql \"<ddl>\" [--assert \"<select>\"]... [--json]\n  \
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
    let flags_with_value = [
        "--query",
        "--contract",
        "--manifest",
        "--sql",
        "--workload",
        "--description",
        "--max-broken",
        "--max-changed",
        "--max-perf-ratio",
        "--retiring",
        "--seed",
        "--epsilon",
        "--scale",
    ];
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

pub fn dispatch(args: &[String]) -> Option<CmdResult> {
    if args.first().map(|s| s.as_str()) != Some("evolution") {
        return None;
    }
    Some(run(&args[1..]))
}

fn run(args: &[String]) -> CmdResult {
    match args.first().map(|s| s.as_str()) {
        Some("status") => status(&args[1..]),
        Some("fabric") => fabric(&args[1..]),
        Some("gate") => gate(&args[1..]),
        Some("twin") => twin(&args[1..]),
        Some("impact" | "plan" | "shadow" | "activate-rollback" | "recommend") => {
            crate::evolution_self::run(args)
        }
        _ => Err(format!("usage:\n  {HELP}")),
    }
}

fn status(args: &[String]) -> CmdResult {
    let pos = positional(args);
    let dir = pos
        .first()
        .ok_or("usage: vazi evolution status <data-dir> [--json]")?;
    let db = open(dir)?;
    let status = EvolutionCoordinator::new(db)
        .status()
        .map_err(|e| e.message)?;
    if args.iter().any(|a| a == "--json") {
        println!("{}", status.to_json());
    } else {
        println!("{}", status.render());
    }
    Ok(())
}

fn fabric(args: &[String]) -> CmdResult {
    let sub = args.first().map(|s| s.as_str()).unwrap_or("");
    let rest = &args[1.min(args.len())..];
    let pos = positional(rest);
    match sub {
        "register" => {
            if pos.len() != 5 {
                return Err("usage: vazi evolution fabric register <data-dir> <client-id> <name> <version> <revision> [--query \"<sql>\"]... [--contract table.column]...".into());
            }
            let revision: u64 = pos[4]
                .parse()
                .map_err(|_| format!("invalid revision: {}", pos[4]))?;
            let mut client = RegisteredClient::new(pos[1], pos[2], pos[3], revision);
            for q in flag_values(rest, "--query") {
                client = client.with_query(q);
            }
            for c in flag_values(rest, "--contract") {
                client = client.with_contract(c);
            }
            let db = open(pos[0])?;
            let fabric = vazi_evolution::SchemaCompatibilityFabric::new(db);
            let client = fabric.register_client(client).map_err(|e| e.message)?;
            println!(
                "registered client {} ({} {}) pinned to revision {}",
                client.id, client.name, client.version, client.revision
            );
            Ok(())
        }
        "list" => {
            let dir = pos
                .first()
                .ok_or("usage: vazi evolution fabric list <data-dir>")?;
            let db = open(dir)?;
            let fabric = vazi_evolution::SchemaCompatibilityFabric::new(db);
            for c in fabric.clients().map_err(|e| e.message)? {
                println!(
                    "{} {} {} revision={} queries={} contracts={}",
                    c.id,
                    c.name,
                    c.version,
                    c.revision,
                    c.queries.len(),
                    c.contracts.len()
                );
            }
            Ok(())
        }
        "deregister" => {
            if pos.len() != 2 {
                return Err(
                    "usage: vazi evolution fabric deregister <data-dir> <client-id>".into(),
                );
            }
            let db = open(pos[0])?;
            let fabric = vazi_evolution::SchemaCompatibilityFabric::new(db);
            if fabric.deregister_client(pos[1]).map_err(|e| e.message)? {
                println!("deregistered {}", pos[1]);
                Ok(())
            } else {
                Err(format!("no registered client {:?}", pos[1]))
            }
        }
        "graph" => {
            let dir = pos
                .first()
                .ok_or("usage: vazi evolution fabric graph <data-dir> [--json]")?;
            let db = open(dir)?;
            let fabric = vazi_evolution::SchemaCompatibilityFabric::new(db);
            let graph = fabric.dependency_graph().map_err(|e| e.message)?;
            if rest.iter().any(|a| a == "--json") {
                println!("{}", graph.to_json());
            } else {
                println!("{}", graph.render());
            }
            Ok(())
        }
        "validate" => {
            if pos.len() != 2 {
                return Err("usage: vazi evolution fabric validate <data-dir> <target-revision> [--retiring N]...".into());
            }
            let target: u64 = pos[1]
                .parse()
                .map_err(|_| format!("invalid revision: {}", pos[1]))?;
            let retiring: Vec<u64> = flag_values(rest, "--retiring")
                .iter()
                .filter_map(|v| v.parse().ok())
                .collect();
            let db = open(pos[0])?;
            let fabric = vazi_evolution::SchemaCompatibilityFabric::new(db);
            let report = fabric
                .validator()
                .validate_activation(target, &retiring)
                .map_err(|e| e.message)?;
            println!("{}", report.render());
            if report.ok {
                Ok(())
            } else {
                Err("compatibility validation FAILED".into())
            }
        }
        "retire-column" => {
            if pos.len() != 3 {
                return Err(
                    "usage: vazi evolution fabric retire-column <data-dir> <table> <column>".into(),
                );
            }
            let db = open(pos[0])?;
            let fabric = vazi_evolution::SchemaCompatibilityFabric::new(db);
            let verdict = fabric
                .retirement_guard()
                .retire_column(pos[1], pos[2])
                .map_err(|e| e.message)?;
            println!("{}", verdict.render());
            println!("retired column {}.{}", pos[1], pos[2]);
            Ok(())
        }
        "retire-revision" => {
            if pos.len() != 2 {
                return Err(
                    "usage: vazi evolution fabric retire-revision <data-dir> <revision>".into(),
                );
            }
            let revision: u64 = pos[1]
                .parse()
                .map_err(|_| format!("invalid revision: {}", pos[1]))?;
            let db = open(pos[0])?;
            let fabric = vazi_evolution::SchemaCompatibilityFabric::new(db);
            let verdict = fabric
                .retirement_guard()
                .retire_revision(revision)
                .map_err(|e| e.message)?;
            println!("{}", verdict.render());
            println!("retired revision {revision}");
            Ok(())
        }
        "exec" => {
            if pos.len() != 3 {
                return Err(
                    "usage: vazi evolution fabric exec <data-dir> <client-id> \"<sql>\"".into(),
                );
            }
            let db = open(pos[0])?;
            let fabric = vazi_evolution::SchemaCompatibilityFabric::new(db);
            let out = fabric
                .mapper()
                .execute(pos[1], pos[2])
                .map_err(|e| e.message)?;
            println!(
                "mode={} revision {} -> {:?} sql={}",
                out.mode, out.from_revision, out.to_revision, out.executed_sql
            );
            if !out.result.columns.is_empty() {
                println!("{}", out.result.columns.join(" | "));
                for row in &out.result.rows {
                    println!(
                        "{}",
                        row.iter()
                            .map(vazi_sql::format_value)
                            .collect::<Vec<_>>()
                            .join(" | ")
                    );
                }
                println!("({} row(s))", out.result.rows.len());
            }
            if !out.result.message.is_empty() {
                println!("{}", out.result.message);
            }
            Ok(())
        }
        _ => Err(format!("usage:\n  {HELP}")),
    }
}

fn gate_request(evidence_id: &str, rest: &[String]) -> Result<GateRequest, String> {
    let change = if let Some(file) = flag_value(rest, "--manifest") {
        let text = std::fs::read_to_string(file)
            .map_err(|e| format!("cannot read manifest {file}: {e}"))?;
        GateChange::MigrationManifest(text)
    } else {
        let stmts: Vec<String> = flag_values(rest, "--sql").into_iter().cloned().collect();
        if stmts.is_empty() {
            return Err("gate change required: --manifest <file> or --sql \"<ddl>\"".into());
        }
        GateChange::Sql(stmts)
    };
    let mut workload = Vec::new();
    if let Some(file) = flag_value(rest, "--workload") {
        let text = std::fs::read_to_string(file)
            .map_err(|e| format!("cannot read workload {file}: {e}"))?;
        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            // Optional pin prefix: @<revision> <sql>
            if let Some(rest_line) = line.strip_prefix('@') {
                if let Some((rev, sql)) = rest_line.split_once(char::is_whitespace) {
                    if let Ok(revision) = rev.parse::<u64>() {
                        workload.push(WorkloadQuery::pinned(sql.trim(), revision, None));
                        continue;
                    }
                }
            }
            workload.push(WorkloadQuery::active(line));
        }
    }
    let mut thresholds = GateThresholds::default();
    if let Some(v) = flag_value(rest, "--max-broken") {
        thresholds.max_broken_queries = v.parse().map_err(|_| "invalid --max-broken")?;
    }
    if let Some(v) = flag_value(rest, "--max-changed") {
        thresholds.max_changed_queries = v.parse().map_err(|_| "invalid --max-changed")?;
    }
    if let Some(v) = flag_value(rest, "--max-perf-ratio") {
        thresholds.max_perf_regression_ratio = v.parse().map_err(|_| "invalid --max-perf-ratio")?;
    }
    Ok(GateRequest {
        id: evidence_id.to_string(),
        description: flag_value(rest, "--description")
            .cloned()
            .unwrap_or_else(|| evidence_id.to_string()),
        change,
        workload,
        thresholds,
        actor: "vazi-cli".to_string(),
    })
}

fn gate(args: &[String]) -> CmdResult {
    let sub = args.first().map(|s| s.as_str()).unwrap_or("");
    let rest = &args[1.min(args.len())..];
    let pos = positional(rest);
    match sub {
        "evaluate" | "apply" => {
            if pos.len() != 2 {
                return Err(format!(
                    "usage: vazi evolution gate {sub} <data-dir> <evidence-id> (--manifest <file> | --sql \"<ddl>\") [flags]"
                ));
            }
            let db = open(pos[0])?;
            let coordinator = EvolutionCoordinator::new(db);
            let request = gate_request(pos[1], rest)?;
            if sub == "evaluate" {
                let evidence = coordinator.submit_gate(&request).map_err(|e| e.message)?;
                println!("{}", evidence.render());
                println!("evidence json: {}", evidence.json_path);
                println!("evidence text: {}", evidence.text_path);
                if evidence.passed {
                    Ok(())
                } else {
                    Err(format!(
                        "gate BLOCKED {} (fail-closed; real database untouched)",
                        evidence.id
                    ))
                }
            } else {
                let outcome = coordinator.activate(&request).map_err(|e| e.message)?;
                println!("{}", outcome.detail_en);
                println!("{}", outcome.detail_ar);
                Ok(())
            }
        }
        "approve" => {
            if pos.len() != 3 {
                return Err(
                    "usage: vazi evolution gate approve <data-dir> <evidence-id> <approver>".into(),
                );
            }
            let db = open(pos[0])?;
            EvolutionCoordinator::new(db)
                .approve(pos[1], pos[2])
                .map_err(|e| e.message)?;
            println!("approved gate evidence {} by {}", pos[1], pos[2]);
            Ok(())
        }
        _ => Err(format!("usage:\n  {HELP}")),
    }
}

fn twin(args: &[String]) -> CmdResult {
    let pos = positional(args);
    if pos.len() != 2 {
        return Err(
            "usage: vazi evolution twin <data-dir> <dest-dir> [--seed N] [--epsilon F] [--scale F]"
                .into(),
        );
    }
    let mut options = TwinOptions {
        actor: "vazi-cli".to_string(),
        ..TwinOptions::default()
    };
    if let Some(v) = flag_value(args, "--seed") {
        options.seed = v.parse().map_err(|_| "invalid --seed")?;
    }
    if let Some(v) = flag_value(args, "--epsilon") {
        options.epsilon_budget = v.parse().map_err(|_| "invalid --epsilon")?;
    }
    if let Some(v) = flag_value(args, "--scale") {
        options.row_scale = v.parse().map_err(|_| "invalid --scale")?;
    }
    let db = open(pos[0])?;
    let report = EvolutionCoordinator::new(db)
        .generate_twin(Path::new(pos[1]), &options)
        .map_err(|e| e.message)?;
    println!("{}", report.render());
    println!("twin report json: {}", report.report_json_path);
    if report.integrity.fk_violations > 0 || report.personal_values_copied > 0 {
        return Err("twin validation FAILED (see report above)".into());
    }
    Ok(())
}
