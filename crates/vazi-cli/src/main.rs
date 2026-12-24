//! VAZI CLI: SQL shell entry point plus Phase-1 kernel commands.
//! Usage:
//!   vazi-cli --help | --version
//!   vazi-cli put <db-dir> <text>     insert a record {1: text}, print id
//!   vazi-cli get <db-dir> <id>       print record field 1
//!   vazi-cli count <db-dir>          print committed record count
//!   vazi-cli checkpoint <db-dir>     flush + truncate WAL
//!   vazi-cli sql <db-dir> <sql>      run SQL (Phase 3), print result rows
//!   vazi-cli schema list <db-dir>     list schema revisions + branches
//!   vazi-cli schema inspect <db-dir> [revision]
//!   vazi-cli schema diff <db-dir> <from-rev> <to-rev>
//!   vazi-cli schema branch <db-dir> <name> [from-rev]
//!   vazi-cli schema merge <db-dir> <branch>   merge into main if compatible
//!   vazi-cli sql <db-dir> <sql> [--revision N] [--client name] [--allow-retired]
//!   vazi-cli migration create <db-dir> <manifest-file>
//!   vazi-cli migration validate|plan|stage|activate|status|drain|rollback|retire <db-dir> [migration-id] [--no-backfill]
//!   vazi-cli sessions list <db-dir>   (leases are per-process; see docs)

mod evolution;
mod evolution_self;
mod phase10;
mod phase13;
mod phase_d;
mod phase_f;

use std::path::Path;
use std::process::ExitCode;
use vazi_core::{FieldId, RecordId, RevisionId};
use vazi_storage::Database;
use vazi_types::{Record, Value};

fn main() -> ExitCode {
    vazi_core::apply_legacy_env_aliases();
    let args: Vec<String> = std::env::args().collect();
    match run(&args[1..]) {
        Ok(()) => ExitCode::SUCCESS,
        Err(msg) => {
            eprintln!("vazi-cli: {msg}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: &[String]) -> Result<(), String> {
    // Phase 8 commands (variadic flags) dispatch before the fixed-arity match.
    if let Some(result) = evolution::dispatch(args) {
        return result;
    }
    if let Some(result) = phase_f::dispatch(args) {
        return result;
    }
    if let Some(result) = phase_d::dispatch(args) {
        return result;
    }
    if let Some(result) = phase13::dispatch(args) {
        return result;
    }
    if let Some(result) = phase10::dispatch(args) {
        return result;
    }
    match args.first().map(|s| s.as_str()) {
        Some("server") => return server_command(&args[1..]),
        Some("query") => return query_command(&args[1..], false),
        Some("connect") => return query_command(&args[1..], true),
        Some("user") => return user_command(&args[1..]),
        Some("token") => return token_command(&args[1..]),
        _ => {}
    }
    match args {
        [flag] if flag == "--help" || flag == "-h" => {
            println!(
                "vazi-cli (Vazi DB Phases 0-13, v3.0.0)\n\
                 vazi server start|status|restart|stop [--data-dir D] [--host H] [--port P] [--http-port P|off] [--pg-port P|off] [--database NAME] [--config file] [--pidfile P] [--detach] [--allow-anonymous] [--tls-cert F --tls-key F | --tls-self-signed] [--tls-require] [--tls-client-ca F [--tls-require-client-cert]] [--wal-archive-dir D [--wal-archive-interval-secs N]]\n  \
                 vazi query [--host H] [--port P] [--database NAME] [--user U] [--revision N] [--tls-ca cert.pem] \"<sql>\"   (password: VAZI_PASSWORD)\n  \
                 vazi connect [same flags]   (interactive SQL lines, .quit to exit)\n  \
                 vazi user create <data-dir> <username> <admin|readwrite|readonly>   (password: VAZI_USER_PASSWORD)\n  \
                 vazi user list <data-dir>\n  \
                 vazi token create <data-dir> <name> <admin|readwrite|readonly> [--ttl-secs N]   (prints token once)\n  \
                 vazi token list <data-dir>\n  \
                 vazi token revoke <data-dir> <id-or-name>\n  \
                 {}\n  {}\n  {}\n  {}\n  {}\n  usage:\n  vazi-cli sql <db-dir> [<sql>] [--revision N] [--client name] [--allow-retired]   (no <sql>: interactive session, transactions span lines)\n  \
                 vazi-cli put <db-dir> <text>\n  \
                 vazi-cli get <db-dir> <id>\n  \
                 vazi-cli count <db-dir>\n  \
                 vazi-cli checkpoint <db-dir>\n  \
                 vazi-cli vacuum <db-dir>\n  \
                 vazi-cli schema list <db-dir>\n  \
                 vazi-cli schema inspect <db-dir> [revision]\n  \
                 vazi-cli schema diff <db-dir> <from> <to>\n  \
                 vazi-cli schema branch <db-dir> <name> [from-revision]\n  \
                 vazi-cli schema merge <db-dir> <branch>\n  \
                 vazi-cli migration create <db-dir> <manifest-file>\n  \
                 vazi-cli migration validate|plan|stage|activate|status|drain|rollback|retire <db-dir> [migration-id] [--no-backfill]\n  \
                 vazi-cli sessions list <db-dir>\n  \
                 vazi-cli --version",
                phase10::HELP,
                phase13::HELP,
                phase_d::HELP,
                phase_f::HELP,
                evolution::HELP
            );
            Ok(())
        }
        [flag] if flag == "--version" || flag == "-V" => {
            println!("vazi-cli {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        [cmd, dir, text] if cmd == "put" => {
            let mut db = Database::open(Path::new(dir)).map_err(|e| e.to_string())?;
            let id = db
                .insert(Record::new().set(FieldId(1), Value::Text(text.clone())))
                .map_err(|e| e.to_string())?;
            println!("{}", id.0);
            Ok(())
        }
        [cmd, dir, id] if cmd == "get" => {
            let id: u64 = id.parse().map_err(|_| format!("invalid record id: {id}"))?;
            let mut db = Database::open(Path::new(dir)).map_err(|e| e.to_string())?;
            match db.get(RecordId(id)).map_err(|e| e.to_string())? {
                Some(rec) => {
                    println!("{:?}", rec.get(FieldId(1)));
                    Ok(())
                }
                None => Err(format!("record {id} not found")),
            }
        }
        [cmd, dir] if cmd == "count" => {
            let db = Database::open(Path::new(dir)).map_err(|e| e.to_string())?;
            println!("{}", db.record_count());
            Ok(())
        }
        [cmd, dir] if cmd == "checkpoint" => {
            let mut db = Database::open(Path::new(dir)).map_err(|e| e.to_string())?;
            db.checkpoint().map_err(|e| e.to_string())?;
            println!("checkpoint ok (lsn {})", db.checkpoint_lsn());
            Ok(())
        }
        [cmd, dir] if cmd == "vacuum" => {
            let db = vazi_sql::VaziDb::open(Path::new(dir)).map_err(|e| e.to_string())?;
            let report = db.vacuum().map_err(|e| e.to_string())?;
            println!(
                "vacuum ok versions_removed={} rows_removed={} pages {}->{} bytes {}->{} free_pages={}",
                report.versions_removed,
                report.rows_removed,
                report.pages_before,
                report.pages_after,
                report.bytes_before,
                report.bytes_after,
                report.free_pages
            );
            Ok(())
        }
        [cmd, dir, rest @ ..] if cmd == "sql" => {
            let db = vazi_sql::VaziDb::open(Path::new(dir)).map_err(|e| e.to_string())?;
            let mut options = vazi_sql::ConnectOptions::new("vazi-cli", env!("CARGO_PKG_VERSION"));
            let mut sql_arg: Option<&String> = None;
            let mut i = 0;
            while i < rest.len() {
                // The SQL argument may itself start with "--"
                // (a comment header, e.g. a logical export being
                // replayed), so only the known flags are flags.
                if sql_arg.is_none()
                    && !matches!(
                        rest[i].as_str(),
                        "--revision" | "--client" | "--allow-retired"
                    )
                {
                    sql_arg = Some(&rest[i]);
                    i += 1;
                    continue;
                }
                match rest[i].as_str() {
                    "--revision" => {
                        let id = rest.get(i + 1).ok_or("--revision needs a value")?;
                        options.schema_revision = Some(RevisionId(parse_id(id)?));
                        i += 2;
                    }
                    "--client" => {
                        options.client_name =
                            rest.get(i + 1).ok_or("--client needs a value")?.clone();
                        i += 2;
                    }
                    "--allow-retired" => {
                        options.allow_retired = true;
                        i += 1;
                    }
                    other => return Err(format!("unknown sql flag {other}")),
                }
            }
            let mut session = db.connect(options).map_err(|e| e.to_string())?;
            // No SQL argument: interactive embedded session. One
            // session for every line, so BEGIN ... COMMIT works
            // across lines — unlike separate `vazi sql` invocations,
            // which are separate sessions by construction.
            let Some(sql) = sql_arg else {
                eprintln!(
                    "connected to {dir} (embedded); one SQL statement per line, .quit to exit"
                );
                let stdin = std::io::stdin();
                loop {
                    eprint!("vazi> ");
                    let _ = std::io::stderr().flush();
                    let mut line = String::new();
                    if stdin
                        .lock()
                        .read_line(&mut line)
                        .map_err(|e| e.to_string())?
                        == 0
                    {
                        break;
                    }
                    let line = line.trim();
                    if line.is_empty() {
                        continue;
                    }
                    if line == ".quit" || line == ".exit" {
                        break;
                    }
                    match session.execute(line, &[]) {
                        Ok(result) => print_sql_result(&result),
                        Err(e) => eprintln!("{e}"),
                    }
                }
                if session.in_transaction() {
                    let _ = session.execute("ROLLBACK", &[]);
                    eprintln!(
                        "warning: session ended with an open transaction; it was rolled back"
                    );
                }
                return Ok(());
            };
            let result = session.execute(sql, &[]).map_err(|e| e.to_string())?;
            print_sql_result(&result);
            if session.in_transaction() {
                // A one-shot command cannot carry a transaction into
                // the next invocation; say so instead of silently
                // discarding the uncommitted work on exit.
                let _ = session.execute("ROLLBACK", &[]);
                return Err(
                    "transaction left open at end of command and was rolled back; \
                     put BEGIN ... COMMIT in one command, or run `vazi sql <db-dir>` \
                     with no SQL for an interactive session"
                        .into(),
                );
            }
            Ok(())
        }
        [cmd, sub, dir] if cmd == "schema" && sub == "list" => {
            let db = vazi_sql::VaziDb::open(Path::new(dir)).map_err(|e| e.to_string())?;
            for rev in db.schema_revisions() {
                println!(
                    "revision {} [{}] branch={} parent={} fingerprint={} {}",
                    rev.id.0,
                    rev.status.as_str(),
                    rev.branch.as_deref().unwrap_or("-"),
                    rev.parent
                        .map(|p| p.0.to_string())
                        .unwrap_or_else(|| "-".into()),
                    rev.fingerprint_hex(),
                    rev.message
                );
            }
            for (name, head) in db.schema_branches() {
                println!("branch {name} -> revision {}", head.0);
            }
            Ok(())
        }
        [cmd, sub, dir, rest @ ..] if cmd == "schema" && sub == "inspect" => {
            let db = vazi_sql::VaziDb::open(Path::new(dir)).map_err(|e| e.to_string())?;
            let rev = match rest {
                [] => db
                    .active_schema_revision()
                    .ok_or_else(|| "no schema revisions yet".to_string())?,
                [id] => db
                    .schema_revision(RevisionId(parse_id(id)?))
                    .map_err(|e| e.to_string())?,
                _ => return Err("usage: schema inspect <db-dir> [revision]".into()),
            };
            println!(
                "revision {} [{}] branch={} parent={} second_parent={} fingerprint={} created_at_micros={} {}",
                rev.id.0,
                rev.status.as_str(),
                rev.branch.as_deref().unwrap_or("-"),
                rev.parent.map(|p| p.0.to_string()).unwrap_or_else(|| "-".into()),
                rev.second_parent.map(|p| p.0.to_string()).unwrap_or_else(|| "-".into()),
                rev.fingerprint_hex(),
                rev.created_at_micros,
                rev.message
            );
            for t in &rev.tables {
                println!(
                    "table {} ({}){}",
                    t.name,
                    t.table_id,
                    if t.retired { " [retired]" } else { "" }
                );
                for f in &t.fields {
                    println!(
                        "  {} {} ({}, {}){}{}{}",
                        f.name,
                        f.ty.display(),
                        f.field_id,
                        f.canonical_id,
                        if f.dropped { " [retired]" } else { "" },
                        if f.transform_required {
                            " [transform_required]"
                        } else {
                            ""
                        },
                        if f.primary_key { " [pk]" } else { "" }
                    );
                }
            }
            Ok(())
        }
        [cmd, sub, dir, from, to] if cmd == "schema" && sub == "diff" => {
            let db = vazi_sql::VaziDb::open(Path::new(dir)).map_err(|e| e.to_string())?;
            let diff = db
                .schema_diff(RevisionId(parse_id(from)?), RevisionId(parse_id(to)?))
                .map_err(|e| e.to_string())?;
            if diff.is_empty() {
                println!("no schema changes");
            }
            for line in diff.describe() {
                println!("{line}");
            }
            Ok(())
        }
        [cmd, sub, dir, name, rest @ ..] if cmd == "schema" && sub == "branch" => {
            let db = vazi_sql::VaziDb::open(Path::new(dir)).map_err(|e| e.to_string())?;
            let from = match rest {
                [] => None,
                [id] => Some(RevisionId(parse_id(id)?)),
                _ => return Err("usage: schema branch <db-dir> <name> [from-revision]".into()),
            };
            let head = db
                .create_schema_branch(name, from)
                .map_err(|e| e.to_string())?;
            println!("branch {name} created at revision {}", head.0);
            Ok(())
        }
        [cmd, sub, dir, branch] if cmd == "schema" && sub == "merge" => {
            let db = vazi_sql::VaziDb::open(Path::new(dir)).map_err(|e| e.to_string())?;
            let report = db.check_schema_merge(branch).map_err(|e| e.to_string())?;
            if !report.compatible {
                return Err(format!(
                    "branch {branch} is not merge-compatible: {}",
                    report.conflicts.join("; ")
                ));
            }
            let head = db.merge_schema_branch(branch).map_err(|e| e.to_string())?;
            println!("merged {branch} into main; head revision {}", head.0);
            Ok(())
        }
        [cmd, sub, dir, rest @ ..] if cmd == "migration" => {
            let result = migration_command(sub, dir, rest);
            let _ = vazi_core::audit::append(
                Path::new(dir),
                "migration",
                "vazi-cli",
                sub,
                if result.is_ok() { "success" } else { "failure" },
                "",
            );
            result
        }
        [cmd, sub, dir] if cmd == "sessions" && sub == "list" => {
            let db = vazi_sql::VaziDb::open(Path::new(dir)).map_err(|e| e.to_string())?;
            let sessions = db.list_sessions();
            if sessions.is_empty() {
                println!("no active sessions in this process (leases are in-memory and do not survive restart; pinned clients appear while connected)");
            }
            for lease in sessions {
                println!(
                    "lease {} client={} {} database={} revision={} protocol={} expires_at_micros={}",
                    lease.id,
                    lease.client_name,
                    lease.client_version,
                    lease.database,
                    lease
                        .revision
                        .map(|r| r.0.to_string())
                        .unwrap_or_else(|| "-".into()),
                    lease.protocol_version,
                    lease.expires_at_micros
                );
            }
            Ok(())
        }
        _ => Err("unknown command; try --help".to_string()),
    }
}

fn print_sql_result(result: &vazi_sql::QueryResult) {
    if !result.columns.is_empty() {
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
        println!("({} row(s))", result.rows.len());
    }
    if !result.message.is_empty() {
        println!("{}", result.message);
    }
}

fn parse_id(s: &str) -> Result<u64, String> {
    s.parse().map_err(|_| format!("invalid revision id: {s}"))
}

fn migration_command(sub: &str, dir: &str, rest: &[String]) -> Result<(), String> {
    let db = vazi_sql::VaziDb::open(Path::new(dir)).map_err(|e| e.to_string())?;
    let no_backfill = rest.iter().any(|a| a == "--no-backfill");
    let positional: Vec<&String> = rest.iter().filter(|a| !a.starts_with("--")).collect();
    match sub {
        "create" => {
            let file = positional
                .first()
                .ok_or("usage: migration create <db-dir> <manifest-file>")?;
            let text = std::fs::read_to_string(file)
                .map_err(|e| format!("cannot read manifest {file}: {e}"))?;
            let id = db.create_migration(&text).map_err(|e| e.to_string())?;
            println!("migration {id} created [DRAFT]");
            Ok(())
        }
        "validate" => {
            // `validate <dir> <manifest-file>` dry-runs a manifest
            // file without creating the migration (the documented
            // way to check field spellings before create);
            // `validate <dir> [id]` validates a created migration.
            if let Some(arg) = positional.first() {
                let path = Path::new(arg.as_str());
                let looks_like_manifest = path.is_file()
                    || arg.ends_with(".yaml")
                    || arg.ends_with(".yml")
                    || arg.ends_with(".json");
                if looks_like_manifest {
                    let text = std::fs::read_to_string(path).map_err(|e| {
                        format!("cannot read manifest {}: {e}", path.display())
                    })?;
                    let report =
                        db.validate_manifest_text(&text).map_err(|e| e.to_string())?;
                    for line in report.describe() {
                        println!("{line}");
                    }
                    if report.ok {
                        println!("manifest {} is valid (not created)", path.display());
                        return Ok(());
                    }
                    return Err(format!("manifest {} failed validation", path.display()));
                }
            }
            let id = migration_id(&db, &positional)?;
            let report = db.validate_migration(&id).map_err(|e| e.to_string())?;
            for line in report.describe() {
                println!("{line}");
            }
            println!("{}", db.migration(&id).map_err(|e| e.to_string())?.status_line());
            if report.ok {
                Ok(())
            } else {
                Err(format!("migration {id} failed validation"))
            }
        }
        "plan" => {
            let id = migration_id(&db, &positional)?;
            let plan = db.plan_migration(&id).map_err(|e| e.to_string())?;
            for line in plan.describe() {
                println!("{line}");
            }
            Ok(())
        }
        "stage" => {
            let id = migration_id(&db, &positional)?;
            let migration = db
                .stage_migration(&id, if no_backfill { Some(false) } else { None })
                .map_err(|e| e.to_string())?;
            println!("{}", migration.status_line());
            Ok(())
        }
        "backfill" => {
            // Resume/complete a chunked backfill (e.g. after a crash
            // mid-stage); already-processed rows are skipped via the
            // persisted cursor.
            let id = migration_id(&db, &positional)?;
            let progress = db.backfill_migration(&id).map_err(|e| e.to_string())?;
            println!(
                "backfill {}: {}/{} rows",
                id, progress.rows_done, progress.rows_total
            );
            println!("{}", db.migration(&id).map_err(|e| e.to_string())?.status_line());
            Ok(())
        }
        "activate" => {
            let id = migration_id(&db, &positional)?;
            let migration = db.activate_migration(&id).map_err(|e| e.to_string())?;
            println!("{}", migration.status_line());
            println!(
                "both revisions serving: rev {} (old clients) and rev {} (new clients)",
                migration.manifest.from_revision.0,
                migration.to_revision.map(|r| r.0).unwrap_or(0)
            );
            Ok(())
        }
        "status" => {
            if positional.is_empty() {
                let migrations = db.migrations();
                if migrations.is_empty() {
                    println!("no migrations");
                }
                for migration in migrations {
                    println!("{}", migration.status_line());
                }
                for transform in db.transforms() {
                    println!("  transform {}", transform.describe());
                }
                return Ok(());
            }
            let id = migration_id(&db, &positional)?;
            let migration = db.migration(&id).map_err(|e| e.to_string())?;
            println!("{}", migration.status_line());
            if let Some(validation) = &migration.validation {
                for line in validation.describe() {
                    println!("{line}");
                }
            }
            for (state, at, note) in &migration.history {
                println!("  {} at {} {}", state.as_str(), at, note);
            }
            let leases = db.sessions_for_revision(migration.manifest.from_revision);
            println!(
                "active leases on old revision {}: {} (this process)",
                migration.manifest.from_revision.0,
                leases.len()
            );
            Ok(())
        }
        "drain" => {
            let id = migration_id(&db, &positional)?;
            let leases = db.drain_migration(&id).map_err(|e| e.to_string())?;
            println!(
                "migration {id} draining; {} lease(s) still pin the old revision",
                leases.len()
            );
            for lease in leases {
                println!("  lease {} {} {}", lease.id, lease.client_name, lease.client_version);
            }
            Ok(())
        }
        "rollback" => {
            let id = migration_id(&db, &positional)?;
            let migration = db.rollback_migration(&id).map_err(|e| e.to_string())?;
            println!("{}", migration.status_line());
            Ok(())
        }
        "retire" => {
            let id = migration_id(&db, &positional)?;
            let migration = db.retire_migration(&id).map_err(|e| e.to_string())?;
            println!("{}", migration.status_line());
            Ok(())
        }
        other => Err(format!(
            "unknown migration command {other}; expected create|validate|plan|stage|backfill|activate|status|drain|rollback|retire"
        )),
    }
}

fn migration_id(db: &vazi_sql::VaziDb, positional: &[&String]) -> Result<String, String> {
    if let Some(id) = positional.first() {
        return Ok((*id).clone());
    }
    let migrations = db.migrations();
    match migrations.len() {
        1 => Ok(migrations[0].manifest.id.clone()),
        0 => Err("no migrations exist; create one first".into()),
        _ => Err("multiple migrations exist; pass a migration id".into()),
    }
}

// ---------------------------------------------------------------------------
// Phase 8: server lifecycle, network client, user management.
// ---------------------------------------------------------------------------

use std::collections::HashMap;
use std::io::{BufRead, Write as _};
use std::path::PathBuf;

fn parse_flags(
    args: &[String],
    valued: &[&str],
    boolean: &[&str],
) -> Result<(HashMap<String, String>, Vec<String>), String> {
    let mut flags = HashMap::new();
    let mut positional = Vec::new();
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if valued.contains(&arg.as_str()) {
            let value = args
                .get(i + 1)
                .ok_or_else(|| format!("{arg} needs a value"))?;
            flags.insert(arg.clone(), value.clone());
            i += 2;
        } else if boolean.contains(&arg.as_str()) {
            flags.insert(arg.clone(), "true".to_string());
            i += 1;
        } else if arg.starts_with("--") {
            return Err(format!("unknown flag {arg}"));
        } else {
            positional.push(arg.clone());
            i += 1;
        }
    }
    Ok((flags, positional))
}

fn server_config_from_flags(
    flags: &HashMap<String, String>,
) -> Result<vazi_server::ServerConfig, String> {
    let mut config = match flags.get("--config") {
        Some(path) => {
            vazi_server::ServerConfig::from_file(Path::new(path)).map_err(|e| e.to_string())?
        }
        None => vazi_server::ServerConfig::default(),
    };
    config.apply_env();
    if let Some(v) = flags.get("--host") {
        config.host = v.clone();
    }
    if let Some(v) = flags.get("--port") {
        config.port = v.parse().map_err(|_| "invalid --port")?;
    }
    if let Some(v) = flags.get("--http-port") {
        config.set("http_port", v).map_err(|e| e.to_string())?;
    }
    if let Some(v) = flags.get("--pg-port") {
        config.set("pg_port", v).map_err(|e| e.to_string())?;
    }
    if let Some(v) = flags.get("--rate-limit") {
        config.rate_limit_per_minute = v.parse().map_err(|_| "invalid --rate-limit")?;
    }
    if let Some(v) = flags.get("--data-dir") {
        config.data_dir = PathBuf::from(v);
    }
    if let Some(v) = flags.get("--database") {
        config.database = Some(v.clone());
    }
    if flags.contains_key("--allow-anonymous") {
        config.allow_anonymous = true;
    }
    if let Some(v) = flags.get("--tls-cert") {
        config.tls_cert = Some(PathBuf::from(v));
    }
    if let Some(v) = flags.get("--tls-key") {
        config.tls_key = Some(PathBuf::from(v));
    }
    if flags.contains_key("--tls-self-signed") {
        config.tls_self_signed = true;
    }
    if flags.contains_key("--tls-require") {
        config.tls_require = true;
    }
    if let Some(v) = flags.get("--tls-client-ca") {
        config.tls_client_ca = Some(PathBuf::from(v));
    }
    if flags.contains_key("--tls-require-client-cert") {
        config.tls_require_client_cert = true;
    }
    if let Some(v) = flags.get("--wal-archive-dir") {
        config.wal_archive_dir = Some(PathBuf::from(v));
    }
    if let Some(v) = flags.get("--wal-archive-interval-secs") {
        config.wal_archive_interval_secs = v
            .parse()
            .map_err(|_| "invalid --wal-archive-interval-secs")?;
    }
    Ok(config)
}

fn pidfile_path(flags: &HashMap<String, String>, config: &vazi_server::ServerConfig) -> PathBuf {
    flags
        .get("--pidfile")
        .map(PathBuf::from)
        .unwrap_or_else(|| config.data_dir.join("vazi-server.pid"))
}

fn write_pidfile(
    path: &Path,
    host: &str,
    port: u16,
    data_dir: &Path,
    tls: bool,
) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    std::fs::write(
        path,
        format!(
            "pid={}\nhost={}\nport={}\ndata_dir={}\ntls={}\nstart_ticks={}\n",
            std::process::id(),
            host,
            port,
            data_dir.display(),
            tls,
            proc_start_ticks(std::process::id() as i64)
                .map(|t| t.to_string())
                .unwrap_or_default()
        ),
    )
    .map_err(|e| e.to_string())
}

fn read_pidfile(path: &Path) -> Result<HashMap<String, String>, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|_| format!("no pidfile at {} (server not started?)", path.display()))?;
    Ok(text
        .lines()
        .filter_map(|line| line.split_once('='))
        .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
        .collect())
}

/// Parse and sanity-check a pidfile pid. `pid <= 1` is refused
/// outright: signalling pid 1 or -1 (every process the user owns)
/// from a stale/crafted pidfile must never happen.
pub(crate) fn parse_pidfile_pid(info: &HashMap<String, String>) -> Result<i64, String> {
    let raw = info.get("pid").map(|v| v.trim()).unwrap_or("");
    let pid: i64 = raw
        .parse()
        .map_err(|_| format!("pidfile has no valid pid (got {raw:?}); refusing to signal it"))?;
    if pid <= 1 {
        return Err(format!(
            "pidfile pid {pid} is not a plausible server pid; refusing to signal it"
        ));
    }
    Ok(pid)
}

fn pid_alive(pid: i64) -> bool {
    if pid <= 1 {
        return false;
    }
    // A zombie has already exited; only its parent has not reaped
    // it yet. `kill -0` still succeeds on it, which made
    // `server stop` report failure for a server that had stopped
    // whenever the parent shell/process had not waited on it.
    if let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        if let Some(state) = stat
            .rsplit(')')
            .next()
            .and_then(|rest| rest.split_whitespace().next())
        {
            if state == "Z" || state == "X" || state == "x" {
                return false;
            }
        }
    }
    std::process::Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

/// Process start time (clock ticks since boot) from /proc — with
/// the pid it uniquely identifies a process instance, so a reused
/// pid is detected instead of signalled.
pub(crate) fn proc_start_ticks(pid: i64) -> Option<u64> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // comm (field 2) may contain spaces/parens; fields after the
    // last ')' start at field 3, so starttime (field 22) is the
    // 20th token after it.
    let after = stat.rsplit(')').next()?;
    after.split_whitespace().nth(19)?.parse().ok()
}

/// Verify the pid in a pidfile is really this server: start-ticks
/// match when recorded (Linux), and the command line looks like
/// `vazi ... server start ...`. A reused pid fails both.
pub(crate) fn pid_identity_ok(info: &HashMap<String, String>, pid: i64) -> bool {
    if pid <= 1 {
        return false;
    }
    if let Some(recorded) = info
        .get("start_ticks")
        .and_then(|v| v.trim().parse::<u64>().ok())
    {
        if let Some(actual) = proc_start_ticks(pid) {
            if actual != recorded {
                return false;
            }
        }
    }
    let cmdline = std::fs::read(format!("/proc/{pid}/cmdline"))
        .map(|bytes| {
            bytes
                .split(|b| *b == 0)
                .map(|part| String::from_utf8_lossy(part).into_owned())
                .collect::<Vec<_>>()
        })
        .ok()
        .filter(|parts| !parts.is_empty() && !parts[0].is_empty())
        .or_else(|| {
            // Non-Linux Unix fallback.
            let out = std::process::Command::new("ps")
                .args(["-p", &pid.to_string(), "-o", "command="])
                .output()
                .ok()?;
            if !out.status.success() {
                return None;
            }
            Some(
                String::from_utf8_lossy(&out.stdout)
                    .split_whitespace()
                    .map(|w| w.to_string())
                    .collect(),
            )
        });
    match cmdline {
        Some(parts) => {
            let exe = parts
                .first()
                .map(|p| p.to_ascii_lowercase())
                .unwrap_or_default();
            exe.contains("vazi")
                && parts.iter().any(|p| p == "server")
                && parts.iter().any(|p| p == "start" || p == "restart")
        }
        None => false,
    }
}

/// Protocol probe: HELLO + PING without auth (PING is allowed pre-auth
/// and does not create a lease).
fn probe(host: &str, port: u16) -> Result<String, String> {
    use vazi_protocol::{msg, read_frame, write_frame, Hello, HelloOk, Writer};
    let mut stream = std::net::TcpStream::connect((host, port))
        .map_err(|e| format!("cannot connect to {host}:{port}: {e}"))?;
    let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(3)));
    let hello = Hello {
        min_version: 1,
        max_version: 1,
        database: String::new(),
        schema_revision: None,
        client_name: "vazi-cli-status".to_string(),
        client_version: env!("CARGO_PKG_VERSION").to_string(),
        allow_retired: false,
    };
    write_frame(&mut stream, msg::HELLO, &hello.encode()).map_err(|e| e.to_string())?;
    let frame = read_frame(&mut stream, vazi_protocol::DEFAULT_MAX_FRAME)
        .map_err(|e| e.to_string())?
        .ok_or("server closed connection during HELLO")?;
    if frame.msg_type == msg::ERROR {
        let error =
            vazi_protocol::ErrorMessage::decode(&frame.payload).map_err(|e| e.to_string())?;
        return Err(format!("[VAZI-{}] {}", error.code, error.message));
    }
    let hello_ok = HelloOk::decode(&frame.payload).map_err(|e| e.to_string())?;
    let mut w = Writer::new();
    w.u64(42);
    write_frame(&mut stream, msg::PING, &w.buf).map_err(|e| e.to_string())?;
    let pong = read_frame(&mut stream, vazi_protocol::DEFAULT_MAX_FRAME)
        .map_err(|e| e.to_string())?
        .ok_or("server closed connection during PING")?;
    if pong.msg_type != msg::PONG {
        return Err(format!("expected PONG, got message type {}", pong.msg_type));
    }
    let _ = write_frame(&mut stream, msg::BYE, &[]);
    Ok(format!(
        "{} {} database={} active_revision={} auth_required={}",
        hello_ok.server_name,
        hello_ok.server_version,
        hello_ok.database,
        hello_ok
            .active_revision
            .map(|r| r.to_string())
            .unwrap_or_else(|| "-".into()),
        hello_ok.auth_required
    ))
}

fn server_command(args: &[String]) -> Result<(), String> {
    let (sub, rest) = args
        .split_first()
        .ok_or("usage: vazi server start|status|stop [flags]")?;
    let (flags, positional) = parse_flags(
        rest,
        &[
            "--host",
            "--port",
            "--http-port",
            "--pg-port",
            "--rate-limit",
            "--data-dir",
            "--database",
            "--config",
            "--pidfile",
            "--tls-cert",
            "--tls-key",
            "--tls-client-ca",
            "--wal-archive-dir",
            "--wal-archive-interval-secs",
        ],
        &[
            "--detach",
            "--allow-anonymous",
            "--tls-self-signed",
            "--tls-require",
            "--tls-require-client-cert",
        ],
    )?;
    if !positional.is_empty() {
        return Err(format!("unexpected arguments: {}", positional.join(" ")));
    }
    let config = server_config_from_flags(&flags)?;
    let pidfile = pidfile_path(&flags, &config);
    match sub.as_str() {
        "restart" => {
            // Stop if running (stale pidfile is fine), then start
            // detached with the same flags.
            let running = read_pidfile(&pidfile)
                .ok()
                .and_then(|info| {
                    parse_pidfile_pid(&info)
                        .ok()
                        .map(|pid| pid_alive(pid) && pid_identity_ok(&info, pid))
                })
                .unwrap_or(false);
            if running {
                let mut stop_args = vec!["stop".to_string()];
                stop_args.extend(rest.iter().cloned());
                server_command(&stop_args)?;
            } else {
                println!("vazi server was not running; starting it");
            }
            let mut start_args = vec!["start".to_string(), "--detach".to_string()];
            start_args.extend(rest.iter().filter(|a| a.as_str() != "--detach").cloned());
            server_command(&start_args)
        }
        "start" => {
            config.validate().map_err(|e| e.to_string())?;
            if let Ok(existing) = read_pidfile(&pidfile) {
                if let Ok(pid) = parse_pidfile_pid(&existing) {
                    if pid_alive(pid) && pid_identity_ok(&existing, pid) {
                        return Err(format!(
                            "server already running (pid {pid}, pidfile {})",
                            pidfile.display()
                        ));
                    }
                    if pid_alive(pid) {
                        println!(
                            "ignoring stale pidfile {} (pid {pid} is not a vazi server; pid reused?)",
                            pidfile.display()
                        );
                    }
                }
            }
            if flags.contains_key("--detach") {
                let exe = std::env::current_exe().map_err(|e| e.to_string())?;
                let mut child_args: Vec<String> = vec!["server".into(), "start".into()];
                for (key, value) in &flags {
                    if key == "--detach" {
                        continue;
                    }
                    if matches!(
                        key.as_str(),
                        "--allow-anonymous"
                            | "--tls-self-signed"
                            | "--tls-require"
                            | "--tls-require-client-cert"
                    ) {
                        child_args.push(key.clone());
                    } else {
                        child_args.push(key.clone());
                        child_args.push(value.clone());
                    }
                }
                std::fs::create_dir_all(&config.data_dir).map_err(|e| e.to_string())?;
                let log_path = config.data_dir.join("vazi-server.log");
                let log_file = std::fs::File::create(&log_path).map_err(|e| e.to_string())?;
                let log_err = log_file.try_clone().map_err(|e| e.to_string())?;
                let child = std::process::Command::new(exe)
                    .args(&child_args)
                    .stdout(log_file)
                    .stderr(log_err)
                    .stdin(std::process::Stdio::null())
                    .spawn()
                    .map_err(|e| format!("cannot spawn server: {e}"))?;
                // Wait until it answers the protocol probe.
                let tls_on = config.tls_self_signed || config.tls_cert.is_some();
                for _ in 0..50 {
                    std::thread::sleep(std::time::Duration::from_millis(100));
                    let up = if tls_on {
                        std::net::TcpStream::connect((config.host.as_str(), config.port)).is_ok()
                    } else {
                        probe(&config.host, config.port).is_ok()
                    };
                    if up {
                        println!(
                            "vazi server started pid={} addr={}:{} data_dir={} log={}",
                            child.id(),
                            config.host,
                            config.port,
                            config.data_dir.display(),
                            log_path.display()
                        );
                        return Ok(());
                    }
                    if !pid_alive(child.id() as i64) {
                        break;
                    }
                }
                Err(format!(
                    "server did not come up; see log {}",
                    log_path.display()
                ))
            } else {
                write_pidfile(
                    &pidfile,
                    &config.host,
                    config.port,
                    &config.data_dir,
                    config.tls_self_signed || config.tls_cert.is_some(),
                )?;
                let result = vazi_server::serve_forever(config).map_err(|e| e.to_string());
                let _ = std::fs::remove_file(&pidfile);
                result
            }
        }
        "status" => {
            let info = read_pidfile(&pidfile)?;
            let pid = parse_pidfile_pid(&info)?;
            let host = info.get("host").cloned().unwrap_or(config.host.clone());
            let port: u16 = info
                .get("port")
                .and_then(|p| p.parse().ok())
                .unwrap_or(config.port);
            if !pid_alive(pid) {
                return Err(format!(
                    "server not running (stale pidfile {}, pid {pid})",
                    pidfile.display()
                ));
            }
            if !pid_identity_ok(&info, pid) {
                return Err(format!(
                    "pid {pid} is alive but is not a vazi server (stale pidfile {}, pid reused?); not reporting it as running",
                    pidfile.display()
                ));
            }
            if info.get("tls").map(|v| v == "true").unwrap_or(false) {
                println!("running pid={pid} addr={host}:{port} tls=rustls (probe with: vazi query --tls-ca <cert.pem> \"SELECT 1\")");
                return Ok(());
            }
            let detail = probe(&host, port)?;
            println!("running pid={pid} addr={host}:{port} {detail}");
            Ok(())
        }
        "stop" => {
            let info = read_pidfile(&pidfile)?;
            let pid = parse_pidfile_pid(&info)?;
            if !pid_alive(pid) {
                let _ = std::fs::remove_file(&pidfile);
                return Err(format!(
                    "server not running (stale pidfile removed, pid {pid})"
                ));
            }
            if !pid_identity_ok(&info, pid) {
                return Err(format!(
                    "pid {pid} is alive but is not a vazi server (stale pidfile {}, pid reused?); refusing to signal it — remove the pidfile manually if the server is gone",
                    pidfile.display()
                ));
            }
            let status = std::process::Command::new("kill")
                .args(["-TERM", &pid.to_string()])
                .status()
                .map_err(|e| e.to_string())?;
            if !status.success() {
                return Err(format!("failed to signal pid {pid}"));
            }
            for _ in 0..50 {
                if !pid_alive(pid) {
                    let _ = std::fs::remove_file(&pidfile);
                    println!("vazi server stopped pid={pid}");
                    return Ok(());
                }
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
            Err(format!("server pid {pid} did not stop within 5s"))
        }
        other => Err(format!(
            "unknown server command {other}; expected start|status|restart|stop"
        )),
    }
}

fn client_from_flags(flags: &HashMap<String, String>) -> Result<vazi_rs::VaziClient, String> {
    let host = flags
        .get("--host")
        .cloned()
        .or_else(|| std::env::var("VAZI_HOST").ok())
        .unwrap_or_else(|| "127.0.0.1".to_string());
    let port: u16 = flags
        .get("--port")
        .cloned()
        .or_else(|| std::env::var("VAZI_PORT").ok())
        .unwrap_or_else(|| "7654".to_string())
        .parse()
        .map_err(|_| "invalid --port")?;
    let mut options =
        vazi_rs::ConnectOptions::new(&host, port).client("vazi-cli", env!("CARGO_PKG_VERSION"));
    if let Some(database) = flags.get("--database") {
        options = options.database(database);
    }
    if let Some(ca) = flags.get("--tls-ca") {
        options = options.tls_ca(ca.clone());
    }
    if let Some(name) = flags.get("--tls-server-name") {
        options = options.tls_server_name(name);
    }
    if let Some(revision) = flags.get("--revision") {
        options = options.schema_revision(revision.parse().map_err(|_| "invalid --revision")?);
    }
    let username = flags
        .get("--user")
        .cloned()
        .or_else(|| std::env::var("VAZI_USER").ok());
    if let Some(username) = username {
        options = options.username(&username);
        let password = std::env::var("VAZI_PASSWORD").unwrap_or_default();
        options = options.password(password);
    }
    vazi_rs::VaziClient::connect(options).map_err(|e| e.to_string())
}

fn print_result(result: &vazi_rs::QueryResult) {
    if !result.columns.is_empty() {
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
        println!("({} row(s))", result.rows.len());
    }
    if !result.message.is_empty() {
        println!("{}", result.message);
    } else if result.columns.is_empty() {
        println!("OK rows_affected={}", result.rows_affected);
    }
}

fn query_command(args: &[String], interactive: bool) -> Result<(), String> {
    let (flags, positional) = parse_flags(
        args,
        &[
            "--host",
            "--port",
            "--database",
            "--user",
            "--revision",
            "--tls-ca",
            "--tls-server-name",
        ],
        &[],
    )?;
    let mut client = client_from_flags(&flags)?;
    if interactive {
        eprintln!(
            "connected to {} database={} revision={:?} role={:?}; one SQL statement per line, .quit to exit",
            client.server_name,
            client.database,
            client.pinned_revision,
            client.role.map(|r| r.as_str())
        );
        let stdin = std::io::stdin();
        loop {
            eprint!("vazi> ");
            let _ = std::io::stderr().flush();
            let mut line = String::new();
            if stdin
                .lock()
                .read_line(&mut line)
                .map_err(|e| e.to_string())?
                == 0
            {
                break;
            }
            let sql = line.trim();
            if sql.is_empty() {
                continue;
            }
            if sql == ".quit" || sql == ".exit" {
                break;
            }
            match client.query(sql, &[]) {
                Ok(result) => print_result(&result),
                Err(e) => eprintln!("{e}"),
            }
        }
        client.close().map_err(|e| e.to_string())?;
        Ok(())
    } else {
        let sql = positional.join(" ");
        if sql.trim().is_empty() {
            return Err("usage: vazi query [flags] \"<sql>\"".into());
        }
        let result = client.query(&sql, &[]).map_err(|e| e.to_string())?;
        print_result(&result);
        client.close().map_err(|e| e.to_string())?;
        Ok(())
    }
}

/// Read a password from the terminal without echo (stty), when
/// stdin is a TTY. Falls back to a plain read for piped input.
fn read_password_no_echo(prompt: &str) -> Result<String, String> {
    use std::io::IsTerminal as _;
    eprint!("{prompt}");
    let _ = std::io::stderr().flush();
    let tty = std::io::stdin().is_terminal();
    let stty = |arg: &str| {
        let _ = std::process::Command::new("stty")
            .arg(arg)
            .stdin(std::process::Stdio::inherit())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status();
    };
    if tty {
        stty("-echo");
    }
    let mut line = String::new();
    let result = std::io::stdin()
        .lock()
        .read_line(&mut line)
        .map_err(|e| e.to_string());
    if tty {
        stty("echo");
        eprintln!();
    }
    result?;
    Ok(line.trim_end_matches(['\n', '\r']).to_string())
}

fn user_command(args: &[String]) -> Result<(), String> {
    let iterations: u32 = std::env::var("VAZI_PBKDF2_ITERATIONS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(vazi_server::auth::DEFAULT_ITERATIONS);
    match args {
        [cmd, dir, username, role] if cmd == "create" => {
            let role = vazi_protocol::Role::parse(role).map_err(|e| e.to_string())?;
            let password = match std::env::var("VAZI_USER_PASSWORD") {
                Ok(p) if !p.is_empty() => p,
                _ => read_password_no_echo(&format!("password for {username}: "))?,
            };
            let store = vazi_server::auth::AuthStore::open(Path::new(dir), iterations)
                .map_err(|e| e.to_string())?;
            store
                .create_user(username, &password, role)
                .map_err(|e| e.to_string())?;
            let _ = vazi_core::audit::append(Path::new(dir), "admin", "vazi-cli", "user_create", "success", &format!("username={username} role={}", role.as_str()));
            println!("user {username} created role={} data_dir={dir}", role.as_str());
            Ok(())
        }
        [cmd, dir] if cmd == "list" => {
            let store = vazi_server::auth::AuthStore::open(Path::new(dir), iterations)
                .map_err(|e| e.to_string())?;
            let users = store.list();
            if users.is_empty() {
                println!("no users (create the first admin: vazi user create {dir} admin admin)");
            }
            for (username, role) in users {
                println!("{username} {}", role.as_str());
            }
            Ok(())
        }
        _ => Err(
            "usage: vazi user create <data-dir> <username> <admin|readwrite|readonly> | vazi user list <data-dir>"
                .into(),
        ),
    }
}

/// Phase 9: API token management against <data-dir>/tokens.vazi.
/// A running server picks changes up without restart (file stamp reload).
fn token_command(args: &[String]) -> Result<(), String> {
    use vazi_server::tokens::TokenStore;
    match args {
        [cmd, dir, name, role, rest @ ..] if cmd == "create" => {
            let role = vazi_protocol::Role::parse(role).map_err(|e| e.to_string())?;
            let mut ttl_secs: Option<u64> = None;
            let mut i = 0;
            while i < rest.len() {
                if rest[i] == "--ttl-secs" {
                    ttl_secs = Some(
                        rest.get(i + 1)
                            .and_then(|v| v.parse().ok())
                            .ok_or("--ttl-secs needs a positive integer")?,
                    );
                    i += 2;
                } else {
                    return Err(format!("unknown flag {}", rest[i]));
                }
            }
            let store = TokenStore::open(Path::new(dir)).map_err(|e| e.to_string())?;
            let (record, plaintext) = store
                .create(name, role, ttl_secs)
                .map_err(|e| e.to_string())?;
            println!(
                "token id={} name={} role={} expires_at_micros={}",
                record.id,
                record.name,
                record.role.as_str(),
                record.expires_at_micros
            );
            let _ = vazi_core::audit::append(Path::new(dir), "admin", "vazi-cli", "token_create", "success", &format!("token_id={} name={} role={}", record.id, record.name, record.role.as_str()));
            println!("{plaintext}");
            eprintln!("store this token now; only its SHA-256 hash is kept");
            Ok(())
        }
        [cmd, dir] if cmd == "list" => {
            let store = TokenStore::open(Path::new(dir)).map_err(|e| e.to_string())?;
            let tokens = store.list();
            if tokens.is_empty() {
                println!("no API tokens (create one: vazi token create {dir} <name> readonly)");
            }
            for token in tokens {
                println!(
                    "{} {} {} created_at_micros={} expires_at_micros={}",
                    token.id,
                    token.name,
                    token.role.as_str(),
                    token.created_at_micros,
                    token.expires_at_micros
                );
            }
            Ok(())
        }
        [cmd, dir, id_or_name] if cmd == "revoke" => {
            let store = TokenStore::open(Path::new(dir)).map_err(|e| e.to_string())?;
            let removed = store.revoke(id_or_name).map_err(|e| e.to_string())?;
            let _ = vazi_core::audit::append(Path::new(dir), "admin", "vazi-cli", "token_revoke", "success", &format!("token_id={} name={}", removed.id, removed.name));
            println!("token {} ({}) revoked", removed.id, removed.name);
            Ok(())
        }
        _ => Err(
            "usage: vazi token create <data-dir> <name> <admin|readwrite|readonly> [--ttl-secs N] | vazi token list <data-dir> | vazi token revoke <data-dir> <id-or-name>"
                .into(),
        ),
    }
}
