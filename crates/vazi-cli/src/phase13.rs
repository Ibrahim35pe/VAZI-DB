//! Phase 13: backup / restore / WAL archive / PITR / logical export /
//! audit-log reading.
//!
//! Backup model (honest scope): a backup is a directory containing a
//! checkpointed copy of the data file (`data.vazi`), the post-checkpoint
//! WAL, the cold tier (`cold/manifest` + `cold/seg-*.bin`, where
//! demoted records live exclusively) when present, auth/token/audit
//! files when present, a logical SQL export, a schema-only export,
//! `manifest.txt` and `SHA256SUMS` covering every file.
//!
//! Phase B additions:
//! - **Encrypted backups** (`--encrypt`, passphrase from
//!   `VAZI_BACKUP_PASSPHRASE`): every payload file is sealed with
//!   ChaCha20-Poly1305 (key via Argon2id KDF) as `<name>.enc`; the
//!   manifest records `encrypted=true`. Restore/verify require the
//!   passphrase and fail closed without it. Note a plaintext backup of
//!   an encrypted database still contains `logical.sql` in plaintext —
//!   use `--encrypt` for backups of encrypted databases.
//! - **Hot backup**: `POST /v1/admin/backup` on the running server
//!   (admin) checkpoints and copies under the engine lock, so the
//!   snapshot is consistent while the server keeps serving (writers
//!   block during the copy). `vazi backup hot` is the CLI client.
//!   Plain `backup create` from a second process remains the
//!   offline/quiesced path.
//! - **Incremental backup** (`backup incremental --base <prev>`):
//!   copies only WAL frames with LSN above the previous backup's
//!   `through_lsn`/`base_lsn`. Restore applies a chain:
//!   `backup restore <full> <dest> --incremental <inc1> [--incremental
//!   <inc2> ...]`, validating LSN continuity. If a checkpoint has
//!   already truncated the needed WAL frames, incremental creation
//!   fails loudly and a fresh full backup is required.
//!
//! PITR: the manifest records `base_lsn` (the checkpoint LSN captured in
//! the data file). Writes after the backup land in `wal.log` with LSNs
//! above `base_lsn`; `backup archive-wal` copies that WAL segment out
//! with checksums, and a server configured with `wal_archive_dir`
//! does so continuously (whole-segment snapshots, complete frames
//! only). `backup restore --wal-archive <file> [--wal-archive
//! <file>...] --target-lsn N` restores the base files and installs
//! only WAL frames with `lsn <= N` (multiple plaintext archives are
//! merged and deduplicated by LSN; encrypted archives are
//! offset-bound, so only snapshots of one segment can be combined —
//! see `install_wal_archives`); on open, recovery replays committed
//! transactions whose Commit frame is within the target and
//! discards the rest. Targets below `base_lsn` are rejected: the
//! base already contains that state and VAZI has no undo log to go
//! further back. An archive whose first frame is past
//! `base_lsn + 1` (a checkpoint truncated the intervening frames)
//! is rejected instead of silently restoring a state with missing
//! transactions.
//!
//! Phase 5 additions:
//! - **Streaming blobs in full backups**: `backup create` and hot
//!   backup copy every committed blob pair (`blobs/<id>.blob` +
//!   `blobs/<id>.meta.json`; incomplete uploads under
//!   `blobs/uploads/` are excluded) into `<backup>/blobs/`, list
//!   them in `files=` with backup-relative paths (so SHA256SUMS
//!   and `--encrypt` cover them), and record `blobs=<count>,<bytes>`
//!   in the manifest. Verify/restore check pair completeness and
//!   each blob's CRC-32 against its metadata. A full backup whose
//!   manifest has no `blobs=` line predates this: verify/restore
//!   print an explicit warning that it contains no blobs (rows may
//!   reference blob ids that will not exist after restore) instead
//!   of silently succeeding. Incremental backups and WAL archives
//!   still carry no blobs.
//! - **Cold tier in full backups**: `backup create` and hot backup
//!   copy every `cold/*` file (manifest + segments), list them in
//!   `files=` with backup-relative paths (so SHA256SUMS and
//!   `--encrypt` cover them — an encrypted backup must not leave
//!   cold segments in plaintext beside the sealed heap), and record
//!   `cold=<count>,<bytes>` in the manifest. Verify/restore check
//!   that the listed cold files are exactly the ones present and
//!   install them into the restored data dir, so demoted records
//!   actually come back. A pre-cold-line backup that physically
//!   contains an unlisted `cold/` (old hot backups copied it but
//!   never listed it) is restored with those files plus an explicit
//!   warning that they were not checksum-covered. Incremental
//!   backups and WAL archives carry no cold tier: cold state is as
//!   of the full base backup, and demotions/promotions after it are
//!   not tracked (restore prints this limit with WAL/incrementals).
//! - **Blob PITR semantics**: blob commits stamp `commit_lsn`
//!   (engine LSN at commit) into the metadata. `restore
//!   --target-lsn N` excludes blobs stamped after N; unstamped
//!   blobs (committed before the stamp existed) are kept with a
//!   warning. This is not full PITR consistency for blobs: blobs
//!   committed after the base backup are not in it (missing), and
//!   blobs deleted after the base backup reappear (no deferred-
//!   deletion log). Restore prints this limit whenever WAL
//!   archives/incrementals or a target LSN are involved.
//! - **Safe restore**: the manifest `format=`/`vazi_version=` are
//!   checked before anything is copied (unknown format, a version
//!   newer than this binary, or a different major version are
//!   refused), checksums and blob pairs are verified up front, and
//!   the restore is built in a staging directory next to the
//!   destination and swapped into place only after the query
//!   proof passes — a failed restore never touches the existing
//!   destination.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use vazi_types::Value;

pub const HELP: &str = "vazi backup create <data-dir> <backup-dir> [--encrypt]\n  \
    vazi backup hot <backup-dir> [--host H] [--http-port P] [--encrypt]   (running server; token: VAZI_TOKEN)\n  \
    vazi backup incremental <data-dir> <backup-dir> --base <previous-backup-dir> [--encrypt]\n  \
    vazi backup list <backups-root>\n  \
    vazi backup verify <backup-dir>\n  \
    vazi backup restore <backup-dir> <dest-data-dir> [--incremental <dir>]... [--wal-archive <file>]... [--target-lsn N] [--force]\n  \
    vazi backup archive-wal <data-dir> <archive-dir>\n  \
    vazi backup export <data-dir> <out.sql> [--schema-only]\n  \
    vazi audit list <data-dir> [--limit N] [--category auth|permission|schema|migration|backup|restore|admin]\n  \
    vazi database create <root> <name> | list <root> | encrypt <data-dir> | decrypt <data-dir> | rotate-key <data-dir>\n  \
    vazi diagnostics <data-dir>";

type CmdResult = Result<(), String>;

pub fn dispatch(args: &[String]) -> Option<CmdResult> {
    match args.first().map(|s| s.as_str()) {
        Some("backup") => Some(backup_command(&args[1..])),
        Some("database") => Some(database_command(&args[1..])),
        Some("diagnostics") => Some(diagnostics_command(&args[1..])),
        Some("audit") => Some(audit_command(&args[1..])),
        _ => None,
    }
}

fn sha256_hex(data: &[u8]) -> String {
    vazi_protocol::crypto::hex(&vazi_protocol::crypto::sha256(data))
}

/// Join a backup-relative path from a manifest/SHA256SUMS onto
/// `base`, refusing anything that could escape it: absolute paths,
/// `..` components, backslashes, empty names. A crafted backup
/// must not read or write outside its own directory.
fn safe_join(base: &Path, rel: &str) -> Result<PathBuf, String> {
    use std::path::Component;
    if rel.is_empty() || rel.contains('\\') || rel.contains('\0') {
        return Err(format!("unsafe backup path {rel:?}; refusing"));
    }
    let path = Path::new(rel);
    let mut out = base.to_path_buf();
    let mut components = 0usize;
    for component in path.components() {
        match component {
            Component::Normal(part) => {
                out.push(part);
                components += 1;
            }
            Component::CurDir => {}
            _ => return Err(format!("unsafe backup path {rel:?}; refusing")),
        }
    }
    if components == 0 {
        return Err(format!("unsafe backup path {rel:?}; refusing"));
    }
    Ok(out)
}

/// SHA-256 of a file, streamed (backup payloads can be media-sized).
fn sha256_file_hex(path: &Path) -> Result<String, String> {
    use std::io::Read as _;
    let mut file =
        std::fs::File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
    let mut hasher = vazi_protocol::crypto::Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf).map_err(|e| e.to_string())?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(vazi_protocol::crypto::hex(&hasher.finalize()))
}

fn now_micros() -> i64 {
    vazi_core::audit::now_micros()
}

fn audit(dir: &Path, category: &str, action: &str, outcome: &str, detail: &str) {
    let _ = vazi_core::audit::append(dir, category, "vazi-cli", action, outcome, detail);
}

// ---------------------------------------------------------------------------
// Logical / schema export
// ---------------------------------------------------------------------------

fn sql_literal(value: &Value) -> String {
    match value {
        Value::Null => "NULL".into(),
        Value::Bool(b) => if *b { "TRUE" } else { "FALSE" }.into(),
        Value::Int16(v) => v.to_string(),
        Value::Int32(v) => v.to_string(),
        Value::Int64(v) => v.to_string(),
        Value::UInt64(v) => v.to_string(),
        Value::Float64(v) => {
            if v.is_finite() {
                format!("{v:?}")
            } else {
                "NULL".into() // non-finite floats have no SQL literal; noted in export header
            }
        }
        Value::Decimal(d) => d.to_string(),
        Value::Text(s) | Value::Email(s) | Value::Phone(s) | Value::Json(s) => {
            format!("'{}'", s.replace('\'', "''"))
        }
        Value::Binary(b) => format!("'{}'", String::from_utf8_lossy(b).replace('\'', "''")),
        Value::Uuid(u) => format!("'{u}'"),
        Value::Date(_) | Value::Time(_) | Value::Timestamp(_) => {
            format!("'{}'", vazi_sql::format_value(value))
        }
        Value::Money(m) => {
            let exponent: u32 = match m.currency_str().as_str() {
                "JPY" | "KRW" => 0,
                "KWD" | "BHD" | "OMR" => 3,
                _ => 2,
            };
            let sign = if m.minor < 0 { "-" } else { "" };
            let abs = m.minor.unsigned_abs();
            let scale = 10u128.pow(exponent);
            if exponent == 0 {
                format!("{sign}{abs}")
            } else {
                format!(
                    "{sign}{}.{:0width$}",
                    abs / scale,
                    abs % scale,
                    width = exponent as usize
                )
            }
        }
        Value::Percentage(p) => {
            // Stored as basis points; SQL literal is the plain percent value.
            let sign = if p.0 < 0 { "-" } else { "" };
            let abs = p.0.unsigned_abs();
            format!("{sign}{}.{:02}", abs / 100, abs % 100)
        }
        Value::Geo(g) => format!("'({},{})'", g.lat, g.lon),
        Value::Float32(v) => {
            if v.is_finite() {
                format!("{v:?}")
            } else {
                "NULL".into()
            }
        }
        Value::Enum(label) => format!("'{}'", label.replace('\'', "''")),
        Value::Array(items) => format!(
            "ARRAY[{}]",
            items.iter().map(sql_literal).collect::<Vec<_>>().join(", ")
        ),
        Value::Interval(iv) => format!("INTERVAL '{iv}'"),
        Value::Timestamptz(_) => {
            format!("TIMESTAMPTZ '{}'", vazi_sql::format_value(value))
        }
        // Semantic quantities export as the plain amount; the column's
        // declared unit re-applies on replay (stored unit == column unit).
        Value::Length(q) | Value::Weight(q) | Value::Temperature(q) | Value::Duration(q) => {
            q.amount.to_string()
        }
    }
}

/// Schema-only DDL from the live catalog (active tables/columns/indexes).
pub fn schema_export(db: &vazi_sql::VaziDb) -> String {
    let catalog = db.catalog_snapshot();
    let mut out = String::from(
        "-- Vazi DB schema-only export (Phase 13)\n-- FieldIDs are comments; a logical restore allocates fresh ids in table order.\n",
    );
    if let Some(rev) = db.active_schema_revision() {
        out.push_str(&format!(
            "-- active schema revision {} fingerprint {}\n",
            rev.id.0,
            rev.fingerprint_hex()
        ));
    }
    for table in &catalog.tables {
        let columns = table.active_columns();
        if columns.is_empty() {
            continue;
        }
        out.push_str(&format!(
            "\n-- table {} table_id={}\nCREATE TABLE {} (\n",
            table.name, table.id, table.name
        ));
        let pk_columns: Vec<&str> = columns
            .iter()
            .filter(|c| c.primary_key)
            .map(|c| c.name.as_str())
            .collect();
        let composite_pk = pk_columns.len() > 1;
        for (i, col) in columns.iter().enumerate() {
            out.push_str(&format!("    {} {}", col.name, col.ty.display()));
            if col.primary_key && !composite_pk {
                out.push_str(" PRIMARY KEY");
            }
            if !col.nullable && !col.primary_key {
                out.push_str(" NOT NULL");
            }
            if col.unique && !col.primary_key {
                out.push_str(" UNIQUE");
            }
            if let Some(default) = &col.default {
                out.push_str(&format!(" DEFAULT {}", sql_literal(default)));
            }
            let more = i + 1 < columns.len()
                || composite_pk
                || !table.foreign_keys.is_empty()
                || !table.checks.is_empty();
            if more {
                out.push(',');
            }
            out.push_str(&format!(
                " -- field_id={} canonical_id={}\n",
                col.field_id.0, col.canonical_id.0
            ));
        }
        let mut constraints: Vec<String> = Vec::new();
        if composite_pk {
            constraints.push(format!("    PRIMARY KEY ({})", pk_columns.join(", ")));
        }
        for fk in &table.foreign_keys {
            let cols: Vec<String> = fk
                .columns
                .iter()
                .filter_map(|fid| table.column_by_field(*fid).map(|c| c.name.clone()))
                .collect();
            let (ref_table, ref_cols) = match catalog.table_by_id(fk.ref_table_id) {
                Some(rt) => (
                    rt.name.clone(),
                    fk.ref_columns
                        .iter()
                        .filter_map(|fid| rt.column_by_field(*fid).map(|c| c.name.clone()))
                        .collect::<Vec<_>>(),
                ),
                None => (format!("table_{}", fk.ref_table_id), Vec::new()),
            };
            constraints.push(format!(
                "    CONSTRAINT {} FOREIGN KEY ({}) REFERENCES {} ({}) ON DELETE {} ON UPDATE {}",
                fk.name,
                cols.join(", "),
                ref_table,
                ref_cols.join(", "),
                fk.on_delete.as_str().replace('_', " "),
                fk.on_update.as_str().replace('_', " ")
            ));
        }
        for check in &table.checks {
            constraints.push(format!(
                "    CONSTRAINT {} CHECK ({})",
                check.name, check.expr_sql
            ));
        }
        if !constraints.is_empty() {
            out.push_str(&constraints.join(",\n"));
            out.push('\n');
        }
        out.push_str(");\n");
    }
    for view in &catalog.views {
        out.push_str(&format!("\nCREATE VIEW {} AS {};\n", view.name, view.sql));
    }
    for index in &catalog.indexes {
        // Skip auto pk/unique indexes: CREATE TABLE already recreates them.
        if index.name.starts_with("pk_") || index.name.starts_with("uq_") {
            continue;
        }
        if let Some(table) = catalog.table_by_id(index.table_id) {
            let cols: Vec<String> = index
                .field_ids
                .iter()
                .filter_map(|fid| table.column_by_field(*fid).map(|c| c.name.clone()))
                .collect();
            if !cols.is_empty() {
                out.push_str(&format!(
                    "CREATE {}INDEX {} ON {} ({});\n",
                    if index.unique { "UNIQUE " } else { "" },
                    index.name,
                    table.name,
                    cols.join(", ")
                ));
            }
        }
    }
    out
}

/// Full logical export: schema DDL + one INSERT per row (active revision).
pub fn logical_export(db: &std::sync::Arc<vazi_sql::VaziDb>) -> Result<String, String> {
    let catalog = db.catalog_snapshot();
    let mut out = String::from(
        "-- Vazi DB logical SQL export (Phase 13). Replay with: vazi sql <new-dir> \"<file contents>\" or statement by statement.\n",
    );
    out.push_str(&schema_export(db));
    let mut session = db.session();
    for table in &catalog.tables {
        let columns = table.active_columns();
        if columns.is_empty() {
            continue;
        }
        let names: Vec<&str> = columns.iter().map(|c| c.name.as_str()).collect();
        let result = session
            .execute(
                &format!("SELECT {} FROM {}", names.join(", "), table.name),
                &[],
            )
            .map_err(|e| e.to_string())?;
        out.push_str(&format!(
            "\n-- {} row(s) in {}\n",
            result.rows.len(),
            table.name
        ));
        for row in &result.rows {
            let literals: Vec<String> = row.iter().map(sql_literal).collect();
            out.push_str(&format!(
                "INSERT INTO {} ({}) VALUES ({});\n",
                table.name,
                names.join(", "),
                literals.join(", ")
            ));
        }
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Backup create / list / verify / restore / archive-wal
// ---------------------------------------------------------------------------

const BACKUP_FILES: &[&str] = &[
    "data.vazi",
    "wal.log",
    "users.vazi",
    "tokens.vazi",
    "audit.log",
    "logical.sql",
    "schema.sql",
];

fn write_checksums(dir: &Path, files: &[String]) -> Result<(), String> {
    let mut lines = String::new();
    for name in files {
        let path = safe_join(dir, name)?;
        lines.push_str(&format!("{}  {}\n", sha256_file_hex(&path)?, name));
    }
    std::fs::write(dir.join("SHA256SUMS"), lines).map_err(|e| e.to_string())
}

fn read_manifest(dir: &Path) -> Result<HashMap<String, String>, String> {
    let text = std::fs::read_to_string(dir.join("manifest.txt"))
        .map_err(|_| format!("no manifest.txt in {} (not an VAZI backup?)", dir.display()))?;
    Ok(text
        .lines()
        .filter_map(|line| line.split_once('='))
        .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
        .collect())
}

/// Refuse backups this binary cannot safely interpret, before any
/// file is copied: unknown `format=`, a missing/unparseable
/// `vazi_version=`, a different major version, or a version newer
/// than this binary (its format may have changed in ways this
/// binary does not know). Older-or-equal versions with the same
/// major are accepted — that is the upgrade path.
fn check_backup_compat(manifest: &HashMap<String, String>) -> Result<(), String> {
    match manifest.get("format").map(|v| v.as_str()) {
        Some("vazi-backup-v1") => {}
        other => {
            return Err(format!(
                "unsupported backup format {:?} (this binary reads format=vazi-backup-v1); refusing to restore/verify",
                other.unwrap_or("<missing>")
            ));
        }
    }
    let parse = |text: &str| -> Option<(u64, u64, u64)> {
        let mut parts = text.trim().split('.');
        let major = parts.next()?.parse().ok()?;
        let minor = parts.next()?.parse().ok()?;
        let patch = parts
            .next()
            .map(|p| p.split(['-', '+']).next().unwrap_or(p))
            .unwrap_or("0")
            .parse()
            .ok()?;
        Some((major, minor, patch))
    };
    let version_text = manifest
        .get("vazi_version")
        .ok_or("backup manifest has no vazi_version; refusing to restore/verify a backup of unknown origin")?;
    let version = parse(version_text).ok_or_else(|| {
        format!("backup manifest vazi_version={version_text:?} is not a version; refusing")
    })?;
    let current = parse(env!("CARGO_PKG_VERSION")).expect("own version parses");
    if version.0 != current.0 {
        return Err(format!(
            "backup was created by VAZI {version_text} (major {}) but this binary is {} (major {}); refusing an incompatible restore",
            version.0,
            env!("CARGO_PKG_VERSION"),
            current.0
        ));
    }
    if version > current {
        return Err(format!(
            "backup was created by newer VAZI {version_text} but this binary is {}; upgrade VAZI before restoring it",
            env!("CARGO_PKG_VERSION")
        ));
    }
    Ok(())
}

/// Parse the manifest `blobs=<count>,<bytes>` line. `Ok(None)` =
/// the field is absent: a full backup taken before blobs were
/// included (callers warn explicitly), or an incremental (which
/// never carries blobs).
fn parse_blobs_field(manifest: &HashMap<String, String>) -> Result<Option<(usize, u64)>, String> {
    match manifest.get("blobs") {
        None => Ok(None),
        Some(text) => {
            let (count, bytes) = text.split_once(',').ok_or_else(|| {
                format!("manifest blobs={text:?} is malformed (want <count>,<bytes>)")
            })?;
            Ok(Some((
                count
                    .trim()
                    .parse()
                    .map_err(|_| format!("manifest blobs={text:?} has a bad count"))?,
                bytes
                    .trim()
                    .parse()
                    .map_err(|_| format!("manifest blobs={text:?} has a bad byte total"))?,
            )))
        }
    }
}

const OLD_BACKUP_NO_BLOBS_WARNING: &str = "WARNING: this backup's manifest has no blobs= line — it was taken before streaming blobs were included in backups, so it contains NO blobs; rows referencing blob ids will point at blobs that do not exist after restore";

/// Verify the blob pairs of a materialized (decrypted if needed)
/// backup against its manifest: pair completeness, per-blob
/// size + CRC-32 vs metadata, count/byte totals, and that the
/// manifest `files=` list names exactly those pairs. Returns the
/// verified metadata, or `None` for a pre-blobs backup.
fn verify_backup_blobs(
    materialized: &Path,
    manifest: &HashMap<String, String>,
) -> Result<Option<Vec<vazi_server::blob::BlobMeta>>, String> {
    let Some((count, bytes)) = parse_blobs_field(manifest)? else {
        return Ok(None);
    };
    let metas = vazi_server::blob::verify_blob_pairs(&materialized.join("blobs"))
        .map_err(|e| format!("blob verification failed: {e}"))?;
    let actual_bytes: u64 = metas.iter().map(|m| m.size).sum();
    if metas.len() != count || actual_bytes != bytes {
        return Err(format!(
            "manifest says blobs={count},{bytes} but the backup holds {} blob(s), {actual_bytes} byte(s); the backup is incomplete or tampered",
            metas.len()
        ));
    }
    // files= must name exactly these pairs (stored names may carry
    // the .enc suffix in an encrypted backup's manifest).
    let listed: std::collections::BTreeSet<String> = manifest
        .get("files")
        .cloned()
        .unwrap_or_default()
        .split(',')
        .filter(|n| !n.is_empty())
        .map(|n| n.strip_suffix(".enc").unwrap_or(n).to_string())
        .filter(|n| n.starts_with("blobs/"))
        .collect();
    let expected: std::collections::BTreeSet<String> = metas
        .iter()
        .flat_map(|m| {
            [
                format!("blobs/{}.blob", m.id),
                format!("blobs/{}.meta.json", m.id),
            ]
        })
        .collect();
    if listed != expected {
        return Err(format!(
            "manifest files= blob entries {listed:?} do not match the blob pairs in the backup {expected:?}; refusing"
        ));
    }
    Ok(Some(metas))
}

/// Cold-tier files of a materialized backup, verified against its
/// manifest. `files` are backup-relative (`cold/<name>`), sorted.
struct ColdBackup {
    files: Vec<String>,
    bytes: u64,
    /// A pre-`cold=`-line backup (old hot backups) that physically
    /// contains `cold/` files its manifest/SHA256SUMS never listed:
    /// they are restored (the records exist nowhere else) but were
    /// not checksum-covered, and callers must warn explicitly.
    legacy_unlisted: bool,
}

/// Regular files directly under `<dir>/cold/`, as sorted
/// (`cold/<name>`, bytes) pairs. Names that cannot be represented
/// in the comma-separated `files=` list or line-based SHA256SUMS
/// are an error, never silently skipped.
fn cold_dir_files(dir: &Path) -> Result<Vec<(String, u64)>, String> {
    let cold = dir.join("cold");
    if !cold.is_dir() {
        return Ok(Vec::new());
    }
    let mut out: Vec<(String, u64)> = Vec::new();
    for entry in std::fs::read_dir(&cold).map_err(|e| format!("read {}: {e}", cold.display()))? {
        let entry = entry.map_err(|e| e.to_string())?;
        if !entry.file_type().map_err(|e| e.to_string())?.is_file() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.is_empty()
            || name.contains([',', '\n', '\r', '\\'])
            || entry.file_name().to_str().is_none()
        {
            return Err(format!(
                "cold tier file name {name:?} cannot be listed in a backup manifest; refusing"
            ));
        }
        let bytes = entry.metadata().map_err(|e| e.to_string())?.len();
        out.push((format!("cold/{name}"), bytes));
    }
    out.sort();
    Ok(out)
}

/// Copy `<src>/cold/*` into `<dst>/cold/` (offline `backup
/// create`); returns the backup-relative names and total bytes to
/// list in `files=` / `cold=`.
fn copy_cold_tier(src_dir: &Path, dst_dir: &Path) -> Result<(Vec<String>, u64), String> {
    let files = cold_dir_files(src_dir)?;
    if files.is_empty() {
        return Ok((Vec::new(), 0));
    }
    std::fs::create_dir_all(dst_dir.join("cold")).map_err(|e| e.to_string())?;
    let mut bytes = 0u64;
    for (name, len) in &files {
        let src = safe_join(src_dir, name)?;
        let dst = safe_join(dst_dir, name)?;
        std::fs::copy(&src, &dst).map_err(|e| format!("copy {name}: {e}"))?;
        bytes += len;
    }
    Ok((files.into_iter().map(|(name, _)| name).collect(), bytes))
}

/// Verify the cold tier of a materialized (decrypted if needed)
/// backup against its manifest: when a `cold=<count>,<bytes>` line
/// is present, the manifest `files=` cold entries must be exactly
/// the files present, with matching count/byte totals — a missing
/// or extra segment refuses the restore instead of silently
/// losing (or resurrecting) demoted records.
fn verify_backup_cold(
    materialized: &Path,
    manifest: &HashMap<String, String>,
) -> Result<ColdBackup, String> {
    let actual = cold_dir_files(materialized)?;
    let actual_names: Vec<String> = actual.iter().map(|(name, _)| name.clone()).collect();
    let actual_bytes: u64 = actual.iter().map(|(_, len)| len).sum();
    let listed: Vec<String> = {
        let mut names: Vec<String> = manifest
            .get("files")
            .cloned()
            .unwrap_or_default()
            .split(',')
            .filter(|n| !n.is_empty())
            .map(|n| n.strip_suffix(".enc").unwrap_or(n).to_string())
            .filter(|n| n.starts_with("cold/"))
            .collect();
        names.sort();
        names.dedup();
        names
    };
    match manifest.get("cold") {
        Some(text) => {
            let (count, bytes) = text.split_once(',').ok_or_else(|| {
                format!("manifest cold={text:?} is malformed (want <count>,<bytes>)")
            })?;
            let count: usize = count
                .trim()
                .parse()
                .map_err(|_| format!("manifest cold={text:?} has a bad count"))?;
            let bytes: u64 = bytes
                .trim()
                .parse()
                .map_err(|_| format!("manifest cold={text:?} has a bad byte total"))?;
            if listed != actual_names || count != actual_names.len() || bytes != actual_bytes {
                return Err(format!(
                    "manifest says cold={count},{bytes} with files= cold entries {listed:?} but the backup holds {actual_names:?} ({actual_bytes} byte(s)); the backup is incomplete or tampered"
                ));
            }
            Ok(ColdBackup {
                files: actual_names,
                bytes: actual_bytes,
                legacy_unlisted: false,
            })
        }
        None if listed.is_empty() => Ok(ColdBackup {
            // No cold= line and nothing listed: either the database
            // had no cold tier, or this is an old hot backup that
            // copied cold/ without listing it (legacy_unlisted).
            legacy_unlisted: !actual_names.is_empty(),
            files: actual_names,
            bytes: actual_bytes,
        }),
        None => {
            // Listed but no totals line: the list must still match
            // exactly what is present.
            if listed != actual_names {
                return Err(format!(
                    "manifest files= cold entries {listed:?} do not match the cold files in the backup {actual_names:?}; refusing"
                ));
            }
            Ok(ColdBackup {
                files: actual_names,
                bytes: actual_bytes,
                legacy_unlisted: false,
            })
        }
    }
}

const LEGACY_COLD_WARNING: &str = "WARNING: this backup contains cold/ files that its manifest/SHA256SUMS do not list (taken before cold files were included in backup manifests); they are restored so demoted records are not lost, but they were not checksum-covered — verify the restored data before trusting it";

/// Verify SHA256SUMS; returns manifest on success.
fn verify_checksums(dir: &Path) -> Result<HashMap<String, String>, String> {
    let manifest = read_manifest(dir)?;
    check_backup_compat(&manifest)?;
    let sums = std::fs::read_to_string(dir.join("SHA256SUMS"))
        .map_err(|_| format!("no SHA256SUMS in {}", dir.display()))?;
    let mut checked = 0usize;
    for line in sums.lines() {
        let Some((expected, name)) = line.split_once("  ") else {
            return Err(format!("malformed SHA256SUMS line: {line}"));
        };
        let path = safe_join(dir, name)?;
        let actual =
            sha256_file_hex(&path).map_err(|_| format!("backup file {name} is missing"))?;
        if actual != expected {
            return Err(format!(
                "checksum mismatch for {name}: expected {expected}, got {actual} (backup is corrupt)"
            ));
        }
        checked += 1;
    }
    if checked == 0 {
        return Err("SHA256SUMS is empty".into());
    }
    Ok(manifest)
}

/// Open a restored copy and report table row counts (query proof).
fn query_proof(dir: &Path) -> Result<Vec<(String, u64)>, String> {
    let db = vazi_sql::VaziDb::open(dir).map_err(|e| e.to_string())?;
    let catalog = db.catalog_snapshot();
    let mut session = db.session();
    let mut counts = Vec::new();
    for table in &catalog.tables {
        if table.active_columns().is_empty() {
            continue;
        }
        let result = session
            .execute(&format!("SELECT COUNT(*) FROM {}", table.name), &[])
            .map_err(|e| e.to_string())?;
        let count = match result.rows.first().and_then(|r| r.first()) {
            Some(Value::Int64(n)) => *n as u64,
            Some(Value::UInt64(n)) => *n,
            _ => 0,
        };
        counts.push((table.name.clone(), count));
    }
    Ok(counts)
}

// ---------------------------------------------------------------------------
// Phase B: encrypted backups, incremental backups, hot-backup client
// ---------------------------------------------------------------------------

fn backup_passphrase() -> Option<String> {
    std::env::var("VAZI_BACKUP_PASSPHRASE")
        .ok()
        .filter(|v| !v.is_empty())
        .or_else(|| {
            std::env::var("VAZI_ENCRYPTION_PASSPHRASE")
                .ok()
                .filter(|v| !v.is_empty())
        })
}

/// Derive the database at-rest key from the environment (for inspecting
/// an encrypted WAL's frame LSNs). None for plaintext databases.
fn db_encryption_key(data_dir: &Path) -> Result<Option<vazi_crypto::AeadKey>, String> {
    let header = vazi_storage::buffer_pool::read_enc_header(&data_dir.join("data.vazi"))
        .map_err(|e| e.to_string())?;
    match header {
        None => Ok(None),
        Some(header) => {
            if let Ok(hex) = std::env::var("VAZI_ENCRYPTION_KEY_HEX") {
                return vazi_crypto::key_from_hex(&hex)
                    .map(Some)
                    .map_err(|e| e.to_string());
            }
            let pass = std::env::var("VAZI_ENCRYPTION_PASSPHRASE")
                .map_err(|_| "database is encrypted; set VAZI_ENCRYPTION_PASSPHRASE".to_string())?;
            vazi_crypto::derive_key(&pass, &header.salt, header.params)
                .map(Some)
                .map_err(|e| e.to_string())
        }
    }
}

/// Seal every listed file in `dir` as `<name>.enc` and remove the
/// plaintext. Returns the stored (`.enc`) names.
fn seal_backup_files(
    dir: &Path,
    files: &[String],
    passphrase: &str,
) -> Result<Vec<String>, String> {
    let salt = vazi_crypto::random_bytes(16).map_err(|e| e.to_string())?;
    let key = vazi_crypto::derive_key(passphrase, &salt, vazi_crypto::Argon2Params::default())
        .map_err(|e| e.to_string())?;
    let mut stored = Vec::new();
    for name in files {
        let src_path = safe_join(dir, name)?;
        let src = std::fs::File::open(&src_path).map_err(|e| format!("open {name}: {e}"))?;
        let enc_name = format!("{name}.enc");
        let dst = std::fs::File::create(safe_join(dir, &enc_name)?)
            .map_err(|e| format!("create {enc_name}: {e}"))?;
        vazi_crypto::seal_stream(&key, &salt, src, dst).map_err(|e| e.to_string())?;
        std::fs::remove_file(&src_path).map_err(|e| e.to_string())?;
        stored.push(enc_name);
    }
    Ok(stored)
}

/// For an encrypted backup, decrypt its payload files into a temp dir
/// and return it (caller removes it). Plaintext backups return the
/// backup dir itself with `owned=false`.
fn materialize_backup(
    backup_dir: &Path,
    manifest: &HashMap<String, String>,
) -> Result<(PathBuf, bool), String> {
    if manifest.get("encrypted").map(|v| v.as_str()) != Some("true") {
        return Ok((backup_dir.to_path_buf(), false));
    }
    let passphrase = backup_passphrase()
        .ok_or("backup is encrypted; set VAZI_BACKUP_PASSPHRASE to restore/verify it")?;
    let tmp = std::env::temp_dir().join(format!(
        "vazi-backup-decrypt-{}-{}",
        std::process::id(),
        now_micros()
    ));
    std::fs::create_dir_all(&tmp).map_err(|e| e.to_string())?;
    let result = (|| -> Result<(), String> {
        let files = manifest.get("files").cloned().unwrap_or_default();
        for name in files.split(',').filter(|n| !n.is_empty()) {
            let plain_name = name.strip_suffix(".enc").unwrap_or(name);
            // Manifest paths are attacker-controlled in a crafted
            // backup: never read/write outside the backup/temp dir.
            let src_path = safe_join(backup_dir, name)?;
            let dst_path = safe_join(&tmp, plain_name)?;
            let mut src =
                std::fs::File::open(&src_path).map_err(|e| format!("open {name}: {e}"))?;
            let (salt, header) =
                vazi_crypto::encrypted_file_salt(&mut src).map_err(|e| e.to_string())?;
            let key =
                vazi_crypto::derive_key(&passphrase, &salt, vazi_crypto::Argon2Params::default())
                    .map_err(|e| e.to_string())?;
            // Blob payloads live under blobs/ in the backup.
            if let Some(parent) = dst_path.parent() {
                std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
            }
            let dst = std::fs::File::create(&dst_path).map_err(|e| e.to_string())?;
            vazi_crypto::open_stream(&key, &header, src, dst).map_err(|e| {
                format!("decrypt {name} failed (wrong VAZI_BACKUP_PASSPHRASE?): {e}")
            })?;
        }
        Ok(())
    })();
    match result {
        Ok(()) => Ok((tmp, true)),
        Err(e) => {
            let _ = std::fs::remove_dir_all(&tmp);
            Err(e)
        }
    }
}

fn manifest_through_lsn(manifest: &HashMap<String, String>) -> Result<u64, String> {
    manifest
        .get("through_lsn")
        .or_else(|| manifest.get("base_lsn"))
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| "manifest has no valid base_lsn/through_lsn".to_string())
}

fn ensure_empty_dest(dest: &Path, what: &str) -> Result<(), String> {
    if dest.exists()
        && std::fs::read_dir(dest)
            .map(|mut d| d.next().is_some())
            .unwrap_or(false)
    {
        return Err(format!(
            "{what} destination {} already exists and is not empty",
            dest.display()
        ));
    }
    std::fs::create_dir_all(dest).map_err(|e| e.to_string())
}

/// Incremental backup: WAL frames above the previous backup's
/// through_lsn. Fails loudly if a checkpoint already truncated the
/// needed frames (a fresh full backup is then required).
fn backup_incremental(
    data_dir: &Path,
    backup_dir: &Path,
    base_dir: &Path,
    encrypt: bool,
) -> CmdResult {
    let base_manifest = verify_checksums(base_dir)?;
    let through = manifest_through_lsn(&base_manifest)?;
    ensure_empty_dest(backup_dir, "incremental backup")?;
    let wal_path = data_dir.join("wal.log");
    let key = db_encryption_key(data_dir)?;
    let frames = vazi_wal::frame_ranges(&wal_path, key.as_ref()).map_err(|e| e.to_string())?;
    let new_frames: Vec<&(u64, usize, usize)> =
        frames.iter().filter(|(lsn, _, _)| *lsn > through).collect();
    let wal_data = std::fs::read(&wal_path).unwrap_or_default();
    let (segment, wal_offset_start, new_through) = match (new_frames.first(), new_frames.last()) {
        (Some(first), Some(last)) => {
            if first.0 != through + 1 {
                return Err(format!(
                    "cannot create incremental backup: WAL frames after LSN {through} are missing (next available frame is LSN {}); a checkpoint truncated them — take a fresh full backup",
                    first.0
                ));
            }
            (wal_data[first.1..last.2].to_vec(), first.1 as u64, last.0)
        }
        _ => (Vec::new(), wal_data.len() as u64, through),
    };
    std::fs::write(backup_dir.join("wal-incremental.log"), &segment).map_err(|e| e.to_string())?;
    let mut copied = vec!["wal-incremental.log".to_string()];
    for name in ["users.vazi", "tokens.vazi", "audit.log"] {
        let src = data_dir.join(name);
        if src.exists() {
            std::fs::copy(&src, backup_dir.join(name)).map_err(|e| e.to_string())?;
            copied.push(name.to_string());
        }
    }
    let database = base_manifest
        .get("database")
        .cloned()
        .unwrap_or_else(|| "?".into());
    let stored = if encrypt {
        let pass = backup_passphrase().ok_or("--encrypt needs VAZI_BACKUP_PASSPHRASE set")?;
        seal_backup_files(backup_dir, &copied, &pass)?
    } else {
        copied
    };
    let manifest = format!(
        "format=vazi-backup-v1\ntype=incremental\ncreated_at_micros={}\ndatabase={database}\nbase_lsn={through}\nthrough_lsn={new_through}\nwal_offset_start={wal_offset_start}\nencrypted={}\nvazi_version={}\nfiles={}\n",
        now_micros(),
        encrypt,
        env!("CARGO_PKG_VERSION"),
        stored.join(",")
    );
    std::fs::write(backup_dir.join("manifest.txt"), manifest).map_err(|e| e.to_string())?;
    let mut summed = stored.clone();
    summed.push("manifest.txt".into());
    write_checksums(backup_dir, &summed)?;
    audit(
        data_dir,
        "backup",
        "create-incremental",
        "success",
        &format!(
            "base_lsn={through} through_lsn={new_through} dest={}",
            backup_dir.display()
        ),
    );
    println!(
        "incremental backup created at {} base_lsn={through} through_lsn={new_through} wal_bytes={} encrypted={encrypt} (incrementals carry no blobs or cold tier; both come from the full base backup)",
        backup_dir.display(),
        segment.len()
    );
    Ok(())
}

/// Hot backup client: asks the running server (admin token in
/// VAZI_TOKEN) to snapshot itself consistently into `dest`.
fn backup_hot(dest: &Path, host: &str, http_port: u16, encrypt: bool) -> CmdResult {
    use std::io::{Read as _, Write as _};
    let token = std::env::var("VAZI_TOKEN")
        .map_err(|_| "hot backup needs an admin API token in VAZI_TOKEN".to_string())?;
    let dest_abs = if dest.is_absolute() {
        dest.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|e| e.to_string())?
            .join(dest)
    };
    let body = format!(
        "{{\"dest\":\"{}\",\"encrypt\":{}}}",
        dest_abs
            .display()
            .to_string()
            .replace('\\', "\\\\")
            .replace('"', "\\\""),
        encrypt
    );
    let mut stream = std::net::TcpStream::connect((host, http_port))
        .map_err(|e| format!("cannot connect to server http://{host}:{http_port}: {e}"))?;
    let request = format!(
        "POST /v1/admin/backup HTTP/1.1\r\nHost: {host}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream
        .write_all(request.as_bytes())
        .map_err(|e| e.to_string())?;
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .map_err(|e| e.to_string())?;
    let status = response.lines().next().unwrap_or("").to_string();
    let payload = response.split("\r\n\r\n").nth(1).unwrap_or("");
    if !status.contains(" 200") && !status.contains(" 201") {
        return Err(format!("hot backup failed: {status} {payload}"));
    }
    println!("hot backup created by server: {payload}");
    Ok(())
}

fn backup_create(data_dir: &Path, backup_dir: &Path, encrypt: bool) -> CmdResult {
    if !data_dir.join("data.vazi").exists() {
        return Err(format!(
            "no VAZI database at {} (data.vazi missing)",
            data_dir.display()
        ));
    }
    if backup_dir.exists()
        && std::fs::read_dir(backup_dir)
            .map(|mut d| d.next().is_some())
            .unwrap_or(false)
    {
        return Err(format!(
            "backup destination {} already exists and is not empty",
            backup_dir.display()
        ));
    }
    std::fs::create_dir_all(backup_dir).map_err(|e| e.to_string())?;

    // Checkpoint first: heap file then contains all committed work up to
    // base_lsn, and the WAL restarts empty above it.
    let db = vazi_sql::VaziDb::open(data_dir).map_err(|e| e.to_string())?;
    let logical = logical_export(&db)?;
    let schema = schema_export(&db);
    let revision = db
        .active_schema_revision()
        .map(|r| r.id.0.to_string())
        .unwrap_or_else(|| "-".into());
    db.checkpoint().map_err(|e| e.to_string())?;
    let base_lsn = db.engine().current_lsn();
    let database = db.database_name().to_string();
    drop(db);

    audit(
        data_dir,
        "backup",
        "create",
        "success",
        &format!("base_lsn={base_lsn} dest={}", backup_dir.display()),
    );

    let mut copied: Vec<String> = Vec::new();
    for name in [
        "data.vazi",
        "wal.log",
        "users.vazi",
        "tokens.vazi",
        "audit.log",
    ] {
        let src = data_dir.join(name);
        if src.exists() {
            std::fs::copy(&src, backup_dir.join(name)).map_err(|e| format!("copy {name}: {e}"))?;
            copied.push(name.to_string());
        }
    }
    std::fs::write(backup_dir.join("logical.sql"), &logical).map_err(|e| e.to_string())?;
    std::fs::write(backup_dir.join("schema.sql"), &schema).map_err(|e| e.to_string())?;
    copied.push("logical.sql".into());
    copied.push("schema.sql".into());

    // Committed streaming blobs (pairs only; uploads/ excluded and
    // incomplete half-pairs reported, never silently archived).
    // Listed in files= with backup-relative paths, so SHA256SUMS
    // and --encrypt cover them like every other payload file.
    let blobs =
        vazi_server::blob::copy_committed_pairs(&data_dir.join("blobs"), &backup_dir.join("blobs"))
            .map_err(|e| format!("copy blobs: {e}"))?;
    if blobs.skipped_incomplete > 0 {
        eprintln!(
            "WARNING: {} incomplete blob pair(s) in {} were excluded from the backup (crash mid-commit, or a server is still running against this data dir)",
            blobs.skipped_incomplete,
            data_dir.join("blobs").display()
        );
    }
    copied.extend(blobs.files.iter().cloned());

    // Cold tier: demoted records exist ONLY in cold/ segments +
    // manifest, so an offline backup that copies just the heap
    // silently loses them on restore. Listed in files= with
    // backup-relative paths, so SHA256SUMS and --encrypt cover
    // them like every other payload file.
    let (cold_files, cold_bytes) =
        copy_cold_tier(data_dir, backup_dir).map_err(|e| format!("copy cold tier: {e}"))?;
    copied.extend(cold_files.iter().cloned());

    let stored = if encrypt {
        let pass = backup_passphrase().ok_or("--encrypt needs VAZI_BACKUP_PASSPHRASE set")?;
        seal_backup_files(backup_dir, &copied, &pass)?
    } else {
        copied
    };
    let manifest = format!(
        "format=vazi-backup-v1\ntype=full\ncreated_at_micros={}\ndatabase={database}\nbase_lsn={base_lsn}\nthrough_lsn={base_lsn}\nschema_revision={revision}\nencrypted={encrypt}\nvazi_version={}\nblobs={},{}\ncold={},{}\nfiles={}\n",
        now_micros(),
        env!("CARGO_PKG_VERSION"),
        blobs.count,
        blobs.bytes,
        cold_files.len(),
        cold_bytes,
        stored.join(",")
    );
    std::fs::write(backup_dir.join("manifest.txt"), manifest).map_err(|e| e.to_string())?;
    let mut summed = stored.clone();
    summed.push("manifest.txt".into());
    write_checksums(backup_dir, &summed)?;
    println!(
        "backup created at {} base_lsn={base_lsn} schema_revision={revision} encrypted={encrypt} blobs={} blob_bytes={} cold_files={} cold_bytes={} files={}",
        backup_dir.display(),
        blobs.count,
        blobs.bytes,
        cold_files.len(),
        cold_bytes,
        stored.join(",")
    );
    Ok(())
}

fn backup_list(root: &Path) -> CmdResult {
    let mut found = 0;
    let mut entries: Vec<PathBuf> = Vec::new();
    if root.join("manifest.txt").exists() {
        entries.push(root.to_path_buf());
    }
    if let Ok(read) = std::fs::read_dir(root) {
        for entry in read.flatten() {
            let path = entry.path();
            if path.is_dir() && path.join("manifest.txt").exists() {
                entries.push(path);
            }
        }
    }
    entries.sort();
    for path in entries {
        if let Ok(manifest) = read_manifest(&path) {
            found += 1;
            println!(
                "{} database={} base_lsn={} schema_revision={} blobs={} cold={} created_at_micros={}",
                path.display(),
                manifest.get("database").map(|s| s.as_str()).unwrap_or("?"),
                manifest.get("base_lsn").map(|s| s.as_str()).unwrap_or("?"),
                manifest
                    .get("schema_revision")
                    .map(|s| s.as_str())
                    .unwrap_or("?"),
                manifest
                    .get("blobs")
                    .map(|s| s.as_str())
                    .unwrap_or("none(pre-blobs)"),
                manifest
                    .get("cold")
                    .map(|s| s.as_str())
                    .unwrap_or("none(pre-cold)"),
                manifest
                    .get("created_at_micros")
                    .map(|s| s.as_str())
                    .unwrap_or("?")
            );
        }
    }
    if found == 0 {
        println!("no VAZI backups under {}", root.display());
    }
    Ok(())
}

fn backup_verify(backup_dir: &Path) -> CmdResult {
    let manifest = verify_checksums(backup_dir)?;
    if manifest.get("type").map(|v| v.as_str()) == Some("incremental") {
        // An incremental alone cannot be query-proved; verify checksums
        // + decryptability + WAL segment parse instead.
        let (materialized, owned) = materialize_backup(backup_dir, &manifest)?;
        let segment = materialized.join("wal-incremental.log");
        let frames = std::fs::read(&segment).map(|d| d.len()).unwrap_or(0);
        if owned {
            let _ = std::fs::remove_dir_all(&materialized);
        }
        println!(
            "incremental backup OK {} base_lsn={} through_lsn={} wal_segment_bytes={frames} checksums verified (restore with its full backup to query-prove; incrementals carry no blobs or cold tier)",
            backup_dir.display(),
            manifest.get("base_lsn").map(|v| v.as_str()).unwrap_or("?"),
            manifest.get("through_lsn").map(|v| v.as_str()).unwrap_or("?"),
        );
        return Ok(());
    }
    let (materialized, owned) = materialize_backup(backup_dir, &manifest)?;
    // Blob pairs: completeness + CRC vs metadata + manifest totals.
    // A pre-blobs backup warns explicitly instead of passing silently.
    let blob_metas = match verify_backup_blobs(&materialized, &manifest) {
        Ok(metas) => metas,
        Err(e) => {
            if owned {
                let _ = std::fs::remove_dir_all(&materialized);
            }
            return Err(e);
        }
    };
    if blob_metas.is_none() {
        eprintln!("{OLD_BACKUP_NO_BLOBS_WARNING}");
    }
    // Cold tier: listed files must be exactly the ones present
    // (count/bytes vs the cold= line); a legacy unlisted cold/
    // warns explicitly instead of passing silently.
    let cold = match verify_backup_cold(&materialized, &manifest) {
        Ok(cold) => cold,
        Err(e) => {
            if owned {
                let _ = std::fs::remove_dir_all(&materialized);
            }
            return Err(e);
        }
    };
    if cold.legacy_unlisted {
        eprintln!("{LEGACY_COLD_WARNING}");
    }
    // Query proof on a throwaway copy so verification never mutates the backup.
    let tmp = std::env::temp_dir().join(format!(
        "vazi-backup-verify-{}-{}",
        std::process::id(),
        now_micros()
    ));
    std::fs::create_dir_all(&tmp).map_err(|e| e.to_string())?;
    let result = (|| -> Result<Vec<(String, u64)>, String> {
        for name in ["data.vazi", "wal.log"] {
            let src = materialized.join(name);
            if src.exists() {
                std::fs::copy(&src, tmp.join(name)).map_err(|e| e.to_string())?;
            }
        }
        // Cold segments ride along: demoted records exist only
        // there, so a heap-only proof copy would under-count (or
        // fail to read) exactly the rows the backup must preserve.
        for name in &cold.files {
            let src = safe_join(&materialized, name)?;
            let dst = safe_join(&tmp, name)?;
            if let Some(parent) = dst.parent() {
                std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
            }
            std::fs::copy(&src, &dst).map_err(|e| format!("copy {name}: {e}"))?;
        }
        query_proof(&tmp)
    })();
    let _ = std::fs::remove_dir_all(&tmp);
    if owned {
        let _ = std::fs::remove_dir_all(&materialized);
    }
    let counts = result?;
    let blob_summary = match &blob_metas {
        Some(metas) => format!(
            "blobs={} blob_bytes={} (pairs complete, CRC verified)",
            metas.len(),
            metas.iter().map(|m| m.size).sum::<u64>()
        ),
        None => "blobs=none (pre-blobs backup, see warning)".to_string(),
    };
    println!(
        "backup OK {} base_lsn={} checksums verified, {blob_summary}, cold_files={} cold_bytes={}, restored-copy query proof:",
        backup_dir.display(),
        manifest.get("base_lsn").map(|s| s.as_str()).unwrap_or("?"),
        cold.files.len(),
        cold.bytes
    );
    for (table, count) in counts {
        println!("  {table}: {count} row(s)");
    }
    Ok(())
}

/// Install archived WAL frames into `<dest>/wal.log` for PITR:
/// frames with `lsn <= target_lsn` (all frames when no target),
/// returning the highest LSN installed.
///
/// - Plaintext archives: several `--wal-archive` files are merged
///   and deduplicated by LSN (continuous-archiving snapshots of one
///   segment overlap; segments from before/after a checkpoint
///   chain in LSN order). The same LSN with different bytes in two
///   archives is corruption and fails.
/// - Encrypted archives: frames are AEAD-bound to their byte
///   offset, so archives can only be combined when they are
///   snapshots of the same segment (one a byte-prefix of another;
///   the longest wins). Different segments cannot be chained into
///   one WAL — restore from a base backup taken after the
///   checkpoint instead. Filtering to a target LSN needs the key
///   (`VAZI_ENCRYPTION_PASSPHRASE`/`VAZI_ENCRYPTION_KEY_HEX`, as for
///   opening the restored database); without a target and without
///   a key the archive is installed verbatim and recovery discards
///   any torn tail.
/// - A gap between `chain_through` (base/incremental state) and the
///   first archived frame that would be applied means a checkpoint
///   truncated the intervening frames: refuse rather than restore
///   a state silently missing transactions.
fn install_wal_archives(
    dest: &Path,
    archives: &[PathBuf],
    target_lsn: Option<u64>,
    chain_through: u64,
) -> Result<u64, String> {
    let target = target_lsn.unwrap_or(u64::MAX);
    let mut blobs: Vec<(PathBuf, Vec<u8>)> = Vec::new();
    for archive in archives {
        let data = std::fs::read(archive)
            .map_err(|e| format!("cannot read WAL archive {}: {e}", archive.display()))?;
        // Verify sidecar checksum when present.
        let sidecar = PathBuf::from(format!("{}.sha256", archive.display()));
        if let Ok(text) = std::fs::read_to_string(&sidecar) {
            if let Some((expected, _)) = text.trim().split_once("  ") {
                if sha256_hex(&data) != expected {
                    return Err(format!(
                        "WAL archive {} checksum mismatch (corrupt archive)",
                        archive.display()
                    ));
                }
            }
        }
        blobs.push((archive.clone(), data));
    }
    let encrypted = |data: &[u8]| data.len() >= 16 && &data[..16] == vazi_wal::ENC_WAL_HEADER;
    let any_encrypted = blobs.iter().any(|(_, data)| encrypted(data));
    let any_plain = blobs
        .iter()
        .any(|(_, data)| !encrypted(data) && !data.is_empty());
    if any_encrypted && any_plain {
        return Err(
            "WAL archives mix encrypted and plaintext segments; they cannot come from one database state"
                .into(),
        );
    }
    let mut applied_through = chain_through;
    if any_encrypted {
        // Same-segment snapshots only: keep the longest blob, and
        // require every other to be its byte-prefix.
        blobs.sort_by_key(|(_, data)| data.len());
        let (longest_path, longest) = blobs.last().unwrap().clone();
        for (path, data) in &blobs[..blobs.len() - 1] {
            if !longest.starts_with(data) {
                return Err(format!(
                    "encrypted WAL archives {} and {} are different segments (a checkpoint intervened); \
                     encrypted frames are bound to their byte offset and cannot be chained — \
                     restore from a base backup taken after that checkpoint, or pass a single --wal-archive",
                    path.display(),
                    longest_path.display()
                ));
            }
        }
        let key = db_encryption_key(dest);
        let installed = match (&key, target_lsn) {
            (Ok(Some(key)), _) => {
                let frames =
                    vazi_wal::frames_in_snapshot(&longest, Some(key)).map_err(|e| e.to_string())?;
                check_archive_gap(&frames, target, chain_through)?;
                let mut out = vazi_wal::ENC_WAL_HEADER.to_vec();
                for (lsn, start, end) in &frames {
                    if *lsn <= target {
                        // Frames are a contiguous prefix in LSN
                        // order, so original offsets are preserved.
                        out.extend_from_slice(&longest[*start..*end]);
                        applied_through = applied_through.max(*lsn);
                    }
                }
                out
            }
            (_, Some(_)) => {
                return Err(
                    "PITR to a target LSN from an encrypted WAL archive needs the key: \
                     set VAZI_ENCRYPTION_PASSPHRASE or VAZI_ENCRYPTION_KEY_HEX"
                        .into(),
                );
            }
            _ => longest.clone(),
        };
        std::fs::write(dest.join("wal.log"), &installed).map_err(|e| e.to_string())?;
        return Ok(applied_through);
    }
    // Plaintext: merge + dedup by LSN.
    let mut by_lsn: std::collections::BTreeMap<u64, Vec<u8>> = std::collections::BTreeMap::new();
    for (path, data) in &blobs {
        let frames = vazi_wal::frames_in_snapshot(data, None).map_err(|e| e.to_string())?;
        for (lsn, start, end) in frames {
            let frame = data[start..end].to_vec();
            match by_lsn.get(&lsn) {
                Some(existing) if *existing != frame => {
                    return Err(format!(
                        "WAL archive {} has different bytes for LSN {lsn} than another archive (corrupt or mixed databases)",
                        path.display()
                    ));
                }
                Some(_) => {}
                None => {
                    by_lsn.insert(lsn, frame);
                }
            }
        }
    }
    let frames: Vec<(u64, usize, usize)> = by_lsn.keys().map(|lsn| (*lsn, 0, 0)).collect();
    check_archive_gap(&frames, target, chain_through)?;
    let mut out = Vec::new();
    for (lsn, frame) in &by_lsn {
        if *lsn <= target {
            out.extend_from_slice(frame);
            applied_through = applied_through.max(*lsn);
        }
    }
    std::fs::write(dest.join("wal.log"), &out).map_err(|e| e.to_string())?;
    Ok(applied_through)
}

/// Refuse PITR when the first frame that would be applied starts
/// after `chain_through + 1`: the intervening frames are missing
/// (checkpointed away before archiving), so the restored state
/// would silently miss committed transactions.
fn check_archive_gap(
    frames: &[(u64, usize, usize)],
    target: u64,
    chain_through: u64,
) -> Result<(), String> {
    if let Some(first_applied) = frames
        .iter()
        .map(|(lsn, _, _)| *lsn)
        .filter(|lsn| *lsn > chain_through && *lsn <= target)
        .min()
    {
        if first_applied > chain_through + 1 {
            return Err(format!(
                "WAL archive gap: restored state is at LSN {chain_through} but the first archived frame is LSN {first_applied}; \
                 frames {}..{} were checkpointed away before archiving — take a fresh base backup after the checkpoint, \
                 or archive continuously (wal_archive_dir) so no segment is missed",
                chain_through + 1,
                first_applied - 1
            ));
        }
    }
    Ok(())
}

fn archive_wal(data_dir: &Path, archive_dir: &Path) -> CmdResult {
    let wal_path = data_dir.join("wal.log");
    let data =
        std::fs::read(&wal_path).map_err(|_| format!("no wal.log in {}", data_dir.display()))?;
    let key = db_encryption_key(data_dir)?;
    // Only complete, verified frames are archived: a torn or
    // partially-appended tail frame is cut, never copied.
    let snapshot = vazi_wal::snapshot_range(&data, key.as_ref())
        .map_err(|e| e.to_string())?
        .ok_or("WAL is empty (nothing since the last checkpoint/backup to archive)")?;
    let (first, last) = (snapshot.first_lsn, snapshot.last_lsn);
    let data = &data[..snapshot.valid_len];
    std::fs::create_dir_all(archive_dir).map_err(|e| e.to_string())?;
    let name = format!("wal-{first}-{last}.log");
    let dest = archive_dir.join(&name);
    std::fs::write(&dest, data).map_err(|e| e.to_string())?;
    std::fs::write(
        archive_dir.join(format!("{name}.sha256")),
        format!("{}  {}\n", sha256_hex(data), name),
    )
    .map_err(|e| e.to_string())?;
    audit(
        data_dir,
        "backup",
        "archive-wal",
        "success",
        &format!("lsn_range={first}-{last} file={}", dest.display()),
    );
    println!(
        "WAL archived {} lsn_range={first}-{last} bytes={}",
        dest.display(),
        data.len()
    );
    Ok(())
}

fn backup_restore(
    backup_dir: &Path,
    dest: &Path,
    wal_archives: &[PathBuf],
    target_lsn: Option<u64>,
    force: bool,
    incrementals: &[PathBuf],
) -> CmdResult {
    // Format/version gate + checksums run before anything is copied.
    let manifest = verify_checksums(backup_dir)?;
    if manifest.get("type").map(|v| v.as_str()) == Some("incremental") {
        return Err(
            "this is an incremental backup; restore its full backup first and pass this directory with --incremental"
                .into(),
        );
    }
    let (materialized, owned) = materialize_backup(backup_dir, &manifest)?;
    let result = (|| -> CmdResult {
        // Blob pairs verified (completeness + CRC + manifest totals)
        // before the destination is touched at all.
        let blob_metas = verify_backup_blobs(&materialized, &manifest)?;
        if blob_metas.is_none() {
            eprintln!("{OLD_BACKUP_NO_BLOBS_WARNING}");
        }
        // Cold tier verified the same way (listed == present,
        // count/bytes vs cold=) before the destination is touched.
        let cold = verify_backup_cold(&materialized, &manifest)?;
        if cold.legacy_unlisted {
            eprintln!("{LEGACY_COLD_WARNING}");
        }
        backup_restore_inner(
            &materialized,
            &manifest,
            dest,
            wal_archives,
            target_lsn,
            force,
            incrementals,
            backup_dir,
            blob_metas.as_deref(),
            &cold,
        )
    })();
    if owned {
        let _ = std::fs::remove_dir_all(&materialized);
    }
    result
}

/// Unique sibling path next to `dest` (same filesystem, so the
/// final rename is atomic): `.<name>.<kind>-<pid>-<micros>`.
fn staging_sibling(dest: &Path, kind: &str) -> PathBuf {
    let name = dest
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "vazi-data".into());
    let parent = dest.parent().filter(|p| !p.as_os_str().is_empty());
    let sibling = format!(".{name}.{kind}-{}-{}", std::process::id(), now_micros());
    match parent {
        Some(parent) => parent.join(sibling),
        None => PathBuf::from(sibling),
    }
}

/// Swap a fully-built staging directory into `dest`. An existing
/// non-empty destination (only reachable with `--force`) is first
/// renamed aside and removed only after the staging directory is
/// in place; if the swap rename fails, the old destination is
/// renamed back best-effort.
fn swap_into_place(staging: &Path, dest: &Path) -> Result<(), String> {
    if !dest.exists() {
        return std::fs::rename(staging, dest)
            .map_err(|e| format!("move restored data into {}: {e}", dest.display()));
    }
    let empty_dir = dest.is_dir()
        && std::fs::read_dir(dest)
            .map(|mut d| d.next().is_none())
            .unwrap_or(false);
    if empty_dir {
        std::fs::remove_dir(dest).map_err(|e| e.to_string())?;
        return std::fs::rename(staging, dest)
            .map_err(|e| format!("move restored data into {}: {e}", dest.display()));
    }
    let trash = staging_sibling(dest, "vazi-restore-old");
    std::fs::rename(dest, &trash)
        .map_err(|e| format!("move existing {} aside: {e}", dest.display()))?;
    match std::fs::rename(staging, dest) {
        Ok(()) => {
            if trash.is_dir() {
                let _ = std::fs::remove_dir_all(&trash);
            } else {
                let _ = std::fs::remove_file(&trash);
            }
            Ok(())
        }
        Err(e) => {
            let _ = std::fs::rename(&trash, dest);
            Err(format!(
                "move restored data into {}: {e} (previous destination restored)",
                dest.display()
            ))
        }
    }
}

/// Install verified blob pairs from the materialized backup into
/// `<staging>/blobs/`. With a PITR target, blobs stamped with a
/// `commit_lsn` after the target are excluded (they did not exist
/// yet); unstamped blobs are kept and counted for the warning —
/// their position on the LSN timeline is unknown.
fn install_backup_blobs(
    materialized: &Path,
    staging: &Path,
    metas: &[vazi_server::blob::BlobMeta],
    target_lsn: Option<u64>,
    notes: &mut Vec<String>,
) -> Result<(), String> {
    let mut installed = 0usize;
    let mut installed_bytes = 0u64;
    let mut excluded_newer = 0usize;
    let mut kept_unstamped = 0usize;
    for meta in metas {
        if let (Some(target), Some(commit_lsn)) = (target_lsn, meta.commit_lsn) {
            if commit_lsn > target {
                excluded_newer += 1;
                continue;
            }
        }
        if target_lsn.is_some() && meta.commit_lsn.is_none() {
            kept_unstamped += 1;
        }
        let dest_blobs = staging.join("blobs");
        std::fs::create_dir_all(&dest_blobs).map_err(|e| e.to_string())?;
        for suffix in ["blob", "meta.json"] {
            let name = format!("{}.{suffix}", meta.id);
            // meta.id comes from the backup's metadata file.
            let src = safe_join(&materialized.join("blobs"), &name)?;
            let dst = safe_join(&dest_blobs, &name)?;
            std::fs::copy(&src, &dst).map_err(|e| format!("copy blob {name}: {e}"))?;
        }
        installed += 1;
        installed_bytes += meta.size;
    }
    notes.push(format!(
        "blobs restored: {installed} ({installed_bytes} bytes)"
    ));
    if excluded_newer > 0 {
        notes.push(format!(
            "blobs excluded by --target-lsn: {excluded_newer} (committed after the target LSN)"
        ));
    }
    if kept_unstamped > 0 {
        notes.push(format!(
            "WARNING: {kept_unstamped} blob(s) have no commit_lsn stamp (committed before stamping existed) and were kept; whether they existed at the target LSN is unknown"
        ));
    }
    Ok(())
}

/// Install the verified cold tier from the materialized backup
/// into `<staging>/cold/`, so demoted records (which exist only
/// in these segments) actually come back on restore. Paths come
/// from the manifest, so both sides go through `safe_join`.
fn install_backup_cold(
    materialized: &Path,
    staging: &Path,
    cold: &ColdBackup,
    notes: &mut Vec<String>,
) -> Result<(), String> {
    if cold.files.is_empty() {
        return Ok(());
    }
    std::fs::create_dir_all(staging.join("cold")).map_err(|e| e.to_string())?;
    for name in &cold.files {
        let src = safe_join(materialized, name)?;
        let dst = safe_join(staging, name)?;
        std::fs::copy(&src, &dst).map_err(|e| format!("copy {name}: {e}"))?;
    }
    notes.push(format!(
        "cold tier restored: {} file(s) ({} bytes){}",
        cold.files.len(),
        cold.bytes,
        if cold.legacy_unlisted {
            " (legacy unlisted cold/, see warning)"
        } else {
            ""
        }
    ));
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn backup_restore_inner(
    materialized: &Path,
    manifest: &HashMap<String, String>,
    dest: &Path,
    wal_archives: &[PathBuf],
    target_lsn: Option<u64>,
    force: bool,
    incrementals: &[PathBuf],
    backup_dir: &Path,
    blob_metas: Option<&[vazi_server::blob::BlobMeta]>,
    cold: &ColdBackup,
) -> CmdResult {
    let base_lsn: u64 = manifest
        .get("base_lsn")
        .and_then(|v| v.parse().ok())
        .ok_or("manifest has no valid base_lsn")?;
    if let Some(target) = target_lsn {
        if target < base_lsn {
            return Err(format!(
                "target LSN {target} is before the backup base LSN {base_lsn}: PITR cannot go before the base backup (no undo log)"
            ));
        }
    }
    // Never restore into (or over) the backup being read.
    if let (Ok(backup_abs), Ok(dest_abs)) = (
        std::fs::canonicalize(backup_dir),
        std::fs::canonicalize(dest),
    ) {
        if dest_abs == backup_abs || dest_abs.starts_with(&backup_abs) {
            return Err(format!(
                "destination {} is inside the backup {}; refusing",
                dest.display(),
                backup_dir.display()
            ));
        }
    }
    if dest.exists() && !force {
        let empty_dir = dest.is_dir()
            && std::fs::read_dir(dest)
                .map(|mut d| d.next().is_none())
                .unwrap_or(false);
        if !empty_dir {
            return Err(format!(
                "destination {} is not empty; pass --force to overwrite it",
                dest.display()
            ));
        }
    }
    if let Some(parent) = dest.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    // Build the restore in a staging sibling and swap it into
    // place only after every step (including the query proof)
    // succeeds: a failed restore never touches the destination.
    let staging = staging_sibling(dest, "vazi-restore-staging");
    if staging.exists() {
        return Err(format!(
            "staging path {} already exists; remove it and retry",
            staging.display()
        ));
    }
    std::fs::create_dir_all(&staging).map_err(|e| e.to_string())?;
    let built = restore_into_staging(
        materialized,
        manifest,
        &staging,
        wal_archives,
        target_lsn,
        incrementals,
        blob_metas,
        cold,
    );
    let (counts, applied_through, notes) = match built {
        Ok(done) => done,
        Err(e) => {
            let _ = std::fs::remove_dir_all(&staging);
            return Err(e);
        }
    };
    if let Err(e) = swap_into_place(&staging, dest) {
        let _ = std::fs::remove_dir_all(&staging);
        return Err(e);
    }
    audit(
        dest,
        "restore",
        "restore",
        "success",
        &format!(
            "from={} base_lsn={base_lsn} applied_through_lsn={applied_through}",
            backup_dir.display()
        ),
    );
    println!(
        "restored {} -> {} base_lsn={base_lsn} applied_through_lsn={applied_through}",
        backup_dir.display(),
        dest.display()
    );
    for note in &notes {
        println!("  {note}");
    }
    for (table, count) in counts {
        println!("  {table}: {count} row(s)");
    }
    Ok(())
}

/// (table row counts, applied-through LSN, operator notes)
type RestoreOutcome = (Vec<(String, u64)>, u64, Vec<String>);

/// Build the restored data directory inside `staging` (base files,
/// blobs, incremental chain, PITR WAL install, query proof +
/// checkpoint). Nothing outside `staging` is modified.
#[allow(clippy::too_many_arguments)]
fn restore_into_staging(
    materialized: &Path,
    manifest: &HashMap<String, String>,
    staging: &Path,
    wal_archives: &[PathBuf],
    target_lsn: Option<u64>,
    incrementals: &[PathBuf],
    blob_metas: Option<&[vazi_server::blob::BlobMeta]>,
    cold: &ColdBackup,
) -> Result<RestoreOutcome, String> {
    let mut notes: Vec<String> = Vec::new();
    for name in BACKUP_FILES {
        if *name == "logical.sql" || *name == "schema.sql" {
            continue; // exports stay in the backup, not the data dir
        }
        let src = materialized.join(name);
        if src.exists() {
            std::fs::copy(&src, staging.join(name)).map_err(|e| format!("copy {name}: {e}"))?;
        }
    }
    if let Some(metas) = blob_metas {
        install_backup_blobs(materialized, staging, metas, target_lsn, &mut notes)?;
    }
    install_backup_cold(materialized, staging, cold, &mut notes)?;
    if target_lsn.is_some() || !wal_archives.is_empty() || !incrementals.is_empty() {
        notes.push(
            "note: blobs and the cold tier are restored as of the full base backup (blobs filtered by commit_lsn when --target-lsn is given); blobs committed after the base backup are not in it, blobs deleted after the base backup reappear, and cold demotions/promotions after the base backup are not tracked — WAL archives/incrementals do not track blob or cold-tier changes"
                .to_string(),
        );
    }

    // Incremental chain: append each segment's WAL frames in order,
    // validating LSN continuity and (for encrypted WALs, whose frames
    // are AAD-bound to their byte offset) offset continuity.
    let mut chain_through = manifest_through_lsn(manifest)?;
    for inc_dir in incrementals {
        let inc_manifest = verify_checksums(inc_dir)?;
        if inc_manifest.get("type").map(|v| v.as_str()) != Some("incremental") {
            return Err(format!(
                "{} is not an incremental backup (manifest type != incremental)",
                inc_dir.display()
            ));
        }
        let inc_base: u64 = inc_manifest
            .get("base_lsn")
            .and_then(|v| v.parse().ok())
            .ok_or("incremental manifest has no base_lsn")?;
        if inc_base != chain_through {
            return Err(format!(
                "incremental chain broken: {} starts at LSN {inc_base} but the restored state is at LSN {chain_through}; apply incrementals in order without gaps",
                inc_dir.display()
            ));
        }
        let (inc_materialized, inc_owned) = materialize_backup(inc_dir, &inc_manifest)?;
        let apply = (|| -> Result<u64, String> {
            let segment = std::fs::read(inc_materialized.join("wal-incremental.log"))
                .map_err(|e| format!("read wal-incremental.log: {e}"))?;
            let dest_wal = staging.join("wal.log");
            let current_len = std::fs::metadata(&dest_wal).map(|m| m.len()).unwrap_or(0);
            if let Some(expected) = inc_manifest
                .get("wal_offset_start")
                .and_then(|v| v.parse::<u64>().ok())
            {
                if !segment.is_empty() && current_len != expected {
                    return Err(format!(
                        "incremental WAL offset mismatch: segment starts at byte {expected} in the source WAL but restored wal.log is {current_len} bytes (a checkpoint intervened?); refusing to append frames at the wrong offset"
                    ));
                }
            }
            if !segment.is_empty() {
                use std::io::Write as _;
                let mut wal = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&dest_wal)
                    .map_err(|e| e.to_string())?;
                wal.write_all(&segment).map_err(|e| e.to_string())?;
                wal.sync_all().map_err(|e| e.to_string())?;
            }
            for name in ["users.vazi", "tokens.vazi"] {
                let src = inc_materialized.join(name);
                if src.exists() {
                    std::fs::copy(&src, staging.join(name)).map_err(|e| e.to_string())?;
                }
            }
            manifest_through_lsn(&inc_manifest)
        })();
        if inc_owned {
            let _ = std::fs::remove_dir_all(&inc_materialized);
        }
        chain_through = apply?;
    }

    // PITR: replace wal.log with archived frames up to the target LSN.
    let mut applied_through = chain_through;
    if !wal_archives.is_empty() {
        applied_through = install_wal_archives(staging, wal_archives, target_lsn, chain_through)?;
    } else if target_lsn.is_some() {
        return Err(
            "--target-lsn needs --wal-archive (the backup WAL alone cannot reach past base_lsn)"
                .into(),
        );
    }

    // Open (recovery replays committed WAL <= target), checkpoint, prove.
    let counts = query_proof(staging)?;
    {
        let db = vazi_sql::VaziDb::open(staging).map_err(|e| e.to_string())?;
        db.checkpoint().map_err(|e| e.to_string())?;
    }
    Ok((counts, applied_through, notes))
}
fn backup_command(args: &[String]) -> CmdResult {
    match args {
        [cmd, data_dir, backup_dir, rest @ ..] if cmd == "create" => {
            let encrypt = rest.iter().any(|a| a == "--encrypt");
            if rest.iter().any(|a| a != "--encrypt") {
                return Err(format!("usage:\n  {HELP}"));
            }
            backup_create(Path::new(data_dir), Path::new(backup_dir), encrypt)
        }
        [cmd, data_dir, backup_dir, rest @ ..] if cmd == "incremental" => {
            let mut base: Option<PathBuf> = None;
            let mut encrypt = false;
            let mut i = 0;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--base" => {
                        base = Some(PathBuf::from(
                            rest.get(i + 1).ok_or("--base needs a backup directory")?,
                        ));
                        i += 2;
                    }
                    "--encrypt" => {
                        encrypt = true;
                        i += 1;
                    }
                    other => return Err(format!("unknown incremental flag {other}")),
                }
            }
            let base = base.ok_or("backup incremental needs --base <previous-backup-dir>")?;
            backup_incremental(Path::new(data_dir), Path::new(backup_dir), &base, encrypt)
        }
        [cmd, backup_dir, rest @ ..] if cmd == "hot" => {
            let mut host = "127.0.0.1".to_string();
            let mut http_port: u16 = 7655;
            let mut encrypt = false;
            let mut i = 0;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--host" => {
                        host = rest.get(i + 1).ok_or("--host needs a value")?.clone();
                        i += 2;
                    }
                    "--http-port" => {
                        http_port = rest
                            .get(i + 1)
                            .and_then(|v| v.parse().ok())
                            .ok_or("--http-port needs a number")?;
                        i += 2;
                    }
                    "--encrypt" => {
                        encrypt = true;
                        i += 1;
                    }
                    other => return Err(format!("unknown hot flag {other}")),
                }
            }
            backup_hot(Path::new(backup_dir), &host, http_port, encrypt)
        }
        [cmd, root] if cmd == "list" => backup_list(Path::new(root)),
        [cmd, backup_dir] if cmd == "verify" => backup_verify(Path::new(backup_dir)),
        [cmd, data_dir, archive_dir] if cmd == "archive-wal" => {
            archive_wal(Path::new(data_dir), Path::new(archive_dir))
        }
        [cmd, data_dir, out, rest @ ..] if cmd == "export" => {
            let schema_only = rest.iter().any(|a| a == "--schema-only");
            let db = vazi_sql::VaziDb::open(Path::new(data_dir)).map_err(|e| e.to_string())?;
            let text = if schema_only {
                schema_export(&db)
            } else {
                logical_export(&db)?
            };
            std::fs::write(out, &text).map_err(|e| e.to_string())?;
            audit(
                Path::new(data_dir),
                "backup",
                if schema_only {
                    "export-schema"
                } else {
                    "export-logical"
                },
                "success",
                &format!("out={out} bytes={}", text.len()),
            );
            println!("exported {} bytes -> {out}", text.len());
            Ok(())
        }
        [cmd, backup_dir, dest, rest @ ..] if cmd == "restore" => {
            let mut wal_archives: Vec<PathBuf> = Vec::new();
            let mut target_lsn: Option<u64> = None;
            let mut force = false;
            let mut incrementals: Vec<PathBuf> = Vec::new();
            let mut i = 0;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--wal-archive" => {
                        wal_archives.push(PathBuf::from(
                            rest.get(i + 1).ok_or("--wal-archive needs a file")?,
                        ));
                        i += 2;
                    }
                    "--target-lsn" => {
                        target_lsn = Some(
                            rest.get(i + 1)
                                .and_then(|v| v.parse().ok())
                                .ok_or("--target-lsn needs a number")?,
                        );
                        i += 2;
                    }
                    "--force" => {
                        force = true;
                        i += 1;
                    }
                    "--incremental" => {
                        incrementals.push(PathBuf::from(
                            rest.get(i + 1)
                                .ok_or("--incremental needs a backup directory")?,
                        ));
                        i += 2;
                    }
                    other => return Err(format!("unknown restore flag {other}")),
                }
            }
            backup_restore(
                Path::new(backup_dir),
                Path::new(dest),
                &wal_archives,
                target_lsn,
                force,
                &incrementals,
            )
        }
        _ => Err(format!("usage:\n  {HELP}")),
    }
}

fn audit_command(args: &[String]) -> CmdResult {
    match args {
        [cmd, dir, rest @ ..] if cmd == "list" => {
            let mut limit = 100usize;
            let mut category: Option<String> = None;
            let mut i = 0;
            while i < rest.len() {
                match rest[i].as_str() {
                    "--limit" => {
                        limit = rest
                            .get(i + 1)
                            .and_then(|v| v.parse().ok())
                            .ok_or("--limit needs a number")?;
                        i += 2;
                    }
                    "--category" => {
                        category = Some(rest.get(i + 1).ok_or("--category needs a value")?.clone());
                        i += 2;
                    }
                    other => return Err(format!("unknown audit flag {other}")),
                }
            }
            if let Some(cat) = &category {
                if !matches!(
                    cat.as_str(),
                    "auth" | "permission" | "schema" | "migration" | "backup" | "restore" | "admin"
                ) {
                    return Err(vazi_core::audit::invalid_category(cat).to_string());
                }
            }
            let events = vazi_core::audit::read(Path::new(dir), category.as_deref(), limit)
                .map_err(|e| e.to_string())?;
            if events.is_empty() {
                println!("no audit events in {dir}");
            }
            for event in events {
                println!("{}", event.describe());
            }
            Ok(())
        }
        _ => Err(format!("usage:\n  {HELP}")),
    }
}

// ---------------------------------------------------------------------------
// Phase B: database create/list/encrypt/decrypt + diagnostics
// ---------------------------------------------------------------------------

/// Pid of a server that a pidfile claims is running on `dir`
/// (`vazi-server.pid` is what `vazi server start` writes; `vazi.pid`
/// is the legacy name older tooling checked). Diagnostic pre-check
/// only — the data-directory flock is the authoritative guard, and
/// it also covers servers started without a pidfile.
fn running_server_pid(dir: &Path) -> Option<String> {
    for name in ["vazi-server.pid", "vazi.pid"] {
        if let Ok(text) = std::fs::read_to_string(dir.join(name)) {
            let info: HashMap<String, String> = text
                .lines()
                .filter_map(|line| line.split_once('='))
                .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
                .collect();
            // pid <= 1 or a reused pid belonging to another program
            // is not a running server.
            if let Ok(pid) = crate::parse_pidfile_pid(&info) {
                if crate::pid_identity_ok(&info, pid) {
                    return Some(pid.to_string());
                }
            }
        }
    }
    None
}

fn refuse_if_server_running(dir: &Path, action: &str) -> Result<(), String> {
    if let Some(pid) = running_server_pid(dir) {
        return Err(format!(
            "server pid {pid} appears to be running on {}; stop it before {action} \
             (if that pid is stale/reused, remove the pidfile in the data directory)",
            dir.display()
        ));
    }
    Ok(())
}

/// Encryption key from one env-var pair. Both set is refused: for
/// key rotation, silently preferring one could rotate to (or from)
/// a key the operator did not intend.
fn encryption_from_env_pair(
    passphrase_var: &str,
    key_hex_var: &str,
) -> Result<Option<vazi_storage::EncryptionKey>, String> {
    let passphrase = std::env::var(passphrase_var).ok().filter(|v| !v.is_empty());
    let key_hex = std::env::var(key_hex_var).ok().filter(|v| !v.is_empty());
    match (passphrase, key_hex) {
        (Some(_), Some(_)) => Err(format!(
            "both {passphrase_var} and {key_hex_var} are set; unset one so the intended key is unambiguous"
        )),
        (Some(pass), None) => Ok(Some(vazi_storage::EncryptionKey::Passphrase(pass))),
        (None, Some(hex)) => vazi_crypto::key_from_hex(&hex)
            .map(|key| Some(vazi_storage::EncryptionKey::RawKey(key)))
            .map_err(|e| format!("{key_hex_var}: {e}")),
        (None, None) => Ok(None),
    }
}

/// `vazi database rotate-key <data-dir>`: offline at-rest key
/// rotation. Old key from VAZI_ENCRYPTION_PASSPHRASE /
/// VAZI_ENCRYPTION_KEY_HEX, new key from
/// VAZI_NEW_ENCRYPTION_PASSPHRASE / VAZI_NEW_ENCRYPTION_KEY_HEX
/// (environment only, never argv/config). After the storage-level
/// rotation, reopen through the SQL layer with the new key and
/// count catalog tables/rows, and confirm the old key no longer
/// opens the database, before reporting success.
fn database_rotate_key(dir: &Path) -> Result<(), String> {
    if !dir.join("data.vazi").exists() {
        return Err(format!("no VAZI database at {}", dir.display()));
    }
    refuse_if_server_running(dir, "rotating the encryption key")?;
    let old = encryption_from_env_pair("VAZI_ENCRYPTION_PASSPHRASE", "VAZI_ENCRYPTION_KEY_HEX")?
        .ok_or("set the current key in VAZI_ENCRYPTION_PASSPHRASE or VAZI_ENCRYPTION_KEY_HEX")?;
    let new = encryption_from_env_pair(
        "VAZI_NEW_ENCRYPTION_PASSPHRASE",
        "VAZI_NEW_ENCRYPTION_KEY_HEX",
    )?
    .ok_or("set the new key in VAZI_NEW_ENCRYPTION_PASSPHRASE or VAZI_NEW_ENCRYPTION_KEY_HEX")?;
    let pages = vazi_storage::Database::rotate_key(dir, &old, &new).map_err(|e| e.to_string())?;
    // Catalog/data proof under the new key through the SQL layer.
    let counts = {
        let name = dir
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .filter(|n| !n.is_empty())
            .unwrap_or_else(|| "vazi".to_string());
        let db = vazi_sql::VaziDb::open_named_with_encryption(dir, &name, Some(new.clone()))
            .map_err(|e| format!("rotation done but reopening with the new key failed: {e}"))?;
        let catalog = db.catalog_snapshot();
        let mut session = db.session();
        let mut counts = Vec::new();
        for table in &catalog.tables {
            if table.active_columns().is_empty() {
                continue;
            }
            let result = session
                .execute(&format!("SELECT COUNT(*) FROM {}", table.name), &[])
                .map_err(|e| e.to_string())?;
            let count = match result.rows.first().and_then(|r| r.first()) {
                Some(Value::Int64(n)) => *n as u64,
                Some(Value::UInt64(n)) => *n,
                _ => 0,
            };
            counts.push((table.name.clone(), count));
        }
        counts
    };
    // The old key must be dead now (unless old and new are the same
    // raw key material, where rotation only re-sealed pages).
    let same_raw_key = match (&old, &new) {
        (vazi_storage::EncryptionKey::RawKey(a), vazi_storage::EncryptionKey::RawKey(b)) => {
            a.0 == b.0
        }
        _ => false,
    };
    if !same_raw_key {
        let name = dir
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .filter(|n| !n.is_empty())
            .unwrap_or_else(|| "vazi".to_string());
        if vazi_sql::VaziDb::open_named_with_encryption(dir, &name, Some(old.clone())).is_ok() {
            return Err(
                "rotation verification failed: the old key still opens the database".into(),
            );
        }
    }
    audit(
        dir,
        "admin",
        "rotate-key",
        "success",
        &format!("pages={pages} tables={}", counts.len()),
    );
    println!(
        "encryption key rotated at {} pages={pages} verified with new key (old key rejected):",
        dir.display()
    );
    for (table, count) in counts {
        println!("  {table}: {count} row(s)");
    }
    Ok(())
}

fn database_command(args: &[String]) -> Result<(), String> {
    let (sub, rest) = args
        .split_first()
        .ok_or("usage: vazi database create <root> <name> | list <root> | encrypt <data-dir> | decrypt <data-dir> | rotate-key <data-dir>")?;
    match sub.as_str() {
        "create" => {
            let root = Path::new(
                rest.first()
                    .ok_or("usage: vazi database create <root> <name>")?,
            );
            let name = rest
                .get(1)
                .ok_or("usage: vazi database create <root> <name>")?;
            if name.is_empty()
                || !name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
            {
                return Err(format!(
                    "invalid database name {name:?} (letters, digits, '-' and '_' only)"
                ));
            }
            let dir = root.join(name);
            if dir.join("data.vazi").exists() {
                return Err(format!(
                    "database {name} already exists at {}",
                    dir.display()
                ));
            }
            std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
            let db = vazi_sql::VaziDb::open_named(&dir, name).map_err(|e| e.to_string())?;
            db.checkpoint().map_err(|e| e.to_string())?;
            let encrypted = db.engine().is_encrypted();
            println!(
                "created database {name} at {} encrypted_at_rest={encrypted}",
                dir.display()
            );
            Ok(())
        }
        "list" => {
            let root = Path::new(rest.first().ok_or("usage: vazi database list <root>")?);
            let mut found = Vec::new();
            let entries = std::fs::read_dir(root)
                .map_err(|e| format!("cannot read {}: {e}", root.display()))?;
            for entry in entries.flatten() {
                let dir = entry.path();
                if dir.join("data.vazi").exists() {
                    let name = entry.file_name().to_string_lossy().to_string();
                    let wal = std::fs::metadata(dir.join("wal.log"))
                        .map(|m| m.len())
                        .unwrap_or(0);
                    found.push(format!(
                        "{name}\t{}\tbytes={}\twal_bytes={}\tencrypted_at_rest={}",
                        dir.display(),
                        vazi_core::disk::dir_bytes(&dir),
                        wal,
                        vazi_storage::is_encrypted(&dir)
                    ));
                }
            }
            found.sort();
            if found.is_empty() {
                println!("no databases under {}", root.display());
            } else {
                for line in found {
                    println!("{line}");
                }
            }
            Ok(())
        }
        "encrypt" | "decrypt" => {
            let dir = Path::new(
                rest.first()
                    .ok_or("usage: vazi database encrypt|decrypt <data-dir> (passphrase: VAZI_ENCRYPTION_PASSPHRASE or VAZI_ENCRYPTION_KEY_HEX; server must be stopped)")?,
            );
            let encryption = vazi_storage::DatabaseConfig::encryption_from_env()
                .map_err(|e| e.to_string())?
                .ok_or("set VAZI_ENCRYPTION_PASSPHRASE or VAZI_ENCRYPTION_KEY_HEX")?;
            // Refuse while a server pidfile says it is running
            // (the data-directory lock is the authoritative guard).
            refuse_if_server_running(dir, "converting encryption")?;
            if sub == "encrypt" {
                vazi_storage::Database::encrypt_existing(dir, &encryption)
                    .map_err(|e| e.to_string())?;
                println!(
                    "encrypted database at {} (ChaCha20-Poly1305 at rest)",
                    dir.display()
                );
            } else {
                vazi_storage::Database::decrypt_existing(dir, &encryption)
                    .map_err(|e| e.to_string())?;
                println!("decrypted database at {} to plaintext", dir.display());
            }
            Ok(())
        }
        "rotate-key" => {
            let dir = Path::new(rest.first().ok_or(
                "usage: vazi database rotate-key <data-dir> (old key: VAZI_ENCRYPTION_PASSPHRASE|VAZI_ENCRYPTION_KEY_HEX; new key: VAZI_NEW_ENCRYPTION_PASSPHRASE|VAZI_NEW_ENCRYPTION_KEY_HEX; server must be stopped)",
            )?);
            database_rotate_key(dir)
        }
        other => Err(format!(
            "unknown database command {other}; expected create|list|encrypt|decrypt|rotate-key"
        )),
    }
}

fn diagnostics_command(args: &[String]) -> Result<(), String> {
    let dir = Path::new(args.first().ok_or("usage: vazi diagnostics <data-dir>")?);
    if !dir.join("data.vazi").exists() {
        return Err(format!("no VAZI database at {}", dir.display()));
    }
    println!("diagnostics for {}", dir.display());
    println!("encrypted_at_rest={}", vazi_storage::is_encrypted(dir));
    if let Some(space) = vazi_core::disk::disk_space(dir) {
        println!(
            "disk_total_bytes={} disk_available_bytes={} disk_used_percent={}",
            space.total_bytes,
            space.available_bytes,
            space.used_percent()
        );
    } else {
        println!("disk_space=unavailable-on-this-platform");
    }
    println!("data_dir_bytes={}", vazi_core::disk::dir_bytes(dir));
    for name in [
        "data.vazi",
        "wal.log",
        "users.txt",
        "tokens.txt",
        "audit.log",
    ] {
        let size = std::fs::metadata(dir.join(name))
            .map(|m| m.len())
            .unwrap_or(0);
        println!("file {name} bytes={size}");
    }
    println!("tls_cert_present={}", dir.join("tls/cert.pem").exists());
    // WAL health (key-aware when encryption env is set).
    let wal_path = dir.join("wal.log");
    let key = db_encryption_key(dir).unwrap_or(None);
    match vazi_wal::frame_ranges(&wal_path, key.as_ref()) {
        Ok(frames) => {
            let last_lsn = frames.last().map(|f| f.0).unwrap_or(0);
            println!(
                "wal_frames={} wal_last_lsn={} wal_health={}",
                frames.len(),
                last_lsn,
                if std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0) > 64 * 1024 * 1024 {
                    "warn"
                } else {
                    "ok"
                }
            );
        }
        Err(e) => println!("wal_health=error detail={e}"),
    }
    // Server running? Then do not open the database from this process.
    let server_pid = running_server_pid(dir);
    println!("server_running={}", server_pid.is_some());
    if let Some(pid) = &server_pid {
        println!("server_pid={pid}");
        println!("catalog=skipped (server running; use vazi query / metrics endpoint)");
        return Ok(());
    }
    if let Some(holder) = vazi_storage::dir_lock::holder_pid(dir) {
        println!("data_dir_lock_holder_pid={holder} (diagnostic; stale after a crash)");
    }
    let db = match vazi_sql::VaziDb::open(dir) {
        Ok(db) => db,
        Err(e) if e.code == vazi_core::ErrorCode::LockConflict => {
            // Another process holds the directory even though no
            // pidfile said so: report, don't fail diagnostics.
            println!("server_running=true");
            println!("catalog=skipped ({e})");
            return Ok(());
        }
        Err(e) => return Err(e.to_string()),
    };
    let catalog = db.catalog_snapshot();
    println!(
        "database={} active_revision={} tables={} views={}",
        db.database_name(),
        db.active_schema_revision()
            .map(|r| r.id.0.to_string())
            .unwrap_or_else(|| "-".into()),
        catalog.tables.len(),
        catalog.views.len()
    );
    let mut session = db.session();
    for table in &catalog.tables {
        let count = session
            .execute(&format!("SELECT COUNT(*) FROM {}", table.name), &[])
            .ok()
            .and_then(|r| r.rows.first().and_then(|row| row.first().cloned()))
            .map(|v| format!("{v:?}"))
            .unwrap_or_else(|| "?".into());
        println!("table {} rows={count}", table.name);
    }
    println!("change_seq={}", db.latest_change_seq());
    Ok(())
}
