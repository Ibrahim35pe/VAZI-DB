//! Vazi DB Phase 10: developer tooling.
//!
//! - `vazi generate types --lang <lang> --revision N [--db <dir>]`:
//!   code generation from a schema revision (FieldIDs + semantic types
//!   and nullability preserved). TypeScript/Python/Rust output is
//!   compile-checked in tests; the other seven languages are labelled
//!   UNTESTED-NO-TOOLCHAIN in the generated header, like their SDKs.
//! - `vazi init <name> --language typescript|python|rust` project
//!   generator (vazi.yaml + runnable SDK example + README).
//! - `vazi schema generate <db-dir> [--revision N]` DDL for a revision
//!   (`schema diff` already existed); `vazi migration check` reports
//!   lifecycle completeness per migration.
//! - `vazi config validate|show [vazi.yaml]` — own YAML-subset parser
//!   with schema validation and `VAZI_*` environment overrides.
//! - `vazi import inspect|plan|execute` — CSV and JSON import, plus a
//!   PostgreSQL/MySQL/SQLite `.sql` dump parser subset (CREATE TABLE /
//!   INSERT) with an explicit unsupported-construct report. No SQLite
//!   library is used (or needed): binary .db files are rejected with a
//!   clear message pointing at `.dump` output.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use vazi_catalog::SqlType;
use vazi_core::RevisionId;
use vazi_schema::{FieldSnapshot, SchemaRevision, TableSnapshot};
use vazi_types::Value;

type CmdResult = Result<(), String>;

/// Entry point called from `main::run` before the fixed-arity match.
/// Returns `None` when the command is not a Phase-10 command.
pub fn dispatch(args: &[String]) -> Option<CmdResult> {
    match args.first().map(|s| s.as_str()) {
        Some("generate") => Some(generate_command(&args[1..])),
        Some("init") => Some(init_command(&args[1..])),
        Some("import") => Some(import_command(&args[1..])),
        Some("config") => Some(config_command(&args[1..])),
        Some("schema") if args.get(1).map(|s| s.as_str()) == Some("generate") => {
            Some(schema_generate_command(&args[2..]))
        }
        Some("migration") if args.get(1).map(|s| s.as_str()) == Some("check") => {
            Some(migration_check_command(&args[2..]))
        }
        _ => None,
    }
}

pub const HELP: &str = "\
  vazi generate types [<db-dir>] --lang typescript|rust|python|go|java|kotlin|php|csharp|swift|dart [--revision N] [--out file] [--config vazi.yaml]\n  \
  vazi init <name> --language typescript|python|rust [--framework express|fastify|drizzle|fastapi|flask|sqlalchemy|django] [--dir parent] [--sdk-path path]\n  \
  vazi schema generate <db-dir> [--revision N] [--out file]\n  \
  vazi migration check <db-dir> [migration-id] [--strict]\n  \
  vazi config validate|show [vazi.yaml]\n  \
  vazi import inspect|plan <file> [--table name] [--format csv|json|sql]\n  \
  vazi import execute <db-dir> <file> [--table name] [--format csv|json|sql]\n  \
  vazi generate client [<db-dir>] --lang rust|typescript|python [--out dir]\n  \
  vazi import status <db-dir>";

// ---------------------------------------------------------------------------
// Small flag parser: --flag value | --flag=value | boolean flags.
// ---------------------------------------------------------------------------

struct Flags {
    values: BTreeMap<String, String>,
    positional: Vec<String>,
}

impl Flags {
    fn parse(args: &[String], valued: &[&str], boolean: &[&str]) -> Result<Self, String> {
        let mut values = BTreeMap::new();
        let mut positional = Vec::new();
        let mut i = 0;
        while i < args.len() {
            let arg = &args[i];
            if let Some((name, value)) = arg.split_once('=') {
                if valued.contains(&name) {
                    values.insert(name.to_string(), value.to_string());
                    i += 1;
                    continue;
                }
                return Err(format!("unknown flag {name}"));
            }
            if valued.contains(&arg.as_str()) {
                let value = args
                    .get(i + 1)
                    .ok_or_else(|| format!("{arg} needs a value"))?;
                values.insert(arg.clone(), value.clone());
                i += 2;
            } else if boolean.contains(&arg.as_str()) {
                values.insert(arg.clone(), "true".to_string());
                i += 1;
            } else if arg.starts_with("--") {
                return Err(format!("unknown flag {arg}"));
            } else {
                positional.push(arg.clone());
                i += 1;
            }
        }
        Ok(Self { values, positional })
    }

    fn get(&self, name: &str) -> Option<&str> {
        self.values.get(name).map(|s| s.as_str())
    }

    fn has(&self, name: &str) -> bool {
        self.values.contains_key(name)
    }
}

// ---------------------------------------------------------------------------
// vazi.yaml config: YAML-subset parser + validation + env overrides.
// Supported: `key: value` scalars, one level of indented sections,
// comments, quoted strings, inline lists are rejected (not needed).
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct VaziConfig {
    pub values: BTreeMap<String, String>,
}

/// (key, kind) schema. kind: string | int | port | bool | language.
const CONFIG_SCHEMA: &[(&str, &str)] = &[
    ("name", "string"),
    ("language", "language"),
    ("database.name", "string"),
    ("database.data_dir", "string"),
    ("server.host", "string"),
    ("server.port", "port"),
    ("server.http_port", "port"),
    ("server.database", "string"),
    ("client.username", "string"),
    ("client.schema_revision", "int"),
    ("sdk.path", "string"),
    ("import.table", "string"),
];

/// Environment variables that override config keys.
const CONFIG_ENV: &[(&str, &str)] = &[
    ("VAZI_HOST", "server.host"),
    ("VAZI_PORT", "server.port"),
    ("VAZI_DATABASE", "server.database"),
    ("VAZI_DATA_DIR", "database.data_dir"),
    ("VAZI_USER", "client.username"),
    ("VAZI_SCHEMA_REVISION", "client.schema_revision"),
];

pub fn parse_config(text: &str) -> Result<VaziConfig, String> {
    let mut values = BTreeMap::new();
    let mut section: Option<String> = None;
    for (lineno, raw) in text.lines().enumerate() {
        let line_no = lineno + 1;
        if raw.contains('\t') {
            return Err(format!("vazi.yaml:{line_no}: tabs are not allowed"));
        }
        let stripped = strip_yaml_comment(raw);
        if stripped.trim().is_empty() {
            continue;
        }
        let indent = stripped.len() - stripped.trim_start().len();
        let content = stripped.trim();
        let (key, value) = content
            .split_once(':')
            .ok_or_else(|| format!("vazi.yaml:{line_no}: expected `key: value`"))?;
        let key = key.trim();
        let value = value.trim();
        if key.is_empty()
            || !key
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        {
            return Err(format!("vazi.yaml:{line_no}: invalid key {key:?}"));
        }
        if indent == 0 {
            if value.is_empty() {
                section = Some(key.to_string());
                continue;
            }
            section = None;
            insert_config(&mut values, key.to_string(), value, line_no)?;
        } else {
            let Some(sec) = &section else {
                return Err(format!(
                    "vazi.yaml:{line_no}: indented key {key:?} without a section"
                ));
            };
            if value.is_empty() {
                return Err(format!(
                    "vazi.yaml:{line_no}: nested sections deeper than one level are not supported"
                ));
            }
            insert_config(&mut values, format!("{sec}.{key}"), value, line_no)?;
        }
    }
    Ok(VaziConfig { values })
}

fn insert_config(
    values: &mut BTreeMap<String, String>,
    key: String,
    raw_value: &str,
    line_no: usize,
) -> Result<(), String> {
    let value = unquote_yaml(raw_value)
        .ok_or_else(|| format!("vazi.yaml:{line_no}: unbalanced quotes in value"))?;
    if value.starts_with('[') || value.starts_with('{') {
        return Err(format!(
            "vazi.yaml:{line_no}: lists/maps are not supported in vazi.yaml"
        ));
    }
    if values.insert(key.clone(), value).is_some() {
        return Err(format!("vazi.yaml:{line_no}: duplicate key {key}"));
    }
    Ok(())
}

fn strip_yaml_comment(line: &str) -> &str {
    let bytes = line.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    for (i, &b) in bytes.iter().enumerate() {
        match b {
            b'\'' if !in_double => in_single = !in_single,
            b'"' if !in_single => in_double = !in_double,
            b'#' if !in_single && !in_double && (i == 0 || bytes[i - 1] == b' ') => {
                return &line[..i];
            }
            _ => {}
        }
    }
    line
}

fn unquote_yaml(value: &str) -> Option<String> {
    if value.len() >= 2 && value.starts_with('"') && value.ends_with('"') {
        let inner = &value[1..value.len() - 1];
        let mut out = String::new();
        let mut chars = inner.chars();
        while let Some(c) = chars.next() {
            if c == '\\' {
                match chars.next()? {
                    'n' => out.push('\n'),
                    't' => out.push('\t'),
                    '"' => out.push('"'),
                    '\\' => out.push('\\'),
                    other => {
                        out.push('\\');
                        out.push(other);
                    }
                }
            } else {
                out.push(c);
            }
        }
        Some(out)
    } else if value.len() >= 2 && value.starts_with('\'') && value.ends_with('\'') {
        Some(value[1..value.len() - 1].replace("''", "'"))
    } else if value.starts_with('"') || value.starts_with('\'') {
        None
    } else {
        Some(value.to_string())
    }
}

impl VaziConfig {
    pub fn validate(&self) -> Result<(), String> {
        let mut errors = Vec::new();
        for (key, value) in &self.values {
            match CONFIG_SCHEMA.iter().find(|(k, _)| k == key) {
                None => errors.push(format!(
                    "unknown key {key} (allowed: {})",
                    CONFIG_SCHEMA
                        .iter()
                        .map(|(k, _)| *k)
                        .collect::<Vec<_>>()
                        .join(", ")
                )),
                Some((_, kind)) => {
                    let problem = match *kind {
                        "port" => value
                            .parse::<u32>()
                            .ok()
                            .filter(|p| (1..=65535).contains(p))
                            .map(|_| ())
                            .ok_or_else(|| format!("{key} must be a port 1-65535, got {value:?}")),
                        "int" => value.parse::<u64>().map(|_| ()).map_err(|_| {
                            format!("{key} must be a non-negative integer, got {value:?}")
                        }),
                        "bool" => match value.as_str() {
                            "true" | "false" => Ok(()),
                            _ => Err(format!("{key} must be true/false, got {value:?}")),
                        },
                        "language" => match value.as_str() {
                            "typescript" | "python" | "rust" => Ok(()),
                            _ => Err(format!(
                                "{key} must be typescript|python|rust, got {value:?}"
                            )),
                        },
                        _ if value.is_empty() => Err(format!("{key} must not be empty")),
                        _ => Ok(()),
                    };
                    if let Err(e) = problem {
                        errors.push(e);
                    }
                }
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("\n"))
        }
    }

    /// Value with `VAZI_*` environment override applied.
    pub fn get(&self, key: &str) -> Option<String> {
        for (env, config_key) in CONFIG_ENV {
            if *config_key == key {
                if let Ok(value) = std::env::var(env) {
                    if !value.is_empty() {
                        return Some(value);
                    }
                }
            }
        }
        self.values.get(key).cloned()
    }

    pub fn load(path: &Path) -> Result<Self, String> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
        let config = parse_config(&text)?;
        config.validate()?;
        Ok(config)
    }
}

fn config_command(args: &[String]) -> CmdResult {
    let (sub, rest) = args
        .split_first()
        .ok_or("usage: vazi config validate|show [vazi.yaml]")?;
    let path = rest
        .first()
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("vazi.yaml"));
    if rest.len() > 1 {
        return Err("usage: vazi config validate|show [vazi.yaml]".into());
    }
    let config = VaziConfig::load(&path)?;
    match sub.as_str() {
        "validate" => {
            println!(
                "{} is valid ({} key(s))",
                path.display(),
                config.values.len()
            );
            Ok(())
        }
        "show" => {
            // Effective values: file values with env overrides marked.
            let mut keys: Vec<&str> = CONFIG_SCHEMA.iter().map(|(k, _)| *k).collect();
            keys.sort_unstable();
            for key in keys {
                if let Some(value) = config.get(key) {
                    let from_env = CONFIG_ENV.iter().any(|(env, ck)| {
                        *ck == key && std::env::var(env).map(|v| !v.is_empty()).unwrap_or(false)
                    });
                    println!("{key} = {value}{}", if from_env { " (env)" } else { "" });
                }
            }
            Ok(())
        }
        other => Err(format!(
            "unknown config command {other}; expected validate|show"
        )),
    }
}

// ---------------------------------------------------------------------------
// Code generation: schema revision -> typed models in 10 languages.
// ---------------------------------------------------------------------------

pub const CODEGEN_LANGS: &[&str] = &[
    "typescript",
    "rust",
    "python",
    "go",
    "java",
    "kotlin",
    "php",
    "csharp",
    "swift",
    "dart",
];

/// Languages whose generated output is compile-checked in tests.
fn codegen_tested(lang: &str) -> bool {
    matches!(lang, "typescript" | "rust" | "python")
}

fn pascal_case(name: &str) -> String {
    let mut out = String::new();
    for part in name.split(|c: char| !c.is_ascii_alphanumeric()) {
        if part.is_empty() {
            continue;
        }
        let mut chars = part.chars();
        if let Some(first) = chars.next() {
            out.extend(first.to_uppercase());
            out.push_str(chars.as_str());
        }
    }
    if out.is_empty()
        || out
            .chars()
            .next()
            .map(|c| c.is_ascii_digit())
            .unwrap_or(false)
    {
        out.insert(0, 'T');
    }
    out
}

fn camel_case(name: &str) -> String {
    let pascal = pascal_case(name);
    let mut chars = pascal.chars();
    match chars.next() {
        Some(first) => first.to_lowercase().collect::<String>() + chars.as_str(),
        None => pascal,
    }
}

fn snake_case(name: &str) -> String {
    let mut out = String::new();
    for (i, c) in name.chars().enumerate() {
        if c.is_ascii_uppercase() && i > 0 && !out.ends_with('_') {
            out.push('_');
        }
        if c.is_ascii_alphanumeric() {
            out.extend(c.to_lowercase());
        } else if !out.is_empty() && !out.ends_with('_') {
            out.push('_');
        }
    }
    let trimmed = out.trim_matches('_').to_string();
    if trimmed.is_empty()
        || trimmed
            .chars()
            .next()
            .map(|c| c.is_ascii_digit())
            .unwrap_or(false)
    {
        format!("f_{trimmed}")
    } else {
        trimmed
    }
}

const RESERVED: &[&str] = &[
    "type",
    "match",
    "ref",
    "box",
    "move",
    "loop",
    "async",
    "await",
    "class",
    "function",
    "new",
    "delete",
    "in",
    "of",
    "var",
    "let",
    "const",
    "return",
    "if",
    "else",
    "for",
    "while",
    "switch",
    "case",
    "default",
    "package",
    "import",
    "from",
    "global",
    "lambda",
    "pass",
    "with",
    "yield",
    "object",
    "val",
    "fun",
    "when",
    "is",
    "as",
    "data",
    "sealed",
    "internal",
    "public",
    "private",
    "static",
    "void",
    "int",
    "string",
    "bool",
    "double",
    "float",
    "namespace",
    "using",
    "event",
    "delegate",
    "operator",
    "params",
    "base",
    "this",
    "self",
    "super",
    "nil",
    "true",
    "false",
    "null",
    "none",
];

fn safe_ident(name: String) -> String {
    if RESERVED.contains(&name.as_str()) {
        format!("{name}_")
    } else {
        name
    }
}

/// Base (non-nullable) type name for a language.
fn base_type(lang: &str, ty: &SqlType) -> String {
    let t = match (lang, ty) {
        // TypeScript (self-contained semantic aliases are emitted too)
        ("typescript", SqlType::Bool) => "boolean",
        ("typescript", SqlType::Int16 | SqlType::Int32) => "number",
        ("typescript", SqlType::Int64 | SqlType::UInt64) => "bigint",
        ("typescript", SqlType::Float64) => "number",
        ("typescript", SqlType::Decimal { .. }) => "VaziDecimal",
        ("typescript", SqlType::Text | SqlType::Email | SqlType::Phone) => "string",
        ("typescript", SqlType::Binary) => "Uint8Array",
        ("typescript", SqlType::Uuid) => "VaziUuid",
        ("typescript", SqlType::Json) => "VaziJson",
        ("typescript", SqlType::Date) => "VaziDate",
        ("typescript", SqlType::Time) => "VaziTime",
        ("typescript", SqlType::Timestamp) => "Date",
        ("typescript", SqlType::Money { .. }) => "VaziMoney",
        ("typescript", SqlType::Percentage) => "VaziPercentage",
        ("typescript", SqlType::Geo) => "VaziGeoPoint",
        // Rust (self-contained)
        ("rust", SqlType::Bool) => "bool",
        ("rust", SqlType::Int16) => "i16",
        ("rust", SqlType::Int32) => "i32",
        ("rust", SqlType::Int64) => "i64",
        ("rust", SqlType::UInt64) => "u64",
        ("rust", SqlType::Float64) => "f64",
        ("rust", SqlType::Decimal { .. }) => "VaziDecimal",
        ("rust", SqlType::Text | SqlType::Email | SqlType::Phone | SqlType::Json) => "String",
        ("rust", SqlType::Binary) => "Vec<u8>",
        ("rust", SqlType::Uuid) => "VaziUuid",
        ("rust", SqlType::Date) => "VaziDate",
        ("rust", SqlType::Time) => "VaziTime",
        ("rust", SqlType::Timestamp) => "VaziTimestamp",
        ("rust", SqlType::Money { .. }) => "VaziMoney",
        ("rust", SqlType::Percentage) => "VaziPercentage",
        ("rust", SqlType::Geo) => "VaziGeoPoint",
        // Python (stdlib + SDK semantic types documented in header)
        ("python", SqlType::Bool) => "bool",
        ("python", SqlType::Int16 | SqlType::Int32 | SqlType::Int64 | SqlType::UInt64) => "int",
        ("python", SqlType::Float64) => "float",
        ("python", SqlType::Decimal { .. }) => "Decimal",
        ("python", SqlType::Text | SqlType::Email | SqlType::Phone) => "str",
        ("python", SqlType::Binary) => "bytes",
        ("python", SqlType::Uuid) => "UUID",
        ("python", SqlType::Json) => "VaziJson",
        ("python", SqlType::Date) => "date",
        ("python", SqlType::Time) => "time",
        ("python", SqlType::Timestamp) => "datetime",
        ("python", SqlType::Money { .. }) => "VaziMoney",
        ("python", SqlType::Percentage) => "VaziPercentage",
        ("python", SqlType::Geo) => "VaziGeoPoint",
        // Go (SDK types)
        ("go", SqlType::Bool) => "bool",
        ("go", SqlType::Int16) => "int16",
        ("go", SqlType::Int32) => "int32",
        ("go", SqlType::Int64) => "int64",
        ("go", SqlType::UInt64) => "uint64",
        ("go", SqlType::Float64) => "float64",
        ("go", SqlType::Decimal { .. }) => "vazi.Decimal",
        ("go", SqlType::Text) => "string",
        ("go", SqlType::Binary) => "[]byte",
        ("go", SqlType::Uuid) => "vazi.UUID",
        ("go", SqlType::Json) => "vazi.Json",
        ("go", SqlType::Date) => "vazi.Date",
        ("go", SqlType::Time) => "vazi.TimeOfDay",
        ("go", SqlType::Timestamp) => "time.Time",
        ("go", SqlType::Money { .. }) => "vazi.Money",
        ("go", SqlType::Percentage) => "vazi.Percentage",
        ("go", SqlType::Email) => "vazi.Email",
        ("go", SqlType::Phone) => "vazi.Phone",
        ("go", SqlType::Geo) => "vazi.GeoPoint",
        // Java (SDK types)
        ("java", SqlType::Bool) => "Boolean",
        ("java", SqlType::Int16) => "Short",
        ("java", SqlType::Int32) => "Integer",
        ("java", SqlType::Int64) => "Long",
        ("java", SqlType::UInt64) => "Values.UInt64",
        ("java", SqlType::Float64) => "Double",
        ("java", SqlType::Decimal { .. }) => "java.math.BigDecimal",
        ("java", SqlType::Text) => "String",
        ("java", SqlType::Binary) => "byte[]",
        ("java", SqlType::Uuid) => "java.util.UUID",
        ("java", SqlType::Json) => "Values.Json",
        ("java", SqlType::Date) => "java.time.LocalDate",
        ("java", SqlType::Time) => "java.time.LocalTime",
        ("java", SqlType::Timestamp) => "java.time.Instant",
        ("java", SqlType::Money { .. }) => "Values.Money",
        ("java", SqlType::Percentage) => "Values.Percentage",
        ("java", SqlType::Email) => "Values.Email",
        ("java", SqlType::Phone) => "Values.Phone",
        ("java", SqlType::Geo) => "Values.GeoPoint",
        // Kotlin (SDK types)
        ("kotlin", SqlType::Bool) => "Boolean",
        ("kotlin", SqlType::Int16) => "Short",
        ("kotlin", SqlType::Int32) => "Int",
        ("kotlin", SqlType::Int64) => "Long",
        ("kotlin", SqlType::UInt64) => "io.vazi.UInt64",
        ("kotlin", SqlType::Float64) => "Double",
        ("kotlin", SqlType::Decimal { .. }) => "java.math.BigDecimal",
        ("kotlin", SqlType::Text) => "String",
        ("kotlin", SqlType::Binary) => "ByteArray",
        ("kotlin", SqlType::Uuid) => "java.util.UUID",
        ("kotlin", SqlType::Json) => "io.vazi.Json",
        ("kotlin", SqlType::Date) => "java.time.LocalDate",
        ("kotlin", SqlType::Time) => "java.time.LocalTime",
        ("kotlin", SqlType::Timestamp) => "java.time.Instant",
        ("kotlin", SqlType::Money { .. }) => "io.vazi.Money",
        ("kotlin", SqlType::Percentage) => "io.vazi.Percentage",
        ("kotlin", SqlType::Email) => "io.vazi.Email",
        ("kotlin", SqlType::Phone) => "io.vazi.Phone",
        ("kotlin", SqlType::Geo) => "io.vazi.GeoPoint",
        // PHP (SDK types)
        ("php", SqlType::Bool) => "bool",
        ("php", SqlType::Int16) => "\\Vazi\\Int16",
        ("php", SqlType::Int32) => "\\Vazi\\Int32",
        ("php", SqlType::Int64) => "int",
        ("php", SqlType::UInt64) => "\\Vazi\\UInt64",
        ("php", SqlType::Float64) => "float",
        ("php", SqlType::Decimal { .. }) => "\\Vazi\\Decimal",
        ("php", SqlType::Text) => "string",
        ("php", SqlType::Binary) => "\\Vazi\\Binary",
        ("php", SqlType::Uuid) => "\\Vazi\\Uuid",
        ("php", SqlType::Json) => "\\Vazi\\Json",
        ("php", SqlType::Date) => "\\Vazi\\Date",
        ("php", SqlType::Time) => "\\Vazi\\TimeOfDay",
        ("php", SqlType::Timestamp) => "\\DateTimeImmutable",
        ("php", SqlType::Money { .. }) => "\\Vazi\\Money",
        ("php", SqlType::Percentage) => "\\Vazi\\Percentage",
        ("php", SqlType::Email) => "\\Vazi\\Email",
        ("php", SqlType::Phone) => "\\Vazi\\Phone",
        ("php", SqlType::Geo) => "\\Vazi\\GeoPoint",
        // C# (SDK types)
        ("csharp", SqlType::Bool) => "bool",
        ("csharp", SqlType::Int16) => "short",
        ("csharp", SqlType::Int32) => "int",
        ("csharp", SqlType::Int64) => "long",
        ("csharp", SqlType::UInt64) => "ulong",
        ("csharp", SqlType::Float64) => "double",
        ("csharp", SqlType::Decimal { .. }) => "decimal",
        ("csharp", SqlType::Text) => "string",
        ("csharp", SqlType::Binary) => "byte[]",
        ("csharp", SqlType::Uuid) => "Guid",
        ("csharp", SqlType::Json) => "Vazi.Json",
        ("csharp", SqlType::Date) => "DateOnly",
        ("csharp", SqlType::Time) => "TimeOnly",
        ("csharp", SqlType::Timestamp) => "DateTimeOffset",
        ("csharp", SqlType::Money { .. }) => "Vazi.Money",
        ("csharp", SqlType::Percentage) => "Vazi.Percentage",
        ("csharp", SqlType::Email) => "Vazi.Email",
        ("csharp", SqlType::Phone) => "Vazi.Phone",
        ("csharp", SqlType::Geo) => "Vazi.GeoPoint",
        // Swift (SDK VaziValue cases documented; models use plain types)
        ("swift", SqlType::Bool) => "Bool",
        ("swift", SqlType::Int16) => "Int16",
        ("swift", SqlType::Int32) => "Int32",
        ("swift", SqlType::Int64) => "Int64",
        ("swift", SqlType::UInt64) => "UInt64",
        ("swift", SqlType::Float64) => "Double",
        ("swift", SqlType::Decimal { .. }) => "VaziDecimal",
        ("swift", SqlType::Text | SqlType::Email | SqlType::Phone | SqlType::Json) => "String",
        ("swift", SqlType::Binary) => "[UInt8]",
        ("swift", SqlType::Uuid) => "VaziUuid",
        ("swift", SqlType::Date) => "VaziDate",
        ("swift", SqlType::Time) => "VaziTime",
        ("swift", SqlType::Timestamp) => "Date",
        ("swift", SqlType::Money { .. }) => "VaziMoney",
        ("swift", SqlType::Percentage) => "VaziPercentage",
        ("swift", SqlType::Geo) => "VaziGeoPoint",
        // Dart (SDK types)
        ("dart", SqlType::Bool) => "bool",
        ("dart", SqlType::Int16 | SqlType::Int32 | SqlType::Int64) => "int",
        ("dart", SqlType::UInt64) => "UInt64",
        ("dart", SqlType::Float64) => "double",
        ("dart", SqlType::Decimal { .. }) => "DecimalValue",
        ("dart", SqlType::Text) => "String",
        ("dart", SqlType::Binary) => "Uint8List",
        ("dart", SqlType::Uuid) => "Uuid",
        ("dart", SqlType::Json) => "Json",
        ("dart", SqlType::Date) => "VaziDate",
        ("dart", SqlType::Time) => "TimeOfDay",
        ("dart", SqlType::Timestamp) => "DateTime",
        ("dart", SqlType::Money { .. }) => "Money",
        ("dart", SqlType::Percentage) => "Percentage",
        ("dart", SqlType::Email) => "Email",
        ("dart", SqlType::Phone) => "Phone",
        ("dart", SqlType::Geo) => "GeoPoint",
        _ => "String",
    };
    t.to_string()
}

fn nullable_type(lang: &str, base: String, nullable: bool) -> String {
    if !nullable {
        return base;
    }
    match lang {
        "typescript" => format!("{base} | null"),
        "rust" => format!("Option<{base}>"),
        "python" => format!("Optional[{base}]"),
        "go" => {
            if base == "[]byte" {
                base // nil-able already
            } else {
                format!("*{base}")
            }
        }
        "java" => base, // boxed/reference types are nullable
        "kotlin" | "csharp" | "swift" | "dart" => format!("{base}?"),
        "php" => format!("?{base}"),
        _ => base,
    }
}

fn field_comment(field: &FieldSnapshot) -> String {
    format!(
        "{} {} field_id={} canonical_id={}{}{}",
        field.name,
        field.ty.display(),
        field.field_id.0,
        field.canonical_id.0,
        if field.primary_key {
            " primary_key"
        } else {
            ""
        },
        if field.nullable {
            " nullable"
        } else {
            " not_null"
        }
    )
}

fn active_tables(revision: &SchemaRevision) -> Vec<&TableSnapshot> {
    revision.tables.iter().filter(|t| !t.retired).collect()
}

fn codegen_header(lang: &str, revision: &SchemaRevision, comment: &str) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "{comment} Generated by `vazi generate types --lang {lang} --revision {}`.\n",
        revision.id.0
    ));
    out.push_str(&format!(
        "{comment} Schema revision {} fingerprint {} — FieldIDs are stable across renames.\n",
        revision.id.0,
        revision.fingerprint_hex()
    ));
    out.push_str(&format!(
        "{comment} Do not edit by hand; regenerate after schema changes.\n"
    ));
    if !codegen_tested(lang) {
        out.push_str(&format!(
            "{comment} UNTESTED-NO-TOOLCHAIN: no {lang} toolchain on the build machine;\n"
        ));
        out.push_str(&format!(
            "{comment} this output has not been compiled. Verify before relying on it.\n"
        ));
    }
    out
}

/// Generate typed models for one schema revision.
pub fn generate_types(revision: &SchemaRevision, lang: &str) -> Result<String, String> {
    if !CODEGEN_LANGS.contains(&lang) {
        return Err(format!(
            "unknown --lang {lang}; expected {}",
            CODEGEN_LANGS.join("|")
        ));
    }
    let tables = active_tables(revision);
    let mut out = String::new();
    match lang {
        "typescript" => {
            out.push_str(&codegen_header(lang, revision, "//"));
            out.push_str(
                "\nexport interface VaziMoney { minor: bigint; currency: string }\n\
                 export interface VaziDecimal { scaled: bigint; scale: number }\n\
                 export type VaziUuid = string;\n\
                 export type VaziJson = string;\n\
                 export type VaziDate = string; // YYYY-MM-DD\n\
                 export type VaziTime = string; // HH:MM:SS[.ffffff]\n\
                 export type VaziPercentage = number; // hundredths of a percent\n\
                 export interface VaziGeoPoint { lat: number; lon: number }\n",
            );
            for table in &tables {
                out.push_str(&format!(
                    "\n// table {} table_id={}\n",
                    table.name, table.table_id.0
                ));
                out.push_str(&format!(
                    "export const {}FieldIds = {{\n",
                    pascal_case(&table.name)
                ));
                for field in table.active_fields() {
                    out.push_str(&format!(
                        "  {}: {}, // {}\n",
                        camel_case(&field.name),
                        field.field_id.0,
                        field_comment(field)
                    ));
                }
                out.push_str("} as const;\n\n");
                out.push_str(&format!(
                    "export interface {} {{\n",
                    pascal_case(&table.name)
                ));
                for field in table.active_fields() {
                    out.push_str(&format!(
                        "  {}: {}; // {}\n",
                        safe_ident(camel_case(&field.name)),
                        nullable_type(lang, base_type(lang, &field.ty), field.nullable),
                        field_comment(field)
                    ));
                }
                out.push_str("}\n");
            }
        }
        "rust" => {
            out.push_str(&codegen_header(lang, revision, "//"));
            out.push_str(
                "\n#[derive(Debug, Clone, PartialEq)]\npub struct VaziMoney { pub minor: i128, pub currency: String }\n\
                 #[derive(Debug, Clone, PartialEq)]\npub struct VaziDecimal { pub scaled: i128, pub scale: u8 }\n\
                 #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]\npub struct VaziUuid(pub [u8; 16]);\n\
                 #[derive(Debug, Clone, Copy, PartialEq, Eq)]\npub struct VaziDate(pub i32); // days since 1970-01-01\n\
                 #[derive(Debug, Clone, Copy, PartialEq, Eq)]\npub struct VaziTime(pub i64); // micros since midnight\n\
                 #[derive(Debug, Clone, Copy, PartialEq, Eq)]\npub struct VaziTimestamp(pub i64); // micros since Unix epoch (UTC)\n\
                 #[derive(Debug, Clone, Copy, PartialEq, Eq)]\npub struct VaziPercentage(pub i64); // hundredths of a percent\n\
                 #[derive(Debug, Clone, Copy, PartialEq)]\npub struct VaziGeoPoint { pub lat: f64, pub lon: f64 }\n",
            );
            for table in &tables {
                out.push_str(&format!(
                    "\n// table {} table_id={}\n",
                    table.name, table.table_id.0
                ));
                out.push_str(&format!(
                    "pub mod {}_field_ids {{\n",
                    snake_case(&table.name)
                ));
                for field in table.active_fields() {
                    out.push_str(&format!(
                        "    pub const {}: u64 = {}; // {}\n",
                        snake_case(&field.name).to_uppercase(),
                        field.field_id.0,
                        field_comment(field)
                    ));
                }
                out.push_str("}\n\n");
                out.push_str("#[derive(Debug, Clone, PartialEq)]\n");
                out.push_str(&format!("pub struct {} {{\n", pascal_case(&table.name)));
                for field in table.active_fields() {
                    out.push_str(&format!(
                        "    pub {}: {}, // {}\n",
                        safe_ident(snake_case(&field.name)),
                        nullable_type(lang, base_type(lang, &field.ty), field.nullable),
                        field_comment(field)
                    ));
                }
                out.push_str("}\n");
            }
        }
        "python" => {
            out.push_str(&codegen_header(lang, revision, "#"));
            out.push_str(
                "\nfrom __future__ import annotations\n\n\
                 from dataclasses import dataclass\n\
                 from datetime import date, datetime, time\n\
                 from decimal import Decimal\n\
                 from typing import Optional\n\
                 from uuid import UUID\n\n\n\
                 @dataclass(frozen=True)\nclass VaziMoney:\n    minor: int\n    currency: str\n\n\n\
                 @dataclass(frozen=True)\nclass VaziPercentage:\n    percent_x100: int  # hundredths of a percent\n\n\n\
                 @dataclass(frozen=True)\nclass VaziGeoPoint:\n    lat: float\n    lon: float\n\n\n\
                 VaziJson = str\n",
            );
            for table in &tables {
                out.push_str(&format!(
                    "\n\n# table {} table_id={}\n",
                    table.name, table.table_id.0
                ));
                out.push_str(&format!(
                    "{}_FIELD_IDS = {{\n",
                    snake_case(&table.name).to_uppercase()
                ));
                for field in table.active_fields() {
                    out.push_str(&format!(
                        "    {:?}: {},  # {}\n",
                        field.name,
                        field.field_id.0,
                        field_comment(field)
                    ));
                }
                out.push_str("}\n\n\n@dataclass\n");
                out.push_str(&format!("class {}:\n", pascal_case(&table.name)));
                let fields = table.active_fields();
                if fields.is_empty() {
                    out.push_str("    pass\n");
                }
                for field in fields {
                    out.push_str(&format!(
                        "    {}: {}  # {}\n",
                        safe_ident(snake_case(&field.name)),
                        nullable_type(lang, base_type(lang, &field.ty), field.nullable),
                        field_comment(field)
                    ));
                }
            }
        }
        "go" => {
            out.push_str(&codegen_header(lang, revision, "//"));
            out.push_str("\npackage models\n\nimport (\n\t\"time\"\n\n\tvazi \"github.com/Ibrahim35pe/vazi/sdk/go\"\n)\n");
            for table in &tables {
                out.push_str(&format!(
                    "\n// {} is table {} (table_id={}).\ntype {} struct {{\n",
                    pascal_case(&table.name),
                    table.name,
                    table.table_id.0,
                    pascal_case(&table.name)
                ));
                for field in table.active_fields() {
                    out.push_str(&format!(
                        "\t{} {} `json:{:?} vazi:\"field_id={}\"` // {}\n",
                        pascal_case(&field.name),
                        nullable_type(lang, base_type(lang, &field.ty), field.nullable),
                        field.name,
                        field.field_id.0,
                        field_comment(field)
                    ));
                }
                out.push_str("}\n");
            }
        }
        "java" => {
            out.push_str(&codegen_header(lang, revision, "//"));
            out.push_str("\npackage io.vazi.models;\n\nimport io.vazi.Values;\n");
            for table in &tables {
                out.push_str(&format!(
                    "\n// table {} table_id={}\npublic record {}(\n",
                    table.name,
                    table.table_id.0,
                    pascal_case(&table.name)
                ));
                let fields = table.active_fields();
                for (i, field) in fields.iter().enumerate() {
                    out.push_str(&format!(
                        "        {} {}{} // {}\n",
                        nullable_type(lang, base_type(lang, &field.ty), field.nullable),
                        safe_ident(camel_case(&field.name)),
                        if i + 1 < fields.len() { "," } else { "" },
                        field_comment(field)
                    ));
                }
                out.push_str(") {\n");
                for field in table.active_fields() {
                    out.push_str(&format!(
                        "    public static final long {}_FIELD_ID = {}L;\n",
                        snake_case(&field.name).to_uppercase(),
                        field.field_id.0
                    ));
                }
                out.push_str("}\n");
            }
        }
        "kotlin" => {
            out.push_str(&codegen_header(lang, revision, "//"));
            out.push_str("\npackage io.vazi.models\n");
            for table in &tables {
                out.push_str(&format!(
                    "\n// table {} table_id={}\ndata class {}(\n",
                    table.name,
                    table.table_id.0,
                    pascal_case(&table.name)
                ));
                let fields = table.active_fields();
                for (i, field) in fields.iter().enumerate() {
                    out.push_str(&format!(
                        "    val {}: {}{} // {}\n",
                        safe_ident(camel_case(&field.name)),
                        nullable_type(lang, base_type(lang, &field.ty), field.nullable),
                        if i + 1 < fields.len() { "," } else { "" },
                        field_comment(field)
                    ));
                }
                out.push_str(") {\n    companion object {\n");
                for field in table.active_fields() {
                    out.push_str(&format!(
                        "        const val {}_FIELD_ID: Long = {}L\n",
                        snake_case(&field.name).to_uppercase(),
                        field.field_id.0
                    ));
                }
                out.push_str("    }\n}\n");
            }
        }
        "php" => {
            out.push_str("<?php\ndeclare(strict_types=1);\n\n");
            out.push_str(&codegen_header(lang, revision, "//"));
            out.push_str("\nnamespace Vazi\\Models;\n");
            for table in &tables {
                out.push_str(&format!(
                    "\n// table {} table_id={}\nfinal class {}\n{{\n",
                    table.name,
                    table.table_id.0,
                    pascal_case(&table.name)
                ));
                for field in table.active_fields() {
                    out.push_str(&format!(
                        "    public const {}_FIELD_ID = {};\n",
                        snake_case(&field.name).to_uppercase(),
                        field.field_id.0
                    ));
                }
                out.push_str("\n    public function __construct(\n");
                let fields = table.active_fields();
                for (i, field) in fields.iter().enumerate() {
                    out.push_str(&format!(
                        "        public {} ${}{} // {}\n",
                        nullable_type(lang, base_type(lang, &field.ty), field.nullable),
                        safe_ident(camel_case(&field.name)),
                        if i + 1 < fields.len() { "," } else { "" },
                        field_comment(field)
                    ));
                }
                out.push_str("    ) {\n    }\n}\n");
            }
        }
        "csharp" => {
            out.push_str(&codegen_header(lang, revision, "//"));
            out.push_str("\nnamespace Vazi.Models;\n");
            for table in &tables {
                out.push_str(&format!(
                    "\n// table {} table_id={}\npublic sealed record {}(\n",
                    table.name,
                    table.table_id.0,
                    pascal_case(&table.name)
                ));
                let fields = table.active_fields();
                for (i, field) in fields.iter().enumerate() {
                    out.push_str(&format!(
                        "    {} {}{} // {}\n",
                        nullable_type(lang, base_type(lang, &field.ty), field.nullable),
                        pascal_case(&field.name),
                        if i + 1 < fields.len() { "," } else { "" },
                        field_comment(field)
                    ));
                }
                out.push_str(")\n{\n");
                for field in table.active_fields() {
                    out.push_str(&format!(
                        "    public const ulong {}FieldId = {};\n",
                        pascal_case(&field.name),
                        field.field_id.0
                    ));
                }
                out.push_str("}\n");
            }
        }
        "swift" => {
            out.push_str(&codegen_header(lang, revision, "//"));
            out.push_str(
                "\nimport Foundation\n\n\
                 public struct VaziMoney: Equatable { public var minor: String; public var currency: String }\n\
                 public struct VaziDecimal: Equatable { public var scaled: String; public var scale: UInt8 }\n\
                 public struct VaziUuid: Equatable { public var bytes: [UInt8] }\n\
                 public struct VaziDate: Equatable { public var days: Int32 }\n\
                 public struct VaziTime: Equatable { public var micros: Int64 }\n\
                 public struct VaziPercentage: Equatable { public var percentX100: Int64 }\n\
                 public struct VaziGeoPoint: Equatable { public var lat: Double; public var lon: Double }\n",
            );
            for table in &tables {
                out.push_str(&format!(
                    "\n// table {} table_id={}\npublic struct {}: Equatable {{\n",
                    table.name,
                    table.table_id.0,
                    pascal_case(&table.name)
                ));
                for field in table.active_fields() {
                    out.push_str(&format!(
                        "    public static let {}FieldId: UInt64 = {}\n",
                        camel_case(&field.name),
                        field.field_id.0
                    ));
                }
                for field in table.active_fields() {
                    out.push_str(&format!(
                        "    public var {}: {} // {}\n",
                        safe_ident(camel_case(&field.name)),
                        nullable_type(lang, base_type(lang, &field.ty), field.nullable),
                        field_comment(field)
                    ));
                }
                out.push_str("}\n");
            }
        }
        "dart" => {
            out.push_str(&codegen_header(lang, revision, "//"));
            out.push_str("\nimport 'dart:typed_data';\n\nimport 'package:vazi/vazi.dart';\n");
            for table in &tables {
                out.push_str(&format!(
                    "\n// table {} table_id={}\nclass {} {{\n",
                    table.name,
                    table.table_id.0,
                    pascal_case(&table.name)
                ));
                for field in table.active_fields() {
                    out.push_str(&format!(
                        "  static const int {}FieldId = {};\n",
                        camel_case(&field.name),
                        field.field_id.0
                    ));
                }
                for field in table.active_fields() {
                    out.push_str(&format!(
                        "  final {} {}; // {}\n",
                        nullable_type(lang, base_type(lang, &field.ty), field.nullable),
                        safe_ident(camel_case(&field.name)),
                        field_comment(field)
                    ));
                }
                out.push_str(&format!("\n  const {}({{\n", pascal_case(&table.name)));
                for field in table.active_fields() {
                    let required = if field.nullable { "" } else { "required " };
                    out.push_str(&format!(
                        "    {}this.{},\n",
                        required,
                        safe_ident(camel_case(&field.name))
                    ));
                }
                out.push_str("  });\n}\n");
            }
        }
        _ => unreachable!(),
    }
    Ok(out)
}

fn load_revision(db_dir: &Path, revision: Option<u64>) -> Result<SchemaRevision, String> {
    let db = vazi_sql::VaziDb::open(db_dir).map_err(|e| e.to_string())?;
    match revision {
        Some(id) => db
            .schema_revision(RevisionId(id))
            .map_err(|e| e.to_string()),
        None => db
            .active_schema_revision()
            .ok_or_else(|| "no schema revisions yet (create a table first)".to_string()),
    }
}

fn generate_command(args: &[String]) -> CmdResult {
    let (sub, rest) = args
        .split_first()
        .ok_or("usage: vazi generate types [<db-dir>] --lang <lang> [--revision N]")?;
    if sub == "client" {
        return generate_client_command(rest);
    }
    if sub != "types" {
        return Err(format!(
            "unknown generate command {sub}; expected types|client"
        ));
    }
    let flags = Flags::parse(
        rest,
        &["--lang", "--revision", "--out", "--db", "--config"],
        &[],
    )?;
    let lang = flags
        .get("--lang")
        .ok_or("generate types needs --lang <language>")?;
    let config = match flags.get("--config") {
        Some(path) => Some(VaziConfig::load(Path::new(path))?),
        None if Path::new("vazi.yaml").exists() => Some(VaziConfig::load(Path::new("vazi.yaml"))?),
        None => None,
    };
    let db_dir = flags
        .get("--db")
        .map(|s| s.to_string())
        .or_else(|| flags.positional.first().cloned())
        .or_else(|| config.as_ref().and_then(|c| c.get("database.data_dir")))
        .unwrap_or_else(|| "vazi-data".to_string());
    if flags.positional.len() > 1 {
        return Err(
            "usage: vazi generate types [<db-dir>] --lang <lang> [--revision N] [--out file]"
                .into(),
        );
    }
    let revision = match flags.get("--revision") {
        Some(value) => Some(
            value
                .parse::<u64>()
                .map_err(|_| format!("invalid --revision {value}"))?,
        ),
        None => config
            .as_ref()
            .and_then(|c| c.get("client.schema_revision"))
            .and_then(|v| v.parse::<u64>().ok()),
    };
    let revision = load_revision(Path::new(&db_dir), revision)?;
    let generated = generate_types(&revision, lang)?;
    match flags.get("--out") {
        Some(path) => {
            if let Some(parent) = Path::new(path).parent() {
                if !parent.as_os_str().is_empty() {
                    std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
                }
            }
            std::fs::write(path, &generated).map_err(|e| e.to_string())?;
            eprintln!(
                "generated {lang} types for revision {} -> {path}{}",
                revision.id.0,
                if codegen_tested(lang) {
                    ""
                } else {
                    " (UNTESTED-NO-TOOLCHAIN)"
                }
            );
        }
        None => print!("{generated}"),
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// schema generate (DDL for a revision) + migration check.
// ---------------------------------------------------------------------------

fn sql_literal(value: &Value) -> Option<String> {
    Some(match value {
        Value::Null => "NULL".to_string(),
        Value::Bool(b) => if *b { "TRUE" } else { "FALSE" }.to_string(),
        Value::Int16(v) => v.to_string(),
        Value::Int32(v) => v.to_string(),
        Value::Int64(v) => v.to_string(),
        Value::UInt64(v) => v.to_string(),
        Value::Float64(v) => v.to_string(),
        Value::Decimal(d) => d.to_string(),
        Value::Text(s) | Value::Email(s) | Value::Phone(s) | Value::Json(s) => {
            format!("'{}'", s.replace('\'', "''"))
        }
        Value::Money(m) => {
            // Money literal in VAZI SQL is a plain number in major units.
            let sign = if m.minor < 0 { "-" } else { "" };
            let abs = m.minor.unsigned_abs();
            format!("{sign}{}.{:02}", abs / 100, abs % 100)
        }
        _ => return None,
    })
}

pub fn schema_ddl(revision: &SchemaRevision) -> String {
    let mut out = format!(
        "-- VAZI schema revision {} fingerprint {}\n",
        revision.id.0,
        revision.fingerprint_hex()
    );
    for table in active_tables(revision) {
        out.push_str(&format!(
            "\n-- table {} table_id={}\nCREATE TABLE {} (\n",
            table.name, table.table_id.0, table.name
        ));
        let fields = table.active_fields();
        for (i, field) in fields.iter().enumerate() {
            out.push_str(&format!("    {} {}", field.name, field.ty.display()));
            if field.primary_key {
                out.push_str(" PRIMARY KEY");
            }
            if !field.nullable && !field.primary_key {
                out.push_str(" NOT NULL");
            }
            if field.unique && !field.primary_key {
                out.push_str(" UNIQUE");
            }
            if let Some(default) = &field.default {
                if let Some(literal) = sql_literal(default) {
                    out.push_str(&format!(" DEFAULT {literal}"));
                }
            }
            if i + 1 < fields.len() {
                out.push(',');
            }
            out.push_str(&format!(" -- {}\n", field_comment(field)));
        }
        out.push_str(");\n");
    }
    out
}

fn schema_generate_command(args: &[String]) -> CmdResult {
    let flags = Flags::parse(args, &["--revision", "--out"], &[])?;
    let db_dir = flags
        .positional
        .first()
        .ok_or("usage: vazi schema generate <db-dir> [--revision N] [--out file]")?;
    let revision = flags
        .get("--revision")
        .map(|v| {
            v.parse::<u64>()
                .map_err(|_| format!("invalid --revision {v}"))
        })
        .transpose()?;
    let revision = load_revision(Path::new(db_dir), revision)?;
    let ddl = schema_ddl(&revision);
    match flags.get("--out") {
        Some(path) => {
            std::fs::write(path, ddl).map_err(|e| e.to_string())?;
            eprintln!("wrote schema DDL for revision {} -> {path}", revision.id.0);
        }
        None => print!("{ddl}"),
    }
    Ok(())
}

fn migration_check_command(args: &[String]) -> CmdResult {
    let flags = Flags::parse(args, &[], &["--strict"])?;
    let db_dir = flags
        .positional
        .first()
        .ok_or("usage: vazi migration check <db-dir> [migration-id] [--strict]")?;
    let db = vazi_sql::VaziDb::open(Path::new(db_dir)).map_err(|e| e.to_string())?;
    let mut migrations = db.migrations();
    if let Some(id) = flags.positional.get(1) {
        migrations.retain(|m| &m.manifest.id == id);
        if migrations.is_empty() {
            return Err(format!("migration {id} not found"));
        }
    }
    if migrations.is_empty() {
        println!("no migrations; nothing to check");
        return Ok(());
    }
    let mut problems = 0usize;
    for migration in &migrations {
        let state = migration.state.as_str();
        let verdict = match state {
            "RETIRED" | "ROLLED_BACK" => "COMPLETE",
            "BLOCKED" | "FAILED" => "BLOCKED",
            "DRAFT" => "NEEDS_VALIDATION",
            "VALIDATED" => "NEEDS_STAGE",
            "STAGED" => "NEEDS_ACTIVATE",
            "SERVING" => "SERVING_BOTH_REVISIONS",
            "DRAINING" => "DRAINING_OLD_REVISION",
            _ => "IN_PROGRESS",
        };
        if verdict == "BLOCKED" {
            problems += 1;
        }
        println!(
            "migration {} [{}] verdict={} operations={} from_revision={} to_revision={} backfilled={}",
            migration.manifest.id,
            state,
            verdict,
            migration.manifest.operations.len(),
            migration.manifest.from_revision.0,
            migration
                .to_revision
                .map(|r| r.0.to_string())
                .unwrap_or_else(|| "-".into()),
            migration.backfilled
        );
        match &migration.validation {
            Some(report) => println!(
                "  validation: {} ({} error(s))",
                if report.ok { "ok" } else { "FAILED" },
                report.errors.len()
            ),
            None => println!("  validation: not run yet"),
        }
        if let Some(reason) = &migration.blocked_reason {
            println!("  blocked: {reason}");
        }
        println!(
            "  history: {} transition(s), last: {}",
            migration.history.len(),
            migration
                .history
                .last()
                .map(|(s, _, note)| format!("{} {note}", s.as_str()))
                .unwrap_or_else(|| "-".into())
        );
    }
    if flags.has("--strict") && problems > 0 {
        return Err(format!("{problems} migration(s) blocked/failed"));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Project generator: vazi init <name> --language typescript|python|rust
// ---------------------------------------------------------------------------

fn init_command(args: &[String]) -> CmdResult {
    let flags = Flags::parse(
        args,
        &["--language", "--dir", "--sdk-path", "--framework"],
        &[],
    )?;
    let name = flags
        .positional
        .first()
        .ok_or("usage: vazi init <name> --language typescript|python|rust")?
        .clone();
    if name.is_empty()
        || !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        || name.starts_with('-')
    {
        return Err(format!(
            "invalid project name {name:?} (letters, digits, '-' and '_' only)"
        ));
    }
    let language = flags.get("--language").unwrap_or("typescript");
    if !matches!(language, "typescript" | "python" | "rust") {
        return Err(format!(
            "unknown --language {language}; expected typescript|python|rust"
        ));
    }
    // Phase C framework scaffolds (each generated app actually runs
    // after installing the framework; verified in Phase C).
    let framework = flags.get("--framework");
    if let Some(framework) = framework {
        let valid = matches!(
            (language, framework),
            ("typescript", "express")
                | ("typescript", "fastify")
                | ("typescript", "drizzle")
                | ("python", "fastapi")
                | ("python", "flask")
                | ("python", "sqlalchemy")
                | ("python", "django")
        );
        if !valid {
            return Err(format!(
                "unsupported --framework {framework} for --language {language};                  typescript: express|fastify|drizzle, python: fastapi|flask|sqlalchemy|django"
            ));
        }
    }
    let parent = flags.get("--dir").unwrap_or(".");
    let root = Path::new(parent).join(&name);
    if root.exists()
        && std::fs::read_dir(&root)
            .map(|mut d| d.next().is_some())
            .unwrap_or(false)
    {
        return Err(format!(
            "{} already exists and is not empty; refusing to overwrite",
            root.display()
        ));
    }
    std::fs::create_dir_all(&root).map_err(|e| e.to_string())?;

    // SDK location: explicit flag, else search upward from cwd for the
    // VAZI checkout, else a documented placeholder path.
    let sdk_root = flags
        .get("--sdk-path")
        .map(PathBuf::from)
        .or_else(find_sdk_root);
    let sdk_for = |lang_dir: &str| -> String {
        match &sdk_root {
            Some(root) => root.join(lang_dir).display().to_string(),
            None => format!("../vazi-db/sdk/{lang_dir}"),
        }
    };

    let write = |relative: &str, content: &str| -> CmdResult {
        let path = root.join(relative);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        }
        std::fs::write(&path, content).map_err(|e| e.to_string())?;
        println!("  {}", path.display());
        Ok(())
    };

    println!(
        "creating VAZI {language} project {name} in {}",
        root.display()
    );
    write(
        "vazi.yaml",
        &format!(
            "# VAZI project config — validate with `vazi config validate vazi.yaml`.\n\
             # Environment overrides: VAZI_HOST, VAZI_PORT, VAZI_DATABASE,\n\
             # VAZI_DATA_DIR, VAZI_USER, VAZI_SCHEMA_REVISION.\n\
             name: {name}\n\
             language: {language}\n\
             database:\n  name: {name}\n  data_dir: ./vazi-data\n\
             server:\n  host: 127.0.0.1\n  port: 7654\n  http_port: 7655\n\
             client:\n  username: admin\n"
        ),
    )?;

    match language {
        "typescript" => {
            let sdk = sdk_for("typescript");
            write(
                "package.json",
                &format!(
                    "{{\n  \"name\": \"{name}\",\n  \"version\": \"0.1.0\",\n  \"private\": true,\n  \"description\": \"Vazi DB TypeScript project (generated by vazi init)\",\n  \"main\": \"src/main.js\",\n  \"scripts\": {{\n    \"start\": \"node src/main.js\"\n  }},\n  \"dependencies\": {{\n    \"@vazi/database\": \"file:{sdk}\"\n  }}\n}}\n"
                ),
            )?;
            write(
                "src/main.js",
                &format!(
                    "'use strict';\n\
                     // Generated by `vazi init`. Start a server first:\n\
                     //   VAZI_ADMIN_PASSWORD=... vazi server start --data-dir ./vazi-data --detach\n\
                     // Then: VAZI_PASSWORD=... npm start\n\
                     // VAZI_SDK_PATH overrides the SDK location (default: {sdk}).\n\
                     const sdkPath = process.env.VAZI_SDK_PATH || '{sdk}';\n\
                     const {{ VaziClient, money }} = require(sdkPath);\n\n\
                     (async () => {{\n  \
                     const client = await VaziClient.connect({{\n    \
                     host: process.env.VAZI_HOST || '127.0.0.1',\n    \
                     port: Number(process.env.VAZI_PORT || 7654),\n    \
                     username: process.env.VAZI_USER || 'admin',\n    \
                     password: process.env.VAZI_PASSWORD || '',\n  }});\n  \
                     console.log(`connected database=${{client.database}} revision=${{client.pinnedRevision}} role=${{client.role}}`);\n  \
                     await client.query('CREATE TABLE IF NOT EXISTS users (id BIGINT PRIMARY KEY, name TEXT, balance MONEY(USD))');\n  \
                     await client.query('DELETE FROM users WHERE id = ?', [1]);\n  \
                     await client.transaction(async (tx) => {{\n    \
                     await tx.query('INSERT INTO users VALUES (?, ?, ?)', [1, 'Ibrahim', money(1050n, 'USD')]);\n  }});\n  \
                     const res = await client.query('SELECT id, name, balance FROM users ORDER BY id');\n  \
                     for (const row of res.rows) console.log(row);\n  \
                     await client.ping();\n  \
                     await client.close();\n}})().catch((err) => {{\n  console.error(err);\n  process.exit(1);\n}});\n"
                ),
            )?;
        }
        "python" => {
            let sdk = sdk_for("python");
            write(
                "pyproject.toml",
                &format!(
                    "[project]\nname = \"{name}\"\nversion = \"0.1.0\"\ndescription = \"Vazi DB Python project (generated by vazi init)\"\nrequires-python = \">=3.10\"\ndependencies = []\n\n# The VAZI Python SDK is used from a local checkout for now:\n#   {sdk}\n# Set VAZI_SDK_PYTHON to override its location.\n"
                ),
            )?;
            write(
                "main.py",
                &format!(
                    "\"\"\"Generated by `vazi init`. Start a server first:\n    VAZI_ADMIN_PASSWORD=... vazi server start --data-dir ./vazi-data --detach\nThen: VAZI_PASSWORD=... python3 main.py\nVAZI_SDK_PYTHON overrides the SDK location (default: {sdk}).\n\"\"\"\n\nimport os\nimport sys\n\nsys.path.insert(0, os.environ.get(\"VAZI_SDK_PYTHON\", \"{sdk}\"))\n\nfrom vazi import ConnectOptions, VaziClient, Money  # noqa: E402\n\n\ndef main():\n    client = VaziClient.connect(\n        ConnectOptions(\n            host=os.environ.get(\"VAZI_HOST\", \"127.0.0.1\"),\n            port=int(os.environ.get(\"VAZI_PORT\", \"7654\")),\n            username=os.environ.get(\"VAZI_USER\", \"admin\"),\n            password=os.environ.get(\"VAZI_PASSWORD\", \"\"),\n        )\n    )\n    print(\n        f\"connected database={{client.database}} \"\n        f\"revision={{client.pinned_revision}} role={{client.role}}\"\n    )\n    client.query(\n        \"CREATE TABLE IF NOT EXISTS users \"\n        \"(id BIGINT PRIMARY KEY, name TEXT, balance MONEY(USD))\"\n    )\n    client.query(\"DELETE FROM users WHERE id = ?\", [1])\n    client.transaction(\n        lambda tx: tx.query(\n            \"INSERT INTO users VALUES (?, ?, ?)\", [1, \"Ibrahim\", Money(1050, \"USD\")]\n        )\n    )\n    result = client.query(\"SELECT id, name, balance FROM users ORDER BY id\")\n    for row in result.rows:\n        print(row)\n    client.ping()\n    client.close()\n\n\nif __name__ == \"__main__\":\n    main()\n"
                ),
            )?;
        }
        "rust" => {
            let sdk = sdk_for("rust");
            write(
                "Cargo.toml",
                &format!(
                    "[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[dependencies]\nvazi-rs = {{ path = \"{sdk}\" }}\n"
                ),
            )?;
            write(
                "src/main.rs",
                "// Generated by `vazi init`. Start a server first:\n\
                 //   VAZI_ADMIN_PASSWORD=... vazi server start --data-dir ./vazi-data --detach\n\
                 // Then: VAZI_PASSWORD=... cargo run\n\n\
                 use vazi_rs::{ConnectOptions, VaziClient, Isolation, Money, Value};\n\n\
                 fn main() {\n    \
                 let port: u16 = std::env::var(\"VAZI_PORT\")\n        \
                 .ok()\n        \
                 .and_then(|p| p.parse().ok())\n        \
                 .unwrap_or(7654);\n    \
                 let password = std::env::var(\"VAZI_PASSWORD\").unwrap_or_default();\n    \
                 let mut client = VaziClient::connect(\n        \
                 ConnectOptions::new(\"127.0.0.1\", port)\n            \
                 .username(\"admin\")\n            \
                 .password(password),\n    )\n    .expect(\"connect to VAZI server\");\n    \
                 println!(\n        \
                 \"connected database={} revision={:?} role={:?}\",\n        \
                 client.database,\n        \
                 client.pinned_revision,\n        \
                 client.role.map(|r| r.as_str())\n    );\n    \
                 client\n        \
                 .query(\n            \
                 \"CREATE TABLE IF NOT EXISTS users (id BIGINT PRIMARY KEY, name TEXT, balance MONEY(USD))\",\n            &[],\n        )\n        .unwrap();\n    \
                 client\n        \
                 .query(\"DELETE FROM users WHERE id = ?\", &[Value::Int64(1)])\n        \
                 .unwrap();\n    \
                 client\n        \
                 .transaction(Isolation::Default, |tx| {\n            \
                 tx.query(\n                \
                 \"INSERT INTO users VALUES (?, ?, ?)\",\n                \
                 &[\n                    \
                 Value::Int64(1),\n                    \
                 Value::Text(\"Ibrahim\".into()),\n                    \
                 Value::Money(Money::new(1050, \"USD\").unwrap()),\n                ],\n            )?;\n            Ok(())\n        })\n        .unwrap();\n    \
                 let result = client\n        \
                 .query(\"SELECT id, name, balance FROM users ORDER BY id\", &[])\n        \
                 .unwrap();\n    \
                 for row in &result.rows {\n        println!(\"{row:?}\");\n    }\n    \
                 client.ping().unwrap();\n    \
                 client.close().unwrap();\n}\n",
            )?;
        }
        _ => unreachable!(),
    }

    if let Some(framework) = framework {
        write_framework_scaffold(&write, &name, language, framework, &sdk_for)?;
    }

    let run_cmd = match (language, framework) {
        ("typescript", Some("express")) | ("typescript", Some("fastify")) => {
            "npm install && VAZI_TOKEN=<token> npm start"
        }
        ("typescript", Some("drizzle")) => "npm install && VAZI_TOKEN=<token> npm start",
        ("python", Some("fastapi")) => {
            "pip install -r requirements.txt && VAZI_TOKEN=<token> uvicorn app:app"
        }
        ("python", Some("flask")) => {
            "pip install -r requirements.txt && VAZI_TOKEN=<token> flask --app app run"
        }
        ("python", Some(_)) => {
            "pip install -r requirements.txt && VAZI_TOKEN=<token> python3 main.py"
        }
        _ => match language {
            "typescript" => "npm install && VAZI_PASSWORD=<admin-password> npm start",
            "python" => "VAZI_PASSWORD=<admin-password> python3 main.py",
            _ => "VAZI_PASSWORD=<admin-password> cargo run",
        },
    };
    write(
        "README.md",
        &format!(
            "# {name}\n\nVazi DB {language} project, generated by `vazi init`.\n\n\
             ## Run\n\n\
             1. Start the server (first run creates the admin user):\n\n   ```bash\n   VAZI_ADMIN_PASSWORD=<choose-one> vazi server start --data-dir ./vazi-data --detach\n   ```\n\n\
             2. Run the example:\n\n   ```bash\n   {run_cmd}\n   ```\n\n\
             ## Config\n\n`vazi.yaml` holds project/server/client settings; validate it with\n`vazi config validate vazi.yaml`. `VAZI_HOST`, `VAZI_PORT`,\n`VAZI_DATABASE`, `VAZI_DATA_DIR`, `VAZI_USER` and\n`VAZI_SCHEMA_REVISION` environment variables override it.\n\n\
             ## Typed models\n\nGenerate models from the live schema revision:\n\n```bash\nvazi generate types ./vazi-data --lang {language} --revision 1\n```\n"
        ),
    )?;
    println!("done. Next: cd {} and see README.md", root.display());
    Ok(())
}

/// Phase C: `vazi init --framework …` scaffolds. Each generated app
/// is a real, runnable starting point (install the framework, start
/// vazi-server, create a token, run) — verified in Phase C against a
/// live server for express/fastify/drizzle/fastapi/flask/sqlalchemy/
/// django. Apps use the REST API + Bearer token (VAZI_TOKEN) so they
/// work identically in every framework.
fn write_framework_scaffold(
    write: &dyn Fn(&str, &str) -> CmdResult,
    name: &str,
    language: &str,
    framework: &str,
    sdk_for: &dyn Fn(&str) -> String,
) -> CmdResult {
    match (language, framework) {
        ("typescript", "express") | ("typescript", "fastify") => {
            let sdk = sdk_for("typescript");
            write(
                "package.json",
                &format!(
                    "{{\n  \"name\": \"{name}\",\n  \"version\": \"0.1.0\",\n  \"private\": true,\n  \"description\": \"Vazi DB + {framework} app (generated by vazi init)\",\n  \"main\": \"src/server.js\",\n  \"scripts\": {{ \"start\": \"node src/server.js\" }},\n  \"dependencies\": {{\n    \"@vazi/database\": \"file:{sdk}\",\n    \"{framework}\": \"^{}\"\n  }}\n}}\n",
                    if framework == "express" { "4.21.0" } else { "5.0.0" }
                ),
            )?;
            let server_js = if framework == "express" {
                EXPRESS_SERVER_JS
            } else {
                FASTIFY_SERVER_JS
            };
            write("src/server.js", server_js)?;
        }
        ("typescript", "drizzle") => {
            let sdk = sdk_for("typescript");
            // The drizzle adapter lives in integrations/typescript next
            // to the SDK checkout: sdk path is <root>/sdk/typescript.
            let integrations = Path::new(&sdk)
                .parent()
                .and_then(|p| p.parent())
                .map(|root| root.join("integrations/typescript").display().to_string())
                .unwrap_or_else(|| "../vazi-db/integrations/typescript".to_string());
            write(
                "package.json",
                &format!(
                    "{{\n  \"name\": \"{name}\",\n  \"version\": \"0.1.0\",\n  \"private\": true,\n  \"description\": \"Vazi DB + Drizzle ORM app (generated by vazi init)\",\n  \"main\": \"src/main.js\",\n  \"scripts\": {{ \"start\": \"node src/main.js\" }},\n  \"dependencies\": {{\n    \"@vazi/database\": \"file:{sdk}\",\n    \"drizzle-orm\": \"^0.44.0\"\n  }}\n}}\n"
                ),
            )?;
            write(
                "src/main.js",
                &DRIZZLE_MAIN_JS.replace("__INTEGRATIONS__", &integrations),
            )?;
        }
        ("python", "fastapi") => {
            write("requirements.txt", "fastapi>=0.110\nuvicorn>=0.29\n")?;
            write("app.py", FASTAPI_APP_PY)?;
        }
        ("python", "flask") => {
            write("requirements.txt", "flask>=3.0\n")?;
            write("app.py", FLASK_APP_PY)?;
        }
        ("python", "sqlalchemy") => {
            write("requirements.txt", "sqlalchemy>=2.0\n")?;
            write("main.py", SQLALCHEMY_MAIN_PY)?;
        }
        ("python", "django") => {
            write("requirements.txt", "django>=5.0\n")?;
            write("main.py", DJANGO_MAIN_PY)?;
        }
        _ => unreachable!("framework validated by caller"),
    }
    Ok(())
}

const EXPRESS_SERVER_JS: &str = r#"'use strict';
// Generated by `vazi init --framework express`.
// Start vazi-server, create a token (vazi token create <data-dir> app admin),
// then: npm install && VAZI_TOKEN=<token> npm start
const express = require('express');
const { RestClient, select, insertInto } = require('@vazi/database');

const rest = new RestClient({
  port: Number(process.env.VAZI_HTTP_PORT || 7655),
  token: process.env.VAZI_TOKEN || null,
});
const app = express();
app.use(express.json());

app.get('/health', async (req, res, next) => {
  try { res.json(await rest.health()); } catch (err) { next(err); }
});
app.get('/items', async (req, res, next) => {
  try {
    res.json(await select('items').columns('id', 'label', 'pts')
      .orderBy('id').execute(rest));
  } catch (err) { next(err); }
});
app.post('/items', async (req, res, next) => {
  try {
    const { id, label, pts = 0 } = req.body;
    const result = await insertInto('items').values({ id, label, pts }).execute(rest);
    res.status(201).json(result);
  } catch (err) { next(err); }
});
app.use((err, req, res, _next) => {
  res.status(400).json({ error: { code: err.code || 9002, message: err.message } });
});

const port = Number(process.env.PORT || 3000);
app.listen(port, () => console.log(`VAZI express app on :${port}`));
"#;

const FASTIFY_SERVER_JS: &str = r#"'use strict';
// Generated by `vazi init --framework fastify`.
// Start vazi-server, create a token, then:
//   npm install && VAZI_TOKEN=<token> npm start
const Fastify = require('fastify');
const { RestClient, select, insertInto } = require('@vazi/database');

const rest = new RestClient({
  port: Number(process.env.VAZI_HTTP_PORT || 7655),
  token: process.env.VAZI_TOKEN || null,
});
const app = Fastify({ logger: false });
app.setErrorHandler((err, req, reply) => {
  reply.code(400).send({ error: { code: err.code || 9002, message: err.message } });
});
app.get('/health', async () => rest.health());
app.get('/items', async () => {
  const { sql, params } = select('items').columns('id', 'label', 'pts').orderBy('id').build();
  return rest.query(sql, params);
});
app.post('/items', async (req, reply) => {
  const { id, label, pts = 0 } = req.body;
  const { sql, params } = insertInto('items').values({ id, label, pts }).build();
  const result = await rest.query(sql, params);
  reply.code(201);
  return result;
});

const port = Number(process.env.PORT || 3000);
app.listen({ port, host: '127.0.0.1' })
  .then(() => console.log(`VAZI fastify app on :${port}`));
"#;

const DRIZZLE_MAIN_JS: &str = r#"'use strict';
// Generated by `vazi init --framework drizzle`.
// Start vazi-server, create a token, then:
//   npm install && VAZI_TOKEN=<token> npm start
const { RestClient } = require('@vazi/database');
const { drizzle } = require('__INTEGRATIONS__/drizzle');
const { pgTable, bigint, text } = require('drizzle-orm/pg-core');
const { gt } = require('drizzle-orm');

const items = pgTable('items', {
  id: bigint('id', { mode: 'number' }).primaryKey(),
  label: text('label'),
  pts: bigint('pts', { mode: 'number' }),
});

(async () => {
  const rest = new RestClient({
    port: Number(process.env.VAZI_HTTP_PORT || 7655),
    token: process.env.VAZI_TOKEN || null,
  });
  await rest.query(
    'CREATE TABLE IF NOT EXISTS items (id BIGINT PRIMARY KEY, label TEXT, pts BIGINT)');
  const db = drizzle(rest);
  await db.insert(items).values({ id: 1, label: 'from-drizzle', pts: 10 });
  const rows = await db.select().from(items).where(gt(items.pts, 0)).orderBy(items.id);
  console.log(rows);
})().catch((err) => { console.error(err); process.exit(1); });
"#;

const FASTAPI_APP_PY: &str = r#""""Generated by `vazi init --framework fastapi`.

Start vazi-server, create a token, then:
  pip install -r requirements.txt
  VAZI_TOKEN=<token> uvicorn app:app
"""
import os
import sys
from pathlib import Path
from typing import Optional

# The VAZI Python SDK from a local checkout (set VAZI_SDK_PYTHON).
sys.path.insert(0, os.environ.get("VAZI_SDK_PYTHON", "../vazi-db/sdk/python"))

from fastapi import FastAPI, HTTPException  # noqa: E402
from pydantic import BaseModel  # noqa: E402

from vazi import RestClient, insert_into, select  # noqa: E402
from vazi.client import VaziError  # noqa: E402

rest = RestClient(
    port=int(os.environ.get("VAZI_HTTP_PORT", "7655")),
    token=os.environ.get("VAZI_TOKEN"),
)
app = FastAPI(title="VAZI FastAPI app")


class Item(BaseModel):
    id: int
    label: str
    pts: int = 0


def guard(fn):
    try:
        return fn()
    except VaziError as error:
        raise HTTPException(
            status_code=400,
            detail={"code": error.code, "message": str(error)},
        ) from None


@app.get("/health")
def health():
    return guard(rest.health)


@app.get("/items")
def list_items():
    sql, params = select("items").columns("id", "label", "pts").order_by("id").build()
    return guard(lambda: rest.query(sql, params))


@app.post("/items", status_code=201)
def create_item(item: Item):
    sql, params = (
        insert_into("items").columns("id", "label", "pts")
        .values(item.id, item.label, item.pts).build()
    )
    return guard(lambda: rest.query(sql, params))
"#;

const FLASK_APP_PY: &str = r#""""Generated by `vazi init --framework flask`.

Start vazi-server, create a token, then:
  pip install -r requirements.txt
  VAZI_TOKEN=<token> flask --app app run
"""
import os
import sys

sys.path.insert(0, os.environ.get("VAZI_SDK_PYTHON", "../vazi-db/sdk/python"))

from flask import Flask, jsonify, request  # noqa: E402

from vazi import RestClient, insert_into, select  # noqa: E402
from vazi.client import VaziError  # noqa: E402

rest = RestClient(
    port=int(os.environ.get("VAZI_HTTP_PORT", "7655")),
    token=os.environ.get("VAZI_TOKEN"),
)
app = Flask("vazi-flask-app")


@app.errorhandler(VaziError)
def handle_vazi_error(error):
    return jsonify({"error": {"code": error.code, "message": str(error)}}), 400


@app.get("/health")
def health():
    return jsonify(rest.health())


@app.get("/items")
def list_items():
    sql, params = select("items").columns("id", "label", "pts").order_by("id").build()
    return jsonify(rest.query(sql, params))


@app.post("/items")
def create_item():
    body = request.get_json(force=True)
    sql, params = (
        insert_into("items").columns("id", "label", "pts")
        .values(body["id"], body["label"], body.get("pts", 0)).build()
    )
    return jsonify(rest.query(sql, params)), 201
"#;

const SQLALCHEMY_MAIN_PY: &str = r#""""Generated by `vazi init --framework sqlalchemy`.

Start vazi-server, create a token, then:
  pip install -r requirements.txt
  VAZI_TOKEN=<token> VAZI_INTEGRATIONS_PYTHON=../vazi-db/integrations/python python3 main.py
"""
import os
import sys

sys.path.insert(0, os.environ.get(
    "VAZI_INTEGRATIONS_PYTHON", "../vazi-db/integrations/python"))
sys.path.insert(0, os.environ.get("VAZI_SDK_PYTHON", "../vazi-db/sdk/python"))

from sqlalchemy import Column, Integer, MetaData, String, Table, select  # noqa: E402
from sqlalchemy import create_engine  # noqa: E402
from sqlalchemy.dialects import registry  # noqa: E402

registry.register("vazi", "sqlalchemy_dialect", "VaziDialect")
port = os.environ.get("VAZI_HTTP_PORT", "7655")
engine = create_engine(
    f"vazi://127.0.0.1:{port}/db",
    connect_args={"token": os.environ.get("VAZI_TOKEN")},
)

metadata = MetaData()
items = Table(
    "items", metadata,
    Column("id", Integer, primary_key=True),
    Column("label", String(100)),
    Column("pts", Integer),
)
metadata.create_all(engine)
with engine.begin() as conn:
    conn.execute(items.insert().values(id=2, label="from-sqlalchemy", pts=10))
with engine.connect() as conn:
    print(conn.execute(select(items).order_by(items.c.id)).all())
"#;

const DJANGO_MAIN_PY: &str = r#""""Generated by `vazi init --framework django`.

Start vazi-server, create a token, then:
  pip install -r requirements.txt
  VAZI_TOKEN=<token> VAZI_INTEGRATIONS_PYTHON=../vazi-db/integrations/python python3 main.py

This is a minimal runnable Django setup (settings inline); move the
DATABASES block into your project's settings.py for a real project.
"""
import os
import sys

integrations = os.environ.get(
    "VAZI_INTEGRATIONS_PYTHON", "../vazi-db/integrations/python")
sys.path.insert(0, os.path.join(integrations, "django_backend"))
sys.path.insert(0, os.environ.get("VAZI_SDK_PYTHON", "../vazi-db/sdk/python"))

import django  # noqa: E402
from django.conf import settings  # noqa: E402

settings.configure(
    DEBUG=True,
    DATABASES={"default": {
        "ENGINE": "vazi_backend",
        "NAME": "db",
        "HOST": "127.0.0.1",
        "PORT": os.environ.get("VAZI_HTTP_PORT", "7655"),
        "OPTIONS": {"token": os.environ.get("VAZI_TOKEN")},
    }},
    INSTALLED_APPS=["django.contrib.contenttypes"],
    USE_TZ=True,
)
django.setup()

from django.db import connection, models  # noqa: E402


class Item(models.Model):
    id = models.BigIntegerField(primary_key=True)
    label = models.CharField(max_length=100)
    pts = models.IntegerField(default=0)

    class Meta:
        app_label = "vazi_app"
        db_table = "items"


if "items" not in connection.introspection.table_names():
    with connection.schema_editor() as editor:
        editor.create_model(Item)
Item.objects.create(id=3, label="from-django", pts=10)
print(list(Item.objects.order_by("id").values()))
"#;

/// Walk up from cwd looking for an VAZI checkout (`sdk/typescript`).
fn find_sdk_root() -> Option<PathBuf> {
    let mut dir = std::env::current_dir().ok()?;
    loop {
        if dir.join("sdk/typescript/package.json").exists() && dir.join("crates/vazi-cli").exists()
        {
            return Some(dir.join("sdk"));
        }
        if !dir.pop() {
            return None;
        }
    }
}

// ---------------------------------------------------------------------------
// Import tools: CSV / JSON / SQL-dump subset.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub enum ImportValue {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Text(String),
    /// Nested JSON kept verbatim for JSON columns.
    Json(String),
}

#[derive(Debug, Clone)]
pub struct ImportColumn {
    pub name: String,
    /// VAZI SQL type display, e.g. BIGINT, TEXT, DECIMAL(12,2).
    pub sql_type: String,
    pub primary_key: bool,
    pub not_null: bool,
    pub unique: bool,
}

#[derive(Debug, Clone)]
pub struct ImportTable {
    pub name: String,
    pub columns: Vec<ImportColumn>,
    /// Rows aligned with `columns` (missing values are Null).
    pub rows: Vec<Vec<ImportValue>>,
    /// True when the source declared the table (SQL CREATE TABLE).
    pub declared: bool,
}

#[derive(Debug, Default)]
pub struct ImportPlan {
    pub format: String,
    pub tables: Vec<ImportTable>,
    /// Constructs the parser saw but does not support — never silent.
    pub unsupported: Vec<String>,
    pub notes: Vec<String>,
}

fn sanitize_ident(name: &str) -> String {
    let mut out: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect();
    while out.starts_with('_') {
        out.remove(0);
    }
    if out.is_empty()
        || out
            .chars()
            .next()
            .map(|c| c.is_ascii_digit())
            .unwrap_or(false)
    {
        out = format!("t_{out}");
    }
    out
}

fn infer_column_type(values: &[&ImportValue]) -> String {
    let mut seen_int = false;
    let mut seen_float = false;
    let mut seen_bool = false;
    let mut seen_date = false;
    let mut seen_json = false;
    let mut seen_text = false;
    for value in values {
        match value {
            ImportValue::Null => {}
            ImportValue::Bool(_) => seen_bool = true,
            ImportValue::Int(_) => seen_int = true,
            ImportValue::Float(_) => seen_float = true,
            ImportValue::Json(_) => seen_json = true,
            ImportValue::Text(s) => {
                if is_date_literal(s) {
                    seen_date = true;
                } else {
                    seen_text = true;
                }
            }
        }
    }
    let kinds = [
        seen_int, seen_float, seen_bool, seen_date, seen_json, seen_text,
    ]
    .iter()
    .filter(|k| **k)
    .count();
    if kinds == 0 {
        return "TEXT".to_string();
    }
    if seen_text || kinds > 1 && !(seen_int && seen_float && kinds == 2) {
        return "TEXT".to_string();
    }
    if seen_float {
        "DOUBLE".to_string()
    } else if seen_int {
        "BIGINT".to_string()
    } else if seen_bool {
        "BOOLEAN".to_string()
    } else if seen_date {
        "DATE".to_string()
    } else {
        "JSON".to_string()
    }
}

fn is_date_literal(s: &str) -> bool {
    let bytes = s.as_bytes();
    bytes.len() == 10
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && s.chars()
            .enumerate()
            .all(|(i, c)| i == 4 || i == 7 || c.is_ascii_digit())
}

/// Parse a CSV document (header row required). Handles quoted fields,
/// `""` escapes, CRLF, and `,`/`;`/tab delimiter detection.
pub fn parse_csv(text: &str, table: &str) -> Result<ImportPlan, String> {
    let first_line = text.lines().next().unwrap_or("");
    let delimiter = [',', ';', '\t']
        .into_iter()
        .max_by_key(|d| first_line.matches(*d).count())
        .unwrap_or(',');
    let records = csv_records(text, delimiter)?;
    if records.is_empty() {
        return Err("CSV file is empty (a header row is required)".into());
    }
    let header: Vec<String> = records[0]
        .iter()
        .map(|h| sanitize_ident(h.trim()))
        .collect();
    if header.iter().any(|h| h.is_empty()) {
        return Err("CSV header contains an empty column name".into());
    }
    let mut rows: Vec<Vec<ImportValue>> = Vec::new();
    for (index, record) in records.iter().skip(1).enumerate() {
        if record.len() == 1 && record[0].trim().is_empty() {
            continue; // blank line
        }
        if record.len() != header.len() {
            return Err(format!(
                "CSV row {} has {} field(s), header has {}",
                index + 2,
                record.len(),
                header.len()
            ));
        }
        rows.push(record.iter().map(|cell| csv_cell_value(cell)).collect());
    }
    let columns = header
        .iter()
        .enumerate()
        .map(|(i, name)| ImportColumn {
            name: name.clone(),
            sql_type: infer_column_type(&rows.iter().map(|r| &r[i]).collect::<Vec<_>>()),
            primary_key: false,
            not_null: false,
            unique: false,
        })
        .collect();
    Ok(ImportPlan {
        format: "csv".into(),
        tables: vec![ImportTable {
            name: sanitize_ident(table),
            columns,
            rows,
            declared: false,
        }],
        unsupported: Vec::new(),
        notes: vec![format!("delimiter {:?}", delimiter)],
    })
}

fn csv_cell_value(cell: &str) -> ImportValue {
    let trimmed = cell.trim();
    if trimmed.is_empty() {
        return ImportValue::Null;
    }
    match trimmed.to_ascii_lowercase().as_str() {
        "true" => return ImportValue::Bool(true),
        "false" => return ImportValue::Bool(false),
        _ => {}
    }
    if let Ok(v) = trimmed.parse::<i64>() {
        // Keep leading-zero codes ("007") as text.
        if !(trimmed.len() > 1 && trimmed.starts_with('0') && !trimmed.starts_with("0."))
            && !(trimmed.len() > 2 && trimmed.starts_with("-0"))
        {
            return ImportValue::Int(v);
        }
    }
    if let Ok(v) = trimmed.parse::<f64>() {
        if trimmed.chars().any(|c| c.is_ascii_digit())
            && trimmed
                .chars()
                .all(|c| c.is_ascii_digit() || matches!(c, '.' | '-' | '+' | 'e' | 'E'))
        {
            return ImportValue::Float(v);
        }
    }
    ImportValue::Text(cell.to_string())
}

fn csv_records(text: &str, delimiter: char) -> Result<Vec<Vec<String>>, String> {
    let mut records = Vec::new();
    let mut record: Vec<String> = Vec::new();
    let mut field = String::new();
    let mut chars = text.chars().peekable();
    let mut in_quotes = false;
    let mut field_started = false;
    while let Some(c) = chars.next() {
        if in_quotes {
            if c == '"' {
                if chars.peek() == Some(&'"') {
                    field.push('"');
                    chars.next();
                } else {
                    in_quotes = false;
                }
            } else {
                field.push(c);
            }
            continue;
        }
        match c {
            '"' if !field_started => {
                in_quotes = true;
                field_started = true;
            }
            c if c == delimiter => {
                record.push(std::mem::take(&mut field));
                field_started = false;
            }
            '\n' => {
                record.push(std::mem::take(&mut field));
                field_started = false;
                records.push(std::mem::take(&mut record));
            }
            '\r' => {}
            _ => {
                field.push(c);
                field_started = true;
            }
        }
    }
    if in_quotes {
        return Err("CSV file ends inside a quoted field".into());
    }
    if field_started || !field.is_empty() || !record.is_empty() {
        record.push(field);
        records.push(record);
    }
    Ok(records)
}

// -- Minimal JSON parser (import only; objects/arrays/strings/numbers) --

#[derive(Debug, Clone, PartialEq)]
enum JsonValue {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Text(String),
    Array(Vec<JsonValue>),
    Object(Vec<(String, JsonValue)>),
}

struct JsonParser<'a> {
    chars: std::iter::Peekable<std::str::Chars<'a>>,
}

impl<'a> JsonParser<'a> {
    fn new(text: &'a str) -> Self {
        Self {
            chars: text.chars().peekable(),
        }
    }

    fn skip_ws(&mut self) {
        while matches!(self.chars.peek(), Some(c) if c.is_whitespace()) {
            self.chars.next();
        }
    }

    fn expect(&mut self, expected: char) -> Result<(), String> {
        self.skip_ws();
        match self.chars.next() {
            Some(c) if c == expected => Ok(()),
            other => Err(format!("JSON: expected {expected:?}, got {other:?}")),
        }
    }

    fn value(&mut self) -> Result<JsonValue, String> {
        self.skip_ws();
        match self.chars.peek() {
            Some('{') => {
                self.chars.next();
                let mut entries = Vec::new();
                self.skip_ws();
                if self.chars.peek() == Some(&'}') {
                    self.chars.next();
                    return Ok(JsonValue::Object(entries));
                }
                loop {
                    let key = match self.value()? {
                        JsonValue::Text(s) => s,
                        _ => return Err("JSON: object key must be a string".into()),
                    };
                    self.expect(':')?;
                    let value = self.value()?;
                    entries.push((key, value));
                    self.skip_ws();
                    match self.chars.next() {
                        Some(',') => continue,
                        Some('}') => break,
                        other => return Err(format!("JSON: expected ',' or '}}', got {other:?}")),
                    }
                }
                Ok(JsonValue::Object(entries))
            }
            Some('[') => {
                self.chars.next();
                let mut items = Vec::new();
                self.skip_ws();
                if self.chars.peek() == Some(&']') {
                    self.chars.next();
                    return Ok(JsonValue::Array(items));
                }
                loop {
                    items.push(self.value()?);
                    self.skip_ws();
                    match self.chars.next() {
                        Some(',') => continue,
                        Some(']') => break,
                        other => return Err(format!("JSON: expected ',' or ']', got {other:?}")),
                    }
                }
                Ok(JsonValue::Array(items))
            }
            Some('"') => Ok(JsonValue::Text(self.string()?)),
            Some(_) => self.literal(),
            None => Err("JSON: unexpected end of input".into()),
        }
    }

    fn string(&mut self) -> Result<String, String> {
        self.expect('"')?;
        let mut out = String::new();
        loop {
            match self.chars.next() {
                None => return Err("JSON: unterminated string".into()),
                Some('"') => return Ok(out),
                Some('\\') => match self.chars.next() {
                    Some('"') => out.push('"'),
                    Some('\\') => out.push('\\'),
                    Some('/') => out.push('/'),
                    Some('b') => out.push('\u{0008}'),
                    Some('f') => out.push('\u{000c}'),
                    Some('n') => out.push('\n'),
                    Some('r') => out.push('\r'),
                    Some('t') => out.push('\t'),
                    Some('u') => {
                        let hex: String = self.chars.by_ref().take(4).collect();
                        let code = u32::from_str_radix(&hex, 16)
                            .map_err(|_| "JSON: bad \\u escape".to_string())?;
                        // Surrogate pairs: combine when followed by \uXXXX low.
                        if (0xd800..0xdc00).contains(&code) {
                            let mut clone = self.chars.clone();
                            if clone.next() == Some('\\') && clone.next() == Some('u') {
                                let low_hex: String = clone.by_ref().take(4).collect();
                                if let Ok(low) = u32::from_str_radix(&low_hex, 16) {
                                    if (0xdc00..0xe000).contains(&low) {
                                        self.chars = clone;
                                        let combined =
                                            0x10000 + ((code - 0xd800) << 10) + (low - 0xdc00);
                                        out.push(char::from_u32(combined).unwrap_or('\u{fffd}'));
                                        continue;
                                    }
                                }
                            }
                            out.push('\u{fffd}');
                        } else {
                            out.push(char::from_u32(code).unwrap_or('\u{fffd}'));
                        }
                    }
                    other => return Err(format!("JSON: bad escape {other:?}")),
                },
                Some(c) => out.push(c),
            }
        }
    }

    fn literal(&mut self) -> Result<JsonValue, String> {
        let mut token = String::new();
        while let Some(&c) = self.chars.peek() {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '+' | '.') {
                token.push(c);
                self.chars.next();
            } else {
                break;
            }
        }
        match token.as_str() {
            "null" => Ok(JsonValue::Null),
            "true" => Ok(JsonValue::Bool(true)),
            "false" => Ok(JsonValue::Bool(false)),
            _ => {
                if let Ok(v) = token.parse::<i64>() {
                    Ok(JsonValue::Int(v))
                } else if let Ok(v) = token.parse::<f64>() {
                    Ok(JsonValue::Float(v))
                } else {
                    Err(format!("JSON: invalid literal {token:?}"))
                }
            }
        }
    }
}

fn json_to_import(value: &JsonValue) -> ImportValue {
    match value {
        JsonValue::Null => ImportValue::Null,
        JsonValue::Bool(b) => ImportValue::Bool(*b),
        JsonValue::Int(v) => ImportValue::Int(*v),
        JsonValue::Float(v) => ImportValue::Float(*v),
        JsonValue::Text(s) => ImportValue::Text(s.clone()),
        JsonValue::Array(_) | JsonValue::Object(_) => ImportValue::Json(json_serialize(value)),
    }
}

fn json_serialize(value: &JsonValue) -> String {
    match value {
        JsonValue::Null => "null".into(),
        JsonValue::Bool(b) => b.to_string(),
        JsonValue::Int(v) => v.to_string(),
        JsonValue::Float(v) => v.to_string(),
        JsonValue::Text(s) => format!(
            "\"{}\"",
            s.replace('\\', "\\\\")
                .replace('"', "\\\"")
                .replace('\n', "\\n")
                .replace('\r', "\\r")
                .replace('\t', "\\t")
        ),
        JsonValue::Array(items) => format!(
            "[{}]",
            items
                .iter()
                .map(json_serialize)
                .collect::<Vec<_>>()
                .join(",")
        ),
        JsonValue::Object(entries) => format!(
            "{{{}}}",
            entries
                .iter()
                .map(|(k, v)| format!(
                    "{}:{}",
                    json_serialize(&JsonValue::Text(k.clone())),
                    json_serialize(v)
                ))
                .collect::<Vec<_>>()
                .join(",")
        ),
    }
}

/// Parse a JSON array of objects (or a single object) into one table.
pub fn parse_json_import(text: &str, table: &str) -> Result<ImportPlan, String> {
    let mut parser = JsonParser::new(text);
    let root = parser.value()?;
    parser.skip_ws();
    if parser.chars.next().is_some() {
        return Err("JSON: trailing content after the top-level value".into());
    }
    let objects = match root {
        JsonValue::Array(items) => items,
        JsonValue::Object(_) => vec![root],
        _ => return Err("JSON import expects an array of objects (or one object)".into()),
    };
    let mut column_names: Vec<String> = Vec::new();
    let mut raw_rows: Vec<Vec<(String, ImportValue)>> = Vec::new();
    for (index, item) in objects.iter().enumerate() {
        let JsonValue::Object(entries) = item else {
            return Err(format!("JSON row {} is not an object", index + 1));
        };
        let mut row = Vec::new();
        for (key, value) in entries {
            let name = sanitize_ident(key);
            if !column_names.contains(&name) {
                column_names.push(name.clone());
            }
            row.push((name, json_to_import(value)));
        }
        raw_rows.push(row);
    }
    let rows: Vec<Vec<ImportValue>> = raw_rows
        .iter()
        .map(|row| {
            column_names
                .iter()
                .map(|name| {
                    row.iter()
                        .find(|(n, _)| n == name)
                        .map(|(_, v)| v.clone())
                        .unwrap_or(ImportValue::Null)
                })
                .collect()
        })
        .collect();
    let columns = column_names
        .iter()
        .enumerate()
        .map(|(i, name)| ImportColumn {
            name: name.clone(),
            sql_type: infer_column_type(&rows.iter().map(|r| &r[i]).collect::<Vec<_>>()),
            primary_key: false,
            not_null: false,
            unique: false,
        })
        .collect();
    Ok(ImportPlan {
        format: "json".into(),
        tables: vec![ImportTable {
            name: sanitize_ident(table),
            columns,
            rows,
            declared: false,
        }],
        unsupported: Vec::new(),
        notes: Vec::new(),
    })
}

// -- SQL dump subset: CREATE TABLE + INSERT (PG / MySQL / SQLite) ------

fn split_sql_statements(text: &str) -> Vec<String> {
    let mut statements = Vec::new();
    let mut current = String::new();
    let mut chars = text.chars().peekable();
    let mut in_single = false;
    let mut in_double = false;
    let mut in_backtick = false;
    while let Some(c) = chars.next() {
        if in_single {
            current.push(c);
            if c == '\'' {
                if chars.peek() == Some(&'\'') {
                    current.push(chars.next().unwrap());
                } else {
                    in_single = false;
                }
            } else if c == '\\' {
                if let Some(next) = chars.next() {
                    current.push(next);
                }
            }
            continue;
        }
        if in_double {
            current.push(c);
            if c == '"' {
                in_double = false;
            }
            continue;
        }
        if in_backtick {
            current.push(c);
            if c == '`' {
                in_backtick = false;
            }
            continue;
        }
        match c {
            '\'' => {
                in_single = true;
                current.push(c);
            }
            '"' => {
                in_double = true;
                current.push(c);
            }
            '`' => {
                in_backtick = true;
                current.push(c);
            }
            '-' if chars.peek() == Some(&'-') => {
                // line comment
                for next in chars.by_ref() {
                    if next == '\n' {
                        current.push('\n');
                        break;
                    }
                }
            }
            '/' if chars.peek() == Some(&'*') => {
                chars.next();
                let mut prev = '\0';
                for next in chars.by_ref() {
                    if prev == '*' && next == '/' {
                        break;
                    }
                    prev = next;
                }
                current.push(' ');
            }
            '#' => {
                for next in chars.by_ref() {
                    if next == '\n' {
                        current.push('\n');
                        break;
                    }
                }
            }
            ';' => {
                let stmt = current.trim().to_string();
                if !stmt.is_empty() {
                    statements.push(stmt);
                }
                current.clear();
            }
            _ => current.push(c),
        }
    }
    let stmt = current.trim().to_string();
    if !stmt.is_empty() {
        statements.push(stmt);
    }
    statements
}

/// Split on top-level commas (respecting parens and quotes).
fn split_top_level(text: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut depth = 0i32;
    let mut in_single = false;
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        if in_single {
            current.push(c);
            if c == '\'' {
                if chars.peek() == Some(&'\'') {
                    current.push(chars.next().unwrap());
                } else {
                    in_single = false;
                }
            } else if c == '\\' {
                if let Some(next) = chars.next() {
                    current.push(next);
                }
            }
            continue;
        }
        match c {
            '\'' => {
                in_single = true;
                current.push(c);
            }
            '(' => {
                depth += 1;
                current.push(c);
            }
            ')' => {
                depth -= 1;
                current.push(c);
            }
            ',' if depth == 0 => {
                parts.push(current.trim().to_string());
                current.clear();
            }
            _ => current.push(c),
        }
    }
    if !current.trim().is_empty() {
        parts.push(current.trim().to_string());
    }
    parts
}

fn unquote_ident(token: &str) -> String {
    let token = token.trim();
    let token = token
        .rsplit('.')
        .next()
        .unwrap_or(token)
        .trim()
        .trim_matches(|c| c == '"' || c == '`' || c == '[' || c == ']');
    sanitize_ident(token)
}

/// Map a source SQL type to an VAZI type. Returns (type, note).
fn map_sql_type(raw: &str, unsupported: &mut Vec<String>) -> String {
    let lower = raw.to_ascii_lowercase();
    let base: String = lower
        .chars()
        .take_while(|c| c.is_ascii_alphabetic() || *c == ' ')
        .collect();
    let base = base.trim();
    let params: Option<(u32, u32)> = lower
        .split_once('(')
        .and_then(|(_, rest)| rest.split_once(')'))
        .map(|(inside, _)| {
            let mut parts = inside
                .split(',')
                .map(|p| p.trim().parse::<u32>().unwrap_or(0));
            (parts.next().unwrap_or(0), parts.next().unwrap_or(0))
        });
    match base {
        "smallint" | "int2" | "tinyint" => "SMALLINT".into(),
        "int" | "integer" | "int4" | "mediumint" | "serial" => "INT".into(),
        "bigint" | "int8" | "bigserial" | "long" => "BIGINT".into(),
        "boolean" | "bool" => "BOOLEAN".into(),
        "real" | "float" | "float4" | "double" | "double precision" | "float8" => "DOUBLE".into(),
        "decimal" | "numeric" | "dec" => match params {
            Some((p, s)) if p > 0 => format!("DECIMAL({p},{s})"),
            _ => "DECIMAL(18,2)".into(),
        },
        "money" => {
            unsupported.push("MONEY column imported as MONEY(USD); source currency unknown".into());
            "MONEY(USD)".into()
        }
        "uuid" => "UUID".into(),
        "json" | "jsonb" => "JSON".into(),
        "date" => "DATE".into(),
        "time" | "time without time zone" => "TIME".into(),
        "timestamp"
        | "datetime"
        | "timestamp without time zone"
        | "timestamp with time zone"
        | "timestamptz" => "TIMESTAMP".into(),
        "blob" | "bytea" | "binary" | "varbinary" | "tinyblob" | "mediumblob" | "longblob" => {
            "BINARY".into()
        }
        "text" | "varchar" | "char" | "character" | "character varying" | "nvarchar" | "nchar"
        | "tinytext" | "mediumtext" | "longtext" | "clob" | "citext" | "name" => "TEXT".into(),
        other => {
            unsupported.push(format!(
                "column type {other:?} has no VAZI mapping; imported as TEXT"
            ));
            "TEXT".into()
        }
    }
}

fn parse_create_table(stmt: &str, unsupported: &mut Vec<String>) -> Result<ImportTable, String> {
    // CREATE TABLE [IF NOT EXISTS] name ( ... ) [table options]
    let open = stmt
        .find('(')
        .ok_or_else(|| format!("CREATE TABLE without column list: {stmt:.80}"))?;
    let close = stmt
        .rfind(')')
        .ok_or_else(|| "CREATE TABLE without closing paren".to_string())?;
    let head = &stmt[..open];
    let name_token = head
        .split_whitespace()
        .last()
        .ok_or("CREATE TABLE without a name")?;
    let name = unquote_ident(name_token);
    let body = &stmt[open + 1..close];
    let mut columns: Vec<ImportColumn> = Vec::new();
    let mut table_pk: Option<String> = None;
    for part in split_top_level(body) {
        let upper = part.to_ascii_uppercase();
        let first = upper.split_whitespace().next().unwrap_or("");
        match first {
            "PRIMARY" => {
                // PRIMARY KEY (col, ...) — VAZI supports single-column PKs.
                if let Some(inner) = part
                    .split_once('(')
                    .and_then(|(_, rest)| rest.split_once(')'))
                    .map(|(inside, _)| inside.to_string())
                {
                    let cols: Vec<&str> = inner.split(',').collect();
                    if cols.len() == 1 {
                        table_pk = Some(unquote_ident(cols[0]));
                    } else {
                        unsupported.push(format!(
                            "composite PRIMARY KEY ({inner}) on {name}: VAZI supports single-column PKs; imported without PK"
                        ));
                    }
                }
            }
            "FOREIGN" | "CONSTRAINT" | "CHECK" | "UNIQUE" | "KEY" | "INDEX" | "FULLTEXT"
            | "SPATIAL" => {
                unsupported.push(format!(
                    "{first} constraint on {name} is not imported: {part:.100}"
                ));
            }
            _ => {
                // name type [constraints...]
                let mut tokens = part.splitn(2, |c: char| c.is_whitespace());
                let col_name = unquote_ident(tokens.next().unwrap_or(""));
                let rest = tokens.next().unwrap_or("").trim();
                if col_name.is_empty() || rest.is_empty() {
                    unsupported.push(format!(
                        "unparseable column definition on {name}: {part:.100}"
                    ));
                    continue;
                }
                // Type may be two words (double precision, timestamp with...).
                let rest_upper = rest.to_ascii_uppercase();
                let type_len = if rest_upper.starts_with("DOUBLE PRECISION") {
                    "double precision".len()
                } else if rest_upper.starts_with("TIMESTAMP WITH TIME ZONE") {
                    "timestamp with time zone".len()
                } else if rest_upper.starts_with("TIMESTAMP WITHOUT TIME ZONE") {
                    "timestamp without time zone".len()
                } else if rest_upper.starts_with("CHARACTER VARYING") {
                    "character varying".len()
                } else {
                    rest.find(|c: char| c.is_whitespace() && c != '(')
                        .unwrap_or(rest.len())
                };
                // Include (p,s) params when directly attached.
                let mut type_end = type_len;
                if rest[type_end..].starts_with('(') {
                    if let Some(close_paren) = rest[type_end..].find(')') {
                        type_end += close_paren + 1;
                    }
                }
                let raw_type = &rest[..type_end];
                let constraints = rest[type_end..].to_ascii_uppercase();
                let sql_type = map_sql_type(raw_type, unsupported);
                if constraints.contains("REFERENCES") {
                    unsupported.push(format!(
                        "FOREIGN KEY reference on {name}.{col_name} is not imported"
                    ));
                }
                if constraints.contains("CHECK") {
                    unsupported.push(format!(
                        "CHECK constraint on {name}.{col_name} is not imported"
                    ));
                }
                if constraints.contains("AUTO_INCREMENT")
                    || constraints.contains("AUTOINCREMENT")
                    || raw_type.to_ascii_lowercase().contains("serial")
                {
                    unsupported.push(format!(
                        "auto-increment on {name}.{col_name} is not imported; values must be supplied"
                    ));
                }
                columns.push(ImportColumn {
                    name: col_name,
                    sql_type,
                    primary_key: constraints.contains("PRIMARY KEY"),
                    not_null: constraints.contains("NOT NULL"),
                    unique: constraints.contains("UNIQUE"),
                });
            }
        }
    }
    if let Some(pk) = table_pk {
        for column in &mut columns {
            if column.name == pk {
                column.primary_key = true;
            }
        }
    }
    if columns.is_empty() {
        return Err(format!("CREATE TABLE {name} has no importable columns"));
    }
    Ok(ImportTable {
        name,
        columns,
        rows: Vec::new(),
        declared: true,
    })
}

fn parse_sql_literal(token: &str) -> Result<ImportValue, String> {
    let token = token.trim();
    let upper = token.to_ascii_uppercase();
    match upper.as_str() {
        "NULL" => return Ok(ImportValue::Null),
        "TRUE" => return Ok(ImportValue::Bool(true)),
        "FALSE" => return Ok(ImportValue::Bool(false)),
        _ => {}
    }
    if let Some(rest) = token.strip_prefix('\'').or_else(|| {
        token
            .strip_prefix("E'")
            .or_else(|| token.strip_prefix("e'"))
    }) {
        let inner = rest
            .strip_suffix('\'')
            .ok_or_else(|| format!("unterminated string literal {token:.60}"))?;
        let mut out = String::new();
        let mut chars = inner.chars().peekable();
        while let Some(c) = chars.next() {
            match c {
                '\'' if chars.peek() == Some(&'\'') => {
                    out.push('\'');
                    chars.next();
                }
                '\\' => match chars.next() {
                    Some('n') => out.push('\n'),
                    Some('t') => out.push('\t'),
                    Some('r') => out.push('\r'),
                    Some(other) => out.push(other),
                    None => out.push('\\'),
                },
                _ => out.push(c),
            }
        }
        return Ok(ImportValue::Text(out));
    }
    if let Ok(v) = token.parse::<i64>() {
        return Ok(ImportValue::Int(v));
    }
    if let Ok(v) = token.parse::<f64>() {
        if token.chars().any(|c| c.is_ascii_digit()) {
            return Ok(ImportValue::Float(v));
        }
    }
    Err(format!("unsupported INSERT literal {token:.60}"))
}

fn parse_insert(stmt: &str, plan: &mut ImportPlan) -> Result<(), String> {
    // INSERT INTO name [(cols)] VALUES (...), (...)
    let upper = stmt.to_ascii_uppercase();
    let values_at = upper
        .find("VALUES")
        .ok_or_else(|| format!("INSERT without VALUES is not supported: {stmt:.80}"))?;
    let head = &stmt[..values_at];
    let mut head_parts = head.splitn(3, |c: char| c.is_whitespace() || c == '(');
    let _insert = head_parts.next();
    let _into = head_parts.next();
    let name_token = head_parts
        .next()
        .ok_or("INSERT without a table name")?
        .split(|c: char| c.is_whitespace() || c == '(')
        .next()
        .unwrap_or("")
        .trim();
    let name = unquote_ident(name_token);
    let explicit_cols: Option<Vec<String>> = head
        .find('(')
        .and_then(|open| {
            head[open..]
                .find(')')
                .map(|close| head[open + 1..open + close].to_string())
        })
        .map(|inside| inside.split(',').map(unquote_ident).collect());

    let values_text = stmt[values_at + "VALUES".len()..].trim();
    // Row tuples are top-level parenthesised groups.
    let mut tuples: Vec<String> = Vec::new();
    let mut depth = 0i32;
    let mut current = String::new();
    let mut in_single = false;
    let mut chars = values_text.chars().peekable();
    while let Some(c) = chars.next() {
        if in_single {
            current.push(c);
            if c == '\'' {
                if chars.peek() == Some(&'\'') {
                    current.push(chars.next().unwrap());
                } else {
                    in_single = false;
                }
            } else if c == '\\' {
                if let Some(next) = chars.next() {
                    current.push(next);
                }
            }
            continue;
        }
        match c {
            '\'' => {
                in_single = true;
                current.push(c);
            }
            '(' => {
                depth += 1;
                if depth > 1 {
                    current.push(c);
                }
            }
            ')' => {
                depth -= 1;
                if depth == 0 {
                    tuples.push(std::mem::take(&mut current));
                } else {
                    current.push(c);
                }
            }
            ',' if depth == 0 => {}
            _ => {
                if depth >= 1 {
                    current.push(c);
                }
            }
        }
    }
    if tuples.is_empty() {
        return Err(format!("INSERT INTO {name} has no value tuples"));
    }

    let table_index = match plan.tables.iter().position(|t| t.name == name) {
        Some(index) => index,
        None => {
            // No CREATE TABLE seen: infer columns from the first tuple.
            let first = split_top_level(&tuples[0]);
            let columns = explicit_cols
                .clone()
                .unwrap_or_else(|| (1..=first.len()).map(|i| format!("col_{i}")).collect())
                .into_iter()
                .map(|name| ImportColumn {
                    name,
                    sql_type: "TEXT".into(),
                    primary_key: false,
                    not_null: false,
                    unique: false,
                })
                .collect();
            plan.notes.push(format!(
                "table {name} had no CREATE TABLE; columns inferred from INSERT"
            ));
            plan.tables.push(ImportTable {
                name: name.clone(),
                columns,
                rows: Vec::new(),
                declared: false,
            });
            plan.tables.len() - 1
        }
    };

    for tuple in &tuples {
        let literals = split_top_level(tuple);
        let values: Vec<ImportValue> = literals
            .iter()
            .map(|literal| parse_sql_literal(literal))
            .collect::<Result<_, _>>()?;
        let table = &mut plan.tables[table_index];
        let mut row = vec![ImportValue::Null; table.columns.len()];
        match &explicit_cols {
            Some(cols) => {
                if cols.len() != values.len() {
                    return Err(format!(
                        "INSERT INTO {name}: {} column(s) but {} value(s)",
                        cols.len(),
                        values.len()
                    ));
                }
                for (col, value) in cols.iter().zip(values) {
                    match table.columns.iter().position(|c| &c.name == col) {
                        Some(index) => row[index] = value,
                        None => {
                            return Err(format!(
                                "INSERT INTO {name} references unknown column {col}"
                            ))
                        }
                    }
                }
            }
            None => {
                if values.len() != table.columns.len() {
                    return Err(format!(
                        "INSERT INTO {name}: {} value(s) for {} column(s)",
                        values.len(),
                        table.columns.len()
                    ));
                }
                row = values;
            }
        }
        table.rows.push(row);
    }
    Ok(())
}

/// Parse a PostgreSQL/MySQL/SQLite `.sql` dump subset.
pub fn parse_sql_dump(text: &str) -> Result<ImportPlan, String> {
    let mut plan = ImportPlan {
        format: "sql".into(),
        ..Default::default()
    };
    for stmt in split_sql_statements(text) {
        let upper = stmt.to_ascii_uppercase();
        let first_words: Vec<&str> = upper.split_whitespace().take(3).collect();
        match first_words.as_slice() {
            ["CREATE", "TABLE", ..] => {
                let table = parse_create_table(&stmt, &mut plan.unsupported)?;
                if plan.tables.iter().any(|t| t.name == table.name) {
                    plan.notes
                        .push(format!("duplicate CREATE TABLE {} ignored", table.name));
                } else {
                    plan.tables.push(table);
                }
            }
            ["INSERT", ..] => parse_insert(&stmt, &mut plan)?,
            ["CREATE", "INDEX", ..] | ["CREATE", "UNIQUE", ..] => {
                plan.unsupported
                    .push(format!("index definition not imported: {stmt:.100}"));
            }
            ["DROP", "TABLE", ..] => {
                plan.notes
                    .push("DROP TABLE in dump ignored (import never drops)".into());
            }
            _ => {
                plan.unsupported.push(format!(
                    "statement not imported: {}",
                    stmt.chars().take(100).collect::<String>()
                ));
            }
        }
    }
    // Infer types for tables that had no CREATE TABLE.
    for table in &mut plan.tables {
        if !table.declared {
            for (i, column) in table.columns.iter_mut().enumerate() {
                column.sql_type =
                    infer_column_type(&table.rows.iter().map(|r| &r[i]).collect::<Vec<_>>());
            }
        }
    }
    if plan.tables.is_empty() {
        return Err("no CREATE TABLE / INSERT statements found in dump".into());
    }
    Ok(plan)
}

fn detect_format(path: &Path, explicit: Option<&str>) -> Result<String, String> {
    if let Some(format) = explicit {
        return match format {
            "csv" | "json" | "sql" => Ok(format.to_string()),
            other => Err(format!("unknown --format {other}; expected csv|json|sql")),
        };
    }
    match path
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| e.to_ascii_lowercase())
        .as_deref()
    {
        Some("csv") | Some("tsv") => Ok("csv".into()),
        Some("json") => Ok("json".into()),
        Some("sql") | Some("dump") => Ok("sql".into()),
        Some("db") | Some("sqlite") | Some("sqlite3") => Err(
            "binary SQLite files are not read directly (no SQLite library); \
             export a dump first: sqlite3 <file> .dump > dump.sql, then import dump.sql"
                .into(),
        ),
        _ => Err(format!(
            "cannot detect import format from {}; pass --format csv|json|sql",
            path.display()
        )),
    }
}

fn load_import_plan(
    path: &Path,
    format: Option<&str>,
    table: Option<&str>,
) -> Result<ImportPlan, String> {
    let format = detect_format(path, format)?;
    let text = std::fs::read_to_string(path)
        .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
    let default_table = path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("imported")
        .to_string();
    let table_name = table.unwrap_or(&default_table);
    match format.as_str() {
        "csv" => parse_csv(&text, table_name),
        "json" => parse_json_import(&text, table_name),
        "sql" => {
            let mut plan = parse_sql_dump(&text)?;
            if let Some(only) = table {
                plan.tables.retain(|t| t.name == sanitize_ident(only));
                if plan.tables.is_empty() {
                    return Err(format!("table {only} not found in dump"));
                }
            }
            Ok(plan)
        }
        _ => unreachable!(),
    }
}

fn print_import_plan(plan: &ImportPlan, ddl: bool) {
    println!("format: {}", plan.format);
    for table in &plan.tables {
        println!(
            "table {} ({} column(s), {} row(s){})",
            table.name,
            table.columns.len(),
            table.rows.len(),
            if table.declared {
                ", declared"
            } else {
                ", inferred"
            }
        );
        for column in &table.columns {
            println!(
                "  {} {}{}{}{}",
                column.name,
                column.sql_type,
                if column.primary_key {
                    " PRIMARY KEY"
                } else {
                    ""
                },
                if column.not_null { " NOT NULL" } else { "" },
                if column.unique { " UNIQUE" } else { "" }
            );
        }
        if ddl {
            println!("  DDL: {}", create_table_ddl(table));
        }
    }
    for note in &plan.notes {
        println!("note: {note}");
    }
    if plan.unsupported.is_empty() {
        println!("unsupported: none");
    } else {
        println!("unsupported ({}):", plan.unsupported.len());
        for item in &plan.unsupported {
            println!("  - {item}");
        }
    }
}

fn create_table_ddl(table: &ImportTable) -> String {
    let columns: Vec<String> = table
        .columns
        .iter()
        .map(|column| {
            let mut def = format!("{} {}", column.name, column.sql_type);
            if column.primary_key {
                def.push_str(" PRIMARY KEY");
            }
            if column.not_null && !column.primary_key {
                def.push_str(" NOT NULL");
            }
            if column.unique && !column.primary_key {
                def.push_str(" UNIQUE");
            }
            def
        })
        .collect();
    format!(
        "CREATE TABLE IF NOT EXISTS {} ({})",
        table.name,
        columns.join(", ")
    )
}

/// Convert an imported value to a typed VAZI value for a column type.
fn import_value_to_vazi(value: &ImportValue, sql_type: &str) -> Result<Value, String> {
    let upper = sql_type.to_ascii_uppercase();
    Ok(match value {
        ImportValue::Null => Value::Null,
        ImportValue::Bool(b) => {
            if upper == "BOOLEAN" {
                Value::Bool(*b)
            } else if upper == "TEXT" {
                Value::Text(b.to_string())
            } else {
                Value::Int64(i64::from(*b))
            }
        }
        ImportValue::Int(v) => match upper.as_str() {
            "SMALLINT" => Value::Int16(
                i16::try_from(*v).map_err(|_| format!("value {v} overflows SMALLINT"))?,
            ),
            "INT" => {
                Value::Int32(i32::try_from(*v).map_err(|_| format!("value {v} overflows INT"))?)
            }
            "DOUBLE" => Value::Float64(*v as f64),
            "TEXT" => Value::Text(v.to_string()),
            _ if upper.starts_with("DECIMAL") => Value::Decimal(
                vazi_types::Decimal::new(i128::from(*v), 0).map_err(|e| e.to_string())?,
            ),
            _ if upper.starts_with("MONEY") => {
                let currency = upper
                    .split('(')
                    .nth(1)
                    .and_then(|rest| rest.split(')').next())
                    .unwrap_or("USD");
                Value::Money(
                    vazi_types::Money::new(i128::from(*v) * 100, currency)
                        .map_err(|e| e.to_string())?,
                )
            }
            _ => Value::Int64(*v),
        },
        ImportValue::Float(v) => match upper.as_str() {
            "TEXT" => Value::Text(v.to_string()),
            _ if upper.starts_with("DECIMAL") => Value::Decimal(
                vazi_types::Decimal::parse(&format!("{v:.10}")).map_err(|e| e.to_string())?,
            ),
            _ if upper.starts_with("MONEY") => {
                let currency = upper
                    .split('(')
                    .nth(1)
                    .and_then(|rest| rest.split(')').next())
                    .unwrap_or("USD");
                Value::Money(
                    vazi_types::Money::new((v * 100.0).round() as i128, currency)
                        .map_err(|e| e.to_string())?,
                )
            }
            _ => Value::Float64(*v),
        },
        ImportValue::Json(s) => Value::Json(s.clone()),
        ImportValue::Text(s) => match upper.as_str() {
            "UUID" => Value::Uuid(vazi_types::Uuid::parse(s).map_err(|e| e.to_string())?),
            "DATE" => {
                let mut parts = s.split('-');
                let (y, m, d) = (
                    parts.next().and_then(|p| p.parse::<i32>().ok()),
                    parts.next().and_then(|p| p.parse::<u32>().ok()),
                    parts.next().and_then(|p| p.parse::<u32>().ok()),
                );
                match (y, m, d) {
                    (Some(y), Some(m), Some(d)) => {
                        Value::Date(vazi_types::Date::from_ymd(y, m, d).map_err(|e| e.to_string())?)
                    }
                    _ => return Err(format!("invalid DATE value {s:?}")),
                }
            }
            "JSON" => Value::Json(s.clone()),
            "BIGINT" | "INT" | "SMALLINT" => {
                let parsed: i64 = s
                    .trim()
                    .parse()
                    .map_err(|_| format!("invalid integer value {s:?}"))?;
                import_value_to_vazi(&ImportValue::Int(parsed), sql_type)?
            }
            "DOUBLE" => Value::Float64(
                s.trim()
                    .parse::<f64>()
                    .map_err(|_| format!("invalid DOUBLE value {s:?}"))?,
            ),
            "BOOLEAN" => match s.trim().to_ascii_lowercase().as_str() {
                "true" | "t" | "1" | "yes" => Value::Bool(true),
                "false" | "f" | "0" | "no" => Value::Bool(false),
                _ => return Err(format!("invalid BOOLEAN value {s:?}")),
            },
            _ if upper.starts_with("DECIMAL") => {
                Value::Decimal(vazi_types::Decimal::parse(s.trim()).map_err(|e| e.to_string())?)
            }
            _ if upper.starts_with("MONEY") => {
                let currency = upper
                    .split('(')
                    .nth(1)
                    .and_then(|rest| rest.split(')').next())
                    .unwrap_or("USD");
                let decimal = vazi_types::Decimal::parse(s.trim()).map_err(|e| e.to_string())?;
                let minor = decimal.scaled
                    * 10i128.pow(2u32.saturating_sub(u32::from(decimal.scale)))
                    / 10i128.pow(u32::from(decimal.scale).saturating_sub(2));
                Value::Money(vazi_types::Money::new(minor, currency).map_err(|e| e.to_string())?)
            }
            _ => Value::Text(s.clone()),
        },
    })
}

fn import_command(args: &[String]) -> CmdResult {
    let (sub, rest) = args
        .split_first()
        .ok_or("usage: vazi import inspect|plan <file> | vazi import execute <db-dir> <file>")?;
    let flags = Flags::parse(rest, &["--table", "--format"], &[])?;
    match sub.as_str() {
        "inspect" | "plan" => {
            let file = flags.positional.first().ok_or_else(|| {
                format!("usage: vazi import {sub} <file> [--table name] [--format csv|json|sql]")
            })?;
            let plan =
                load_import_plan(Path::new(file), flags.get("--format"), flags.get("--table"))?;
            print_import_plan(&plan, sub == "plan");
            Ok(())
        }
        "execute" => {
            if flags.positional.len() != 2 {
                return Err(
                    "usage: vazi import execute <db-dir> <file> [--table name] [--format csv|json|sql]"
                        .into(),
                );
            }
            let db_dir = &flags.positional[0];
            let file = &flags.positional[1];
            let plan =
                load_import_plan(Path::new(file), flags.get("--format"), flags.get("--table"))?;
            print_import_plan(&plan, false);
            let db = vazi_sql::VaziDb::open(Path::new(db_dir)).map_err(|e| e.to_string())?;
            let mut session = db.session();
            let mut total_inserted = 0usize;
            for table in &plan.tables {
                session
                    .execute(&create_table_ddl(table), &[])
                    .map_err(|e| format!("create table {}: {e}", table.name))?;
                let placeholders: Vec<String> =
                    (0..table.columns.len()).map(|_| "?".to_string()).collect();
                let insert_sql = format!(
                    "INSERT INTO {} ({}) VALUES ({})",
                    table.name,
                    table
                        .columns
                        .iter()
                        .map(|c| c.name.clone())
                        .collect::<Vec<_>>()
                        .join(", "),
                    placeholders.join(", ")
                );
                session.execute("BEGIN", &[]).map_err(|e| e.to_string())?;
                let mut inserted = 0usize;
                let mut failure: Option<String> = None;
                for (index, row) in table.rows.iter().enumerate() {
                    let params: Result<Vec<Value>, String> = row
                        .iter()
                        .zip(&table.columns)
                        .map(|(value, column)| import_value_to_vazi(value, &column.sql_type))
                        .collect();
                    match params.and_then(|params| {
                        session
                            .execute(&insert_sql, &params)
                            .map_err(|e| e.to_string())
                    }) {
                        Ok(_) => inserted += 1,
                        Err(e) => {
                            failure = Some(format!(
                                "import into {} failed at row {}: {e} (transaction rolled back)",
                                table.name,
                                index + 1
                            ));
                            break;
                        }
                    }
                }
                if let Some(failure) = failure {
                    let _ = session.execute("ROLLBACK", &[]);
                    record_import(db_dir, file, &table.name, inserted, "failure");
                    return Err(failure);
                }
                session.execute("COMMIT", &[]).map_err(|e| e.to_string())?;
                println!("imported {inserted} row(s) into {}", table.name);
                record_import(db_dir, file, &table.name, inserted, "success");
                total_inserted += inserted;
            }
            println!(
                "import complete: {total_inserted} row(s) into {} table(s){}",
                plan.tables.len(),
                if plan.unsupported.is_empty() {
                    String::new()
                } else {
                    format!(
                        "; {} unsupported construct(s) reported above",
                        plan.unsupported.len()
                    )
                }
            );
            Ok(())
        }
        "status" => {
            let db_dir = flags
                .positional
                .first()
                .ok_or("usage: vazi import status <db-dir>")?;
            let log_path = Path::new(db_dir).join("imports.log");
            match std::fs::read_to_string(&log_path) {
                Ok(text) if !text.trim().is_empty() => {
                    print!("{text}");
                    Ok(())
                }
                _ => {
                    println!("no imports recorded for {db_dir}");
                    Ok(())
                }
            }
        }
        other => Err(format!(
            "unknown import command {other}; expected inspect|plan|execute|status"
        )),
    }
}

/// Append one line to <db-dir>/imports.log (read by `import status`).
fn record_import(db_dir: &str, file: &str, table: &str, rows: usize, status: &str) {
    use std::io::Write;
    let path = Path::new(db_dir).join("imports.log");
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    if let Ok(mut f) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
    {
        let _ = writeln!(
            f,
            "ts={ts} status={status} file={file} table={table} rows={rows}"
        );
    }
}

/// `vazi generate client`: generated types + a typed client scaffold
/// over the real SDK for rust/typescript/python.
fn generate_client_command(args: &[String]) -> CmdResult {
    let flags = Flags::parse(args, &["--lang", "--out", "--db", "--revision"], &[])?;
    let lang = flags
        .get("--lang")
        .ok_or("generate client needs --lang rust|typescript|python")?;
    if !matches!(lang, "rust" | "typescript" | "python") {
        return Err(format!(
            "generate client supports rust|typescript|python (got {lang}); use generate types for other languages (UNTESTED-NO-TOOLCHAIN)"
        ));
    }
    let db_dir = flags
        .get("--db")
        .map(|s| s.to_string())
        .or_else(|| flags.positional.first().cloned())
        .unwrap_or_else(|| "vazi-data".to_string());
    let out_dir = flags.get("--out").unwrap_or("vazi-client").to_string();
    let revision = load_revision(Path::new(&db_dir), None)?;
    let types = generate_types(&revision, lang)?;
    std::fs::create_dir_all(&out_dir).map_err(|e| e.to_string())?;
    let tables: Vec<(String, Vec<String>)> = revision
        .tables
        .iter()
        .filter(|t| !t.retired)
        .map(|t| {
            (
                t.name.clone(),
                t.active_fields().iter().map(|f| f.name.clone()).collect(),
            )
        })
        .collect();
    let (types_file, client_file, client_src) = match lang {
        "rust" => ("types.rs", "client.rs", rust_client_src(&tables)),
        "typescript" => ("types.ts", "client.ts", ts_client_src(&tables)),
        _ => ("types.py", "client.py", py_client_src(&tables)),
    };
    std::fs::write(Path::new(&out_dir).join(types_file), &types).map_err(|e| e.to_string())?;
    std::fs::write(Path::new(&out_dir).join(client_file), &client_src)
        .map_err(|e| e.to_string())?;
    std::fs::write(
        Path::new(&out_dir).join("README.md"),
        format!(
            "# Generated VAZI client ({lang})\n\nGenerated from schema revision {} of {db_dir}.\nTypes: {types_file}; client scaffold: {client_file}.\nConnect via VAZI_HOST/VAZI_PORT/VAZI_USER/VAZI_PASSWORD; TLS via VAZI_TLS_CA (verified, no insecure mode).\nRegenerate after schema changes: vazi generate client {db_dir} --lang {lang} --out {out_dir}\n",
            revision.id.0
        ),
    )
    .map_err(|e| e.to_string())?;
    println!(
        "generated {lang} client for revision {} -> {out_dir}/ ({types_file}, {client_file}, README.md)",
        revision.id.0
    );
    Ok(())
}

fn rust_client_src(tables: &[(String, Vec<String>)]) -> String {
    let mut out = String::from(
        "// Generated by `vazi generate client`. Scaffold over the vazi-rs SDK.\nuse vazi_rs::{ConnectOptions, VaziClient, QueryResult};\ntype Result<T> = std::result::Result<T, vazi_rs::VaziError>;\n\npub struct Client { inner: VaziClient }\n\nimpl Client {\n    pub fn connect_from_env() -> Result<Self> {\n        let host = std::env::var(\"VAZI_HOST\").unwrap_or_else(|_| \"127.0.0.1\".into());\n        let port: u16 = std::env::var(\"VAZI_PORT\").ok().and_then(|v| v.parse().ok()).unwrap_or(7654);\n        let mut options = ConnectOptions::new(&host, port);\n        if let Ok(user) = std::env::var(\"VAZI_USER\") {\n            options = options.username(&user).password(std::env::var(\"VAZI_PASSWORD\").unwrap_or_default());\n        }\n        if let Ok(ca) = std::env::var(\"VAZI_TLS_CA\") {\n            options = options.tls_ca(ca);\n        }\n        Ok(Self { inner: VaziClient::connect(options)? })\n    }\n    pub fn query(&mut self, sql: &str) -> Result<QueryResult> { self.inner.query(sql, &[]) }\n",
    );
    for (table, columns) in tables {
        out.push_str(&format!(
            "    pub fn list_{table}(&mut self) -> Result<QueryResult> {{ self.inner.query(\"SELECT {} FROM {table}\", &[]) }}\n",
            columns.join(", ")
        ));
    }
    out.push_str("}\n");
    out
}

fn ts_client_src(tables: &[(String, Vec<String>)]) -> String {
    let mut out = String::from(
        "// Generated by `vazi generate client`. Scaffold over the VAZI TypeScript SDK.\nconst { VaziClient } = require('vazi');\n\nasync function connectFromEnv() {\n  return VaziClient.connect({\n    host: process.env.VAZI_HOST || '127.0.0.1',\n    port: Number(process.env.VAZI_PORT || 7654),\n    username: process.env.VAZI_USER,\n    password: process.env.VAZI_PASSWORD,\n    tlsCaPath: process.env.VAZI_TLS_CA,\n  });\n}\n\n",
    );
    for (table, columns) in tables {
        let name = pascal_case(table);
        out.push_str(&format!(
            "async function list{name}(client) {{ return client.query('SELECT {} FROM {table}'); }}\n",
            columns.join(", ")
        ));
    }
    out.push_str("\nmodule.exports = { connectFromEnv");
    for (table, _) in tables {
        out.push_str(&format!(", list{}", pascal_case(table)));
    }
    out.push_str(" };\n");
    out
}

fn py_client_src(tables: &[(String, Vec<String>)]) -> String {
    let mut out = String::from(
        "\"\"\"Generated by `vazi generate client`. Scaffold over the VAZI Python SDK.\"\"\"\nimport os\n\nfrom vazi import ConnectOptions, VaziClient\n\n\ndef connect_from_env():\n    options = ConnectOptions(\n        host=os.environ.get('VAZI_HOST', '127.0.0.1'),\n        port=int(os.environ.get('VAZI_PORT', '7654')),\n        username=os.environ.get('VAZI_USER'),\n        password=os.environ.get('VAZI_PASSWORD'),\n        tls_ca_path=os.environ.get('VAZI_TLS_CA'),\n    )\n    return VaziClient.connect(options)\n\n",
    );
    for (table, columns) in tables {
        out.push_str(&format!(
            "\ndef list_{table}(client):\n    return client.query('SELECT {} FROM {table}')\n",
            columns.join(", ")
        ));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_db(tag: &str) -> (PathBuf, std::sync::Arc<vazi_sql::VaziDb>) {
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let dir =
            std::env::temp_dir().join(format!("vazi-phase10-{tag}-{}-{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = vazi_sql::VaziDb::open(&dir).unwrap();
        (dir, db)
    }

    fn sample_revision() -> (PathBuf, SchemaRevision) {
        let (dir, db) = temp_db("codegen");
        let mut session = db.session();
        session
            .execute(
                "CREATE TABLE users (id BIGINT PRIMARY KEY, name TEXT NOT NULL, \
                 balance MONEY(USD), score DECIMAL(12,2), uid UUID, note TEXT, \
                 active BOOLEAN, created TIMESTAMP, home GEO, contact EMAIL)",
                &[],
            )
            .unwrap();
        let revision = db.active_schema_revision().unwrap();
        (dir, revision)
    }

    #[test]
    fn config_parse_validate_env() {
        let config = parse_config(
            "# comment\nname: demo # trailing\nlanguage: typescript\n\
             server:\n  host: 127.0.0.1\n  port: 7654\nclient:\n  username: \"admin\"\n",
        )
        .unwrap();
        config.validate().unwrap();
        assert_eq!(config.values["server.port"], "7654");
        assert_eq!(config.values["client.username"], "admin");

        // Unknown keys, bad ports, duplicates, tabs are all rejected.
        assert!(parse_config("bogus: 1\n").unwrap().validate().is_err());
        assert!(parse_config("server:\n  port: 99999\n")
            .unwrap()
            .validate()
            .is_err());
        assert!(parse_config("name: a\nname: b\n").is_err());
        assert!(parse_config("server:\n\tport: 1\n").is_err());
        assert!(parse_config("  port: 1\n").is_err());
        assert!(parse_config("language: cobol\n")
            .unwrap()
            .validate()
            .is_err());
    }

    #[test]
    fn codegen_all_languages_preserve_identity() {
        let (_dir, revision) = sample_revision();
        for lang in CODEGEN_LANGS {
            let generated = generate_types(&revision, lang).unwrap();
            assert!(generated.contains("Users"), "{lang}: table model missing");
            // FieldIDs preserved (users.id is the first allocated field).
            let id_field = &revision.tables[0].fields[0];
            assert!(
                generated.contains(&id_field.field_id.0.to_string()),
                "{lang}: field_id {} missing",
                id_field.field_id.0
            );
            assert!(
                generated.contains("MONEY(USD)"),
                "{lang}: semantic type missing"
            );
            if codegen_tested(lang) {
                assert!(
                    !generated.contains("UNTESTED-NO-TOOLCHAIN"),
                    "{lang} is compile-checked and must not carry the label"
                );
            } else {
                assert!(
                    generated.contains("UNTESTED-NO-TOOLCHAIN"),
                    "{lang} must be labelled"
                );
            }
        }
        // Nullability: note is nullable, name is not.
        let ts = generate_types(&revision, "typescript").unwrap();
        assert!(ts.contains("note: string | null"));
        assert!(ts.contains("name: string;"));
        let rust = generate_types(&revision, "rust").unwrap();
        assert!(rust.contains("pub note: Option<String>"));
        assert!(rust.contains("pub balance: Option<VaziMoney>"));
        let python = generate_types(&revision, "python").unwrap();
        assert!(python.contains("note: Optional[str]"));
        assert!(generate_types(&revision, "cobol").is_err());
    }

    #[test]
    fn schema_ddl_round_trips() {
        let (_dir, revision) = sample_revision();
        let ddl = schema_ddl(&revision);
        assert!(ddl.contains("CREATE TABLE users"));
        assert!(ddl.contains("balance MONEY(USD)"));
        assert!(ddl.contains("PRIMARY KEY"));
        // The generated DDL parses as an import dump too.
        let plan = parse_sql_dump(&ddl).unwrap();
        assert_eq!(plan.tables.len(), 1);
        assert_eq!(plan.tables[0].columns.len(), 10);
    }

    #[test]
    fn csv_import_infers_types() {
        let plan = parse_csv(
            "id,name,price,active,joined\n1,\"Sara, A\",10.5,true,2026-12-19\n2,Omar,,false,2026-12-20\n",
            "items",
        )
        .unwrap();
        let table = &plan.tables[0];
        assert_eq!(table.rows.len(), 2);
        let types: Vec<&str> = table.columns.iter().map(|c| c.sql_type.as_str()).collect();
        assert_eq!(types, ["BIGINT", "TEXT", "DOUBLE", "BOOLEAN", "DATE"]);
        assert_eq!(table.rows[0][1], ImportValue::Text("Sara, A".into()));
        assert_eq!(table.rows[1][2], ImportValue::Null);
        assert!(parse_csv("a,b\n1\n", "t").is_err());
        assert!(parse_csv("", "t").is_err());
    }

    #[test]
    fn json_import_unions_columns() {
        let plan = parse_json_import(
            r#"[{"id":1,"name":"Sara","tags":["a","b"]},{"id":2,"extra":true}]"#,
            "people",
        )
        .unwrap();
        let table = &plan.tables[0];
        let names: Vec<&str> = table.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["id", "name", "tags", "extra"]);
        assert_eq!(table.columns[2].sql_type, "JSON");
        assert_eq!(table.rows[1][1], ImportValue::Null);
        assert!(parse_json_import("[1,2]", "t").is_err());
        assert!(parse_json_import("{bad", "t").is_err());
    }

    #[test]
    fn sql_dump_subset_with_unsupported_report() {
        let dump = r#"
-- PostgreSQL dump
CREATE TABLE public.users (
    id bigint PRIMARY KEY,
    name varchar(100) NOT NULL,
    balance numeric(12,2),
    uid uuid,
    org_id bigint REFERENCES orgs(id),
    CONSTRAINT users_name_check CHECK (name <> '')
);
INSERT INTO public.users (id, name, balance, uid, org_id) VALUES
  (1, 'Ibrahim', 10.50, '550e8400-e29b-41d4-a716-446655440000', 7),
  (2, 'Sara''s', NULL, NULL, NULL);
CREATE INDEX idx_users_name ON users(name);
ALTER TABLE users ADD COLUMN x int;
"#;
        let plan = parse_sql_dump(dump).unwrap();
        assert_eq!(plan.tables.len(), 1);
        let table = &plan.tables[0];
        assert_eq!(table.name, "users");
        assert_eq!(table.rows.len(), 2);
        assert!(table.columns[0].primary_key);
        assert_eq!(table.columns[2].sql_type, "DECIMAL(12,2)");
        assert_eq!(table.columns[3].sql_type, "UUID");
        assert_eq!(table.rows[1][1], ImportValue::Text("Sara's".into()));
        // FK, CHECK, index and ALTER are reported, never silent.
        assert!(plan.unsupported.len() >= 4, "{:?}", plan.unsupported);
    }

    #[test]
    fn mysql_and_sqlite_dump_types() {
        let dump = "CREATE TABLE `items` (`id` int(11) NOT NULL AUTO_INCREMENT, \
                    `title` varchar(255), `data` blob, PRIMARY KEY (`id`)) ENGINE=InnoDB;\n\
                    INSERT INTO `items` VALUES (1, 'x', NULL);";
        let plan = parse_sql_dump(dump).unwrap();
        let table = &plan.tables[0];
        assert!(table.columns[0].primary_key);
        assert_eq!(table.columns[2].sql_type, "BINARY");
        assert!(plan
            .unsupported
            .iter()
            .any(|u| u.contains("auto-increment")));

        let sqlite = "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT, n REAL);\n\
                      INSERT INTO notes VALUES (1, 'hi', 1.5);";
        let plan = parse_sql_dump(sqlite).unwrap();
        assert_eq!(plan.tables[0].columns[2].sql_type, "DOUBLE");
        assert_eq!(plan.tables[0].rows.len(), 1);
    }

    #[test]
    fn import_execute_end_to_end() {
        let (dir, _db) = temp_db("import-exec");
        let csv_path = dir.join("items.csv");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(&csv_path, "id,name\n1,Sara\n2,Omar\n").unwrap();
        import_command(&[
            "execute".to_string(),
            dir.display().to_string(),
            csv_path.display().to_string(),
        ])
        .unwrap();
        let db = vazi_sql::VaziDb::open(&dir).unwrap();
        let mut session = db.session();
        let result = session
            .execute("SELECT name FROM items ORDER BY id", &[])
            .unwrap();
        assert_eq!(result.rows.len(), 2);
        assert_eq!(result.rows[0][0], Value::Text("Sara".into()));
    }

    #[test]
    fn init_generates_projects() {
        for language in ["typescript", "python", "rust"] {
            let parent = std::env::temp_dir().join(format!(
                "vazi-phase10-init-{language}-{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&parent);
            std::fs::create_dir_all(&parent).unwrap();
            init_command(&[
                "demo-app".to_string(),
                "--language".to_string(),
                language.to_string(),
                "--dir".to_string(),
                parent.display().to_string(),
                "--sdk-path".to_string(),
                "/tmp/vazi-sdk".to_string(),
            ])
            .unwrap();
            let root = parent.join("demo-app");
            let config = VaziConfig::load(&root.join("vazi.yaml")).unwrap();
            assert_eq!(config.values["language"], language);
            assert!(root.join("README.md").exists());
            match language {
                "typescript" => {
                    assert!(root.join("package.json").exists());
                    assert!(root.join("src/main.js").exists());
                }
                "python" => {
                    assert!(root.join("pyproject.toml").exists());
                    assert!(root.join("main.py").exists());
                }
                _ => {
                    assert!(root.join("Cargo.toml").exists());
                    assert!(root.join("src/main.rs").exists());
                }
            }
            // Refuses to overwrite a non-empty directory.
            assert!(init_command(&[
                "demo-app".to_string(),
                "--language".to_string(),
                language.to_string(),
                "--dir".to_string(),
                parent.display().to_string(),
            ])
            .is_err());
        }
        assert!(init_command(&["bad/name".to_string()]).is_err());
        assert!(init_command(&[
            "ok".to_string(),
            "--language".to_string(),
            "cobol".to_string()
        ])
        .is_err());
    }
}
