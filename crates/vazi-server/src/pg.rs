//! PostgreSQL wire-protocol frontend (Phase 9): a minimal, honest
//! subset so simple-query clients (e.g. `psql -c "..."`, raw socket
//! clients) can run VAZI SQL. This is NOT PostgreSQL and does not
//! claim full compatibility — see docs/PG_COMPATIBILITY.md for the
//! exact matrix.
//!
//! Implemented: startup packet, SSLRequest -> TLS upgrade ('S') when
//! TLS is configured (Phase B; 'N' refusal otherwise, GSSENCRequest
//! always 'N'), cleartext-password authentication against VAZI users
//! over that transport (md5/scram are not offered), ParameterStatus,
//! BackendKeyData, simple Query ('Q') with
//! RowDescription/DataRow/CommandComplete/ErrorResponse, Terminate
//! ('X'), role enforcement identical to VZP/REST. With `tls_require`,
//! a plaintext startup is refused. Extended query protocol
//! (Parse/Bind/Describe/Execute/Sync) is answered with
//! feature_not_supported (0A000) and skipped to Sync, so drivers fail
//! loudly instead of hanging. COPY, LISTEN/NOTIFY, binary format: not
//! supported.

use crate::tls::ConnStream;
use crate::{check_role, log, Shared};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;
use vazi_core::{ErrorCode, Result, VaziError};
use vazi_protocol::Role;
use vazi_sql::{format_value, Session};
use vazi_types::Value;

const PROTOCOL_V3: u32 = 196608; // 3.0
const SSL_REQUEST: u32 = 80877103;
const GSSENC_REQUEST: u32 = 80877104;
const CANCEL_REQUEST: u32 = 80877102;

pub(crate) fn handle_pg_connection(stream: TcpStream, shared: &Shared) -> Result<()> {
    let _ = stream.set_nodelay(true);
    if shared.config.read_timeout_secs > 0 {
        let _ = stream.set_read_timeout(Some(Duration::from_secs(shared.config.read_timeout_secs)));
    }
    shared
        .metrics
        .pg_connections_total
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

    // --- Startup phase (with optional SSLRequest -> TLS upgrade) -----------
    let mut stream = ConnStream::plain(stream);
    let (username, database) = loop {
        let packet = match read_startup_packet(&mut stream)? {
            Some(packet) => packet,
            None => return Ok(()),
        };
        let code = u32::from_be_bytes(packet[0..4].try_into().unwrap());
        match code {
            SSL_REQUEST if shared.tls.is_some() && !stream.is_tls() => {
                stream.write_all(b"S")?;
                stream.flush()?;
                let plain = match stream {
                    ConnStream::Plain(tcp) => tcp,
                    ConnStream::Tls(_) => unreachable!(),
                };
                stream = ConnStream::accept_tls(plain, shared.tls.clone().unwrap())?;
            }
            SSL_REQUEST | GSSENC_REQUEST => {
                stream.write_all(b"N")?;
                stream.flush()?;
            }
            CANCEL_REQUEST => return Ok(()),
            PROTOCOL_V3 => {
                if shared.config.tls_require && !stream.is_tls() {
                    let _ = send_error(
                        &mut stream,
                        "FATAL",
                        "28000",
                        "TLS is required by this server (sslmode=require); plaintext startup refused",
                    );
                    return Ok(());
                }
                let params = parse_startup_params(&packet[4..]);
                let username = params
                    .iter()
                    .find(|(k, _)| k == "user")
                    .map(|(_, v)| v.clone())
                    .unwrap_or_default();
                let database = params
                    .iter()
                    .find(|(k, _)| k == "database")
                    .map(|(_, v)| v.clone())
                    .unwrap_or_else(|| username.clone());
                break (username, database);
            }
            other => {
                let _ = send_error(
                    &mut stream,
                    "FATAL",
                    "08P01",
                    &format!("unsupported frontend protocol code {other} (VAZI speaks PG protocol 3.0 simple query only)"),
                );
                return Ok(());
            }
        }
    };
    if !database.is_empty() && database != shared.db.database_name() {
        let _ = send_error(
            &mut stream,
            "FATAL",
            "3D000",
            &format!(
                "database \"{database}\" does not exist (this server serves \"{}\")",
                shared.db.database_name()
            ),
        );
        return Ok(());
    }

    // --- Authentication (cleartext; see module docs) -----------------------
    let role = if shared.config.allow_anonymous {
        Role::Admin
    } else {
        // AuthenticationCleartextPassword
        let mut msg = Vec::new();
        msg.extend_from_slice(&3u32.to_be_bytes());
        send_message(&mut stream, b'R', &msg)?;
        let (kind, payload) = match read_message(&mut stream)? {
            Some(message) => message,
            None => return Ok(()),
        };
        if kind != b'p' {
            let _ = send_error(&mut stream, "FATAL", "08P01", "expected password message");
            return Ok(());
        }
        let password = cstring(&payload);
        match shared.auth.verify(&username, &password) {
            Ok(role) => {
                shared.audit(
                    "auth",
                    &username,
                    "pg_login",
                    "success",
                    &format!("role={}", role.as_str()),
                );
                role
            }
            Err(_) => {
                shared.audit("auth", &username, "pg_login", "failure", "");
                shared.metrics.error();
                let _ = send_error(
                    &mut stream,
                    "FATAL",
                    "28P01",
                    &format!("password authentication failed for user \"{username}\""),
                );
                return Ok(());
            }
        }
    };
    // AuthenticationOk
    send_message(&mut stream, b'R', &0u32.to_be_bytes())?;
    for (name, value) in [
        ("server_version", "15.0 (VAZI pg-compat)"),
        ("server_encoding", "UTF8"),
        ("client_encoding", "UTF8"),
        ("DateStyle", "ISO, MDY"),
        ("TimeZone", "UTC"),
        ("standard_conforming_strings", "on"),
        ("integer_datetimes", "on"),
        ("vazi_database", shared.db.database_name()),
    ] {
        let mut payload = Vec::new();
        push_cstring(&mut payload, name);
        push_cstring(&mut payload, value);
        send_message(&mut stream, b'S', &payload)?;
    }
    // BackendKeyData (pid, secret) — cancel requests are accepted and
    // ignored (no query cancellation yet; documented).
    let mut key = Vec::new();
    key.extend_from_slice(&(std::process::id() as i32).to_be_bytes());
    key.extend_from_slice(&0i32.to_be_bytes());
    send_message(&mut stream, b'K', &key)?;

    let identity = crate::Identity {
        name: username.clone(),
        role,
        kind: "user",
    };
    let mut session = shared.open_session_as("vazi-pg-wire", None, false, Some(&identity))?;
    send_ready(&mut stream, &session)?;
    log(
        "info",
        "pg_client_connected",
        &format!("user={username} role={}", role.as_str()),
    );

    // --- Simple-query loop ---------------------------------------------------
    let mut skipping_to_sync = false;
    while let Some((kind, payload)) = read_message(&mut stream)? {
        match kind {
            b'X' => break, // Terminate
            b'Q' => {
                if skipping_to_sync {
                    continue;
                }
                let sql = cstring(&payload);
                run_simple_query(&mut stream, shared, &mut session, role, &sql)?;
                send_ready(&mut stream, &session)?;
            }
            b'S' => {
                // Sync: end of an (unsupported) extended-protocol batch.
                skipping_to_sync = false;
                send_ready(&mut stream, &session)?;
            }
            b'H' => {
                // Flush: nothing buffered server-side.
            }
            b'P' | b'B' | b'D' | b'E' | b'C' | b'd' | b'c' | b'f' => {
                if !skipping_to_sync {
                    shared.metrics.error();
                    send_error(
                        &mut stream,
                        "ERROR",
                        "0A000",
                        "extended query protocol / COPY is not supported by the VAZI PG frontend; use simple query (see docs/PG_COMPATIBILITY.md)",
                    )?;
                    skipping_to_sync = true;
                }
            }
            other => {
                shared.metrics.error();
                send_error(
                    &mut stream,
                    "ERROR",
                    "08P01",
                    &format!("unknown frontend message type {:?}", other as char),
                )?;
                send_ready(&mut stream, &session)?;
            }
        }
    }
    session.disconnect();
    Ok(())
}

fn run_simple_query(
    stream: &mut ConnStream,
    shared: &Shared,
    session: &mut Session,
    role: Role,
    sql: &str,
) -> Result<()> {
    let sql = sql.trim();
    if sql.is_empty() {
        // EmptyQueryResponse
        return send_message(stream, b'I', &[]);
    }
    if let Err(e) = check_role(role, sql) {
        shared.metrics.error();
        return send_error(stream, "ERROR", sqlstate(&e), &e.message);
    }
    shared.metrics.query();
    match session.execute(sql, &[]) {
        Ok(result) => {
            if !result.columns.is_empty() {
                send_row_description(stream, &result.columns, &result.rows)?;
                for row in &result.rows {
                    send_data_row(stream, row)?;
                }
            }
            let tag = command_tag(sql, &result);
            let mut payload = Vec::new();
            push_cstring(&mut payload, &tag);
            send_message(stream, b'C', &payload)
        }
        Err(e) => {
            shared.metrics.error();
            send_error(stream, "ERROR", sqlstate(&e), &e.message)
        }
    }
}

fn command_tag(sql: &str, result: &vazi_sql::QueryResult) -> String {
    let first = sql
        .split_whitespace()
        .next()
        .unwrap_or("")
        .to_ascii_uppercase();
    match first.as_str() {
        "SELECT" | "SHOW" | "DESCRIBE" | "EXPLAIN" | "WITH" => {
            format!("SELECT {}", result.rows.len())
        }
        "INSERT" => format!("INSERT 0 {}", result.rows_affected),
        "UPDATE" => format!("UPDATE {}", result.rows_affected),
        "DELETE" => format!("DELETE {}", result.rows_affected),
        _ => {
            if result.message.is_empty() {
                first
            } else {
                // Strip VAZI-specific parentheticals from the tag.
                result
                    .message
                    .split('(')
                    .next()
                    .unwrap_or(&result.message)
                    .trim()
                    .to_string()
            }
        }
    }
}

fn type_oid(value: Option<&Value>) -> u32 {
    match value {
        Some(Value::Bool(_)) => 16,                           // bool
        Some(Value::Int16(_)) => 21,                          // int2
        Some(Value::Int32(_)) => 23,                          // int4
        Some(Value::Int64(_)) | Some(Value::UInt64(_)) => 20, // int8
        Some(Value::Float64(_)) => 701,                       // float8
        Some(Value::Decimal(_)) | Some(Value::Money(_)) | Some(Value::Percentage(_)) => 1700, // numeric
        Some(Value::Uuid(_)) => 2950,      // uuid
        Some(Value::Date(_)) => 1082,      // date
        Some(Value::Time(_)) => 1083,      // time
        Some(Value::Timestamp(_)) => 1114, // timestamp
        Some(Value::Json(_)) => 114,       // json
        Some(Value::Binary(_)) => 17,      // bytea
        _ => 25,                           // text
    }
}

fn send_row_description(
    stream: &mut ConnStream,
    columns: &[String],
    rows: &[Vec<Value>],
) -> Result<()> {
    let mut payload = Vec::new();
    payload.extend_from_slice(&(columns.len() as i16).to_be_bytes());
    for (i, column) in columns.iter().enumerate() {
        push_cstring(&mut payload, column);
        payload.extend_from_slice(&0u32.to_be_bytes()); // table OID (unknown)
        payload.extend_from_slice(&0i16.to_be_bytes()); // attribute number
        let sample = rows
            .iter()
            .filter_map(|row| row.get(i))
            .find(|v| **v != Value::Null);
        payload.extend_from_slice(&type_oid(sample).to_be_bytes());
        payload.extend_from_slice(&(-1i16).to_be_bytes()); // type length: variable
        payload.extend_from_slice(&(-1i32).to_be_bytes()); // type modifier
        payload.extend_from_slice(&0i16.to_be_bytes()); // format: text
    }
    send_message(stream, b'T', &payload)
}

fn send_data_row(stream: &mut ConnStream, row: &[Value]) -> Result<()> {
    let mut payload = Vec::new();
    payload.extend_from_slice(&(row.len() as i16).to_be_bytes());
    for value in row {
        if *value == Value::Null {
            payload.extend_from_slice(&(-1i32).to_be_bytes());
        } else {
            let text = format_value(value);
            payload.extend_from_slice(&(text.len() as i32).to_be_bytes());
            payload.extend_from_slice(text.as_bytes());
        }
    }
    send_message(stream, b'D', &payload)
}

fn send_ready(stream: &mut ConnStream, session: &Session) -> Result<()> {
    let status = if session.in_transaction() { b'T' } else { b'I' };
    send_message(stream, b'Z', &[status])
}

fn send_error(stream: &mut ConnStream, severity: &str, code: &str, message: &str) -> Result<()> {
    let mut payload = Vec::new();
    for (field, value) in [
        (b'S', severity),
        (b'V', severity),
        (b'C', code),
        (b'M', message),
    ] {
        payload.push(field);
        push_cstring(&mut payload, value);
    }
    payload.push(0);
    send_message(stream, b'E', &payload)
}

fn sqlstate(error: &VaziError) -> &'static str {
    match error.code {
        ErrorCode::SyntaxError => "42601",
        ErrorCode::UndefinedTable => "42P01",
        ErrorCode::UndefinedColumn => "42703",
        ErrorCode::DuplicateKey => "23505",
        ErrorCode::ConstraintViolation => "23514",
        ErrorCode::PermissionDenied => "42501",
        ErrorCode::AuthenticationFailed => "28P01",
        ErrorCode::TypeMismatch | ErrorCode::InvalidValue => "22P02",
        ErrorCode::SerializationFailure | ErrorCode::LockConflict => "40001",
        ErrorCode::NotImplemented => "0A000",
        _ => "XX000",
    }
}

// ---------------------------------------------------------------------------
// Framing
// ---------------------------------------------------------------------------

const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;

fn read_startup_packet(stream: &mut ConnStream) -> Result<Option<Vec<u8>>> {
    let mut len_buf = [0u8; 4];
    match stream.read_exact(&mut len_buf) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let len = u32::from_be_bytes(len_buf) as usize;
    if !(8..=MAX_MESSAGE_BYTES).contains(&len) {
        return Err(VaziError::new(
            ErrorCode::ProtocolError,
            format!("invalid PG startup packet length {len}"),
        ));
    }
    let mut packet = vec![0u8; len - 4];
    stream.read_exact(&mut packet)?;
    Ok(Some(packet))
}

fn read_message(stream: &mut ConnStream) -> Result<Option<(u8, Vec<u8>)>> {
    let mut head = [0u8; 5];
    match stream.read_exact(&mut head) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let len = u32::from_be_bytes(head[1..5].try_into().unwrap()) as usize;
    if !(4..=MAX_MESSAGE_BYTES).contains(&len) {
        return Err(VaziError::new(
            ErrorCode::ProtocolError,
            format!("invalid PG message length {len}"),
        ));
    }
    let mut payload = vec![0u8; len - 4];
    stream.read_exact(&mut payload)?;
    Ok(Some((head[0], payload)))
}

fn send_message(stream: &mut ConnStream, kind: u8, payload: &[u8]) -> Result<()> {
    let mut out = Vec::with_capacity(payload.len() + 5);
    out.push(kind);
    out.extend_from_slice(&((payload.len() + 4) as u32).to_be_bytes());
    out.extend_from_slice(payload);
    stream.write_all(&out)?;
    stream.flush()?;
    Ok(())
}

fn push_cstring(out: &mut Vec<u8>, text: &str) {
    out.extend_from_slice(text.as_bytes());
    out.push(0);
}

fn cstring(payload: &[u8]) -> String {
    let end = payload
        .iter()
        .position(|b| *b == 0)
        .unwrap_or(payload.len());
    String::from_utf8_lossy(&payload[..end]).into_owned()
}

fn parse_startup_params(payload: &[u8]) -> Vec<(String, String)> {
    let mut params = Vec::new();
    let mut parts = payload.split(|b| *b == 0);
    loop {
        let key = match parts.next() {
            Some(key) if !key.is_empty() => String::from_utf8_lossy(key).into_owned(),
            _ => break,
        };
        let value = match parts.next() {
            Some(value) => String::from_utf8_lossy(value).into_owned(),
            None => break,
        };
        params.push((key, value));
    }
    params
}
