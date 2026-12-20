//! Phase 9 REST + change-feed client for `vazi-rs`.
//!
//! `RestClient` talks HTTP/1.1 JSON to the server's REST API
//! (Bearer token or Basic auth) and provides change-feed polling
//! helpers. Delivery is at-least-once with resume token = change
//! `seq`: persist the last processed seq and pass it as `since` on
//! reconnect; duplicates are possible if you resume from an older
//! seq. For push delivery use the WebSocket API (`/v1/ws`) from a
//! WebSocket-capable client (`crate::ws::ChangeFeedClient`, Phase C).

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;
use vazi_core::{ErrorCode, Result, VaziError};

/// Minimal JSON value (numbers keep raw text for exact 64-bit ints).
#[derive(Debug, Clone, PartialEq)]
pub enum Json {
    Null,
    Bool(bool),
    Number(String),
    String(String),
    Array(Vec<Json>),
    Object(Vec<(String, Json)>),
}

impl Json {
    pub fn str(value: &str) -> Json {
        Json::String(value.to_string())
    }
    pub fn u64(value: u64) -> Json {
        Json::Number(value.to_string())
    }
    pub fn i64(value: i64) -> Json {
        Json::Number(value.to_string())
    }
    pub fn object(fields: Vec<(&str, Json)>) -> Json {
        Json::Object(
            fields
                .into_iter()
                .map(|(k, v)| (k.to_string(), v))
                .collect(),
        )
    }
    pub fn get(&self, key: &str) -> Option<&Json> {
        match self {
            Json::Object(fields) => fields.iter().find(|(k, _)| k == key).map(|(_, v)| v),
            _ => None,
        }
    }
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Json::String(s) => Some(s),
            _ => None,
        }
    }
    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Json::Number(raw) => raw.parse().ok(),
            _ => None,
        }
    }
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Json::Number(raw) => raw.parse().ok(),
            _ => None,
        }
    }
    pub fn as_array(&self) -> Option<&[Json]> {
        match self {
            Json::Array(items) => Some(items),
            _ => None,
        }
    }
    pub fn to_string_compact(&self) -> String {
        let mut out = String::new();
        self.write(&mut out);
        out
    }
    fn write(&self, out: &mut String) {
        match self {
            Json::Null => out.push_str("null"),
            Json::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
            Json::Number(raw) => out.push_str(raw),
            Json::String(s) => write_string(out, s),
            Json::Array(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    item.write(out);
                }
                out.push(']');
            }
            Json::Object(fields) => {
                out.push('{');
                for (i, (k, v)) in fields.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    write_string(out, k);
                    out.push(':');
                    v.write(out);
                }
                out.push('}');
            }
        }
    }
}

fn write_string(out: &mut String, s: &str) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}

pub fn parse_json(text: &str) -> Result<Json> {
    let bytes = text.as_bytes();
    let mut pos = 0usize;
    let value = parse_value(bytes, &mut pos, 0)?;
    skip_ws(bytes, &mut pos);
    if pos != bytes.len() {
        return Err(VaziError::invalid("trailing characters after JSON value"));
    }
    Ok(value)
}

fn skip_ws(bytes: &[u8], pos: &mut usize) {
    while *pos < bytes.len() && matches!(bytes[*pos], b' ' | b'\t' | b'\n' | b'\r') {
        *pos += 1;
    }
}

fn parse_value(bytes: &[u8], pos: &mut usize, depth: usize) -> Result<Json> {
    if depth > 128 {
        return Err(VaziError::invalid("JSON nesting too deep"));
    }
    skip_ws(bytes, pos);
    match bytes.get(*pos) {
        Some(b'{') => {
            *pos += 1;
            let mut fields = Vec::new();
            skip_ws(bytes, pos);
            if bytes.get(*pos) == Some(&b'}') {
                *pos += 1;
                return Ok(Json::Object(fields));
            }
            loop {
                let key = match parse_value(bytes, pos, depth + 1)? {
                    Json::String(s) => s,
                    _ => return Err(VaziError::invalid("object key must be a string")),
                };
                skip_ws(bytes, pos);
                if bytes.get(*pos) != Some(&b':') {
                    return Err(VaziError::invalid("expected ':' in JSON object"));
                }
                *pos += 1;
                let value = parse_value(bytes, pos, depth + 1)?;
                fields.push((key, value));
                skip_ws(bytes, pos);
                match bytes.get(*pos) {
                    Some(b',') => *pos += 1,
                    Some(b'}') => {
                        *pos += 1;
                        return Ok(Json::Object(fields));
                    }
                    _ => return Err(VaziError::invalid("expected ',' or '}' in JSON object")),
                }
            }
        }
        Some(b'[') => {
            *pos += 1;
            let mut items = Vec::new();
            skip_ws(bytes, pos);
            if bytes.get(*pos) == Some(&b']') {
                *pos += 1;
                return Ok(Json::Array(items));
            }
            loop {
                items.push(parse_value(bytes, pos, depth + 1)?);
                skip_ws(bytes, pos);
                match bytes.get(*pos) {
                    Some(b',') => *pos += 1,
                    Some(b']') => {
                        *pos += 1;
                        return Ok(Json::Array(items));
                    }
                    _ => return Err(VaziError::invalid("expected ',' or ']' in JSON array")),
                }
            }
        }
        Some(b'"') => Ok(Json::String(parse_string(bytes, pos)?)),
        Some(b't') => literal(bytes, pos, "true", Json::Bool(true)),
        Some(b'f') => literal(bytes, pos, "false", Json::Bool(false)),
        Some(b'n') => literal(bytes, pos, "null", Json::Null),
        Some(b'-' | b'0'..=b'9') => {
            let start = *pos;
            while *pos < bytes.len()
                && matches!(bytes[*pos], b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9')
            {
                *pos += 1;
            }
            Ok(Json::Number(
                String::from_utf8_lossy(&bytes[start..*pos]).into_owned(),
            ))
        }
        _ => Err(VaziError::invalid("unexpected character in JSON")),
    }
}

fn literal(bytes: &[u8], pos: &mut usize, word: &str, value: Json) -> Result<Json> {
    if bytes[*pos..].starts_with(word.as_bytes()) {
        *pos += word.len();
        Ok(value)
    } else {
        Err(VaziError::invalid("invalid JSON literal"))
    }
}

fn parse_string(bytes: &[u8], pos: &mut usize) -> Result<String> {
    *pos += 1; // opening quote
    let mut out = String::new();
    loop {
        let byte = *bytes
            .get(*pos)
            .ok_or_else(|| VaziError::invalid("unterminated JSON string"))?;
        match byte {
            b'"' => {
                *pos += 1;
                return Ok(out);
            }
            b'\\' => {
                *pos += 1;
                let esc = *bytes
                    .get(*pos)
                    .ok_or_else(|| VaziError::invalid("unterminated JSON escape"))?;
                *pos += 1;
                match esc {
                    b'"' => out.push('"'),
                    b'\\' => out.push('\\'),
                    b'/' => out.push('/'),
                    b'b' => out.push('\u{08}'),
                    b'f' => out.push('\u{0c}'),
                    b'n' => out.push('\n'),
                    b'r' => out.push('\r'),
                    b't' => out.push('\t'),
                    b'u' => {
                        let hi = hex4(bytes, pos)?;
                        if (0xD800..0xDC00).contains(&hi) {
                            if bytes.get(*pos) == Some(&b'\\') && bytes.get(*pos + 1) == Some(&b'u')
                            {
                                *pos += 2;
                                let lo = hex4(bytes, pos)?;
                                let c = 0x10000 + ((hi - 0xD800) << 10) + lo.wrapping_sub(0xDC00);
                                out.push(
                                    char::from_u32(c).ok_or_else(|| {
                                        VaziError::invalid("invalid surrogate pair")
                                    })?,
                                );
                            } else {
                                return Err(VaziError::invalid("lone high surrogate"));
                            }
                        } else {
                            out.push(
                                char::from_u32(hi)
                                    .ok_or_else(|| VaziError::invalid("invalid \\u escape"))?,
                            );
                        }
                    }
                    _ => return Err(VaziError::invalid("invalid JSON escape")),
                }
            }
            _ => {
                let rest = std::str::from_utf8(&bytes[*pos..])
                    .map_err(|_| VaziError::invalid("invalid UTF-8 in JSON"))?;
                let c = rest.chars().next().unwrap();
                out.push(c);
                *pos += c.len_utf8();
            }
        }
    }
}

fn hex4(bytes: &[u8], pos: &mut usize) -> Result<u32> {
    if *pos + 4 > bytes.len() {
        return Err(VaziError::invalid("truncated \\u escape"));
    }
    let text = std::str::from_utf8(&bytes[*pos..*pos + 4])
        .map_err(|_| VaziError::invalid("invalid \\u escape"))?;
    let value =
        u32::from_str_radix(text, 16).map_err(|_| VaziError::invalid("invalid \\u escape"))?;
    *pos += 4;
    Ok(value)
}

/// One change-feed event (REST shape; row values are JSON with
/// `$type` wrappers for semantic types).
#[derive(Debug, Clone)]
pub struct ChangeEvent {
    pub seq: u64,
    pub commit_seq: u64,
    pub table: String,
    pub op: String,
    pub row_id: u64,
    pub pk: Option<Json>,
    pub revision: Option<u64>,
    pub row: Json,
}

#[derive(Debug, Clone)]
pub struct RestClient {
    pub host: String,
    pub port: u16,
    /// Phase B TLS CA bundle PEM; setting it switches to HTTPS.
    pub tls_ca_path: Option<std::path::PathBuf>,
    pub tls_server_name: Option<String>,
    authorization: Option<String>,
}

impl RestClient {
    pub fn new(host: &str, port: u16) -> Self {
        Self {
            host: host.to_string(),
            port,
            tls_ca_path: None,
            tls_server_name: None,
            authorization: None,
        }
    }
    /// Enable HTTPS, verifying against this CA bundle PEM.
    pub fn tls_ca(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.tls_ca_path = Some(path.into());
        self
    }
    pub fn tls_server_name(mut self, name: &str) -> Self {
        self.tls_server_name = Some(name.to_string());
        self
    }
    pub fn bearer(mut self, token: &str) -> Self {
        self.authorization = Some(format!("Bearer {token}"));
        self
    }
    pub fn basic(mut self, username: &str, password: &str) -> Self {
        self.authorization = Some(format!(
            "Basic {}",
            base64_encode(format!("{username}:{password}").as_bytes())
        ));
        self
    }

    /// Raw request; returns parsed JSON or an VaziError carrying the
    /// server's stable code.
    pub fn request(&self, method: &str, path: &str, body: Option<&Json>) -> Result<Json> {
        let tcp = TcpStream::connect((self.host.as_str(), self.port))?;
        let mut stream = match &self.tls_ca_path {
            Some(ca_path) => crate::tls::connect_tls(
                tcp,
                ca_path,
                self.tls_server_name.as_deref().unwrap_or(&self.host),
            )?,
            None => crate::tls::ClientStream::Plain(tcp),
        };
        stream.set_read_timeout(Some(Duration::from_secs(30)))?;
        let body_text = body.map(|b| b.to_string_compact()).unwrap_or_default();
        let mut request = format!(
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n",
            self.host,
            body_text.len()
        );
        if let Some(auth) = &self.authorization {
            request.push_str(&format!("Authorization: {auth}\r\n"));
        }
        request.push_str("\r\n");
        request.push_str(&body_text);
        stream.write_all(request.as_bytes())?;
        let mut raw = String::new();
        stream.read_to_string(&mut raw)?;
        let (head, response_body) = raw
            .split_once("\r\n\r\n")
            .ok_or_else(|| VaziError::new(ErrorCode::ProtocolError, "malformed HTTP response"))?;
        let status: u16 = head
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        let json = parse_json(response_body)?;
        if status >= 400 {
            let (code, message) = match json.get("error") {
                Some(error) => (
                    error.get("code").and_then(|c| c.as_u64()).unwrap_or(9002) as u32,
                    error
                        .get("message")
                        .and_then(|m| m.as_str())
                        .unwrap_or("HTTP error")
                        .to_string(),
                ),
                None => (9002, format!("HTTP {status}")),
            };
            return Err(VaziError::new(error_code_from_u32(code), message));
        }
        Ok(json)
    }

    pub fn health(&self) -> Result<Json> {
        self.request("GET", "/v1/health", None)
    }

    /// GET /v1/schemas — revisions + branches.
    pub fn schemas(&self) -> Result<Json> {
        self.request("GET", "/v1/schemas", None)
    }

    /// Next free schema revision for a migration manifest
    /// `to_revision`: max(existing revisions, active) + 1 — not
    /// active + 1 in general, because a failed/staged migration
    /// leaves its draft revision behind (friction report item 5).
    /// Parity with TypeScript/Python `nextRevision`/`next_revision`.
    pub fn next_revision(&self) -> Result<u64> {
        Ok(next_revision_from_schemas(&self.schemas()?))
    }

    /// POST /v1/query. `params` are JSON values (plain or `$type`).
    pub fn query(&self, sql: &str, params: &[Json], revision: Option<u64>) -> Result<Json> {
        let mut fields = vec![
            ("sql".to_string(), Json::String(sql.to_string())),
            ("params".to_string(), Json::Array(params.to_vec())),
        ];
        if let Some(revision) = revision {
            fields.push(("revision".to_string(), Json::Number(revision.to_string())));
        }
        self.request("POST", "/v1/query", Some(&Json::Object(fields)))
    }

    /// GET /v1/changes?since=&table=&limit= — one page of events plus
    /// (next_since, latest_seq).
    pub fn changes_since(
        &self,
        since: u64,
        table: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<ChangeEvent>, u64, u64)> {
        let mut path = format!("/v1/changes?since={since}&limit={limit}");
        if let Some(table) = table {
            path.push_str(&format!("&table={table}"));
        }
        let json = self.request("GET", &path, None)?;
        let events = json
            .get("events")
            .and_then(|e| e.as_array())
            .unwrap_or(&[])
            .iter()
            .map(|e| ChangeEvent {
                seq: e.get("seq").and_then(|v| v.as_u64()).unwrap_or(0),
                commit_seq: e.get("commit_seq").and_then(|v| v.as_u64()).unwrap_or(0),
                table: e
                    .get("table")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string(),
                op: e
                    .get("op")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string(),
                row_id: e.get("row_id").and_then(|v| v.as_u64()).unwrap_or(0),
                pk: e.get("pk").cloned().filter(|v| *v != Json::Null),
                revision: e.get("revision").and_then(|v| v.as_u64()),
                row: e.get("row").cloned().unwrap_or(Json::Null),
            })
            .collect();
        Ok((
            events,
            json.get("next_since")
                .and_then(|v| v.as_u64())
                .unwrap_or(since),
            json.get("latest_seq").and_then(|v| v.as_u64()).unwrap_or(0),
        ))
    }

    /// Poll the change feed, invoking `on_event` per event in seq
    /// order, until `max_events` have been delivered (or forever if
    /// None — the callback can return false to stop). Returns the
    /// last delivered seq (persist it as your resume token).
    pub fn poll_changes<F>(
        &self,
        mut since: u64,
        table: Option<&str>,
        interval: Duration,
        max_events: Option<usize>,
        mut on_event: F,
    ) -> Result<u64>
    where
        F: FnMut(&ChangeEvent) -> bool,
    {
        let mut delivered = 0usize;
        loop {
            let (events, next_since, _) = self.changes_since(since, table, 256)?;
            if events.is_empty() {
                if max_events.map(|m| delivered >= m).unwrap_or(false) {
                    return Ok(since);
                }
                std::thread::sleep(interval);
                continue;
            }
            for event in &events {
                since = event.seq;
                delivered += 1;
                if !on_event(event) {
                    return Ok(since);
                }
                if max_events.map(|m| delivered >= m).unwrap_or(false) {
                    return Ok(since);
                }
            }
            since = next_since.max(since);
        }
    }
}

fn error_code_from_u32(code: u32) -> ErrorCode {
    match code {
        1001 => ErrorCode::InvalidValue,
        1002 => ErrorCode::TypeMismatch,
        1010 => ErrorCode::AuthenticationFailed,
        1011 => ErrorCode::PermissionDenied,
        1013 => ErrorCode::RateLimited,
        1014 => ErrorCode::PayloadTooLarge,
        1015 => ErrorCode::TransactionNotFound,
        4001 => ErrorCode::DuplicateKey,
        6001 => ErrorCode::SyntaxError,
        6002 => ErrorCode::UndefinedTable,
        6003 => ErrorCode::UndefinedColumn,
        6004 => ErrorCode::ConstraintViolation,
        _ => ErrorCode::Internal,
    }
}

fn base64_encode(data: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in data.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        out.push(TABLE[(b[0] >> 2) as usize] as char);
        out.push(TABLE[(((b[0] & 3) << 4) | (b[1] >> 4)) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[(((b[1] & 0xF) << 2) | (b[2] >> 6)) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(b[2] & 0x3F) as usize] as char
        } else {
            '='
        });
    }
    out
}

/// Pure form of [`RestClient::next_revision`] over a parsed
/// GET /v1/schemas response.
pub fn next_revision_from_schemas(schemas: &Json) -> u64 {
    let mut highest = schemas
        .get("active_revision")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    if let Some(revisions) = schemas.get("revisions").and_then(|v| v.as_array()) {
        for revision in revisions {
            if let Some(number) = revision.get("revision").and_then(|v| v.as_u64()) {
                highest = highest.max(number);
            }
        }
    }
    highest + 1
}

#[cfg(test)]
mod next_revision_tests {
    use super::{next_revision_from_schemas, parse_json};

    #[test]
    fn next_revision_is_max_plus_one_not_active_plus_one() {
        let schemas =
            parse_json(r#"{"active_revision":2,"revisions":[{"revision":1},{"revision":5}]}"#)
                .unwrap();
        assert_eq!(next_revision_from_schemas(&schemas), 6);
        let empty = parse_json(r#"{"active_revision":null,"revisions":[]}"#).unwrap();
        assert_eq!(next_revision_from_schemas(&empty), 1);
    }
}
