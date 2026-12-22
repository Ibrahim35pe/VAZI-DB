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
use std::time::{Duration, Instant};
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
/// (status, response headers lower-cased, body bytes) from
/// [`RestClient::request_raw`].
pub type RawResponse = (u16, Vec<(String, String)>, Vec<u8>);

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
    /// Total per-request deadline (DNS + connect + TLS + write +
    /// read). Default 30s; `Duration::ZERO` disables it.
    pub timeout: Duration,
    /// Largest response body accepted. Default 512 MiB.
    pub max_response_bytes: usize,
}

impl RestClient {
    pub fn new(host: &str, port: u16) -> Self {
        Self {
            host: host.to_string(),
            port,
            tls_ca_path: None,
            tls_server_name: None,
            authorization: None,
            timeout: Duration::from_secs(30),
            max_response_bytes: 512 * 1024 * 1024,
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
    /// Total per-request deadline (zero disables).
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }
    /// Largest response body accepted, in bytes.
    pub fn max_response_bytes(mut self, max: usize) -> Self {
        self.max_response_bytes = max;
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
        let body_text = body.map(|b| b.to_string_compact()).unwrap_or_default();
        let (status, _headers, response_body) = self.request_raw(
            method,
            path,
            Some(body_text.as_bytes()),
            "application/json",
            &[],
        )?;
        let response_body = String::from_utf8_lossy(&response_body).into_owned();
        let json = parse_json(&response_body)?;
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

    /// Raw binary request (streaming blob chunks): sends `body` as-is
    /// and returns (status, response headers lower-cased, body bytes)
    /// without interpreting the status — callers map errors. The
    /// response body is read by Content-Length into one buffer, so
    /// use this only for bounded payloads (blob chunks are capped at
    /// 8 MiB by the server); JSON calls go through `request`.
    pub fn request_raw(
        &self,
        method: &str,
        path: &str,
        body: Option<&[u8]>,
        content_type: &str,
        extra_headers: &[(String, String)],
    ) -> Result<RawResponse> {
        // One total deadline for DNS + connect + TLS + write +
        // read: per-read inactivity timeouts alone let a trickling
        // peer extend a request indefinitely.
        let deadline = if self.timeout.is_zero() {
            None
        } else {
            Some(Instant::now() + self.timeout)
        };
        let remaining = |deadline: Option<Instant>| -> Result<Option<Duration>> {
            match deadline {
                None => Ok(None),
                Some(d) => {
                    let left = d.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        Err(VaziError::new(
                            ErrorCode::Io,
                            "REST request timed out (total deadline exceeded)",
                        ))
                    } else {
                        Ok(Some(left))
                    }
                }
            }
        };
        // Bounded DNS (std resolver has no timeout: helper thread
        // + recv_timeout; the helper may linger, caller is bounded).
        let addrs: Vec<std::net::SocketAddr> = {
            let host = self.host.clone();
            let port = self.port;
            let (tx, rx) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                use std::net::ToSocketAddrs;
                let result = (host.as_str(), port)
                    .to_socket_addrs()
                    .map(|iter| iter.take(16).collect::<Vec<_>>());
                let _ = tx.send(result);
            });
            match remaining(deadline)? {
                Some(left) => rx
                    .recv_timeout(left)
                    .map_err(|_| VaziError::new(ErrorCode::Io, "REST DNS resolution timed out"))?
                    .map_err(VaziError::from)?,
                None => rx
                    .recv()
                    .map_err(|_| VaziError::new(ErrorCode::Io, "REST DNS resolver failed"))?
                    .map_err(VaziError::from)?,
            }
        };
        if addrs.is_empty() {
            return Err(VaziError::new(
                ErrorCode::Io,
                format!("resolve {}: no addresses", self.host),
            ));
        }
        let mut tcp = None;
        let mut last_err: Option<std::io::Error> = None;
        for addr in &addrs {
            let result = match remaining(deadline)? {
                Some(left) => TcpStream::connect_timeout(addr, left),
                None => TcpStream::connect(addr),
            };
            match result {
                Ok(stream) => {
                    tcp = Some(stream);
                    break;
                }
                Err(e) => last_err = Some(e),
            }
        }
        let tcp = match tcp {
            Some(stream) => stream,
            None => return Err(VaziError::from(last_err.unwrap())),
        };
        if let Some(left) = remaining(deadline)? {
            tcp.set_read_timeout(Some(left))?;
            tcp.set_write_timeout(Some(left))?;
        }
        let mut stream = match &self.tls_ca_path {
            Some(ca_path) => crate::tls::connect_tls_timeout(
                tcp,
                ca_path,
                self.tls_server_name.as_deref().unwrap_or(&self.host),
                remaining(deadline)?.unwrap_or(Duration::from_secs(30)),
            )?,
            None => crate::tls::ClientStream::Plain(tcp),
        };
        let body = body.unwrap_or(&[]);
        let mut head = format!(
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n",
            self.host,
            body.len()
        );
        if let Some(auth) = &self.authorization {
            head.push_str(&format!("Authorization: {auth}\r\n"));
        }
        for (name, value) in extra_headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        head.push_str("\r\n");
        if let Some(left) = remaining(deadline)? {
            stream.set_write_timeout(Some(left))?;
        }
        stream.write_all(head.as_bytes())?;
        if let Some(left) = remaining(deadline)? {
            stream.set_write_timeout(Some(left))?;
        }
        stream.write_all(body)?;
        stream.flush()?;

        // Bounded header reader: line/count caps, deadline checked
        // before every fill, socket timeout tightened to remaining.
        struct BoundedReader<'a> {
            stream: &'a mut crate::tls::ClientStream,
            buf: Vec<u8>,
            pos: usize,
            deadline: Option<Instant>,
        }
        impl BoundedReader<'_> {
            fn fill(&mut self) -> Result<bool> {
                if self.pos < self.buf.len() {
                    return Ok(true);
                }
                if let Some(d) = self.deadline {
                    let left = d.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        return Err(VaziError::new(
                            ErrorCode::Io,
                            "REST request timed out (total deadline exceeded)",
                        ));
                    }
                    self.stream.set_read_timeout(Some(left))?;
                }
                let mut chunk = [0u8; 8192];
                let n = self.stream.read(&mut chunk)?;
                if n == 0 {
                    return Ok(false);
                }
                self.buf = chunk[..n].to_vec();
                self.pos = 0;
                Ok(true)
            }
            fn read_line(&mut self, max: usize) -> Result<String> {
                let mut line = Vec::new();
                loop {
                    if !self.fill()? {
                        break;
                    }
                    while self.pos < self.buf.len() {
                        let b = self.buf[self.pos];
                        self.pos += 1;
                        line.push(b);
                        if line.len() > max {
                            return Err(VaziError::new(
                                ErrorCode::ProtocolError,
                                "HTTP response header line too long",
                            ));
                        }
                        if b == b'\n' {
                            return Ok(String::from_utf8_lossy(&line).into_owned());
                        }
                    }
                }
                Ok(String::from_utf8_lossy(&line).into_owned())
            }
            fn read_exact_into(&mut self, out: &mut Vec<u8>, mut want: usize) -> Result<()> {
                while want > 0 {
                    if !self.fill()? {
                        return Err(VaziError::new(
                            ErrorCode::Io,
                            "HTTP response body truncated",
                        ));
                    }
                    let take = want.min(self.buf.len() - self.pos);
                    out.extend_from_slice(&self.buf[self.pos..self.pos + take]);
                    self.pos += take;
                    want -= take;
                }
                Ok(())
            }
        }
        let mut reader = BoundedReader {
            stream: &mut stream,
            buf: Vec::new(),
            pos: 0,
            deadline,
        };
        let status_line = reader.read_line(64 * 1024)?;
        let status: u16 = status_line
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| VaziError::new(ErrorCode::ProtocolError, "malformed HTTP response"))?;
        let mut headers = Vec::new();
        let mut content_length = 0usize;
        loop {
            let line = reader.read_line(64 * 1024)?;
            if line.trim().is_empty() {
                break;
            }
            if headers.len() >= 256 {
                return Err(VaziError::new(
                    ErrorCode::ProtocolError,
                    "too many HTTP response headers",
                ));
            }
            if let Some((name, value)) = line.split_once(':') {
                let name = name.trim().to_ascii_lowercase();
                let value = value.trim().to_string();
                if name == "content-length" {
                    content_length = value.parse().unwrap_or(0);
                }
                headers.push((name, value));
            }
        }
        if content_length > self.max_response_bytes {
            return Err(VaziError::new(
                ErrorCode::PayloadTooLarge,
                format!(
                    "HTTP response body of {content_length} bytes exceeds client bound {}",
                    self.max_response_bytes
                ),
            ));
        }
        // Grow with bytes actually received; the announced length
        // must not force a full-size allocation up front.
        let mut response_body = Vec::with_capacity(content_length.min(64 * 1024));
        reader.read_exact_into(&mut response_body, content_length)?;
        Ok((status, headers, response_body))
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

#[cfg(test)]
mod rest_limit_tests {
    use super::*;
    use std::net::TcpListener;

    fn serve_once(response: Vec<u8>, trickle: bool) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut buf = [0u8; 4096];
                let _ = stream.read(&mut buf);
                if trickle {
                    for byte in response.chunks(1) {
                        if stream.write_all(byte).is_err() {
                            return;
                        }
                        std::thread::sleep(Duration::from_millis(50));
                    }
                } else {
                    let _ = stream.write_all(&response);
                }
            }
        });
        port
    }

    #[test]
    fn oversize_body_rejected_at_cap() {
        let body = vec![b'a'; 100_000];
        let mut response =
            format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len()).into_bytes();
        response.extend_from_slice(&body);
        let port = serve_once(response, false);
        let client = RestClient::new("127.0.0.1", port).max_response_bytes(1024);
        let err = client.health().unwrap_err();
        assert!(err.message.contains("exceeds client bound"), "{err}");
    }

    #[test]
    fn trickling_response_hits_total_deadline() {
        let response = b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n".to_vec();
        let port = serve_once(response, true);
        let client = RestClient::new("127.0.0.1", port).timeout(Duration::from_millis(300));
        let started = Instant::now();
        assert!(client.health().is_err());
        assert!(started.elapsed() < Duration::from_secs(2));
    }
}
