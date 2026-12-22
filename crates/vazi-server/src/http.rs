//! HTTP REST API (Phase 9): own HTTP/1.1 implementation over std TCP
//! (no external crates). Keep-alive, Content-Length and chunked
//! request bodies, request-size limits, Bearer-token / Basic auth,
//! per-identity rate limiting, JSON errors with stable VAZI codes.
//! The same listener upgrades `GET /v1/ws` to WebSocket (see `ws`).
//! HTTPS/WSS when TLS is configured (Phase B, rustls); plain HTTP is
//! loopback/trusted-networks only.
//! API contract: docs/openapi.yaml + docs/HTTP_API.md.

use crate::codec;
use crate::consensus::RouterState;
use crate::json::Json;
use crate::tls::ConnStream;
use crate::{check_role, log, Identity, RestTxn, RestTxnEntry, Shared};
use std::io::{BufRead, BufReader, Read, Write};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use vazi_core::{ErrorCode, Result, VaziError};
use vazi_protocol::crypto;
use vazi_protocol::Role;
use vazi_sql::{ChangeEvent, Migration, QueryResult};
use vazi_types::{Date, Decimal, GeoPoint, Money, Percentage, Time, Timestamp, Uuid, Value};

/// Every implemented route (method, path template). The OpenAPI spec
/// test asserts docs/openapi.yaml documents exactly these paths.
pub const ROUTES: &[(&str, &str)] = &[
    ("GET", "/"),
    ("GET", "/v1/health"),
    ("GET", "/v1/metrics"),
    ("GET", "/v1/openapi.yaml"),
    ("POST", "/v1/query"),
    ("POST", "/v1/transactions"),
    ("GET", "/v1/transactions/{id}"),
    ("DELETE", "/v1/transactions/{id}"),
    ("POST", "/v1/transactions/{id}/query"),
    ("POST", "/v1/transactions/{id}/commit"),
    ("POST", "/v1/transactions/{id}/rollback"),
    ("GET", "/v1/databases"),
    ("POST", "/v1/databases"),
    ("GET", "/v1/databases/{db}"),
    ("DELETE", "/v1/databases/{db}"),
    ("GET", "/v1/schemas"),
    ("GET", "/v1/schemas/{revision}"),
    ("GET", "/v1/migrations"),
    ("POST", "/v1/migrations"),
    ("GET", "/v1/migrations/{id}"),
    ("POST", "/v1/migrations/validate"),
    ("POST", "/v1/migrations/stage"),
    ("POST", "/v1/migrations/activate"),
    ("GET", "/v1/changes"),
    ("GET", "/v1/ws"),
    ("POST", "/v1/admin/tokens"),
    ("GET", "/v1/admin/tokens"),
    ("DELETE", "/v1/admin/tokens/{id}"),
    ("GET", "/v1/admin/users"),
    ("POST", "/v1/admin/users"),
    ("DELETE", "/v1/admin/users/{username}"),
    ("GET", "/v1/admin/sessions"),
    ("GET", "/v1/admin/audit"),
    ("POST", "/v1/admin/backup"),
    ("GET", "/v1/admin/replication/status"),
    ("GET", "/v1/admin/replication/standbys"),
    ("POST", "/v1/admin/replication/standbys"),
    ("DELETE", "/v1/admin/replication/standbys/{id}"),
    ("POST", "/v1/admin/replication/promote"),
    ("POST", "/v1/admin/replication/rejoin"),
    ("POST", "/v1/admin/replication/pause"),
    ("POST", "/v1/admin/replication/resume"),
    ("POST", "/v1/migrations/plan"),
    ("POST", "/v1/migrations/drain"),
    ("POST", "/v1/migrations/retire"),
    ("POST", "/v1/migrations/rollback"),
    ("GET", "/v1/evolution/status"),
    ("GET", "/v1/evolution/clients"),
    ("POST", "/v1/evolution/clients"),
    ("DELETE", "/v1/evolution/clients/{id}"),
    ("GET", "/v1/evolution/graph"),
    ("POST", "/v1/evolution/validate"),
    ("POST", "/v1/evolution/gate/evaluate"),
    ("POST", "/v1/evolution/gate/approve"),
    ("POST", "/v1/evolution/gate/apply"),
    ("POST", "/v1/evolution/twin"),
    ("POST", "/v1/blobs/uploads"),
    ("GET", "/v1/blobs/uploads/{id}"),
    ("PUT", "/v1/blobs/uploads/{id}/chunks/{index}"),
    ("POST", "/v1/blobs/uploads/{id}/commit"),
    ("DELETE", "/v1/blobs/uploads/{id}"),
    ("GET", "/v1/blobs"),
    ("GET", "/v1/blobs/{id}"),
    ("DELETE", "/v1/blobs/{id}"),
    ("GET", "/v1/blobs/{id}/chunks/{index}"),
    ("GET", "/portal"),
    ("GET", "/portal/{path}"),
    ("GET", "/studio"),
    ("GET", "/studio/{path}"),
];

const MAX_HEADER_BYTES: usize = 64 * 1024;
/// Body cap before authentication is *verified*: an unauthenticated
/// peer must not make the server buffer a media-sized body before
/// proving identity. Merely presenting an Authorization header does
/// not raise the cap — for a body over this limit (or chunked) the
/// credentials are verified first and the identity is carried in
/// the request so routing does not authenticate twice. Verified
/// requests keep the configured `max_request_bytes`.
const MAX_UNAUTHENTICATED_BODY_BYTES: usize = 1024 * 1024;
/// REST transaction registry bounds (global / per identity).
const MAX_REST_TXNS: usize = 1024;
const MAX_REST_TXNS_PER_OWNER: usize = 64;
const OPENAPI_YAML: &str = include_str!("../assets/docs/openapi.yaml");

#[derive(Debug)]
pub struct Request {
    pub method: String,
    pub path: String,
    pub query: Vec<(String, String)>,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    pub http11: bool,
    /// Identity already verified by the body-size gate (large or
    /// chunked body). Routing/blob handlers reuse it instead of
    /// authenticating a second time (Argon2 / failure counting).
    pub(crate) identity: Option<Identity>,
}

impl Request {
    /// Verified identity: the one from the body-size gate when
    /// present, otherwise authenticate now.
    pub(crate) fn authenticate(&self, shared: &Shared, peer_ip: &str) -> Result<Identity> {
        match &self.identity {
            Some(identity) => Ok(identity.clone()),
            None => shared.authenticate(self.header("authorization"), None, Some(peer_ip)),
        }
    }
}

impl Request {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
    pub fn query_param(&self, name: &str) -> Option<&str> {
        self.query
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }
    pub fn json_body(&self) -> Result<Json> {
        if self.body.is_empty() {
            return Ok(Json::Object(Vec::new()));
        }
        let text = std::str::from_utf8(&self.body)
            .map_err(|_| VaziError::invalid("request body is not valid UTF-8"))?;
        crate::json::parse(text)
    }
}

#[derive(Debug)]
pub(crate) struct HttpError {
    pub(crate) status: u16,
    pub(crate) code: u32,
    pub(crate) message: String,
    /// Extra response headers (already CRLF-terminated lines), e.g.
    /// `Content-Range` on a 416 from the blob range endpoint.
    pub(crate) extra_headers: String,
}

impl From<VaziError> for HttpError {
    fn from(e: VaziError) -> Self {
        let status = match e.code {
            ErrorCode::AuthenticationFailed => 401,
            ErrorCode::PermissionDenied => 403,
            ErrorCode::RateLimited => 429,
            ErrorCode::PayloadTooLarge => 413,
            ErrorCode::RecordNotFound
            | ErrorCode::UndefinedTable
            | ErrorCode::RevisionNotFound
            | ErrorCode::TxnNotFound
            | ErrorCode::TransactionNotFound
            | ErrorCode::KeyNotFound => 404,
            ErrorCode::DuplicateKey
            | ErrorCode::ConstraintViolation
            | ErrorCode::SchemaConflict
            | ErrorCode::MigrationState
            | ErrorCode::LockConflict
            | ErrorCode::SerializationFailure
            | ErrorCode::IncompatibleBranch => 409,
            ErrorCode::Io
            | ErrorCode::Internal
            | ErrorCode::NotImplemented
            | ErrorCode::PageCorrupt => 500,
            _ => 400,
        };
        HttpError {
            status,
            code: e.code.as_u32(),
            message: e.message,
            extra_headers: String::new(),
        }
    }
}

type HttpResult = std::result::Result<(u16, Json), HttpError>;

pub(crate) fn err(status: u16, code: u32, message: impl Into<String>) -> HttpError {
    HttpError {
        status,
        code,
        message: message.into(),
        extra_headers: String::new(),
    }
}

pub(crate) fn handle_http_connection(stream: ConnStream, shared: &Shared) -> Result<()> {
    let _ = stream.set_nodelay();
    let peer_ip = stream
        .peer_addr()
        .map(|a| a.ip().to_string())
        .unwrap_or_else(|_| "?".into());
    let _ = stream.set_read_timeout(shared.config.read_timeout());
    // Request-head deadline: capped at 30s even if the operator
    // disabled/raised the idle timeout (headers never legitimately
    // drip longer than that; slow-loris bound).
    let head_timeout = shared
        .config
        .read_timeout()
        .unwrap_or(Duration::from_secs(30))
        .min(Duration::from_secs(30));
    let mut reader = BufReader::new(stream);
    loop {
        // read_body_pieces tightens the socket timeout to the body
        // budget; restore the configured idle timeout per request.
        let _ = reader
            .get_ref()
            .set_read_timeout(shared.config.read_timeout());
        let request = match read_request(&mut reader, shared, &peer_ip, head_timeout) {
            Ok(Some(request)) => request,
            Ok(None) => return Ok(()), // clean EOF
            Err(e) => {
                shared.metrics.error();
                let _ = write_error(reader.get_mut(), &e, false);
                // Drain any unread request bytes before closing so the
                // error response is not destroyed by a TCP RST (the
                // oversized-body path rejects before reading the body).
                reader.get_mut().shutdown_write();
                let _ = reader
                    .get_ref()
                    .set_read_timeout(Some(Duration::from_millis(300)));
                let mut sink = [0u8; 8192];
                let mut drained = 0usize;
                loop {
                    match reader.read(&mut sink) {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            drained += n;
                            if drained > 8 * 1024 * 1024 {
                                break;
                            }
                        }
                    }
                }
                return Ok(());
            }
        };
        shared
            .metrics
            .http_requests_total
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let keep_alive = request.http11
            && !request
                .header("connection")
                .map(|v| v.eq_ignore_ascii_case("close"))
                .unwrap_or(false);
        // WebSocket upgrade takes over the connection.
        if request.method == "GET"
            && request.path == "/v1/ws"
            && request
                .header("upgrade")
                .map(|v| v.eq_ignore_ascii_case("websocket"))
                .unwrap_or(false)
        {
            return crate::ws::handle_websocket(reader, shared, &request, &peer_ip);
        }
        // Streaming blob endpoints move raw chunk bytes, so they
        // bypass the JSON router (auth/rate-limit pipeline is shared
        // inside blob::handle).
        if crate::blob::is_blob_path(&request.path) {
            // Blob chunks are node-local files and do not
            // replicate; refuse mutations in consensus mode
            // instead of silently diverging (reads stay local).
            if (shared.consensus_enabled() || shared.replication_enabled())
                && request.method != "GET"
            {
                shared.metrics.error();
                let _ = write_error(
                    reader.get_mut(),
                    &err(
                        501,
                        ErrorCode::NotImplemented.as_u32(),
                        "blob uploads/deletes are not supported in consensus/replication mode: blob files are node-local and would diverge from the other nodes; store media in a BINARY column (replicated) instead",
                    ),
                    keep_alive,
                );
                if !keep_alive {
                    reader.get_mut().shutdown_write();
                    return Ok(());
                }
                continue;
            }
            match crate::blob::handle(shared, &request, &peer_ip) {
                Ok(resp) => {
                    if resp.status >= 400 {
                        shared.metrics.error();
                    }
                    write_response(
                        reader.get_mut(),
                        resp.status,
                        &resp.content_type,
                        &resp.body,
                        keep_alive,
                        &resp.extra_headers,
                    )?;
                }
                Err(e) => {
                    shared.metrics.error();
                    write_error(reader.get_mut(), &e, keep_alive)?;
                }
            }
            if !keep_alive {
                reader.get_mut().shutdown_write();
                return Ok(());
            }
            continue;
        }
        let response = route(shared, &request, &peer_ip);
        match response {
            Ok((status, body)) => {
                if status >= 400 {
                    shared.metrics.error();
                }
                write_json(reader.get_mut(), status, &body, keep_alive)?;
            }
            Err(e) => {
                shared.metrics.error();
                write_error(reader.get_mut(), &e, keep_alive)?;
            }
        }
        if !keep_alive {
            // TLS close_notify (plain: FIN) so clients do not see a
            // truncated stream.
            reader.get_mut().shutdown_write();
            return Ok(());
        }
    }
}

/// Read one line with a hard cap enforced *during* the read (the
/// old `BufRead::read_line` buffered an unbounded line before the
/// length check ran, so a peer could force arbitrary allocation
/// with a single header line). `Ok(None)` = clean EOF before any
/// byte. Also enforces the request-head deadline between chunks.
fn read_line_capped(
    reader: &mut BufReader<ConnStream>,
    max_bytes: usize,
    head_timeout: Option<Duration>,
    deadline: &mut Option<Instant>,
) -> std::result::Result<Option<String>, HttpError> {
    let mut buf: Vec<u8> = Vec::new();
    loop {
        if deadline.map(|d| Instant::now() > d).unwrap_or(false) {
            return Err(err(408, 1012, "request head read timeout"));
        }
        let available = reader
            .fill_buf()
            .map_err(|e| err(400, 1012, format!("cannot read request: {e}")))?;
        // The head deadline starts at the first byte, not when we
        // began waiting: keep-alive idle time between requests is
        // bounded by the socket read timeout, not the head cap.
        if !available.is_empty() && deadline.is_none() {
            if let Some(timeout) = head_timeout {
                *deadline = Some(Instant::now() + timeout);
            }
        }
        if available.is_empty() {
            if buf.is_empty() {
                return Ok(None);
            }
            break; // EOF mid-line: return what arrived (parsers reject)
        }
        let take = match available.iter().position(|b| *b == b'\n') {
            Some(pos) => pos + 1,
            None => available.len(),
        };
        if buf.len() + take > max_bytes {
            return Err(err(431, 1014, "request line/header too large"));
        }
        buf.extend_from_slice(&available[..take]);
        let done = buf.last() == Some(&b'\n');
        reader.consume(take);
        if done {
            break;
        }
    }
    String::from_utf8(buf)
        .map(Some)
        .map_err(|_| err(400, 1012, "request head is not valid UTF-8"))
}

/// Stream exactly `length` body bytes into `body` in bounded pieces
/// (never pre-allocate the announced Content-Length: a peer
/// announcing 192 MiB and sending nothing must cost ~nothing).
/// Total deadline for receiving a request body of `length`
/// bytes: the per-read idle timeout alone lets a peer drip one
/// byte per timeout window and hold the connection slot
/// indefinitely. The budget allows a slow-but-real upload
/// (~16 KiB/s floor, 30s minimum, 1h maximum).
fn body_deadline(length: usize) -> Duration {
    Duration::from_secs((length / (16 * 1024)) as u64)
        .clamp(Duration::from_secs(30), Duration::from_secs(3600))
}

fn read_body_pieces(
    reader: &mut BufReader<ConnStream>,
    body: &mut Vec<u8>,
    length: usize,
) -> std::result::Result<(), HttpError> {
    read_body_pieces_until(reader, body, length, Instant::now() + body_deadline(length))
}

fn read_body_pieces_until(
    reader: &mut BufReader<ConnStream>,
    body: &mut Vec<u8>,
    length: usize,
    deadline: Instant,
) -> std::result::Result<(), HttpError> {
    body.reserve(length.min(1024 * 1024));
    let mut remaining = length;
    let mut piece = [0u8; 64 * 1024];
    while remaining > 0 {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(err(408, 1012, "request body read timeout"));
        }
        // Bound each read by the remaining total budget as well
        // as the socket's idle timeout (whichever fires first is
        // the smaller; setting the socket timeout to the budget
        // remainder can only tighten it for this body — the
        // caller restores the configured timeout afterwards).
        let _ = reader.get_ref().set_read_timeout(Some(left));
        let want = remaining.min(piece.len());
        reader
            .read_exact(&mut piece[..want])
            .map_err(|e| err(400, 1012, format!("cannot read request body: {e}")))?;
        body.extend_from_slice(&piece[..want]);
        remaining -= want;
    }
    Ok(())
}

fn read_request(
    reader: &mut BufReader<ConnStream>,
    shared: &Shared,
    peer_ip: &str,
    head_timeout: Duration,
) -> std::result::Result<Option<Request>, HttpError> {
    let max_body = shared.config.max_request_bytes;
    let allow_anonymous = shared.config.allow_anonymous;
    let mut head_deadline: Option<Instant> = None;
    // Request line.
    let Some(line) = read_line_capped(
        reader,
        MAX_HEADER_BYTES,
        Some(head_timeout),
        &mut head_deadline,
    )?
    else {
        return Ok(None);
    };
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap_or("").to_ascii_uppercase();
    let target = parts.next().unwrap_or("").to_string();
    let version = parts.next().unwrap_or("");
    if method.is_empty() || target.is_empty() || !version.starts_with("HTTP/") {
        return Err(err(400, 1012, "malformed HTTP request line"));
    }
    let http11 = version != "HTTP/1.0";
    // Headers.
    let mut headers = Vec::new();
    let mut header_bytes = line.len();
    loop {
        let Some(hline) = read_line_capped(
            reader,
            MAX_HEADER_BYTES.saturating_sub(header_bytes),
            Some(head_timeout),
            &mut head_deadline,
        )?
        else {
            return Err(err(400, 1012, "connection closed inside headers"));
        };
        header_bytes += hline.len();
        if header_bytes > MAX_HEADER_BYTES || headers.len() > 256 {
            return Err(err(431, 1014, "headers too large"));
        }
        let hline = hline.trim_end();
        if hline.is_empty() {
            break;
        }
        let (name, value) = hline
            .split_once(':')
            .ok_or_else(|| err(400, 1012, "malformed header line"))?;
        headers.push((name.trim().to_string(), value.trim().to_string()));
    }
    // Ambiguous message framing is refused outright: duplicate
    // Content-Length headers (even identical ones), or
    // Transfer-Encoding together with Content-Length, are the
    // classic request-smuggling / keep-alive desync shapes. A
    // Transfer-Encoding that is not chunked is not implemented
    // and must not be silently ignored while Content-Length is
    // honoured instead.
    {
        let content_lengths: Vec<&str> = headers
            .iter()
            .filter(|(k, _)| k.eq_ignore_ascii_case("content-length"))
            .map(|(_, v)| v.as_str())
            .collect();
        if content_lengths.len() > 1 {
            return Err(err(400, 1012, "duplicate Content-Length headers"));
        }
        let transfer_encodings: Vec<String> = headers
            .iter()
            .filter(|(k, _)| k.eq_ignore_ascii_case("transfer-encoding"))
            .map(|(_, v)| v.to_ascii_lowercase())
            .collect();
        if !transfer_encodings.is_empty() {
            if !content_lengths.is_empty() {
                return Err(err(
                    400,
                    1012,
                    "Transfer-Encoding with Content-Length is not accepted",
                ));
            }
            let joined = transfer_encodings.join(",");
            if joined.trim() != "chunked" {
                return Err(err(
                    400,
                    1012,
                    "unsupported Transfer-Encoding (only chunked)",
                ));
            }
        }
    }
    let (path, query) = match target.split_once('?') {
        Some((path, qs)) => (
            codec::percent_decode(path),
            qs.split('&')
                .filter(|pair| !pair.is_empty())
                .map(|pair| match pair.split_once('=') {
                    Some((k, v)) => (codec::percent_decode(k), codec::percent_decode(v)),
                    None => (codec::percent_decode(pair), String::new()),
                })
                .collect(),
        ),
        None => (codec::percent_decode(&target), Vec::new()),
    };
    // Blob chunk/control bodies are capped far below the general
    // request limit, enforced here *before* the body is read so the
    // server never buffers more than one chunk (see blob::body_cap).
    let max_body = if crate::blob::is_blob_path(&path) {
        crate::blob::body_cap(&method, &path, max_body)
    } else {
        max_body
    };
    // Pre-auth allocation bound: a body over the unauthenticated
    // cap (or chunked, whose size is unknown up front) is only
    // buffered after the credentials are *verified* — presenting
    // any Authorization header is not enough. Anonymous mode is an
    // explicit operator choice and keeps the configured cap.
    let chunked = headers.iter().any(|(k, v)| {
        k.eq_ignore_ascii_case("transfer-encoding") && v.to_ascii_lowercase().contains("chunked")
    });
    let declared_len = headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
        .and_then(|(_, v)| v.trim().parse::<usize>().ok());
    let mut identity = None;
    let max_body = if allow_anonymous || max_body <= MAX_UNAUTHENTICATED_BODY_BYTES {
        max_body
    } else if chunked
        || declared_len
            .map(|n| n > MAX_UNAUTHENTICATED_BODY_BYTES)
            .unwrap_or(false)
    {
        let authorization = headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("authorization"))
            .map(|(_, v)| v.as_str());
        match shared.authenticate(authorization, None, Some(peer_ip)) {
            Ok(verified) => {
                identity = Some(verified);
                max_body
            }
            // Refuse before reading the body; the caller drains
            // the socket so the 401 is not lost to a RST.
            Err(e) => return Err(HttpError::from(e)),
        }
    } else {
        max_body.min(MAX_UNAUTHENTICATED_BODY_BYTES)
    };
    let mut request = Request {
        method,
        path,
        query,
        headers,
        body: Vec::new(),
        http11,
        identity,
    };
    // Body: chunked or Content-Length, streamed in bounded pieces.
    if request
        .header("transfer-encoding")
        .map(|v| v.to_ascii_lowercase().contains("chunked"))
        .unwrap_or(false)
    {
        // One total deadline for the whole chunked body (per-chunk
        // deadlines would let a drip reset the budget forever).
        let chunked_deadline = Instant::now() + body_deadline(max_body);
        loop {
            if Instant::now() > chunked_deadline {
                return Err(err(408, 1012, "request body read timeout"));
            }
            let Some(size_line) = read_line_capped(reader, 8 * 1024, None, &mut None)? else {
                return Err(err(400, 1012, "connection closed inside chunked body"));
            };
            let size = usize::from_str_radix(size_line.trim().split(';').next().unwrap_or(""), 16)
                .map_err(|_| err(400, 1012, "malformed chunk size"))?;
            if size == 0 {
                // Trailer headers until blank line (capped).
                let mut trailer_bytes = 0usize;
                while let Some(trailer) =
                    read_line_capped(reader, MAX_HEADER_BYTES, None, &mut None)?
                {
                    trailer_bytes += trailer.len();
                    if trailer.trim().is_empty() || trailer_bytes > MAX_HEADER_BYTES {
                        break;
                    }
                }
                break;
            }
            if request.body.len() + size > max_body {
                return Err(err(
                    413,
                    ErrorCode::PayloadTooLarge.as_u32(),
                    format!("request body exceeds limit of {max_body} bytes"),
                ));
            }
            read_body_pieces_until(reader, &mut request.body, size, chunked_deadline)?;
            let mut crlf = [0u8; 2];
            reader
                .read_exact(&mut crlf)
                .map_err(|e| err(400, 1012, format!("cannot read chunk terminator: {e}")))?;
        }
    } else if let Some(length) = request.header("content-length") {
        let length: usize = length
            .trim()
            .parse()
            .map_err(|_| err(400, 1012, "malformed Content-Length"))?;
        if length > max_body {
            return Err(err(
                413,
                ErrorCode::PayloadTooLarge.as_u32(),
                format!("request body exceeds limit of {max_body} bytes"),
            ));
        }
        read_body_pieces(reader, &mut request.body, length)?;
    }
    Ok(Some(request))
}

fn status_text(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        206 => "Partial Content",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        413 => "Payload Too Large",
        416 => "Range Not Satisfiable",
        429 => "Too Many Requests",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        _ => "Status",
    }
}

fn write_response(
    writer: &mut ConnStream,
    status: u16,
    content_type: &str,
    body: &[u8],
    keep_alive: bool,
    extra_headers: &str,
) -> Result<()> {
    let head = format!(
        "HTTP/1.1 {status} {}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: {}\r\n{extra_headers}\r\n",
        status_text(status),
        body.len(),
        if keep_alive { "keep-alive" } else { "close" },
    );
    writer.write_all(head.as_bytes())?;
    writer.write_all(body)?;
    writer.flush()?;
    Ok(())
}

fn write_json(writer: &mut ConnStream, status: u16, body: &Json, keep_alive: bool) -> Result<()> {
    // Static portal/studio files smuggle body + content type markers.
    if let (Some(text), Some(content_type)) = (
        body.get("__static").and_then(|v| v.as_str()),
        body.get("__static_type").and_then(|v| v.as_str()),
    ) {
        return write_response(
            writer,
            status,
            content_type,
            text.as_bytes(),
            keep_alive,
            "Cache-Control: no-cache\r\nX-Content-Type-Options: nosniff\r\n\
             Content-Security-Policy: default-src 'self'; script-src 'self'; \
             style-src 'self'; connect-src 'self'; img-src 'self' data:; \
             base-uri 'none'; frame-ancestors 'none'\r\n",
        );
    }
    // The OpenAPI route smuggles YAML through a string body marker.
    if let Some(yaml) = body.get("__yaml").and_then(|v| v.as_str()) {
        return write_response(
            writer,
            status,
            "application/yaml; charset=utf-8",
            yaml.as_bytes(),
            keep_alive,
            "",
        );
    }
    write_response(
        writer,
        status,
        "application/json; charset=utf-8",
        body.to_string_compact().as_bytes(),
        keep_alive,
        SECURITY_HEADERS,
    )
}

/// Headers on every API (JSON/YAML/error) response. `no-store`:
/// responses can carry a freshly minted API token or replication
/// secret, which must never sit in a browser/proxy cache.
pub(crate) const SECURITY_HEADERS: &str = "Cache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\nContent-Security-Policy: default-src 'none'; frame-ancestors 'none'\r\n";

fn write_error(writer: &mut ConnStream, e: &HttpError, keep_alive: bool) -> Result<()> {
    let body = Json::obj(vec![(
        "error",
        Json::obj(vec![
            ("code", Json::u64(e.code as u64)),
            ("message", Json::str(e.message.clone())),
            ("status", Json::u64(e.status as u64)),
        ]),
    )]);
    let extra = match e.status {
        401 => "WWW-Authenticate: Bearer realm=\"vazi\", Basic realm=\"vazi\"\r\n",
        429 => "Retry-After: 60\r\n",
        _ => "",
    };
    let extra = format!("{extra}{SECURITY_HEADERS}{}", e.extra_headers);
    write_response(
        writer,
        e.status,
        "application/json; charset=utf-8",
        body.to_string_compact().as_bytes(),
        keep_alive,
        &extra,
    )
}

// ---------------------------------------------------------------------------
// Routing
// ---------------------------------------------------------------------------

fn route(shared: &Shared, request: &Request, peer_ip: &str) -> HttpResult {
    let method = request.method.as_str();
    let path = request.path.as_str();
    // Public routes (still IP rate-limited).
    if method == "GET" && (path == "/" || path == "/v1/health" || path == "/v1/openapi.yaml") {
        shared.rate_check(&format!("ip:{peer_ip}"))?;
        if path == "/v1/health" {
            // Detailed health (disk, WAL, consensus, archive state)
            // is admin-only; everyone else gets liveness only.
            let is_admin = match &request.identity {
                Some(identity) => identity.role == Role::Admin,
                None if request.header("authorization").is_some()
                    || shared.config.allow_anonymous =>
                {
                    shared
                        .authenticate(request.header("authorization"), None, Some(peer_ip))
                        .map(|identity| identity.role == Role::Admin)
                        .unwrap_or(false)
                }
                None => false,
            };
            return Ok((
                200,
                if is_admin {
                    health_json(shared)
                } else {
                    Json::obj(vec![
                        ("status", Json::str("ok")),
                        ("server", Json::str(crate::SERVER_NAME)),
                        ("version", Json::str(env!("CARGO_PKG_VERSION"))),
                    ])
                },
            ));
        }
        return Ok(match path {
            "/" => (
                200,
                Json::obj(vec![
                    ("server", Json::str(crate::SERVER_NAME)),
                    ("version", Json::str(env!("CARGO_PKG_VERSION"))),
                    ("api", Json::str("/v1")),
                    ("openapi", Json::str("/v1/openapi.yaml")),
                    ("websocket", Json::str("/v1/ws")),
                    ("portal", Json::str("/portal/")),
                    ("studio", Json::str("/studio/")),
                ]),
            ),
            _ => (200, Json::obj(vec![("__yaml", Json::str(OPENAPI_YAML))])),
        });
    }
    // Phase 11+12: embedded Developer Portal + Studio pages are public
    // (Studio's API calls still need an admin token). Unknown static
    // paths 404 here rather than falling into auth.
    if crate::static_files::is_static_path(path) {
        shared.rate_check(&format!("ip:{peer_ip}"))?;
        if method != "GET" {
            return Err(err(
                405,
                1001,
                format!("method {method} not allowed on {path}"),
            ));
        }
        return match crate::static_files::lookup(path) {
            Some(file) => Ok((
                200,
                Json::obj(vec![
                    ("__static", Json::str(file.body)),
                    ("__static_type", Json::str(file.content_type)),
                ]),
            )),
            None => Err(err(404, 1001, format!("no such page: {path}"))),
        };
    }
    // Throttle unauthenticated attempts by IP, then by identity.
    shared.rate_check(&format!("ip:{peer_ip}"))?;
    let identity = request.authenticate(shared, peer_ip)?;
    shared.rate_check(&identity.rate_key())?;

    let segments: Vec<&str> = path.trim_matches('/').split('/').collect();
    match (method, segments.as_slice()) {
        ("GET", ["v1", "metrics"]) => {
            require_admin(shared, &identity)?;
            Ok((200, metrics_json(shared)))
        }
        ("POST", ["v1", "query"]) => query_endpoint(shared, &identity, request),
        ("POST", ["v1", "transactions"]) => txn_begin(shared, &identity, request),
        ("GET", ["v1", "transactions", id]) => txn_status(shared, &identity, id),
        ("DELETE", ["v1", "transactions", id]) => txn_finish(shared, &identity, id, false),
        ("POST", ["v1", "transactions", id, "query"]) => txn_query(shared, &identity, id, request),
        ("POST", ["v1", "transactions", id, "commit"]) => txn_finish(shared, &identity, id, true),
        ("POST", ["v1", "transactions", id, "rollback"]) => {
            txn_finish(shared, &identity, id, false)
        }
        ("GET", ["v1", "databases"]) => Ok((200, databases_json(shared, &identity))),
        ("POST", ["v1", "databases"]) => database_create(shared, &identity, request),
        ("GET", ["v1", "databases", db]) => database_json(shared, &identity, db),
        ("DELETE", ["v1", "databases", db]) => database_drop(shared, &identity, db),
        ("GET", ["v1", "schemas"]) => Ok((200, schemas_json(shared))),
        ("GET", ["v1", "schemas", revision]) => schema_json(shared, revision),
        ("GET", ["v1", "migrations"]) => Ok((
            200,
            Json::obj(vec![(
                "migrations",
                Json::Array(
                    shared
                        .db()
                        .migrations()
                        .iter()
                        .map(migration_json)
                        .collect(),
                ),
            )]),
        )),
        ("POST", ["v1", "migrations"]) => migration_create(shared, &identity, request),
        ("GET", ["v1", "migrations", id]) => {
            let migration = shared.db().migration(id)?;
            Ok((
                200,
                Json::obj(vec![("migration", migration_json(&migration))]),
            ))
        }
        (
            "POST",
            ["v1", "migrations", action @ ("validate" | "plan" | "stage" | "activate" | "drain" | "retire" | "rollback")],
        ) => migration_action(shared, &identity, action, request),
        ("GET", ["v1", "evolution", "status"]) => evolution_status(shared, &identity),
        ("GET", ["v1", "evolution", "clients"]) => evolution_clients_list(shared, &identity),
        ("POST", ["v1", "evolution", "clients"]) => {
            evolution_client_register(shared, &identity, request)
        }
        ("DELETE", ["v1", "evolution", "clients", id]) => {
            evolution_client_delete(shared, &identity, id)
        }
        ("GET", ["v1", "evolution", "graph"]) => evolution_graph(shared, &identity),
        ("POST", ["v1", "evolution", "validate"]) => evolution_validate(shared, &identity, request),
        ("POST", ["v1", "evolution", "gate", "evaluate"]) => {
            evolution_gate_evaluate(shared, &identity, request)
        }
        ("POST", ["v1", "evolution", "gate", "approve"]) => {
            evolution_gate_approve(shared, &identity, request)
        }
        ("POST", ["v1", "evolution", "gate", "apply"]) => {
            evolution_gate_apply(shared, &identity, request)
        }
        ("POST", ["v1", "evolution", "twin"]) => evolution_twin(shared, &identity, request),
        ("GET", ["v1", "changes"]) => changes_endpoint(shared, &identity, request),
        ("POST", ["v1", "admin", "tokens"]) => token_create(shared, &identity, request),
        ("GET", ["v1", "admin", "tokens"]) => {
            require_admin(shared, &identity)?;
            Ok((
                200,
                Json::obj(vec![(
                    "tokens",
                    Json::Array(
                        shared
                            .tokens
                            .list()
                            .iter()
                            .map(|t| token_json(t, None))
                            .collect(),
                    ),
                )]),
            ))
        }
        ("DELETE", ["v1", "admin", "tokens", id]) => {
            require_admin(shared, &identity)?;
            let removed = shared.tokens.revoke(id)?;
            shared.audit(
                "admin",
                &identity.name,
                "token_revoke",
                "success",
                &format!("token_id={} name={}", removed.id, removed.name),
            );
            shared.broadcast("server", server_event_json("token_revoked", &removed.name));
            Ok((
                200,
                Json::obj(vec![
                    ("revoked", Json::Bool(true)),
                    ("token", token_json(&removed, None)),
                ]),
            ))
        }
        ("GET", ["v1", "admin", "users"]) => {
            require_admin(shared, &identity)?;
            Ok((
                200,
                Json::obj(vec![(
                    "users",
                    Json::Array(
                        shared
                            .auth
                            .list()
                            .into_iter()
                            .map(|(username, role)| {
                                Json::obj(vec![
                                    ("username", Json::str(username)),
                                    ("role", Json::str(role.as_str())),
                                ])
                            })
                            .collect(),
                    ),
                )]),
            ))
        }
        ("POST", ["v1", "admin", "users"]) => user_create(shared, &identity, request),
        ("DELETE", ["v1", "admin", "users", username]) => {
            require_admin(shared, &identity)?;
            if !shared.auth.delete_user(username)? {
                return Err(err(
                    404,
                    ErrorCode::RecordNotFound.as_u32(),
                    format!("no user {username:?}"),
                ));
            }
            shared.audit(
                "admin",
                &identity.name,
                "user_delete",
                "success",
                &format!("username={username}"),
            );
            shared.broadcast("server", server_event_json("user_deleted", username));
            Ok((200, Json::obj(vec![("deleted", Json::Bool(true))])))
        }
        ("GET", ["v1", "admin", "sessions"]) => {
            require_admin(shared, &identity)?;
            Ok((200, sessions_json(shared)))
        }
        ("GET", ["v1", "admin", "audit"]) => {
            require_admin(shared, &identity)?;
            audit_endpoint(shared, &identity, request)
        }
        ("POST", ["v1", "admin", "backup"]) => backup_endpoint(shared, &identity, request),
        ("GET", ["v1", "admin", "replication", "status"]) => {
            require_admin(shared, &identity)?;
            Ok((200, shared.replication.status_json(shared)))
        }
        ("GET", ["v1", "admin", "replication", "standbys"]) => {
            require_admin(shared, &identity)?;
            Ok((
                200,
                Json::obj(vec![(
                    "standbys",
                    Json::Array(
                        shared
                            .replication
                            .list_standbys()
                            .iter()
                            .map(standby_json)
                            .collect(),
                    ),
                )]),
            ))
        }
        ("POST", ["v1", "admin", "replication", "standbys"]) => {
            replication_register(shared, &identity, request)
        }
        ("DELETE", ["v1", "admin", "replication", "standbys", id]) => {
            require_admin(shared, &identity)?;
            let removed = shared.replication.unregister_standby(&identity.name, id)?;
            Ok((
                200,
                Json::obj(vec![
                    ("unregistered", Json::Bool(removed)),
                    ("id", Json::str(id.to_string())),
                ]),
            ))
        }
        ("POST", ["v1", "admin", "replication", "promote"]) => {
            require_admin(shared, &identity)?;
            let body = request.json_body()?;
            let port = body.get("port").and_then(|v| v.as_u64()).map(|v| v as u16);
            // `force: true` is the explicit disaster-recovery
            // override of the lag/paused promotion refusal
            // (divergence is still refused). Admin-only route;
            // the promotion audit record carries forced=true.
            let force = body.get("force").and_then(|v| v.as_bool()).unwrap_or(false);
            Ok((
                200,
                shared
                    .replication
                    .clone()
                    .promote_with_force(&identity.name, port, force)?,
            ))
        }
        ("POST", ["v1", "admin", "replication", "rejoin"]) => {
            require_admin(shared, &identity)?;
            let body = request.json_body()?;
            let primary = body
                .get("primary")
                .and_then(|v| v.as_str())
                .ok_or_else(|| VaziError::invalid("body.primary (host:port) is required"))?;
            let databases = body
                .get("databases")
                .and_then(|v| v.as_array())
                .map(|items| {
                    items
                        .iter()
                        .filter_map(|item| item.as_str().map(|text| text.to_string()))
                        .collect::<Vec<String>>()
                });
            let resync = body
                .get("resync")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            Ok((
                200,
                shared
                    .replication
                    .clone()
                    .rejoin(&identity.name, primary, databases, resync)?,
            ))
        }
        ("POST", ["v1", "admin", "replication", "pause"]) => {
            require_admin(shared, &identity)?;
            shared.replication.set_paused(&identity.name, true)?;
            Ok((200, shared.replication.status_json(shared)))
        }
        ("POST", ["v1", "admin", "replication", "resume"]) => {
            require_admin(shared, &identity)?;
            shared.replication.set_paused(&identity.name, false)?;
            Ok((200, shared.replication.status_json(shared)))
        }
        ("GET", ["v1", "ws"]) => Err(err(
            400,
            1012,
            "WebSocket endpoint: connect with Upgrade: websocket (see docs/HTTP_API.md)",
        )),
        _ => {
            // Known path with wrong method -> 405, else 404.
            let known = ROUTES.iter().any(|(_, template)| {
                let t: Vec<&str> = template.trim_matches('/').split('/').collect();
                t.len() == segments.len()
                    && t.iter()
                        .zip(&segments)
                        .all(|(a, b)| a.starts_with('{') || a == b)
            });
            if known {
                Err(err(
                    405,
                    1001,
                    format!("method {method} not allowed on {path}"),
                ))
            } else {
                Err(err(404, 1001, format!("no such route: {method} {path}")))
            }
        }
    }
}

/// Phase B hot backup: consistent snapshot while the server runs.
fn backup_endpoint(shared: &Shared, identity: &Identity, request: &Request) -> HttpResult {
    require_admin(shared, identity)?;
    let body = request.json_body()?;
    let dest = body
        .get("dest")
        .and_then(|v| v.as_str())
        .ok_or_else(|| VaziError::invalid("body.dest (backup directory) is required"))?;
    let encrypt = matches!(body.get("encrypt"), Some(Json::Bool(true)));
    let info = crate::backup::create_hot_backup(shared, std::path::Path::new(dest), encrypt)?;
    shared.audit(
        "backup",
        &identity.name,
        "hot_backup",
        "success",
        &format!(
            "dest={} base_lsn={} encrypted={}",
            info.dest.display(),
            info.base_lsn,
            info.encrypted
        ),
    );
    shared.broadcast("server", server_event_json("hot_backup", dest));
    Ok((
        201,
        Json::obj(vec![
            ("dest", Json::str(info.dest.display().to_string())),
            ("base_lsn", Json::u64(info.base_lsn)),
            ("encrypted", Json::Bool(info.encrypted)),
            (
                "files",
                Json::Array(info.files.iter().map(|f| Json::str(f.clone())).collect()),
            ),
        ]),
    ))
}

fn standby_json(record: &crate::replication::StandbyRecord) -> Json {
    Json::obj(vec![
        ("id", Json::str(record.id.clone())),
        ("mode", Json::str(record.mode.as_str())),
        (
            "databases",
            Json::Array(
                record
                    .databases
                    .iter()
                    .map(|db| Json::str(db.clone()))
                    .collect(),
            ),
        ),
        ("cert_pinned", Json::Bool(record.cert_fingerprint.is_some())),
        (
            "cert_fingerprint",
            record
                .cert_fingerprint
                .clone()
                .map(Json::str)
                .unwrap_or(Json::Null),
        ),
    ])
}

/// POST /v1/admin/replication/standbys — register a standby
/// identity (admin only). Body: {id, databases:[..], mode:
/// "sync"|"async", secret?, cert_fingerprint?}. A generated
/// secret is returned exactly once; only its hash is stored.
fn replication_register(shared: &Shared, identity: &Identity, request: &Request) -> HttpResult {
    require_admin(shared, identity)?;
    let body = request.json_body()?;
    let id = body
        .get("id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| VaziError::invalid("body.id (standby id) is required"))?;
    let databases: Vec<String> = body
        .get("databases")
        .and_then(|v| v.as_array())
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.as_str().map(|text| text.to_string()))
                .collect()
        })
        .unwrap_or_default();
    let mode_text = body.get("mode").and_then(|v| v.as_str()).unwrap_or("async");
    let mode = crate::replication::StandbyMode::parse(mode_text).ok_or_else(|| {
        VaziError::invalid(format!("body.mode {mode_text:?} is invalid (sync|async)"))
    })?;
    let secret = body.get("secret").and_then(|v| v.as_str());
    let fingerprint = body.get("cert_fingerprint").and_then(|v| v.as_str());
    let (record, generated) = shared.replication.register_standby(
        &identity.name,
        id,
        databases,
        mode,
        secret,
        fingerprint,
    )?;
    let mut fields = vec![
        ("standby", standby_json(&record)),
        ("registered", Json::Bool(true)),
    ];
    if let Some(generated) = generated {
        fields.push(("secret", Json::str(generated)));
        fields.push((
            "secret_note",
            Json::str("generated secret shown once; configure it on the standby via VAZI_REPLICATION_SECRET or replication_secret_file"),
        ));
    }
    Ok((201, Json::obj(fields)))
}

fn audit_endpoint(shared: &Shared, identity: &Identity, request: &Request) -> HttpResult {
    let limit: usize = request
        .query_param("limit")
        .and_then(|v| v.parse().ok())
        .unwrap_or(100)
        .min(1000);
    let category = request.query_param("category");
    if let Some(cat) = category {
        if !matches!(
            cat,
            "auth"
                | "permission"
                | "schema"
                | "migration"
                | "backup"
                | "restore"
                | "admin"
                | "replication"
        ) {
            return Err(vazi_core::audit::invalid_category(cat).into());
        }
    }
    let events = vazi_core::audit::read(&shared.config.data_dir, category, limit)?;
    shared.audit(
        "admin",
        &identity.name,
        "audit_read",
        "success",
        &format!("returned={}", events.len()),
    );
    Ok((
        200,
        Json::obj(vec![(
            "events",
            Json::Array(
                events
                    .iter()
                    .map(|e| {
                        Json::obj(vec![
                            ("ts_micros", Json::i64(e.ts_micros)),
                            ("category", Json::str(e.category.clone())),
                            ("actor", Json::str(e.actor.clone())),
                            ("action", Json::str(e.action.clone())),
                            ("outcome", Json::str(e.outcome.clone())),
                            ("detail", Json::str(e.detail.clone())),
                        ])
                    })
                    .collect(),
            ),
        )]),
    ))
}

fn require_admin(shared: &Shared, identity: &Identity) -> std::result::Result<(), HttpError> {
    if identity.role != Role::Admin {
        shared.audit(
            "permission",
            &identity.name,
            "admin_api_denied",
            "failure",
            &format!("role={}", identity.role.as_str()),
        );
        return Err(VaziError::new(
            ErrorCode::PermissionDenied,
            format!(
                "admin role required (identity {} has role {})",
                identity.name,
                identity.role.as_str()
            ),
        )
        .into());
    }
    Ok(())
}

pub(crate) fn server_event_json(event: &str, detail: &str) -> String {
    Json::obj(vec![
        ("type", Json::str("server")),
        ("event", Json::str(event)),
        ("detail", Json::str(detail)),
        ("at_micros", Json::i64(crate::tokens::now_micros())),
    ])
    .to_string_compact()
}

fn consensus_json(shared: &Shared) -> Json {
    match &shared.consensus {
        None => Json::obj(vec![("enabled", Json::Bool(false))]),
        Some(runtime) => {
            let status = runtime.status();
            Json::obj(vec![
                ("enabled", Json::Bool(true)),
                ("node_id", Json::u64(status.id)),
                ("role", Json::str(status.role.as_str())),
                ("term", Json::u64(status.term)),
                (
                    "leader_id",
                    status.leader_id.map(Json::u64).unwrap_or(Json::Null),
                ),
                ("commit_index", Json::u64(status.commit_index)),
                ("last_applied", Json::u64(status.last_applied)),
                ("snapshot_index", Json::u64(status.snapshot_index)),
                (
                    "peers",
                    Json::Array(status.peers.iter().map(|id| Json::u64(*id)).collect()),
                ),
                ("listen", Json::str(runtime.listen_addr.to_string())),
            ])
        }
    }
}

fn health_json(shared: &Shared) -> Json {
    Json::obj(vec![
        ("consensus", consensus_json(shared)),
        ("status", Json::str("ok")),
        ("server", Json::str(crate::SERVER_NAME)),
        ("version", Json::str(env!("CARGO_PKG_VERSION"))),
        ("database", Json::str(shared.db().database_name())),
        (
            "active_revision",
            shared
                .db()
                .active_schema_revision()
                .map(|r| Json::u64(r.id.0))
                .unwrap_or(Json::Null),
        ),
        (
            "uptime_secs",
            Json::u64(shared.started_at.elapsed().as_secs()),
        ),
        ("change_seq", Json::u64(shared.db().latest_change_seq())),
        ("tls", Json::Bool(shared.tls.is_some())),
        (
            "encrypted_at_rest",
            Json::Bool(shared.db().engine().is_encrypted()),
        ),
        (
            "disk_available_bytes",
            vazi_core::disk::disk_space(shared.db().dir())
                .map(|d| Json::u64(d.available_bytes))
                .unwrap_or(Json::Null),
        ),
        ("wal_bytes", Json::u64(shared.db().engine().wal_bytes())),
        ("wal_health", Json::str(wal_health(shared))),
        ("mtls", Json::str(mtls_mode(shared))),
        (
            "wal_archiving",
            Json::Bool(shared.config.wal_archive_dir.is_some()),
        ),
        ("wal_archive_health", Json::str(wal_archive_health(shared))),
        (
            "wal_archive_last_lsn",
            Json::u64(
                shared
                    .metrics
                    .wal_archive_last_lsn
                    .load(std::sync::atomic::Ordering::Relaxed),
            ),
        ),
    ])
}

/// mTLS mode: "required" | "optional" | "off".
fn mtls_mode(shared: &Shared) -> &'static str {
    if shared.config.tls_require_client_cert {
        "required"
    } else if shared.config.tls_client_ca.is_some() {
        "optional"
    } else {
        "off"
    }
}

/// Continuous WAL archiving health: "disabled", "ok", or "error"
/// (most recent archive attempt failed; see metrics for detail).
fn wal_archive_health(shared: &Shared) -> &'static str {
    if shared.config.wal_archive_dir.is_none() {
        return "disabled";
    }
    if shared.wal_archive_last_error.lock().unwrap().is_some() {
        "error"
    } else {
        "ok"
    }
}

/// WAL health: "ok", or "warn" past the configured size threshold
/// (VAZI_WAL_WARN_BYTES, default 64 MiB — checkpoint overdue).
fn wal_health(shared: &Shared) -> &'static str {
    let warn = std::env::var("VAZI_WAL_WARN_BYTES")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(64 * 1024 * 1024);
    if shared.db().engine().wal_bytes() > warn {
        "warn"
    } else {
        "ok"
    }
}

fn metrics_json(shared: &Shared) -> Json {
    use std::sync::atomic::Ordering::Relaxed;
    let m = &shared.metrics;
    Json::obj(vec![
        ("consensus", consensus_json(shared)),
        ("queries_total", Json::u64(m.queries_total.load(Relaxed))),
        ("errors_total", Json::u64(m.errors_total.load(Relaxed))),
        (
            "connections_total",
            Json::u64(m.connections_total.load(Relaxed)),
        ),
        (
            "active_connections",
            Json::u64(
                shared
                    .active_connections
                    .load(std::sync::atomic::Ordering::SeqCst) as u64,
            ),
        ),
        (
            "http_requests_total",
            Json::u64(m.http_requests_total.load(Relaxed)),
        ),
        (
            "websocket_connections_total",
            Json::u64(m.websocket_connections_total.load(Relaxed)),
        ),
        (
            "pg_connections_total",
            Json::u64(m.pg_connections_total.load(Relaxed)),
        ),
        (
            "rate_limited_total",
            Json::u64(m.rate_limited_total.load(Relaxed)),
        ),
        ("wal_bytes", Json::u64(shared.db().engine().wal_bytes())),
        ("wal_lsn", Json::u64(shared.db().engine().current_lsn())),
        ("commit_seq", Json::u64(shared.db().engine().commit_seq())),
        ("change_seq", Json::u64(shared.db().latest_change_seq())),
        (
            "active_sessions",
            Json::u64(shared.db().list_sessions().len() as u64),
        ),
        (
            "active_transactions",
            Json::u64(shared.db().engine().active_txns() as u64),
        ),
        (
            "rest_transactions",
            Json::u64(shared.rest_txns.lock().unwrap().len() as u64),
        ),
        (
            "uptime_secs",
            Json::u64(shared.started_at.elapsed().as_secs()),
        ),
        ("database", Json::str(shared.db().database_name())),
        // Phase B operations monitoring.
        ("tls", Json::Bool(shared.tls.is_some())),
        (
            "tls_cert",
            shared
                .tls_cert_path
                .as_ref()
                .map(|p| Json::str(p.display().to_string()))
                .unwrap_or(Json::Null),
        ),
        (
            "encrypted_at_rest",
            Json::Bool(shared.db().engine().is_encrypted()),
        ),
        ("mtls", Json::str(mtls_mode(shared))),
        (
            "mtls_connections_total",
            Json::u64(m.mtls_connections_total.load(Relaxed)),
        ),
        (
            "wal_archiving",
            Json::Bool(shared.config.wal_archive_dir.is_some()),
        ),
        ("wal_archive_health", Json::str(wal_archive_health(shared))),
        (
            "wal_archive_dir",
            shared
                .config
                .wal_archive_dir
                .as_ref()
                .map(|d| Json::str(d.display().to_string()))
                .unwrap_or(Json::Null),
        ),
        (
            "wal_archive_interval_secs",
            Json::u64(shared.config.wal_archive_interval_secs),
        ),
        (
            "wal_archive_total",
            Json::u64(m.wal_archive_total.load(Relaxed)),
        ),
        (
            "wal_archive_errors_total",
            Json::u64(m.wal_archive_errors_total.load(Relaxed)),
        ),
        (
            "wal_archive_last_lsn",
            Json::u64(m.wal_archive_last_lsn.load(Relaxed)),
        ),
        (
            "wal_archive_last_success_micros",
            Json::u64(m.wal_archive_last_success_micros.load(Relaxed)),
        ),
        (
            "wal_archive_last_error",
            shared
                .wal_archive_last_error
                .lock()
                .unwrap()
                .clone()
                .map(Json::str)
                .unwrap_or(Json::Null),
        ),
        ("wal_health", Json::str(wal_health(shared))),
        (
            "data_dir_bytes",
            Json::u64(vazi_core::disk::dir_bytes(shared.db().dir())),
        ),
        (
            "audit_log_bytes",
            Json::u64(vazi_core::audit::audit_bytes(shared.db().dir())),
        ),
        (
            "disk_total_bytes",
            vazi_core::disk::disk_space(shared.db().dir())
                .map(|d| Json::u64(d.total_bytes))
                .unwrap_or(Json::Null),
        ),
        (
            "disk_free_bytes",
            vazi_core::disk::disk_space(shared.db().dir())
                .map(|d| Json::u64(d.free_bytes))
                .unwrap_or(Json::Null),
        ),
        (
            "disk_available_bytes",
            vazi_core::disk::disk_space(shared.db().dir())
                .map(|d| Json::u64(d.available_bytes))
                .unwrap_or(Json::Null),
        ),
        (
            "disk_used_percent",
            vazi_core::disk::disk_space(shared.db().dir())
                .map(|d| Json::u64(d.used_percent()))
                .unwrap_or(Json::Null),
        ),
    ])
}

// ---------------------------------------------------------------------------
// Query + transactions
// ---------------------------------------------------------------------------

type QueryBody = (String, Vec<Value>, Option<u64>, bool, Option<String>);

fn parse_query_body(request: &Request) -> Result<QueryBody> {
    let body = request.json_body()?;
    let sql = body
        .get("sql")
        .and_then(|v| v.as_str())
        .ok_or_else(|| VaziError::invalid("body.sql (string) is required"))?
        .to_string();
    let params = match body.get("params") {
        Some(Json::Array(items)) => items
            .iter()
            .map(json_to_value)
            .collect::<Result<Vec<_>>>()?,
        Some(_) => return Err(VaziError::invalid("body.params must be an array")),
        None => Vec::new(),
    };
    let revision = match body.get("revision") {
        Some(Json::Null) | None => None,
        Some(v) => Some(
            v.as_u64()
                .ok_or_else(|| VaziError::invalid("body.revision must be a positive integer"))?,
        ),
    };
    let allow_retired = body
        .get("allow_retired")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let database = match body.get("database") {
        Some(Json::Null) | None => None,
        Some(v) => Some(
            v.as_str()
                .ok_or_else(|| VaziError::invalid("body.database must be a string"))?
                .to_string(),
        ),
    };
    Ok((sql, params, revision, allow_retired, database))
}

pub(crate) fn result_json(result: &QueryResult, revision: Option<u64>) -> Json {
    Json::obj(vec![
        (
            "columns",
            Json::Array(
                result
                    .columns
                    .iter()
                    .map(|c| Json::str(c.clone()))
                    .collect(),
            ),
        ),
        (
            "rows",
            Json::Array(
                result
                    .rows
                    .iter()
                    .map(|row| Json::Array(row.iter().map(value_to_json).collect()))
                    .collect(),
            ),
        ),
        ("rows_affected", Json::u64(result.rows_affected)),
        ("message", Json::str(result.message.clone())),
        ("revision", revision.map(Json::u64).unwrap_or(Json::Null)),
    ])
}

fn query_endpoint(shared: &Shared, identity: &Identity, request: &Request) -> HttpResult {
    let (sql, params, revision, allow_retired, database) = parse_query_body(request)?;
    // Database DDL (CREATE/DROP DATABASE, GRANT ACCESS ...) is
    // handled by the server layer, admin only (see `multidb`).
    if let Some(result) = shared.execute_database_ddl(identity, &sql) {
        let result = result?;
        shared.metrics.query();
        return Ok((200, result_json(&result, None)));
    }
    if let Err(e) = check_role(identity.role, &sql) {
        if e.code == ErrorCode::PermissionDenied {
            shared.audit(
                "permission",
                &identity.name,
                "statement_denied",
                "failure",
                &format!("role={}", identity.role.as_str()),
            );
        }
        return Err(e.into());
    }
    let mut session = shared.open_session_as_on(
        database.as_deref(),
        "vazi-http",
        revision,
        allow_retired,
        Some(identity),
    )?;
    let mut router = RouterState::new(
        "vazi-http",
        Some(identity.clone()),
        revision,
        allow_retired,
        shared
            .db_generation
            .load(std::sync::atomic::Ordering::SeqCst),
    )
    .with_database(database.clone());
    shared.metrics.query();
    let result = shared.execute_routed(&mut session, &mut router, &sql, &params);
    let pinned = session.schema_revision().map(|r| r.0);
    session.disconnect();
    let result = result?;
    Ok((200, result_json(&result, pinned)))
}

fn sweep_rest_txns(shared: &Shared) {
    let now = Instant::now();
    // Collect expired entries under the registry lock, disconnect
    // after releasing it. An entry whose SQL is in flight
    // (per-txn lock held) is skipped this round, never yanked
    // mid-execution.
    let expired: Vec<(String, Arc<RestTxnEntry>)> = {
        let mut txns = shared.rest_txns.lock().unwrap();
        let ids: Vec<String> = txns
            .iter()
            .filter(|(_, t)| *t.expires_at.lock().unwrap() <= now)
            .map(|(id, _)| id.clone())
            .collect();
        ids.into_iter()
            .filter_map(|id| txns.remove(&id).map(|entry| (id, entry)))
            .collect()
    };
    for (id, entry) in expired {
        let busy = match entry.txn.try_lock() {
            Ok(mut txn) => {
                entry
                    .closed
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                txn.session.disconnect();
                log("info", "rest_txn_expired", &format!("id={id}"));
                false
            }
            Err(std::sync::TryLockError::WouldBlock) => true,
            Err(std::sync::TryLockError::Poisoned(poisoned)) => {
                entry
                    .closed
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                poisoned.into_inner().session.disconnect();
                log("info", "rest_txn_expired", &format!("id={id}"));
                false
            }
        };
        if busy {
            // Busy executing: put it back with a short grace
            // expiry; the next sweep retries.
            *entry.expires_at.lock().unwrap() = now + Duration::from_secs(5);
            shared.rest_txns.lock().unwrap().insert(id, entry);
        }
    }
}

fn rest_txn_limit_error() -> HttpError {
    HttpError::from(VaziError::new(
        ErrorCode::RateLimited,
        format!(
            "too many open REST transactions (limit {MAX_REST_TXNS} total, {MAX_REST_TXNS_PER_OWNER} per identity); commit or roll back some first"
        ),
    ))
}

/// REST transaction owner key: kind + name + role, so two
/// identities that share a name but not a role (possible in a
/// legacy tokens file with duplicate names) never share
/// transaction ownership.
fn rest_txn_owner(identity: &Identity) -> String {
    format!("{}:{}", identity.rate_key(), identity.role.as_str())
}

fn check_rest_txn_capacity(shared: &Shared, owner: &str) -> std::result::Result<(), HttpError> {
    let txns = shared.rest_txns.lock().unwrap();
    if txns.len() >= MAX_REST_TXNS
        || txns.values().filter(|t| t.owner == owner).count() >= MAX_REST_TXNS_PER_OWNER
    {
        return Err(rest_txn_limit_error());
    }
    Ok(())
}

fn txn_begin(shared: &Shared, identity: &Identity, request: &Request) -> HttpResult {
    let body = request.json_body()?;
    let revision = match body.get("revision") {
        Some(Json::Null) | None => None,
        Some(v) => Some(
            v.as_u64()
                .ok_or_else(|| VaziError::invalid("body.revision must be a positive integer"))?,
        ),
    };
    let allow_retired = body
        .get("allow_retired")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let isolation = body
        .get("isolation")
        .and_then(|v| v.as_str())
        .unwrap_or("default");
    let begin_sql = match isolation {
        "default" => "BEGIN",
        "read_committed" => "BEGIN ISOLATION LEVEL READ COMMITTED",
        "repeatable_read" => "BEGIN ISOLATION LEVEL REPEATABLE READ",
        "serializable" => "BEGIN ISOLATION LEVEL SERIALIZABLE",
        other => {
            return Err(VaziError::invalid(format!(
                "unknown isolation {other:?} (default|read_committed|repeatable_read|serializable)"
            ))
            .into())
        }
    };
    let database = match body.get("database") {
        Some(Json::Null) | None => None,
        Some(v) => Some(
            v.as_str()
                .ok_or_else(|| VaziError::invalid("body.database must be a string"))?
                .to_string(),
        ),
    };
    sweep_rest_txns(shared);
    check_rest_txn_capacity(shared, &rest_txn_owner(identity))?;
    let mut session = shared.open_session_as_on(
        database.as_deref(),
        "vazi-http-txn",
        revision,
        allow_retired,
        Some(identity),
    )?;
    let mut router = RouterState::new(
        "vazi-http-txn",
        Some(identity.clone()),
        revision,
        allow_retired,
        shared
            .db_generation
            .load(std::sync::atomic::Ordering::SeqCst),
    )
    .with_database(database.clone());
    shared.execute_routed(&mut session, &mut router, begin_sql, &[])?;
    let pinned = session.schema_revision().map(|r| r.0);
    // Unguessable id: OS RNG only, fail closed (never the weak
    // xorshift fallback).
    let random = crypto::try_random_bytes(16).ok_or_else(|| {
        VaziError::internal("OS RNG unavailable; refusing to mint a transaction id")
    })?;
    let id = format!("txn_{}", crypto::hex(&random));
    {
        // Re-check under the registry lock (concurrent begins).
        let mut txns = shared.rest_txns.lock().unwrap();
        let owner = rest_txn_owner(identity);
        if txns.len() >= MAX_REST_TXNS
            || txns.values().filter(|t| t.owner == owner).count() >= MAX_REST_TXNS_PER_OWNER
        {
            drop(txns);
            session.disconnect();
            return Err(rest_txn_limit_error());
        }
        txns.insert(
            id.clone(),
            Arc::new(RestTxnEntry {
                owner,
                expires_at: Mutex::new(
                    Instant::now() + Duration::from_secs(shared.config.rest_txn_ttl_secs),
                ),
                closed: AtomicBool::new(false),
                txn: Mutex::new(RestTxn {
                    database,
                    session,
                    router,
                }),
            }),
        );
    }
    Ok((
        201,
        Json::obj(vec![
            ("id", Json::str(id)),
            ("state", Json::str("open")),
            ("revision", pinned.map(Json::u64).unwrap_or(Json::Null)),
            ("isolation", Json::str(isolation)),
            (
                "expires_in_secs",
                Json::u64(shared.config.rest_txn_ttl_secs),
            ),
        ]),
    ))
}

fn with_rest_txn<T>(
    shared: &Shared,
    identity: &Identity,
    id: &str,
    f: impl FnOnce(&mut RestTxn) -> Result<T>,
) -> std::result::Result<T, HttpError> {
    sweep_rest_txns(shared);
    // Clone the entry and release the registry lock before running
    // SQL: execution serializes on the per-transaction mutex only.
    let entry = {
        let txns = shared.rest_txns.lock().unwrap();
        txns.get(id).cloned().ok_or_else(|| {
            HttpError::from(VaziError::new(
                ErrorCode::TransactionNotFound,
                format!("transaction {id} not found (unknown, finished, or expired)"),
            ))
        })?
    };
    if entry.owner != rest_txn_owner(identity) {
        return Err(VaziError::new(
            ErrorCode::PermissionDenied,
            "transaction belongs to a different identity",
        )
        .into());
    }
    let mut txn = entry.txn.lock().unwrap();
    if entry.closed.load(std::sync::atomic::Ordering::SeqCst) {
        return Err(HttpError::from(VaziError::new(
            ErrorCode::TransactionNotFound,
            format!("transaction {id} not found (unknown, finished, or expired)"),
        )));
    }
    *entry.expires_at.lock().unwrap() =
        Instant::now() + Duration::from_secs(shared.config.rest_txn_ttl_secs);
    Ok(f(&mut txn)?)
}

fn txn_status(shared: &Shared, identity: &Identity, id: &str) -> HttpResult {
    let (revision, in_txn, database) = with_rest_txn(shared, identity, id, |txn| {
        Ok((
            txn.session.schema_revision().map(|r| r.0),
            txn.session.in_transaction() || txn.router.in_buffered_txn(),
            txn.database.clone(),
        ))
    })?;
    Ok((
        200,
        Json::obj(vec![
            ("id", Json::str(id)),
            ("state", Json::str(if in_txn { "open" } else { "idle" })),
            ("revision", revision.map(Json::u64).unwrap_or(Json::Null)),
            (
                "database",
                database
                    .map(Json::str)
                    .unwrap_or_else(|| Json::str(shared.databases.primary_name())),
            ),
        ]),
    ))
}

fn txn_query(shared: &Shared, identity: &Identity, id: &str, request: &Request) -> HttpResult {
    let (sql, params, revision, _, _) = parse_query_body(request)?;
    if revision.is_some() {
        return Err(VaziError::invalid(
            "revision is pinned at transaction begin; do not send it per query",
        )
        .into());
    }
    if let Err(e) = check_role(identity.role, &sql) {
        if e.code == ErrorCode::PermissionDenied {
            shared.audit(
                "permission",
                &identity.name,
                "statement_denied",
                "failure",
                &format!("role={}", identity.role.as_str()),
            );
        }
        return Err(e.into());
    }
    if crate::multidb::parse_database_ddl(&sql).is_some() {
        return Err(VaziError::invalid(
            "database DDL cannot run inside a transaction; use POST /v1/query",
        )
        .into());
    }
    shared.metrics.query();
    let (result, pinned) = with_rest_txn(shared, identity, id, |txn| {
        let RestTxn {
            session, router, ..
        } = txn;
        let result = shared.execute_routed(session, router, &sql, &params)?;
        Ok((result, session.schema_revision().map(|r| r.0)))
    })?;
    Ok((200, result_json(&result, pinned)))
}

fn txn_finish(shared: &Shared, identity: &Identity, id: &str, commit: bool) -> HttpResult {
    sweep_rest_txns(shared);
    let entry = {
        let mut txns = shared.rest_txns.lock().unwrap();
        match txns.get(id) {
            Some(t) if t.owner != rest_txn_owner(identity) => {
                return Err(VaziError::new(
                    ErrorCode::PermissionDenied,
                    "transaction belongs to a different identity",
                )
                .into())
            }
            Some(_) => txns.remove(id).unwrap(),
            None => {
                return Err(VaziError::new(
                    ErrorCode::TransactionNotFound,
                    format!("transaction {id} not found (unknown, finished, or expired)"),
                )
                .into())
            }
        }
    };
    // Mark closed before waiting for any in-flight query on this
    // transaction, so a queued query cannot run after the finish.
    entry
        .closed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let mut txn = entry.txn.lock().unwrap();
    let RestTxn {
        session, router, ..
    } = &mut *txn;
    let result = shared.execute_routed(
        session,
        router,
        if commit { "COMMIT" } else { "ROLLBACK" },
        &[],
    );
    session.disconnect();
    let result = result?;
    Ok((
        200,
        Json::obj(vec![
            ("id", Json::str(id)),
            (
                "state",
                Json::str(if result.message == "ROLLBACK" {
                    "rolled_back"
                } else {
                    "committed"
                }),
            ),
            ("message", Json::str(result.message)),
        ]),
    ))
}

// ---------------------------------------------------------------------------
// Databases / schemas / migrations / changes / admin
// ---------------------------------------------------------------------------

fn database_summary_json(shared: &Shared, db: &std::sync::Arc<vazi_sql::VaziDb>) -> Json {
    let catalog = db.catalog_snapshot();
    Json::obj(vec![
        ("name", Json::str(db.database_name())),
        (
            "primary",
            Json::Bool(db.database_name() == shared.databases.primary_name()),
        ),
        (
            "active_revision",
            db.active_schema_revision()
                .map(|r| Json::u64(r.id.0))
                .unwrap_or(Json::Null),
        ),
        (
            "canonical_revision",
            db.canonical_revision()
                .map(|r| Json::u64(r.0))
                .unwrap_or(Json::Null),
        ),
        (
            "tables",
            Json::Array(
                catalog
                    .tables
                    .iter()
                    .map(|t| Json::str(t.name.clone()))
                    .collect(),
            ),
        ),
        ("change_seq", Json::u64(db.latest_change_seq())),
        (
            "grants",
            Json::Array(
                shared
                    .databases
                    .grants(db.database_name())
                    .into_iter()
                    .map(Json::str)
                    .collect(),
            ),
        ),
    ])
}

fn databases_json(shared: &Shared, identity: &Identity) -> Json {
    // Only databases this identity may access (admin: all). Table
    // lists / change seqs of other tenants' databases are not
    // disclosed to non-admin identities.
    let mut summaries = Vec::new();
    let primary = shared.db();
    if shared
        .databases
        .can_access(primary.database_name(), &identity.name, identity.role)
    {
        summaries.push(database_summary_json(shared, &primary));
    }
    for name in shared.databases.list() {
        if !shared
            .databases
            .can_access(&name, &identity.name, identity.role)
        {
            continue;
        }
        if let Some(db) = shared.databases.get(&name) {
            summaries.push(database_summary_json(shared, &db));
        }
    }
    Json::obj(vec![("databases", Json::Array(summaries))])
}

/// POST /v1/databases {name} — admin only (see `multidb`).
fn database_create(shared: &Shared, identity: &Identity, request: &Request) -> HttpResult {
    require_admin(shared, identity)?;
    let body = request.json_body()?;
    let name = body
        .get("name")
        .and_then(|v| v.as_str())
        .ok_or_else(|| VaziError::invalid("body.name (string) is required"))?;
    let db = shared.databases.create(name)?;
    shared.audit("admin", &identity.name, "database_create", "success", name);
    Ok((201, database_summary_json(shared, &db)))
}

/// DELETE /v1/databases/{db} — admin only; primary cannot be dropped.
fn database_drop(shared: &Shared, identity: &Identity, name: &str) -> HttpResult {
    require_admin(shared, identity)?;
    shared.databases.drop_database(name)?;
    shared.audit("admin", &identity.name, "database_drop", "success", name);
    Ok((
        200,
        Json::obj(vec![
            ("dropped", Json::Bool(true)),
            ("name", Json::str(name)),
        ]),
    ))
}

fn database_json(shared: &Shared, identity: &Identity, name: &str) -> HttpResult {
    let db = match shared.db_named(Some(name)) {
        Ok(db) => db,
        Err(_) => {
            return Err(err(
                404,
                ErrorCode::UndefinedTable.as_u32(),
                format!("database {name:?} does not exist on this server"),
            ))
        }
    };
    shared.check_database_access(identity, name)?;
    let catalog = db.catalog_snapshot();
    let tables: Vec<Json> = catalog
        .tables
        .iter()
        .map(|table| {
            Json::obj(vec![
                ("name", Json::str(table.name.clone())),
                ("table_id", Json::u64(table.id)),
                (
                    "columns",
                    Json::Array(
                        table
                            .active_columns()
                            .iter()
                            .map(|c| {
                                Json::obj(vec![
                                    ("name", Json::str(c.name.clone())),
                                    ("type", Json::str(c.ty.display())),
                                    ("nullable", Json::Bool(c.nullable)),
                                    ("primary_key", Json::Bool(c.primary_key)),
                                    ("unique", Json::Bool(c.unique)),
                                    ("field_id", Json::u64(c.field_id.0)),
                                    ("canonical_id", Json::u64(c.canonical_id.0)),
                                    (
                                        "default",
                                        c.default.as_ref().map(value_to_json).unwrap_or(Json::Null),
                                    ),
                                ])
                            })
                            .collect(),
                    ),
                ),
                (
                    "indexes",
                    Json::Array(
                        catalog
                            .indexes_for_table(table.id)
                            .iter()
                            .map(|i| {
                                Json::obj(vec![
                                    ("name", Json::str(i.name.clone())),
                                    ("unique", Json::Bool(i.unique)),
                                    ("field_id", Json::u64(i.field_id.0)),
                                    (
                                        "field_ids",
                                        Json::Array(
                                            i.field_ids.iter().map(|f| Json::u64(f.0)).collect(),
                                        ),
                                    ),
                                ])
                            })
                            .collect(),
                    ),
                ),
            ])
        })
        .collect();
    Ok((
        200,
        Json::obj(vec![
            ("name", Json::str(db.database_name())),
            (
                "active_revision",
                db.active_schema_revision()
                    .map(|r| Json::u64(r.id.0))
                    .unwrap_or(Json::Null),
            ),
            ("tables", Json::Array(tables)),
        ]),
    ))
}

fn revision_summary_json(rev: &vazi_sql::schema::SchemaRevision) -> Json {
    Json::obj(vec![
        ("revision", Json::u64(rev.id.0)),
        (
            "parent",
            rev.parent.map(|p| Json::u64(p.0)).unwrap_or(Json::Null),
        ),
        (
            "branch",
            rev.branch.clone().map(Json::str).unwrap_or(Json::Null),
        ),
        ("status", Json::str(rev.status.as_str())),
        ("created_at_micros", Json::i64(rev.created_at_micros)),
        ("message", Json::str(rev.message.clone())),
        ("fingerprint", Json::str(rev.fingerprint_hex())),
        (
            "tables",
            Json::Array(
                rev.tables
                    .iter()
                    .filter(|t| !t.retired)
                    .map(|t| Json::str(t.name.clone()))
                    .collect(),
            ),
        ),
    ])
}

fn schemas_json(shared: &Shared) -> Json {
    Json::obj(vec![
        (
            "active_revision",
            shared
                .db()
                .active_schema_revision()
                .map(|r| Json::u64(r.id.0))
                .unwrap_or(Json::Null),
        ),
        (
            "revisions",
            Json::Array(
                shared
                    .db()
                    .schema_revisions()
                    .iter()
                    .map(revision_summary_json)
                    .collect(),
            ),
        ),
        (
            "branches",
            Json::Array(
                shared
                    .db()
                    .schema_branches()
                    .into_iter()
                    .map(|(name, head)| {
                        Json::obj(vec![
                            ("name", Json::str(name)),
                            ("head_revision", Json::u64(head.0)),
                        ])
                    })
                    .collect(),
            ),
        ),
    ])
}

fn schema_json(shared: &Shared, revision: &str) -> HttpResult {
    let id: u64 = revision
        .parse()
        .map_err(|_| err(400, 1001, format!("invalid revision {revision:?}")))?;
    let rev = shared.db().schema_revision(vazi_core::RevisionId(id))?;
    let mut fields = match revision_summary_json(&rev) {
        Json::Object(fields) => fields,
        _ => unreachable!(),
    };
    fields.push((
        "table_details".to_string(),
        Json::Array(
            rev.tables
                .iter()
                .map(|table| {
                    Json::obj(vec![
                        ("name", Json::str(table.name.clone())),
                        ("table_id", Json::u64(table.table_id.0)),
                        ("retired", Json::Bool(table.retired)),
                        (
                            "fields",
                            Json::Array(
                                table
                                    .fields
                                    .iter()
                                    .map(|f| {
                                        Json::obj(vec![
                                            ("name", Json::str(f.name.clone())),
                                            ("type", Json::str(f.ty.display())),
                                            ("field_id", Json::u64(f.field_id.0)),
                                            ("canonical_id", Json::u64(f.canonical_id.0)),
                                            ("nullable", Json::Bool(f.nullable)),
                                            ("primary_key", Json::Bool(f.primary_key)),
                                            ("unique", Json::Bool(f.unique)),
                                            ("dropped", Json::Bool(f.dropped)),
                                            (
                                                "transform_required",
                                                Json::Bool(f.transform_required),
                                            ),
                                        ])
                                    })
                                    .collect(),
                            ),
                        ),
                    ])
                })
                .collect(),
        ),
    ));
    Ok((200, Json::Object(fields)))
}

pub(crate) fn migration_json(migration: &Migration) -> Json {
    let manifest = &migration.manifest;
    Json::obj(vec![
        ("id", Json::str(manifest.id.clone())),
        ("description", Json::str(manifest.description.clone())),
        ("state", Json::str(migration.state.as_str())),
        ("from_revision", Json::u64(manifest.from_revision.0)),
        (
            "to_revision",
            migration
                .to_revision
                .map(|r| Json::u64(r.0))
                .unwrap_or(Json::Null),
        ),
        ("backfilled", Json::Bool(migration.backfilled)),
        (
            "progress",
            Json::obj(vec![
                ("phase", Json::str(migration.progress.phase.clone())),
                ("rows_done", Json::u64(migration.progress.rows_done)),
                ("rows_total", Json::u64(migration.progress.rows_total)),
            ]),
        ),
        (
            "blocked_reason",
            migration
                .blocked_reason
                .clone()
                .map(Json::str)
                .unwrap_or(Json::Null),
        ),
        ("created_at_micros", Json::i64(migration.created_at_micros)),
        ("updated_at_micros", Json::i64(migration.updated_at_micros)),
        (
            "operations",
            Json::Array(
                manifest
                    .operations
                    .iter()
                    .map(|op| {
                        Json::obj(vec![
                            ("type", Json::str(op.kind.as_str())),
                            ("table", Json::str(op.table.clone())),
                            ("field", Json::str(op.field.clone())),
                            (
                                "new_name",
                                op.new_name.clone().map(Json::str).unwrap_or(Json::Null),
                            ),
                            (
                                "new_type",
                                op.new_type
                                    .as_ref()
                                    .map(|t| Json::str(t.display()))
                                    .unwrap_or(Json::Null),
                            ),
                        ])
                    })
                    .collect(),
            ),
        ),
        (
            "history",
            Json::Array(
                migration
                    .history
                    .iter()
                    .map(|(state, at, note)| {
                        Json::obj(vec![
                            ("state", Json::str(state.as_str())),
                            ("at_micros", Json::i64(*at)),
                            ("note", Json::str(note.clone())),
                        ])
                    })
                    .collect(),
            ),
        ),
        (
            "validation",
            migration
                .validation
                .as_ref()
                .map(|v| {
                    Json::obj(vec![
                        ("ok", Json::Bool(v.ok)),
                        (
                            "errors",
                            Json::Array(v.errors.iter().map(|e| Json::str(e.clone())).collect()),
                        ),
                        (
                            "warnings",
                            Json::Array(v.warnings.iter().map(|w| Json::str(w.clone())).collect()),
                        ),
                    ])
                })
                .unwrap_or(Json::Null),
        ),
    ])
}

fn broadcast_migration(shared: &Shared, migration: &Migration) {
    let message = Json::obj(vec![
        ("type", Json::str("migration")),
        ("migration", migration_json(migration)),
    ])
    .to_string_compact();
    shared.broadcast("migrations", message);
    shared.broadcast(
        "server",
        server_event_json(
            "migration_state",
            &format!("{} {}", migration.manifest.id, migration.state.as_str()),
        ),
    );
}

fn migration_create(shared: &Shared, identity: &Identity, request: &Request) -> HttpResult {
    require_admin(shared, identity)?;
    shared.reject_if_consensus("schema migration lifecycle")?;
    let body = request.json_body()?;
    let manifest = body
        .get("manifest")
        .and_then(|v| v.as_str())
        .ok_or_else(|| VaziError::invalid("body.manifest (string) is required"))?;
    let id = shared.db().create_migration(manifest)?;
    shared.audit(
        "migration",
        &identity.name,
        "create",
        "success",
        &format!("migration={id}"),
    );
    let migration = shared.db().migration(&id)?;
    broadcast_migration(shared, &migration);
    Ok((
        201,
        Json::obj(vec![("migration", migration_json(&migration))]),
    ))
}

fn migration_action(
    shared: &Shared,
    identity: &Identity,
    action: &str,
    request: &Request,
) -> HttpResult {
    require_admin(shared, identity)?;
    if action != "validate" {
        shared.reject_if_consensus("schema migration lifecycle")?;
    }
    let body = request.json_body()?;
    let id = body
        .get("id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| VaziError::invalid("body.id (migration id) is required"))?
        .to_string();
    shared.audit(
        "migration",
        &identity.name,
        action,
        "attempt",
        &format!("migration={id}"),
    );
    match action {
        "validate" => {
            let report = shared.db().validate_migration(&id)?;
            let migration = shared.db().migration(&id)?;
            broadcast_migration(shared, &migration);
            Ok((
                200,
                Json::obj(vec![
                    ("migration", migration_json(&migration)),
                    (
                        "validation",
                        Json::obj(vec![
                            ("ok", Json::Bool(report.ok)),
                            (
                                "errors",
                                Json::Array(
                                    report.errors.iter().map(|e| Json::str(e.clone())).collect(),
                                ),
                            ),
                            (
                                "warnings",
                                Json::Array(
                                    report
                                        .warnings
                                        .iter()
                                        .map(|w| Json::str(w.clone()))
                                        .collect(),
                                ),
                            ),
                            (
                                "operations",
                                Json::Array(
                                    report
                                        .operations
                                        .iter()
                                        .map(|op| {
                                            Json::obj(vec![
                                                ("description", Json::str(op.description.clone())),
                                                (
                                                    "classification",
                                                    op.classification
                                                        .map(|c| Json::str(c.as_str()))
                                                        .unwrap_or(Json::Null),
                                                ),
                                                ("note", Json::str(op.note.clone())),
                                            ])
                                        })
                                        .collect(),
                                ),
                            ),
                        ]),
                    ),
                ]),
            ))
        }
        "stage" => {
            let backfill = body.get("backfill").and_then(|v| v.as_bool());
            let migration = shared.db().stage_migration(&id, backfill)?;
            broadcast_migration(shared, &migration);
            Ok((
                200,
                Json::obj(vec![("migration", migration_json(&migration))]),
            ))
        }
        "activate" => {
            let migration = shared.db().activate_migration(&id)?;
            broadcast_migration(shared, &migration);
            Ok((
                200,
                Json::obj(vec![("migration", migration_json(&migration))]),
            ))
        }
        "plan" => {
            let plan = shared.db().plan_migration(&id)?;
            let plan_lines = plan.describe();
            broadcast_migration(shared, &shared.db().migration(&id)?);
            Ok((
                200,
                Json::obj(vec![
                    ("migration_id", Json::str(plan.migration_id)),
                    ("from_revision", Json::u64(plan.from_revision.0)),
                    (
                        "to_revision",
                        plan.to_revision
                            .map(|r| Json::u64(r.0))
                            .unwrap_or(Json::Null),
                    ),
                    (
                        "lines",
                        Json::Array(plan_lines.iter().map(|l| Json::str(l.clone())).collect()),
                    ),
                    ("validation_ok", Json::Bool(plan.validation.ok)),
                    ("rollback_feasible", Json::Bool(plan.rollback_feasible)),
                    ("rollback_note", Json::str(plan.rollback_note)),
                ]),
            ))
        }
        "drain" => {
            let leases = shared.db().drain_migration(&id)?;
            let migration = shared.db().migration(&id)?;
            broadcast_migration(shared, &migration);
            Ok((
                200,
                Json::obj(vec![
                    ("migration", migration_json(&migration)),
                    (
                        "remaining_leases",
                        Json::Array(leases.iter().map(lease_json).collect()),
                    ),
                ]),
            ))
        }
        "retire" => {
            let migration = shared.db().retire_migration(&id)?;
            broadcast_migration(shared, &migration);
            Ok((
                200,
                Json::obj(vec![("migration", migration_json(&migration))]),
            ))
        }
        "rollback" => {
            let migration = shared.db().rollback_migration(&id)?;
            broadcast_migration(shared, &migration);
            Ok((
                200,
                Json::obj(vec![("migration", migration_json(&migration))]),
            ))
        }
        _ => unreachable!(),
    }
}

fn lease_json(lease: &vazi_sql::compat::LeaseInfo) -> Json {
    Json::obj(vec![
        ("id", Json::u64(lease.id)),
        ("database", Json::str(lease.database.clone())),
        (
            "revision",
            lease.revision.map(|r| Json::u64(r.0)).unwrap_or(Json::Null),
        ),
        ("client_name", Json::str(lease.client_name.clone())),
        ("client_version", Json::str(lease.client_version.clone())),
        ("protocol_version", Json::u64(lease.protocol_version as u64)),
        ("connected_at_micros", Json::i64(lease.connected_at_micros)),
        (
            "last_heartbeat_micros",
            Json::i64(lease.last_heartbeat_micros),
        ),
        ("expires_at_micros", Json::i64(lease.expires_at_micros)),
    ])
}

fn sessions_json(shared: &Shared) -> Json {
    Json::obj(vec![(
        "sessions",
        Json::Array(shared.db().list_sessions().iter().map(lease_json).collect()),
    )])
}

pub(crate) fn change_event_json(event: &ChangeEvent) -> Json {
    Json::obj(vec![
        ("seq", Json::u64(event.seq)),
        ("commit_seq", Json::u64(event.commit_seq)),
        ("lsn", Json::u64(event.lsn)),
        ("table", Json::str(event.table.clone())),
        ("table_id", Json::u64(event.table_id)),
        ("op", Json::str(event.op.as_str())),
        ("row_id", Json::u64(event.row_id)),
        (
            "pk",
            event
                .pk
                .as_ref()
                .map(|(column, value)| {
                    Json::obj(vec![
                        ("column", Json::str(column.clone())),
                        ("value", value_to_json(value)),
                    ])
                })
                .unwrap_or(Json::Null),
        ),
        (
            "revision",
            event.revision.map(Json::u64).unwrap_or(Json::Null),
        ),
        (
            "row",
            Json::Object(
                event
                    .row
                    .iter()
                    .map(|(name, value)| (name.clone(), value_to_json(value)))
                    .collect(),
            ),
        ),
    ])
}

fn changes_endpoint(shared: &Shared, identity: &Identity, request: &Request) -> HttpResult {
    let since: u64 = match request.query_param("since") {
        Some(v) => v
            .parse()
            .map_err(|_| err(400, 1001, "since must be a non-negative integer (seq)"))?,
        None => 0,
    };
    let limit: usize = match request.query_param("limit") {
        Some(v) => v
            .parse::<usize>()
            .map_err(|_| err(400, 1001, "limit must be a positive integer"))?
            .clamp(1, 1000),
        None => 100,
    };
    let table = request.query_param("table");
    // Grant filtering: restricted users only receive events on
    // tables/columns they hold SELECT on (admins/unrestricted keep
    // the role-baseline view). Scan past filtered events (bounded)
    // so a page full of invisible events cannot wedge the cursor;
    // next_since always advances past everything scanned.
    let db = shared.db();
    let is_admin = identity.role == Role::Admin;
    let mut events = Vec::new();
    let mut cursor = since;
    let mut scanned = 0usize;
    loop {
        // Corrupt change log = server error, never an empty page
        // that looks like "no events".
        let page = db
            .try_changes_since(cursor, table, limit)
            .map_err(HttpError::from)?;
        if page.is_empty() {
            break;
        }
        cursor = page.last().map(|e| e.seq).unwrap_or(cursor);
        scanned += page.len();
        let page_len = page.len();
        events.extend(db.filter_changes_for(&identity.name, is_admin, page));
        if events.len() >= limit || page_len < limit || scanned >= 10_000 {
            break;
        }
    }
    events.truncate(limit);
    Ok((
        200,
        Json::obj(vec![
            (
                "events",
                Json::Array(events.iter().map(change_event_json).collect()),
            ),
            ("next_since", Json::u64(cursor)),
            ("latest_seq", Json::u64(db.latest_change_seq())),
        ]),
    ))
}

fn token_json(token: &crate::tokens::ApiToken, plaintext: Option<&str>) -> Json {
    let mut fields = vec![
        ("id".to_string(), Json::u64(token.id)),
        ("name".to_string(), Json::str(token.name.clone())),
        ("role".to_string(), Json::str(token.role.as_str())),
        (
            "created_at_micros".to_string(),
            Json::i64(token.created_at_micros),
        ),
        (
            "expires_at_micros".to_string(),
            if token.expires_at_micros == 0 {
                Json::Null
            } else {
                Json::i64(token.expires_at_micros)
            },
        ),
    ];
    if let Some(plaintext) = plaintext {
        fields.push(("token".to_string(), Json::str(plaintext)));
    }
    Json::Object(fields)
}

fn token_create(shared: &Shared, identity: &Identity, request: &Request) -> HttpResult {
    require_admin(shared, identity)?;
    let body = request.json_body()?;
    let name = body
        .get("name")
        .and_then(|v| v.as_str())
        .ok_or_else(|| VaziError::invalid("body.name is required"))?;
    let role = Role::parse(
        body.get("role")
            .and_then(|v| v.as_str())
            .unwrap_or("readonly"),
    )?;
    let ttl_secs = match body.get("ttl_secs") {
        Some(Json::Null) | None => None,
        Some(v) => Some(
            v.as_u64()
                .ok_or_else(|| VaziError::invalid("body.ttl_secs must be a positive integer"))?,
        ),
    };
    // Identity names are one namespace across users and tokens:
    // database-access grants and table grants key on the name, so
    // a token named like an existing user would inherit that
    // user's grants (and vice versa below).
    if shared.auth.role_of(name).is_some() {
        return Err(VaziError::invalid(format!(
            "a user named {name:?} already exists; token names must not collide with usernames"
        ))
        .into());
    }
    let (record, plaintext) = shared.tokens.create(name, role, ttl_secs)?;
    shared.audit(
        "admin",
        &identity.name,
        "token_create",
        "success",
        &format!(
            "token_id={} name={} role={}",
            record.id,
            record.name,
            record.role.as_str()
        ),
    );
    shared.broadcast("server", server_event_json("token_created", name));
    Ok((201, token_json(&record, Some(&plaintext))))
}

fn user_create(shared: &Shared, identity: &Identity, request: &Request) -> HttpResult {
    require_admin(shared, identity)?;
    let body = request.json_body()?;
    let username = body
        .get("username")
        .and_then(|v| v.as_str())
        .ok_or_else(|| VaziError::invalid("body.username is required"))?;
    let password = body
        .get("password")
        .and_then(|v| v.as_str())
        .ok_or_else(|| VaziError::invalid("body.password is required"))?;
    let role = Role::parse(
        body.get("role")
            .and_then(|v| v.as_str())
            .unwrap_or("readonly"),
    )?;
    if shared.tokens.list().iter().any(|t| t.name == username) {
        return Err(VaziError::invalid(format!(
            "an API token named {username:?} already exists; usernames must not collide with token names"
        ))
        .into());
    }
    shared.auth.create_user(username, password, role)?;
    shared.audit(
        "admin",
        &identity.name,
        "user_create",
        "success",
        &format!("username={username} role={}", role.as_str()),
    );
    shared.broadcast("server", server_event_json("user_created", username));
    Ok((
        201,
        Json::obj(vec![
            ("username", Json::str(username)),
            ("role", Json::str(role.as_str())),
        ]),
    ))
}

// ---------------------------------------------------------------------------
// Value <-> JSON (typed wrappers preserve VAZI semantic types)
// ---------------------------------------------------------------------------

pub fn value_to_json(value: &Value) -> Json {
    match value {
        Value::Null => Json::Null,
        Value::Bool(b) => Json::Bool(*b),
        Value::Int16(n) => Json::i64(*n as i64),
        Value::Int32(n) => Json::i64(*n as i64),
        Value::Int64(n) => Json::i64(*n),
        Value::UInt64(n) => Json::u64(*n),
        Value::Float64(n) => Json::f64(*n),
        Value::Text(s) => Json::str(s.clone()),
        Value::Decimal(d) => Json::obj(vec![
            ("$type", Json::str("decimal")),
            ("value", Json::str(d.to_string())),
        ]),
        Value::Money(m) => Json::obj(vec![
            ("$type", Json::str("money")),
            ("minor", Json::str(m.minor.to_string())),
            ("currency", Json::str(m.currency_str())),
            (
                "value",
                Json::str(
                    Decimal {
                        scaled: m.minor,
                        scale: 2,
                    }
                    .to_string(),
                ),
            ),
        ]),
        Value::Percentage(p) => Json::obj(vec![
            ("$type", Json::str("percentage")),
            ("basis_points", Json::i64(p.0)),
            ("value", Json::f64(p.as_f64())),
        ]),
        Value::Uuid(u) => Json::obj(vec![
            ("$type", Json::str("uuid")),
            ("value", Json::str(u.to_string())),
        ]),
        Value::Date(d) => {
            let (y, m, day) = d.to_ymd();
            Json::obj(vec![
                ("$type", Json::str("date")),
                ("value", Json::str(format!("{y:04}-{m:02}-{day:02}"))),
            ])
        }
        Value::Time(t) => Json::obj(vec![
            ("$type", Json::str("time")),
            ("value", Json::str(format_time(t.0))),
            ("micros", Json::i64(t.0)),
        ]),
        Value::Timestamp(t) => Json::obj(vec![
            ("$type", Json::str("timestamp")),
            ("value", Json::str(format_timestamp(t.0))),
            ("micros", Json::i64(t.0)),
        ]),
        Value::Binary(bytes) => Json::obj(vec![
            ("$type", Json::str("binary")),
            ("value", Json::str(codec::base64_encode(bytes))),
        ]),
        Value::Json(text) => Json::obj(vec![
            ("$type", Json::str("json")),
            (
                "value",
                crate::json::parse(text).unwrap_or_else(|_| Json::str(text.clone())),
            ),
        ]),
        Value::Email(s) => Json::obj(vec![
            ("$type", Json::str("email")),
            ("value", Json::str(s.clone())),
        ]),
        Value::Phone(s) => Json::obj(vec![
            ("$type", Json::str("phone")),
            ("value", Json::str(s.clone())),
        ]),
        Value::Geo(g) => Json::obj(vec![
            ("$type", Json::str("geo")),
            ("lat", Json::f64(g.lat)),
            ("lon", Json::f64(g.lon)),
        ]),
        Value::Float32(n) => Json::obj(vec![
            ("$type", Json::str("float32")),
            ("value", Json::f64(*n as f64)),
        ]),
        Value::Enum(label) => Json::obj(vec![
            ("$type", Json::str("enum")),
            ("value", Json::str(label.clone())),
        ]),
        Value::Array(items) => Json::obj(vec![
            ("$type", Json::str("array")),
            (
                "value",
                Json::Array(items.iter().map(value_to_json).collect()),
            ),
        ]),
        Value::Interval(iv) => Json::obj(vec![
            ("$type", Json::str("interval")),
            ("value", Json::str(iv.to_string())),
            ("months", Json::i64(iv.months as i64)),
            ("micros", Json::i64(iv.micros)),
        ]),
        Value::Timestamptz(tz) => Json::obj(vec![
            ("$type", Json::str("timestamptz")),
            ("micros_utc", Json::i64(tz.micros_utc)),
            ("offset_minutes", Json::i64(tz.offset_minutes as i64)),
        ]),
        Value::Length(q) => quantity_json("length", q),
        Value::Weight(q) => quantity_json("weight", q),
        Value::Temperature(q) => quantity_json("temperature", q),
        Value::Duration(q) => quantity_json("duration", q),
    }
}

fn quantity_json(kind: &str, q: &vazi_types::Quantity) -> Json {
    Json::obj(vec![
        ("$type", Json::str(kind)),
        ("value", Json::str(q.amount.to_string())),
        ("unit", Json::str(q.unit.clone())),
    ])
}

fn format_time(micros: i64) -> String {
    let secs = micros.div_euclid(1_000_000);
    let rem = micros.rem_euclid(1_000_000);
    let base = format!(
        "{:02}:{:02}:{:02}",
        secs / 3600,
        (secs % 3600) / 60,
        secs % 60
    );
    if rem == 0 {
        base
    } else {
        format!("{base}.{rem:06}")
    }
}

fn format_timestamp(micros: i64) -> String {
    let days = micros.div_euclid(86_400_000_000);
    let rem = micros.rem_euclid(86_400_000_000);
    let (y, m, d) = Date(days as i32).to_ymd();
    format!("{y:04}-{m:02}-{d:02}T{}Z", format_time(rem))
}

pub fn json_to_value(json: &Json) -> Result<Value> {
    match json {
        Json::Null => Ok(Value::Null),
        Json::Bool(b) => Ok(Value::Bool(*b)),
        Json::String(s) => Ok(Value::Text(s.clone())),
        Json::Number(_) => {
            if json.is_integer() {
                if let Some(n) = json.as_i64() {
                    Ok(Value::Int64(n))
                } else if let Some(n) = json.as_u64() {
                    Ok(Value::UInt64(n))
                } else {
                    Err(VaziError::invalid("integer parameter out of 64-bit range"))
                }
            } else {
                json.as_f64()
                    .map(Value::Float64)
                    .ok_or_else(|| VaziError::invalid("invalid number parameter"))
            }
        }
        Json::Array(items) => Ok(Value::Array(
            items
                .iter()
                .map(json_to_value)
                .collect::<Result<Vec<_>>>()?,
        )),
        Json::Raw(_) => Err(VaziError::invalid(
            "raw JSON is a response-only form, not a parameter value",
        )),
        Json::Object(_) => {
            let ty = json
                .get("$type")
                .and_then(|v| v.as_str())
                .ok_or_else(|| {
                    VaziError::invalid(
                        "object parameters need a \"$type\" field (decimal|money|uuid|date|time|timestamp|binary|json|email|phone|percentage|geo)",
                    )
                })?;
            let value_str = |json: &Json| -> Result<String> {
                json.get("value")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
                    .ok_or_else(|| {
                        VaziError::invalid(format!("$type {ty} needs a string \"value\""))
                    })
            };
            match ty {
                "decimal" => Ok(Value::Decimal(Decimal::parse(&value_str(json)?)?)),
                "money" => {
                    let currency = json
                        .get("currency")
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| VaziError::invalid("$type money needs \"currency\""))?;
                    let minor: i128 = if let Some(minor) = json.get("minor") {
                        match minor {
                            Json::String(s) => s.parse().map_err(|_| {
                                VaziError::invalid("money minor must be an integer")
                            })?,
                            other => other.as_i64().map(|n| n as i128).ok_or_else(|| {
                                VaziError::invalid("money minor must be an integer")
                            })?,
                        }
                    } else {
                        let decimal = Decimal::parse(&value_str(json)?)?;
                        // major units -> minor (scale 2), exact only.
                        match decimal.scale {
                            0 => decimal.scaled * 100,
                            1 => decimal.scaled * 10,
                            2 => decimal.scaled,
                            _ => {
                                return Err(VaziError::invalid(
                                    "money value has more than 2 decimal places; use \"minor\"",
                                ))
                            }
                        }
                    };
                    Ok(Value::Money(Money::new(minor, currency)?))
                }
                "uuid" => Ok(Value::Uuid(Uuid::parse(&value_str(json)?)?)),
                "date" => {
                    let text = value_str(json)?;
                    let parts: Vec<&str> = text.split('-').collect();
                    if parts.len() != 3 {
                        return Err(VaziError::invalid(format!(
                            "date value must be YYYY-MM-DD: {text}"
                        )));
                    }
                    let parse = |s: &str| {
                        s.parse::<i64>()
                            .map_err(|_| VaziError::invalid(format!("bad date: {text}")))
                    };
                    Ok(Value::Date(Date::from_ymd(
                        parse(parts[0])? as i32,
                        parse(parts[1])? as u32,
                        parse(parts[2])? as u32,
                    )?))
                }
                "time" => {
                    if let Some(micros) = json.get("micros").and_then(|v| v.as_i64()) {
                        return Ok(Value::Time(Time(micros)));
                    }
                    let text = value_str(json)?;
                    Ok(Value::Time(Time(parse_time_micros(&text)?)))
                }
                "timestamp" => {
                    if let Some(micros) = json.get("micros").and_then(|v| v.as_i64()) {
                        return Ok(Value::Timestamp(Timestamp(micros)));
                    }
                    let text = value_str(json)?;
                    Ok(Value::Timestamp(Timestamp(parse_timestamp_micros(&text)?)))
                }
                "binary" => {
                    let text = value_str(json)?;
                    let bytes = codec::base64_decode(&text)
                        .ok_or_else(|| VaziError::invalid("binary value must be base64"))?;
                    Ok(Value::Binary(bytes))
                }
                "json" => {
                    let inner = json
                        .get("value")
                        .ok_or_else(|| VaziError::invalid("$type json needs \"value\""))?;
                    let text = match inner {
                        Json::String(s) => s.clone(),
                        other => other.to_string_compact(),
                    };
                    Value::json(text)
                }
                "email" => Value::email(value_str(json)?),
                "phone" => Value::phone(value_str(json)?),
                "percentage" => {
                    if let Some(bp) = json.get("basis_points").and_then(|v| v.as_i64()) {
                        Ok(Value::Percentage(Percentage(bp)))
                    } else if let Some(v) = json.get("value").and_then(|v| v.as_f64()) {
                        Ok(Value::Percentage(Percentage::from_percent_x100(
                            (v * 100.0).round() as i64,
                        )))
                    } else {
                        Err(VaziError::invalid(
                            "$type percentage needs \"basis_points\" or numeric \"value\"",
                        ))
                    }
                }
                "float32" => json
                    .get("value")
                    .and_then(|v| v.as_f64())
                    .map(|v| Value::Float32(v as f32))
                    .ok_or_else(|| VaziError::invalid("$type float32 needs numeric \"value\"")),
                "enum" => Ok(Value::Enum(value_str(json)?)),
                "array" => match json.get("value") {
                    Some(Json::Array(items)) => Ok(Value::Array(
                        items
                            .iter()
                            .map(json_to_value)
                            .collect::<Result<Vec<_>>>()?,
                    )),
                    _ => Err(VaziError::invalid("$type array needs array \"value\"")),
                },
                "interval" => Ok(Value::Interval(vazi_types::Interval::parse(&value_str(
                    json,
                )?)?)),
                "timestamptz" => {
                    let micros =
                        json.get("micros_utc")
                            .and_then(|v| v.as_i64())
                            .ok_or_else(|| {
                                VaziError::invalid("$type timestamptz needs \"micros_utc\"")
                            })?;
                    let offset = json
                        .get("offset_minutes")
                        .and_then(|v| v.as_i64())
                        .unwrap_or(0) as i16;
                    Ok(Value::Timestamptz(vazi_types::Timestamptz {
                        micros_utc: micros,
                        offset_minutes: offset,
                    }))
                }
                "length" | "weight" | "temperature" | "duration" => {
                    let amount = Decimal::parse(&value_str(json)?)?;
                    let unit = json
                        .get("unit")
                        .and_then(|v| v.as_str())
                        .unwrap_or(match ty {
                            "length" => "m",
                            "weight" => "kg",
                            "temperature" => "C",
                            _ => "s",
                        });
                    let q = vazi_types::Quantity::new(amount, unit)?;
                    Ok(match ty {
                        "length" => Value::Length(q),
                        "weight" => Value::Weight(q),
                        "temperature" => Value::Temperature(q),
                        _ => Value::Duration(q),
                    })
                }
                "geo" => {
                    let lat = json
                        .get("lat")
                        .and_then(|v| v.as_f64())
                        .ok_or_else(|| VaziError::invalid("$type geo needs numeric \"lat\""))?;
                    let lon = json
                        .get("lon")
                        .and_then(|v| v.as_f64())
                        .ok_or_else(|| VaziError::invalid("$type geo needs numeric \"lon\""))?;
                    Ok(Value::Geo(GeoPoint::new(lat, lon)?))
                }
                other => Err(VaziError::invalid(format!("unknown $type {other:?}"))),
            }
        }
    }
}

fn parse_time_micros(text: &str) -> Result<i64> {
    let (hms, frac) = match text.split_once('.') {
        Some((a, f)) => (a, f),
        None => (text, ""),
    };
    let parts: Vec<&str> = hms.split(':').collect();
    if parts.len() != 3 {
        return Err(VaziError::invalid(format!(
            "time value must be HH:MM:SS[.ffffff]: {text}"
        )));
    }
    let parse = |s: &str| {
        s.parse::<u32>()
            .map_err(|_| VaziError::invalid(format!("bad time: {text}")))
    };
    let mut micros_frac = 0u32;
    if !frac.is_empty() {
        let mut padded = frac.to_string();
        while padded.len() < 6 {
            padded.push('0');
        }
        micros_frac = padded[..6]
            .parse()
            .map_err(|_| VaziError::invalid(format!("bad time: {text}")))?;
    }
    Ok(Time::from_hms_micros(
        parse(parts[0])?,
        parse(parts[1])?,
        parse(parts[2])?,
        micros_frac,
    )?
    .0)
}

fn parse_timestamp_micros(text: &str) -> Result<i64> {
    // "YYYY-MM-DD[T ]HH:MM:SS[.ffffff][Z]" (UTC; offsets not accepted).
    let text = text.trim().trim_end_matches('Z');
    let (date, time) = text
        .split_once(['T', ' '])
        .ok_or_else(|| VaziError::invalid(format!("bad timestamp: {text}")))?;
    let date_value = json_to_value(&Json::obj(vec![
        ("$type", Json::str("date")),
        ("value", Json::str(date)),
    ]))?;
    let days = match date_value {
        Value::Date(d) => d.0 as i64,
        _ => unreachable!(),
    };
    Ok(days * 86_400_000_000 + parse_time_micros(time)?)
}

// ---------------------------------------------------------------------------
// Evolution Fabric REST (admin only; see docs/EVOLUTION_FABRIC.md)
// ---------------------------------------------------------------------------

fn evolution_coordinator(shared: &Shared) -> vazi_evolution::EvolutionCoordinator {
    vazi_evolution::EvolutionCoordinator::new(shared.db())
}

fn evolution_status(shared: &Shared, identity: &Identity) -> HttpResult {
    require_admin(shared, identity)?;
    let status = evolution_coordinator(shared).status()?;
    Ok((200, Json::Raw(status.to_json())))
}

fn evolution_clients_list(shared: &Shared, identity: &Identity) -> HttpResult {
    require_admin(shared, identity)?;
    let fabric = evolution_coordinator(shared).fabric();
    let clients: Vec<Json> = fabric
        .clients()?
        .iter()
        .map(|c| {
            Json::obj(vec![
                ("id", Json::str(c.id.clone())),
                ("name", Json::str(c.name.clone())),
                ("version", Json::str(c.version.clone())),
                ("revision", Json::u64(c.revision)),
                (
                    "queries",
                    Json::Array(c.queries.iter().cloned().map(Json::str).collect()),
                ),
                (
                    "contracts",
                    Json::Array(c.contracts.iter().cloned().map(Json::str).collect()),
                ),
            ])
        })
        .collect();
    Ok((200, Json::obj(vec![("clients", Json::Array(clients))])))
}

fn evolution_client_register(
    shared: &Shared,
    identity: &Identity,
    request: &Request,
) -> HttpResult {
    require_admin(shared, identity)?;
    shared.reject_if_consensus("evolution client registry")?;
    let body = request.json_body()?;
    let get_str = |key: &str| -> Result<String> {
        body.get(key)
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .ok_or_else(|| VaziError::invalid(format!("body.{key} (string) is required")))
    };
    let revision = body
        .get("revision")
        .and_then(|v| v.as_u64())
        .ok_or_else(|| VaziError::invalid("body.revision (integer) is required"))?;
    let mut client = vazi_evolution::RegisteredClient::new(
        &get_str("id")?,
        &get_str("name")?,
        &get_str("version")?,
        revision,
    );
    if let Some(queries) = body.get("queries").and_then(|v| v.as_array()) {
        for q in queries {
            if let Some(sql) = q.as_str() {
                client = client.with_query(sql);
            }
        }
    }
    if let Some(contracts) = body.get("contracts").and_then(|v| v.as_array()) {
        for c in contracts {
            if let Some(contract) = c.as_str() {
                client = client.with_contract(contract);
            }
        }
    }
    let fabric = evolution_coordinator(shared).fabric();
    let client = fabric.register_client(client)?;
    shared.audit(
        "evolution",
        &identity.name,
        "fabric_register_client",
        "success",
        &format!("client={} revision={}", client.id, client.revision),
    );
    Ok((
        201,
        Json::obj(vec![
            ("id", Json::str(client.id)),
            ("revision", Json::u64(client.revision)),
        ]),
    ))
}

fn evolution_client_delete(shared: &Shared, identity: &Identity, client_id: &str) -> HttpResult {
    require_admin(shared, identity)?;
    shared.reject_if_consensus("evolution client registry")?;
    let fabric = evolution_coordinator(shared).fabric();
    if fabric.deregister_client(client_id)? {
        Ok((200, Json::obj(vec![("deregistered", Json::Bool(true))])))
    } else {
        Err(err(
            404,
            ErrorCode::RecordNotFound.as_u32(),
            format!("no registered client {client_id:?}"),
        ))
    }
}

fn evolution_graph(shared: &Shared, identity: &Identity) -> HttpResult {
    require_admin(shared, identity)?;
    let fabric = evolution_coordinator(shared).fabric();
    Ok((200, Json::Raw(fabric.dependency_graph()?.to_json())))
}

fn evolution_validate(shared: &Shared, identity: &Identity, request: &Request) -> HttpResult {
    require_admin(shared, identity)?;
    let body = request.json_body()?;
    let target = body
        .get("target_revision")
        .and_then(|v| v.as_u64())
        .ok_or_else(|| VaziError::invalid("body.target_revision (integer) is required"))?;
    let retiring: Vec<u64> = body
        .get("retiring")
        .and_then(|v| v.as_array())
        .map(|items| items.iter().filter_map(|v| v.as_u64()).collect())
        .unwrap_or_default();
    let fabric = evolution_coordinator(shared).fabric();
    let report = fabric.validator().validate_activation(target, &retiring)?;
    Ok((200, Json::Raw(report.to_json())))
}

fn evolution_gate_request(body: &Json, actor: &str) -> Result<vazi_evolution::GateRequest> {
    let id = body
        .get("id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| VaziError::invalid("body.id (evidence id) is required"))?
        .to_string();
    let description = body
        .get("description")
        .and_then(|v| v.as_str())
        .unwrap_or(&id)
        .to_string();
    let change = if let Some(manifest) = body.get("manifest").and_then(|v| v.as_str()) {
        vazi_evolution::GateChange::MigrationManifest(manifest.to_string())
    } else if let Some(stmts) = body.get("sql").and_then(|v| v.as_array()) {
        let stmts: Vec<String> = stmts
            .iter()
            .filter_map(|v| v.as_str().map(|s| s.to_string()))
            .collect();
        if stmts.is_empty() {
            return Err(VaziError::invalid(
                "body.sql must be a non-empty array of DDL statements (or body.manifest)",
            ));
        }
        vazi_evolution::GateChange::Sql(stmts)
    } else {
        return Err(VaziError::invalid(
            "body.manifest (string) or body.sql (array of DDL) is required",
        ));
    };
    let mut workload = Vec::new();
    if let Some(items) = body.get("workload").and_then(|v| v.as_array()) {
        for item in items {
            if let Some(sql) = item.as_str() {
                workload.push(vazi_evolution::WorkloadQuery::active(sql));
            } else if let Some(sql) = item.get("sql").and_then(|v| v.as_str()) {
                workload.push(vazi_evolution::WorkloadQuery {
                    sql: sql.to_string(),
                    revision: item.get("revision").and_then(|v| v.as_u64()),
                    client_id: item
                        .get("client_id")
                        .and_then(|v| v.as_str())
                        .map(|s| s.to_string()),
                });
            }
        }
    }
    let mut thresholds = vazi_evolution::GateThresholds::default();
    if let Some(t) = body.get("thresholds") {
        if let Some(v) = t.get("max_broken_queries").and_then(|v| v.as_u64()) {
            thresholds.max_broken_queries = v as usize;
        }
        if let Some(v) = t.get("max_changed_queries").and_then(|v| v.as_u64()) {
            thresholds.max_changed_queries = v as usize;
        }
        if let Some(v) = t.get("max_perf_regression_ratio").and_then(|v| v.as_f64()) {
            thresholds.max_perf_regression_ratio = v;
        }
    }
    Ok(vazi_evolution::GateRequest {
        id,
        description,
        change,
        workload,
        thresholds,
        actor: actor.to_string(),
    })
}

fn evolution_gate_evaluate(shared: &Shared, identity: &Identity, request: &Request) -> HttpResult {
    require_admin(shared, identity)?;
    shared.reject_if_consensus("evolution gate")?;
    let body = request.json_body()?;
    let gate_request = evolution_gate_request(&body, &identity.name)?;
    let evidence = evolution_coordinator(shared).submit_gate(&gate_request)?;
    shared.audit(
        "evolution",
        &identity.name,
        "gate_evaluate",
        if evidence.passed {
            "success"
        } else {
            "blocked"
        },
        &evidence.summary_en(),
    );
    Ok((200, Json::Raw(evidence.to_json())))
}

fn evolution_gate_approve(shared: &Shared, identity: &Identity, request: &Request) -> HttpResult {
    require_admin(shared, identity)?;
    shared.reject_if_consensus("evolution gate")?;
    let body = request.json_body()?;
    let evidence_id = body
        .get("evidence_id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| VaziError::invalid("body.evidence_id is required"))?;
    let approver = body
        .get("approver")
        .and_then(|v| v.as_str())
        .unwrap_or(&identity.name);
    evolution_coordinator(shared).approve(evidence_id, approver)?;
    Ok((
        200,
        Json::obj(vec![
            ("approved", Json::Bool(true)),
            ("evidence_id", Json::str(evidence_id)),
            ("approver", Json::str(approver)),
        ]),
    ))
}

fn evolution_gate_apply(shared: &Shared, identity: &Identity, request: &Request) -> HttpResult {
    require_admin(shared, identity)?;
    shared.reject_if_consensus("evolution gate apply")?;
    let body = request.json_body()?;
    let gate_request = evolution_gate_request(&body, &identity.name)?;
    let outcome = evolution_coordinator(shared).activate(&gate_request)?;
    shared.audit(
        "evolution",
        &identity.name,
        "gate_apply",
        "success",
        &outcome.detail_en,
    );
    Ok((
        200,
        Json::obj(vec![
            ("activated", Json::Bool(true)),
            ("evidence_id", Json::str(outcome.evidence_id)),
            (
                "active_revision",
                outcome.active_revision.map(Json::u64).unwrap_or(Json::Null),
            ),
            ("detail_en", Json::str(outcome.detail_en)),
            ("detail_ar", Json::str(outcome.detail_ar)),
        ]),
    ))
}

fn evolution_twin(shared: &Shared, identity: &Identity, request: &Request) -> HttpResult {
    require_admin(shared, identity)?;
    let body = request.json_body()?;
    let dest = body
        .get("dest")
        .and_then(|v| v.as_str())
        .ok_or_else(|| VaziError::invalid("body.dest (twin directory) is required"))?;
    let mut options = vazi_evolution::TwinOptions {
        actor: identity.name.clone(),
        ..vazi_evolution::TwinOptions::default()
    };
    if let Some(v) = body.get("seed").and_then(|v| v.as_u64()) {
        options.seed = v;
    }
    if let Some(v) = body.get("epsilon").and_then(|v| v.as_f64()) {
        options.epsilon_budget = v;
    }
    if let Some(v) = body.get("scale").and_then(|v| v.as_f64()) {
        options.row_scale = v;
    }
    let report =
        evolution_coordinator(shared).generate_twin(std::path::Path::new(dest), &options)?;
    shared.audit(
        "evolution",
        &identity.name,
        "twin_generate",
        "success",
        &format!("dest={} rows={}", report.dest, report.rows_twin),
    );
    Ok((201, Json::Raw(report.to_json())))
}
