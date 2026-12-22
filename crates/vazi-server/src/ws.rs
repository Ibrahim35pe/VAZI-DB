//! WebSocket API (Phase 9): own RFC 6455 implementation (handshake
//! SHA-1+base64 accept key, frame encode/decode incl. masking,
//! fragmentation, ping/pong/close) over the HTTP listener at
//! `GET /v1/ws`. ws:// or wss:// when TLS is configured (Phase B).
//!
//! Auth: `Authorization: Bearer <token>` / Basic header, or
//! `?token=<token>` (browser WebSocket cannot set headers; note the
//! token then appears in URLs/logs — prefer the header outside
//! browsers).
//!
//! Client messages (JSON text frames):
//! - `{"type":"subscribe","channel":"changes","table":"items"?,"since":123?}`
//!   Replay durable change-log events with seq > since (default: only
//!   new events), then stream live. `since` is the resume token.
//! - `{"type":"subscribe","channel":"migrations"}` — current snapshot
//!   then a message per migration state change (via REST actions).
//! - `{"type":"subscribe","channel":"server"}` — server events
//!   (token/user/migration notices).
//! - `{"type":"ack","seq":123}` — optional; recorded, not required.
//! - `{"type":"unsubscribe","channel":"changes"|"migrations"|"server"}`
//! - `{"type":"ping"}` -> `{"type":"pong"}`
//!
//! Server messages: `subscribed` (with `resume_token` for changes),
//! `change` (event object, same shape as GET /v1/changes entries),
//! `migration`, `server`, `error` ({code,message}).
//!
//! Change events are grant-filtered per subscriber (restricted
//! users only see tables/columns they hold SELECT on; admins and
//! unrestricted users keep the role-baseline view), exactly like
//! `GET /v1/changes`.
//!
//! Delivery guarantee: at-least-once with resume. Events are read
//! from the durable change log; the server advances its cursor only
//! after writing the frame. If the connection drops, reconnect and
//! subscribe with `since` = last seq you processed; events after it
//! are replayed, so duplicates are possible if you resume from an
//! older seq than you processed. There is no exactly-once claim.

use crate::codec;
use crate::http::{change_event_json, migration_json, Request};
use crate::json::Json;
use crate::tls::ConnStream;
use crate::{log, Identity, Shared};
use std::io::{BufReader, Read, Write};
use std::sync::mpsc;
use std::time::Duration;
use vazi_core::{ErrorCode, Result, VaziError};
use vazi_protocol::Role;

const OP_CONTINUATION: u8 = 0x0;
const OP_TEXT: u8 = 0x1;
const OP_BINARY: u8 = 0x2;
const OP_CLOSE: u8 = 0x8;
const OP_PING: u8 = 0x9;
const OP_PONG: u8 = 0xA;
/// Bounded outbound queue: a client that stops reading is
/// disconnected by the write timeout / pruned on a full queue
/// instead of buffering frames without limit.
const MAX_WS_OUTBOUND_FRAMES: usize = 1024;
const MAX_WS_BROADCAST_FRAMES: usize = 256;
/// Broadcast subscriptions per connection (changes pump is one).
const MAX_WS_SUBSCRIPTIONS: usize = 16;
const WS_WRITE_TIMEOUT: Duration = Duration::from_secs(30);

type OutTx = mpsc::SyncSender<Vec<u8>>;

pub(crate) fn handle_websocket(
    mut reader: BufReader<ConnStream>,
    shared: &Shared,
    request: &Request,
    peer_ip: &str,
) -> Result<()> {
    // Single-stream design (works identically over plain TCP and TLS,
    // which cannot be split into cloned halves): outbound frames queue
    // on a channel and this thread polls the socket with a short read
    // timeout, draining the queue between reads.
    // Cross-site WebSocket hijacking guard: browsers always send
    // Origin on WebSocket handshakes and are NOT same-origin
    // restricted for WebSockets, so a malicious page could open
    // an authenticated socket (cached Basic credentials / a
    // token the page somehow holds) and read the change feed.
    // When Origin is present it must name this same host;
    // non-browser clients (no Origin) are unaffected. Studio is
    // served same-origin, so it keeps working.
    if let Some(origin) = request.header("origin") {
        if !origin_matches_host(origin, request.header("host")) {
            return reject(
                reader.get_mut(),
                403,
                &VaziError::new(
                    ErrorCode::PermissionDenied,
                    "cross-origin WebSocket connections are not accepted",
                ),
            );
        }
    }
    // Rate-limit + authenticate before upgrading.
    if let Err(e) = shared.rate_check(&format!("ip:{peer_ip}")) {
        return reject(reader.get_mut(), 429, &e);
    }
    let identity = match shared.authenticate(
        request.header("authorization"),
        request.query_param("token"),
        Some(peer_ip),
    ) {
        Ok(identity) => identity,
        Err(e) => return reject(reader.get_mut(), 401, &e),
    };
    if let Err(e) = shared.rate_check(&identity.rate_key()) {
        return reject(reader.get_mut(), 429, &e);
    }
    let key = match request.header("sec-websocket-key") {
        Some(key) if !key.trim().is_empty() => key.trim().to_string(),
        _ => {
            return reject(
                reader.get_mut(),
                400,
                &VaziError::new(ErrorCode::ProtocolError, "missing Sec-WebSocket-Key header"),
            )
        }
    };
    let version_ok = request
        .header("sec-websocket-version")
        .map(|v| v.trim() == "13")
        .unwrap_or(false);
    if !version_ok {
        return reject(
            reader.get_mut(),
            400,
            &VaziError::new(
                ErrorCode::ProtocolError,
                "only Sec-WebSocket-Version: 13 is supported",
            ),
        );
    }
    let accept = codec::websocket_accept(&key);
    let head = format!(
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
    );
    reader.get_mut().write_all(head.as_bytes())?;
    reader.get_mut().flush()?;
    shared
        .metrics
        .websocket_connections_total
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    log(
        "info",
        "websocket_connected",
        &format!("identity={} role={}", identity.name, identity.role.as_str()),
    );

    // Outbound queue: control replies, broadcast messages and change
    // events all funnel through this channel; the poll loop below is
    // the only writer (frame atomicity).
    let (out_tx, out_rx) = mpsc::sync_channel::<Vec<u8>>(MAX_WS_OUTBOUND_FRAMES);
    let send_text = |tx: &OutTx, text: String| -> bool {
        tx.try_send(encode_frame(OP_TEXT, text.as_bytes())).is_ok()
    };
    send_text(
        &out_tx,
        Json::obj(vec![
            ("type", Json::str("hello")),
            ("server", Json::str(crate::SERVER_NAME)),
            ("database", Json::str(shared.db().database_name())),
            ("identity", Json::str(identity.name.clone())),
            ("role", Json::str(identity.role.as_str())),
            ("change_seq", Json::u64(shared.db().latest_change_seq())),
            (
                "delivery",
                Json::str("at-least-once with resume token = change seq"),
            ),
        ])
        .to_string_compact(),
    );

    let mut subscriptions: Vec<(u64, String)> = Vec::new(); // (broadcast subscriber id, channel)
    let mut change_pump: Option<std::thread::JoinHandle<()>> = None;
    let mut change_stop: Option<mpsc::Sender<()>> = None;
    let max_message = shared.config.max_request_bytes;
    let mut fragment: Vec<u8> = Vec::new();
    let mut fragment_opcode = OP_TEXT;
    let mut in_fragment = false;

    // Poll loop: drain outbound queue, read available bytes with a
    // short timeout, parse complete frames incrementally.
    let _ = reader
        .get_ref()
        .set_read_timeout(Some(Duration::from_millis(50)));
    // A client that stops reading must not wedge this thread (and
    // grow the outbound queue) forever.
    let _ = reader.get_ref().set_write_timeout(Some(WS_WRITE_TIMEOUT));
    let idle_limit = shared.config.read_timeout();
    // Revocation takes effect on open sockets: revalidate the
    // identity periodically (deleted user / changed role /
    // revoked or expired token closes the connection and its
    // change-feed pump).
    let mut last_identity_check = std::time::Instant::now();
    let mut last_activity = std::time::Instant::now();
    let mut last_ping = std::time::Instant::now();
    let mut parser = FrameParser::default();
    let mut close_after_flush = false;
    let result = (|| -> Result<()> {
        let mut chunk = [0u8; 16 * 1024];
        loop {
            if last_identity_check.elapsed() > Duration::from_secs(5) {
                last_identity_check = std::time::Instant::now();
                if !shared.identity_still_valid(&identity) {
                    let _ = out_tx.try_send(encode_close(
                        1008,
                        "identity is no longer valid (revoked, expired, or role changed)",
                    ));
                    close_after_flush = true;
                }
            }
            // Flush queued outbound frames first.
            loop {
                match out_rx.try_recv() {
                    Ok(frame) => {
                        if reader.get_mut().write_all(&frame).is_err()
                            || reader.get_mut().flush().is_err()
                        {
                            return Ok(());
                        }
                        last_activity = std::time::Instant::now();
                    }
                    Err(mpsc::TryRecvError::Empty) => break,
                    Err(mpsc::TryRecvError::Disconnected) => return Ok(()),
                }
            }
            if close_after_flush {
                break;
            }
            if let Some(limit) = idle_limit {
                if last_activity.elapsed() > limit {
                    break;
                }
                // Keep quiet-but-live subscriptions (change feed on
                // a table with no writes) from hitting the idle
                // limit: protocol ping at half the limit; a live
                // client's pong counts as activity, a dead peer
                // still times out.
                if last_activity.elapsed() > limit / 2 && last_ping.elapsed() > limit / 2 {
                    if reader
                        .get_mut()
                        .write_all(&encode_frame(OP_PING, b"vazi"))
                        .is_err()
                        || reader.get_mut().flush().is_err()
                    {
                        break;
                    }
                    // Do not reset last_activity: only the client's
                    // pong (or any inbound frame) proves liveness.
                    last_ping = std::time::Instant::now();
                }
            }
            match reader.read(&mut chunk) {
                Ok(0) => break, // EOF
                Ok(n) => {
                    last_activity = std::time::Instant::now();
                    parser.buf.extend_from_slice(&chunk[..n]);
                }
                Err(e)
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::TimedOut =>
                {
                    continue;
                }
                Err(_) => break,
            }
            loop {
                let frame = match parser.next_frame(max_message) {
                    Ok(Some(frame)) => frame,
                    Ok(None) => break,
                    Err(e) => {
                        let _ = out_tx.try_send(encode_close(1002, &e.message));
                        close_after_flush = true;
                        break;
                    }
                };
                match frame.opcode {
                    OP_PING => {
                        let _ = out_tx.try_send(encode_frame(OP_PONG, &frame.payload));
                    }
                    OP_PONG => {}
                    OP_CLOSE => {
                        let _ = out_tx.try_send(encode_frame(OP_CLOSE, &frame.payload));
                        close_after_flush = true;
                    }
                    OP_TEXT | OP_BINARY | OP_CONTINUATION => {
                        if frame.opcode != OP_CONTINUATION {
                            if in_fragment {
                                // New data frame while a fragmented
                                // message is incomplete (RFC 6455
                                // §5.4): protocol error, not a
                                // silent fragment replacement.
                                let _ = out_tx.try_send(encode_close(
                                    1002,
                                    "new data frame during fragmented message",
                                ));
                                close_after_flush = true;
                                break;
                            }
                            fragment_opcode = frame.opcode;
                            fragment = frame.payload;
                        } else {
                            fragment.extend_from_slice(&frame.payload);
                        }
                        if fragment.len() > max_message {
                            let _ = out_tx.try_send(encode_close(1009, "message too large"));
                            close_after_flush = true;
                            break;
                        }
                        if !frame.fin {
                            in_fragment = true;
                            continue;
                        }
                        in_fragment = false;
                        let message = std::mem::take(&mut fragment);
                        if fragment_opcode != OP_TEXT {
                            send_error(
                                &out_tx,
                                1012,
                                "binary messages are not supported; send JSON text",
                            );
                            continue;
                        }
                        let text = match String::from_utf8(message) {
                            Ok(text) => text,
                            Err(_) => {
                                send_error(&out_tx, 1012, "text message is not valid UTF-8");
                                continue;
                            }
                        };
                        handle_client_message(
                            shared,
                            &identity,
                            &text,
                            &out_tx,
                            &mut subscriptions,
                            &mut change_pump,
                            &mut change_stop,
                        );
                    }
                    other => {
                        let _ =
                            out_tx.try_send(encode_close(1002, &format!("unknown opcode {other}")));
                        close_after_flush = true;
                    }
                }
                if close_after_flush {
                    break;
                }
            }
        }
        Ok(())
    })();

    // Cleanup: stop change pump, drop broadcast subscriptions.
    if let Some(stop) = change_stop.take() {
        let _ = stop.send(());
    }
    if let Some(pump) = change_pump.take() {
        let _ = pump.join();
    }
    {
        let mut broadcast = shared.broadcast.lock().unwrap();
        broadcast.retain(|(id, _, _)| !subscriptions.iter().any(|(sub_id, _)| sub_id == id));
    }
    drop(out_tx);
    // Final flush of anything queued (e.g. close frame).
    while let Ok(frame) = out_rx.try_recv() {
        let _ = reader.get_mut().write_all(&frame);
    }
    let _ = reader.get_mut().flush();
    reader.get_mut().shutdown_write();
    result
}

fn reject(writer: &mut ConnStream, status: u16, error: &VaziError) -> Result<()> {
    let body = Json::obj(vec![(
        "error",
        Json::obj(vec![
            ("code", Json::u64(error.code.as_u32() as u64)),
            ("message", Json::str(error.message.clone())),
            ("status", Json::u64(status as u64)),
        ]),
    )])
    .to_string_compact();
    let head = format!(
        "HTTP/1.1 {status} Error\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    writer.write_all(head.as_bytes())?;
    writer.write_all(body.as_bytes())?;
    writer.flush()?;
    Ok(())
}

fn send_error(tx: &OutTx, code: u32, message: &str) {
    let _ = tx.try_send(encode_frame(
        OP_TEXT,
        Json::obj(vec![
            ("type", Json::str("error")),
            ("code", Json::u64(code as u64)),
            ("message", Json::str(message)),
        ])
        .to_string_compact()
        .as_bytes(),
    ));
}

#[allow(clippy::too_many_arguments)]
fn handle_client_message(
    shared: &Shared,
    identity: &Identity,
    text: &str,
    out_tx: &OutTx,
    subscriptions: &mut Vec<(u64, String)>,
    change_pump: &mut Option<std::thread::JoinHandle<()>>,
    change_stop: &mut Option<mpsc::Sender<()>>,
) {
    let message = match crate::json::parse(text) {
        Ok(message) => message,
        Err(e) => {
            send_error(out_tx, e.code.as_u32(), &e.message);
            return;
        }
    };
    let msg_type = message.get("type").and_then(|v| v.as_str()).unwrap_or("");
    match msg_type {
        "ping" => {
            let _ = out_tx.try_send(encode_frame(
                OP_TEXT,
                Json::obj(vec![("type", Json::str("pong"))])
                    .to_string_compact()
                    .as_bytes(),
            ));
        }
        "ack" => {
            // Optional acknowledgement; delivery does not depend on it.
            let seq = message.get("seq").and_then(|v| v.as_u64()).unwrap_or(0);
            let _ = out_tx.try_send(encode_frame(
                OP_TEXT,
                Json::obj(vec![("type", Json::str("acked")), ("seq", Json::u64(seq))])
                    .to_string_compact()
                    .as_bytes(),
            ));
        }
        "subscribe" => {
            let channel = message
                .get("channel")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            match channel {
                "changes" => {
                    // Replace any existing change subscription.
                    if let Some(stop) = change_stop.take() {
                        let _ = stop.send(());
                    }
                    if let Some(pump) = change_pump.take() {
                        let _ = pump.join();
                    }
                    let since = message
                        .get("since")
                        .and_then(|v| v.as_u64())
                        .unwrap_or_else(|| shared.db().latest_change_seq());
                    let table = message
                        .get("table")
                        .and_then(|v| v.as_str())
                        .map(|s| s.to_string());
                    let _ = out_tx.try_send(encode_frame(
                        OP_TEXT,
                        Json::obj(vec![
                            ("type", Json::str("subscribed")),
                            ("channel", Json::str("changes")),
                            ("table", table.clone().map(Json::str).unwrap_or(Json::Null)),
                            ("resume_token", Json::u64(since)),
                            ("latest_seq", Json::u64(shared.db().latest_change_seq())),
                        ])
                        .to_string_compact()
                        .as_bytes(),
                    ));
                    let (stop_tx, stop_rx) = mpsc::channel::<()>();
                    let db = shared.db();
                    let tx = out_tx.clone();
                    // Grant filtering, same rule as GET /v1/changes:
                    // restricted users only receive events on
                    // tables/columns they hold SELECT on. The cursor
                    // still advances past filtered events.
                    let subscriber = identity.name.clone();
                    let subscriber_is_admin = identity.role == Role::Admin;
                    *change_pump = Some(std::thread::spawn(move || {
                        let mut cursor = since;
                        loop {
                            if stop_rx.try_recv().is_ok() {
                                break;
                            }
                            let events = match db.try_wait_changes_since(
                                cursor,
                                table.as_deref(),
                                256,
                                Duration::from_millis(250),
                            ) {
                                Ok(events) => events,
                                Err(e) => {
                                    // Corrupt change log: tell the
                                    // client and end the subscription
                                    // instead of silently streaming
                                    // nothing forever.
                                    send_error(&tx, e.code.as_u32(), &e.message);
                                    return;
                                }
                            };
                            if let Some(last) = events.last() {
                                cursor = last.seq;
                            }
                            let events =
                                db.filter_changes_for(&subscriber, subscriber_is_admin, events);
                            for event in events {
                                let payload = Json::obj(vec![
                                    ("type", Json::str("change")),
                                    ("event", change_event_json(&event)),
                                ])
                                .to_string_compact();
                                if tx
                                    .try_send(encode_frame(OP_TEXT, payload.as_bytes()))
                                    .is_err()
                                {
                                    return;
                                }
                            }
                        }
                    }));
                    *change_stop = Some(stop_tx);
                }
                "migrations" | "server" => {
                    // Server events name users/tokens/backups:
                    // admin-only channel.
                    if channel == "server" && identity.role != Role::Admin {
                        send_error(
                            out_tx,
                            ErrorCode::PermissionDenied.as_u32(),
                            "the server channel requires the admin role",
                        );
                        return;
                    }
                    if subscriptions.iter().any(|(_, ch)| ch == channel) {
                        send_error(out_tx, 1001, &format!("already subscribed to {channel:?}"));
                        return;
                    }
                    if subscriptions.len() >= MAX_WS_SUBSCRIPTIONS {
                        send_error(
                            out_tx,
                            ErrorCode::RateLimited.as_u32(),
                            "too many subscriptions on this connection",
                        );
                        return;
                    }
                    let id = shared
                        .next_subscriber
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let (tx, rx) = mpsc::sync_channel::<String>(MAX_WS_BROADCAST_FRAMES);
                    shared
                        .broadcast
                        .lock()
                        .unwrap()
                        .push((id, channel.to_string(), tx));
                    subscriptions.push((id, channel.to_string()));
                    // Forward broadcast messages into the outbound queue.
                    let out = out_tx.clone();
                    std::thread::spawn(move || {
                        while let Ok(text) = rx.recv() {
                            if out
                                .try_send(encode_frame(OP_TEXT, text.as_bytes()))
                                .is_err()
                            {
                                break;
                            }
                        }
                    });
                    let _ = out_tx.try_send(encode_frame(
                        OP_TEXT,
                        Json::obj(vec![
                            ("type", Json::str("subscribed")),
                            ("channel", Json::str(channel)),
                        ])
                        .to_string_compact()
                        .as_bytes(),
                    ));
                    if channel == "migrations" {
                        // Current snapshot so late subscribers see state.
                        for migration in shared.db().migrations() {
                            let payload = Json::obj(vec![
                                ("type", Json::str("migration")),
                                ("migration", migration_json(&migration)),
                            ])
                            .to_string_compact();
                            let _ = out_tx.try_send(encode_frame(OP_TEXT, payload.as_bytes()));
                        }
                    }
                }
                other => send_error(
                    out_tx,
                    1001,
                    &format!("unknown channel {other:?} (changes|migrations|server)"),
                ),
            }
        }
        "unsubscribe" => {
            let channel = message
                .get("channel")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            if channel == "changes" {
                if let Some(stop) = change_stop.take() {
                    let _ = stop.send(());
                }
                if let Some(pump) = change_pump.take() {
                    let _ = pump.join();
                }
            } else {
                let mut broadcast = shared.broadcast.lock().unwrap();
                broadcast.retain(|(id, ch, _)| {
                    !(ch == channel && subscriptions.iter().any(|(sub_id, _)| sub_id == id))
                });
                subscriptions.retain(|(_, ch)| ch != channel);
            }
            let _ = out_tx.try_send(encode_frame(
                OP_TEXT,
                Json::obj(vec![
                    ("type", Json::str("unsubscribed")),
                    ("channel", Json::str(channel)),
                ])
                .to_string_compact()
                .as_bytes(),
            ));
        }
        other => send_error(
            out_tx,
            1001,
            &format!("unknown message type {other:?} (subscribe|unsubscribe|ack|ping)"),
        ),
    }
}

// ---------------------------------------------------------------------------
// RFC 6455 framing
// ---------------------------------------------------------------------------

pub struct Frame {
    pub fin: bool,
    pub opcode: u8,
    pub payload: Vec<u8>,
}

/// True when an `Origin` header value names the same host as the
/// `Host` header (scheme ignored; default ports normalised only
/// by exact host:port comparison after stripping the scheme).
/// Anything unparsable, or a missing Host, fails closed.
pub(crate) fn origin_matches_host(origin: &str, host: Option<&str>) -> bool {
    let Some(host) = host.map(str::trim).filter(|h| !h.is_empty()) else {
        return false;
    };
    let origin = origin.trim();
    let authority = match origin.split_once("://") {
        Some((scheme, rest))
            if scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https") =>
        {
            rest
        }
        _ => return false,
    };
    // Authority ends at the first path/query/fragment delimiter;
    // userinfo in an Origin is never legitimate.
    let authority = authority.split(['/', '?', '#']).next().unwrap_or("").trim();
    !authority.is_empty() && !authority.contains('@') && authority.eq_ignore_ascii_case(host)
}

/// Incremental RFC 6455 frame parser. Client frames MUST be masked
/// (§5.3); unmasked frames are a protocol error. `next_frame` returns
/// Ok(None) when more bytes are needed.
#[derive(Default)]
pub struct FrameParser {
    pub buf: Vec<u8>,
}

impl FrameParser {
    pub fn next_frame(&mut self, max_payload: usize) -> Result<Option<Frame>> {
        if self.buf.len() < 2 {
            return Ok(None);
        }
        let fin = self.buf[0] & 0x80 != 0;
        if self.buf[0] & 0x70 != 0 {
            return Err(VaziError::new(
                ErrorCode::ProtocolError,
                "RSV bits set but no extension negotiated",
            ));
        }
        let opcode = self.buf[0] & 0x0F;
        let masked = self.buf[1] & 0x80 != 0;
        if !masked {
            return Err(VaziError::new(
                ErrorCode::ProtocolError,
                "client WebSocket frames must be masked",
            ));
        }
        let mut pos = 2usize;
        let mut len = (self.buf[1] & 0x7F) as u64;
        if len == 126 {
            if self.buf.len() < pos + 2 {
                return Ok(None);
            }
            len = u16::from_be_bytes(self.buf[pos..pos + 2].try_into().unwrap()) as u64;
            pos += 2;
        } else if len == 127 {
            if self.buf.len() < pos + 8 {
                return Ok(None);
            }
            len = u64::from_be_bytes(self.buf[pos..pos + 8].try_into().unwrap());
            pos += 8;
        }
        if len > max_payload as u64 {
            return Err(VaziError::new(
                ErrorCode::PayloadTooLarge,
                format!("WebSocket frame exceeds limit of {max_payload} bytes"),
            ));
        }
        // Control frames (close/ping/pong) must not be fragmented
        // and carry at most 125 bytes (RFC 6455 §5.5): a giant
        // "ping" is not a heartbeat, it is a buffer/reflection
        // vector.
        if opcode >= 0x8 && (!fin || len > 125) {
            return Err(VaziError::new(
                ErrorCode::ProtocolError,
                "WebSocket control frames must be unfragmented and <= 125 bytes",
            ));
        }
        if self.buf.len() < pos + 4 + len as usize {
            return Ok(None);
        }
        let mask: [u8; 4] = self.buf[pos..pos + 4].try_into().unwrap();
        pos += 4;
        let mut payload = self.buf[pos..pos + len as usize].to_vec();
        for (i, byte) in payload.iter_mut().enumerate() {
            *byte ^= mask[i % 4];
        }
        self.buf.drain(..pos + len as usize);
        Ok(Some(Frame {
            fin,
            opcode,
            payload,
        }))
    }
}

/// Encode a server frame (never masked).
pub fn encode_frame(opcode: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(payload.len() + 10);
    out.push(0x80 | opcode);
    if payload.len() < 126 {
        out.push(payload.len() as u8);
    } else if payload.len() <= u16::MAX as usize {
        out.push(126);
        out.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    } else {
        out.push(127);
        out.extend_from_slice(&(payload.len() as u64).to_be_bytes());
    }
    out.extend_from_slice(payload);
    out
}

fn encode_close(code: u16, reason: &str) -> Vec<u8> {
    let mut payload = code.to_be_bytes().to_vec();
    payload.extend_from_slice(reason.as_bytes());
    payload.truncate(125);
    encode_frame(OP_CLOSE, &payload)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn origin_must_match_host() {
        assert!(origin_matches_host(
            "http://127.0.0.1:7655",
            Some("127.0.0.1:7655")
        ));
        assert!(origin_matches_host(
            "https://Example.COM",
            Some("example.com")
        ));
        assert!(!origin_matches_host(
            "http://evil.example",
            Some("127.0.0.1:7655")
        ));
        assert!(!origin_matches_host(
            "http://127.0.0.1:7655@evil.example",
            Some("127.0.0.1:7655")
        ));
        assert!(!origin_matches_host("null", Some("127.0.0.1:7655")));
        assert!(!origin_matches_host("http://127.0.0.1:7655", None));
    }

    fn masked_frame(opcode: u8, fin: bool, payload: &[u8]) -> Vec<u8> {
        let mut out = vec![(if fin { 0x80 } else { 0 }) | opcode];
        if payload.len() < 126 {
            out.push(0x80 | payload.len() as u8);
        } else {
            out.push(0x80 | 126);
            out.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        }
        out.extend_from_slice(&[1, 2, 3, 4]);
        out.extend(
            payload
                .iter()
                .enumerate()
                .map(|(i, b)| b ^ [1, 2, 3, 4][i % 4]),
        );
        out
    }

    #[test]
    fn control_frames_are_bounded() {
        // Oversized ping and fragmented ping are protocol errors.
        let mut parser = FrameParser {
            buf: masked_frame(OP_PING, true, &[0u8; 200]),
        };
        assert!(parser.next_frame(1024 * 1024).is_err());
        let mut parser = FrameParser {
            buf: masked_frame(OP_PING, false, b"hi"),
        };
        assert!(parser.next_frame(1024 * 1024).is_err());
        // A normal ping still parses.
        let mut parser = FrameParser {
            buf: masked_frame(OP_PING, true, b"hi"),
        };
        let frame = parser.next_frame(1024).unwrap().unwrap();
        assert_eq!(frame.payload, b"hi");
    }

    #[test]
    fn encode_frame_lengths() {
        assert_eq!(encode_frame(OP_TEXT, b"hi"), vec![0x81, 2, b'h', b'i']);
        let medium = encode_frame(OP_TEXT, &[0u8; 200]);
        assert_eq!(&medium[..4], &[0x81, 126, 0, 200]);
        let large = encode_frame(OP_TEXT, &[0u8; 70_000]);
        assert_eq!(large[1], 127);
        assert_eq!(u64::from_be_bytes(large[2..10].try_into().unwrap()), 70_000);
    }
}
