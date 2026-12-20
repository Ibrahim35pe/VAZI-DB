//! Phase C WebSocket change-feed client for the Rust SDK (RFC 6455,
//! own implementation mirroring the server's). Plain `ws://` only for
//! now — for `wss://` use the REST poll client with TLS, or terminate
//! TLS at a proxy; this limitation is stated, not hidden.
//!
//! ```no_run
//! use vazi_rs::ws::ChangeFeedClient;
//! let mut feed = ChangeFeedClient::connect("127.0.0.1", 7655, "vazi_token").unwrap();
//! feed.subscribe_changes(Some("items"), None).unwrap();
//! let event = feed.next_event(std::time::Duration::from_secs(5)).unwrap();
//! println!("{:?}", event);
//! ```
//!
//! Delivery is at-least-once with resume: pass `since` = last seq you
//! processed to replay anything missed (see server ws docs).

use crate::rest::{parse_json, ChangeEvent, Json};
use crate::Result;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::time::Duration;
use vazi_core::{ErrorCode, VaziError};

pub struct ChangeFeedClient {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
    buffer: Vec<Json>,
}

impl ChangeFeedClient {
    /// Connect and perform the upgrade handshake, verifying the
    /// server's Sec-WebSocket-Accept. Auth is a Bearer token header
    /// (never in the URL).
    pub fn connect(host: &str, port: u16, token: &str) -> Result<Self> {
        let stream = TcpStream::connect((host, port))?;
        stream.set_read_timeout(Some(Duration::from_secs(10)))?;
        let mut writer = stream.try_clone()?;
        let mut reader = BufReader::new(stream);
        // Fixed key is fine for a client nonce here? No — generate one.
        let key_bytes: [u8; 16] = {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0);
            let mut state = (nanos as u64) ^ ((std::process::id() as u64) << 32) ^ 0x9E37_79B9;
            let mut out = [0u8; 16];
            for chunk in out.chunks_mut(8) {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                chunk.copy_from_slice(&state.to_le_bytes()[..chunk.len()]);
            }
            out
        };
        let key = base64_encode(&key_bytes);
        let request = format!(
            "GET /v1/ws HTTP/1.1\r\nHost: {host}:{port}\r\nUpgrade: websocket\r\n\
             Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\n\
             Sec-WebSocket-Version: 13\r\nAuthorization: Bearer {token}\r\n\r\n"
        );
        writer.write_all(request.as_bytes())?;
        // Read response head.
        let mut head = String::new();
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line)? == 0 {
                return Err(VaziError::new(
                    ErrorCode::ProtocolError,
                    "websocket handshake: connection closed",
                ));
            }
            head.push_str(&line);
            if head.ends_with("\r\n\r\n") {
                break;
            }
            if head.len() > 16_384 {
                return Err(VaziError::new(
                    ErrorCode::ProtocolError,
                    "websocket handshake: response head too large",
                ));
            }
        }
        if !head.starts_with("HTTP/1.1 101") {
            let status = head.lines().next().unwrap_or("").to_string();
            return Err(VaziError::new(
                ErrorCode::ProtocolError,
                format!("websocket handshake rejected: {status}"),
            ));
        }
        let expected = websocket_accept(&key);
        let accept_ok = head.lines().any(|line| {
            line.to_ascii_lowercase()
                .starts_with("sec-websocket-accept:")
                && line.split(':').nth(1).map(|v| v.trim()) == Some(expected.as_str())
        });
        if !accept_ok {
            return Err(VaziError::new(
                ErrorCode::ProtocolError,
                "websocket handshake: bad Sec-WebSocket-Accept",
            ));
        }
        Ok(Self {
            reader,
            writer,
            buffer: Vec::new(),
        })
    }

    /// Subscribe to the change feed (optionally one table, resuming
    /// after `since`). Waits for the server's `subscribed` reply and
    /// returns its resume token.
    pub fn subscribe_changes(&mut self, table: Option<&str>, since: Option<u64>) -> Result<u64> {
        let mut fields = vec![
            ("type", Json::str("subscribe")),
            ("channel", Json::str("changes")),
        ];
        if let Some(table) = table {
            fields.push(("table", Json::str(table)));
        }
        if let Some(since) = since {
            fields.push(("since", Json::u64(since)));
        }
        self.send_text(&Json::object(fields).to_string_compact())?;
        loop {
            let message = self.next_message(Duration::from_secs(10))?.ok_or_else(|| {
                VaziError::new(ErrorCode::ProtocolError, "no subscribed reply from server")
            })?;
            match message.get("type").and_then(|t| t.as_str()) {
                Some("subscribed") => {
                    return Ok(message
                        .get("resume_token")
                        .and_then(|v| v.as_u64())
                        .unwrap_or(0));
                }
                Some("error") => {
                    return Err(VaziError::new(
                        ErrorCode::ProtocolError,
                        format!("subscribe rejected: {}", message.to_string_compact()),
                    ));
                }
                // A change raced ahead of the reply: buffer it.
                _ => self.buffer.push(message),
            }
        }
    }

    /// Next change event, waiting up to `timeout`. `Ok(None)` on
    /// timeout. Non-change messages (pong etc.) are skipped.
    pub fn next_event(&mut self, timeout: Duration) -> Result<Option<ChangeEvent>> {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if let Some(pos) = self
                .buffer
                .iter()
                .position(|m| m.get("type").and_then(|t| t.as_str()) == Some("change"))
            {
                let message = self.buffer.remove(pos);
                return Ok(Some(change_event_from_json(&message)));
            }
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                return Ok(None);
            }
            match self.next_message(remaining)? {
                Some(message) => {
                    if message.get("type").and_then(|t| t.as_str()) == Some("change") {
                        return Ok(Some(change_event_from_json(&message)));
                    }
                    if message.get("type").and_then(|t| t.as_str()) == Some("error") {
                        return Err(VaziError::new(
                            ErrorCode::ProtocolError,
                            format!("change feed error: {}", message.to_string_compact()),
                        ));
                    }
                    // pong / migration / server notices: skip.
                }
                None => return Ok(None),
            }
        }
    }

    pub fn ping(&mut self) -> Result<()> {
        self.send_text(r#"{"type":"ping"}"#)
    }

    pub fn close(&mut self) -> Result<()> {
        self.send_frame(0x8, &[])
    }

    fn send_text(&mut self, text: &str) -> Result<()> {
        self.send_frame(0x1, text.as_bytes())
    }

    fn send_frame(&mut self, opcode: u8, payload: &[u8]) -> Result<()> {
        // Client frames must be masked (RFC 6455 §5.3).
        let mask: [u8; 4] = {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos() as u64)
                .unwrap_or(0x1234_5678);
            (nanos ^ (nanos >> 32)).to_le_bytes()[..4]
                .try_into()
                .unwrap()
        };
        let mut frame = vec![0x80 | opcode];
        if payload.len() < 126 {
            frame.push(0x80 | payload.len() as u8);
        } else if payload.len() <= u16::MAX as usize {
            frame.push(0x80 | 126);
            frame.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        } else {
            frame.push(0x80 | 127);
            frame.extend_from_slice(&(payload.len() as u64).to_be_bytes());
        }
        frame.extend_from_slice(&mask);
        frame.extend(payload.iter().enumerate().map(|(i, b)| b ^ mask[i % 4]));
        self.writer.write_all(&frame)?;
        self.writer.flush()?;
        Ok(())
    }

    /// Read one complete text message (reassembling fragments,
    /// answering pings). Ok(None) on read timeout.
    fn next_message(&mut self, timeout: Duration) -> Result<Option<Json>> {
        self.reader
            .get_ref()
            .set_read_timeout(Some(timeout.max(Duration::from_millis(1))))?;
        let mut assembled: Vec<u8> = Vec::new();
        loop {
            let mut head = [0u8; 2];
            match self.reader.read_exact(&mut head) {
                Ok(()) => {}
                Err(e)
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::TimedOut =>
                {
                    return Ok(None);
                }
                Err(e) => return Err(e.into()),
            }
            let fin = head[0] & 0x80 != 0;
            let opcode = head[0] & 0x0F;
            let masked = head[1] & 0x80 != 0;
            let mut len = (head[1] & 0x7F) as u64;
            if len == 126 {
                let mut buf = [0u8; 2];
                self.reader.read_exact(&mut buf)?;
                len = u16::from_be_bytes(buf) as u64;
            } else if len == 127 {
                let mut buf = [0u8; 8];
                self.reader.read_exact(&mut buf)?;
                len = u64::from_be_bytes(buf);
            }
            if len > 160 * 1024 * 1024 {
                return Err(VaziError::new(
                    ErrorCode::ProtocolError,
                    "websocket frame too large",
                ));
            }
            let mut mask = [0u8; 4];
            if masked {
                self.reader.read_exact(&mut mask)?;
            }
            let mut payload = vec![0u8; len as usize];
            self.reader.read_exact(&mut payload)?;
            if masked {
                for (i, b) in payload.iter_mut().enumerate() {
                    *b ^= mask[i % 4];
                }
            }
            match opcode {
                0x8 => {
                    return Err(VaziError::new(
                        ErrorCode::ProtocolError,
                        "websocket closed by server",
                    ));
                }
                0x9 => {
                    self.send_frame(0xA, &payload)?;
                }
                0xA => {}
                0x0..=0x2 => {
                    assembled.extend_from_slice(&payload);
                    if fin {
                        let text = String::from_utf8_lossy(&assembled).into_owned();
                        return Ok(Some(parse_json(&text)?));
                    }
                }
                _ => {}
            }
        }
    }
}

fn change_event_from_json(message: &Json) -> ChangeEvent {
    // Server shape: {"type":"change","event":{...}} or flat fields;
    // accept both.
    let event = message.get("event").unwrap_or(message);
    ChangeEvent {
        seq: event.get("seq").and_then(|v| v.as_u64()).unwrap_or(0),
        commit_seq: event
            .get("commit_seq")
            .and_then(|v| v.as_u64())
            .unwrap_or(0),
        table: event
            .get("table")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string(),
        op: event
            .get("op")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string(),
        row_id: event.get("row_id").and_then(|v| v.as_u64()).unwrap_or(0),
        pk: event.get("pk").cloned(),
        revision: event.get("revision").and_then(|v| v.as_u64()),
        row: event.get("row").cloned().unwrap_or(Json::Null),
    }
}

fn websocket_accept(key: &str) -> String {
    let mut data = key.as_bytes().to_vec();
    data.extend_from_slice(b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
    base64_encode(&sha1(&data))
}

pub(crate) fn base64_encode(data: &[u8]) -> String {
    const TABLE: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in data.chunks(3) {
        let b = [
            chunk[0] as u32,
            *chunk.get(1).unwrap_or(&0) as u32,
            *chunk.get(2).unwrap_or(&0) as u32,
        ];
        let n = (b[0] << 16) | (b[1] << 8) | b[2];
        out.push(TABLE[(n >> 18) as usize & 63] as char);
        out.push(TABLE[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            TABLE[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

/// SHA-1 (FIPS 180-1) — handshake accept-key only, not for security.
fn sha1(data: &[u8]) -> [u8; 20] {
    let mut h: [u32; 5] = [0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0];
    let bit_len = (data.len() as u64) * 8;
    let mut msg = data.to_vec();
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());
    for block in msg.as_chunks::<64>().0 {
        let mut w = [0u32; 80];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                block[i * 4],
                block[i * 4 + 1],
                block[i * 4 + 2],
                block[i * 4 + 3],
            ]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let (mut a, mut b, mut c, mut d, mut e) = (h[0], h[1], h[2], h[3], h[4]);
        for (i, &word) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A827999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9EBA1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDC),
                _ => (b ^ c ^ d, 0xCA62C1D6),
            };
            let tmp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(word);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = tmp;
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
    }
    let mut out = [0u8; 20];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accept_key_rfc6455_vector() {
        assert_eq!(
            websocket_accept("dGhlIHNhbXBsZSBub25jZQ=="),
            "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
        );
    }
}
