//! VZP/1 — VAZI's native wire protocol (Phase 8).
//!
//! Full specification: `docs/VZP_PROTOCOL.md`. Summary: length-framed
//! binary messages over TCP. Frame = magic `EVP1` | version u8 |
//! type u8 | flags u8 | reserved u8 | payload_len u32 BE | payload |
//! crc32 u32 BE (over header+payload). Payload primitives are big-endian;
//! strings/bytes are u32-length-prefixed; typed values use the Phase-0
//! versioned value encoding (version byte + tag + little-endian body),
//! length-prefixed so unknown tags fail cleanly.
//!
//! Strict validation: bad magic/version/type, oversized frames, CRC
//! mismatch, truncated or trailing payload bytes are all protocol
//! errors (code 1012) and the connection is closed.

pub mod crypto;

use std::io::{Read, Write};
use vazi_core::{crc32, Crc32, ErrorCode, Result, VaziError};
use vazi_types::Value;

pub const MAGIC: [u8; 4] = *b"EVP1";
pub const PROTOCOL_VERSION: u16 = 1;
pub const MIN_SUPPORTED_VERSION: u16 = 1;
pub const MAX_SUPPORTED_VERSION: u16 = 1;
/// Default maximum payload size (160 MiB): a 128 MiB `BINARY` media
/// value as a parameter or in a result row fits out of the box, with
/// headroom for the statement/row framing. Configurable per
/// server/client (`max_frame` / `VAZI_MAX_FRAME`); lower it on
/// untrusted networks — a frame is materialised in RAM.
pub const DEFAULT_MAX_FRAME: usize = 160 * 1024 * 1024;
/// Hard cap no configuration may exceed: a hard-cap 1 GiB record
/// plus framing headroom.
pub const HARD_MAX_FRAME: usize = 1024 * 1024 * 1024 + 16 * 1024 * 1024;
const HEADER_LEN: usize = 12;
const CRC_LEN: usize = 4;

pub fn protocol_error(message: impl Into<String>) -> VaziError {
    VaziError::new(ErrorCode::ProtocolError, message)
}

/// Message type codes. Client->server 1..=63, server->client 101..=163.
pub mod msg {
    pub const HELLO: u8 = 1;
    pub const AUTH: u8 = 2;
    pub const QUERY: u8 = 3;
    pub const PREPARE: u8 = 4;
    pub const EXECUTE: u8 = 5;
    pub const BEGIN: u8 = 6;
    pub const COMMIT: u8 = 7;
    pub const ROLLBACK: u8 = 8;
    pub const PING: u8 = 9;
    pub const BYE: u8 = 10;
    pub const CLOSE_PREPARED: u8 = 11;

    pub const HELLO_OK: u8 = 101;
    pub const AUTH_OK: u8 = 102;
    pub const RESULT_BEGIN: u8 = 103;
    pub const ROW_BATCH: u8 = 104;
    pub const RESULT_END: u8 = 105;
    pub const PREPARED: u8 = 106;
    pub const OK: u8 = 107;
    pub const PONG: u8 = 108;
    pub const ERROR: u8 = 109;
    pub const BYE_OK: u8 = 110;
}

#[derive(Debug, Clone, PartialEq)]
pub struct Frame {
    pub msg_type: u8,
    pub flags: u8,
    pub payload: Vec<u8>,
}

pub fn encode_frame(msg_type: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(HEADER_LEN + payload.len() + CRC_LEN);
    out.extend_from_slice(&MAGIC);
    out.push(PROTOCOL_VERSION as u8);
    out.push(msg_type);
    out.push(0); // flags
    out.push(0); // reserved
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(payload);
    let crc = crc32(&out);
    out.extend_from_slice(&crc.to_be_bytes());
    out
}

pub fn write_frame<W: Write>(w: &mut W, msg_type: u8, payload: &[u8]) -> Result<()> {
    // Header, payload and CRC written in parts: sending a 128 MiB
    // media row must not first copy it into a whole-frame buffer.
    let mut header = [0u8; HEADER_LEN];
    header[0..4].copy_from_slice(&MAGIC);
    header[4] = PROTOCOL_VERSION as u8;
    header[5] = msg_type;
    header[8..12].copy_from_slice(&(payload.len() as u32).to_be_bytes());
    let mut crc = Crc32::new();
    crc.update(&header);
    crc.update(payload);
    w.write_all(&header)?;
    w.write_all(payload)?;
    w.write_all(&crc.finish().to_be_bytes())?;
    w.flush()?;
    Ok(())
}

/// Read one frame. `Ok(None)` = clean EOF before any byte. Any partial
/// frame, bad magic/version, oversized length or CRC mismatch is a
/// protocol error; the caller must close the connection.
pub fn read_frame<R: Read>(r: &mut R, max_frame: usize) -> Result<Option<Frame>> {
    let max_frame = max_frame.min(HARD_MAX_FRAME);
    let mut header = [0u8; HEADER_LEN];
    if !read_exact_or_eof(r, &mut header)? {
        return Ok(None);
    }
    if header[0..4] != MAGIC {
        return Err(protocol_error("bad frame magic (not VZP/1)"));
    }
    if header[4] != PROTOCOL_VERSION as u8 {
        return Err(VaziError::new(
            ErrorCode::UnsupportedVersion,
            format!(
                "unsupported VZP frame version {} (this implementation speaks {})",
                header[4], PROTOCOL_VERSION
            ),
        ));
    }
    let msg_type = header[5];
    let flags = header[6];
    if header[7] != 0 {
        return Err(protocol_error("reserved frame byte must be 0"));
    }
    let len = u32::from_be_bytes(header[8..12].try_into().unwrap()) as usize;
    if len > max_frame {
        return Err(protocol_error(format!(
            "frame payload {len} bytes exceeds max_frame {max_frame}"
        )));
    }
    // Grow with bytes actually received: the announced length is
    // unauthenticated, so it must not force a full-size allocation
    // up front (a max_frame announcement costs 64 KiB until data
    // actually arrives).
    let mut payload = Vec::with_capacity(len.min(64 * 1024));
    let mut chunk = [0u8; 64 * 1024];
    while payload.len() < len {
        let want = (len - payload.len()).min(chunk.len());
        match r.read(&mut chunk[..want]) {
            Ok(0) => return Err(protocol_error("truncated frame payload: connection closed")),
            Ok(n) => payload.extend_from_slice(&chunk[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(protocol_error(format!("truncated frame payload: {e}"))),
        }
    }
    let mut crc_bytes = [0u8; CRC_LEN];
    r.read_exact(&mut crc_bytes)
        .map_err(|e| protocol_error(format!("truncated frame checksum: {e}")))?;
    let mut crc = Crc32::new();
    crc.update(&header);
    crc.update(&payload);
    if crc.finish() != u32::from_be_bytes(crc_bytes) {
        return Err(protocol_error("frame CRC32 mismatch"));
    }
    Ok(Some(Frame {
        msg_type,
        flags,
        payload,
    }))
}

fn read_exact_or_eof<R: Read>(r: &mut R, buf: &mut [u8]) -> Result<bool> {
    let mut filled = 0;
    while filled < buf.len() {
        match r.read(&mut buf[filled..]) {
            Ok(0) => {
                if filled == 0 {
                    return Ok(false);
                }
                return Err(protocol_error("truncated frame header"));
            }
            Ok(n) => filled += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(VaziError::from(e)),
        }
    }
    Ok(true)
}

// ---------------------------------------------------------------------------
// Payload writer/reader (big-endian primitives).
// ---------------------------------------------------------------------------

#[derive(Default)]
pub struct Writer {
    pub buf: Vec<u8>,
}

impl Writer {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn u8(&mut self, v: u8) -> &mut Self {
        self.buf.push(v);
        self
    }
    pub fn bool(&mut self, v: bool) -> &mut Self {
        self.u8(u8::from(v))
    }
    pub fn u16(&mut self, v: u16) -> &mut Self {
        self.buf.extend_from_slice(&v.to_be_bytes());
        self
    }
    pub fn u32(&mut self, v: u32) -> &mut Self {
        self.buf.extend_from_slice(&v.to_be_bytes());
        self
    }
    pub fn u64(&mut self, v: u64) -> &mut Self {
        self.buf.extend_from_slice(&v.to_be_bytes());
        self
    }
    pub fn i64(&mut self, v: i64) -> &mut Self {
        self.buf.extend_from_slice(&v.to_be_bytes());
        self
    }
    pub fn bytes(&mut self, b: &[u8]) -> &mut Self {
        self.u32(b.len() as u32);
        self.buf.extend_from_slice(b);
        self
    }
    pub fn string(&mut self, s: &str) -> &mut Self {
        self.bytes(s.as_bytes())
    }
    pub fn opt_u64(&mut self, v: Option<u64>) -> &mut Self {
        match v {
            Some(v) => {
                self.bool(true);
                self.u64(v)
            }
            None => self.bool(false),
        }
    }
    /// Typed value: u32 length + Phase-0 versioned value encoding.
    pub fn value(&mut self, v: &Value) -> &mut Self {
        self.bytes(&vazi_types::encode_value(v))
    }
    pub fn values(&mut self, vs: &[Value]) -> &mut Self {
        self.u32(vs.len() as u32);
        for v in vs {
            self.value(v);
        }
        self
    }
}

pub struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.pos + n > self.buf.len() {
            return Err(protocol_error("truncated message payload"));
        }
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }
    pub fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    pub fn bool(&mut self) -> Result<bool> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            other => Err(protocol_error(format!("invalid bool byte {other}"))),
        }
    }
    pub fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_be_bytes(self.take(2)?.try_into().unwrap()))
    }
    pub fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }
    pub fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }
    pub fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }
    pub fn bytes(&mut self) -> Result<&'a [u8]> {
        let len = self.u32()? as usize;
        self.take(len)
    }
    pub fn string(&mut self) -> Result<String> {
        String::from_utf8(self.bytes()?.to_vec())
            .map_err(|_| protocol_error("invalid UTF-8 in message string"))
    }
    pub fn opt_u64(&mut self) -> Result<Option<u64>> {
        if self.bool()? {
            Ok(Some(self.u64()?))
        } else {
            Ok(None)
        }
    }
    pub fn value(&mut self) -> Result<Value> {
        vazi_types::decode_value(self.bytes()?)
    }
    pub fn values(&mut self) -> Result<Vec<Value>> {
        let n = self.u32()? as usize;
        if n > 100_000 {
            return Err(protocol_error(format!("unreasonable value count {n}")));
        }
        (0..n).map(|_| self.value()).collect()
    }
    /// Strict: a well-formed payload is consumed exactly.
    pub fn finish(self) -> Result<()> {
        if self.pos != self.buf.len() {
            return Err(protocol_error("trailing bytes in message payload"));
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Roles
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Admin,
    ReadWrite,
    ReadOnly,
}

impl Role {
    pub fn as_str(self) -> &'static str {
        match self {
            Role::Admin => "admin",
            Role::ReadWrite => "readwrite",
            Role::ReadOnly => "readonly",
        }
    }
    pub fn parse(s: &str) -> Result<Role> {
        match s {
            "admin" => Ok(Role::Admin),
            "readwrite" => Ok(Role::ReadWrite),
            "readonly" => Ok(Role::ReadOnly),
            other => Err(VaziError::invalid(format!(
                "unknown role {other:?} (expected admin|readwrite|readonly)"
            ))),
        }
    }
    pub fn code(self) -> u8 {
        match self {
            Role::Admin => 1,
            Role::ReadWrite => 2,
            Role::ReadOnly => 3,
        }
    }
    pub fn from_code(code: u8) -> Result<Role> {
        match code {
            1 => Ok(Role::Admin),
            2 => Ok(Role::ReadWrite),
            3 => Ok(Role::ReadOnly),
            other => Err(protocol_error(format!("unknown role code {other}"))),
        }
    }
}

// ---------------------------------------------------------------------------
// Messages
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub struct Hello {
    pub min_version: u16,
    pub max_version: u16,
    /// Database name; empty = server's configured database.
    pub database: String,
    /// Schema revision pin; None = active head at session creation.
    pub schema_revision: Option<u64>,
    pub client_name: String,
    pub client_version: String,
    pub allow_retired: bool,
}

impl Hello {
    pub fn encode(&self) -> Vec<u8> {
        let mut w = Writer::new();
        w.u16(self.min_version)
            .u16(self.max_version)
            .string(&self.database)
            .opt_u64(self.schema_revision)
            .string(&self.client_name)
            .string(&self.client_version)
            .bool(self.allow_retired);
        w.buf
    }
    pub fn decode(payload: &[u8]) -> Result<Hello> {
        let mut r = Reader::new(payload);
        let hello = Hello {
            min_version: r.u16()?,
            max_version: r.u16()?,
            database: r.string()?,
            schema_revision: r.opt_u64()?,
            client_name: r.string()?,
            client_version: r.string()?,
            allow_retired: r.bool()?,
        };
        r.finish()?;
        Ok(hello)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct HelloOk {
    pub negotiated_version: u16,
    pub server_name: String,
    pub server_version: String,
    pub database: String,
    pub active_revision: Option<u64>,
    pub auth_required: bool,
    pub max_frame: u32,
    /// Present only when auth is not required (session already created).
    pub pinned_revision: Option<u64>,
    pub lease_id: Option<u64>,
    pub role: Option<Role>,
}

impl HelloOk {
    pub fn encode(&self) -> Vec<u8> {
        let mut w = Writer::new();
        w.u16(self.negotiated_version)
            .string(&self.server_name)
            .string(&self.server_version)
            .string(&self.database)
            .opt_u64(self.active_revision)
            .bool(self.auth_required)
            .u32(self.max_frame)
            .opt_u64(self.pinned_revision)
            .opt_u64(self.lease_id)
            .u8(self.role.map_or(0, Role::code));
        w.buf
    }
    pub fn decode(payload: &[u8]) -> Result<HelloOk> {
        let mut r = Reader::new(payload);
        let out = HelloOk {
            negotiated_version: r.u16()?,
            server_name: r.string()?,
            server_version: r.string()?,
            database: r.string()?,
            active_revision: r.opt_u64()?,
            auth_required: r.bool()?,
            max_frame: r.u32()?,
            pinned_revision: r.opt_u64()?,
            lease_id: r.opt_u64()?,
            role: match r.u8()? {
                0 => None,
                code => Some(Role::from_code(code)?),
            },
        };
        r.finish()?;
        Ok(out)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct AuthOk {
    pub username: String,
    pub role: Role,
    pub pinned_revision: Option<u64>,
    pub lease_id: Option<u64>,
}

impl AuthOk {
    pub fn encode(&self) -> Vec<u8> {
        let mut w = Writer::new();
        w.string(&self.username)
            .u8(self.role.code())
            .opt_u64(self.pinned_revision)
            .opt_u64(self.lease_id);
        w.buf
    }
    pub fn decode(payload: &[u8]) -> Result<AuthOk> {
        let mut r = Reader::new(payload);
        let out = AuthOk {
            username: r.string()?,
            role: Role::from_code(r.u8()?)?,
            pinned_revision: r.opt_u64()?,
            lease_id: r.opt_u64()?,
        };
        r.finish()?;
        Ok(out)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ErrorMessage {
    pub code: u32,
    pub message: String,
    /// Fatal errors close the connection after this frame.
    pub fatal: bool,
}

impl ErrorMessage {
    pub fn encode(&self) -> Vec<u8> {
        let mut w = Writer::new();
        w.u32(self.code).string(&self.message).bool(self.fatal);
        w.buf
    }
    pub fn decode(payload: &[u8]) -> Result<ErrorMessage> {
        let mut r = Reader::new(payload);
        let out = ErrorMessage {
            code: r.u32()?,
            message: r.string()?,
            fatal: r.bool()?,
        };
        r.finish()?;
        Ok(out)
    }
}

/// Hard cap on statement parameters (the PG wire Bind count is an
/// i16; anything above this can never be bound). `count_parameters`
/// saturates at `MAX_PARAMETERS + 1` so callers can reject over-cap
/// statements instead of allocating per-parameter vectors sized by
/// an attacker-chosen `$n`.
pub const MAX_PARAMETERS: usize = 65_535;

/// Count `?` / `$n` placeholders outside string literals (for PREPARE).
/// Returns the highest parameter index (positional `?` count, or max
/// `$n`), saturated at `MAX_PARAMETERS + 1`. The `$n` accumulation is
/// saturating: `$99999999999999999999` must not overflow.
pub fn count_parameters(sql: &str) -> usize {
    let bytes = sql.as_bytes();
    let mut i = 0;
    let mut positional = 0usize;
    let mut max_named = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        if bytes.get(i + 1) == Some(&b'\'') {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'?' => {
                positional = positional.saturating_add(1).min(MAX_PARAMETERS + 1);
                i += 1;
            }
            b'$' => {
                let mut j = i + 1;
                let mut n = 0usize;
                while j < bytes.len() && bytes[j].is_ascii_digit() {
                    n = n
                        .saturating_mul(10)
                        .saturating_add((bytes[j] - b'0') as usize)
                        .min(MAX_PARAMETERS + 1);
                    j += 1;
                }
                if j > i + 1 {
                    max_named = max_named.max(n);
                    i = j;
                } else {
                    i += 1;
                }
            }
            _ => i += 1,
        }
    }
    positional.max(max_named)
}

#[cfg(test)]
mod tests {
    use super::*;
    use vazi_types::{Decimal, Money, Uuid};

    #[test]
    fn frame_roundtrip_and_crc() {
        let bytes = encode_frame(msg::PING, &[1, 2, 3]);
        let mut cursor = std::io::Cursor::new(bytes.clone());
        let frame = read_frame(&mut cursor, DEFAULT_MAX_FRAME).unwrap().unwrap();
        assert_eq!(frame.msg_type, msg::PING);
        assert_eq!(frame.payload, vec![1, 2, 3]);
        // Clean EOF
        assert!(read_frame(&mut cursor, DEFAULT_MAX_FRAME)
            .unwrap()
            .is_none());
        // Corrupted payload -> CRC error
        let mut bad = bytes;
        bad[13] ^= 0xFF;
        let err = read_frame(&mut std::io::Cursor::new(bad), DEFAULT_MAX_FRAME).unwrap_err();
        assert_eq!(err.code, ErrorCode::ProtocolError);
    }

    #[test]
    fn media_frame_above_old_64mib_cap_roundtrips_at_default() {
        // Media storage: defaults must carry a 128 MiB BINARY value.
        assert_eq!(DEFAULT_MAX_FRAME, 160 * 1024 * 1024);
        const { assert!(HARD_MAX_FRAME >= 1024 * 1024 * 1024) };
        // 65 MiB payload: above the old 64 MiB hard cap.
        let payload = vec![0xA5u8; 65 * 1024 * 1024];
        let mut wire = Vec::new();
        write_frame(&mut wire, msg::QUERY, &payload).unwrap();
        let frame = read_frame(&mut std::io::Cursor::new(wire), DEFAULT_MAX_FRAME)
            .unwrap()
            .unwrap();
        assert_eq!(frame.payload.len(), payload.len());
        assert_eq!(crc32(&frame.payload), crc32(&payload));
    }

    #[test]
    fn frame_rejects_bad_magic_oversize_truncated() {
        let mut bytes = encode_frame(msg::PING, &[]);
        bytes[0] = b'X';
        assert_eq!(
            read_frame(&mut std::io::Cursor::new(bytes), DEFAULT_MAX_FRAME)
                .unwrap_err()
                .code,
            ErrorCode::ProtocolError
        );
        let bytes = encode_frame(msg::QUERY, &[0u8; 100]);
        assert!(read_frame(&mut std::io::Cursor::new(bytes.clone()), 10).is_err());
        assert!(read_frame(
            &mut std::io::Cursor::new(bytes[..15].to_vec()),
            DEFAULT_MAX_FRAME
        )
        .is_err());
    }

    #[test]
    fn hello_and_values_roundtrip() {
        let hello = Hello {
            min_version: 1,
            max_version: 1,
            database: "shop".into(),
            schema_revision: Some(2),
            client_name: "test".into(),
            client_version: "0.1".into(),
            allow_retired: false,
        };
        assert_eq!(Hello::decode(&hello.encode()).unwrap(), hello);

        let values = vec![
            Value::Null,
            Value::Int64(-42),
            Value::Text("مرحبا".into()),
            Value::Money(Money::new(1050, "USD").unwrap()),
            Value::Decimal(Decimal::parse("10.50").unwrap()),
            Value::Uuid(Uuid::parse("11111111-1111-4111-8111-111111111111").unwrap()),
            Value::Binary(vec![0, 255]),
        ];
        let mut w = Writer::new();
        w.values(&values);
        let mut r = Reader::new(&w.buf);
        assert_eq!(r.values().unwrap(), values);
        r.finish().unwrap();
    }

    #[test]
    fn parameter_counting_skips_literals() {
        assert_eq!(count_parameters("SELECT ? , $2, '?' -- ?\n"), 2);
        assert_eq!(count_parameters("SELECT 'it''s ?', ?"), 1);
        assert_eq!(count_parameters("SELECT 1"), 0);
        // Over-cap / overflowing $n saturates instead of wrapping.
        assert_eq!(
            count_parameters("SELECT $99999999999999999999999999"),
            MAX_PARAMETERS + 1
        );
        assert_eq!(count_parameters("SELECT $65535"), MAX_PARAMETERS);
        assert_eq!(count_parameters("SELECT $65536"), MAX_PARAMETERS + 1);
    }
}
