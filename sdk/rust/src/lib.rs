//! Vazi DB Rust client SDK (`vazi-rs`): VZP/1 client (Phase 8) +
//! REST/change-feed client in `rest` (Phase 9).
//!
//! Same conceptual API as the TypeScript and Python SDKs:
//! `VaziClient::connect`, `query`, `prepare`/`execute_prepared`,
//! `begin`/`commit`/`rollback` + `transaction`, `ping`, `close`,
//! and errors carrying the stable VAZI numeric code.
//!
//! ```no_run
//! use vazi_rs::{ConnectOptions, VaziClient, Value};
//! let mut client = VaziClient::connect(
//!     ConnectOptions::new("127.0.0.1", 7654)
//!         .username("admin")
//!         .password(std::env::var("VAZI_PASSWORD").unwrap()),
//! )
//! .unwrap();
//! let result = client
//!     .query("SELECT name FROM users WHERE id = ?", &[Value::Int64(1)])
//!     .unwrap();
//! println!("{:?}", result.rows);
//! client.close().unwrap();
//! ```

use std::io::BufReader;
use std::net::TcpStream;
use std::time::Duration;
use vazi_core::ErrorCode;
use vazi_protocol::msg;
use vazi_protocol::{
    protocol_error, read_frame, write_frame, AuthOk, ErrorMessage, Frame, Hello, HelloOk, Reader,
    Writer, DEFAULT_MAX_FRAME,
};

pub mod blob;
pub mod pool;
pub mod query_builder;
pub mod rest;
pub mod tls;
pub mod ws;
pub use blob::{BlobChunks, BlobMeta, BlobReader, BlobUploadOptions, BlobWriter};
pub use pool::{Pool, PoolMetrics, PoolOptions, PooledClient};
pub use rest::{next_revision_from_schemas, ChangeEvent, Json, RestClient};
pub use ws::ChangeFeedClient;

pub use vazi_core::{Result, VaziError};
pub use vazi_protocol::Role;
pub use vazi_types::{Decimal, GeoPoint, Money, Percentage, Uuid, Value};

#[derive(Debug, Clone)]
pub struct ConnectOptions {
    pub host: String,
    pub port: u16,
    pub database: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    /// Schema revision pin; None = active head.
    pub schema_revision: Option<u64>,
    pub client_name: String,
    pub client_version: String,
    pub allow_retired: bool,
    pub max_frame: usize,
    pub connect_timeout: Option<Duration>,
    /// Phase B TLS: CA bundle PEM to verify the server against.
    /// Setting this enables TLS (there is no insecure mode). For the
    /// server's self-signed dev cert, pass its cert.pem (pinning).
    pub tls_ca_path: Option<std::path::PathBuf>,
    /// TLS server name override (default: host).
    pub tls_server_name: Option<String>,
}

impl ConnectOptions {
    pub fn new(host: &str, port: u16) -> Self {
        Self {
            host: host.to_string(),
            port,
            database: None,
            username: None,
            password: None,
            schema_revision: None,
            client_name: "vazi-rs".to_string(),
            client_version: env!("CARGO_PKG_VERSION").to_string(),
            allow_retired: false,
            max_frame: DEFAULT_MAX_FRAME,
            connect_timeout: Some(Duration::from_secs(10)),
            tls_ca_path: None,
            tls_server_name: None,
        }
    }
    pub fn database(mut self, database: &str) -> Self {
        self.database = Some(database.to_string());
        self
    }
    pub fn username(mut self, username: &str) -> Self {
        self.username = Some(username.to_string());
        self
    }
    pub fn password(mut self, password: String) -> Self {
        self.password = Some(password);
        self
    }
    pub fn schema_revision(mut self, revision: u64) -> Self {
        self.schema_revision = Some(revision);
        self
    }
    /// Enable TLS, verifying the server against this CA bundle PEM.
    pub fn tls_ca(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.tls_ca_path = Some(path.into());
        self
    }
    pub fn tls_server_name(mut self, name: &str) -> Self {
        self.tls_server_name = Some(name.to_string());
        self
    }
    pub fn client(mut self, name: &str, version: &str) -> Self {
        self.client_name = name.to_string();
        self.client_version = version.to_string();
        self
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct QueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Value>>,
    pub rows_affected: u64,
    pub message: String,
    /// Schema revision the session is pinned to after this statement
    /// (own DDL advances the pin).
    pub pinned_revision: Option<u64>,
}

impl QueryResult {
    /// Rows as ordered (column, value) pairs — parity with the
    /// TypeScript `rowsAsObjects` / Python `rows_as_objects` helpers
    /// (friction report item 3). Order is preserved; duplicate column
    /// names are kept as separate pairs rather than overwritten.
    pub fn rows_as_objects(&self) -> Vec<Vec<(String, Value)>> {
        self.rows
            .iter()
            .map(|row| {
                self.columns
                    .iter()
                    .cloned()
                    .zip(row.iter().cloned())
                    .collect()
            })
            .collect()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Isolation {
    Default,
    ReadCommitted,
    RepeatableRead,
    Serializable,
}

impl Isolation {
    fn code(self) -> u8 {
        match self {
            Isolation::Default => 0,
            Isolation::ReadCommitted => 1,
            Isolation::RepeatableRead => 2,
            Isolation::Serializable => 3,
        }
    }
}

/// A server-side prepared statement handle.
#[derive(Debug, Clone)]
pub struct PreparedStatement {
    pub id: u64,
    pub param_count: u32,
    pub sql: String,
}

pub struct VaziClient {
    reader: BufReader<tls::ClientStream>,
    max_frame: usize,
    pub database: String,
    pub server_name: String,
    pub server_version: String,
    pub negotiated_version: u16,
    pub username: Option<String>,
    pub role: Option<Role>,
    pub pinned_revision: Option<u64>,
    pub lease_id: Option<u64>,
    pub in_transaction: bool,
    closed: bool,
}

impl VaziClient {
    pub fn connect(options: ConnectOptions) -> Result<VaziClient> {
        let addr = format!("{}:{}", options.host, options.port);
        // Try every resolved address (e.g. localhost -> ::1 then
        // 127.0.0.1) instead of failing on the first.
        let stream = {
            use std::net::ToSocketAddrs;
            let addrs: Vec<std::net::SocketAddr> = addr
                .to_socket_addrs()
                .map_err(|e| VaziError::invalid(format!("cannot resolve {addr}: {e}")))?
                .collect();
            if addrs.is_empty() {
                return Err(VaziError::invalid(format!("cannot resolve {addr}")));
            }
            let mut last_err: Option<std::io::Error> = None;
            let mut connected = None;
            for socket_addr in &addrs {
                let attempt = match options.connect_timeout {
                    Some(timeout) => TcpStream::connect_timeout(socket_addr, timeout),
                    None => TcpStream::connect(socket_addr),
                };
                match attempt {
                    Ok(stream) => {
                        connected = Some(stream);
                        break;
                    }
                    Err(e) => last_err = Some(e),
                }
            }
            match connected {
                Some(stream) => stream,
                None => return Err(last_err.unwrap().into()),
            }
        };
        let _ = stream.set_nodelay(true);
        let stream = match &options.tls_ca_path {
            Some(ca_path) => tls::connect_tls(
                stream,
                ca_path,
                options.tls_server_name.as_deref().unwrap_or(&options.host),
            )?,
            None => tls::ClientStream::Plain(stream),
        };
        let mut client = VaziClient {
            reader: BufReader::new(stream),
            max_frame: options.max_frame,
            database: String::new(),
            server_name: String::new(),
            server_version: String::new(),
            negotiated_version: 0,
            username: None,
            role: None,
            pinned_revision: None,
            lease_id: None,
            in_transaction: false,
            closed: false,
        };
        let hello = Hello {
            min_version: 1,
            max_version: 1,
            database: options.database.clone().unwrap_or_default(),
            schema_revision: options.schema_revision,
            client_name: options.client_name.clone(),
            client_version: options.client_version.clone(),
            allow_retired: options.allow_retired,
        };
        write_frame(client.reader.get_mut(), msg::HELLO, &hello.encode())?;
        let frame = client.expect_frame(&[msg::HELLO_OK])?;
        let hello_ok = HelloOk::decode(&frame.payload)?;
        client.negotiated_version = hello_ok.negotiated_version;
        client.server_name = hello_ok.server_name;
        client.server_version = hello_ok.server_version;
        client.database = hello_ok.database;
        client.max_frame = client.max_frame.min(hello_ok.max_frame as usize);
        if hello_ok.auth_required {
            let username = options.username.clone().ok_or_else(|| {
                VaziError::new(
                    ErrorCode::AuthenticationFailed,
                    "server requires AUTH but no username was given",
                )
            })?;
            let password = options.password.clone().unwrap_or_default();
            let mut w = Writer::new();
            w.string(&username).string(&password);
            write_frame(client.reader.get_mut(), msg::AUTH, &w.buf)?;
            let frame = client.expect_frame(&[msg::AUTH_OK])?;
            let auth_ok = AuthOk::decode(&frame.payload)?;
            client.username = Some(auth_ok.username);
            client.role = Some(auth_ok.role);
            client.pinned_revision = auth_ok.pinned_revision;
            client.lease_id = auth_ok.lease_id;
        } else {
            client.username = Some("anonymous".to_string());
            client.role = hello_ok.role;
            client.pinned_revision = hello_ok.pinned_revision;
            client.lease_id = hello_ok.lease_id;
        }
        Ok(client)
    }

    fn expect_frame(&mut self, expected: &[u8]) -> Result<Frame> {
        let frame = read_frame(&mut self.reader, self.max_frame)?
            .ok_or_else(|| protocol_error("server closed the connection"))?;
        if frame.msg_type == msg::ERROR {
            let error = ErrorMessage::decode(&frame.payload)?;
            return Err(error_from_wire(error));
        }
        if !expected.contains(&frame.msg_type) {
            return Err(protocol_error(format!(
                "unexpected message type {} (expected {expected:?})",
                frame.msg_type
            )));
        }
        Ok(frame)
    }

    /// Run SQL with typed parameters (`?` / `$1` placeholders).
    /// Result rows are streamed by the server in batches and assembled.
    pub fn query(&mut self, sql: &str, params: &[Value]) -> Result<QueryResult> {
        let mut w = Writer::new();
        w.string(sql).values(params);
        write_frame(self.reader.get_mut(), msg::QUERY, &w.buf)?;
        self.read_result()
    }

    pub fn prepare(&mut self, sql: &str) -> Result<PreparedStatement> {
        let mut w = Writer::new();
        w.string(sql);
        write_frame(self.reader.get_mut(), msg::PREPARE, &w.buf)?;
        let frame = self.expect_frame(&[msg::PREPARED])?;
        let mut r = Reader::new(&frame.payload);
        let id = r.u64()?;
        let param_count = r.u32()?;
        r.finish()?;
        Ok(PreparedStatement {
            id,
            param_count,
            sql: sql.to_string(),
        })
    }

    pub fn execute_prepared(
        &mut self,
        prepared: &PreparedStatement,
        params: &[Value],
    ) -> Result<QueryResult> {
        let mut w = Writer::new();
        w.u64(prepared.id).values(params);
        write_frame(self.reader.get_mut(), msg::EXECUTE, &w.buf)?;
        self.read_result()
    }

    pub fn close_prepared(&mut self, prepared: &PreparedStatement) -> Result<()> {
        let mut w = Writer::new();
        w.u64(prepared.id);
        write_frame(self.reader.get_mut(), msg::CLOSE_PREPARED, &w.buf)?;
        self.read_ok()?;
        Ok(())
    }

    fn read_result(&mut self) -> Result<QueryResult> {
        let frame = self.expect_frame(&[msg::RESULT_BEGIN])?;
        let mut r = Reader::new(&frame.payload);
        let column_count = r.u32()? as usize;
        // Each column name needs at least a 4-byte length prefix:
        // a count the payload cannot hold is malformed, and initial
        // capacity is capped so a hostile count cannot force a
        // huge preallocation.
        if column_count > frame.payload.len() / 4 {
            return Err(protocol_error(format!(
                "column count {column_count} exceeds result frame size"
            )));
        }
        let mut columns = Vec::with_capacity(column_count.min(1024));
        for _ in 0..column_count {
            columns.push(r.string()?);
        }
        r.finish()?;
        let mut rows = Vec::new();
        loop {
            let frame = self.expect_frame(&[msg::ROW_BATCH, msg::RESULT_END])?;
            match frame.msg_type {
                msg::ROW_BATCH => {
                    let mut r = Reader::new(&frame.payload);
                    let count = r.u32()? as usize;
                    for _ in 0..count {
                        rows.push(r.values()?);
                    }
                    r.finish()?;
                }
                _ => {
                    let mut r = Reader::new(&frame.payload);
                    let rows_affected = r.u64()?;
                    let message = r.string()?;
                    let total_rows = r.u64()?;
                    let pinned_revision = r.opt_u64()?;
                    r.finish()?;
                    if total_rows as usize != rows.len() {
                        return Err(protocol_error(format!(
                            "result row count mismatch: streamed {}, RESULT_END says {}",
                            rows.len(),
                            total_rows
                        )));
                    }
                    self.pinned_revision = pinned_revision.or(self.pinned_revision);
                    return Ok(QueryResult {
                        columns,
                        rows,
                        rows_affected,
                        message,
                        pinned_revision,
                    });
                }
            }
        }
    }

    fn read_ok(&mut self) -> Result<(String, u64)> {
        let frame = self.expect_frame(&[msg::OK])?;
        let mut r = Reader::new(&frame.payload);
        let message = r.string()?;
        let rows_affected = r.u64()?;
        let pinned_revision = r.opt_u64()?;
        let in_transaction = r.bool()?;
        r.finish()?;
        if pinned_revision.is_some() {
            self.pinned_revision = pinned_revision;
        }
        self.in_transaction = in_transaction;
        Ok((message, rows_affected))
    }

    pub fn begin(&mut self, isolation: Isolation) -> Result<()> {
        write_frame(self.reader.get_mut(), msg::BEGIN, &[isolation.code()])?;
        self.read_ok()?;
        Ok(())
    }

    pub fn commit(&mut self) -> Result<()> {
        write_frame(self.reader.get_mut(), msg::COMMIT, &[])?;
        self.read_ok()?;
        Ok(())
    }

    pub fn rollback(&mut self) -> Result<()> {
        write_frame(self.reader.get_mut(), msg::ROLLBACK, &[])?;
        self.read_ok()?;
        Ok(())
    }

    /// Run `f` in a transaction: commit on Ok, rollback on Err.
    pub fn transaction<T, F>(&mut self, isolation: Isolation, f: F) -> Result<T>
    where
        F: FnOnce(&mut VaziClient) -> Result<T>,
    {
        self.begin(isolation)?;
        match f(self) {
            Ok(value) => {
                self.commit()?;
                Ok(value)
            }
            Err(e) => {
                let _ = self.rollback();
                Err(e)
            }
        }
    }

    /// Heartbeat: renews the session lease server-side.
    pub fn ping(&mut self) -> Result<()> {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        let mut w = Writer::new();
        w.u64(nonce);
        write_frame(self.reader.get_mut(), msg::PING, &w.buf)?;
        let frame = self.expect_frame(&[msg::PONG])?;
        let mut r = Reader::new(&frame.payload);
        let echoed = r.u64()?;
        let pinned_revision = r.opt_u64()?;
        let lease_id = r.opt_u64()?;
        r.finish()?;
        if echoed != nonce {
            return Err(protocol_error("PONG nonce mismatch"));
        }
        if pinned_revision.is_some() {
            self.pinned_revision = pinned_revision;
        }
        if lease_id.is_some() {
            self.lease_id = lease_id;
        }
        Ok(())
    }

    /// Graceful close: BYE (server rolls back any open transaction and
    /// releases the lease), then drop the socket.
    pub fn close(&mut self) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        write_frame(self.reader.get_mut(), msg::BYE, &[])?;
        let _ = self.expect_frame(&[msg::BYE_OK]);
        Ok(())
    }
}

impl Drop for VaziClient {
    fn drop(&mut self) {
        if !self.closed {
            let _ = write_frame(self.reader.get_mut(), msg::BYE, &[]);
        }
    }
}

fn error_from_wire(error: ErrorMessage) -> VaziError {
    // Preserve the stable numeric code even if this SDK version does not
    // know the variant: map known codes, otherwise Internal with the
    // original code in the message.
    let code = match error.code {
        1001 => ErrorCode::InvalidValue,
        1002 => ErrorCode::TypeMismatch,
        1003 => ErrorCode::EncodingError,
        1004 => ErrorCode::UnsupportedVersion,
        1010 => ErrorCode::AuthenticationFailed,
        1011 => ErrorCode::PermissionDenied,
        1012 => ErrorCode::ProtocolError,
        2001 => ErrorCode::RecordTooLarge,
        2002 => ErrorCode::RecordNotFound,
        2003 => ErrorCode::PageCorrupt,
        2004 => ErrorCode::BufferPoolExhausted,
        3001 => ErrorCode::WalCorrupt,
        3002 => ErrorCode::RecoveryFailed,
        4001 => ErrorCode::DuplicateKey,
        4002 => ErrorCode::KeyNotFound,
        5001 => ErrorCode::TxnNotFound,
        5002 => ErrorCode::TxnAlreadyFinished,
        5003 => ErrorCode::SerializationFailure,
        5004 => ErrorCode::LockConflict,
        6001 => ErrorCode::SyntaxError,
        6002 => ErrorCode::UndefinedTable,
        6003 => ErrorCode::UndefinedColumn,
        6004 => ErrorCode::ConstraintViolation,
        7001 => ErrorCode::RevisionNotFound,
        7002 => ErrorCode::SchemaConflict,
        7003 => ErrorCode::IncompatibleBranch,
        7004 => ErrorCode::RevisionRetired,
        7005 => ErrorCode::SessionLease,
        7006 => ErrorCode::MigrationState,
        7007 => ErrorCode::CompatibilityViolation,
        8001 => ErrorCode::TransformUnsupported,
        8002 => ErrorCode::NonDeterministicTransform,
        8003 => ErrorCode::LossyTransform,
        8004 => ErrorCode::TransformOverflow,
        8005 => ErrorCode::UnknownUnitOrCurrency,
        9001 => ErrorCode::Io,
        9003 => ErrorCode::NotImplemented,
        _ => ErrorCode::Internal,
    };
    let message = if code.as_u32() == error.code {
        error.message
    } else {
        format!("[wire code {}] {}", error.code, error.message)
    };
    VaziError::new(code, message)
}
