//! Phase B TLS client transport (rustls, ring provider).
//!
//! Verification is always on: the server certificate must chain to a
//! CA in the operator-supplied PEM bundle (`tls_ca_path`) and match
//! the server name (host, or `tls_server_name` override). For the
//! server's generated self-signed dev certificate, pass that exact
//! `cert.pem` as the CA bundle (pinning). There is deliberately no
//! insecure/skip-verify option.

use rustls::pki_types::{CertificateDer, ServerName};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::sync::Arc;
use vazi_core::{ErrorCode, Result, VaziError};

pub enum ClientStream {
    Plain(TcpStream),
    Tls(Box<rustls::StreamOwned<rustls::ClientConnection, TcpStream>>),
}

impl ClientStream {
    pub fn set_read_timeout(&self, timeout: Option<std::time::Duration>) -> std::io::Result<()> {
        match self {
            ClientStream::Plain(s) => s.set_read_timeout(timeout),
            ClientStream::Tls(t) => t.sock.set_read_timeout(timeout),
        }
    }
    pub fn set_write_timeout(&self, timeout: Option<std::time::Duration>) -> std::io::Result<()> {
        match self {
            ClientStream::Plain(s) => s.set_write_timeout(timeout),
            ClientStream::Tls(t) => t.sock.set_write_timeout(timeout),
        }
    }
}

impl Read for ClientStream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            ClientStream::Plain(s) => s.read(buf),
            ClientStream::Tls(t) => t.read(buf),
        }
    }
}

impl Write for ClientStream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            ClientStream::Plain(s) => s.write(buf),
            ClientStream::Tls(t) => t.write(buf),
        }
    }
    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            ClientStream::Plain(s) => s.flush(),
            ClientStream::Tls(t) => t.flush(),
        }
    }
}

fn pem_certificates(pem: &str) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    let mut rest = pem;
    while let Some(start) = rest.find("-----BEGIN CERTIFICATE-----") {
        let after = &rest[start + "-----BEGIN CERTIFICATE-----".len()..];
        let Some(stop) = after.find("-----END CERTIFICATE-----") else {
            break;
        };
        let b64: String = after[..stop]
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        if let Some(der) = base64_decode(&b64) {
            out.push(der);
        }
        rest = &after[stop..];
    }
    out
}

fn base64_decode(text: &str) -> Option<Vec<u8>> {
    let clean: Vec<u8> = text.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    if clean.is_empty() || !clean.len().is_multiple_of(4) {
        return None;
    }
    let val = |b: u8| -> Option<u32> {
        match b {
            b'A'..=b'Z' => Some((b - b'A') as u32),
            b'a'..=b'z' => Some((b - b'a' + 26) as u32),
            b'0'..=b'9' => Some((b - b'0' + 52) as u32),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    };
    let mut out = Vec::with_capacity(clean.len() / 4 * 3);
    for (i, chunk) in clean.chunks(4).enumerate() {
        let last = i == clean.len() / 4 - 1;
        let pad = chunk.iter().filter(|&&b| b == b'=').count();
        if pad > 0 && (!last || pad > 2) {
            return None;
        }
        let mut n: u32 = 0;
        for &b in chunk {
            n = (n << 6) | if b == b'=' { 0 } else { val(b)? };
        }
        out.push((n >> 16) as u8);
        if pad < 2 {
            out.push((n >> 8) as u8);
        }
        if pad < 1 {
            out.push(n as u8);
        }
    }
    Some(out)
}

/// Wrap a connected socket in TLS, verifying against `ca_path`
/// (30s total handshake deadline).
pub fn connect_tls(stream: TcpStream, ca_path: &Path, server_name: &str) -> Result<ClientStream> {
    connect_tls_timeout(
        stream,
        ca_path,
        server_name,
        std::time::Duration::from_secs(30),
    )
}

/// Like [`connect_tls`] with a *total* handshake deadline: a
/// trickling peer cannot extend it byte by byte.
pub fn connect_tls_timeout(
    stream: TcpStream,
    ca_path: &Path,
    server_name: &str,
    timeout: std::time::Duration,
) -> Result<ClientStream> {
    let pem = std::fs::read_to_string(ca_path).map_err(|e| {
        VaziError::new(
            ErrorCode::Io,
            format!("cannot read TLS CA bundle {}: {e}", ca_path.display()),
        )
    })?;
    let certs = pem_certificates(&pem);
    if certs.is_empty() {
        return Err(VaziError::invalid(format!(
            "no CERTIFICATE block in TLS CA bundle {}",
            ca_path.display()
        )));
    }
    let mut roots = rustls::RootCertStore::empty();
    for der in certs {
        roots
            .add(CertificateDer::from(der))
            .map_err(|e| VaziError::invalid(format!("invalid CA certificate: {e}")))?;
    }
    #[allow(deprecated)] // ring provider: no PQ key exchange (documented)
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| VaziError::internal(format!("TLS config failed: {e}")))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let name = ServerName::try_from(server_name.to_string())
        .map_err(|_| VaziError::invalid(format!("invalid TLS server name {server_name:?}")))?;
    let conn = rustls::ClientConnection::new(Arc::new(config), name)
        .map_err(|e| VaziError::new(ErrorCode::Io, format!("TLS setup failed: {e}")))?;
    let mut tls = rustls::StreamOwned::new(conn, stream);
    // Total handshake deadline via watchdog shutdown (per-read
    // timeouts alone let a trickling peer extend it indefinitely;
    // a manual loop diverges from complete_io semantics).
    let _ = tls.sock.set_read_timeout(Some(timeout));
    let _ = tls.sock.set_write_timeout(Some(timeout));
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    if let Ok(watchdog_sock) = tls.sock.try_clone() {
        let done = done.clone();
        std::thread::spawn(move || {
            std::thread::sleep(timeout);
            if !done.load(std::sync::atomic::Ordering::SeqCst) {
                let _ = watchdog_sock.shutdown(std::net::Shutdown::Both);
            }
        });
    }
    let started = std::time::Instant::now();
    let result = tls.conn.complete_io(&mut tls.sock);
    done.store(true, std::sync::atomic::Ordering::SeqCst);
    result.map_err(|e| {
        if started.elapsed() >= timeout {
            VaziError::new(
                ErrorCode::Io,
                format!("TLS handshake with {server_name} timed out after {timeout:?}"),
            )
        } else {
            VaziError::new(
                ErrorCode::AuthenticationFailed,
                format!("TLS handshake/verification failed for {server_name}: {e}"),
            )
        }
    })?;
    Ok(ClientStream::Tls(Box::new(tls)))
}
