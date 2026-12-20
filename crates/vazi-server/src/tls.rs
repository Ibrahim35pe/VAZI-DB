//! Phase B TLS transport (rustls, ring provider — vetted stack, no
//! hand-rolled TLS). One `ConnStream` abstraction carries plain TCP or
//! TLS for all three listeners (VZP, HTTP/WebSocket, PG-wire), so the
//! protocol code above it is identical either way.
//!
//! Configuration (all opt-in; plaintext remains the default and is
//! documented as loopback/trusted-network only):
//! - `tls_cert` + `tls_key`: bring your own PEM certificate chain and
//!   PKCS#8/EC/RSA private key.
//! - `tls_self_signed = true`: generate (once) a self-signed cert for
//!   `localhost`/`127.0.0.1` in `<data_dir>/tls/` and reuse it. This is
//!   for development: clients must pin/trust that exact certificate
//!   (the Rust SDK takes a CA/cert PEM path); there is **no** silent
//!   insecure mode anywhere.
//! - `tls_require = true`: refuse to start without TLS configured.
//!
//! Client verification modes (Rust SDK): system roots are *not*
//! bundled; the SDK verifies against an operator-supplied CA bundle
//! PEM (`tls_ca_path`), which for self-signed dev certs is the
//! generated `cert.pem` itself. Hostname verification always applies
//! (connect to `localhost`, not a bare IP, unless the cert has that IP
//! SAN — the generated one has both).

use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use vazi_core::{ErrorCode, Result, VaziError};

/// A connection stream: plain TCP or TLS over TCP.
pub enum ConnStream {
    Plain(TcpStream),
    Tls(Box<rustls::StreamOwned<rustls::ServerConnection, TcpStream>>),
}

impl ConnStream {
    pub fn plain(stream: TcpStream) -> Self {
        ConnStream::Plain(stream)
    }

    /// Wrap an accepted socket in TLS and complete the handshake.
    pub fn accept_tls(stream: TcpStream, config: Arc<rustls::ServerConfig>) -> Result<Self> {
        let conn = rustls::ServerConnection::new(config)
            .map_err(|e| VaziError::new(ErrorCode::Io, format!("TLS setup failed: {e}")))?;
        let mut tls = rustls::StreamOwned::new(conn, stream);
        // Drive the handshake now so failures surface as connection
        // errors, not mid-protocol surprises.
        tls.conn
            .complete_io(&mut tls.sock)
            .map_err(|e| VaziError::new(ErrorCode::Io, format!("TLS handshake failed: {e}")))?;
        Ok(ConnStream::Tls(Box::new(tls)))
    }

    pub fn is_tls(&self) -> bool {
        matches!(self, ConnStream::Tls(_))
    }

    pub fn set_read_timeout(&self, timeout: Option<Duration>) -> std::io::Result<()> {
        match self {
            ConnStream::Plain(s) => s.set_read_timeout(timeout),
            ConnStream::Tls(t) => t.sock.set_read_timeout(timeout),
        }
    }

    pub fn set_nodelay(&self) -> std::io::Result<()> {
        match self {
            ConnStream::Plain(s) => s.set_nodelay(true),
            ConnStream::Tls(t) => t.sock.set_nodelay(true),
        }
    }

    pub fn peer_addr(&self) -> std::io::Result<std::net::SocketAddr> {
        match self {
            ConnStream::Plain(s) => s.peer_addr(),
            ConnStream::Tls(t) => t.sock.peer_addr(),
        }
    }

    /// Half-close the write side (TLS: close_notify first).
    pub fn shutdown_write(&mut self) {
        match self {
            ConnStream::Plain(s) => {
                let _ = s.shutdown(std::net::Shutdown::Write);
            }
            ConnStream::Tls(t) => {
                t.conn.send_close_notify();
                let _ = t.conn.complete_io(&mut t.sock);
                let _ = t.sock.shutdown(std::net::Shutdown::Write);
            }
        }
    }
}

impl Read for ConnStream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            ConnStream::Plain(s) => s.read(buf),
            ConnStream::Tls(t) => t.read(buf),
        }
    }
}

impl Write for ConnStream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            ConnStream::Plain(s) => s.write(buf),
            ConnStream::Tls(t) => t.write(buf),
        }
    }
    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            ConnStream::Plain(s) => s.flush(),
            ConnStream::Tls(t) => t.flush(),
        }
    }
}

/// Extract DER blocks of one PEM label type.
fn pem_blocks(pem: &str, label: &str) -> Vec<Vec<u8>> {
    let begin = format!("-----BEGIN {label}-----");
    let end = format!("-----END {label}-----");
    let mut out = Vec::new();
    let mut rest = pem;
    while let Some(start) = rest.find(&begin) {
        let after = &rest[start + begin.len()..];
        let Some(stop) = after.find(&end) else { break };
        let b64: String = after[..stop]
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        if let Some(der) = crate::codec::base64_decode(&b64) {
            out.push(der);
        }
        rest = &after[stop + end.len()..];
    }
    out
}

/// Load a rustls server config from PEM cert chain + private key files.
pub fn load_server_config(cert_path: &Path, key_path: &Path) -> Result<Arc<rustls::ServerConfig>> {
    let cert_pem = std::fs::read_to_string(cert_path).map_err(|e| {
        VaziError::new(
            ErrorCode::Io,
            format!("cannot read TLS certificate {}: {e}", cert_path.display()),
        )
    })?;
    let key_pem = std::fs::read_to_string(key_path).map_err(|e| {
        VaziError::new(
            ErrorCode::Io,
            format!("cannot read TLS private key {}: {e}", key_path.display()),
        )
    })?;
    let certs: Vec<CertificateDer<'static>> = pem_blocks(&cert_pem, "CERTIFICATE")
        .into_iter()
        .map(CertificateDer::from)
        .collect();
    if certs.is_empty() {
        return Err(VaziError::invalid(format!(
            "no CERTIFICATE block in {}",
            cert_path.display()
        )));
    }
    let key = ["PRIVATE KEY", "EC PRIVATE KEY", "RSA PRIVATE KEY"]
        .iter()
        .find_map(|label| pem_blocks(&key_pem, label).into_iter().next())
        .ok_or_else(|| {
            VaziError::invalid(format!(
                "no PRIVATE KEY block in {} (expected PKCS#8/EC/RSA PEM)",
                key_path.display()
            ))
        })?;
    let key = PrivateKeyDer::try_from(key).map_err(|e| {
        VaziError::invalid(format!(
            "invalid TLS private key {}: {e}",
            key_path.display()
        ))
    })?;
    #[allow(deprecated)] // ring provider: no PQ key exchange (documented)
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| VaziError::internal(format!("TLS config failed: {e}")))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| VaziError::invalid(format!("TLS certificate/key rejected: {e}")))?;
    Ok(Arc::new(config))
}

/// Generate (or reuse) a self-signed dev certificate in
/// `<data_dir>/tls/{cert,key}.pem`. SANs: localhost, 127.0.0.1, ::1,
/// plus any extra names given. Key file is 0600 on Unix.
pub fn ensure_self_signed(data_dir: &Path, extra_sans: &[String]) -> Result<(PathBuf, PathBuf)> {
    let dir = data_dir.join("tls");
    let cert_path = dir.join("cert.pem");
    let key_path = dir.join("key.pem");
    if cert_path.exists() && key_path.exists() {
        return Ok((cert_path, key_path));
    }
    std::fs::create_dir_all(&dir)?;
    let mut sans: Vec<String> = vec![
        "localhost".to_string(),
        "127.0.0.1".to_string(),
        "::1".to_string(),
    ];
    sans.extend(extra_sans.iter().cloned());
    let certified = rcgen::generate_simple_self_signed(sans).map_err(|e| {
        VaziError::internal(format!("self-signed certificate generation failed: {e}"))
    })?;
    std::fs::write(&cert_path, certified.cert.pem())?;
    std::fs::write(&key_path, certified.key_pair.serialize_pem())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o600));
    }
    crate::log(
        "warn",
        "tls_self_signed_generated",
        &format!(
            "cert={} msg=\"self-signed development certificate; clients must pin/trust this exact cert\"",
            cert_path.display()
        ),
    );
    Ok((cert_path, key_path))
}
