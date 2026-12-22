//! Mutual TLS for the WP-6 KV shard channel ([`crate::remote`]),
//! mirroring the SQL shard channel's mTLS in `vazi-server`
//! (`docs/SHARD_MTLS_2026-12-22.md`): rustls with the ring
//! provider, certificates verified on **both** sides, and no
//! skip-verify mode anywhere.
//!
//! Configuration is all-or-none ([`ClusterTlsConfig`]): a CA bundle
//! both sides verify against, this process's certificate, and its
//! private key. Partial configuration is a startup error, never a
//! silent plaintext fallback. With no TLS configuration at all the
//! channel stays exactly as before (plaintext TCP, optional shared
//! secret as a gate); with it, plaintext, certificate-less and
//! wrong-CA connections fail the handshake before any RPC frame is
//! read, and the shared secret — when also configured — remains an
//! additional gate inside the encrypted channel.
//!
//! Certificate issuance/rotation is the operator's job (any CA);
//! there is no built-in cluster PKI bootstrap and no CRL/OCSP
//! revocation checking (same documented limit as the server's
//! mTLS). Node certificates need the address the coordinator dials
//! (host or IP) as a SAN, unless the coordinator overrides the
//! verified name with `server_name`.

use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use vazi_core::{ErrorCode, Result, VaziError};

/// mTLS configuration for the KV shard channel (all-or-none).
///
/// The same shape serves both ends: on a shard node `cert_path`/
/// `key_path` are its server certificate/key and `ca_path` is the
/// CA coordinator client certificates must chain to; on the
/// coordinator they are its client certificate/key and the CA node
/// certificates must chain to. `server_name` is coordinator-only:
/// the name node certificates are verified against (default: the
/// host part of each node's address).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterTlsConfig {
    pub ca_path: PathBuf,
    pub cert_path: PathBuf,
    pub key_path: PathBuf,
    pub server_name: Option<String>,
}

impl ClusterTlsConfig {
    /// Build from optional parts, enforcing all-or-none: either
    /// CA + cert + key are all present, or none of them (and no
    /// `server_name` either) — anything in between is a clear
    /// configuration error naming what is missing, so a typo can
    /// never silently downgrade the channel to plaintext.
    pub fn from_parts(
        ca_path: Option<PathBuf>,
        cert_path: Option<PathBuf>,
        key_path: Option<PathBuf>,
        server_name: Option<String>,
    ) -> Result<Option<ClusterTlsConfig>> {
        let present = [
            ("ca", ca_path.is_some()),
            ("cert", cert_path.is_some()),
            ("key", key_path.is_some()),
        ];
        let count = present.iter().filter(|(_, p)| *p).count();
        if count == 0 {
            if server_name.is_some() {
                return Err(VaziError::invalid(
                    "cluster TLS server_name is set but ca/cert/key are not: \
                     TLS configuration is all-or-none (set all of ca, cert and key, or none)",
                ));
            }
            return Ok(None);
        }
        if count != 3 {
            let missing: Vec<&str> = present
                .iter()
                .filter(|(_, p)| !*p)
                .map(|(name, _)| *name)
                .collect();
            return Err(VaziError::invalid(format!(
                "partial cluster TLS configuration: missing {}; \
                 TLS configuration is all-or-none (set all of ca, cert and key, or none) \
                 — refusing to start rather than fall back to plaintext",
                missing.join(", ")
            )));
        }
        Ok(Some(ClusterTlsConfig {
            ca_path: ca_path.unwrap(),
            cert_path: cert_path.unwrap(),
            key_path: key_path.unwrap(),
            server_name,
        }))
    }

    /// Read from the environment: `VAZI_CLUSTER_TLS_CA`,
    /// `VAZI_CLUSTER_TLS_CERT`, `VAZI_CLUSTER_TLS_KEY` and optional
    /// `VAZI_CLUSTER_TLS_SERVER_NAME`. Same all-or-none rule.
    pub fn from_env() -> Result<Option<ClusterTlsConfig>> {
        let var = |name: &str| {
            std::env::var(name)
                .ok()
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };
        Self::from_parts(
            var("VAZI_CLUSTER_TLS_CA").map(PathBuf::from),
            var("VAZI_CLUSTER_TLS_CERT").map(PathBuf::from),
            var("VAZI_CLUSTER_TLS_KEY").map(PathBuf::from),
            var("VAZI_CLUSTER_TLS_SERVER_NAME"),
        )
    }
}

/// Loaded server-side mTLS state for a shard node: presents the
/// node certificate and **requires** a client certificate chaining
/// to the configured CA.
#[derive(Clone)]
pub struct ClusterServerTls {
    config: Arc<rustls::ServerConfig>,
}

impl std::fmt::Debug for ClusterServerTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ClusterServerTls(mTLS, client certificate required)")
    }
}

impl ClusterServerTls {
    pub fn load(cfg: &ClusterTlsConfig) -> Result<ClusterServerTls> {
        let certs = load_certs(&cfg.cert_path, "cluster TLS node certificate")?;
        let key = load_key(&cfg.key_path, "cluster TLS node private key")?;
        let roots = load_roots(&cfg.ca_path)?;
        #[allow(deprecated)] // ring provider, same stack as vazi-server
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        // No allow_unauthenticated(): a missing or wrong-CA client
        // certificate fails the handshake before any frame is read.
        let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::new(roots),
            provider.clone(),
        )
        .build()
        .map_err(|e| {
            VaziError::invalid(format!(
                "cluster TLS CA {} rejected: {e}",
                cfg.ca_path.display()
            ))
        })?;
        let config = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| VaziError::internal(format!("cluster TLS config failed: {e}")))?
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)
            .map_err(|e| {
                VaziError::invalid(format!("cluster TLS node certificate/key rejected: {e}"))
            })?;
        Ok(ClusterServerTls {
            config: Arc::new(config),
        })
    }
}

/// Loaded client-side mTLS state for the coordinator: verifies the
/// node certificate against the CA and the expected server name,
/// and presents the coordinator client certificate.
#[derive(Clone)]
pub struct ClusterClientTls {
    config: Arc<rustls::ClientConfig>,
    server_name: Option<String>,
}

impl std::fmt::Debug for ClusterClientTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterClientTls")
            .field("server_name", &self.server_name)
            .finish_non_exhaustive()
    }
}

impl ClusterClientTls {
    pub fn load(cfg: &ClusterTlsConfig) -> Result<ClusterClientTls> {
        let roots = load_roots(&cfg.ca_path)?;
        let certs = load_certs(&cfg.cert_path, "cluster TLS client certificate")?;
        let key = load_key(&cfg.key_path, "cluster TLS client private key")?;
        #[allow(deprecated)] // ring provider, same stack as vazi-server
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| VaziError::internal(format!("cluster TLS config failed: {e}")))?
            .with_root_certificates(roots)
            .with_client_auth_cert(certs, key)
            .map_err(|e| {
                VaziError::invalid(format!("cluster TLS client certificate/key rejected: {e}"))
            })?;
        Ok(ClusterClientTls {
            config: Arc::new(config),
            server_name: cfg.server_name.clone(),
        })
    }

    /// Name node certificates are verified against for a node
    /// dialed at `addr`: the configured override, else the host
    /// part of the address.
    pub(crate) fn expected_server_name(&self, addr: &str) -> String {
        if let Some(name) = &self.server_name {
            return name.clone();
        }
        host_of(addr)
    }
}

/// Host part of a `host:port` address (bracketed IPv6 aware).
pub(crate) fn host_of(addr: &str) -> String {
    let addr = addr.trim();
    if let Some(rest) = addr.strip_prefix('[') {
        if let Some(end) = rest.find(']') {
            return rest[..end].to_string();
        }
    }
    match addr.rsplit_once(':') {
        Some((host, _port)) if !host.is_empty() => host.to_string(),
        _ => addr.to_string(),
    }
}

/// One KV-channel connection: plain TCP, or TLS over TCP in either
/// role. The RPC framing above it is identical either way.
pub enum ClusterStream {
    Plain(TcpStream),
    ServerTls(Box<rustls::StreamOwned<rustls::ServerConnection, TcpStream>>),
    ClientTls(Box<rustls::StreamOwned<rustls::ClientConnection, TcpStream>>),
}

impl ClusterStream {
    pub fn plain(stream: TcpStream) -> ClusterStream {
        ClusterStream::Plain(stream)
    }

    /// Wrap an accepted socket and complete the handshake now, so
    /// plaintext / certificate-less / wrong-CA peers are refused
    /// before any RPC frame is read.
    pub fn accept_tls(stream: TcpStream, tls: &ClusterServerTls) -> Result<ClusterStream> {
        let conn = rustls::ServerConnection::new(tls.config.clone())
            .map_err(|e| VaziError::new(ErrorCode::Io, format!("cluster TLS setup failed: {e}")))?;
        let mut tls_stream = rustls::StreamOwned::new(conn, stream);
        tls_stream
            .conn
            .complete_io(&mut tls_stream.sock)
            .map_err(|e| {
                VaziError::new(
                    ErrorCode::Io,
                    format!("cluster mTLS handshake refused: {e}"),
                )
            })?;
        Ok(ClusterStream::ServerTls(Box::new(tls_stream)))
    }

    /// Wrap a connected socket and complete the handshake now: the
    /// node certificate is verified against the CA and
    /// `server_name`, and the coordinator client certificate is
    /// presented. No skip-verify path exists.
    pub fn connect_tls(
        stream: TcpStream,
        tls: &ClusterClientTls,
        server_name: &str,
    ) -> Result<ClusterStream> {
        let name =
            rustls::pki_types::ServerName::try_from(server_name.to_string()).map_err(|e| {
                VaziError::invalid(format!(
                    "invalid cluster TLS server name {server_name:?}: {e}"
                ))
            })?;
        let conn = rustls::ClientConnection::new(tls.config.clone(), name)
            .map_err(|e| VaziError::new(ErrorCode::Io, format!("cluster TLS setup failed: {e}")))?;
        let mut tls_stream = rustls::StreamOwned::new(conn, stream);
        tls_stream
            .conn
            .complete_io(&mut tls_stream.sock)
            .map_err(|e| {
                VaziError::new(ErrorCode::Io, format!("cluster mTLS handshake failed: {e}"))
            })?;
        Ok(ClusterStream::ClientTls(Box::new(tls_stream)))
    }

    pub fn is_tls(&self) -> bool {
        !matches!(self, ClusterStream::Plain(_))
    }

    fn sock(&self) -> &TcpStream {
        match self {
            ClusterStream::Plain(s) => s,
            ClusterStream::ServerTls(t) => &t.sock,
            ClusterStream::ClientTls(t) => &t.sock,
        }
    }

    pub fn set_read_timeout(&self, timeout: Option<Duration>) -> std::io::Result<()> {
        self.sock().set_read_timeout(timeout)
    }

    pub fn set_write_timeout(&self, timeout: Option<Duration>) -> std::io::Result<()> {
        self.sock().set_write_timeout(timeout)
    }

    pub fn set_nodelay(&self) -> std::io::Result<()> {
        self.sock().set_nodelay(true)
    }
}

impl Read for ClusterStream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            ClusterStream::Plain(s) => s.read(buf),
            ClusterStream::ServerTls(t) => t.read(buf),
            ClusterStream::ClientTls(t) => t.read(buf),
        }
    }
}

impl Write for ClusterStream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            ClusterStream::Plain(s) => s.write(buf),
            ClusterStream::ServerTls(t) => t.write(buf),
            ClusterStream::ClientTls(t) => t.write(buf),
        }
    }
    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            ClusterStream::Plain(s) => s.flush(),
            ClusterStream::ServerTls(t) => t.flush(),
            ClusterStream::ClientTls(t) => t.flush(),
        }
    }
}

// ---- PEM loading (same conventions as vazi-server::tls) -------------------

fn load_certs(path: &Path, what: &str) -> Result<Vec<CertificateDer<'static>>> {
    let pem = std::fs::read_to_string(path).map_err(|e| {
        VaziError::new(
            ErrorCode::Io,
            format!("cannot read {what} {}: {e}", path.display()),
        )
    })?;
    let certs: Vec<CertificateDer<'static>> = pem_blocks(&pem, "CERTIFICATE")
        .into_iter()
        .map(CertificateDer::from)
        .collect();
    if certs.is_empty() {
        return Err(VaziError::invalid(format!(
            "no CERTIFICATE block in {what} {}",
            path.display()
        )));
    }
    Ok(certs)
}

fn load_roots(ca_path: &Path) -> Result<rustls::RootCertStore> {
    let mut roots = rustls::RootCertStore::empty();
    for der in load_certs(ca_path, "cluster TLS CA")? {
        roots.add(der).map_err(|e| {
            VaziError::invalid(format!(
                "invalid CA certificate in {}: {e}",
                ca_path.display()
            ))
        })?;
    }
    Ok(roots)
}

fn load_key(path: &Path, what: &str) -> Result<PrivateKeyDer<'static>> {
    let pem = std::fs::read_to_string(path).map_err(|e| {
        VaziError::new(
            ErrorCode::Io,
            format!("cannot read {what} {}: {e}", path.display()),
        )
    })?;
    let key = ["PRIVATE KEY", "EC PRIVATE KEY", "RSA PRIVATE KEY"]
        .iter()
        .find_map(|label| pem_blocks(&pem, label).into_iter().next())
        .ok_or_else(|| {
            VaziError::invalid(format!(
                "no PRIVATE KEY block in {what} {} (expected PKCS#8/EC/RSA PEM)",
                path.display()
            ))
        })?;
    PrivateKeyDer::try_from(key)
        .map_err(|e| VaziError::invalid(format!("invalid {what} {}: {e}", path.display())))
}

/// Extract DER blocks of one PEM label type. Blocks whose base64
/// does not decode are skipped (the callers then report "no block"
/// / rustls rejects the result), mirroring `vazi-server::tls`.
pub fn pem_blocks(pem: &str, label: &str) -> Vec<Vec<u8>> {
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
        if let Some(der) = base64_decode(&b64) {
            out.push(der);
        }
        rest = &after[stop + end.len()..];
    }
    out
}

fn base64_decode(text: &str) -> Option<Vec<u8>> {
    let bytes = text.as_bytes();
    if !bytes.len().is_multiple_of(4) {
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
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    for chunk in bytes.chunks(4) {
        let pad = chunk.iter().filter(|&&b| b == b'=').count();
        if pad > 2 || (pad > 0 && chunk[4 - pad..].iter().any(|&b| b != b'=')) {
            return None;
        }
        let mut acc: u32 = 0;
        for (i, &b) in chunk.iter().enumerate() {
            let v = if b == b'=' { 0 } else { val(b)? };
            acc |= v << (18 - 6 * i);
        }
        out.push((acc >> 16) as u8);
        if pad < 2 {
            out.push((acc >> 8) as u8);
        }
        if pad < 1 {
            out.push(acc as u8);
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn from_parts_is_all_or_none() {
        let p = |s: &str| Some(PathBuf::from(s));
        assert_eq!(
            ClusterTlsConfig::from_parts(None, None, None, None).unwrap(),
            None
        );
        for (ca, cert, key) in [
            (p("ca"), None, None),
            (None, p("cert"), None),
            (None, None, p("key")),
            (p("ca"), p("cert"), None),
            (p("ca"), None, p("key")),
            (None, p("cert"), p("key")),
        ] {
            let err = ClusterTlsConfig::from_parts(ca, cert, key, None).unwrap_err();
            assert!(err.message.contains("all-or-none"), "{err}");
        }
        assert!(ClusterTlsConfig::from_parts(None, None, None, Some("n1".into())).is_err());
        let full = ClusterTlsConfig::from_parts(p("ca"), p("cert"), p("key"), Some("n1".into()))
            .unwrap()
            .unwrap();
        assert_eq!(full.server_name.as_deref(), Some("n1"));
    }

    #[test]
    fn host_of_extracts_dial_host() {
        assert_eq!(host_of("127.0.0.1:7777"), "127.0.0.1");
        assert_eq!(host_of("node-a.internal:7777"), "node-a.internal");
        assert_eq!(host_of("[::1]:7777"), "::1");
        assert_eq!(host_of("localhost"), "localhost");
    }
}
