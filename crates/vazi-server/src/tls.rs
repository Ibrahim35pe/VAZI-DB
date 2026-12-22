//! Phase B TLS transport (rustls, ring provider — vetted stack, no
//! hand-rolled TLS). One `ConnStream` abstraction carries plain TCP or
//! TLS for all three listeners (VZP, HTTP/WebSocket, PG-wire), so the
//! protocol code above it is identical either way.
//!
//! Configuration (plaintext is loopback-only by default: a
//! non-loopback bind without TLS refuses to start unless the
//! operator explicitly sets `allow_insecure_plaintext_remote`):
//! - `tls_cert` + `tls_key`: bring your own PEM certificate chain and
//!   PKCS#8/EC/RSA private key.
//! - `tls_self_signed = true`: generate (once) a self-signed cert for
//!   `localhost`/`127.0.0.1` in `<data_dir>/tls/` and reuse it. This is
//!   for development: clients must pin/trust that exact certificate
//!   (the Rust SDK takes a CA/cert PEM path); there is **no** silent
//!   insecure mode anywhere.
//! - `tls_require = true`: refuse to start without TLS configured,
//!   and refuse plaintext PG-wire startup even on loopback. On a
//!   non-loopback host TLS is mandatory regardless (see lib docs).
//! - `tls_client_ca` (PEM bundle) + `tls_require_client_cert`:
//!   mTLS client-certificate authentication (rustls
//!   `WebPkiClientVerifier`) on every TLS listener (VZP, HTTP/WS,
//!   PG-wire SSLRequest upgrade — all share this config through
//!   `ConnStream`). With a client CA configured but
//!   `tls_require_client_cert = false`, clients may connect with or
//!   without a certificate; a presented certificate must still
//!   chain to the CA, and its presence/subject/fingerprint are
//!   recorded (log + metrics). With `true`, connections without a
//!   valid client certificate fail the handshake. Client
//!   certificates authenticate the *connection*; user/token auth
//!   still applies on top — mTLS does not replace it. Optional CRL
//!   revocation checking: `tls_client_crl` (PEM X.509 CRL bundle
//!   from the client CA) rejects listed client certificates at
//!   handshake time, failing closed on unknown status or an
//!   expired CRL; CRLs load once at startup. There is no OCSP
//!   checking (rustls has no OCSP client).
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
        let peer = stream
            .peer_addr()
            .map(|a| a.to_string())
            .unwrap_or_else(|_| "?".into());
        let mut tls = rustls::StreamOwned::new(conn, stream);
        // Drive the handshake now so failures surface as connection
        // errors, not mid-protocol surprises. With
        // tls_require_client_cert, a missing/invalid client
        // certificate fails here, before any protocol code runs —
        // on every listener, PG-wire included.
        tls.conn
            .complete_io(&mut tls.sock)
            .map_err(|e| VaziError::new(ErrorCode::Io, format!("TLS handshake failed: {e}")))?;
        let conn = ConnStream::Tls(Box::new(tls));
        if let Some(info) = conn.client_cert_info() {
            crate::log(
                "info",
                "mtls_client_authenticated",
                &format!(
                    "peer={peer} subject_cn={} cert_sha256={}",
                    info.subject_cn.as_deref().unwrap_or("-"),
                    info.fingerprint_sha256
                ),
            );
        }
        Ok(conn)
    }

    pub fn is_tls(&self) -> bool {
        matches!(self, ConnStream::Tls(_))
    }

    /// The verified client certificate presented on this connection
    /// (mTLS), if any. Plaintext and no-client-cert TLS connections
    /// return `None`.
    pub fn client_cert_info(&self) -> Option<ClientCertInfo> {
        match self {
            ConnStream::Plain(_) => None,
            ConnStream::Tls(t) => t
                .conn
                .peer_certificates()
                .and_then(|certs| certs.first())
                .map(|der| ClientCertInfo {
                    subject_cn: cert_subject_cn(der.as_ref()),
                    fingerprint_sha256: vazi_protocol::crypto::hex(&vazi_protocol::crypto::sha256(
                        der.as_ref(),
                    )),
                }),
        }
    }

    pub fn set_read_timeout(&self, timeout: Option<Duration>) -> std::io::Result<()> {
        match self {
            ConnStream::Plain(s) => s.set_read_timeout(timeout),
            ConnStream::Tls(t) => t.sock.set_read_timeout(timeout),
        }
    }

    pub fn set_write_timeout(&self, timeout: Option<Duration>) -> std::io::Result<()> {
        match self {
            ConnStream::Plain(s) => s.set_write_timeout(timeout),
            ConnStream::Tls(t) => t.sock.set_write_timeout(timeout),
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

/// Identity of a verified mTLS client certificate, for logging and
/// metrics. `subject_cn` is best-effort (first CN in the subject);
/// the SHA-256 fingerprint of the leaf DER is the stable identifier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientCertInfo {
    pub subject_cn: Option<String>,
    pub fingerprint_sha256: String,
}

/// Read one DER TLV at `pos`: returns (tag, content range, next pos).
fn der_tlv(data: &[u8], pos: usize) -> Option<(u8, std::ops::Range<usize>, usize)> {
    let tag = *data.get(pos)?;
    let first_len = *data.get(pos + 1)?;
    let (len, header_len) = if first_len & 0x80 == 0 {
        (first_len as usize, 2)
    } else {
        let n = (first_len & 0x7f) as usize;
        if n == 0 || n > 4 {
            return None;
        }
        let mut len = 0usize;
        for i in 0..n {
            len = (len << 8) | *data.get(pos + 2 + i)? as usize;
        }
        (len, 2 + n)
    };
    let start = pos + header_len;
    let end = start.checked_add(len)?;
    if end > data.len() {
        return None;
    }
    Some((tag, start..end, end))
}

/// Best-effort subject CommonName from a DER X.509 certificate.
/// Minimal DER walk (Certificate -> TBSCertificate -> subject
/// RDNSequence); returns `None` on anything unexpected rather than
/// failing the connection — the certificate was already verified
/// by rustls/webpki, this is only for recording who connected.
pub fn cert_subject_cn(der: &[u8]) -> Option<String> {
    let (tag, cert, _) = der_tlv(der, 0)?;
    if tag != 0x30 {
        return None; // Certificate SEQUENCE
    }
    let (tag, tbs, _) = der_tlv(der, cert.start)?;
    if tag != 0x30 {
        return None; // TBSCertificate SEQUENCE
    }
    let mut pos = tbs.start;
    // [0] EXPLICIT version, present in v3 certificates.
    let (tag, _, next) = der_tlv(der, pos)?;
    if tag == 0xa0 {
        pos = next;
    }
    // serialNumber, signature, issuer, validity — then subject.
    for _ in 0..4 {
        let (_, _, next) = der_tlv(der, pos)?;
        pos = next;
    }
    let (tag, subject, _) = der_tlv(der, pos)?;
    if tag != 0x30 {
        return None;
    }
    let mut pos = subject.start;
    while pos < subject.end {
        let (tag, rdn, next) = der_tlv(der, pos)?; // SET OF AttributeTypeAndValue
        pos = next;
        if tag != 0x31 {
            continue;
        }
        let mut inner = rdn.start;
        while inner < rdn.end {
            let (tag, attr, next) = der_tlv(der, inner)?;
            inner = next;
            if tag != 0x30 {
                continue;
            }
            let (oid_tag, oid, after_oid) = der_tlv(der, attr.start)?;
            if oid_tag != 0x06 || der[oid] != [0x55, 0x04, 0x03] {
                continue; // not id-at-commonName (2.5.4.3)
            }
            let (value_tag, value, _) = der_tlv(der, after_oid)?;
            let bytes = &der[value];
            return match value_tag {
                0x0c | 0x13 | 0x16 => String::from_utf8(bytes.to_vec()).ok(), // UTF8/Printable/IA5
                0x14 => Some(bytes.iter().map(|b| *b as char).collect()),     // Teletex ~ Latin-1
                0x1e => {
                    // BMPString: UTF-16BE
                    let units: Vec<u16> = bytes
                        .as_chunks::<2>()
                        .0
                        .iter()
                        .map(|c| u16::from_be_bytes(*c))
                        .collect();
                    String::from_utf16(&units).ok()
                }
                _ => None,
            };
        }
    }
    None
}

/// Extract DER blocks of one PEM label type.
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
        if let Some(der) = crate::codec::base64_decode(&b64) {
            out.push(der);
        }
        rest = &after[stop + end.len()..];
    }
    out
}

/// Load X.509 CRLs from a PEM bundle (`-----BEGIN X509 CRL-----`
/// blocks). An empty bundle is a configuration error, never a
/// silent no-revocation fallback.
pub fn load_crls(
    path: &Path,
) -> Result<Vec<rustls::pki_types::CertificateRevocationListDer<'static>>> {
    let pem = std::fs::read_to_string(path).map_err(|e| {
        VaziError::new(
            ErrorCode::Io,
            format!("cannot read TLS CRL bundle {}: {e}", path.display()),
        )
    })?;
    let crls: Vec<rustls::pki_types::CertificateRevocationListDer<'static>> =
        pem_blocks(&pem, "X509 CRL")
            .into_iter()
            .map(rustls::pki_types::CertificateRevocationListDer::from)
            .collect();
    if crls.is_empty() {
        return Err(VaziError::invalid(format!(
            "no X509 CRL block in {} (expected PEM CRLs issued by the configured CA)",
            path.display()
        )));
    }
    Ok(crls)
}

/// Load a rustls server config from PEM cert chain + private key files.
pub fn load_server_config(cert_path: &Path, key_path: &Path) -> Result<Arc<rustls::ServerConfig>> {
    load_server_config_with_client_auth(cert_path, key_path, None, false)
}

/// Like [`load_server_config`], with optional mTLS client
/// authentication: `client_ca_path` is a PEM bundle of CA
/// certificates client certificates must chain to;
/// `require_client_cert` rejects connections presenting no (or an
/// invalid) client certificate at handshake time, while `false`
/// lets certificate-less clients connect too (a presented
/// certificate is still verified). `require_client_cert` without a
/// client CA is a configuration error.
pub fn load_server_config_with_client_auth(
    cert_path: &Path,
    key_path: &Path,
    client_ca_path: Option<&Path>,
    require_client_cert: bool,
) -> Result<Arc<rustls::ServerConfig>> {
    load_server_config_with_client_auth_crl(
        cert_path,
        key_path,
        client_ca_path,
        require_client_cert,
        None,
    )
}

/// Like [`load_server_config_with_client_auth`], plus optional
/// CRL revocation checking for client certificates:
/// `client_crl_path` is a PEM bundle of X.509 CRLs issued by the
/// client CA(s). A presented certificate listed on a CRL is
/// rejected at handshake time; unknown revocation status and
/// expired CRLs fail closed (rustls/webpki defaults, expiration
/// enforcement on). Requires `client_ca_path`. CRLs load once at
/// startup — rotating one means restarting the server. There is
/// no OCSP checking (rustls has no OCSP client; stapling is not
/// requested or verified).
pub fn load_server_config_with_client_auth_crl(
    cert_path: &Path,
    key_path: &Path,
    client_ca_path: Option<&Path>,
    require_client_cert: bool,
    client_crl_path: Option<&Path>,
) -> Result<Arc<rustls::ServerConfig>> {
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
    let builder = rustls::ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| VaziError::internal(format!("TLS config failed: {e}")))?;
    let builder = match client_ca_path {
        None => {
            if require_client_cert {
                return Err(VaziError::invalid(
                    "tls_require_client_cert is on but no tls_client_ca is configured",
                ));
            }
            if client_crl_path.is_some() {
                return Err(VaziError::invalid(
                    "tls_client_crl is set but no tls_client_ca is configured",
                ));
            }
            builder.with_no_client_auth()
        }
        Some(ca_path) => {
            let ca_pem = std::fs::read_to_string(ca_path).map_err(|e| {
                VaziError::new(
                    ErrorCode::Io,
                    format!("cannot read TLS client CA {}: {e}", ca_path.display()),
                )
            })?;
            let ca_certs = pem_blocks(&ca_pem, "CERTIFICATE");
            if ca_certs.is_empty() {
                return Err(VaziError::invalid(format!(
                    "no CERTIFICATE block in TLS client CA {}",
                    ca_path.display()
                )));
            }
            let mut roots = rustls::RootCertStore::empty();
            for der in ca_certs {
                roots.add(CertificateDer::from(der)).map_err(|e| {
                    VaziError::invalid(format!(
                        "invalid CA certificate in {}: {e}",
                        ca_path.display()
                    ))
                })?;
            }
            let mut verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
                Arc::new(roots),
                provider,
            );
            if let Some(crl_path) = client_crl_path {
                // Revocation checking, fail closed: a listed
                // certificate, unknown status, or an expired CRL
                // all reject the handshake.
                verifier = verifier
                    .with_crls(load_crls(crl_path)?)
                    .enforce_revocation_expiration();
            }
            if !require_client_cert {
                verifier = verifier.allow_unauthenticated();
            }
            let verifier = verifier.build().map_err(|e| {
                VaziError::invalid(format!("TLS client CA {} rejected: {e}", ca_path.display()))
            })?;
            builder.with_client_cert_verifier(verifier)
        }
    };
    let config = builder
        .with_single_cert(certs, key)
        .map_err(|e| VaziError::invalid(format!("TLS certificate/key rejected: {e}")))?;
    Ok(Arc::new(config))
}

/// Client-side connection stream: plain TCP or TLS over TCP
/// (coordinator -> shard node, standby -> primary style clients).
pub enum ClientConnStream {
    Plain(TcpStream),
    Tls(Box<rustls::StreamOwned<rustls::ClientConnection, TcpStream>>),
}

impl ClientConnStream {
    pub fn plain(stream: TcpStream) -> Self {
        ClientConnStream::Plain(stream)
    }

    /// Wrap a connected socket in TLS and complete the handshake.
    /// The server certificate is verified against the config's CA
    /// roots and `server_name`; the config's client certificate
    /// (mTLS) is presented when the server asks for one.
    pub fn connect_tls(
        stream: TcpStream,
        config: Arc<rustls::ClientConfig>,
        server_name: &str,
    ) -> Result<Self> {
        let name =
            rustls::pki_types::ServerName::try_from(server_name.to_string()).map_err(|e| {
                VaziError::invalid(format!("invalid TLS server name {server_name:?}: {e}"))
            })?;
        let conn = rustls::ClientConnection::new(config, name)
            .map_err(|e| VaziError::new(ErrorCode::Io, format!("TLS setup failed: {e}")))?;
        let mut tls = rustls::StreamOwned::new(conn, stream);
        tls.conn
            .complete_io(&mut tls.sock)
            .map_err(|e| VaziError::new(ErrorCode::Io, format!("TLS handshake failed: {e}")))?;
        Ok(ClientConnStream::Tls(Box::new(tls)))
    }

    pub fn is_tls(&self) -> bool {
        matches!(self, ClientConnStream::Tls(_))
    }
}

impl Read for ClientConnStream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            ClientConnStream::Plain(s) => s.read(buf),
            ClientConnStream::Tls(t) => t.read(buf),
        }
    }
}

impl Write for ClientConnStream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            ClientConnStream::Plain(s) => s.write(buf),
            ClientConnStream::Tls(t) => t.write(buf),
        }
    }
    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            ClientConnStream::Plain(s) => s.flush(),
            ClientConnStream::Tls(t) => t.flush(),
        }
    }
}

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

/// Load a rustls client config for mTLS: server certificates must
/// chain to `ca_path` (and match the server name given at connect
/// time), and `cert_path`/`key_path` are presented as the client
/// certificate. There is no skip-verify mode.
pub fn load_client_config(
    ca_path: &Path,
    cert_path: &Path,
    key_path: &Path,
) -> Result<Arc<rustls::ClientConfig>> {
    load_client_config_with_crl(ca_path, cert_path, key_path, None)
}

/// Like [`load_client_config`], plus optional CRL revocation
/// checking for the *server* certificate (`crl_path`: PEM X.509
/// CRL bundle from the CA in `ca_path`; listed/unknown/expired
/// status fails closed).
pub fn load_client_config_with_crl(
    ca_path: &Path,
    cert_path: &Path,
    key_path: &Path,
    crl_path: Option<&Path>,
) -> Result<Arc<rustls::ClientConfig>> {
    let mut roots = rustls::RootCertStore::empty();
    for der in load_certs(ca_path, "TLS CA")? {
        roots.add(der).map_err(|e| {
            VaziError::invalid(format!(
                "invalid CA certificate in {}: {e}",
                ca_path.display()
            ))
        })?;
    }
    let certs = load_certs(cert_path, "TLS client certificate")?;
    let key = load_key(key_path, "TLS client private key")?;
    #[allow(deprecated)] // ring provider, same as the server side
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| VaziError::internal(format!("TLS config failed: {e}")))?;
    let builder = match crl_path {
        None => builder.with_root_certificates(roots),
        Some(crl_path) => {
            let verifier = rustls::client::WebPkiServerVerifier::builder_with_provider(
                Arc::new(roots),
                provider,
            )
            .with_crls(load_crls(crl_path)?)
            .enforce_revocation_expiration()
            .build()
            .map_err(|e| {
                VaziError::invalid(format!(
                    "TLS CRL bundle {} rejected: {e}",
                    crl_path.display()
                ))
            })?;
            builder.with_webpki_verifier(verifier)
        }
    };
    let config = builder
        .with_client_auth_cert(certs, key)
        .map_err(|e| VaziError::invalid(format!("TLS client certificate/key rejected: {e}")))?;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cert_subject_cn_extracts_common_name() {
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "alice-client");
        params
            .distinguished_name
            .push(rcgen::DnType::OrganizationName, "example-org");
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = params.self_signed(&key).unwrap();
        assert_eq!(
            cert_subject_cn(cert.der().as_ref()).as_deref(),
            Some("alice-client")
        );
        // Garbage in, None out (never a panic on the accept path).
        assert_eq!(cert_subject_cn(&[]), None);
        assert_eq!(cert_subject_cn(&[0x30, 0x03, 0x02, 0x01, 0x05]), None);
        assert_eq!(cert_subject_cn(&[0xff; 64]), None);
    }
}
