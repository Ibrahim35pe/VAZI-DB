//! mTLS pooled transport for the Raft channel (Phase 3 WP-2,
//! feature `tls`).
//!
//! Declared in `lib.rs` as `vazi_consensus::tls_transport`
//! (WP-9 integration); `vazi_consensus::transport::tls_transport`
//! remains as a compatibility re-export.
//!
//! Trust model — fingerprint pinning bound to the WP-1 identity
//! registry, mirroring leader–follower replication's standby
//! pinning:
//!
//! * Both sides present a certificate and must prove possession of
//!   its private key (the TLS handshake signatures are verified
//!   with the ring provider's algorithms; a peer that merely
//!   *copies* a node's certificate cannot complete the handshake).
//! * Inbound: the leaf-certificate SHA-256 fingerprint observed in
//!   the handshake is passed to `Node::handle_envelope_from` for
//!   every envelope on the connection, so with identity configured
//!   the fingerprint must be registered for exactly the claimed
//!   `sender_id` before dispatch. A correct shared secret no
//!   longer suffices to impersonate another node.
//! * Outbound: before any envelope is sent on a new pooled
//!   connection, the server's fingerprint is checked against the
//!   identity registry (or an explicit expected-fingerprint map)
//!   for the intended node id. A mismatch closes the connection
//!   and fails the RPC; nothing is sent to the wrong node.
//! * Certificate *chains* are not validated in the default
//!   pinning mode: identity is the pinned fingerprint plus key
//!   possession, which is what makes self-signed per-node
//!   certificates work without a CA. Operators who run a CA can
//!   set `ca_roots` to additionally require WebPKI chain (and, for
//!   the client side, hostname) verification; the fingerprint
//!   checks above still apply on top.
//! * There is no insecure fallback: a peer without a certificate,
//!   a failed handshake, or an unpinned/unregistered fingerprint
//!   is a hard error. `allow_unpinned_peer` exists only as an
//!   explicit operator opt-out for the outbound check (the inbound
//!   registry check in the node is unaffected).
//!
//! The AEAD envelope layer is unchanged and stays as defence in
//! depth when a shared secret is configured. Wire format is
//! unchanged: the same length-prefixed envelope frames, several
//! per connection.

use crate::identity::{Fingerprint, IdentityRegistry};
use crate::transport::{
    connect_peer, serve_pooled_loop, split_host_port, ConnectionPool, Connector, EnvelopeHandler,
    PoolConfig, PoolStatsSnapshot, PooledStream, ServeConfig, Transport,
};
use crate::{Node, NodeId};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{verify_tls12_signature, verify_tls13_signature, CryptoProvider};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::{
    ClientConfig, ClientConnection, DigitallySignedStruct, DistinguishedName, RootCertStore,
    ServerConfig, ServerConnection, SignatureScheme, StreamOwned,
};
use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

// ---------------------------------------------------------------------------
// Node TLS identity (certificate chain + key)
// ---------------------------------------------------------------------------

/// One node's (or client's) TLS identity: a certificate chain
/// (leaf first, DER) and its private key (DER, PKCS#8/EC/RSA as
/// rustls accepts). The leaf fingerprint is what the WP-1 identity
/// registry binds to the node id.
#[derive(Clone)]
pub struct TlsIdentity {
    cert_chain_der: Vec<Vec<u8>>,
    key_der: Vec<u8>,
    fingerprint: Fingerprint,
}

impl std::fmt::Debug for TlsIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never print key material.
        f.debug_struct("TlsIdentity")
            .field("fingerprint", &self.fingerprint)
            .field("chain_len", &self.cert_chain_der.len())
            .finish()
    }
}

impl TlsIdentity {
    pub fn from_der(cert_chain_der: Vec<Vec<u8>>, key_der: Vec<u8>) -> Result<Self, String> {
        let leaf = cert_chain_der
            .first()
            .ok_or_else(|| "TLS identity needs at least a leaf certificate".to_string())?;
        if key_der.is_empty() {
            return Err("TLS identity private key is empty".to_string());
        }
        // Validate the key parses now, not at first connect.
        PrivateKeyDer::try_from(key_der.clone())
            .map_err(|e| format!("invalid TLS private key: {e}"))?;
        Ok(TlsIdentity {
            fingerprint: Fingerprint::of_certificate_der(leaf),
            cert_chain_der,
            key_der,
        })
    }

    /// Load from PEM text (certificate chain PEM + private key PEM,
    /// PKCS#8/EC/RSA), the same file shapes `vazi-server`'s TLS
    /// configuration uses.
    pub fn from_pem(cert_pem: &str, key_pem: &str) -> Result<Self, String> {
        let certs = pem_blocks(cert_pem, "CERTIFICATE");
        if certs.is_empty() {
            return Err("no CERTIFICATE block in TLS certificate PEM".to_string());
        }
        let key = ["PRIVATE KEY", "EC PRIVATE KEY", "RSA PRIVATE KEY"]
            .iter()
            .find_map(|label| pem_blocks(key_pem, label).into_iter().next())
            .ok_or_else(|| {
                "no PRIVATE KEY block in TLS key PEM (expected PKCS#8/EC/RSA)".to_string()
            })?;
        Self::from_der(certs, key)
    }

    pub fn load(cert_path: &Path, key_path: &Path) -> Result<Self, String> {
        let cert_pem = std::fs::read_to_string(cert_path)
            .map_err(|e| format!("read TLS certificate {}: {e}", cert_path.display()))?;
        let key_pem = std::fs::read_to_string(key_path)
            .map_err(|e| format!("read TLS private key {}: {e}", key_path.display()))?;
        Self::from_pem(&cert_pem, &key_pem)
            .map_err(|e| format!("{} / {}: {e}", cert_path.display(), key_path.display()))
    }

    /// SHA-256 fingerprint of the leaf certificate — register this
    /// against the node id in the identity registry.
    pub fn fingerprint(&self) -> Fingerprint {
        self.fingerprint
    }

    fn cert_chain(&self) -> Vec<CertificateDer<'static>> {
        self.cert_chain_der
            .iter()
            .cloned()
            .map(CertificateDer::from)
            .collect()
    }

    fn private_key(&self) -> Result<PrivateKeyDer<'static>, String> {
        PrivateKeyDer::try_from(self.key_der.clone())
            .map_err(|e| format!("invalid TLS private key: {e}"))
    }
}

/// Extract and base64-decode every `-----BEGIN <label>-----` block.
/// (Same approach as `vazi-server`'s TLS loader; keeps this crate
/// free of a PEM dependency.)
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
        if let Some(der) = base64_decode(&b64) {
            out.push(der);
        }
        rest = &after[stop + end.len()..];
    }
    out
}

#[allow(clippy::chunks_exact_to_as_chunks)] // as_chunks needs Rust 1.88; keep older toolchains working
fn base64_decode(text: &str) -> Option<Vec<u8>> {
    fn value(byte: u8) -> Option<u32> {
        match byte {
            b'A'..=b'Z' => Some((byte - b'A') as u32),
            b'a'..=b'z' => Some((byte - b'a' + 26) as u32),
            b'0'..=b'9' => Some((byte - b'0' + 52) as u32),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    }
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    let mut chunks = bytes.chunks_exact(4);
    for chunk in &mut chunks {
        let padding = chunk.iter().filter(|&&b| b == b'=').count();
        if padding > 2 {
            return None;
        }
        let mut acc: u32 = 0;
        for &byte in chunk {
            acc = (acc << 6) | if byte == b'=' { 0 } else { value(byte)? };
        }
        out.push((acc >> 16) as u8);
        if padding < 2 {
            out.push((acc >> 8) as u8);
        }
        if padding < 1 {
            out.push(acc as u8);
        }
    }
    if chunks.remainder().is_empty() {
        Some(out)
    } else {
        None
    }
}

// ---------------------------------------------------------------------------
// Fingerprint-pinning verifiers
//
// These accept the presented certificate at the TLS layer (chain
// validation is the optional CA mode below) but still verify the
// handshake signatures against the certificate's public key, so
// the peer proves possession of the private key. The fingerprint
// itself is checked by the caller (outbound) / the node's identity
// registry (inbound) before any envelope is trusted.
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct PinningServerVerifier {
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for PinningServerVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        // Identity is established by the fingerprint check the
        // connector performs immediately after the handshake,
        // before sending anything.
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[derive(Debug)]
struct PinningClientVerifier {
    provider: Arc<CryptoProvider>,
}

impl ClientCertVerifier for PinningClientVerifier {
    fn offer_client_auth(&self) -> bool {
        true
    }

    fn client_auth_mandatory(&self) -> bool {
        // mTLS is the point: no certificate, no connection.
        true
    }

    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        // The fingerprint is bound to the claimed sender by the
        // node's identity registry before dispatch.
        Ok(ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[allow(deprecated)] // ring provider: no PQ key exchange (same as vazi-server)
fn provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

fn root_store(ca_roots_der: &[Vec<u8>]) -> Result<RootCertStore, String> {
    let mut roots = RootCertStore::empty();
    for der in ca_roots_der {
        roots
            .add(CertificateDer::from(der.clone()))
            .map_err(|e| format!("invalid CA root certificate: {e}"))?;
    }
    Ok(roots)
}

/// Build the rustls server configuration for the Raft channel:
/// this node's certificate, mandatory client certificates, and
/// either fingerprint pinning (empty `ca_roots_der`) or WebPKI
/// client-chain verification against `ca_roots_der` on top of the
/// fingerprint/registry check.
pub fn build_server_config(
    identity: &TlsIdentity,
    ca_roots_der: &[Vec<u8>],
) -> Result<Arc<ServerConfig>, String> {
    let provider = provider();
    let builder = ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("TLS server config: {e}"))?;
    let builder = if ca_roots_der.is_empty() {
        builder.with_client_cert_verifier(Arc::new(PinningClientVerifier { provider }))
    } else {
        let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::new(root_store(ca_roots_der)?),
            provider,
        )
        .build()
        .map_err(|e| format!("TLS client CA verifier: {e}"))?;
        builder.with_client_cert_verifier(verifier)
    };
    let config = builder
        .with_single_cert(identity.cert_chain(), identity.private_key()?)
        .map_err(|e| format!("TLS server certificate/key rejected: {e}"))?;
    Ok(Arc::new(config))
}

fn build_client_config(
    identity: &TlsIdentity,
    ca_roots_der: &[Vec<u8>],
) -> Result<Arc<ClientConfig>, String> {
    let provider = provider();
    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("TLS client config: {e}"))?;
    let builder = if ca_roots_der.is_empty() {
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(PinningServerVerifier { provider }))
    } else {
        let verifier = rustls::client::WebPkiServerVerifier::builder_with_provider(
            Arc::new(root_store(ca_roots_der)?),
            provider,
        )
        .build()
        .map_err(|e| format!("TLS server CA verifier: {e}"))?;
        builder.with_webpki_verifier(verifier)
    };
    let config = builder
        .with_client_auth_cert(identity.cert_chain(), identity.private_key()?)
        .map_err(|e| format!("TLS client certificate/key rejected: {e}"))?;
    Ok(Arc::new(config))
}

// ---------------------------------------------------------------------------
// TLS stream
// ---------------------------------------------------------------------------

enum TlsConn {
    Client(StreamOwned<ClientConnection, TcpStream>),
    Server(StreamOwned<ServerConnection, TcpStream>),
}

/// A TLS connection (either side) usable as a pooled stream.
pub struct TlsStream {
    inner: TlsConn,
}

impl TlsStream {
    fn sock(&self) -> &TcpStream {
        match &self.inner {
            TlsConn::Client(stream) => &stream.sock,
            TlsConn::Server(stream) => &stream.sock,
        }
    }

    /// Fingerprint of the peer leaf certificate presented in the
    /// handshake, if any.
    pub fn peer_fingerprint(&self) -> Option<Fingerprint> {
        let certs = match &self.inner {
            TlsConn::Client(stream) => stream.conn.peer_certificates(),
            TlsConn::Server(stream) => stream.conn.peer_certificates(),
        };
        certs
            .and_then(|certs| certs.first())
            .map(|der| Fingerprint::of_certificate_der(der.as_ref()))
    }
}

impl Read for TlsStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match &mut self.inner {
            TlsConn::Client(stream) => stream.read(buf),
            TlsConn::Server(stream) => stream.read(buf),
        }
    }
}

impl Write for TlsStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match &mut self.inner {
            TlsConn::Client(stream) => stream.write(buf),
            TlsConn::Server(stream) => stream.write(buf),
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        match &mut self.inner {
            TlsConn::Client(stream) => stream.flush(),
            TlsConn::Server(stream) => stream.flush(),
        }
    }
}

impl PooledStream for TlsStream {
    fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        self.sock().set_read_timeout(timeout)
    }
    fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        self.sock().set_write_timeout(timeout)
    }
    fn shutdown(&self) {
        let _ = self.sock().shutdown(Shutdown::Both);
    }
}

// ---------------------------------------------------------------------------
// Client transport
// ---------------------------------------------------------------------------

/// Configuration for [`TlsPooledTransport`] (and, via
/// [`TlsTransportConfig::server_config`], the matching server).
#[derive(Clone)]
pub struct TlsTransportConfig {
    /// This node's certificate/key, presented to every peer.
    pub identity: TlsIdentity,
    /// Identity registry used to verify outbound peer fingerprints
    /// (`verify_peer`). Share the same `Arc` with the node's
    /// `IdentityConfig` so revocation/rotation applies to both
    /// directions at once.
    pub registry: Option<Arc<RwLock<IdentityRegistry>>>,
    /// Explicit expected fingerprints per node, used when no
    /// registry is configured (e.g. a direct client that only
    /// knows the cluster members' fingerprints). More than one per
    /// node = rotation overlap.
    pub expected_fingerprints: HashMap<NodeId, Vec<Fingerprint>>,
    /// Explicit opt-out of the outbound fingerprint check. Default
    /// false: with neither a registry nor expected fingerprints,
    /// connecting fails closed instead of silently trusting any
    /// certificate.
    pub allow_unpinned_peer: bool,
    /// Optional CA roots (DER). Non-empty additionally requires
    /// WebPKI chain verification (and hostname verification on the
    /// client side) on top of fingerprint pinning.
    pub ca_roots_der: Vec<Vec<u8>>,
    /// TLS server name to present/verify, overriding the host part
    /// of each peer address. Needed when peers are addressed by IP
    /// but certificates carry a DNS SAN (CA mode), or to pin one
    /// name for the whole cluster. In pinning mode the name is not
    /// verified, only sent as SNI.
    pub server_name: Option<String>,
    pub pool: PoolConfig,
    /// Budget for the TLS handshake after TCP connect (in addition
    /// to the pool connect budget, which covers DNS + TCP).
    pub handshake_timeout: Duration,
}

impl TlsTransportConfig {
    pub fn new(identity: TlsIdentity) -> Self {
        TlsTransportConfig {
            identity,
            registry: None,
            expected_fingerprints: HashMap::new(),
            allow_unpinned_peer: false,
            ca_roots_der: Vec::new(),
            server_name: None,
            pool: PoolConfig::default(),
            handshake_timeout: Duration::from_secs(5),
        }
    }

    pub fn with_registry(mut self, registry: Arc<RwLock<IdentityRegistry>>) -> Self {
        self.registry = Some(registry);
        self
    }

    /// The matching rustls server configuration for
    /// [`serve_tls_until`].
    pub fn server_config(&self) -> Result<Arc<ServerConfig>, String> {
        build_server_config(&self.identity, &self.ca_roots_der)
    }

    fn verify_outbound(&self, to: NodeId, fingerprint: &Fingerprint) -> Result<(), String> {
        if let Some(registry) = &self.registry {
            let registry = registry.read().unwrap();
            return registry
                .verify_peer(to, Some(fingerprint))
                .map(|_| ())
                .map_err(|e| format!("TLS peer identity rejected for node {to}: {e}"));
        }
        if let Some(expected) = self.expected_fingerprints.get(&to) {
            if expected.contains(fingerprint) {
                return Ok(());
            }
            return Err(format!(
                "TLS peer identity rejected for node {to}: fingerprint {fingerprint} \
                 does not match the pinned fingerprint(s) for that node"
            ));
        }
        if self.allow_unpinned_peer {
            return Ok(());
        }
        Err(format!(
            "TLS peer identity for node {to} cannot be verified: no identity registry \
             or pinned fingerprint configured (refusing to trust any certificate; \
             set allow_unpinned_peer to opt out explicitly)"
        ))
    }
}

impl std::fmt::Debug for TlsTransportConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TlsTransportConfig")
            .field("identity", &self.identity)
            .field("registry", &self.registry.as_ref().map(|_| "<registry>"))
            .field(
                "expected_fingerprints",
                &self.expected_fingerprints.keys().collect::<Vec<_>>(),
            )
            .field("allow_unpinned_peer", &self.allow_unpinned_peer)
            .field("ca_roots", &self.ca_roots_der.len())
            .field("server_name", &self.server_name)
            .finish_non_exhaustive()
    }
}

/// Drive a rustls handshake to completion under a *total*
/// deadline. `complete_io` with a per-read socket timeout lets a
/// trickling peer extend the handshake indefinitely, and a manual
/// read/write loop diverges from `complete_io` semantics (e.g.
/// the server must still read and validate the client's final
/// flight after its own `is_handshaking` drops). So keep
/// `complete_io` and enforce the total bound with a watchdog that
/// shuts the socket down at the deadline.
fn complete_handshake<C>(
    conn: &mut C,
    sock: &mut TcpStream,
    timeout: Duration,
) -> Result<(), String>
where
    C: HandshakeConn,
{
    let _ = sock.set_read_timeout(Some(timeout));
    let _ = sock.set_write_timeout(Some(timeout));
    let done = Arc::new(AtomicBool::new(false));
    if let Ok(watchdog_sock) = sock.try_clone() {
        let done = done.clone();
        std::thread::spawn(move || {
            std::thread::sleep(timeout);
            if !done.load(std::sync::atomic::Ordering::SeqCst) {
                let _ = watchdog_sock.shutdown(Shutdown::Both);
            }
        });
    }
    let started = Instant::now();
    let result = conn.hs_complete_io(sock);
    done.store(true, std::sync::atomic::Ordering::SeqCst);
    match result {
        Ok(()) => Ok(()),
        Err(e) => {
            if started.elapsed() >= timeout {
                Err(format!("TLS handshake timed out after {timeout:?}"))
            } else {
                Err(format!("TLS handshake: {e}"))
            }
        }
    }
}

trait HandshakeConn {
    fn hs_complete_io(&mut self, sock: &mut TcpStream) -> io::Result<()>;
}

macro_rules! handshake_conn {
    ($t:ty) => {
        impl HandshakeConn for $t {
            fn hs_complete_io(&mut self, sock: &mut TcpStream) -> io::Result<()> {
                self.complete_io(sock).map(|_| ())
            }
        }
    };
}
handshake_conn!(ClientConnection);
handshake_conn!(ServerConnection);

/// Persistent pooled mTLS transport implementing [`Transport`]:
/// DNS hostnames, connection reuse, per-peer caps, reconnect
/// backoff (from [`ConnectionPool`]) plus mandatory mutual TLS with
/// fingerprint verification before any envelope is sent.
pub struct TlsPooledTransport {
    pool: ConnectionPool<TlsStream>,
}

impl TlsPooledTransport {
    pub fn new(
        peers: HashMap<NodeId, String>,
        config: TlsTransportConfig,
    ) -> Result<Arc<Self>, String> {
        let client_config = build_client_config(&config.identity, &config.ca_roots_der)?;
        let config = Arc::new(config);
        let connector_config = config.clone();
        let connector: Connector<TlsStream> = Arc::new(move |to, addr, budget| {
            let (host, _port) = split_host_port(addr)?;
            let sock = connect_peer(addr, budget)?;
            let server_name_text = connector_config.server_name.clone().unwrap_or(host);
            let server_name = ServerName::try_from(server_name_text.clone()).map_err(|_| {
                format!(
                    "invalid TLS server name {server_name_text:?} for node {to}; \
                     set TlsTransportConfig::server_name"
                )
            })?;
            let conn = ClientConnection::new(client_config.clone(), server_name)
                .map_err(|e| format!("TLS setup for node {to}: {e}"))?;
            let mut stream = StreamOwned::new(conn, sock);
            complete_handshake(
                &mut stream.conn,
                &mut stream.sock,
                connector_config.handshake_timeout,
            )
            .map_err(|e| format!("TLS handshake with node {to} ({addr}): {e}"))?;
            let stream = TlsStream {
                inner: TlsConn::Client(stream),
            };
            let fingerprint = stream.peer_fingerprint().ok_or_else(|| {
                format!("node {to} presented no TLS certificate; mTLS is mandatory")
            })?;
            // Verify before returning the connection to the pool:
            // no envelope is ever sent to an unverified peer.
            connector_config.verify_outbound(to, &fingerprint)?;
            Ok((stream, Some(fingerprint)))
        });
        let transport = Arc::new(TlsPooledTransport {
            pool: ConnectionPool::new(config.pool.clone(), connector)?,
        });
        for (id, addr) in &peers {
            transport.pool.add_peer(*id, Some(addr));
        }
        Ok(transport)
    }

    pub fn pool(&self) -> &ConnectionPool<TlsStream> {
        &self.pool
    }

    pub fn stats(&self) -> PoolStatsSnapshot {
        self.pool.stats()
    }
}

impl Transport for TlsPooledTransport {
    fn send(
        &self,
        to: NodeId,
        request: crate::wire::Envelope,
    ) -> Result<crate::wire::Envelope, String> {
        self.pool.send(to, request, self.pool.config().io_timeout)
    }

    fn send_with_timeout(
        &self,
        to: NodeId,
        request: crate::wire::Envelope,
        timeout: Duration,
    ) -> Result<crate::wire::Envelope, String> {
        self.pool.send(to, request, timeout)
    }

    fn add_peer(&self, id: NodeId, addr: Option<&str>) {
        self.pool.add_peer(id, addr);
    }
}

// ---------------------------------------------------------------------------
// Server
// ---------------------------------------------------------------------------

/// Serve `node` on `listener` over pooled mTLS connections with
/// bounded threads/timeouts ([`ServeConfig`]). Client certificates
/// are mandatory; each connection's peer fingerprint is passed to
/// `Node::handle_envelope_from`, so with identity configured an
/// unregistered or impersonating fingerprint is rejected before
/// dispatch. Runs until `shutdown` is set (checked between
/// accepts; wake it by connecting once).
pub fn serve_tls_until(
    listener: TcpListener,
    node: Node,
    tls_config: Arc<ServerConfig>,
    config: ServeConfig,
    handshake_timeout: Duration,
    shutdown: Arc<AtomicBool>,
) {
    let error_sender_id = node.id();
    let handler: EnvelopeHandler =
        Arc::new(move |envelope, fingerprint| node.handle_envelope_from(envelope, fingerprint));
    serve_tls_handler_until(
        listener,
        handler,
        error_sender_id,
        tls_config,
        config,
        handshake_timeout,
        shutdown,
    );
}

/// Handler-based variant of [`serve_tls_until`]; the handler
/// receives each connection's peer fingerprint.
pub fn serve_tls_handler_until(
    listener: TcpListener,
    handler: EnvelopeHandler,
    error_sender_id: NodeId,
    tls_config: Arc<ServerConfig>,
    config: ServeConfig,
    handshake_timeout: Duration,
    shutdown: Arc<AtomicBool>,
) {
    serve_pooled_loop(
        listener,
        handler,
        config,
        error_sender_id,
        shutdown,
        move |sock| {
            let conn =
                ServerConnection::new(tls_config.clone()).map_err(|e| format!("TLS setup: {e}"))?;
            let mut stream = StreamOwned::new(conn, sock);
            complete_handshake(&mut stream.conn, &mut stream.sock, handshake_timeout)
                .map_err(|e| format!("TLS handshake failed: {e}"))?;
            let stream = TlsStream {
                inner: TlsConn::Server(stream),
            };
            let fingerprint = stream.peer_fingerprint().ok_or_else(|| {
                "peer presented no TLS client certificate; mTLS is mandatory".to_string()
            })?;
            Ok((stream, Some(fingerprint)))
        },
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_and_pem_round_trip() {
        // "hello" and a padded variant, via known encodings.
        assert_eq!(base64_decode("aGVsbG8=").unwrap(), b"hello");
        assert_eq!(base64_decode("aGk=").unwrap(), b"hi");
        assert_eq!(base64_decode("aA==").unwrap(), b"h");
        assert!(base64_decode("not!base64").is_none());
        let pem = "-----BEGIN CERTIFICATE-----\naGVs\nbG8=\n-----END CERTIFICATE-----\n\
                   -----BEGIN CERTIFICATE-----\naGk=\n-----END CERTIFICATE-----\n";
        assert_eq!(
            pem_blocks(pem, "CERTIFICATE"),
            vec![b"hello".to_vec(), b"hi".to_vec()]
        );
        assert!(pem_blocks(pem, "PRIVATE KEY").is_empty());
    }
}
