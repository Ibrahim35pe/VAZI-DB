//! Operations/security e2e: mTLS client certificates (required,
//! optional, wrong CA) on VZP + HTTP + PG-wire listeners, continuous
//! WAL archiving with health/metrics, archive failure visibility,
//! and the multi-process data-directory lock (second server on the
//! same directory fails, in-process and by pid naming).

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use vazi_server::json::{parse, Json};
use vazi_server::{start, ServerConfig, ServerHandle};

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "vazi-ops-test-{}-{tag}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn base_config(dir: PathBuf) -> ServerConfig {
    ServerConfig {
        port: 0,
        http_port: Some(0),
        pg_port: None,
        data_dir: dir,
        database: Some("vazi_test".to_string()),
        argon2_m_kib: 256,
        argon2_t_cost: 1,
        argon2_p_lanes: 1,
        admin_password: Some("ops-admin-password".to_string()),
        ..Default::default()
    }
}

// ---------------------------------------------------------------------------
// Certificate generation (rcgen): CA -> server cert, CA -> client cert,
// plus a second CA for wrong-CA cases.
// ---------------------------------------------------------------------------

struct Pki {
    ca_pem: String,
    server_cert_pem: String,
    server_key_pem: String,
    client_cert_pem: String,
    client_key_pem: String,
    wrong_client_cert_pem: String,
    wrong_client_key_pem: String,
}

fn make_ca(cn: &str) -> (rcgen::Certificate, rcgen::KeyPair) {
    let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    params.key_usages = vec![
        rcgen::KeyUsagePurpose::KeyCertSign,
        rcgen::KeyUsagePurpose::CrlSign,
    ];
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, cn);
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = params.self_signed(&key).unwrap();
    (cert, key)
}

fn make_leaf(
    cn: &str,
    sans: Vec<String>,
    eku: rcgen::ExtendedKeyUsagePurpose,
    ca: &rcgen::Certificate,
    ca_key: &rcgen::KeyPair,
) -> (String, String) {
    let mut params = rcgen::CertificateParams::new(sans).unwrap();
    params.extended_key_usages = vec![eku];
    params.key_usages = vec![rcgen::KeyUsagePurpose::DigitalSignature];
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, cn);
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = params.signed_by(&key, ca, ca_key).unwrap();
    (cert.pem(), key.serialize_pem())
}

fn make_pki() -> Pki {
    let (ca, ca_key) = make_ca("vazi-test-ca");
    let (wrong_ca, wrong_ca_key) = make_ca("vazi-wrong-ca");
    let (server_cert_pem, server_key_pem) = make_leaf(
        "localhost",
        vec!["localhost".to_string(), "127.0.0.1".to_string()],
        rcgen::ExtendedKeyUsagePurpose::ServerAuth,
        &ca,
        &ca_key,
    );
    let (client_cert_pem, client_key_pem) = make_leaf(
        "alice-client",
        vec![],
        rcgen::ExtendedKeyUsagePurpose::ClientAuth,
        &ca,
        &ca_key,
    );
    let (wrong_client_cert_pem, wrong_client_key_pem) = make_leaf(
        "mallory-client",
        vec![],
        rcgen::ExtendedKeyUsagePurpose::ClientAuth,
        &wrong_ca,
        &wrong_ca_key,
    );
    Pki {
        ca_pem: ca.pem(),
        server_cert_pem,
        server_key_pem,
        client_cert_pem,
        client_key_pem,
        wrong_client_cert_pem,
        wrong_client_key_pem,
    }
}

fn pem_certs(pem: &str) -> Vec<rustls::pki_types::CertificateDer<'static>> {
    let mut out = Vec::new();
    let mut rest = pem;
    while let Some(start) = rest.find("-----BEGIN CERTIFICATE-----") {
        let after = &rest[start + "-----BEGIN CERTIFICATE-----".len()..];
        let stop = after.find("-----END CERTIFICATE-----").unwrap();
        let b64: String = after[..stop]
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        out.push(rustls::pki_types::CertificateDer::from(base64_decode(&b64)));
        rest = &after[stop..];
    }
    out
}

fn base64_decode(text: &str) -> Vec<u8> {
    fn val(b: u8) -> u32 {
        match b {
            b'A'..=b'Z' => (b - b'A') as u32,
            b'a'..=b'z' => (b - b'a' + 26) as u32,
            b'0'..=b'9' => (b - b'0' + 52) as u32,
            b'+' => 62,
            b'/' => 63,
            _ => 0,
        }
    }
    let clean: Vec<u8> = text.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    let mut out = Vec::new();
    for chunk in clean.chunks(4) {
        let pad = chunk.iter().filter(|&&b| b == b'=').count();
        let mut n: u32 = 0;
        for &b in chunk {
            n = (n << 6) | if b == b'=' { 0 } else { val(b) };
        }
        out.push((n >> 16) as u8);
        if pad < 2 {
            out.push((n >> 8) as u8);
        }
        if pad < 1 {
            out.push(n as u8);
        }
    }
    out
}

fn pem_key(pem: &str) -> rustls::pki_types::PrivateKeyDer<'static> {
    let start = pem.find("-----BEGIN PRIVATE KEY-----").unwrap();
    let after = &pem[start + "-----BEGIN PRIVATE KEY-----".len()..];
    let stop = after.find("-----END PRIVATE KEY-----").unwrap();
    let b64: String = after[..stop]
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect();
    rustls::pki_types::PrivateKeyDer::try_from(base64_decode(&b64)).unwrap()
}

/// TLS client stream to `addr`, verifying the server against the
/// test CA, optionally presenting a client certificate.
fn tls_connect(
    addr: SocketAddr,
    ca_pem: &str,
    client: Option<(&str, &str)>,
) -> std::io::Result<rustls::StreamOwned<rustls::ClientConnection, TcpStream>> {
    let mut roots = rustls::RootCertStore::empty();
    for cert in pem_certs(ca_pem) {
        roots.add(cert).unwrap();
    }
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots);
    let config = match client {
        Some((cert_pem, key_pem)) => builder
            .with_client_auth_cert(pem_certs(cert_pem), pem_key(key_pem))
            .unwrap(),
        None => builder.with_no_client_auth(),
    };
    let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let conn = rustls::ClientConnection::new(Arc::new(config), name).unwrap();
    let sock = TcpStream::connect(addr)?;
    sock.set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut tls = rustls::StreamOwned::new(conn, sock);
    tls.conn.complete_io(&mut tls.sock)?;
    Ok(tls)
}

/// GET /v1/health over mTLS; Ok(status) or Err when the handshake /
/// connection is rejected.
fn https_health(addr: SocketAddr, pki: &Pki, client: Option<(&str, &str)>) -> std::io::Result<u16> {
    let mut tls = tls_connect(addr, &pki.ca_pem, client)?;
    tls.write_all(b"GET /v1/health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")?;
    tls.flush()?;
    let mut raw = String::new();
    tls.read_to_string(&mut raw)?;
    raw.split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("no HTTP status in {raw:?}"),
            )
        })
}

fn write_pki_files(dir: &std::path::Path, pki: &Pki) -> (PathBuf, PathBuf, PathBuf) {
    let cert = dir.join("server-cert.pem");
    let key = dir.join("server-key.pem");
    let ca = dir.join("client-ca.pem");
    std::fs::write(&cert, &pki.server_cert_pem).unwrap();
    std::fs::write(&key, &pki.server_key_pem).unwrap();
    std::fs::write(&ca, &pki.ca_pem).unwrap();
    (cert, key, ca)
}

#[test]
fn mtls_required_rejects_no_cert_and_wrong_ca_accepts_valid() {
    let dir = temp_dir("mtls-required");
    let pki = make_pki();
    let (cert, key, ca) = write_pki_files(&dir, &pki);
    let mut config = base_config(dir.join("data"));
    config.tls_cert = Some(cert);
    config.tls_key = Some(key);
    config.tls_client_ca = Some(ca);
    config.tls_require_client_cert = true;
    config.tls_require = true;
    config.pg_port = Some(0);
    let handle = start(config).unwrap();
    let http = handle.http_addr.unwrap();

    // Valid client certificate: HTTPS works.
    let status = https_health(
        http,
        &pki,
        Some((&pki.client_cert_pem, &pki.client_key_pem)),
    )
    .unwrap();
    assert_eq!(status, 200);
    // No client certificate: rejected.
    assert!(
        https_health(http, &pki, None).is_err(),
        "required mTLS must reject certificate-less clients"
    );
    // Wrong-CA client certificate: rejected.
    assert!(
        https_health(
            http,
            &pki,
            Some((&pki.wrong_client_cert_pem, &pki.wrong_client_key_pem)),
        )
        .is_err(),
        "required mTLS must reject wrong-CA client certificates"
    );

    // VZP listener: HELLO over mTLS with a valid cert; without one
    // the handshake/connection fails before any protocol reply.
    let hello = vazi_protocol::Hello {
        min_version: 1,
        max_version: 1,
        database: String::new(),
        schema_revision: None,
        client_name: "mtls-test".to_string(),
        client_version: "0.1.0".to_string(),
        allow_retired: false,
    };
    {
        let mut tls = tls_connect(
            handle.addr,
            &pki.ca_pem,
            Some((&pki.client_cert_pem, &pki.client_key_pem)),
        )
        .unwrap();
        vazi_protocol::write_frame(&mut tls, vazi_protocol::msg::HELLO, &hello.encode()).unwrap();
        let frame = vazi_protocol::read_frame(&mut tls, vazi_protocol::DEFAULT_MAX_FRAME)
            .unwrap()
            .expect("HELLO_OK frame");
        assert_eq!(frame.msg_type, vazi_protocol::msg::HELLO_OK);
    }
    {
        // No cert: either the handshake errors or the first read does.
        let rejected = match tls_connect(handle.addr, &pki.ca_pem, None) {
            Err(_) => true,
            Ok(mut tls) => {
                let _ = vazi_protocol::write_frame(
                    &mut tls,
                    vazi_protocol::msg::HELLO,
                    &hello.encode(),
                );
                !matches!(
                    vazi_protocol::read_frame(&mut tls, vazi_protocol::DEFAULT_MAX_FRAME),
                    Ok(Some(frame)) if frame.msg_type == vazi_protocol::msg::HELLO_OK
                )
            }
        };
        assert!(rejected, "VZP must reject certificate-less clients");
    }

    // PG-wire listener: SSLRequest upgrade, then the same mTLS
    // handshake enforcement.
    let pg = handle.pg_addr.unwrap();
    let pg_tls = |client: Option<(&str, &str)>| -> std::io::Result<()> {
        let mut sock = TcpStream::connect(pg)?;
        sock.set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut packet = Vec::new();
        packet.extend_from_slice(&8u32.to_be_bytes());
        packet.extend_from_slice(&80877103u32.to_be_bytes()); // SSLRequest
        sock.write_all(&packet)?;
        let mut reply = [0u8; 1];
        sock.read_exact(&mut reply)?;
        assert_eq!(reply[0], b'S', "server must accept SSL upgrade");
        // Handshake over the same socket.
        let mut roots = rustls::RootCertStore::empty();
        for cert in pem_certs(&pki.ca_pem) {
            roots.add(cert).unwrap();
        }
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let builder = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots);
        let config = match client {
            Some((cert_pem, key_pem)) => builder
                .with_client_auth_cert(pem_certs(cert_pem), pem_key(key_pem))
                .unwrap(),
            None => builder.with_no_client_auth(),
        };
        let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
        let conn = rustls::ClientConnection::new(Arc::new(config), name).unwrap();
        let mut tls = rustls::StreamOwned::new(conn, sock);
        tls.conn.complete_io(&mut tls.sock)?;
        // Prove the channel works: send a startup packet and expect
        // an auth request / error response, not a dropped socket.
        let mut startup = Vec::new();
        let body = b"user\0admin\0database\0vazi_test\0\0";
        startup.extend_from_slice(&((8 + body.len()) as u32).to_be_bytes());
        startup.extend_from_slice(&196608u32.to_be_bytes()); // protocol 3.0
        startup.extend_from_slice(body);
        tls.write_all(&startup)?;
        tls.flush()?;
        let mut buf = [0u8; 1];
        tls.read_exact(&mut buf)?;
        Ok(())
    };
    pg_tls(Some((&pki.client_cert_pem, &pki.client_key_pem)))
        .expect("PG mTLS with valid client cert must connect");
    assert!(
        pg_tls(None).is_err(),
        "PG mTLS required must reject certificate-less clients"
    );

    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn mtls_optional_allows_no_cert_but_verifies_presented() {
    let dir = temp_dir("mtls-optional");
    let pki = make_pki();
    let (cert, key, ca) = write_pki_files(&dir, &pki);
    let mut config = base_config(dir.join("data"));
    config.tls_cert = Some(cert);
    config.tls_key = Some(key);
    config.tls_client_ca = Some(ca);
    config.tls_require_client_cert = false;
    let handle = start(config).unwrap();
    let http = handle.http_addr.unwrap();

    assert_eq!(https_health(http, &pki, None).unwrap(), 200);
    assert_eq!(
        https_health(
            http,
            &pki,
            Some((&pki.client_cert_pem, &pki.client_key_pem)),
        )
        .unwrap(),
        200
    );
    // A presented-but-invalid certificate is still rejected.
    assert!(
        https_health(
            http,
            &pki,
            Some((&pki.wrong_client_cert_pem, &pki.wrong_client_key_pem)),
        )
        .is_err(),
        "optional mTLS must still verify presented certificates"
    );
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn mtls_config_validation_fails_closed() {
    let dir = temp_dir("mtls-config");
    // require_client_cert without a client CA.
    let mut config = base_config(dir.join("a"));
    config.tls_self_signed = true;
    config.tls_require_client_cert = true;
    assert!(start(config).is_err());
    // client CA without server TLS.
    let mut config = base_config(dir.join("b"));
    config.tls_client_ca = Some(dir.join("ca.pem"));
    assert!(start(config).is_err());
    // Config file + env names parse.
    let mut config = ServerConfig::default();
    config.set("tls_client_ca", "/tmp/ca.pem").unwrap();
    config.set("tls_require_client_cert", "true").unwrap();
    config.set("wal_archive_dir", "/tmp/archive").unwrap();
    config.set("wal_archive_interval_secs", "5").unwrap();
    assert_eq!(config.tls_client_ca, Some(PathBuf::from("/tmp/ca.pem")));
    assert!(config.tls_require_client_cert);
    assert_eq!(config.wal_archive_dir, Some(PathBuf::from("/tmp/archive")));
    assert_eq!(config.wal_archive_interval_secs, 5);
    config.set("wal_archive_interval_secs", "0").unwrap();
    assert!(config.validate().is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// WAL archiving + lock
// ---------------------------------------------------------------------------

fn http_json(addr: SocketAddr, path: &str) -> Json {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    // admin / ops-admin-password
    let auth = "Basic YWRtaW46b3BzLWFkbWluLXBhc3N3b3Jk";
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nAuthorization: {auth}\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    let body = raw.split_once("\r\n\r\n").unwrap().1;
    parse(body).unwrap()
}

fn wait_for_archive(archive_dir: &std::path::Path, min_last_lsn: u64) -> PathBuf {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Ok(entries) = std::fs::read_dir(archive_dir) {
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().into_owned();
                if let Some(stem) = name
                    .strip_prefix("wal-")
                    .and_then(|s| s.strip_suffix(".log"))
                {
                    if let Some((_, last)) = stem.split_once('-') {
                        if last.parse::<u64>().unwrap_or(0) >= min_last_lsn {
                            return entry.path();
                        }
                    }
                }
            }
        }
        assert!(Instant::now() < deadline, "archive did not appear in time");
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn continuous_wal_archiving_and_second_server_lock() {
    let dir = temp_dir("wal-archive");
    let data = dir.join("data");
    let archive = dir.join("archive");
    let mut config = base_config(data.clone());
    config.wal_archive_dir = Some(archive.clone());
    config.wal_archive_interval_secs = 1;
    let handle: ServerHandle = start(config).unwrap();

    // A second server on the same data directory fails immediately,
    // naming the holder.
    let mut second = base_config(data.clone());
    second.http_port = Some(0);
    let err = start(second).err().expect("second server must fail");
    assert!(
        err.message.contains("already open"),
        "lock error must explain: {err}"
    );

    // Write rows through the engine; the archiver snapshots the WAL.
    {
        let mut session = handle.db.session();
        session
            .execute("CREATE TABLE t (id BIGINT PRIMARY KEY, name TEXT)", &[])
            .unwrap();
        session
            .execute("INSERT INTO t VALUES (1, 'one')", &[])
            .unwrap();
        session.disconnect();
    }
    let lsn = handle.db.engine().current_lsn();
    let archived = wait_for_archive(&archive, lsn);
    assert!(archived.exists());
    let sidecar = PathBuf::from(format!("{}.sha256", archived.display()));
    assert!(sidecar.exists(), "archive sidecar checksum written");

    // Health + metrics expose archiving state.
    let http = handle.http_addr.unwrap();
    let health = http_json(http, "/v1/health");
    assert_eq!(health.get("wal_archiving"), Some(&Json::Bool(true)));
    assert_eq!(
        health.get("wal_archive_health").and_then(|v| v.as_str()),
        Some("ok")
    );
    let metrics = http_json(http, "/v1/metrics");
    assert!(
        metrics
            .get("wal_archive_total")
            .and_then(|v| v.as_u64())
            .unwrap_or(0)
            >= 1
    );
    assert_eq!(
        metrics
            .get("wal_archive_errors_total")
            .and_then(|v| v.as_u64()),
        Some(0)
    );
    assert!(
        metrics
            .get("wal_archive_last_lsn")
            .and_then(|v| v.as_u64())
            .unwrap_or(0)
            >= lsn
    );

    // Archive failure is visible, never fatal: replace the archive
    // directory with a regular file so the next snapshot fails.
    std::fs::remove_dir_all(&archive).unwrap();
    std::fs::write(&archive, b"not a directory").unwrap();
    {
        let mut session = handle.db.session();
        session
            .execute("INSERT INTO t VALUES (2, 'two')", &[])
            .unwrap();
        session.disconnect();
    }
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let health = http_json(http, "/v1/health");
        if health.get("wal_archive_health").and_then(|v| v.as_str()) == Some("error") {
            break;
        }
        assert!(Instant::now() < deadline, "archive failure not surfaced");
        std::thread::sleep(Duration::from_millis(200));
    }
    // Server still serves queries while archiving is broken.
    let metrics = http_json(http, "/v1/metrics");
    assert!(
        metrics
            .get("wal_archive_errors_total")
            .and_then(|v| v.as_u64())
            .unwrap_or(0)
            >= 1
    );
    assert!(metrics.get("wal_archive_last_error").is_some());

    handle.shutdown();
    // After shutdown the directory can be opened again (lock freed).
    let mut config = base_config(data);
    config.http_port = Some(0);
    let handle = start(config).unwrap();
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn mtls_crl_rejects_revoked_client_cert_accepts_valid() {
    // CA + server + two client certs with known serials; the CRL
    // revokes only the first client.
    let (ca, ca_key) = make_ca("vazi-crl-ca");
    let (server_cert_pem, server_key_pem) = make_leaf(
        "localhost",
        vec!["localhost".to_string(), "127.0.0.1".to_string()],
        rcgen::ExtendedKeyUsagePurpose::ServerAuth,
        &ca,
        &ca_key,
    );
    let make_client = |cn: &str, serial: u64| {
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ClientAuth];
        params.key_usages = vec![rcgen::KeyUsagePurpose::DigitalSignature];
        params.serial_number = Some(rcgen::SerialNumber::from(serial));
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, cn);
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = params.signed_by(&key, &ca, &ca_key).unwrap();
        (cert.pem(), key.serialize_pem())
    };
    let (revoked_cert, revoked_key) = make_client("revoked-client", 4242);
    let (valid_cert, valid_key) = make_client("valid-client", 4243);
    let crl = rcgen::CertificateRevocationListParams {
        this_update: rcgen::date_time_ymd(2025, 1, 1),
        next_update: rcgen::date_time_ymd(2035, 1, 1),
        crl_number: rcgen::SerialNumber::from(1),
        issuing_distribution_point: None,
        revoked_certs: vec![rcgen::RevokedCertParams {
            serial_number: rcgen::SerialNumber::from(4242),
            revocation_time: rcgen::date_time_ymd(2025, 6, 1),
            reason_code: Some(rcgen::RevocationReason::KeyCompromise),
            invalidity_date: None,
        }],
        key_identifier_method: rcgen::KeyIdMethod::Sha256,
    }
    .signed_by(&ca, &ca_key)
    .unwrap();

    let dir = temp_dir("mtls-crl");
    let cert = dir.join("server-cert.pem");
    let key = dir.join("server-key.pem");
    let ca_path = dir.join("client-ca.pem");
    let crl_path = dir.join("client.crl.pem");
    std::fs::write(&cert, &server_cert_pem).unwrap();
    std::fs::write(&key, &server_key_pem).unwrap();
    std::fs::write(&ca_path, ca.pem()).unwrap();
    std::fs::write(&crl_path, crl.pem().unwrap()).unwrap();

    let mut config = base_config(dir.join("data"));
    config.tls_cert = Some(cert);
    config.tls_key = Some(key);
    config.tls_client_ca = Some(ca_path);
    config.tls_client_crl = Some(crl_path);
    config.tls_require_client_cert = true;
    config.tls_require = true;
    let handle = start(config).unwrap();
    let http = handle.http_addr.unwrap();
    let pki = Pki {
        ca_pem: ca.pem(),
        server_cert_pem,
        server_key_pem,
        client_cert_pem: valid_cert.clone(),
        client_key_pem: valid_key.clone(),
        wrong_client_cert_pem: revoked_cert.clone(),
        wrong_client_key_pem: revoked_key.clone(),
    };
    // Valid (unrevoked) client certificate: accepted.
    assert_eq!(
        https_health(http, &pki, Some((&valid_cert, &valid_key))).unwrap(),
        200
    );
    // Revoked client certificate: handshake rejected.
    assert!(
        https_health(http, &pki, Some((&revoked_cert, &revoked_key))).is_err(),
        "revoked client certificate must be rejected"
    );
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}
