//! Phase B TLS live test: self-signed server cert, VZP + REST over
//! TLS with CA pinning, plaintext client rejected, wrong CA rejected.

use std::path::PathBuf;
use vazi_rs::{ConnectOptions, RestClient, Role, Value, VaziClient};
use vazi_server::auth::AuthStore;
use vazi_server::{start, ServerConfig};

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "vazi-tls-test-{}-{tag}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn tls_evp_and_rest_with_pinned_self_signed_cert() {
    let dir = temp_dir("live");
    {
        let db = vazi_sql::VaziDb::open(&dir).unwrap();
        let mut s = db.session();
        s.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, name TEXT)", &[])
            .unwrap();
        s.execute("INSERT INTO t VALUES (1, 'tls-row')", &[])
            .unwrap();
        s.disconnect();
    }
    let auth = AuthStore::open_with_params(&dir, 1000, vazi_crypto::Argon2Params::fast_for_tests())
        .unwrap();
    auth.create_user("admin", "tls-admin-password", Role::Admin)
        .unwrap();
    drop(auth);

    let config = ServerConfig {
        port: 0,
        data_dir: dir.clone(),
        http_port: Some(0),
        tls_self_signed: true,
        tls_require: true,
        argon2_m_kib: 256,
        argon2_t_cost: 1,
        ..Default::default()
    };
    let handle = start(config).unwrap();
    let cert = dir.join("tls").join("cert.pem");
    assert!(cert.exists(), "self-signed cert generated");
    let evp_port = handle.addr.port();
    let http_port = handle.http_addr.unwrap().port();

    // VZP over TLS with pinned cert + hostname verification.
    let mut client = VaziClient::connect(
        ConnectOptions::new("localhost", evp_port)
            .username("admin")
            .password("tls-admin-password".to_string())
            .tls_ca(cert.clone()),
    )
    .unwrap();
    let result = client
        .query("SELECT name FROM t WHERE id = 1", &[])
        .unwrap();
    assert_eq!(result.rows[0][0], Value::Text("tls-row".into()));
    client.close().unwrap();

    // REST over HTTPS.
    let rest = RestClient::new("localhost", http_port)
        .basic("admin", "tls-admin-password")
        .tls_ca(cert.clone());
    let health = rest.health().unwrap();
    assert_eq!(health.get("status").and_then(|v| v.as_str()), Some("ok"));

    // Plaintext VZP client against the TLS listener fails.
    let plain = VaziClient::connect(
        ConnectOptions::new("localhost", evp_port)
            .username("admin")
            .password("tls-admin-password".to_string()),
    );
    assert!(plain.is_err(), "plaintext must not speak to a TLS listener");

    // Wrong CA (a different self-signed cert) fails verification.
    let other_dir = temp_dir("other-ca");
    let (other_cert, _) = vazi_server::tls::ensure_self_signed(&other_dir, &[]).unwrap();
    let wrong_ca = VaziClient::connect(
        ConnectOptions::new("localhost", evp_port)
            .username("admin")
            .password("tls-admin-password".to_string())
            .tls_ca(other_cert),
    );
    assert!(wrong_ca.is_err(), "wrong CA must fail verification");

    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&other_dir);
}
