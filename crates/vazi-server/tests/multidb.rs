//! Multi-database isolation e2e (wave 2A): CREATE/DROP DATABASE via
//! SQL + HTTP admin API, per-database data isolation, per-database
//! access grants, VZP HELLO database selection, persistence across
//! restart. Primary database behaviour is unchanged.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use vazi_protocol::msg;
use vazi_protocol::{
    read_frame, write_frame, ErrorMessage, Hello, HelloOk, Reader, Writer, DEFAULT_MAX_FRAME,
};
use vazi_server::json::{parse, Json};
use vazi_server::{start, ServerConfig, ServerHandle};

static COUNTER: AtomicU64 = AtomicU64::new(0);
const ADMIN_PW: &str = "multidb-admin-password";

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "vazi-multidb-test-{}-{tag}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn start_server(dir: &Path) -> ServerHandle {
    start(ServerConfig {
        port: 0,
        http_port: Some(0),
        pg_port: None,
        data_dir: dir.to_path_buf(),
        database: Some("primary_db".to_string()),
        pbkdf2_iterations: 1000,
        admin_password: Some(ADMIN_PW.to_string()),
        ..Default::default()
    })
    .unwrap()
}

fn b64(data: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in data.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        out.push(TABLE[(b[0] >> 2) as usize] as char);
        out.push(TABLE[(((b[0] & 3) << 4) | (b[1] >> 4)) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[(((b[1] & 0xF) << 2) | (b[2] >> 6)) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(b[2] & 0x3F) as usize] as char
        } else {
            '='
        });
    }
    out
}

fn basic(user: &str, password: &str) -> String {
    format!("Basic {}", b64(format!("{user}:{password}").as_bytes()))
}

fn http(addr: SocketAddr, method: &str, path: &str, auth: &str, body: Option<&str>) -> (u16, Json) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let body = body.unwrap_or("");
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\
         Authorization: {auth}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    let (head, body) = raw.split_once("\r\n\r\n").expect("http response");
    let status: u16 = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, parse(body).unwrap_or_else(|_| Json::str(body)))
}

fn query(addr: SocketAddr, auth: &str, sql: &str, database: Option<&str>) -> (u16, Json) {
    let mut fields = vec![("sql", Json::str(sql))];
    if let Some(db) = database {
        fields.push(("database", Json::str(db)));
    }
    let body = Json::obj(fields).to_string_compact();
    http(addr, "POST", "/v1/query", auth, Some(&body))
}

fn first_cell(json: &Json) -> Option<String> {
    json.get("rows")
        .and_then(|r| match r {
            Json::Array(rows) => rows.first().cloned(),
            _ => None,
        })
        .and_then(|row| match row {
            Json::Array(cells) => cells.first().cloned(),
            _ => None,
        })
        .and_then(|cell| cell.as_str().map(|s| s.to_string()))
}

/// Raw VZP session: HELLO(database) + AUTH + one QUERY; returns
/// (hello_ok database, result first-cell or error message).
fn vzp_query(
    addr: SocketAddr,
    database: &str,
    user: &str,
    password: &str,
    sql: &str,
) -> Result<(String, Option<String>), String> {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let hello = Hello {
        min_version: 1,
        max_version: 1,
        database: database.to_string(),
        schema_revision: None,
        client_name: "multidb-test".to_string(),
        client_version: "0.1".to_string(),
        allow_retired: false,
    };
    write_frame(&mut stream, msg::HELLO, &hello.encode()).unwrap();
    let frame = read_frame(&mut stream, DEFAULT_MAX_FRAME)
        .unwrap()
        .expect("hello reply");
    if frame.msg_type == msg::ERROR {
        return Err(ErrorMessage::decode(&frame.payload).unwrap().message);
    }
    assert_eq!(frame.msg_type, msg::HELLO_OK);
    let hello_ok = HelloOk::decode(&frame.payload).unwrap();

    let mut w = Writer::new();
    w.string(user).string(password);
    write_frame(&mut stream, msg::AUTH, &w.buf).unwrap();
    let frame = read_frame(&mut stream, DEFAULT_MAX_FRAME)
        .unwrap()
        .expect("auth reply");
    if frame.msg_type == msg::ERROR {
        return Err(ErrorMessage::decode(&frame.payload).unwrap().message);
    }
    assert_eq!(frame.msg_type, msg::AUTH_OK);

    let mut w = Writer::new();
    w.string(sql).values(&[]);
    write_frame(&mut stream, msg::QUERY, &w.buf).unwrap();
    let mut first: Option<String> = None;
    loop {
        let frame = read_frame(&mut stream, DEFAULT_MAX_FRAME)
            .unwrap()
            .expect("query reply");
        match frame.msg_type {
            msg::RESULT_BEGIN => {}
            msg::ROW_BATCH => {
                let mut r = Reader::new(&frame.payload);
                let count = r.u32().unwrap();
                for _ in 0..count {
                    let row = r.values().unwrap();
                    if first.is_none() {
                        if let Some(vazi_types::Value::Text(s)) = row.first() {
                            first = Some(s.clone());
                        }
                    }
                }
            }
            msg::RESULT_END => break,
            msg::ERROR => {
                return Err(ErrorMessage::decode(&frame.payload).unwrap().message);
            }
            other => panic!("unexpected frame {other}"),
        }
    }
    Ok((hello_ok.database, first))
}

#[test]
fn multi_database_isolation_grants_and_lifecycle() {
    let dir = temp_dir("lifecycle");
    let handle = start_server(&dir);
    let http_addr = handle.http_addr.unwrap();
    let admin = basic("admin", ADMIN_PW);

    // Create a non-admin user via the admin API.
    let (status, _) = http(
        http_addr,
        "POST",
        "/v1/admin/users",
        &admin,
        Some(r#"{"username":"alice","password":"alice-password-1","role":"readwrite"}"#),
    );
    assert_eq!(status, 201);
    let alice = basic("alice", "alice-password-1");

    // CREATE DATABASE via SQL (admin) and via HTTP admin API.
    let (status, json) = query(http_addr, &admin, "CREATE DATABASE shop", None);
    assert_eq!(status, 200, "{json:?}");
    let (status, json) = http(
        http_addr,
        "POST",
        "/v1/databases",
        &admin,
        Some(r#"{"name":"blog"}"#),
    );
    assert_eq!(status, 201, "{json:?}");
    // Duplicate + invalid + non-admin attempts fail.
    assert_eq!(
        query(http_addr, &admin, "CREATE DATABASE shop", None).0,
        400
    );
    assert_eq!(
        query(
            http_addr,
            &admin,
            "CREATE DATABASE IF NOT EXISTS shop",
            None
        )
        .0,
        200
    );
    assert_eq!(
        query(http_addr, &alice, "CREATE DATABASE evil", None).0,
        403
    );
    assert_eq!(
        http(
            http_addr,
            "POST",
            "/v1/databases",
            &alice,
            Some(r#"{"name":"evil"}"#)
        )
        .0,
        403
    );
    assert_eq!(handle.list_databases(), vec!["primary_db", "blog", "shop"]);

    // Same table name, different data per database: isolation.
    for (db, value) in [
        (None, "primary"),
        (Some("shop"), "shop"),
        (Some("blog"), "blog"),
    ] {
        assert_eq!(
            query(
                http_addr,
                &admin,
                "CREATE TABLE items (id BIGINT PRIMARY KEY, label TEXT)",
                db
            )
            .0,
            200
        );
        assert_eq!(
            query(
                http_addr,
                &admin,
                &format!("INSERT INTO items VALUES (1, '{value}')"),
                db
            )
            .0,
            200
        );
    }
    for (db, value) in [
        (None, "primary"),
        (Some("shop"), "shop"),
        (Some("blog"), "blog"),
    ] {
        let (status, json) = query(http_addr, &admin, "SELECT label FROM items", db);
        assert_eq!(status, 200);
        assert_eq!(first_cell(&json).as_deref(), Some(value), "db {db:?}");
    }
    // A table created only in shop is invisible elsewhere.
    query(
        http_addr,
        &admin,
        "CREATE TABLE only_shop (id BIGINT PRIMARY KEY)",
        Some("shop"),
    );
    assert_ne!(
        query(http_addr, &admin, "SELECT * FROM only_shop", None).0,
        200
    );
    assert_ne!(
        query(http_addr, &admin, "SELECT * FROM only_shop", Some("blog")).0,
        200
    );

    // Per-database grants: alice has primary access (historical) but
    // no shop access until granted; blog stays denied.
    assert_eq!(
        query(http_addr, &alice, "SELECT label FROM items", None).0,
        200
    );
    assert_eq!(
        query(http_addr, &alice, "SELECT label FROM items", Some("shop")).0,
        403
    );
    assert_eq!(
        query(
            http_addr,
            &admin,
            "GRANT ACCESS ON DATABASE shop TO alice",
            None
        )
        .0,
        200
    );
    let (status, json) = query(http_addr, &alice, "SELECT label FROM items", Some("shop"));
    assert_eq!(status, 200);
    assert_eq!(first_cell(&json).as_deref(), Some("shop"));
    assert_eq!(
        query(http_addr, &alice, "SELECT label FROM items", Some("blog")).0,
        403
    );
    // List/detail reflect all databases + grants.
    let (status, json) = http(http_addr, "GET", "/v1/databases", &admin, None);
    assert_eq!(status, 200);
    let text = json.to_string_compact();
    assert!(
        text.contains("\"shop\"") && text.contains("\"blog\"") && text.contains("alice"),
        "{text}"
    );
    // Alice's list contains only databases she may access
    // (primary + granted shop), never blog's schema summary.
    let (status, json) = http(http_addr, "GET", "/v1/databases", &alice, None);
    assert_eq!(status, 200);
    let text = json.to_string_compact();
    assert!(text.contains("\"shop\""), "{text}");
    assert!(!text.contains("\"blog\""), "{text}");
    assert_eq!(
        http(http_addr, "GET", "/v1/databases/shop", &alice, None).0,
        200
    );
    assert_eq!(
        http(http_addr, "GET", "/v1/databases/blog", &alice, None).0,
        403
    );
    assert_eq!(
        http(http_addr, "GET", "/v1/databases/nope", &admin, None).0,
        404
    );

    // VZP: HELLO selects the database; grant enforced at AUTH.
    let (db_name, cell) = vzp_query(
        handle.addr,
        "shop",
        "alice",
        "alice-password-1",
        "SELECT label FROM items",
    )
    .unwrap();
    assert_eq!(db_name, "shop");
    assert_eq!(cell.as_deref(), Some("shop"));
    let err = vzp_query(
        handle.addr,
        "blog",
        "alice",
        "alice-password-1",
        "SELECT label FROM items",
    )
    .unwrap_err();
    assert!(err.contains("no access"), "{err}");
    // Unknown database in HELLO still rejected.
    assert!(vzp_query(handle.addr, "nope", "admin", ADMIN_PW, "SELECT 1").is_err());
    // CREATE DATABASE over VZP too.
    let (_, _) = vzp_query(handle.addr, "", "admin", ADMIN_PW, "CREATE DATABASE vzpdb").unwrap();
    assert!(handle.list_databases().contains(&"vzpdb".to_string()));

    // REST transaction on an extra database.
    let (status, json) = http(
        http_addr,
        "POST",
        "/v1/transactions",
        &admin,
        Some(r#"{"database":"shop"}"#),
    );
    assert_eq!(status, 201, "{json:?}");
    let txn_id = json.get("id").unwrap().as_str().unwrap().to_string();
    let (status, _) = http(
        http_addr,
        "POST",
        &format!("/v1/transactions/{txn_id}/query"),
        &admin,
        Some(r#"{"sql":"INSERT INTO items VALUES (2, 'txn-shop')"}"#),
    );
    assert_eq!(status, 200);
    let (status, _) = http(
        http_addr,
        "POST",
        &format!("/v1/transactions/{txn_id}/commit"),
        &admin,
        Some("{}"),
    );
    assert_eq!(status, 200);
    let (_, json) = query(
        http_addr,
        &admin,
        "SELECT label FROM items WHERE id = 2",
        Some("shop"),
    );
    assert_eq!(first_cell(&json).as_deref(), Some("txn-shop"));
    assert_eq!(
        query(
            http_addr,
            &admin,
            "SELECT label FROM items WHERE id = 2",
            None
        )
        .1
        .get("rows")
        .map(|r| r.to_string_compact()),
        Some("[]".to_string()),
        "txn write must not leak into primary"
    );

    // Revoke, then drop blog via HTTP and vzpdb via SQL; primary drop refused.
    assert_eq!(
        query(
            http_addr,
            &admin,
            "REVOKE ACCESS ON DATABASE shop FROM alice",
            None
        )
        .0,
        200
    );
    assert_eq!(
        query(http_addr, &alice, "SELECT label FROM items", Some("shop")).0,
        403
    );
    assert_eq!(
        http(http_addr, "DELETE", "/v1/databases/blog", &admin, None).0,
        200
    );
    assert_eq!(query(http_addr, &admin, "DROP DATABASE vzpdb", None).0, 200);
    assert_ne!(
        http(
            http_addr,
            "DELETE",
            "/v1/databases/primary_db",
            &admin,
            None
        )
        .0,
        200
    );
    assert_eq!(handle.list_databases(), vec!["primary_db", "shop"]);
    assert!(!dir.join("databases/blog").exists());

    handle.shutdown();

    // Restart: extra database + its data reopen from disk.
    let handle = start_server(&dir);
    assert_eq!(handle.list_databases(), vec!["primary_db", "shop"]);
    let http_addr = handle.http_addr.unwrap();
    let (status, json) = query(
        http_addr,
        &admin,
        "SELECT label FROM items WHERE id = 1",
        Some("shop"),
    );
    assert_eq!(status, 200);
    assert_eq!(first_cell(&json).as_deref(), Some("shop"));
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn server_handle_admin_api_and_drop_with_active_session() {
    let dir = temp_dir("handle");
    let handle = start_server(&dir);
    let db = handle.create_database("tenant1").unwrap();
    assert_eq!(db.database_name(), "tenant1");
    assert!(handle.create_database("tenant1").is_err());
    assert!(handle.create_database("primary_db").is_err());
    assert!(handle.create_database("../escape").is_err());
    handle.grant_database_access("tenant1", "bob").unwrap();

    // Active session blocks drop.
    let mut session = db.session();
    session
        .execute("CREATE TABLE t (id BIGINT PRIMARY KEY)", &[])
        .unwrap();
    assert!(handle.drop_database("tenant1").is_err());
    session.disconnect();
    drop(session);
    drop(db);
    handle.drop_database("tenant1").unwrap();
    assert_eq!(handle.list_databases(), vec!["primary_db"]);
    assert!(handle.database("tenant1").is_none());
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}
