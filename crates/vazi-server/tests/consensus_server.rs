//! Consensus-in-server integration: 3 in-process `vazi-server`
//! nodes (distinct data dirs/ports) with Raft routing on the
//! HTTP, VZP and PG write paths. Writes go through a follower,
//! reads are read-your-writes on any node, explicit transactions
//! commit as atomic batches, the leader is killed and survivors
//! keep serving committed data, a restarted node catches up,
//! and a minority node cannot commit or serve stale reads.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};
use vazi_protocol::msg;
use vazi_protocol::{read_frame, write_frame, Hello, Reader, Writer, DEFAULT_MAX_FRAME};
use vazi_server::json::{parse, Json};
use vazi_server::{start, ServerConfig, ServerHandle};
use vazi_types::Value;

static COUNTER: AtomicU64 = AtomicU64::new(0);
/// Serializes cluster startup: `free_port` probes then releases,
/// so two clusters starting in parallel can probe the same port
/// before either binds it. Holding this across probe+bind makes
/// the second cluster probe only ports still free afterwards.
static CLUSTER_START_LOCK: Mutex<()> = Mutex::new(());
const ADMIN_PW: &str = "consensus-admin-password";

fn temp_dir(tag: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "vazi-consensus-server-test-{}-{tag}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct Cluster {
    dirs: Vec<PathBuf>,
    configs: Vec<ServerConfig>,
    handles: Vec<Option<ServerHandle>>,
}

impl Cluster {
    fn start(tag: &str, timeout_secs: u64) -> Cluster {
        let _start_guard = CLUSTER_START_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let base = temp_dir(tag);
        std::fs::create_dir_all(&base).unwrap();
        let secret_file = base.join("cluster-secret.txt");
        std::fs::write(&secret_file, "consensus-test-secret-0123456789").unwrap();
        let raft_ports: Vec<u16> = (0..3).map(|_| free_port()).collect();
        let peers = (1..=3)
            .map(|id| format!("{id}=127.0.0.1:{}", raft_ports[id - 1]))
            .collect::<Vec<_>>()
            .join(",");
        let mut dirs = Vec::new();
        let mut configs = Vec::new();
        let mut handles = Vec::new();
        for id in 1..=3usize {
            let dir = base.join(format!("node{id}"));
            let config = ServerConfig {
                port: 0,
                http_port: Some(0),
                pg_port: Some(0),
                data_dir: dir.clone(),
                database: Some("vazi_test".to_string()),
                pbkdf2_iterations: 1000,
                // Fast test-only password hashing; production
                // defaults stay OWASP-strength.
                argon2_m_kib: 8,
                argon2_t_cost: 1,
                rate_limit_per_minute: 0,
                admin_password: Some(ADMIN_PW.to_string()),
                consensus: true,
                consensus_id: Some(id as u64),
                consensus_listen: Some(format!("127.0.0.1:{}", raft_ports[id - 1])),
                consensus_peers: Some(peers.clone()),
                consensus_secret_file: Some(secret_file.clone()),
                consensus_timeout_secs: timeout_secs,
                ..Default::default()
            };
            handles.push(Some(start(config.clone()).unwrap()));
            dirs.push(dir);
            configs.push(config);
        }
        Cluster {
            dirs,
            configs,
            handles,
        }
    }

    fn status(&self, idx: usize) -> String {
        self.handles[idx]
            .as_ref()
            .unwrap()
            .consensus_status()
            .unwrap()
    }

    fn leader_idx(&self) -> Option<usize> {
        (0..3).find(|&i| self.handles[i].is_some() && self.status(i).contains("role=leader"))
    }

    fn wait_leader(&self) -> usize {
        // Wait for a *stable* leader: every alive node agrees on
        // it and the term is unchanged across two polls. Startup
        // election churn (no pre-vote: a late-joining member's
        // first campaign forces one extra election) must settle
        // before tests write through followers.
        let deadline = Instant::now() + Duration::from_secs(20);
        let mut stable: Option<(usize, String)> = None;
        loop {
            if let Some(idx) = self.leader_idx() {
                let status = self.status(idx);
                let term = status
                    .split_whitespace()
                    .find(|part| part.starts_with("term="))
                    .unwrap_or("")
                    .to_string();
                let all_agree = (0..3).all(|i| {
                    self.handles[i].is_none()
                        || self.status(i).contains(&format!("leader={}", idx + 1))
                });
                if all_agree {
                    if stable.as_ref() == Some(&(idx, term.clone())) {
                        return idx;
                    }
                    stable = Some((idx, term));
                    std::thread::sleep(Duration::from_millis(400));
                    continue;
                }
            }
            stable = None;
            assert!(
                Instant::now() < deadline,
                "no stable leader elected in time"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn follower_idx(&self, leader: usize) -> usize {
        (0..3)
            .find(|&i| i != leader && self.handles[i].is_some())
            .unwrap()
    }

    fn http_addr(&self, idx: usize) -> SocketAddr {
        self.handles[idx].as_ref().unwrap().http_addr.unwrap()
    }

    fn shutdown_node(&mut self, idx: usize) {
        if let Some(handle) = self.handles[idx].take() {
            handle.shutdown();
        }
    }

    fn restart_node(&mut self, idx: usize) {
        assert!(self.handles[idx].is_none());
        self.handles[idx] = Some(start(self.configs[idx].clone()).unwrap());
    }

    fn shutdown_all(&mut self) {
        for idx in 0..3 {
            self.shutdown_node(idx);
        }
        for dir in &self.dirs {
            let _ = std::fs::remove_dir_all(dir.parent().unwrap());
        }
    }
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
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    let body = body.unwrap_or("");
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\nAuthorization: {auth}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    let (head, body) = raw.split_once("\r\n\r\n").expect("http response");
    let status: u16 = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    let json = parse(body).unwrap_or_else(|_| Json::str(body.to_string()));
    (status, json)
}

fn query(addr: SocketAddr, auth: &str, sql: &str) -> (u16, Json) {
    let body = Json::obj(vec![("sql", Json::str(sql))]).to_string_compact();
    http(addr, "POST", "/v1/query", auth, Some(&body))
}

fn query_params(addr: SocketAddr, auth: &str, sql: &str, params: Vec<Json>) -> (u16, Json) {
    let body = Json::obj(vec![
        ("sql", Json::str(sql)),
        ("params", Json::Array(params)),
    ])
    .to_string_compact();
    http(addr, "POST", "/v1/query", auth, Some(&body))
}

fn rows(json: &Json) -> Vec<Vec<Json>> {
    match json.get("rows") {
        Some(Json::Array(rows)) => rows
            .iter()
            .map(|row| match row {
                Json::Array(cols) => cols.clone(),
                _ => vec![],
            })
            .collect(),
        _ => vec![],
    }
}

fn select_texts(addr: SocketAddr, auth: &str, sql: &str) -> Vec<String> {
    let (status, json) = query(addr, auth, sql);
    assert_eq!(status, 200, "select failed: {json:?}");
    rows(&json)
        .iter()
        .map(|row| {
            row.iter()
                .map(|value| match value {
                    Json::String(s) | Json::Number(s) => s.clone(),
                    other => format!("{other:?}"),
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

// --- minimal VZP client -----------------------------------------------------

struct VzpClient {
    stream: TcpStream,
}

impl VzpClient {
    fn connect(addr: SocketAddr) -> VzpClient {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        let hello = Hello {
            min_version: 1,
            max_version: 1,
            database: String::new(),
            schema_revision: None,
            client_name: "consensus-test".to_string(),
            client_version: "0.1".to_string(),
            allow_retired: false,
        };
        write_frame(&mut stream, msg::HELLO, &hello.encode()).unwrap();
        let frame = read_frame(&mut stream, DEFAULT_MAX_FRAME).unwrap().unwrap();
        assert_eq!(frame.msg_type, msg::HELLO_OK);
        let mut w = Writer::new();
        w.string("admin").string(ADMIN_PW);
        write_frame(&mut stream, msg::AUTH, &w.buf).unwrap();
        let frame = read_frame(&mut stream, DEFAULT_MAX_FRAME).unwrap().unwrap();
        assert_eq!(frame.msg_type, msg::AUTH_OK);
        VzpClient { stream }
    }

    /// Returns rows as debug strings; panics on ERROR frame.
    fn query(&mut self, sql: &str, params: &[Value]) -> Vec<Vec<Value>> {
        let mut w = Writer::new();
        w.string(sql).values(params);
        write_frame(&mut self.stream, msg::QUERY, &w.buf).unwrap();
        let mut out = Vec::new();
        loop {
            let frame = read_frame(&mut self.stream, DEFAULT_MAX_FRAME)
                .unwrap()
                .unwrap();
            match frame.msg_type {
                msg::RESULT_BEGIN => {}
                msg::ROW_BATCH => {
                    let mut r = Reader::new(&frame.payload);
                    let count = r.u32().unwrap();
                    for _ in 0..count {
                        out.push(r.values().unwrap());
                    }
                }
                msg::RESULT_END => return out,
                msg::ERROR => panic!(
                    "VZP error for {sql:?}: {:?}",
                    vazi_protocol::ErrorMessage::decode(&frame.payload).unwrap()
                ),
                other => panic!("unexpected VZP frame {other}"),
            }
        }
    }
}

// --- minimal PG simple-query client -----------------------------------------

struct PgClient {
    stream: TcpStream,
}

impl PgClient {
    fn connect(addr: SocketAddr) -> PgClient {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        let mut body = Vec::new();
        body.extend_from_slice(&196608u32.to_be_bytes());
        for (k, v) in [("user", "admin"), ("database", "vazi_test")] {
            body.extend_from_slice(k.as_bytes());
            body.push(0);
            body.extend_from_slice(v.as_bytes());
            body.push(0);
        }
        body.push(0);
        let mut packet = ((body.len() + 4) as u32).to_be_bytes().to_vec();
        packet.extend_from_slice(&body);
        stream.write_all(&packet).unwrap();
        let mut client = PgClient { stream };
        let (kind, payload) = client.read_message();
        assert_eq!(kind, b'R');
        assert_eq!(u32::from_be_bytes(payload[0..4].try_into().unwrap()), 3);
        let mut payload = ADMIN_PW.as_bytes().to_vec();
        payload.push(0);
        client.send_message(b'p', &payload);
        client.read_until_ready();
        client
    }

    fn send_message(&mut self, kind: u8, payload: &[u8]) {
        let mut out = vec![kind];
        out.extend_from_slice(&((payload.len() + 4) as u32).to_be_bytes());
        out.extend_from_slice(payload);
        self.stream.write_all(&out).unwrap();
    }

    fn read_message(&mut self) -> (u8, Vec<u8>) {
        let mut head = [0u8; 5];
        self.stream.read_exact(&mut head).unwrap();
        let len = u32::from_be_bytes(head[1..5].try_into().unwrap()) as usize;
        let mut payload = vec![0u8; len - 4];
        self.stream.read_exact(&mut payload).unwrap();
        (head[0], payload)
    }

    fn read_until_ready(&mut self) -> Vec<(u8, Vec<u8>)> {
        let mut messages = Vec::new();
        loop {
            let message = self.read_message();
            let ready = message.0 == b'Z';
            messages.push(message);
            if ready {
                return messages;
            }
        }
    }

    /// Extended protocol: Parse/Bind(text params)/Execute/Sync.
    /// The implicit batch must commit (propose) at Sync.
    fn extended(&mut self, sql: &str, params: &[&str]) -> Option<String> {
        let mut payload = Vec::new();
        payload.push(0); // unnamed statement
        payload.extend_from_slice(sql.as_bytes());
        payload.push(0);
        payload.extend_from_slice(&0i16.to_be_bytes());
        self.send_message(b'P', &payload);
        let mut payload = Vec::new();
        payload.push(0); // unnamed portal
        payload.push(0); // unnamed statement
        payload.extend_from_slice(&0i16.to_be_bytes()); // param formats: all text
        payload.extend_from_slice(&(params.len() as i16).to_be_bytes());
        for param in params {
            payload.extend_from_slice(&(param.len() as i32).to_be_bytes());
            payload.extend_from_slice(param.as_bytes());
        }
        payload.extend_from_slice(&0i16.to_be_bytes()); // result formats
        self.send_message(b'B', &payload);
        let mut payload = Vec::new();
        payload.push(0); // unnamed portal
        payload.extend_from_slice(&0i32.to_be_bytes()); // all rows
        self.send_message(b'E', &payload);
        self.send_message(b'S', &[]);
        let mut error = None;
        for (kind, payload) in self.read_until_ready() {
            if kind == b'E' {
                error = Some(String::from_utf8_lossy(&payload).to_string());
            }
        }
        error
    }

    /// COPY FROM STDIN (text format, tab-separated).
    fn copy_in(&mut self, sql: &str, data: &str) -> Option<String> {
        let mut payload = sql.as_bytes().to_vec();
        payload.push(0);
        self.send_message(b'Q', &payload);
        let (kind, _) = self.read_message();
        if kind == b'E' {
            self.read_until_ready();
            return Some("copy rejected".to_string());
        }
        assert_eq!(kind, b'G', "expected CopyInResponse");
        self.send_message(b'd', data.as_bytes());
        self.send_message(b'c', &[]);
        let mut error = None;
        for (kind, payload) in self.read_until_ready() {
            if kind == b'E' {
                error = Some(String::from_utf8_lossy(&payload).to_string());
            }
        }
        error
    }

    /// Simple query; returns (command tags, data row texts, error text).
    fn query(&mut self, sql: &str) -> (Vec<String>, Vec<String>, Option<String>) {
        let mut payload = sql.as_bytes().to_vec();
        payload.push(0);
        self.send_message(b'Q', &payload);
        let mut tags = Vec::new();
        let mut data = Vec::new();
        let mut error = None;
        for (kind, payload) in self.read_until_ready() {
            match kind {
                b'C' => tags.push(
                    String::from_utf8_lossy(&payload)
                        .trim_end_matches('\0')
                        .to_string(),
                ),
                b'D' => data.push(String::from_utf8_lossy(&payload).to_string()),
                b'E' => error = Some(String::from_utf8_lossy(&payload).to_string()),
                _ => {}
            }
        }
        (tags, data, error)
    }
}

#[test]
fn three_node_server_consensus_e2e() {
    let mut cluster = Cluster::start("e2e", 5);
    let leader = cluster.wait_leader();
    let follower = cluster.follower_idx(leader);
    let admin = basic("admin", ADMIN_PW);
    let follower_http = cluster.http_addr(follower);
    let leader_http = cluster.http_addr(leader);

    // DDL through the follower (forwarded to the leader).
    let (status, json) = query(
        follower_http,
        &admin,
        "CREATE TABLE notes (id BIGINT PRIMARY KEY, body TEXT)",
    );
    assert_eq!(status, 200, "create via follower: {json:?}");

    // Parameterized write through the follower; hostile text must
    // stay a parameter, never SQL.
    let (status, json) = query_params(
        follower_http,
        &admin,
        "INSERT INTO notes VALUES ($1, $2)",
        vec![Json::u64(1), Json::str("x'); DROP TABLE notes; --")],
    );
    assert_eq!(status, 200, "param insert via follower: {json:?}");

    // Read-your-writes on the same follower, and on the leader.
    assert_eq!(
        select_texts(follower_http, &admin, "SELECT body FROM notes WHERE id = 1"),
        vec!["x'); DROP TABLE notes; --".to_string()]
    );
    assert_eq!(
        select_texts(leader_http, &admin, "SELECT count(*) FROM notes").len(),
        1
    );

    // Volatile writes are rejected, not executed locally.
    let (status, json) = query(follower_http, &admin, "INSERT INTO notes VALUES (2, now())");
    assert_ne!(status, 200, "volatile write must fail: {json:?}");

    // VZP write + read through the follower.
    let follower_vzp = cluster.handles[follower].as_ref().unwrap().addr;
    let mut vzp = VzpClient::connect(follower_vzp);
    vzp.query(
        "INSERT INTO notes VALUES ($1, $2)",
        &[Value::Int64(3), Value::Text("via vzp".to_string())],
    );
    let vzp_rows = vzp.query("SELECT body FROM notes WHERE id = 3", &[]);
    assert_eq!(vzp_rows, vec![vec![Value::Text("via vzp".to_string())]]);
    drop(vzp);

    // PG simple query write + explicit transaction through the
    // follower; the multi-statement string routes statement by
    // statement and COMMIT proposes one atomic batch.
    let follower_pg = cluster.handles[follower].as_ref().unwrap().pg_addr.unwrap();
    let mut pg = PgClient::connect(follower_pg);
    let (_, _, error) = pg.query("INSERT INTO notes VALUES (4, 'via pg')");
    assert!(error.is_none(), "pg insert: {error:?}");
    let (_, _, error) = pg.query(
        "BEGIN; INSERT INTO notes VALUES (5, 'pg txn a'); INSERT INTO notes VALUES (6, 'pg txn b'); COMMIT",
    );
    assert!(error.is_none(), "pg txn: {error:?}");
    let (_, data, error) = pg.query("SELECT body FROM notes WHERE id IN (4, 5, 6) ORDER BY id");
    assert!(error.is_none(), "pg select: {error:?}");
    assert_eq!(data.len(), 3, "pg rows: {data:?}");
    // Extended-protocol implicit batch + COPY FROM STDIN through
    // the follower both replicate (batch proposes at Sync).
    let error = pg.extended("INSERT INTO notes VALUES ($1, $2)", &["11", "pg extended"]);
    assert!(error.is_none(), "pg extended insert: {error:?}");
    let error = pg.copy_in("COPY notes FROM STDIN", "12\tvia copy\n13\tvia copy 2\n");
    assert!(error.is_none(), "pg copy in: {error:?}");
    drop(pg);
    assert_eq!(
        select_texts(
            follower_http,
            &admin,
            "SELECT body FROM notes WHERE id IN (11, 12, 13) ORDER BY id"
        ),
        vec![
            "pg extended".to_string(),
            "via copy".to_string(),
            "via copy 2".to_string()
        ]
    );

    // RETURNING rows come back from the leader apply, and a
    // duplicate key keeps its error code through consensus.
    let (status, json) = query(
        follower_http,
        &admin,
        "INSERT INTO notes VALUES (14, 'returning') RETURNING id, body",
    );
    assert_eq!(status, 200, "returning insert: {json:?}");
    assert_eq!(rows(&json).len(), 1, "returning rows: {json:?}");
    let (status, json) = query(
        follower_http,
        &admin,
        "INSERT INTO notes VALUES (14, 'duplicate')",
    );
    assert_eq!(status, 409, "duplicate key must map to 409: {json:?}");

    // REST transaction through the follower: commit applies both
    // rows; a rolled-back transaction applies neither.
    let (status, json) = http(
        follower_http,
        "POST",
        "/v1/transactions",
        &admin,
        Some("{}"),
    );
    assert_eq!(status, 201, "txn begin: {json:?}");
    let txn_id = match json.get("id") {
        Some(Json::String(id)) => id.clone(),
        other => panic!("txn id: {other:?}"),
    };
    for sql in [
        "INSERT INTO notes VALUES (7, 'rest txn a')",
        "INSERT INTO notes VALUES (8, 'rest txn b')",
    ] {
        let body = Json::obj(vec![("sql", Json::str(sql))]).to_string_compact();
        let (status, json) = http(
            follower_http,
            "POST",
            &format!("/v1/transactions/{txn_id}/query"),
            &admin,
            Some(&body),
        );
        assert_eq!(status, 200, "txn query {sql}: {json:?}");
    }
    // Uncommitted rows are visible inside the transaction only.
    let body = Json::obj(vec![(
        "sql",
        Json::str("SELECT count(*) FROM notes WHERE id IN (7, 8)"),
    )])
    .to_string_compact();
    let (status, json) = http(
        follower_http,
        "POST",
        &format!("/v1/transactions/{txn_id}/query"),
        &admin,
        Some(&body),
    );
    assert_eq!(status, 200, "txn read own writes: {json:?}");
    let (status, json) = http(
        follower_http,
        "POST",
        &format!("/v1/transactions/{txn_id}/commit"),
        &admin,
        Some("{}"),
    );
    assert_eq!(status, 200, "txn commit: {json:?}");
    assert_eq!(
        select_texts(
            leader_http,
            &admin,
            "SELECT body FROM notes WHERE id IN (7, 8) ORDER BY id"
        ),
        vec!["rest txn a".to_string(), "rest txn b".to_string()]
    );

    // DDL inside an explicit transaction is rejected clearly.
    let (status, _) = query(
        follower_http,
        &admin,
        "BEGIN; CREATE TABLE nope (id BIGINT); COMMIT",
    );
    assert_ne!(status, 200, "DDL in txn must be rejected");
    let (status, _) = query(follower_http, &admin, "SELECT * FROM nope");
    assert_ne!(status, 200, "rejected DDL must not exist anywhere");

    // Grants: alice is restricted to notes; writing elsewhere is
    // denied before proposal, writing notes succeeds. Users are
    // node-local, so create alice on every node.
    let (status, json) = query(
        leader_http,
        &admin,
        "CREATE TABLE secret (id BIGINT PRIMARY KEY)",
    );
    assert_eq!(status, 200, "create secret: {json:?}");
    let (status, json) = query(
        leader_http,
        &admin,
        "GRANT SELECT, INSERT ON notes TO alice",
    );
    assert_eq!(status, 200, "grant: {json:?}");
    for idx in 0..3 {
        let body = Json::obj(vec![
            ("username", Json::str("alice")),
            ("password", Json::str("alice-password-123")),
            ("role", Json::str("readwrite")),
        ])
        .to_string_compact();
        let (status, json) = http(
            cluster.http_addr(idx),
            "POST",
            "/v1/admin/users",
            &admin,
            Some(&body),
        );
        assert_eq!(status, 201, "create alice on node {idx}: {json:?}");
    }
    let alice = basic("alice", "alice-password-123");
    let (status, json) = query(
        follower_http,
        &alice,
        "INSERT INTO notes VALUES (9, 'alice ok')",
    );
    assert_eq!(status, 200, "alice allowed insert: {json:?}");
    let (status, json) = query(follower_http, &alice, "INSERT INTO secret VALUES (1)");
    assert_ne!(status, 200, "alice denied insert must fail: {json:?}");
    assert_eq!(
        select_texts(leader_http, &admin, "SELECT count(*) FROM secret"),
        vec!["0".to_string()],
        "denied write must not reach any node"
    );

    // Kill the leader: survivors elect a new leader, committed
    // data survives, new writes commit.
    cluster.shutdown_node(leader);
    let new_leader = cluster.wait_leader();
    assert_ne!(new_leader, leader);
    let survivor = cluster.follower_idx(new_leader);
    let (status, json) = query(
        cluster.http_addr(survivor),
        &admin,
        "INSERT INTO notes VALUES (10, 'after failover')",
    );
    assert_eq!(status, 200, "write after failover: {json:?}");
    assert_eq!(
        select_texts(
            cluster.http_addr(new_leader),
            &admin,
            "SELECT body FROM notes WHERE id IN (1, 10) ORDER BY id"
        ),
        vec![
            "x'); DROP TABLE notes; --".to_string(),
            "after failover".to_string()
        ]
    );

    // Restart the killed node: it catches up and serves current
    // data (read barrier), including the post-failover write.
    cluster.restart_node(leader);
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let (status, json) = query(
            cluster.http_addr(leader),
            &admin,
            "SELECT body FROM notes WHERE id = 10",
        );
        if status == 200 && rows(&json).len() == 1 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "restarted node did not catch up: {status} {json:?}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }

    cluster.shutdown_all();
}

#[test]
fn minority_node_cannot_commit_or_serve_stale_reads() {
    let mut cluster = Cluster::start("minority", 2);
    let leader = cluster.wait_leader();
    let admin = basic("admin", ADMIN_PW);
    let (status, json) = query(
        cluster.http_addr(leader),
        &admin,
        "CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT)",
    );
    assert_eq!(status, 200, "create: {json:?}");
    let (status, json) = query(
        cluster.http_addr(leader),
        &admin,
        "INSERT INTO t VALUES (1, 'committed')",
    );
    assert_eq!(status, 200, "insert: {json:?}");

    // Isolate one node: it must not commit writes and must not
    // serve reads it cannot prove current.
    let isolated = cluster.follower_idx(leader);
    for idx in 0..3 {
        if idx != isolated {
            cluster.shutdown_node(idx);
        }
    }
    // Give elections a chance to fail; the isolated node is a
    // minority either way.
    std::thread::sleep(Duration::from_millis(800));
    let (status, json) = query(
        cluster.http_addr(isolated),
        &admin,
        "INSERT INTO t VALUES (2, 'minority write')",
    );
    assert_ne!(status, 200, "minority write must fail: {json:?}");
    let (status, json) = query(cluster.http_addr(isolated), &admin, "SELECT v FROM t");
    assert_ne!(
        status, 200,
        "minority read must fail, not serve stale: {json:?}"
    );

    // Heal: the minority write is absent everywhere, committed
    // data is present, and the cluster accepts writes again.
    for idx in 0..3 {
        if idx != isolated {
            cluster.restart_node(idx);
        }
    }
    let leader = cluster.wait_leader();
    assert_eq!(
        select_texts(
            cluster.http_addr(leader),
            &admin,
            "SELECT v FROM t ORDER BY id"
        ),
        vec!["committed".to_string()]
    );
    let (status, json) = query(
        cluster.http_addr(isolated),
        &admin,
        "INSERT INTO t VALUES (3, 'after heal')",
    );
    assert_eq!(status, 200, "write after heal: {json:?}");
    assert_eq!(
        select_texts(
            cluster.http_addr(isolated),
            &admin,
            "SELECT v FROM t ORDER BY id"
        ),
        vec!["committed".to_string(), "after heal".to_string()]
    );

    cluster.shutdown_all();
}

#[test]
fn consensus_config_parsing_and_validation() {
    let dir = temp_dir("config");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("vazi.toml");
    std::fs::write(
        &path,
        "consensus = true\nconsensus_id = 2\nconsensus_listen = \"127.0.0.1:7702\"\nconsensus_peers = \"1=127.0.0.1:7701,2=127.0.0.1:7702,3=127.0.0.1:7703\"\nconsensus_timeout_secs = 7\n",
    )
    .unwrap();
    let config = ServerConfig::from_file(&path).unwrap();
    assert!(config.consensus);
    assert_eq!(config.consensus_id, Some(2));
    assert_eq!(config.consensus_timeout_secs, 7);
    assert!(config.validate().is_ok());

    // The cluster secret is refused from the config file.
    std::fs::write(&path, "consensus_secret = \"hunter2-hunter2\"\n").unwrap();
    assert!(ServerConfig::from_file(&path).is_err());

    // Consensus without id/listen/peers fails validation.
    let bad = ServerConfig {
        consensus: true,
        ..Default::default()
    };
    assert!(bad.validate().is_err());

    // A legacy single-node data dir is refused in consensus mode
    // instead of silently starting an empty cluster database.
    let legacy = temp_dir("legacy");
    std::fs::create_dir_all(&legacy).unwrap();
    std::fs::write(legacy.join("data.vazi"), b"not a real db").unwrap();
    let config = ServerConfig {
        port: 0,
        http_port: None,
        data_dir: legacy.clone(),
        pbkdf2_iterations: 1000,
        admin_password: Some(ADMIN_PW.to_string()),
        consensus: true,
        consensus_id: Some(1),
        consensus_listen: Some(format!("127.0.0.1:{}", free_port())),
        consensus_peers: Some("1=127.0.0.1:7701".to_string()),
        ..Default::default()
    };
    let err = start(config).err().expect("legacy layout must fail");
    assert!(
        err.message.contains("consensus mode expects"),
        "unexpected error: {}",
        err.message
    );
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&legacy);
}

#[test]
fn wiped_node_rejoins_via_snapshot_and_serves() {
    let mut cluster = Cluster::start("wiped", 5);
    // Force frequent snapshots so the leader compacts the log and
    // a wiped follower must catch up via InstallSnapshot. The
    // threshold is read at node start, so restart the cluster
    // with it set before writing.
    for idx in 0..3 {
        cluster.configs[idx].consensus_snapshot_threshold = 4;
        cluster.shutdown_node(idx);
        cluster.restart_node(idx);
    }
    let leader = cluster.wait_leader();
    let admin = basic("admin", ADMIN_PW);
    let (status, json) = query(
        cluster.http_addr(leader),
        &admin,
        "CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT)",
    );
    assert_eq!(status, 200, "create: {json:?}");
    for id in 1..=12 {
        let (status, json) = query(
            cluster.http_addr(leader),
            &admin,
            &format!("INSERT INTO t VALUES ({id}, 'row {id}')"),
        );
        assert_eq!(status, 200, "insert {id}: {json:?}");
    }
    // Wipe a follower completely (database + raft + auth) and
    // restart it with the same identity: it rejoins, installs a
    // snapshot (database handle swap), and serves current data.
    let wiped = cluster.follower_idx(leader);
    cluster.shutdown_node(wiped);
    std::fs::remove_dir_all(&cluster.dirs[wiped]).unwrap();
    cluster.restart_node(wiped);
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let (status, json) = query(
            cluster.http_addr(wiped),
            &admin,
            "SELECT v FROM t WHERE id = 12",
        );
        if status == 200 && rows(&json).len() == 1 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "wiped node did not catch up: {status} {json:?} status={}",
            cluster.status(wiped)
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    // And it can take writes again (forwarded to the leader).
    let (status, json) = query(
        cluster.http_addr(wiped),
        &admin,
        "INSERT INTO t VALUES (13, 'after rejoin')",
    );
    assert_eq!(status, 200, "write via rejoined node: {json:?}");
    assert_eq!(
        select_texts(
            cluster.http_addr(leader),
            &admin,
            "SELECT v FROM t WHERE id = 13"
        ),
        vec!["after rejoin".to_string()]
    );
    cluster.shutdown_all();
}

/// Real processes: 3 `vazi-server` binaries, leader process
/// killed (SIGKILL) after a committed write, survivors elect and
/// keep serving, killed process restarts and catches up.
#[test]
fn multi_process_server_leader_kill_and_restart() {
    use std::process::{Child, Command, Stdio};
    let base = temp_dir("multiproc");
    std::fs::create_dir_all(&base).unwrap();
    let secret_file = base.join("cluster-secret.txt");
    std::fs::write(&secret_file, "consensus-test-secret-0123456789").unwrap();
    let raft_ports: Vec<u16> = (0..3).map(|_| free_port()).collect();
    let http_ports: Vec<u16> = (0..3).map(|_| free_port()).collect();
    let peers = (1..=3)
        .map(|id| format!("{id}=127.0.0.1:{}", raft_ports[id - 1]))
        .collect::<Vec<_>>()
        .join(",");
    let spawn_node = |id: usize| -> Child {
        Command::new(env!("CARGO_BIN_EXE_vazi-server"))
            .args([
                "--port",
                &free_port().to_string(),
                "--http-port",
                &http_ports[id - 1].to_string(),
                "--pg-port",
                "off",
                "--data-dir",
                base.join(format!("node{id}")).to_str().unwrap(),
                "--database",
                "vazi_test",
                "--consensus-id",
                &id.to_string(),
                "--consensus-listen",
                &format!("127.0.0.1:{}", raft_ports[id - 1]),
                "--consensus-peers",
                &peers,
                "--consensus-secret-file",
                secret_file.to_str().unwrap(),
            ])
            .env("VAZI_ADMIN_PASSWORD", ADMIN_PW)
            .env("VAZI_ARGON2_M_KIB", "8")
            .env("VAZI_ARGON2_T_COST", "1")
            .env("VAZI_PBKDF2_ITERATIONS", "1000")
            .env("VAZI_RATE_LIMIT_PER_MINUTE", "0")
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(base.join(format!("node{id}.log"))).unwrap())
            .spawn()
            .unwrap()
    };
    let http_addr =
        |id: usize| -> SocketAddr { format!("127.0.0.1:{}", http_ports[id - 1]).parse().unwrap() };
    let role_of = |id: usize| -> Option<String> {
        // Process may not be listening yet.
        TcpStream::connect(http_addr(id)).ok()?;
        // Detailed health (consensus role) is admin-only.
        let (status, json) = http(
            http_addr(id),
            "GET",
            "/v1/health",
            &basic("admin", ADMIN_PW),
            None,
        );
        if status != 200 {
            return None;
        }
        json.get("consensus")
            .and_then(|c| c.get("role"))
            .and_then(|r| r.as_str())
            .map(|s| s.to_string())
    };
    let wait_leader = |alive: &[usize]| -> usize {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            for &id in alive {
                if role_of(id).as_deref() == Some("leader") {
                    return id;
                }
            }
            assert!(Instant::now() < deadline, "no process leader elected");
            std::thread::sleep(Duration::from_millis(100));
        }
    };

    let mut children: Vec<Option<Child>> = (1..=3).map(|id| Some(spawn_node(id))).collect();
    let leader = wait_leader(&[1, 2, 3]);
    let follower = (1..=3).find(|&id| id != leader).unwrap();
    let admin = basic("admin", ADMIN_PW);
    // Wait until the follower knows the leader (forwarding works).
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if TcpStream::connect(http_addr(follower)).is_ok() {
            let (status, _) = query(
                http_addr(follower),
                &admin,
                "CREATE TABLE IF NOT EXISTS t (id BIGINT PRIMARY KEY, v TEXT)",
            );
            if status == 200 {
                break;
            }
        }
        assert!(Instant::now() < deadline, "follower never accepted DDL");
        std::thread::sleep(Duration::from_millis(100));
    }
    let (status, json) = query(
        http_addr(follower),
        &admin,
        "INSERT INTO t VALUES (1, 'committed before kill')",
    );
    assert_eq!(status, 200, "insert via follower process: {json:?}");

    // SIGKILL the leader process.
    let mut leader_child = children[leader - 1].take().unwrap();
    leader_child.kill().unwrap();
    leader_child.wait().unwrap();

    let survivors: Vec<usize> = (1..=3).filter(|&id| id != leader).collect();
    let new_leader = wait_leader(&survivors);
    assert_ne!(new_leader, leader);
    assert_eq!(
        select_texts(
            http_addr(new_leader),
            &admin,
            "SELECT v FROM t WHERE id = 1"
        ),
        vec!["committed before kill".to_string()]
    );
    let (status, json) = query(
        http_addr(follower),
        &admin,
        "INSERT INTO t VALUES (2, 'after kill')",
    );
    assert_eq!(status, 200, "write after leader kill: {json:?}");

    // Restart the killed process; it catches up.
    children[leader - 1] = Some(spawn_node(leader));
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if TcpStream::connect(http_addr(leader)).is_ok() {
            let (status, json) = query(http_addr(leader), &admin, "SELECT v FROM t WHERE id = 2");
            if status == 200 && rows(&json).len() == 1 {
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "restarted process did not catch up"
        );
        std::thread::sleep(Duration::from_millis(100));
    }

    for child in children.iter_mut() {
        if let Some(mut child) = child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
    let _ = std::fs::remove_dir_all(&base);
}
