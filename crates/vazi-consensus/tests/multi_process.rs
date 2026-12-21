//! Multi-process cluster: three `vazi-consensus-node` processes,
//! client writes/reads over TCP, leader process killed, new leader
//! elected, committed data still readable and writable.

use std::io::Read;
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct ProcNode {
    child: Child,
    addr: String,
}

const SECRET: &str = "multi-process-test-secret-0123456789";

fn client(addr: &str, args: &[&str]) -> Result<String, String> {
    client_with_secret(addr, args, Some(SECRET))
}

fn client_with_secret(addr: &str, args: &[&str], secret: Option<&str>) -> Result<String, String> {
    let mut command = Command::new(env!("CARGO_BIN_EXE_vazi-consensus-node"));
    command.args(["client", "--addr", addr]).args(args);
    match secret {
        Some(secret) => {
            command.env("VAZI_CONSENSUS_SECRET", secret);
        }
        None => {
            command.env_remove("VAZI_CONSENSUS_SECRET");
        }
    }
    let output = command.output().map_err(|e| e.to_string())?;
    if output.status.success() {
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    } else {
        Err(String::from_utf8_lossy(&output.stderr).into_owned())
    }
}

fn wait_for<F: FnMut() -> bool>(what: &str, timeout: Duration, mut check: F) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if check() {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("timed out waiting for {what}");
}

fn status(addr: &str) -> Option<String> {
    client(addr, &["status"]).ok()
}

fn is_leader(addr: &str) -> bool {
    status(addr)
        .map(|s| s.contains("role=leader"))
        .unwrap_or(false)
}

#[test]
fn three_processes_survive_leader_kill() {
    let base: PathBuf =
        std::env::temp_dir().join(format!("vazi-consensus-proc-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).unwrap();
    let ports: Vec<u16> = (0..3).map(|_| free_port()).collect();
    let peers = ports
        .iter()
        .enumerate()
        .map(|(i, port)| format!("{}=127.0.0.1:{port}", i + 1))
        .collect::<Vec<_>>()
        .join(",");
    let mut nodes: Vec<ProcNode> = Vec::new();
    for (i, port) in ports.iter().enumerate() {
        let child = Command::new(env!("CARGO_BIN_EXE_vazi-consensus-node"))
            .args([
                "node",
                "--id",
                &(i + 1).to_string(),
                "--listen",
                &format!("127.0.0.1:{port}"),
                "--peers",
                &peers,
                "--data-dir",
                base.join(format!("node{}", i + 1)).to_str().unwrap(),
            ])
            .env("VAZI_CONSENSUS_SECRET", SECRET)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        nodes.push(ProcNode {
            child,
            addr: format!("127.0.0.1:{port}"),
        });
    }

    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // Wait for a leader among the three processes.
        let mut leader = None;
        wait_for("process leader election", Duration::from_secs(20), || {
            leader = nodes.iter().position(|n| is_leader(&n.addr));
            leader.is_some()
        });
        let leader = leader.unwrap();
        let follower = (leader + 1) % 3;

        // Write via a follower (forwarded), read via another node.
        client(
            &nodes[follower].addr,
            &["write", "CREATE TABLE t (id BIGINT PRIMARY KEY, v TEXT)"],
        )
        .unwrap();
        for i in 1..=5 {
            client(
                &nodes[leader].addr,
                &["write", &format!("INSERT INTO t VALUES ({i}, 'v{i}')")],
            )
            .unwrap();
        }
        let read = client(&nodes[follower].addr, &["read", "SELECT count(*) FROM t"]).unwrap();
        assert!(read.contains('5'), "read output: {read}");

        // Kill the leader process (SIGKILL equivalent).
        nodes[leader].child.kill().unwrap();
        let _ = nodes[leader].child.wait();

        // Survivors elect a new leader; committed data survives and
        // new writes commit.
        let survivors: Vec<usize> = (0..3).filter(|i| *i != leader).collect();
        let mut new_leader = None;
        wait_for("new process leader", Duration::from_secs(20), || {
            new_leader = survivors
                .iter()
                .copied()
                .find(|i| is_leader(&nodes[*i].addr));
            new_leader.is_some()
        });
        let new_leader = new_leader.unwrap();
        let read = client(&nodes[new_leader].addr, &["read", "SELECT count(*) FROM t"]).unwrap();
        assert!(read.contains('5'), "committed data lost: {read}");
        client(
            &nodes[new_leader].addr,
            &["write", "INSERT INTO t VALUES (100, 'after-kill')"],
        )
        .unwrap();
        let read = client(
            &nodes[survivors[0]].addr,
            &["read", "SELECT v FROM t WHERE id = 100"],
        )
        .unwrap();
        assert!(read.contains("after-kill"), "read output: {read}");

        // Unauthenticated and wrong-secret clients are rejected.
        assert!(
            client_with_secret(&nodes[new_leader].addr, &["status"], None).is_err(),
            "plaintext client accepted by keyed cluster"
        );
        assert!(
            client_with_secret(
                &nodes[new_leader].addr,
                &["write", "INSERT INTO t VALUES (999, 'evil')"],
                Some("wrong-secret-wrong-secret-0123"),
            )
            .is_err(),
            "wrong-secret client write accepted"
        );

        // A fourth process joins as a learner and is added as a
        // voting member through the client.
        let port4 = free_port();
        let addr4 = format!("127.0.0.1:{port4}");
        let child4 = Command::new(env!("CARGO_BIN_EXE_vazi-consensus-node"))
            .args([
                "node",
                "--id",
                "4",
                "--listen",
                &addr4,
                "--peers",
                &peers,
                "--data-dir",
                base.join("node4").to_str().unwrap(),
            ])
            .env("VAZI_CONSENSUS_SECRET", SECRET)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        nodes.push(ProcNode {
            child: child4,
            addr: addr4.clone(),
        });
        client(&nodes[new_leader].addr, &["add-member", "4", &addr4]).unwrap();
        wait_for("node4 membership", Duration::from_secs(20), || {
            status(&addr4)
                .map(|s| s.contains("peers=") && s.contains('4'))
                .unwrap_or(false)
        });
        // Atomic batch through the new member (forwarded).
        client(
            &addr4,
            &[
                "batch",
                "INSERT INTO t VALUES (200, 'batch-a')",
                "INSERT INTO t VALUES (201, 'batch-b')",
            ],
        )
        .unwrap();
        let read = client(&addr4, &["read", "SELECT count(*) FROM t"]).unwrap();
        assert!(read.contains('8'), "batch/member read output: {read}");
    }));

    for node in &mut nodes {
        let _ = node.child.kill();
        let _ = node.child.wait();
        if result.is_err() {
            let mut stderr = String::new();
            if let Some(mut pipe) = node.child.stderr.take() {
                let _ = pipe.read_to_string(&mut stderr);
            }
            eprintln!("node {} stderr: {stderr}", node.addr);
        }
    }
    result.unwrap();
}

#[test]
fn remote_listen_without_secret_or_tls_refused() {
    let dir = std::env::temp_dir().join(format!(
        "vazi-consensus-remote-refused-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let output = Command::new(env!("CARGO_BIN_EXE_vazi-consensus-node"))
        .args([
            "node",
            "--id",
            "1",
            "--listen",
            "0.0.0.0:0",
            "--peers",
            "1=127.0.0.1:0",
            "--data-dir",
            dir.to_str().unwrap(),
        ])
        .env_remove("VAZI_CONSENSUS_SECRET")
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("not loopback"), "{stderr}");
    assert!(
        stderr.contains("--allow-insecure-plaintext-remote"),
        "{stderr}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
