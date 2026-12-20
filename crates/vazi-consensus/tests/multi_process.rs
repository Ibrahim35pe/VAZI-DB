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

fn client(addr: &str, args: &[&str]) -> Result<String, String> {
    let output = Command::new(env!("CARGO_BIN_EXE_vazi-consensus-node"))
        .args(["client", "--addr", addr])
        .args(args)
        .output()
        .map_err(|e| e.to_string())?;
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
