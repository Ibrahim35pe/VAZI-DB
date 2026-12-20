//! vazi-rs example. Start a server first:
//!   VAZI_ADMIN_PASSWORD=... vazi server start --data-dir /tmp/vazi-demo --detach
//! Then: VAZI_PASSWORD=... cargo run -p vazi-rs --example basic

use vazi_rs::{ConnectOptions, Isolation, Money, Value, VaziClient};

fn main() {
    let port: u16 = std::env::var("VAZI_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(7654);
    let password = std::env::var("VAZI_PASSWORD").expect("set VAZI_PASSWORD");
    let mut client = VaziClient::connect(
        ConnectOptions::new("127.0.0.1", port)
            .username("admin")
            .password(password),
    )
    .unwrap();
    println!(
        "connected database={} revision={:?} role={:?}",
        client.database,
        client.pinned_revision,
        client.role.map(|r| r.as_str())
    );
    client
        .query(
            "CREATE TABLE IF NOT EXISTS users (id BIGINT PRIMARY KEY, name TEXT, balance MONEY(USD))",
            &[],
        )
        .unwrap();
    client
        .transaction(Isolation::Default, |tx| {
            tx.query(
                "INSERT INTO users VALUES (?, ?, ?)",
                &[
                    Value::Int64(1),
                    Value::Text("Ibrahim".into()),
                    Value::Money(Money::new(1050, "USD").unwrap()),
                ],
            )?;
            Ok(())
        })
        .unwrap();
    let result = client
        .query("SELECT id, name, balance FROM users ORDER BY id", &[])
        .unwrap();
    for row in &result.rows {
        println!("{row:?}");
    }
    client.ping().unwrap();
    client.close().unwrap();
}
