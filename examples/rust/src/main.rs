//! VAZI Rust example (Phase C): connection pool, query builder, and
//! the WebSocket change-feed client against a live server.
//!
//!   VAZI_PASSWORD=… VAZI_TOKEN=… cargo run

use vazi_rs::query_builder::{insert_into, select};
use vazi_rs::ws::ChangeFeedClient;
use vazi_rs::{ConnectOptions, Pool, PoolOptions, Value};
use std::time::Duration;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let host = std::env::var("VAZI_HOST").unwrap_or_else(|_| "127.0.0.1".into());
    let port: u16 = std::env::var("VAZI_PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(7654);
    let user = std::env::var("VAZI_USER").unwrap_or_else(|_| "admin".into());
    let options = ConnectOptions::new(&host, port)
        .username(&user)
        .password(std::env::var("VAZI_PASSWORD").unwrap_or_default());
    let pool = Pool::new(
        options,
        PoolOptions {
            max_size: 4,
            ..PoolOptions::default()
        },
    );
    {
        let mut conn = pool.acquire()?;
        conn.query(
            "CREATE TABLE IF NOT EXISTS example_items \
             (id BIGINT PRIMARY KEY, label TEXT, pts BIGINT)",
            &[],
        )?;
        conn.query("DELETE FROM example_items", &[])?;
        let (sql, params) = insert_into("example_items")
            .columns(&["id", "label", "pts"])
            .values(vec![
                Value::Int64(1),
                Value::Text("alpha".into()),
                Value::Int64(10),
            ])
            .values(vec![
                Value::Int64(2),
                Value::Text("beta".into()),
                Value::Int64(20),
            ])
            .build()?;
        conn.query(&sql, &params)?;
        let (sql, params) = select("example_items")
            .columns(&["id", "label", "pts"])
            .where_op("pts", ">=", Value::Int64(10))
            .order_by("id", true)
            .build()?;
        let result = conn.query(&sql, &params)?;
        println!("rows: {:?}", result.rows);
    }
    println!("pool stats: {:?}", pool.stats());

    if let Ok(token) = std::env::var("VAZI_TOKEN") {
        let http_port: u16 = std::env::var("VAZI_HTTP_PORT")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(7655);
        let mut feed = ChangeFeedClient::connect(&host, http_port, &token)?;
        feed.subscribe_changes(Some("example_items"), Some(0))?;
        if let Some(event) = feed.next_event(Duration::from_secs(5))? {
            println!(
                "change event: {} {} seq {}",
                event.op, event.table, event.seq
            );
        }
        let _ = feed.close();
    }
    println!("example ok");
    Ok(())
}
