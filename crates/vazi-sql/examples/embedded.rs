//! Embedded mode: the full VAZI engine in-process, no server.
//! Run: cargo run -p vazi-sql --example embedded
use vazi_core::RevisionId;
use vazi_sql::{Lang, VaziDb};
use vazi_types::Value;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::temp_dir().join("vazi-embedded-example");
    let _ = std::fs::remove_dir_all(&dir);
    let db = VaziDb::open(&dir)?;
    let mut session = db.session();
    session.execute("CREATE TABLE notes (id BIGINT PRIMARY KEY, body TEXT)", &[])?;
    session.execute(
        "INSERT INTO notes VALUES (1, $1)",
        &[Value::Text("embedded VAZI, no server needed".into())],
    )?;
    let rows = session.execute("SELECT body FROM notes WHERE id = 1", &[])?;
    println!("row: {:?}", rows.rows[0][0]);
    // Phase D in embedded mode too: plain-language explain + time-travel.
    for line in db.explain_plain("SELECT body FROM notes", Lang::Ar)? {
        println!("{line}");
    }
    let past = db.query_as_of_revision("SELECT body FROM notes", &[], RevisionId(1))?;
    println!("as of revision 1: {} row(s)", past.rows.len());
    session.disconnect();
    Ok(())
}
