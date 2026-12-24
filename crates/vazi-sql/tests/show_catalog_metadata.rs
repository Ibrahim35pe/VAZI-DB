//! SHOW INDEXES / SHOW FOREIGN KEYS: catalog metadata added for the
//! ODBC driver's SQLStatistics / SQLForeignKeys. Rows come straight
//! from the catalog; row_count is NULL until ANALYZE has run.

use std::path::PathBuf;
use std::sync::Arc;
use vazi_sql::VaziDb;
use vazi_types::Value;

fn temp_db(tag: &str) -> (PathBuf, Arc<VaziDb>) {
    let dir = std::env::temp_dir().join(format!(
        "vazi-show-catalog-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let db = VaziDb::open(&dir).unwrap();
    (dir, db)
}

fn text(v: &Value) -> &str {
    match v {
        Value::Text(s) => s,
        other => panic!("expected text, got {other:?}"),
    }
}

#[test]
fn show_indexes_and_foreign_keys_report_catalog() {
    let (dir, db) = temp_db("meta");
    let mut s = db.session();
    s.execute(
        "CREATE TABLE authors (id BIGINT PRIMARY KEY, name TEXT UNIQUE)",
        &[],
    )
    .unwrap();
    s.execute(
        "CREATE TABLE books (id BIGINT PRIMARY KEY, author_id BIGINT \
         REFERENCES authors(id) ON DELETE CASCADE, title TEXT)",
        &[],
    )
    .unwrap();
    s.execute("CREATE INDEX books_title_idx ON books (title)", &[])
        .unwrap();
    s.execute("INSERT INTO authors VALUES (1, 'a')", &[])
        .unwrap();

    let idx = s.execute("SHOW INDEXES ON books", &[]).unwrap();
    assert_eq!(
        idx.columns,
        vec![
            "table",
            "index",
            "unique",
            "column",
            "seq",
            "expression",
            "predicate",
            "row_count"
        ]
    );
    // PK auto-index + the explicit title index, one row each.
    assert_eq!(idx.rows.len(), 2, "rows: {:?}", idx.rows);
    let title_row = idx
        .rows
        .iter()
        .find(|r| text(&r[1]) == "books_title_idx")
        .expect("title index listed");
    assert_eq!(text(&title_row[0]), "books");
    assert_eq!(title_row[2], Value::Bool(false));
    assert_eq!(text(&title_row[3]), "title");
    assert_eq!(title_row[4], Value::Int64(1));
    // No ANALYZE yet: row_count is NULL, never invented.
    assert_eq!(title_row[7], Value::Null);

    s.execute("ANALYZE books", &[]).unwrap();
    let idx = s.execute("SHOW INDEXES books", &[]).unwrap();
    let title_row = idx
        .rows
        .iter()
        .find(|r| text(&r[1]) == "books_title_idx")
        .expect("title index listed after ANALYZE");
    assert_eq!(title_row[7], Value::Int64(0));

    // Unfiltered listing covers both tables (authors PK + UNIQUE
    // auto-indexes, books PK + title index).
    let all = s.execute("SHOW INDEXES", &[]).unwrap();
    assert_eq!(all.rows.len(), 4, "rows: {:?}", all.rows);

    let fk = s.execute("SHOW FOREIGN KEYS ON books", &[]).unwrap();
    assert_eq!(
        fk.columns,
        vec![
            "table",
            "constraint",
            "column",
            "seq",
            "ref_table",
            "ref_column",
            "on_delete",
            "on_update"
        ]
    );
    assert_eq!(fk.rows.len(), 1, "rows: {:?}", fk.rows);
    let row = &fk.rows[0];
    assert_eq!(text(&row[0]), "books");
    assert_eq!(text(&row[2]), "author_id");
    assert_eq!(row[3], Value::Int64(1));
    assert_eq!(text(&row[4]), "authors");
    assert_eq!(text(&row[5]), "id");
    assert_eq!(text(&row[6]), "CASCADE");

    // Table without FKs: zero rows, correct shape.
    let none = s.execute("SHOW FOREIGN KEYS ON authors", &[]).unwrap();
    assert!(none.rows.is_empty());

    // Unknown table errors like DESCRIBE does.
    assert!(s.execute("SHOW INDEXES ON nope", &[]).is_err());
    assert!(s.execute("SHOW FOREIGN KEYS ON nope", &[]).is_err());

    drop(s);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}
