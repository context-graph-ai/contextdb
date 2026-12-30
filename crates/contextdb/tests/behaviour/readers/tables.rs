//! `tables_read` and a session limited to some tables: which tables a statement would read, and
//! what the session is shown of the others.
use crate::support;

#[test]
fn tables_read_names_the_tables_inside_the_statement_plan() {
    let db = support::open(&support::folder("tables-read"));
    support::declare(&db);
    let session = db.read_session(Default::default()).unwrap();
    let sql = "WITH x AS (SELECT id FROM t) SELECT id FROM x UNION SELECT id FROM t";
    assert_eq!(session.tables_read(sql).unwrap().to_vec(), ["t"]);
    let write = "DELETE FROM t WHERE id = 1";
    assert_eq!(session.tables_read(write).unwrap().to_vec(), ["t"]);
    // A pattern's COLUMNS read the node table that carries the column, beside the edges.
    support::run(
        &db,
        "CREATE TABLE edges (id INTEGER PRIMARY KEY, source_id UUID NOT NULL, \
         target_id UUID NOT NULL, edge_type TEXT NOT NULL)",
    );
    support::run(&db, "CREATE TABLE nodes (id UUID PRIMARY KEY, name TEXT)");
    let walk = "SELECT name FROM GRAPH_TABLE(edges MATCH (a)-[:E]->(b) COLUMNS (b.name AS name))";
    let session = db.read_session(Default::default()).unwrap();
    assert_eq!(
        session.tables_read(walk).unwrap().to_vec(),
        ["edges", "nodes"]
    );
    for sql in ["SELEC * FROM t", "SELECT id FROM absent"] {
        assert!(session.tables_read(sql).is_err(), "{sql}");
    }
}

#[test]
fn a_session_limited_to_some_tables_is_shown_the_sizes_of_those_alone() {
    let db = support::open(&support::folder("content-size-of-some"));
    support::run(&db, "CREATE TABLE open (id INTEGER PRIMARY KEY)");
    support::run(&db, "CREATE TABLE secret (id INTEGER PRIMARY KEY)");
    let limits = contextdb::ReadLimits {
        tables: Some(["open".to_owned()].into()),
        ..Default::default()
    };
    let session = db.read_session(limits).unwrap();
    let shown = support::shown(&session, "SHOW CONTENT_SIZE");
    let named: Vec<_> = shown
        .iter()
        .map(|row| support::word(row, "table"))
        .collect();
    assert_eq!(named, ["open"]);
}
