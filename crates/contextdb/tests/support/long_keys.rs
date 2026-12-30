//! Shared by `behaviour/long_keys.rs` and `operation_counts/long_keys.rs` and `limits/long_keys.rs`.

use crate::support;
use contextdb::{Database, QueryResult, Uuid, Value, params};
use support::Run;

/// The ids a statement returned, in the order it returned them.
pub fn ids(result: &QueryResult) -> Vec<i64> {
    result
        .rows()
        .iter()
        .map(|row| match row[0] {
            Value::Int64(id) => id,
            ref other => panic!("an id came back as {other:?}"),
        })
        .collect()
}

/// The table of the tests below: a long value in a plain index (`body`), under a UNIQUE rule
/// (`sole`), and twice in an index of four columns after two short ones (`value` and
/// `identity_value`).
pub fn declare_anchors(db: &Database) {
    support::run(
        db,
        "CREATE TABLE anchors (id INTEGER PRIMARY KEY, context_id UUID NOT NULL, name TEXT NOT NULL, \
         value TEXT NOT NULL, identity_value TEXT NOT NULL, body TEXT, sole TEXT UNIQUE)",
    );
    support::run(db, "CREATE INDEX anchors_body ON anchors (body)");
    support::run(
        db,
        "CREATE INDEX anchors_exact ON anchors (context_id, name, value, identity_value)",
    );
}

/// Writes anchor `id`, whose every long column holds `text`.
pub fn insert_anchor(on: &impl Run, id: i64, text: &str) -> contextdb::Result<QueryResult> {
    on.run(
        "INSERT INTO anchors (id, context_id, name, value, identity_value, body, sole) \
         VALUES ($id, $context, 'command', $text, $text, $text, $text)",
        &params! { "id" => id, "context" => Uuid::from_u128(7), "text" => text },
    )
}

/// The three statements that find an anchor by a long value: through the plain index, through
/// the UNIQUE rule's index, and through the index of four columns.
pub const BY_VALUE: [&str; 3] = [
    "SELECT id FROM anchors WHERE body = $text",
    "SELECT id FROM anchors WHERE sole = $text",
    "SELECT id FROM anchors WHERE context_id = $context AND name = 'command' AND value = $text \
     AND identity_value = $text",
];

/// Asserts that each of the three statements, asked for `text`, returns exactly these rows and
/// read no other row to do it.
pub fn assert_found_by_value(db: &Database, text: &str, wanted: &[i64], what: &str) {
    for sql in BY_VALUE {
        let mut values = params! { "text" => text };
        if sql.contains("$context") {
            values.insert("context".to_owned(), Value::Uuid(Uuid::from_u128(7)));
        }
        let found = db
            .execute(sql, &values)
            .expect("look rows up by a long value");
        assert_eq!(ids(&found), wanted, "{what}: {sql}");
        assert_eq!(
            found.rows_examined(),
            wanted.len() as u64,
            "{what}: rows read by {sql}"
        );
    }
}
