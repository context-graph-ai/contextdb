//! The tables and indexes of a program that embeds the library, Context Graph, as
//! `crates/contextdb/tests/fixtures/consumer_schema.sql` holds them, and the timing of a read on
//! them.

use std::path::Path;

use contextdb::{Database, DatabaseOpenOptions, Value, params};

use crate::support::{Asked, Fallible, UNTIMED, Values, line, percentile, timed, times};

const SCHEMA: &str = include_str!("../../../tests/fixtures/consumer_schema.sql");

pub const PER_COMMIT: usize = 500;

pub const ROUNDS: usize = 5;

/// The statements of a text: each ends with `;` at the end of a line; `--` lines are comments.
fn statements(text: &str) -> Vec<String> {
    let (mut found, mut statement) = (Vec::new(), String::new());
    for line in text.lines().filter(|line| !line.starts_with("--")) {
        statement.push_str(line);
        statement.push('\n');
        if let Some(whole) = statement.trim().strip_suffix(';') {
            found.push(whole.to_owned());
            statement.clear();
        }
    }
    found
}

/// A new store with every table and index Context Graph declares in one store.
pub fn declared_store(folder: &Path, options: DatabaseOpenOptions) -> Fallible<Database> {
    let (schema, _) = SCHEMA
        .split_once("\n-- Second texts")
        .unwrap_or((SCHEMA, ""));
    let db = Database::open_with_options(folder, options)?;
    for sql in statements(schema) {
        db.execute(&sql, &params! {})?;
    }
    Ok(db)
}

/// The bytes of the values put in, as the head of this file counts them.
fn held(values: &Values) -> u64 {
    let size = |value: &Value| match value {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::Uuid(_) => 16,
        Value::Text(text) => text.len(),
        Value::Json(json) => json.to_string().len(),
        Value::Vector(numbers) => 4 * numbers.len(),
        _ => 8,
    };
    values.values().map(|value| size(value) as u64).sum()
}

/// Inserts a row of these values into a table.
pub fn insert(tx: &contextdb::Transaction<'_>, table: &str, values: &Values) -> Fallible<u64> {
    let names: Vec<&str> = values.keys().map(String::as_str).collect();
    let places: Vec<String> = names.iter().map(|name| format!("${name}")).collect();
    let sql = format!(
        "INSERT INTO {table} ({}) VALUES ({})",
        names.join(", "),
        places.join(", ")
    );
    tx.execute(&sql, values)?;
    Ok(held(values))
}

/// A read statement asked of every value in `rounds` rounds after 5 untimed: the times of each
/// round as `ask` gives them, and from the first round the rows each examined.
pub fn reads(
    run: &dyn Fn(&Values) -> contextdb::Result<contextdb::QueryResult>,
    asked: &[Values],
) -> Fallible<Asked> {
    for values in asked.iter().take(UNTIMED) {
        run(values)?;
    }
    let mut out = Asked::default();
    for round in 0..ROUNDS {
        let mut spent = Vec::new();
        for values in asked {
            let (found, time) = timed(|| run(values));
            let found = found?;
            spent.push(time);
            if round == 0 {
                out.examined.push(found.rows_examined());
                out.evaluations.push(found.rows().len() as u64);
            }
        }
        out.p50.push(percentile(&spent, 0.5));
        out.p95.push(percentile(&spent, 0.95));
    }
    Ok(out)
}

/// Prints the times of `asked` and the rows it examined at the middle and the 95th percentile.
pub fn read_lines(name: &str, asked: &Asked) {
    times(name, asked);
    line(
        &format!("{name}_rows_examined_p50"),
        percentile(&asked.examined, 0.5),
        "rows",
    );
    line(
        &format!("{name}_rows_examined_p95"),
        percentile(&asked.examined, 0.95),
        "rows",
    );
}
