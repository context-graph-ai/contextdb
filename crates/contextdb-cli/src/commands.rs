//! What `contextdb` does when a command stands behind its name, as in `contextdb doctor ./notes`.
use crate::output::{Outcome, Output};
use crate::user_texts::{Notice, Refusal};
use crate::{Args, Command, Inspect, Snapshot, open_for_reading, open_for_writing};
use contextdb::{Create, Value, read_identifier, serde_json};
use serde::Deserialize;
use std::collections::HashMap;
use std::path::Path;

/// Whether the command did its work. One that is done stays done when its answer cannot be
/// written; the work of `inspect key` is its answer.
pub fn run(command: &Command, args: &Args, output: Output) -> Result<bool, Refusal> {
    // ONE of these
    let printed = match command {
        Command::Snapshot {
            command: Snapshot::Export { store, copy },
        } => {
            let mut options = args.options_for_reading();
            options.observer = Some(args.printer(output));
            let session = open_for_reading(store, options, output)?;
            output.export_report("snapshot", session.export_snapshot(copy)?)
        }
        Command::Inspect {
            command:
                Inspect::Key {
                    store,
                    table,
                    key_json,
                    column,
                },
        } => inspect_key(store, table, key_json, column, args, output)?,
        Command::Inspect { command } => {
            let what = match command {
                Inspect::Blob { .. } => "blob",
                _ => "sync-apply-state",
            };
            return Err(Refusal::InspectNotSupported { what });
        }
        Command::Doctor { store } => doctor(store, args, output)?,
        Command::Purge { store, table, .. } => purge(store, table, args, output)?,
        Command::Reset { store, .. } => reset(store, args, output)?,
    };
    let failed = printed.is_err_and(|error| output.report_unwritten(&error));
    Ok(!failed || !matches!(command, Command::Inspect { .. }))
}

/// What `--key-json` holds: the first column of the key, its value, and the others.
#[derive(Deserialize)]
struct Key {
    column: String,
    value: Value,
    #[serde(default)]
    rest: Vec<(String, Value)>,
}

/// One row by its key, and under it its earlier versions, both as of one moment.
fn inspect_key(
    path: &Path,
    table: &str,
    key_json: &str,
    column: &[String],
    args: &Args,
    output: Output,
) -> Outcome {
    let key: Key = serde_json::from_str(key_json).map_err(|e| Refusal::KeyUnreadable {
        reason: e.to_string(),
    })?;
    let mut params = HashMap::new();
    let mut predicates = Vec::new();
    // Each name read once, as SQL reads it, so the row and its history agree.
    let given = std::iter::once((key.column, key.value)).chain(key.rest);
    let given = given.map(|(name, value)| match read_identifier(&name) {
        Some(name) => Ok((name, value)),
        None => Err(Refusal::NotAColumnName { name }),
    });
    let given = given.collect::<Result<Vec<_>, Refusal>>()?;
    for (i, (name, value)) in given.iter().enumerate() {
        params.insert(format!("key{i}"), value.clone());
        predicates.push(format!("{} = $key{i}", ident(name)));
    }
    let fields = Some(column.join(", "))
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "*".into());
    let session = open_for_reading(path, args.options_for_reading(), output)?.into_one_moment()?;
    let table = typed_table(table, &session.table_names()?)?;
    let rows = session.execute(
        &format!(
            "SELECT {fields} FROM {} WHERE {}",
            ident(&table),
            predicates.join(" AND ")
        ),
        &params,
    )?;
    let meta = session.table_meta(&table)?;
    let pk = meta.indexes.iter().find(|i| i.name.starts_with("__pk_"));
    let named = |(column, _): &(String, _)| given.iter().find(|g| g.0 == *column);
    let pk = pk.into_iter().flat_map(|pk| pk.columns.iter().map(named));
    let key: Vec<Value> = pk.map(|g| g.map_or(Value::Null, |g| g.1.clone())).collect();
    let versions = session.row_versions(&table, &key, 128)?;
    let more = Some(versions.more);
    Ok(output
        .result(&rows)
        .and(output.rows("row_versions", &versions.rows, more)))
}

/// Reads and checks the whole store, and changes nothing.
fn doctor(path: &Path, args: &Args, output: Output) -> Outcome {
    let read = open_for_reading(path, args.options_for_reading(), output)?;
    let answer = output.result(&read.execute("SHOW CONTENT_SIZE", &HashMap::new())?);
    output.notice(&Notice::NothingToCorrect {
        path: path.into(),
        format: read.store_format()?,
    });
    Ok(answer)
}

/// Erases every row of one table for good. A store that is not there is refused.
fn purge(path: &Path, table: &str, args: &Args, output: Output) -> Outcome {
    let mut options = args.options_for_writing();
    options.create = Create::Never;
    let db = open_for_writing(path, options, false, output)?;
    let table = typed_table(table, &db.table_names()?)?;
    let answer =
        output.result(&db.execute(&format!("PURGE FROM {}", ident(&table)), &HashMap::new())?);
    db.close().map_err(contextdb::CloseError::into_error)?;
    Ok(answer)
}

/// Puts a new, empty store in the place of this one: the open itself does it.
fn reset(path: &Path, args: &Args, output: Output) -> Outcome {
    let mut options = args.options_for_writing();
    options.create = Create::Fresh;
    let db = open_for_writing(path, options, false, output)?;
    output.notice(&Notice::StoreReset { path: path.into() });
    db.close().map_err(contextdb::CloseError::into_error)?;
    Ok(Ok(()))
}

/// The table that `--table` names, as SQL reads it. Text that is not one whole name is refused.
/// When the letters as typed are another table of the store, neither is taken: a terminal takes
/// the quotes away, so nobody can tell which one was written.
fn typed_table(typed: &str, tables: &[String]) -> Result<String, Refusal> {
    let quoted = ident(typed);
    let (Some(name), Some(as_typed)) = (read_identifier(typed), read_identifier(&quoted)) else {
        // The text as typed is not shown as a name: past 63 bytes the cut could name another table.
        let typed = typed.to_owned();
        return Err(Refusal::NotATableName { typed });
    };
    let is_table = |name: &String| tables.contains(name);
    if typed.starts_with('"') || name == as_typed || !is_table(&as_typed) || !is_table(&name) {
        return Ok(name);
    }
    Err(Refusal::TableNameAmbiguous {
        typed: typed.to_owned(),
        lower: name,
    })
}

/// A name between quotes, so that it never reads as SQL.
fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}
