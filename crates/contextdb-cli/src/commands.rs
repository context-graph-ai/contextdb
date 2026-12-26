use super::*;
use contextdb::{Create, Value, read_identifier, serde_json};
use serde::Deserialize;
use std::collections::HashMap;
#[derive(Deserialize)]
struct Key {
    column: String,
    value: Value,
    #[serde(default)]
    rest: Vec<(String, Value)>,
}
/// A name between quotes, so that it never reads as SQL.
fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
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

pub fn run(command: &Command, args: &Args, output: Output) -> Result<bool, Refusal> {
    let reader = |p: &Path| {
        let mut options = ReadSessionOptions::default();
        options.limits = args.limits_for_reading();
        open_for_reading(p, options, output)
    };
    let printed = match command {
        Command::Snapshot {
            command: Snapshot::Export { store, copy },
        } => output.export_report("snapshot", reader(store)?.export_snapshot(copy)?),
        Command::Inspect {
            command:
                Inspect::Key {
                    store,
                    table,
                    key_json,
                    column,
                },
        } => {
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
            let session = reader(store)?.into_one_moment()?;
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
            output
                .result(&rows)
                .and(output.rows("row_versions", &versions.rows, more))
        }
        Command::Inspect { command } => {
            let what = match command {
                Inspect::Blob { .. } => "blob",
                _ => "sync-apply-state",
            };
            return Err(Refusal::InspectNotSupported { what });
        }
        Command::Doctor { store } => {
            let read = reader(store)?;
            let answer = output.result(&read.execute("SHOW CONTENT_SIZE", &HashMap::new())?);
            output.notice(&Notice::NothingToCorrect {
                path: store.clone(),
                format: read.store_format()?,
            });
            answer
        }
        Command::Purge { store, .. } | Command::Reset { store, .. } => {
            let mut options = DatabaseOpenOptions::default();
            options.memory_limit = args.memory_limit;
            options.disk_limit = args.disk_limit;
            options.create = if matches!(command, Command::Reset { .. }) {
                Create::Fresh
            } else {
                Create::Never
            };
            let db = open_for_writing(store, options, false, output)?;
            let answer = if let Command::Purge { table, .. } = command {
                let table = typed_table(table, &db.table_names()?)?;
                output
                    .result(&db.execute(&format!("PURGE FROM {}", ident(&table)), &HashMap::new())?)
            } else {
                output.notice(&Notice::StoreReset {
                    path: store.clone(),
                });
                Ok(())
            };
            db.close().map_err(contextdb::CloseError::into_error)?;
            answer
        }
    };
    Ok(printed.is_ok())
}
