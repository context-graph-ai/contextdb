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
/// the quotes away, so nobody can tell which one was written. A refusal is its kind and its words.
fn typed_table(typed: &str, tables: &[String]) -> Result<String, (&'static str, String)> {
    let quoted = ident(typed);
    let (Some(name), Some(as_typed)) = (read_identifier(typed), read_identifier(&quoted)) else {
        // The text as typed is not shown as a name: past 63 bytes the cut could name another table.
        let why = format!(
            "'{typed}' is not one table name; nothing was done. A name with a space in it is \
             written --table '\"My Table\"'"
        );
        return Err(("usage", why));
    };
    let is_table = |name: &String| tables.contains(name);
    if typed.starts_with('"') || name == as_typed || !is_table(&as_typed) || !is_table(&name) {
        return Ok(name);
    }
    let why = format!(
        "'{typed}' can mean two tables, {quoted} and {name}; nothing was done. For {quoted}, \
         write --table '{quoted}'; for {name}, write --table {name}"
    );
    Err(("table_name_ambiguous", why))
}

pub fn run(command: &Command, args: &Args, output: Output) -> contextdb::Result<bool> {
    let reader = |p: &Path| {
        let mut options = ReadSessionOptions::default();
        options.limits = args.limits();
        read(p, options, output)
    };
    let refused = |(kind, why): (&str, String)| {
        output.shell_refusal(kind, &why, None);
        Ok(false)
    };
    let printed = match command {
        Command::Snapshot {
            command: Snapshot::Export { path, artifact },
        } => output.status("snapshot", reader(path)?.export_snapshot(artifact)?),
        Command::Inspect {
            command:
                Inspect::Key {
                    path,
                    table,
                    key_json,
                    column,
                },
        } => {
            let key: Key = serde_json::from_str(key_json)
                .map_err(|e| contextdb::Error::ParseError(e.to_string()))?;
            let mut params = HashMap::new();
            let mut predicates = Vec::new();
            // Each name read once, as SQL reads it, so the row and its history agree.
            let given = std::iter::once((key.column, key.value)).chain(key.rest);
            let given = given.map(|(name, value)| match read_identifier(&name) {
                Some(name) => Ok((name, value)),
                None => Err(contextdb::Error::ParseError(format!(
                    "--key-json: '{name}' is not one column name; a name with other characters \
                     than letters, digits and _ stands between double quotes, as in SQL"
                ))),
            });
            let given = given.collect::<contextdb::Result<Vec<_>>>()?;
            for (i, (name, value)) in given.iter().enumerate() {
                params.insert(format!("key{i}"), value.clone());
                predicates.push(format!("{} = $key{i}", ident(name)));
            }
            let fields = Some(column.join(", "))
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "*".into());
            let session = reader(path)?.into_one_moment()?;
            let table = match typed_table(table, &session.table_names()?) {
                Ok(table) => table,
                Err(why) => return refused(why),
            };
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
                .and(output.report("row_versions", &versions.rows, more))
        }
        Command::Inspect { command } => {
            output.refusal(
                "not_supported",
                match command {
                    Inspect::Blob { .. } => "inspect blob: not available in this version",
                    _ => "inspect sync-apply-state: not available in this version",
                },
            );
            return Ok(false);
        }
        Command::Doctor { path } => {
            let read = reader(path)?;
            let answer = output.result(&read.execute("SHOW CONTENT_SIZE", &HashMap::new())?);
            let (path, format) = (path.display(), read.store_format()?);
            output.notice(
                "doctor",
                &format!("doctor: {path} reads cleanly ({format}); nothing to correct"),
            );
            answer
        }
        Command::Purge { path, .. } | Command::Reset { path, .. } => {
            let mut options = DatabaseOpenOptions::default();
            options.memory_limit = args.memory_limit;
            options.disk_limit = args.disk_limit;
            options.create = if matches!(command, Command::Reset { .. }) {
                Create::Fresh
            } else {
                Create::Never
            };
            let db = open(path, options, false, output)?;
            let answer = if let Command::Purge { table, .. } = command {
                let table = match typed_table(table, &db.table_names()?) {
                    Ok(table) => table,
                    Err(why) => return refused(why),
                };
                output
                    .result(&db.execute(&format!("PURGE FROM {}", ident(&table)), &HashMap::new())?)
            } else {
                output.notice(
                    "reset",
                    &format!("reset: a fresh, empty store at {}", path.display()),
                );
                Ok(())
            };
            db.close().map_err(contextdb::CloseError::into_error)?;
            answer
        }
    };
    Ok(printed.is_ok())
}
