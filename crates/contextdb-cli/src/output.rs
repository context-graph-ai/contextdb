//! Prints an answer, a notice or a refusal, as text or as one JSON document.
use crate::shell::cursor_of_fetch;
use crate::user_texts::{Notice, Refusal, ShellCommand};
pub(crate) use contextdb::serde_json::{Map, Value as Json, json};
use contextdb::{
    ColumnDefault, Diagnostic, Error, HelpEntry, IndexType, MemoryHelp, OpenOption, QueryResult,
    SqlStatement, TableMeta, Value,
};
use std::borrow::Cow;
use std::io::{self, BufWriter, Read, Result, Write, stderr, stdout};
use std::process::ExitCode;
/// What a statement or a command ends in: printed, not printed, or refused.
pub type Outcome = std::result::Result<Result<()>, Refusal>;
#[derive(Clone, Copy)]
pub struct Output {
    pub json: bool,
    /// The flag or flags that raise the memory of a read.
    pub raise_read: &'static str,
    pub result_bytes: u64,
}
impl Output {
    pub fn result(self, r: &QueryResult) -> Result<()> {
        if r.columns().is_empty() {
            self.rows_affected(r.rows_affected())
        } else {
            self.rows("result", r, None)
        }
    }
    pub fn rows(self, key: &str, result: &QueryResult, more: Option<bool>) -> Result<()> {
        if self.json {
            // A row is written key by key so that its keys come in the order of `columns`.
            let mut rows = String::new();
            for row in result.rows() {
                if !rows.is_empty() {
                    rows.push(',');
                }
                rows.push('{');
                for (at, (column, value)) in result.columns().iter().zip(row).enumerate() {
                    if at > 0 {
                        rows.push(',');
                    }
                    rows.push_str(&format!("{}:{}", json!(column), to_json(value)));
                }
                rows.push('}');
            }
            writeln!(
                stdout(),
                "{{{}:{{\"columns\":{},\"rows\":[{rows}]{}}}}}",
                json!(key),
                json!(result.columns()),
                more.map(|m| format!(",\"has_more\":{m}"))
                    .unwrap_or_default()
            )
        } else {
            table(result.columns(), result.rows(), stdout().lock())?;
            if let Some(more) = more {
                writeln!(stdout(), "has_more: {more}")?;
            }
            Ok(())
        }
    }

    pub fn fields(self, result: &QueryResult) -> Result<()> {
        if self.json {
            return self.result(result);
        }
        for (at, row) in result.rows().iter().enumerate() {
            if at > 0 {
                writeln!(stdout())?;
            }
            for (name, value) in result.columns().iter().zip(row) {
                writeln!(stdout(), "{name}: {}", to_text(value))?;
            }
        }
        Ok(())
    }

    pub fn rows_affected(self, n: u64) -> Result<()> {
        self.print("rows_affected", json!(n))
    }
    pub fn tables(names: &[String]) -> Json {
        json!({"items":names})
    }
    pub fn schema(table: &str, ddl: &str, m: &TableMeta) -> Json {
        let columns = m.columns.iter().map(|c| {
            let default = c.default.as_ref().map(|d| match d {
                ColumnDefault::Literal(value) => to_json(value),
                _ => json!("NOW()"),
            });
            let (immutable, expires) = (m.immutable_columns.contains(&c.name), m.expires_column.as_ref() == Some(&c.name));
            json!({"name":c.name,"type":c.column_type.to_string(),"nullable":c.nullable,"primary_key":c.primary_key,"unique":c.unique,"default":default,"immutable":immutable,"expires":expires})
        });
        let indexes = m.indexes.iter().map(|i| {
            let columns = i.columns.iter().map(|c| &c.0).collect::<Vec<_>>();
            let mut index = json!({"name":i.name,"columns":columns});
            match &i.index_type {
                IndexType::JsonPath(path) => {
                    (index["type"], index["path"]) = (json!("json_path"), json!(path))
                }
                IndexType::Words(language) => {
                    index["type"] = json!("words");
                    index["language"] = json!(language.map(|language| language.name()));
                }
                IndexType::Values => index["type"] = json!("values"),
                _ => {}
            }
            index
        });
        let edges = m.propagate_edges.iter().map(|e| json!({"edge_type":e.edge_type,"direction":e.direction,"on_state":e.rule.on_state,"set":e.rule.set,"max_depth":e.rule.max_depth,"abort_on_failure":e.rule.abort_on_failure}));
        let mut doc = json!({"table":table,"columns":columns.collect::<Vec<_>>(),"primary_key":m.columns.iter().filter(|c| c.primary_key).map(|c| &c.name).collect::<Vec<_>>(),"indexes":indexes.collect::<Vec<_>>(),"immutable":m.immutable,"dag_edge_types":m.dag,"propagate":{"edges":edges.collect::<Vec<_>>(),"exclude_vector_states":m.exclude_vector_states},"ddl":ddl});
        let named = |v: Option<String>| v.map(|v| json!(v));
        let optional = [
            ("state_machine", m.state_machine.as_ref().map(|s| json!({"column":s.column,"transitions":s.transitions.iter().map(|(from, to)| json!({"state":from,"next":to})).collect::<Vec<_>>()}))),
            ("retain", m.retain.as_ref().map(|r| json!({"count":r.count,"unit":format!("{:?}", r.unit),"sync_safe":r.sync_safe}))),
            ("history", named(m.history.map(|h| format!("{h:?}")))),
            ("sync_direction", named(m.sync.map(|d| format!("{d:?}")))),
            ("conflict_policy", named(m.conflict.map(|p| format!("{p:?}")))),
        ];
        for (key, value) in optional {
            if let Some(value) = value {
                doc[key] = value;
            }
        }
        doc
    }
    pub fn explain(lines: &str) -> Json {
        json!({"lines":lines.lines().collect::<Vec<_>>()})
    }
    /// All that the list says of each entry: `.help` for a thing, and `contextdb --help`.
    pub fn help(self, entries: &[HelpEntry]) -> Result<()> {
        if self.json {
            return self.print("help", json!(entries));
        }
        entries
            .iter()
            .try_for_each(|entry| write!(stdout(), "{entry}"))
    }
    /// `.help` alone: a line for each thing that can be typed, its name and what it does.
    pub fn help_list(self, entries: &[HelpEntry]) -> Result<()> {
        if self.json {
            return self.help(entries);
        }
        let width = entries.iter().map(|entry| entry.name.len()).max();
        let width = width.unwrap_or(0);
        let mut each = entries.iter();
        each.try_for_each(|e| writeln!(stdout(), "{:width$}  {}", e.name, e.does))
    }
    pub fn notice(self, notice: &Notice) {
        let kind = match notice {
            Notice::CanWrite | Notice::OnlyReads => "session",
            Notice::Created { .. } => "created",
            Notice::WaitingForWriter { .. } | Notice::WaitingForReaders { .. } => "waiting",
            Notice::OpenedPastDamage { .. } | Notice::NewestCommitDropped => "opened_past_damage",
            Notice::WriterStopped { .. } | Notice::WriterBack { .. } => "writer",
            Notice::StillReading { .. } => "statement_progress",
            Notice::CopyStartsOver { .. } => "copy_starts_over",
            Notice::StoreAboveDiskLimit | Notice::DiskShorterThanLimit { .. } => "disk_limit",
            Notice::AlreadyInTransaction | Notice::NoTransaction => "warning",
            Notice::StatementNotEnded => "statement_not_ended",
            Notice::NothingToCorrect { .. } => "doctor",
            Notice::StoreReset { .. } => "reset",
            Notice::UsageInHelp { .. } => "usage",
            Notice::Trace { .. } => "trace",
        };
        let message = notice.to_string();
        let note = json!({"class":"io","message":message,"detail":{"kind":kind}});
        let _ = self.print("notice", note);
    }
    /// After the row of a `SET DISK_LIMIT` or `SHOW DISK_LIMIT`: a sentence when the files are
    /// over the limit, and one when the disk is known to have less free than the limit allows.
    pub fn disk_limit_notices(self, r: &QueryResult) {
        let n = |at: usize| match r.rows().first()?.get(at)? {
            Value::Int64(n) => u64::try_from(*n).ok(),
            Value::Text(s) => s.parse::<u64>().ok(),
            _ => None,
        };
        let (Some(limit), Some(on_disk)) = (n(0), n(3)) else {
            return;
        };
        if on_disk > limit {
            self.notice(&Notice::StoreAboveDiskLimit);
        }
        if let (Some(used), Some(free)) = (n(1), n(2))
            && free < limit.saturating_sub(used)
        {
            self.notice(&Notice::DiskShorterThanLimit { available: free });
        }
    }
    /// A statement's tag, as PostgreSQL prints it: `DECLARE CURSOR`, `CLOSE CURSOR`.
    pub fn tag(self, tag: &str) -> Result<()> {
        self.print("command", json!(tag))
    }
    pub fn trace_state(self, state: &str) -> Result<()> {
        self.print("trace", json!(state))
    }
    pub fn trace(self, r: &QueryResult) {
        let _=self.print("trace",json!({"rows_examined":r.rows_examined(),"distance_evaluations":r.distance_evaluations(),"cache_hits":r.pages().map(|pages|pages.0),"cache_reads":r.pages().map(|pages|pages.1),"peak_bytes":r.peak_bytes()}));
    }
    pub fn export_report(self, kind: &str, value: impl serde::Serialize) -> Result<()> {
        self.print(kind, json!(value))
    }
    /// Prints a refusal: each part of it on a line of its own, or all of them as one JSON document.
    /// `at` is the line that it stands at, which `named` says the refusal names itself, and what
    /// was typed there.
    pub fn error(self, refusal: &Refusal, at: Option<(u64, &str)>, named: bool) {
        let mut told = refusal.diagnostic_with(OpenOption::flag);
        if let Refusal::Engine { error } = refusal
            && let Error::MemoryLimitExceeded { help, .. } = refused_by(error)
        {
            match help {
                MemoryHelp::RaiseMemoryLimit => told.help = vec!["raise --memory-limit".into()],
                MemoryHelp::RaiseReadMemory => {
                    told.help = vec![format!("raise {}", self.raise_read)];
                }
                _ => {}
            }
        }
        // The error stream is there to say what went wrong; when it is gone, nobody listens.
        let _ = if self.json {
            let mut error = json!(told);
            error["class"] = json!(class(refusal));
            error["detail"] = detail(refusal, at.map(|at| at.1));
            if let Some((line, _)) = at {
                error["line"] = json!(line);
            }
            writeln!(stderr().lock(), "{}", json!({ "error": error }))
        } else {
            print_lines(&told, at.map(|at| at.0).filter(|_| !named), stderr().lock())
        };
    }
    /// Says why an answer could not be written. Where whoever read the answers has left, as `head`
    /// does, that is no failure and nobody is there to be told. Answers whether it was one.
    pub fn report_unwritten(self, error: &io::Error) -> bool {
        let failed = error.kind() != io::ErrorKind::BrokenPipe;
        if failed {
            let reason = error.to_string();
            self.error(&Refusal::OutputFailed { reason }, None, false);
        }
        failed
    }
    /// What refuses the command line itself, which ends the program with status 2.
    pub fn refuse_command_line(self, refusal: &Refusal) -> ExitCode {
        self.error(refusal, None, false);
        ExitCode::from(2)
    }

    fn print(self, kind: &str, value: Json) -> Result<()> {
        let mut out: Box<dyn Write> = if kind == "notice" || (kind == "trace" && value.is_object())
        {
            Box::new(stderr())
        } else {
            Box::new(stdout())
        };
        self.write(kind, value, &mut out)
    }
    /// Writes one answer, as JSON or text, to `out`.
    pub fn write(self, kind: &str, value: Json, mut out: impl Write) -> Result<()> {
        if self.json {
            return writeln!(out, "{}", json!({kind:value}));
        }
        match kind {
            "notice" => return writeln!(out, "{}", value["message"].as_str().unwrap_or("")),
            "rows_affected" => return writeln!(out, "ok (rows_affected={value})"),
            "schema" => return writeln!(out, "{}", value["ddl"].as_str().unwrap_or("").trim_end()),
            "trace" if value.is_string() => {
                let state = value.as_str().unwrap_or_default().to_owned();
                return writeln!(out, "{}", Notice::Trace { state });
            }
            "command" => return writeln!(out, "{}", value.as_str().unwrap_or("")),
            _ => {}
        }
        let lines = match kind {
            "tables" => value["items"].as_array(),
            "explain" => value["lines"].as_array(),
            _ => None,
        };
        if let Some(lines) = lines {
            for line in lines {
                writeln!(out, "{}", line.as_str().unwrap_or(""))?;
            }
            return Ok(());
        }
        let items = match &value {
            Json::Array(a) => a.clone(),
            Json::Object(o) if o.values().any(Json::is_array) => o
                .iter()
                .flat_map(|(k, v)| v.as_array().into_iter().flatten().map(|v| json!({k:v})))
                .collect(),
            _ => vec![value],
        };
        let mut rows = Vec::new();
        let mut columns = std::collections::BTreeSet::new();
        for item in items {
            let mut row = std::collections::BTreeMap::new();
            flatten("", &item, &mut row);
            columns.extend(row.keys().cloned());
            rows.push(row);
        }
        let columns = columns.into_iter().collect::<Vec<_>>();
        let rows = rows
            .iter()
            .map(|r| {
                columns
                    .iter()
                    .map(|c| r.get(c).cloned().unwrap_or(Value::Null))
                    .collect()
            })
            .collect::<Vec<_>>();
        table(&columns, &rows, out)
    }
}
/// A refusal at a terminal. A syntax of more than four lines is not repeated behind a slip: the
/// line says which `.help` shows it.
fn print_lines(told: &Diagnostic, line: Option<u64>, mut out: impl Write) -> Result<()> {
    let line = line
        .map(|line| format!("line {line}: "))
        .unwrap_or_default();
    writeln!(out, "Error: {line}{}", told.message)?;
    if let Some(note) = &told.note {
        writeln!(out, "note:  {note}")?;
    }
    for help in &told.help {
        writeln!(out, "help:  {help}")?;
    }
    let Some(usage) = &told.usage else {
        return Ok(());
    };
    let mut entries = SqlStatement::help_entries().chain(ShellCommand::help_entries());
    match entries.find(|entry| told.short_usage().is_none() && entry.usage == **usage) {
        Some(entry) => {
            let words = entry.name.to_lowercase();
            writeln!(out, "usage: {}", Notice::UsageInHelp { words })
        }
        None => writeln!(out, "usage: {}", usage.replace('\n', "\n       ")),
    }
}
/// The class of a refusal, by what the caller can do: io for the store and the writer it reaches,
/// command for misuse of the shell, sql for the statement.
fn class(refusal: &Refusal) -> &'static str {
    match refusal {
        Refusal::Engine { error } | Refusal::AnswerTooLarge { error, .. } => error.class(),
        own => own.class(),
    }
}
/// What refused: of an open that dropped a damaged commit, the error it met then.
fn refused_by(error: &Error) -> &Error {
    match error {
        Error::OpenedPastDamage { error, .. } => error,
        error => error,
    }
}
/// What a program reads beside the sentences: which refusal it is, its numbers, and for an answer
/// over a limit of its rows or bytes the statement to run in its place.
fn detail(refusal: &Refusal, typed: Option<&str>) -> Json {
    let mut detail = Map::new();
    let mut put = |key: &str, value: Json| detail.insert(key.to_owned(), value);
    let error = match refusal {
        Refusal::Engine { error } => error,
        Refusal::AnswerTooLarge { error, bytes } => {
            put("required_bytes", json!(bytes));
            error
        }
        own => {
            put("kind", json!(snake_case(own.name())));
            return Json::Object(detail);
        }
    };
    put("kind", json!(snake_case(error.name())));
    match refused_by(error) {
        Error::MemoryLimitExceeded {
            requested_bytes,
            available_bytes,
            limit_bytes,
            ..
        } => {
            put("requested_bytes", json!(requested_bytes));
            put("available_bytes", json!(available_bytes));
            put("limit_bytes", json!(limit_bytes));
        }
        Error::DiskFull {
            current_bytes,
            limit_bytes,
            free_bytes,
            ..
        } => {
            put("current_bytes", json!(current_bytes));
            put("limit_bytes", json!(limit_bytes));
            put("free_bytes", json!(free_bytes));
        }
        Error::DiskLimitExceeded {
            current_bytes,
            limit_bytes,
            ..
        } => {
            put("current_bytes", json!(current_bytes));
            put("limit_bytes", json!(limit_bytes));
        }
        Error::ReadLimitExceeded { option, value } => {
            put("limit", json!(option.rust_name().rsplit("::").next()));
            put("value", json!(value));
            let remedy = typed.and_then(|typed| remedy_command(typed, *option, *value));
            if let Some((statement, command)) = remedy {
                if statement {
                    put("statement", json!(typed));
                }
                put("remedy_command", json!(command));
            }
        }
        _ => {}
    }
    Json::Object(detail)
}
/// What to run in place of what was typed when its answer is over a limit, and whether that was a
/// statement and not a FETCH.
fn remedy_command(typed: &str, option: OpenOption, limit: u64) -> Option<(bool, String)> {
    match (cursor_of_fetch(typed), option) {
        (Some(cursor), OpenOption::ResultRows) => {
            Some((false, format!("FETCH {limit} FROM {cursor}")))
        }
        (None, OpenOption::ResultRows | OpenOption::ResultBytes)
            if !typed.starts_with(['.', '\\']) =>
        {
            Some((true, format!("DECLARE c CURSOR FOR {typed}")))
        }
        _ => None,
    }
}
/// The name of an error as a program reads it: `ReadLimitExceeded` is `read_limit_exceeded`.
fn snake_case(name: &str) -> String {
    let mut word = String::new();
    for c in name.chars() {
        if c.is_ascii_uppercase() && !word.is_empty() {
            word.push('_');
        }
        word.push(c.to_ascii_lowercase());
    }
    word
}

/// One value as JSON.
fn to_json(value: &Value) -> Json {
    match value {
        Value::Null => Json::Null,
        Value::Bool(value) => json!(value),
        Value::Int64(value) | Value::Timestamp(value) => json!(value),
        Value::Float64(value) => json!(value),
        Value::Text(value) => json!(value),
        Value::Uuid(value) => json!(value.to_string()),
        Value::Json(value) => value.clone(),
        Value::Vector(value) => json!(value),
        Value::TxId(value) => json!(value.get()),
    }
}

/// One value as a person reads it in a table.
fn to_text(value: &Value) -> Cow<'_, str> {
    Cow::Owned(match value {
        Value::Null => return "NULL".into(),
        Value::Text(value) => return value.as_str().into(),
        Value::Bool(value) => value.to_string(),
        Value::Int64(value) | Value::Timestamp(value) => value.to_string(),
        Value::Float64(value) => value.to_string(),
        Value::Uuid(value) => value.to_string(),
        Value::Json(value) => value.to_string(),
        Value::Vector(value) => format!("{value:?}"),
        Value::TxId(value) => value.get().to_string(),
    })
}

/// Prints the rows as a bordered table with a `(N rows)` line under it, `(1 row)` for one. With no
/// rows only that line is printed. A row is made as it is printed, so that one wide cell takes its
/// own memory and not that of every row.
pub fn table(columns: &[String], rows: &[Vec<Value>], out: impl Write) -> Result<()> {
    let mut out = BufWriter::new(out);
    if !rows.is_empty() {
        let mut widths: Vec<usize> = columns.iter().map(|name| name.chars().count()).collect();
        for row in rows {
            for (width, cell) in widths.iter_mut().zip(row) {
                *width = (*width).max(to_text(cell).chars().count());
            }
        }
        // `n` times one character: a formatter refuses a width past 65,535.
        let repeat = |out: &mut BufWriter<_>, c, n: usize| {
            io::copy(&mut io::repeat(c).take(n as u64), out).map(drop)
        };
        let border = |out: &mut BufWriter<_>| {
            for width in &widths {
                write!(out, "+")?;
                repeat(out, b'-', width + 2)?;
            }
            writeln!(out, "+")
        };
        let line = |out: &mut BufWriter<_>, cells: &mut dyn Iterator<Item = Cow<'_, str>>| {
            write!(out, "|")?;
            for (cell, width) in cells.zip(&widths) {
                write!(out, " {cell}")?;
                repeat(out, b' ', width - cell.chars().count())?;
                write!(out, " |")?;
            }
            writeln!(out)
        };
        border(&mut out)?;
        line(&mut out, &mut columns.iter().map(|name| name.into()))?;
        border(&mut out)?;
        for row in rows {
            line(&mut out, &mut row.iter().map(to_text))?;
        }
        border(&mut out)?;
    }
    match rows.len() {
        1 => writeln!(out, "(1 row)")?,
        count => writeln!(out, "({count} rows)")?,
    }
    out.flush()
}

fn cell_from_json(v: &Json) -> Value {
    match v {
        Json::Null => Value::Null,
        Json::String(s) => Value::Text(s.clone()),
        v => Value::Json(v.clone()),
    }
}
fn flatten(prefix: &str, v: &Json, row: &mut std::collections::BTreeMap<String, Value>) {
    match v {
        Json::Object(o) => {
            for (k, v) in o {
                flatten(
                    &if prefix.is_empty() {
                        k.clone()
                    } else {
                        format!("{prefix}.{k}")
                    },
                    v,
                    row,
                );
            }
        }
        Json::Array(a) => {
            for (i, v) in a.iter().enumerate() {
                flatten(&format!("{prefix}.{i}"), v, row);
            }
        }
        v => {
            row.insert(prefix.into(), cell_from_json(v));
        }
    }
}
