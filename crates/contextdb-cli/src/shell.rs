//! Statement collection and dispatch; the library owns reads, cursors and transactions.
use crate::input::{Scan, comment_end, scan};
use crate::interrupt;
use crate::output::{Json, Output, json};
use contextdb::{
    Cursor, Database, Error, Maintenance, QueryResult, ReadSession, Result, Transaction,
};
use rustyline::DefaultEditor;
use rustyline::error::ReadlineError;
use std::collections::HashMap;
use std::io::{self, Write};
use std::num::NonZeroUsize;
use std::ops::ControlFlow;
use std::sync::{Arc, atomic::Ordering::SeqCst};
pub struct Store {
    pub reader: Arc<ReadSession>,
    pub writer: Option<Database>,
    pub mode: Maintenance,
}
const HELP: &[&str] = &[
    "<statement>; Run SQL; BEGIN; COMMIT; ROLLBACK; need --write.",
    ".tables \\dt   .schema <table> \\d <table>",
    ".explain <sql>      Show the path a statement would take, without running it.",
    "DECLARE <name> [NO SCROLL] CURSOR FOR <query>; FETCH [<n> | NEXT] [FROM | IN] <name>;",
    "CLOSE <name> | ALL; Page a read; FETCH gives 1 row unless told more.",
    ".events status   .maintenance run | status (needs --write)",
    "SHOW VECTOR_INDEXES; SHOW VECTOR_PARTITIONS; Describe vectors.",
    "SHOW STATEMENT_STATISTICS; RESET STATEMENT_STATISTICS; Count the work of statements.",
    "SHOW EVENTS [WHERE ...] [LIMIT n [OFFSET m]]; Inspect saved commit events (newest first).",
    "SHOW SINKS; SHOW SCHEDULES; SHOW STORE_ID; Inspect sinks, schedules, and the store ID.",
    "CREATE [OR REPLACE] FUNCTION <name> AS '<statement>'; DROP FUNCTION [IF EXISTS] <name>;",
    "CREATE TRIGGER <name> AFTER INSERT|UPDATE|DELETE [OR ...] ON <table> FOR EACH ROW EXECUTE FUNCTION <f>();",
    "  AFTER takes one change per trigger. Use separate triggers instead of OR.",
    "SHOW FUNCTIONS; List functions. --definition <file> applies declarations at open.",
    ".verify   .trace on | off   .help [vector | propagate] \\?   .quit \\q",
];
const VECTOR_HELP: &[&str] = &[
    "<column> VECTOR(<n>) [WITH (quantization = 'f32'|'sq8'|'sq4')] [PARTITION_KEY (<column>, ...)]",
    "  [MAX_PARTITIONS <n>] [SEARCH_MODE AUTO|EXACT|INDEXED] [INDEXING_THRESHOLD <n>]",
    "SELECT ... ORDER BY <column> <=> [0.1, 0.2] LIMIT <n> [USE VECTOR AUTO|EXACT|INDEXED]",
    "SHOW VECTOR_INDEXES; SHOW VECTOR_PARTITIONS;",
];
const PROPAGATE_HELP: &[&str] = &[
    "<column> REFERENCES <table>(<column>) ON STATE <state> PROPAGATE SET <state> [MAX DEPTH <n>] [ABORT ON FAILURE]",
    "PROPAGATE ON EDGE <type> INCOMING|OUTGOING|BOTH STATE <state> SET <state> [MAX DEPTH <n>] [ABORT ON FAILURE]",
    "PROPAGATE ON STATE <state> EXCLUDE VECTOR",
];
pub struct Shell<'a> {
    store: &'a Store,
    terminal: bool,
    pub interrupted: bool,
    output: Output,
    state: State<'a>,
    pending: String,
    refused: bool,
    failed: bool,
    stop: bool,
    line: u64,
    start: u64,
    trace: bool,
    writer: Option<bool>,
}
/// A shell holds a transaction or a cursor, never both: a cursor reads committed data only.
enum State<'a> {
    Idle,
    Transaction(Box<Transaction<'a>>),
    Cursor { name: String, cursor: Box<Cursor> },
}
pub fn succeeded(terminal: bool, refused: bool, failed: bool) -> bool {
    !failed && (terminal || !refused)
}
pub fn banner(writer: bool) -> &'static str {
    if writer {
        "write session — mutations are enabled"
    } else {
        "read-only session — pass --write to mutate"
    }
}
pub fn prompt(writer: bool, pending: bool) -> &'static str {
    match (writer, pending) {
        (_, true) => "      ...> ",
        (true, false) => "contextdb> ",
        (false, false) => "contextdb(ro)> ",
    }
}
/// Whether the run succeeded, and whether an interrupt ended it.
pub fn run(store: &Store, output: Output, stop: bool, terminal: bool) -> (bool, bool) {
    let mut s = Shell::new(store, output, stop, terminal);
    if terminal {
        s.at_a_terminal();
        return (succeeded(true, s.refused, s.failed), false);
    }
    let (lines, input) = std::sync::mpsc::channel();
    let (end, reading) = (Err(io::ErrorKind::UnexpectedEof.into()), lines.clone());
    #[allow(
        clippy::disallowed_methods,
        reason = "input read beside the statements, so an interrupt wakes a waiting run"
    )]
    std::thread::spawn(move || {
        io::stdin()
            .lines()
            .chain([end])
            .try_for_each(|l| reading.send(l))
    });
    let ok = interrupt::running(interrupt::Active::Input(lines), || {
        for line in input {
            match line {
                Ok(line) => {
                    if s.line(&line).is_break() {
                        return succeeded(false, s.refused, s.failed);
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {
                    s.interrupted = true;
                    return false;
                }
                Err(e) => {
                    s.output.refusal(
                        "io",
                        &format!("line {} of the input is not text: {e}", s.line + 1),
                    );
                    return false;
                }
            }
        }
        let rest = std::mem::take(&mut s.pending);
        let _ = s.statement(&rest);
        succeeded(false, s.refused, s.failed)
    });
    (ok, s.interrupted)
}
impl<'a> Shell<'a> {
    pub fn new(store: &'a Store, output: Output, stop: bool, terminal: bool) -> Self {
        Shell {
            store,
            terminal,
            interrupted: false,
            output,
            state: State::Idle,
            pending: String::new(),
            refused: false,
            failed: false,
            stop: stop && !terminal,
            line: 0,
            start: 1,
            trace: false,
            writer: None,
        }
    }
    fn at_a_terminal(&mut self) {
        let writer = self.store.writer.is_some();
        let mut editor = match DefaultEditor::new() {
            Ok(e) => e,
            Err(e) => {
                self.output.refusal("io", &e.to_string());
                self.failed = true;
                return;
            }
        };
        eprintln!("{}", banner(writer));
        loop {
            match editor.readline(prompt(writer, !self.pending.is_empty())) {
                Ok(line) => {
                    let _ = editor.add_history_entry(line.trim());
                    if self.line(&line).is_break() {
                        break;
                    }
                }
                Err(ReadlineError::Interrupted) => self.pending.clear(),
                Err(ReadlineError::Eof) => break,
                Err(e) => {
                    self.output.refusal("io", &e.to_string());
                    self.failed = true;
                    break;
                }
            }
        }
        if !self.pending.is_empty() {
            eprintln!("Discarding incomplete statement (no closing `;`).");
        }
    }
    pub fn line(&mut self, line: &str) -> ControlFlow<()> {
        self.line += 1;
        if self.pending.is_empty() {
            self.start = self.line;
            if line.trim().starts_with(['.', '\\']) {
                return self.command(line.trim());
            }
        }
        self.pending.push_str(line);
        self.pending.push('\n');
        loop {
            match scan(&self.pending) {
                Scan::Ends(end) => {
                    let text: String = self.pending.drain(..end).collect();
                    let lines = text.bytes().filter(|b| *b == b'\n').count() as u64;
                    if self.statement(&text).is_break() {
                        return ControlFlow::Break(());
                    }
                    self.start += lines;
                }
                Scan::Open => break,
                Scan::Blank => {
                    self.pending.clear();
                    break;
                }
            }
        }
        ControlFlow::Continue(())
    }
    fn command(&mut self, line: &str) -> ControlFlow<()> {
        let mut words = line.split_whitespace();
        let answer = match (words.next(), words.next(), words.next()) {
            (Some(".tables" | "\\dt"), None, _) => self.measured(
                "tables",
                self.store.reader.table_names().map(|v| Output::tables(&v)),
            ),
            (Some(".schema" | "\\d"), Some(t), None) => {
                let reader = &self.store.reader;
                let meta = reader.table_meta(t);
                let doc = reader
                    .declaration(t)
                    .and_then(|v| meta.map(|m| Output::schema(t, &v, &m)));
                self.measured("schema", doc)
            }
            (Some(".explain"), Some(_), _) => {
                let lines = self
                    .store
                    .reader
                    .explain(line[8..].trim().trim_end_matches(';'));
                self.measured("explain", lines.map(|v| Output::explain(&v)))
            }
            (Some(".help" | "\\?"), None, _) => Ok(self.output.help(HELP)),
            (Some(".help" | "\\?"), Some("vector"), None) => Ok(self.output.help(VECTOR_HELP)),
            (Some(".help" | "\\?"), Some("propagate"), None) => {
                Ok(self.output.help(PROPAGATE_HELP))
            }
            (Some(".quit" | ".exit" | "\\q"), None, _) => return ControlFlow::Break(()),
            (Some(".verify"), None, _) => return self.statement("SHOW CONTENT_SIZE"),
            (Some(".events"), Some("status"), None) => self.measured("events", self.store.reader.event_bus_status()
            .map(|v|json!(&*v))),
            (Some(".maintenance"),Some("run"),None)=>self.store.writer.as_ref().ok_or(Error::ReadOnlySession).and_then(Database::run_maintenance_cycle).map(|r|self.output.status("maintenance_cycle",r)),
            (Some(".maintenance"), Some("compact"), steps) => self.store.writer.as_ref().ok_or(Error::ReadOnlySession).and_then(|db| {
                let steps = steps.map_or(Ok(u32::MAX), str::parse::<u32>).map_err(|_| Error::ParseError("steps is a whole number".into()))?;
                let (mut report, mut moved) = (Default::default(), 0);
                for _ in 0..steps {
                    report = db.compact_now()?;
                    moved += report.compacted_pages.unwrap_or(0);
                    if report.work_remaining != Some(true) || report.compaction_waiting_on.is_some() {
                        break;
                    }
                }
                report.compacted_pages = Some(moved);
                report.page_slack_ratio = db.page_slack_ratio();
                Ok(report)
            }).map(|r| self.output.status("maintenance_cycle", r)),
            (Some(".maintenance"),Some("status"),None)=>self.measured("maintenance",self.store.writer.as_ref().ok_or(Error::ReadOnlySession).and_then(|db|Ok(json!({"mode":if self.store.mode==Maintenance::Engine {"engine"}else{"caller"},"last_cycle":db.last_maintenance_cycle()?,"opened_past_damage":db.opened_past_damage()?})))),
            (Some(".trace"), Some(state @ ("on" | "off")), None) => {
                self.trace = state == "on";
                Ok(self.output.trace_state(state))
            }
            _ => {
                self.refused = true;
                let first = line.split_whitespace().next().unwrap_or_default();
                let usage = HELP
                    .iter()
                    .find(|h| h.split_whitespace().any(|w| w == first));
                self.output.unknown_command(line, usage.copied());
                Ok(Ok(()))
            }
        };
        self.answered(answer, line)
    }
    /// PostgreSQL's DECLARE, FETCH and CLOSE; `None` for any other statement.
    fn cursor(&mut self, sql: &str) -> Option<Result<io::Result<()>>> {
        let mut words = Words(sql);
        let first = words.next()?.ok()?;
        if first == "declare" {
            return Some(self.declare(words));
        } else if first != "fetch" && first != "close" {
            return None;
        }
        let words = match words.collect::<Result<Vec<String>>>() {
            Ok(words) => words,
            Err(e) => return Some(Err(e)),
        };
        let words: Vec<&str> = words.iter().map(String::as_str).collect();
        Some(match (first.as_str(), &words[..]) {
            ("fetch", rest) => self.fetch(rest),
            (_, [x]) => {
                match &mut self.state {
                    State::Cursor { name, .. } if *x == "all" || name == identifier(x) => {
                        self.state = State::Idle
                    }
                    _ if *x == "all" => {}
                    _ => return Some(self.missing(identifier(x))),
                }
                Ok(self.output.tag("CLOSE CURSOR"))
            }
            _ => self.refuse("usage", "CLOSE <name> | CLOSE ALL"),
        })
    }
    fn declare(&mut self, mut words: Words) -> Result<io::Result<()>> {
        let usage = "DECLARE <name> [NO SCROLL] CURSOR FOR <query>";
        let name = words.next().transpose()?.unwrap_or_default();
        let options = words
            .by_ref()
            .take_while(|w| !matches!(w, Ok(w) if w == "cursor"));
        let options = options.collect::<Result<Vec<String>>>()?;
        let options: Vec<&str> = options.iter().map(String::as_str).collect();
        let next = words.next().transpose()?;
        // The query is the text after FOR, as it was typed.
        let query = words.0.trim();
        match (&options[..], next.as_deref()) {
            (options, _) if options.ends_with(&["scroll"]) && options != ["no", "scroll"] => {
                return self.refuse("unsupported", "SCROLL cursors are not supported");
            }
            (_, Some("with")) if matches!(Words(query).next(), Some(Ok(w)) if w == "hold") => {
                let why = "a cursor cannot be open while a transaction is, so there is no commit to hold it across";
                return self.refuse("unsupported", &format!("WITH HOLD is not supported: {why}"));
            }
            ([] | ["no", "scroll"], Some("for")) if !name.is_empty() && !query.is_empty() => {}
            _ => return self.refuse("usage", usage),
        }
        match &self.state {
            State::Transaction(_) => {
                let why = "a cursor reads committed data only; COMMIT or ROLLBACK first";
                return self.refuse("cursor_transaction_active", why);
            }
            // A finished cursor, past its last row or ended by a timeout or failure, holds
            // nothing, so a new one takes its place as if it had been closed.
            State::Cursor { name, cursor } if cursor.has_more() => {
                let why = format!("cursor \"{name}\" already exists; CLOSE it first");
                return self.refuse("cursor_already_open", &why);
            }
            State::Cursor { .. } | State::Idle => {}
        }
        let reader = &self.store.reader;
        let cursor = interrupt::reading(reader, || reader.open_cursor(query, &HashMap::new()))?;
        self.state = State::Cursor {
            name: identifier(&name).to_owned(),
            cursor: Box::new(cursor),
        };
        Ok(self.output.tag("DECLARE CURSOR"))
    }
    fn fetch(&mut self, words: &[&str]) -> Result<io::Result<()>> {
        let (rows, rest) = match words {
            ["next", rest @ ..] if !rest.is_empty() => (Ok(NonZeroUsize::MIN), rest),
            [n, rest @ ..] if !rest.is_empty() && n.bytes().all(|b| b.is_ascii_digit()) => {
                (n.parse(), rest)
            }
            rest => (Ok(NonZeroUsize::MIN), rest),
        };
        let (["from" | "in", x] | [x]) = rest else {
            return self.refuse("usage", "FETCH [<n> | NEXT] [FROM | IN] <name>");
        };
        let rows =
            rows.map_err(|_| Error::ParseError("FETCH takes a count of 1 or more".into()))?;
        let reader = &self.store.reader;
        match &mut self.state {
            State::Cursor { name, cursor } if name == identifier(x) => {
                let page = interrupt::reading(reader, || cursor.fetch(Some(rows)))?;
                Ok(self.output.cursor(&page, cursor.has_more()))
            }
            _ => self.missing(identifier(x)),
        }
    }
    fn missing(&mut self, name: &str) -> Result<io::Result<()>> {
        self.refuse(
            "cursor_not_found",
            &format!("cursor \"{name}\" does not exist"),
        )
    }
    fn statement(&mut self, text: &str) -> ControlFlow<()> {
        let sql = text.trim().trim_end_matches(';').trim_end();
        if sql.is_empty() {
            return ControlFlow::Continue(());
        }
        let result = (|| {
            let current = self.store.reader.writer_running()?;
            if self.writer.is_some_and(|old| old != current) {
                let n = self.store.reader.committed_watermark()?.get();
                let what = ["the writer stopped", "the writer is back"][usize::from(current)];
                self.output
                    .notice("writer", &format!("{what}; reading commit {n}"));
            }
            self.writer = Some(current);
            if let Some(answer) = self.cursor(sql) {
                answer
            } else if sql.eq_ignore_ascii_case("BEGIN") {
                self.begin()
            } else if sql.eq_ignore_ascii_case("COMMIT") {
                self.end(Transaction::commit)
            } else if sql.eq_ignore_ascii_case("ROLLBACK") {
                self.end(|t| {
                    t.rollback();
                    Ok(())
                })
            } else {
                let result = self.execute(sql)?;
                if self.trace {
                    self.output.trace(&result);
                }
                let printed = if result.is_report() {
                    self.output.fields(&result)
                } else {
                    self.output.result(&result)
                };
                // Read past comments, as the statement is.
                let mut words = Words(sql).map_while(Result::ok);
                let disk = matches!((words.next(), words.next()), (Some(verb), Some(name))
                    if ["set", "show"].contains(&verb.as_str()) && name.starts_with("disk_limit"));
                Ok(printed.inspect(|()| {
                    if disk {
                        self.output.limit_notes(&result)
                    }
                }))
            }
        })();
        self.answered(result, sql)
    }
    fn answered(&mut self, answer: Result<io::Result<()>>, sql: &str) -> ControlFlow<()> {
        match answer {
            Ok(Ok(())) => {}
            Err(e) => {
                self.refused = true;
                self.output.error(&e, Some((self.start, sql)));
            }
            Ok(Err(e)) => {
                if e.kind() != io::ErrorKind::BrokenPipe {
                    self.failed = true;
                    self.output.refusal("io", &e.to_string());
                }
                return ControlFlow::Break(());
            }
        }
        self.interrupted |= interrupt::FIRED.swap(false, SeqCst) && !self.terminal;
        if self.interrupted || self.stop && self.refused {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
    fn measured(&mut self, kind: &str, value: Result<Json>) -> Result<io::Result<()>> {
        let mut text = Vec::new();
        let drawn = self.output.draw(kind, value?, &mut text);
        if drawn.is_ok() && text.len() as u64 > self.output.result {
            self.output.too_large(text.len() as u64, self.start);
            self.refused = true;
            return Ok(Ok(()));
        }
        Ok(drawn.and_then(|()| io::stdout().write_all(&text)))
    }
    fn refuse(&mut self, kind: &str, message: &str) -> Result<io::Result<()>> {
        self.refused = true;
        self.output.shell_refusal(kind, message, self.start);
        Ok(Ok(()))
    }
    /// The open transaction answers all; else the read session reads, and the writer the rest.
    fn execute(&self, sql: &str) -> Result<QueryResult> {
        let (params, reader) = (HashMap::new(), &self.store.reader);
        let write = |db: &Database| interrupt::writing(db, || db.execute(sql, &params));
        match (&self.state, &self.store.writer) {
            (State::Transaction(tx), Some(db)) => {
                interrupt::writing(db, || tx.execute(sql, &params))
            }
            (_, Some(db)) if !contextdb::read_session_answers(sql) => write(db),
            _ => interrupt::reading(reader, || reader.execute(sql, &params)),
        }
    }
    fn begin(&mut self) -> Result<io::Result<()>> {
        let db = self.store.writer.as_ref().ok_or(Error::ReadOnlySession)?;
        match self.state {
            State::Idle => self.state = State::Transaction(Box::new(db.transaction()?)),
            State::Transaction(_) => self
                .output
                .warning("there is already a transaction in progress"),
            State::Cursor { .. } => {
                let why = "a cursor is open and reads committed data only; CLOSE it first";
                return self.refuse("cursor_transaction_active", why);
            }
        }
        Ok(self.output.rows_affected(0))
    }
    fn end(&mut self, how: impl FnOnce(Transaction<'a>) -> Result<()>) -> Result<io::Result<()>> {
        if self.store.writer.is_none() {
            return Err(Error::ReadOnlySession);
        }
        match std::mem::replace(&mut self.state, State::Idle) {
            State::Transaction(tx) => how(*tx)?,
            other => {
                self.state = other;
                self.output.warning("there is no transaction in progress");
            }
        }
        Ok(self.output.rows_affected(0))
    }
}
/// The words at the front of a statement, read as PostgreSQL reads them: `--` and nested
/// `/* */` comments are skipped, a bare word is folded to ASCII lower case, and a quoted
/// identifier keeps its text, `""` read as one quote, inside its quotes so it is never a keyword.
/// An empty quoted identifier, an unclosed quote and an unclosed comment are syntax errors.
/// The rest of the statement is left in place and unread.
struct Words<'a>(&'a str);
impl Iterator for Words<'_> {
    type Item = Result<String>;
    fn next(&mut self) -> Option<Result<String>> {
        let s = loop {
            let s = self.0.trim_start_matches(|c: char| c.is_ascii_whitespace());
            if let Some(line) = s.strip_prefix("--") {
                self.0 = line.find('\n').map_or("", |at| &line[at..]);
            } else if s.starts_with("/*") {
                let Some(end) = comment_end(s) else {
                    return Some(Err(Error::ParseError("unterminated /* comment".into())));
                };
                self.0 = &s[end..];
            } else {
                break s;
            }
        };
        if let Some(mut rest) = s.strip_prefix('"') {
            let mut word = String::from('"');
            loop {
                let Some((part, after)) = rest.split_once('"') else {
                    let what = "unterminated quoted identifier";
                    return Some(Err(Error::ParseError(what.into())));
                };
                word.push_str(part);
                let Some(more) = after.strip_prefix('"') else {
                    rest = after;
                    break;
                };
                (word, rest) = (word + "\"", more);
            }
            self.0 = rest;
            if word.len() == 1 {
                let what = "zero-length delimited identifier";
                return Some(Err(Error::ParseError(what.into())));
            }
            return Some(Ok(word + "\""));
        }
        let end = s.char_indices().find(|&(at, c)| {
            c.is_ascii_whitespace()
                || c == '"'
                || s[at..].starts_with("--")
                || s[at..].starts_with("/*")
        });
        let (word, rest) = s.split_at(end.map_or(s.len(), |(at, _)| at));
        self.0 = rest;
        (!word.is_empty()).then(|| Ok(word.to_ascii_lowercase()))
    }
}
/// The name a word gives: a quoted identifier without its quotes.
fn identifier(word: &str) -> &str {
    let quoted = word.strip_prefix('"').and_then(|w| w.strip_suffix('"'));
    quoted.unwrap_or(word)
}
