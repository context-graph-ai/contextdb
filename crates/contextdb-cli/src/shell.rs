//! Statement collection and dispatch; the library owns reads, cursors and transactions.
use crate::input::{Scan, Scanner};
use crate::interrupt;
use crate::output::{Json, Outcome, Output, json};
use crate::user_texts::{Notice, Refusal, ShellCommand, find_help};
use contextdb::{Cursor, Database, Error, OpenOption, QueryResult, ReadSession, Transaction};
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
}
pub struct Shell<'a> {
    store: &'a Store,
    terminal: bool,
    pub interrupted: bool,
    output: Output,
    state: State<'a>,
    /// Whether BEGIN was typed, however it went on, and no COMMIT or ROLLBACK since: what follows
    /// is meant for its transaction and is not saved alone.
    begun: bool,
    /// The lines typed since no statement was open.
    typed: String,
    /// Where in them the open statement begins, and the text that the library reads of it.
    began: usize,
    read_from: usize,
    /// How far the open statement is read in search of its `;`.
    scanner: Scanner,
    refused: bool,
    failed: bool,
    stop_at_first_refusal: bool,
    line_number: u64,
    /// The line number of the first of `typed`.
    typed_line_number: u64,
    trace: bool,
    writer_was_running: Option<bool>,
}
/// A shell holds a transaction or a cursor, never both: a cursor reads committed data only.
enum State<'a> {
    Idle,
    Transaction(Box<Transaction<'a>>),
    Cursor { name: String, cursor: Box<Cursor> },
}
/// Whether the run succeeded, and whether an interrupt ended it.
pub fn run(store: &Store, output: Output, stop: bool, terminal: bool) -> (bool, bool) {
    let mut s = Shell::new(store, output, stop, terminal);
    // ONE of these two
    if terminal {
        s.run_at_terminal();
        return (succeeded(true, s.refused, s.failed), false);
    }
    let ok = s.run_from_pipe();
    (ok, s.interrupted)
}
pub fn succeeded(terminal: bool, refused: bool, failed: bool) -> bool {
    !failed && (terminal || !refused)
}
pub fn banner(writer: bool) -> Notice {
    if writer {
        Notice::CanWrite
    } else {
        Notice::OnlyReads
    }
}
pub fn prompt(writer: bool, pending: bool) -> &'static str {
    match (writer, pending) {
        (_, true) => "      ...> ",
        (true, false) => "contextdb> ",
        (false, false) => "contextdb(ro)> ",
    }
}
impl<'a> Shell<'a> {
    pub fn new(store: &'a Store, output: Output, stop: bool, terminal: bool) -> Self {
        Shell {
            store,
            terminal,
            interrupted: false,
            output,
            state: State::Idle,
            begun: false,
            typed: String::new(),
            began: 0,
            read_from: 0,
            scanner: Scanner::default(),
            refused: false,
            failed: false,
            stop_at_first_refusal: stop && !terminal,
            line_number: 0,
            typed_line_number: 1,
            trace: false,
            writer_was_running: None,
        }
    }
    fn run_at_terminal(&mut self) {
        let writer = self.store.writer.is_some();
        let mut editor = match DefaultEditor::new() {
            Ok(e) => e,
            Err(e) => return self.fail(&e),
        };
        self.output.notice(&banner(writer));
        loop {
            match editor.readline(prompt(writer, !self.typed.is_empty())) {
                Ok(line) => {
                    let _ = editor.add_history_entry(line.trim());
                    if self.accept_line(&line).is_break() {
                        break;
                    }
                }
                Err(ReadlineError::Interrupted) => self.clear_typed(),
                Err(ReadlineError::Eof) => break,
                Err(e) => {
                    self.fail(&e);
                    break;
                }
            }
        }
        if !self.typed.is_empty() {
            self.output.notice(&Notice::StatementNotEnded);
        }
    }
    /// Whether the run succeeded. The lines are read beside the statements, so that Ctrl-C wakes a
    /// run that waits for one. One line waits at most: a long script is not held in memory.
    fn run_from_pipe(&mut self) -> bool {
        let (lines, input) = std::sync::mpsc::sync_channel(1);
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
        interrupt::with_target(interrupt::Target::Input(lines), || {
            // Ctrl-C before this had nobody to wake.
            if self.take_interrupt() {
                return false;
            }
            for line in input {
                match line {
                    Ok(line) => {
                        if self.accept_line(&line).is_break() {
                            return succeeded(false, self.refused, self.failed);
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => {
                        self.interrupted = true;
                        return false;
                    }
                    Err(e) => {
                        let (line, reason) = (self.line_number + 1, e.to_string());
                        self.output
                            .error(&Refusal::InputNotText { line, reason }, None, false);
                        return false;
                    }
                }
            }
            // The last statement of a script needs no `;`.
            let rest = self.typed[self.began..].to_owned();
            let _ = self.run_statement(&rest);
            succeeded(false, self.refused, self.failed)
        })
    }
    /// Whether Ctrl-C has ended the script. At a terminal it ends no more than a statement.
    fn take_interrupt(&mut self) -> bool {
        self.interrupted |= interrupt::FIRED.swap(false, SeqCst) && !self.terminal;
        self.interrupted
    }
    fn clear_typed(&mut self) {
        self.typed.clear();
        self.began = 0;
        self.scanner = Scanner::default();
    }
    /// One line of input. A command that begins with a dot runs at once where no statement is open;
    /// a statement runs when its `;` has come.
    pub fn accept_line(&mut self, line: &str) -> ControlFlow<()> {
        if self.take_interrupt() {
            return ControlFlow::Break(());
        }
        self.line_number += 1;
        let open = !self.typed.is_empty();
        self.typed.push_str(line);
        self.typed.push('\n');
        if !open {
            self.typed_line_number = self.line_number;
            if line.trim().starts_with(['.', '\\']) {
                self.read_from = line.len() - line.trim_start().len();
                let line = line.trim();
                let flow = match ShellCommand::read(line) {
                    Some((command, rest)) => self.command(command, rest, line),
                    None => {
                        let refusal = Refusal::UnknownCommand { line: line.into() };
                        self.print_error_and_go_on_or_end(Err(refusal), line)
                    }
                };
                self.clear_typed();
                return flow;
            }
        }
        loop {
            // As often as a whole statement stands there. ONE of these three
            match self.scanner.scan(&self.typed[self.began..]) {
                Scan::Ends(end) => {
                    self.scanner = Scanner::default();
                    let end = self.began + end;
                    let text = self.typed[self.began..end].to_owned();
                    if self.run_statement(&text).is_break() {
                        return ControlFlow::Break(());
                    }
                    // The lines before the one it ends on are finished with.
                    let line = self.typed[self.began..end].rfind('\n');
                    let line = line.map_or(0, |at| self.began + at + 1);
                    let done = self.typed.drain(..line).filter(|c| *c == '\n');
                    self.typed_line_number += done.count() as u64;
                    self.began = end - line;
                }
                Scan::Open => break,
                Scan::Blank => {
                    self.clear_typed();
                    break;
                }
            }
        }
        ControlFlow::Continue(())
    }
    fn run_statement(&mut self, text: &str) -> ControlFlow<()> {
        if self.take_interrupt() {
            return ControlFlow::Break(());
        }
        let sql = text.trim().trim_end_matches(';').trim_end();
        if sql.is_empty() {
            return ControlFlow::Continue(());
        }
        self.read_from = self.began + text.len() - text.trim_start().len();
        if let Err(error) = self.announce_writer_stopped_or_back() {
            return self.print_error_and_go_on_or_end(Err(error.into()), sql);
        }
        if let Some((command, rest)) = command_in(sql) {
            self.begun |= matches!(command, ShellCommand::Begin);
            return self.command(command, rest, sql);
        }
        let result = self.execute(sql).map(|result| {
            let printed = if result.is_report() {
                self.output.fields(&result)
            } else {
                self.output.result(&result)
            };
            // Read past comments, as the statement is.
            let mut words = Words(sql).map_while(Result::ok);
            let disk = matches!((words.next(), words.next()), (Some(verb), Some(name))
                if ["set", "show"].contains(&verb.as_str()) && name.starts_with("disk_limit"));
            printed.inspect(|()| {
                if disk {
                    self.output.disk_limit_notices(&result)
                }
                self.print_trace(&result);
            })
        });
        self.print_error_and_go_on_or_end(result, sql)
    }
    fn print_trace(&self, result: &QueryResult) {
        if self.trace {
            self.output.trace(result);
        }
    }
    /// The open transaction answers all; else the read session reads, and the writer the rest.
    fn execute(&self, sql: &str) -> Result<QueryResult, Refusal> {
        let (params, reader) = (HashMap::new(), &self.store.reader);
        // ONE of these three
        let answer = match (&self.state, &self.store.writer) {
            (State::Transaction(tx), Some(db)) => {
                interrupt::with_writer(db, || tx.execute(sql, &params))
            }
            (_, Some(db)) if !contextdb::read_session_answers(sql) => {
                if self.begun {
                    return Err(Refusal::NoTransactionBegan);
                }
                interrupt::with_writer(db, || db.execute(sql, &params))
            }
            _ => interrupt::with_reader(reader, || reader.execute(sql, &params)),
        };
        Ok(answer?)
    }
    /// Where a statement ends, and a command of the shell but `.quit`: what went wrong is printed,
    /// and the run goes on or ends.
    fn print_error_and_go_on_or_end(&mut self, answer: Outcome, sql: &str) -> ControlFlow<()> {
        match answer {
            Ok(Ok(())) => {}
            Err(mut e) => {
                self.refused = true;
                let first = self.typed_line_number;
                let lines = |before: &str| first + before.matches('\n').count() as u64;
                // The library counts from where the text it reads begins, a user in his script.
                let before = &self.typed[..self.read_from];
                let column = before.chars().rev().take_while(|c| *c != '\n').count();
                let named = move_place(&mut e, lines(before) as usize - 1, column);
                let at = named.map_or_else(|| lines(&self.typed[..self.began]), |at| at as u64);
                self.output.error(&e, Some((at, sql)), named.is_some());
            }
            Ok(Err(e)) => {
                self.failed |= self.output.report_unwritten(&e);
                return ControlFlow::Break(());
            }
        }
        if self.take_interrupt() || self.stop_at_first_refusal && self.refused {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
    /// Says why the terminal does not work, and marks the run as failed.
    fn fail(&mut self, error: &impl ToString) {
        let reason = error.to_string();
        self.output
            .error(&Refusal::TerminalFailed { reason }, None, false);
        self.failed = true;
    }
    /// Says when the program that writes the store has ended or begun since the last statement.
    fn announce_writer_stopped_or_back(&mut self) -> contextdb::Result<()> {
        let current = self.store.reader.writer_running()?;
        if self.writer_was_running.is_some_and(|old| old != current) {
            let commit = self.store.reader.committed_watermark()?;
            self.output.notice(&match current {
                true => Notice::WriterBack { commit },
                false => Notice::WriterStopped { commit },
            });
        }
        self.writer_was_running = Some(current);
        Ok(())
    }
    /// One of the shell's own commands. No arm here takes just any command: one that is new in the
    /// list and is run nowhere does not compile.
    fn command(&mut self, command: ShellCommand, rest: &str, line: &str) -> ControlFlow<()> {
        use ShellCommand::*;
        let mut words = rest.split_whitespace();
        let answer = match (command, words.next(), words.next()) {
            (Tables, None, _) => {
                let names = self.store.reader.table_names();
                self.print_within_result_bytes("tables", names.map(|names| Output::tables(&names)))
            }
            (Schema, ..) => match contextdb::read_identifier(rest.trim()) {
                Some(table) => self.print_schema(&table),
                None => Err(wrong(command, line)),
            },
            (Explain, Some(_), _) => {
                let sql = rest.trim();
                self.read_from += line.len() - sql.len();
                let lines = self.store.reader.explain(sql.trim_end_matches(';'));
                self.print_within_result_bytes("explain", lines.map(|v| Output::explain(&v)))
            }
            (Help, ..) => match &find_help(rest)[..] {
                [] => Err(Refusal::HelpNotFound {
                    words: rest.trim().to_owned(),
                }),
                all if rest.trim().is_empty() => Ok(self.output.help_list(all)),
                found => Ok(self.output.help(found)),
            },
            (Quit, None, _) => return ControlFlow::Break(()),
            (Verify, None, _) => return self.run_statement("SHOW CONTENT_SIZE"),
            (EventsStatus, None, _) => {
                let status = self.store.reader.event_bus_status();
                self.print_within_result_bytes("events", status.map(|v| json!(&*v)))
            }
            (Trace, Some(state @ ("on" | "off")), None) => {
                self.trace = state == "on";
                Ok(self.output.trace_state(state))
            }
            (Begin | Commit | Rollback, ..) => self.run_transaction_command(command, rest, line),
            (Declare, ..) => self.declare(Words(rest), line),
            (Fetch, ..) => self.fetch(rest, line),
            (Close, ..) => self.close(rest, line),
            (Tables | Explain | Quit | Verify | EventsStatus | Trace, ..) => {
                Err(wrong(command, line))
            }
        };
        self.print_error_and_go_on_or_end(answer, line)
    }
    fn print_schema(&mut self, table: &str) -> Outcome {
        let reader = &self.store.reader;
        let (ddl, meta) = (reader.declaration(table)?, reader.table_meta(table)?);
        self.print_within_result_bytes("schema", Ok(Output::schema(table, &ddl, &meta)))
    }
    /// Prints an answer about the store, which the limit on the bytes of an answer holds for too.
    fn print_within_result_bytes(&mut self, kind: &str, value: contextdb::Result<Json>) -> Outcome {
        let mut text = Vec::new();
        let drawn = self.output.write(kind, value?, &mut text);
        let (bytes, value) = (text.len() as u64, self.output.result_bytes);
        if drawn.is_ok() && bytes > value {
            let option = OpenOption::ResultBytes;
            let error = Error::ReadLimitExceeded { option, value };
            return Err(Refusal::AnswerTooLarge { error, bytes });
        }
        Ok(drawn.and_then(|()| io::stdout().write_all(&text)))
    }
    /// BEGIN, COMMIT or ROLLBACK, with nothing behind it or with TRANSACTION or WORK.
    fn run_transaction_command(
        &mut self,
        command: ShellCommand,
        rest: &str,
        line: &str,
    ) -> Outcome {
        let words = Words(rest)
            .take(2)
            .collect::<Result<Vec<String>, Refusal>>()?;
        match words.iter().map(String::as_str).collect::<Vec<_>>()[..] {
            [] | ["transaction" | "work"] => {}
            _ => return Err(wrong(command, line)),
        }
        match command {
            ShellCommand::Begin => self.begin(),
            ShellCommand::Commit => self.end(Transaction::commit),
            _ => self.end(|t| {
                t.rollback();
                Ok(())
            }),
        }
    }
    fn begin(&mut self) -> Outcome {
        let db = self.store.writer.as_ref().ok_or(Error::ReadOnlySession)?;
        match self.state {
            State::Transaction(_) => self.output.notice(&Notice::AlreadyInTransaction),
            State::Cursor { ref cursor, .. } if cursor.has_more() => {
                return Err(Refusal::TransactionCursorOpen);
            }
            // As for DECLARE, a finished cursor is as good as closed.
            State::Cursor { .. } | State::Idle => {
                self.state = State::Transaction(Box::new(db.transaction()?));
            }
        }
        Ok(self.output.rows_affected(0))
    }
    fn end(&mut self, how: impl FnOnce(Transaction<'a>) -> contextdb::Result<()>) -> Outcome {
        if self.store.writer.is_none() {
            return Err(Error::ReadOnlySession.into());
        }
        self.begun = false;
        match std::mem::replace(&mut self.state, State::Idle) {
            State::Transaction(tx) => how(*tx)?,
            other => {
                self.state = other;
                self.output.notice(&Notice::NoTransaction);
            }
        }
        Ok(self.output.rows_affected(0))
    }
    fn declare(&mut self, mut words: Words, line: &str) -> Outcome {
        let name = words.next().transpose()?.unwrap_or_default();
        let options = words
            .by_ref()
            .take_while(|w| !matches!(w, Ok(w) if w == "cursor"));
        let options = options.collect::<Result<Vec<String>, Refusal>>()?;
        let options: Vec<&str> = options.iter().map(String::as_str).collect();
        let next = words.next().transpose()?;
        // The query is the text after FOR, as it was typed.
        let query = words.0.trim();
        match (&options[..], next.as_deref()) {
            (options, _) if options.ends_with(&["scroll"]) && options != ["no", "scroll"] => {
                return Err(Refusal::ScrollNotSupported);
            }
            (_, Some("with")) if matches!(Words(query).next(), Some(Ok(w)) if w == "hold") => {
                return Err(Refusal::WithHoldNotSupported);
            }
            ([] | ["no", "scroll"], Some("for")) if !name.is_empty() && !query.is_empty() => {}
            _ => return Err(wrong(ShellCommand::Declare, line)),
        }
        match &self.state {
            State::Transaction(_) => return Err(Refusal::CursorTransactionActive),
            // A finished cursor, past its last row or ended by a timeout or failure, holds
            // nothing, so a new one takes its place as if it had been closed.
            State::Cursor { name, cursor } if cursor.has_more() => {
                return Err(Refusal::CursorAlreadyOpen { name: name.clone() });
            }
            State::Cursor { .. } | State::Idle => {}
        }
        let reader = &self.store.reader;
        self.read_from += line.len() - query.len();
        let cursor = interrupt::with_reader(reader, || reader.open_cursor(query, &HashMap::new()))?;
        self.state = State::Cursor {
            name: without_quotes(&name).to_owned(),
            cursor: Box::new(cursor),
        };
        Ok(self.output.tag("DECLARE CURSOR"))
    }
    fn fetch(&mut self, rest: &str, line: &str) -> Outcome {
        let Some((count, wanted)) = read_fetch(rest)? else {
            return Err(wrong(ShellCommand::Fetch, line));
        };
        let rows = count.map_or(Ok(NonZeroUsize::MIN), |count| count.parse());
        let rows = rows.map_err(|_| Refusal::FetchCount)?;
        let reader = &self.store.reader;
        match &mut self.state {
            State::Cursor { name, cursor } if name == without_quotes(&wanted) => {
                let page = interrupt::with_reader(reader, || cursor.fetch(Some(rows)))?;
                let printed = self.output.cursor(&page, cursor.has_more());
                Ok(printed.inspect(|()| self.print_trace(&page)))
            }
            _ => Err(missing(&wanted)),
        }
    }
    fn close(&mut self, rest: &str, line: &str) -> Outcome {
        let words = Words(rest).collect::<Result<Vec<String>, Refusal>>()?;
        let [wanted] = &words[..] else {
            return Err(wrong(ShellCommand::Close, line));
        };
        match &self.state {
            State::Cursor { name, .. } if wanted == "all" || name == without_quotes(wanted) => {
                self.state = State::Idle;
            }
            _ if wanted == "all" => {}
            _ => return Err(missing(wanted)),
        }
        Ok(self.output.tag("CLOSE CURSOR"))
    }
}
/// Counts the place that a syntax error names from `lines` lines and `columns` characters earlier,
/// and gives its line; `None` for any other refusal.
fn move_place(refusal: &mut Refusal, lines: usize, columns: usize) -> Option<usize> {
    let Refusal::Engine {
        error:
            Error::UnexpectedWord { line, column, .. }
            | Error::StatementEndsTooSoon { line, column, .. }
            | Error::SyntaxError { line, column }
            | Error::InvalidCreateSink { line, column },
    } = refusal
    else {
        return None;
    };
    *column += if *line == 1 { columns } else { 0 };
    *line += lines;
    Some(*line)
}
fn wrong(command: ShellCommand, line: &str) -> Refusal {
    Refusal::WrongCommand {
        line: line.to_owned(),
        command,
    }
}
fn missing(wanted: &str) -> Refusal {
    Refusal::CursorNotFound {
        name: without_quotes(wanted).to_owned(),
    }
}
/// The shell's own statement that a text begins with, and what stands behind its first word.
fn command_in(sql: &str) -> Option<(ShellCommand, &str)> {
    let mut words = Words(sql);
    let first = words.next()?.ok()?;
    Some((ShellCommand::named(&first)?, words.0))
}
/// What stands behind FETCH: the number of rows, if one is typed, and the cursor's name as
/// [`Words`] reads it. `None` when it is not how FETCH is written.
fn read_fetch(rest: &str) -> Result<Option<(Option<String>, String)>, Refusal> {
    let words = Words(rest).collect::<Result<Vec<String>, Refusal>>()?;
    let words: Vec<&str> = words.iter().map(String::as_str).collect();
    let (count, rest) = match &words[..] {
        ["next", rest @ ..] if !rest.is_empty() => (None, rest),
        [n, rest @ ..] if !rest.is_empty() && n.bytes().all(|b| b.is_ascii_digit()) => {
            (Some((*n).to_owned()), rest)
        }
        rest => (None, rest),
    };
    Ok(match rest {
        ["from" | "in", name] | [name] => Some((count, (*name).to_owned())),
        _ => None,
    })
}
/// The cursor that a FETCH reads, written so that it can be typed again.
pub fn cursor_of_fetch(sql: &str) -> Option<String> {
    let (ShellCommand::Fetch, rest) = command_in(sql)? else {
        return None;
    };
    let (_, name) = read_fetch(rest).ok()??;
    let bare = without_quotes(&name);
    Some(match bare == name {
        true => name,
        false => format!("\"{}\"", bare.replace('"', "\"\"")),
    })
}
/// The words at the front of a statement, read as PostgreSQL reads them: `--` and nested
/// `/* */` comments are skipped, a bare word is folded to ASCII lower case, and a quoted
/// identifier keeps its text, `""` read as one quote, inside its quotes so it is never a keyword.
/// An empty quoted identifier, an unclosed quote and an unclosed or too deep comment are errors.
/// The rest of the statement is left in place and unread.
struct Words<'a>(&'a str);
impl Iterator for Words<'_> {
    type Item = Result<String, Refusal>;
    fn next(&mut self) -> Option<Self::Item> {
        let s = loop {
            let s = self.0.trim_start_matches(|c: char| c.is_ascii_whitespace());
            if let Some(line) = s.strip_prefix("--") {
                self.0 = line.find('\n').map_or("", |at| &line[at..]);
            } else if s.starts_with("/*") {
                self.0 = match contextdb::block_comment(s) {
                    (_, Some(too_deep)) => return Some(Err(too_deep.into())),
                    (Some(end), _) => &s[end..],
                    (None, _) => return Some(Err(Refusal::CommentNotClosed)),
                };
            } else {
                break s;
            }
        };
        if let Some(mut rest) = s.strip_prefix('"') {
            let mut word = String::from('"');
            loop {
                let Some((part, after)) = rest.split_once('"') else {
                    return Some(Err(Refusal::IdentifierNotClosed));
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
                return Some(Err(Refusal::IdentifierEmpty));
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
fn without_quotes(word: &str) -> &str {
    let quoted = word.strip_prefix('"').and_then(|w| w.strip_suffix('"'));
    quoted.unwrap_or(word)
}
