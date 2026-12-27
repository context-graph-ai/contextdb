//! Reads SQL text into a [`Statement`]. The grammar is `grammar.pest`; the functions here and in
//! the files beside this one turn what the grammar matched into the statement types.
//!
//! A builder trusts the grammar for the shape of what it is handed (which parts are present and
//! in what order) and checks only what a grammar cannot say: a number's range, a clause written
//! twice, two clauses that contradict each other.

mod alter;
mod ddl;
mod expr;
mod graph;
mod select;

pub(crate) use expr::balanced;

use crate::settings::{CompactionInterval, CompactionStart};
use std::str::FromStr;

use pest::Parser;
use pest::error::{InputLocation, LineColLocation};

use super::ast::*;
use crate::types::{Error, Result, excerpt};
use crate::user_texts::SqlStatement;
use select::select;

#[derive(pest_derive::Parser)]
#[grammar = "sql/grammar.pest"]
struct SqlParser;

type Pair<'a> = pest::iterators::Pair<'a, Rule>;

/// The deepest an expression may nest, in the text and in the tree built from it, and the deepest
/// comments may stand in one another. It bounds the parser's own recursion and the recursion of
/// everything that later walks an expression.
pub(crate) const MAX_EXPR_NESTING: usize = 64;

/// Whether a read session answers this statement, read from its words and charging nothing:
/// `SELECT`, `WITH`, `EXPLAIN`, and a `SHOW` of what is not a setting. A read session answers the
/// `SHOW` of a setting too, and this gives `false` for it.
pub fn read_session_answers(text: &str) -> bool {
    let mut words = Tokens::new(text);
    match words.next().map(str::to_ascii_uppercase).as_deref() {
        Some("SELECT" | "WITH" | "EXPLAIN") => true,
        Some("SHOW") => {
            let name = words.next().map(str::to_ascii_uppercase);
            let named = crate::settings::SETTINGS.map(|s| s.0[4..].split(' ').next());
            !named.contains(&name.as_deref())
        }
        _ => false,
    }
}

/// A name as SQL reads it: lower case without quotes, as written between double quotes, and its
/// first 63 bytes. `None` when `typed` is anything but one whole name. For the shell, whose
/// commands take a name outside a statement.
#[doc(hidden)]
pub fn read_identifier(typed: &str) -> Option<String> {
    let read = SqlParser::parse(Rule::identifier, typed).ok()?.next()?;
    (read.as_str() == typed).then(|| ident(&read))
}

pub(super) fn parse(text: &str) -> Result<(Statement, String)> {
    check_source_nesting(text)?;
    let read =
        SqlParser::parse(Rule::statement, text).map_err(|error| syntax_error(text, &error))?;
    let first = read.flatten().nth(1);
    let first = first.expect("the statement rule holds one statement");
    statement_and_form(first, (text, 0))
}

/// The statement a pair holds, and the form of its text, which begins at `from` of what was read:
/// each constant of it, a vector whole, as `?`.
fn statement_and_form(pair: Pair, (text, from): (&str, usize)) -> Result<(Statement, String)> {
    let (mut form, mut end) = (String::new(), 0);
    for part in pest::iterators::Pairs::single(pair.clone()).flatten() {
        let (start, stop) = (part.as_span().start() - from, part.as_span().end() - from);
        if is_constant(&part) && start >= end {
            form.extend([&text[end..start], "?"]);
            end = stop;
            continue;
        }
        refuse_later(&part)?;
    }
    form += &text[end..];
    Ok((statement(pair)?, form))
}

/// One statement of several, as read.
pub(super) struct Listed<'t> {
    /// The statement and its form, or its refusal, as [`parse`] would answer it alone.
    pub(super) statement: Result<(Statement, String)>,
    /// The statement's own text, without its `;`.
    pub(super) text: &'t str,
    /// The line of the whole text it begins on, counted from 1.
    pub(super) line: u32,
    /// Each `$name` it uses, once, in the order written, without the `$`.
    pub(super) parameters: Vec<String>,
}

/// Reads statements with `;` between them, comments allowed. Text that does not read is refused
/// whole, its line and column counted in the whole text; a statement that reads but is refused
/// carries its refusal in its own place.
pub(super) fn statements(text: &str) -> Result<Vec<Listed<'_>>> {
    check_source_nesting(text)?;
    let mut read =
        SqlParser::parse(Rule::statements, text).map_err(|error| syntax_error(text, &error))?;
    let all = read.next().expect("the rule of several statements");
    let mut listed = Vec::new();
    for pair in all.into_inner().filter(|pair| pair.as_rule() != Rule::EOI) {
        let mut parameters: Vec<String> = Vec::new();
        let parts = pair.clone().into_inner().flatten();
        for part in parts.filter(|part| part.as_rule() == Rule::parameter) {
            let name = &part.as_str()[1..];
            if !parameters.iter().any(|known| known == name) {
                parameters.push(name.to_owned());
            }
        }
        let (text, line) = (pair.as_str(), pair.as_span().start_pos().line_col().0);
        let from = pair.as_span().start();
        listed.push(Listed {
            statement: statement_and_form(pair, (text, from)),
            text,
            line: u32::try_from(line).unwrap_or(u32::MAX),
            parameters,
        });
    }
    Ok(listed)
}

/// Whether the part is a constant: what a statement's form writes as `?`.
fn is_constant(part: &Pair) -> bool {
    matches!(
        part.as_rule(),
        Rule::null_lit
            | Rule::bool_lit
            | Rule::float
            | Rule::integer
            | Rule::string
            | Rule::vector_lit
    )
}

/// Refuses a part that begins a statement or a clause a later version of the library reads,
/// by its name; any other part passes.
fn refuse_later(part: &Pair) -> Result<()> {
    let later = match part.as_rule() {
        Rule::later_name => {
            let words: Vec<&str> = part.as_str().split_whitespace().collect();
            words.join(" ").to_ascii_uppercase()
        }
        Rule::subquery => "INSERT ... SELECT".to_owned(),
        Rule::vector_options => "USE VECTOR (...)".to_owned(),
        _ => return Ok(()),
    };
    Err(match &*later {
        "IVF" | "SEARCH" => Error::IndexOptionsNotSupported { clause: later },
        _ => Error::NotSupported { what: later },
    })
}

/// The statement one rule of the grammar matched.
fn statement(pair: Pair) -> Result<Statement> {
    match pair.as_rule() {
        Rule::create_trigger_stmt
        | Rule::create_event_type_stmt
        | Rule::create_sink_stmt
        | Rule::create_route_stmt
        | Rule::create_schedule_stmt
        | Rule::drop_trigger_stmt
        | Rule::drop_route_stmt
        | Rule::drop_schedule_stmt
        | Rule::create_function_stmt
        | Rule::drop_function_stmt
        | Rule::drop_sink_stmt
        | Rule::drop_event_type_stmt => ddl::named_declaration(pair),
        Rule::stored_procedure => Err(Error::StoredProcNotSupported),
        Rule::create_table_stmt => ddl::create_table(pair).map(Statement::CreateTable),
        Rule::create_index_stmt => Ok(Statement::CreateIndex(ddl::create_index(pair))),
        Rule::alter_table_stmt => alter::alter_table(pair).map(Statement::AlterTable),
        Rule::drop_table_stmt => Ok(Statement::DropTable(DropTable {
            if_exists: has(&pair, Rule::if_exists),
            name: first_ident(pair),
        })),
        Rule::drop_index_stmt => Ok(Statement::DropIndex(DropIndex {
            if_exists: has(&pair, Rule::if_exists),
            table: child(pair.clone(), Rule::on_table).map(first_ident),
            name: first_ident(pair),
        })),
        Rule::insert_stmt => insert(pair).map(Statement::Insert),
        Rule::purge_stmt => Ok(Statement::Purge(
            pair.into_inner()
                .map(|part| {
                    Ok(Delete {
                        table: first_ident(part.clone()),
                        where_clause: where_clause(part)?,
                    })
                })
                .collect::<Result<_>>()?,
        )),
        Rule::delete_stmt => Ok(Statement::Delete(Delete {
            table: first_ident(pair.clone()),
            where_clause: where_clause(pair)?,
        })),
        Rule::update_stmt => Ok(Statement::Update(Update {
            table: first_ident(pair.clone()),
            assignments: assignments(pair.clone())?,
            where_clause: where_clause(pair)?,
        })),
        Rule::select_stmt => select(pair).map(Statement::Select),
        Rule::reset_stmt => Ok(Statement::ResetStatements),
        Rule::regenerate_store_id_stmt => Ok(Statement::RegenerateStoreId),
        Rule::vacuum_stmt => Ok(Statement::Vacuum),
        Rule::resume_sink => Ok(Statement::ResumeSink(first_ident(pair))),
        Rule::resume_schedule => Ok(Statement::ResumeSchedule(first_ident(pair))),
        Rule::skip_event_stmt => {
            let mut parts = pair.into_inner();
            Ok(Statement::SkipEvent {
                sink: ident(&parts.next().expect("a sink")),
                event: string(&parts.next().expect("an event id")).parse()?,
                route: parts.next().as_ref().map(ident),
            })
        }
        Rule::seek_sink => {
            let mut parts = pair.into_inner();
            Ok(Statement::SeekSink {
                sink: ident(&parts.next().expect("a sink")),
                to: (parts.next().as_ref())
                    .map(|event| string(event).parse())
                    .transpose()?,
            })
        }
        Rule::set_setting => {
            let mut parts = pair.into_inner();
            let at = crate::settings::named("SET", parts.next().unwrap().as_str())?;
            let value = parts.next().unwrap().into_inner();
            let words: Vec<_> = value.map(|p| p.as_str()).collect();
            let text = words.join(" ");
            let quoted = text.strip_prefix('\'').and_then(|t| t.strip_suffix('\''));
            crate::settings::read(at, quoted.unwrap_or(&text)).map(|n| Statement::SetSetting(at, n))
        }
        Rule::show_setting => {
            let name = pair.clone().into_inner().next().unwrap();
            if let Some(&report) = Report::ALL
                .iter()
                .find(|report| report.entry().statement[5..].eq_ignore_ascii_case(name.as_str()))
            {
                let mut names = idents(pair.clone()).into_iter();
                let count = |rule| {
                    child(pair.clone(), rule)
                        .map(|clause| number(&clause.into_inner().next().unwrap()))
                        .transpose()
                };
                return Ok(Statement::ShowReport(Show {
                    report,
                    column: names.next().zip(names.next()),
                    filter: where_clause(pair.clone())?,
                    limit: count(Rule::limit_clause)?,
                    offset: count(Rule::offset_clause)?.unwrap_or(0),
                }));
            }
            if pair.clone().into_inner().count() != 1 {
                return Err(Error::SettingTakesNoClause {
                    statement: recognize(pair.as_str()),
                });
            }
            let selected = if name.as_str().eq_ignore_ascii_case("STORAGE_COMPACTION") {
                CompactionStart as usize..CompactionInterval as usize + 1
            } else {
                let at = crate::settings::named("SHOW", name.as_str())? as usize;
                at..at + 1
            };
            Ok(Statement::ShowSetting(selected))
        }
        Rule::explain_stmt => {
            let explained = pair.into_inner().next().expect("the statement explained");
            statement(explained).map(|explained| Statement::Explain(Box::new(explained)))
        }
        _ => unreachable!("every statement has a parser"),
    }
}

/// The refusal for text the grammar does not read: where it stopped and the word it stopped at.
/// In a CREATE SINK statement, or when the statement it stopped in is not known, no word is
/// shown: a sink clause can hold a secret.
fn syntax_error(text: &str, error: &pest::error::Error<Rule>) -> Error {
    let (LineColLocation::Pos((line, column)) | LineColLocation::Span((line, column), _)) =
        error.line_col;
    let (InputLocation::Pos(at) | InputLocation::Span((at, _))) = error.location;
    let start = text.get(..at).and_then(|before| {
        let prefix = SqlParser::parse(Rule::diagnostic_prefix, before);
        let start = prefix.ok()?.next()?.as_span().end();
        let mut after = Tokens::new(&text[start..]);
        after.next().and(Some(start))
    });
    let Some(statement) = start.map(|start| recognize(&text[start..])) else {
        return Error::SyntaxError { line, column };
    };
    if statement == Some(SqlStatement::CreateSink) {
        return Error::InvalidCreateSink { line, column };
    }
    let rest = &text[at..];
    let segment = rest.find(';').map_or(rest, |end| &rest[..=end]);
    let word = segment.split_whitespace().next().unwrap_or_default();
    match word.is_empty() {
        true => Error::StatementEndsTooSoon {
            line,
            column,
            statement,
        },
        false => unexpected((line, column), word, statement),
    }
}

/// The refusal of a word that cannot stand where it stands.
fn unexpected(
    (line, column): (usize, usize),
    word: &str,
    statement: Option<SqlStatement>,
) -> Error {
    let word = excerpt(word);
    Error::UnexpectedWord {
        line,
        column,
        word,
        statement,
    }
}

/// The statement that `text` begins, read past comments and EXPLAIN. The grammar lets words stand
/// with no space between them, so letters are compared and not words.
pub(crate) fn recognize(text: &str) -> Option<SqlStatement> {
    // No name is longer, with OR REPLACE and an EXPLAIN before it.
    const LETTERS: usize = 64;
    let mut read = Tokens::new(text).flat_map(str::chars);
    let (mut letters, mut explained) = (String::new(), false);
    loop {
        letters.extend(read.by_ref().take(LETTERS.saturating_sub(letters.len())));
        letters.make_ascii_uppercase();
        let Some(rest) = letters.strip_prefix("EXPLAIN") else {
            break;
        };
        (letters, explained) = (rest.to_owned(), true);
    }
    let letters = letters.replacen("CREATEORREPLACE", "CREATE", 1);
    let all = || SqlStatement::ALL.iter().copied();
    // The longest name counts: SHOW STATEMENT_STATISTICS begins SHOW STATEMENT_STATISTICS_LIMIT,
    // which is known as SET STATEMENT_STATISTICS_LIMIT.
    let set = letters.replacen("SHOW", "SET", 1);
    let named = all().filter_map(|one| {
        let name = one.help_entry().name.replace(' ', "");
        (letters.starts_with(&name) || set.starts_with(&name)).then_some((name.len(), one))
    });
    // DELETE, INSERT and PURGE are known without the word behind them, which is easily left out.
    let verb = |one: &SqlStatement| {
        let mut words = one.help_entry().name.split(' ');
        words.next().is_some_and(|word| letters.starts_with(word))
    };
    let longest = named.max_by_key(|(length, _)| *length);
    longest
        .map(|(_, one)| one)
        .or_else(|| letters.starts_with("WITH").then_some(SqlStatement::Select))
        .or_else(|| all().find(verb).filter(|_| all().filter(verb).count() == 1))
        .or(explained.then_some(SqlStatement::Explain))
}

pub(crate) fn depth_error(depth: usize) -> Error {
    Error::NestingTooDeep {
        depth,
        most: MAX_EXPR_NESTING,
    }
}

/// The words and marks of a statement, without its comments. A quoted text or name comes as its
/// whole span, so nothing inside quotes is ever taken for a keyword or a parenthesis.
struct Tokens<'a> {
    text: &'a str,
    at: usize,
    /// The refusal of a comment read past that holds others too deep.
    too_deep: Option<Error>,
}

impl<'a> Tokens<'a> {
    fn new(text: &'a str) -> Self {
        Tokens {
            text,
            at: 0,
            too_deep: None,
        }
    }
}

impl<'a> Iterator for Tokens<'a> {
    type Item = &'a str;

    fn next(&mut self) -> Option<&'a str> {
        loop {
            let rest = &self.text[self.at..];
            let first = rest.chars().next()?;
            let len = if first.is_whitespace() {
                first.len_utf8()
            } else if rest.starts_with("--") {
                rest.find('\n').unwrap_or(rest.len())
            } else if rest.starts_with("/*") {
                let (end, too_deep) = super::block_comment(rest);
                self.too_deep = self.too_deep.take().or(too_deep);
                end.unwrap_or(rest.len())
            } else {
                break;
            };
            self.at += len;
        }
        let rest = &self.text[self.at..];
        let first = rest.chars().next()?;
        let (token, consumed) = if first == '\'' || first == '"' {
            // A doubled quote inside is the quote itself, so the text ends at the first quote
            // that is not followed by another.
            let mut end = 1;
            loop {
                match rest[end..].find(first) {
                    None => break (rest, rest.len()),
                    Some(quote) if rest[end + quote + 1..].starts_with(first) => end += quote + 2,
                    Some(quote) => break (&rest[..end + quote + 1], end + quote + 1),
                }
            }
        } else if first.is_ascii_alphanumeric() || first == '_' {
            let end = rest
                .find(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_')
                .unwrap_or(rest.len());
            (&rest[..end], end)
        } else {
            (&rest[..first.len_utf8()], first.len_utf8())
        };
        self.at += consumed;
        Some(token)
    }
}

// What one token can make: two rule pairs of two places each in the parser's queue (pest 2.9.6's
// private token, two markers and positions and a rule, pinned by the exact dependency), counted
// twice for the queue's doubling, and the node built from it.
const QUEUED: usize = size_of::<(usize, usize, Option<Rule>, usize, usize)>();
const TOKEN: u64 = (2 * 2 * 2 * QUEUED + size_of::<Expr>()) as u64;

/// The parse bound: every allocation the parser makes is for a token or a node made from tokens,
/// so it is the tokens the first scan counts times the most one token makes, the text's bytes
/// for the slices kept, and 4 bytes a number of a vector, which is one token. The scan itself
/// allocates only the words that refuse a comment.
pub(super) fn charge(text: &str) -> u64 {
    let mut bytes = text.len() as u64;
    let mut tokens = Tokens::new(text);
    while let Some(token) = tokens.next() {
        bytes = bytes.saturating_add(TOKEN);
        if token == "[" {
            // One number for each component the grammar reads: each comma starts the next.
            let mut numbers = 1u64;
            let mut vector = Tokens {
                at: tokens.at,
                ..Tokens::new(text)
            };
            while let Some(part) = vector.next() {
                if part == "]" {
                    bytes = bytes.saturating_add(4 * numbers);
                    tokens.at = vector.at;
                    break;
                }
                // An exponent is read as words: `5e`, `-`, `05`, or `1e5` whole.
                if part == "," {
                    numbers += 1;
                } else if !part.starts_with(|ch: char| ch.is_ascii_digit())
                    && !matches!(part, "." | "-" | "+")
                {
                    break;
                }
            }
        }
    }
    bytes
}

/// Refuses text whose expressions or comments nest deeper than the limit, before the grammar
/// recurses into it. A parenthesis, a NOT and a unary minus each count one level.
fn check_source_nesting(text: &str) -> Result<()> {
    // The depth outside each open parenthesis, innermost last.
    let mut frames = vec![0usize];
    // NOT and unary minus read since the last operand.
    let mut prefixes = 0;
    // Whether a minus read now would be unary.
    let mut operand_next = true;
    let mut tokens = Tokens::new(text);
    for token in &mut tokens {
        match token {
            "(" => {
                frames.push(frames[frames.len() - 1] + prefixes + 1);
                prefixes = 0;
                operand_next = true;
            }
            ")" => {
                if frames.len() > 1 {
                    frames.pop();
                }
                prefixes = 0;
                operand_next = false;
            }
            "-" if operand_next => prefixes += 1,
            _ if token.eq_ignore_ascii_case("NOT") || token.eq_ignore_ascii_case("EXPLAIN") => {
                prefixes += 1;
                operand_next = true;
            }
            _ => {
                prefixes = 0;
                operand_next = matches!(token, "=" | "<" | ">" | "+" | "-" | "*" | "/" | "%" | ",")
                    || ["AND", "OR", "WHERE", "SELECT", "BY"]
                        .iter()
                        .any(|word| token.eq_ignore_ascii_case(word));
            }
        }
        let depth = frames[frames.len() - 1] + prefixes;
        if depth > MAX_EXPR_NESTING {
            return Err(depth_error(depth));
        }
    }
    tokens.too_deep.map_or(Ok(()), Err)
}

/// Reads a rank formula by the grammar's formula rules, into the tree any expression is.
pub(super) fn formula(text: &str) -> Result<Expr> {
    check_source_nesting(text)?;
    let read = SqlParser::parse(Rule::formula, text).map_err(|error| syntax_error(text, &error))?;
    expr::additive_expr(read.flatten().nth(1).expect("a formula is one sum"))
}

/// Reads the saved WHERE of a route again.
pub(crate) fn route_condition(text: &str) -> Result<RouteCondition> {
    check_source_nesting(text)?;
    let mut read =
        SqlParser::parse(Rule::expr, text).map_err(|error| syntax_error(text, &error))?;
    expr::route_condition(read.next().expect("one expression"))
}

/// The WHERE of a route after its column `from` has been renamed; `to` is the new name as SQL.
pub(crate) fn renamed_in_condition(text: &str, from: &str, to: &str) -> Result<RouteCondition> {
    let read = SqlParser::parse(Rule::expr, text).map_err(|error| syntax_error(text, &error))?;
    let (mut renamed, mut copied) = (String::new(), 0);
    let columns = read
        .flatten()
        .filter(|part| part.as_rule() == Rule::identifier);
    for column in columns.filter(|column| ident(column) == from) {
        renamed += &text[copied..column.as_span().start()];
        renamed += to;
        copied = column.as_span().end();
    }
    route_condition(&(renamed + &text[copied..]))
}

/// A name in lower case, or what is between the double quotes of a quoted one. What the
/// grammar reads `as_written` keeps its letters without quotes too.
fn ident(pair: &Pair<'_>) -> String {
    let raw = pair.as_str();
    let mut name = match raw.strip_prefix('"').and_then(|raw| raw.strip_suffix('"')) {
        Some(quoted) => quoted.replace("\"\"", "\""),
        None if pair.as_rule() == Rule::as_written => raw.to_owned(),
        None => raw.to_ascii_lowercase(),
    };
    name.truncate(super::truncate_identifier(&name).len());
    name
}

/// What is between the single quotes of a quoted text.
fn string(pair: &Pair<'_>) -> String {
    let raw = pair.as_str();
    raw[1..raw.len() - 1].replace("''", "'")
}

/// Every name directly inside `pair`, in order.
fn idents(pair: Pair<'_>) -> Vec<String> {
    pair.into_inner()
        .filter(|part| part.as_rule() == Rule::identifier)
        .map(|part| ident(&part))
        .collect()
}

fn first_ident(pair: Pair<'_>) -> String {
    idents(pair).swap_remove(0)
}

fn two_idents(pair: Pair<'_>) -> [String; 2] {
    let mut names = idents(pair).into_iter();
    [(); 2].map(|()| names.next().expect("the grammar reads two names here"))
}

/// The first part of `pair` that the grammar read with `rule`.
fn child<'a>(pair: Pair<'a>, rule: Rule) -> Option<Pair<'a>> {
    pair.into_inner().find(|part| part.as_rule() == rule)
}

fn has(pair: &Pair<'_>, rule: Rule) -> bool {
    child(pair.clone(), rule).is_some()
}

/// A number the grammar read as digits, refused when it does not fit the type it is for.
fn number<T: FromStr>(pair: &Pair<'_>) -> Result<T> {
    let number = pair.as_str();
    number.parse().map_err(|_| out_of_range(number))
}

fn out_of_range(number: impl std::fmt::Display) -> Error {
    Error::NumberOutOfRange {
        number: excerpt(number),
    }
}

fn insert(pair: Pair<'_>) -> Result<Insert> {
    let mut values = Vec::new();
    for row in pair.clone().into_inner() {
        if row.as_rule() == Rule::values_row {
            values.push(expr::exprs(row)?);
        }
    }
    let on_conflict = child(pair.clone(), Rule::on_conflict)
        .map(|conflict| {
            let columns = child(conflict.clone(), Rule::columns).map(idents);
            if has(&conflict, Rule::do_nothing) {
                Ok(OnConflict::DoNothing(columns))
            } else {
                Ok(OnConflict::DoUpdate {
                    columns: columns.expect("DO UPDATE names columns"),
                    assignments: assignments(conflict)?,
                })
            }
        })
        .transpose()?;
    let mut names = idents(pair);
    let columns = names.split_off(1);
    Ok(Insert {
        on_conflict,
        table: names.swap_remove(0),
        columns,
        values,
    })
}

/// Every `column = value` directly inside `pair`.
fn assignments(pair: Pair<'_>) -> Result<Vec<(String, Expr)>> {
    pair.into_inner()
        .filter(|part| part.as_rule() == Rule::assignment)
        .map(|assignment| {
            let mut parts = assignment.into_inner();
            let column = ident(&parts.next().expect("a column"));
            Ok((column, expr::expr(parts.next().expect("a value"))?))
        })
        .collect()
}

fn where_clause(pair: Pair<'_>) -> Result<Option<Expr>> {
    child(pair, Rule::where_clause)
        .map(|clause| expr::expr(clause.into_inner().next().expect("a condition")))
        .transpose()
}

/// The number of a clause of a VECTOR column, as written.
fn signed(clause: Pair<'_>) -> Option<String> {
    child(clause, Rule::signed).map(|number| number.as_str().to_owned())
}

/// AUTO, EXACT or INDEXED, after SEARCH_MODE and after USE VECTOR.
fn search_mode(pair: &Pair<'_>) -> VectorSearchMode {
    match pair.as_str().to_ascii_uppercase().as_str() {
        "AUTO" => VectorSearchMode::Auto,
        "EXACT" => VectorSearchMode::Exact,
        _ => VectorSearchMode::Indexed,
    }
}

/// ASC when nothing is written.
fn direction(written: Option<Pair<'_>>) -> SortDirection {
    match written {
        Some(written) if written.as_str().eq_ignore_ascii_case("DESC") => SortDirection::Desc,
        _ => SortDirection::Asc,
    }
}

#[cfg(test)]
mod tests;
