//! sql text: grammar, parser, planner.
//!
//! It never touches storage: it turns text into a statement and a statement into a plan, and
//! knows nothing of what any table holds.
//!
//! The fourth thing the parts meet at is defined here: [`Plan`], the planned statement that
//! `schema`, `write` and `query` each take.

pub(crate) mod ast;
mod parser;
pub(crate) mod plan;
mod planner;

pub(crate) use crate::types::{not_carried, not_supported};
pub(crate) use ast::{Expr, Statement, Statement as Plan};
pub(crate) use parser::{MAX_EXPR_NESTING, depth_error};
pub use parser::{read_identifier, read_session_answers};
pub(crate) use plan::Effect;
pub(crate) use planner::{
    AGGREGATES, any_inside, find_asked_vector, find_vector_search, graph_expressions, holds,
    inside, inside_mut, only_in_a_search, try_inside_mut,
};

use crate::memory::{Lease, Quota};
use crate::types::{Definition, Error, Result};

/// Reads one SQL statement. Refuses with `ParseError`, or with `PlanError` when the text begins
/// a statement or a clause that a later version of the library reads. Costs time in proportion
/// to the text. Gives the statement's form too: its text with each constant as `?`.
pub(crate) fn parse(text: &str, quota: &Quota) -> Result<(Statement, Lease, String)> {
    let held = charge(text, quota)?;
    let (statement, form) = parser::parse(text)?;
    Ok((statement, held, form))
}

/// Admission shared by parser entry and cache hits.
pub(crate) fn charge(text: &str, quota: &Quota) -> Result<Lease> {
    quota.lease(parser::charge(text), "SQL parsing")
}

/// Planning makes one copy of the parsed statement, the one the plan cache keeps or gives.
pub(crate) fn planning(text: &str) -> u64 {
    parser::charge(text)
}

/// Reads the formula of a rank policy: numbers and `{column}`s joined by `+` and `*`, in
/// parentheses or in `coalesce(<formula>, <number>)`, as the tree any expression is. Refuses
/// with `ParseError`.
pub(crate) fn formula(text: &str, quota: &Quota) -> Result<(Expr, Lease)> {
    let held = charge(text, quota)?;
    Ok((parser::formula(text)?, held))
}

/// Plans a parsed statement, which is its own plan once it passes. Refuses with `PlanError`.
/// Looks at no table and no data.
pub(crate) fn plan(statement: Statement) -> Result<Plan> {
    planner::stands(&statement)?;
    Ok(statement)
}

/// A function's text, planned as the one statement it is.
pub(crate) struct FunctionBody {
    pub(crate) plan: Plan,
    /// Each `$name` the statement uses, once, in the order written, without the `$`.
    pub(crate) names: Vec<String>,
    /// What planning the text took. Whoever keeps `plan` keeps this with it.
    pub(crate) held: Lease,
}

/// Reads and plans a function's text. Text that holds no statement or more than one, and a
/// statement other than SELECT, INSERT, UPDATE or DELETE, are refused with `PlanError`, which
/// names the four. Text that does not read is refused with `ParseError`. Charged to `quota`
/// before it is read.
pub(crate) fn function_body(text: &str, quota: &Quota) -> Result<FunctionBody> {
    let held = charge(text, quota)?;
    let one = || {
        Error::PlanError(
            "a function's text is one SELECT, INSERT, UPDATE or DELETE statement".to_owned(),
        )
    };
    let [listed] = <[_; 1]>::try_from(parser::statements(text)?).map_err(|_| one())?;
    let statement = listed.statement?;
    if !matches!(
        statement,
        Plan::Select(_) | Plan::Insert(_) | Plan::Update(_) | Plan::Delete(_)
    ) {
        return Err(one());
    }
    Ok(FunctionBody {
        plan: plan(statement)?,
        names: listed.parameters,
        held,
    })
}

/// One statement of a definition, planned.
pub(crate) struct DefinitionStatement<'t> {
    pub(crate) plan: Plan,
    /// The statement's own text, without its `;`.
    pub(crate) text: &'t str,
    /// The line of the definition it begins on, counted from 1.
    pub(crate) line: u32,
}

/// Reads a definition: statements with `;` between them, comments allowed. Each statement
/// passes `sql::plan`, as a statement a handle runs does, so a reserved event type name is
/// refused here. Text that does not read is refused with `ParseError`, the definition's name
/// written before the line and column. A statement `sql::plan` refuses is refused with
/// `SchemaInvalid`, whose reason is `<name>, line <n>: ` and then that refusal's words. The
/// whole text is charged to `quota` before it is read, as one statement's text is.
pub(crate) fn definition<'t>(
    definition: &'t Definition,
    quota: &Quota,
) -> Result<(Vec<DefinitionStatement<'t>>, Lease)> {
    let held = charge(&definition.text, quota)?;
    let name = &*definition.name;
    let listed = parser::statements(&definition.text).map_err(|error| match error {
        Error::ParseError(words) => Error::ParseError(format!("{name}: {words}")),
        other => other,
    })?;
    let mut statements = Vec::with_capacity(listed.len());
    for listed in listed {
        let plan = (listed.statement.and_then(plan)).map_err(|e| at_line(name, listed.line, e))?;
        statements.push(DefinitionStatement {
            plan,
            text: listed.text,
            line: listed.line,
        });
    }
    Ok((statements, held))
}

/// A statement's refusal as a definition's: `SchemaInvalid`, whose reason begins with the
/// definition's name and the statement's line. A refusal for memory, the disk or a cancel is
/// handed on as it is.
pub(crate) fn at_line(name: &str, line: u32, error: Error) -> Error {
    if error.is_engine_error() {
        return error;
    }
    Error::SchemaInvalid {
        reason: format!("{name}, line {line}: {}", refusal_words(&error)),
    }
}

/// The words of a refusal, without the reason's own wrapper when it is already `SchemaInvalid`.
fn refusal_words(error: &Error) -> String {
    match error {
        Error::SchemaInvalid { reason } => reason.clone(),
        other => other.to_string(),
    }
}

/// The block comment that `text` begins with, as PostgreSQL reads it: its length with the comments
/// inside it, `None` when it is not closed, and the refusal of one that holds others too deep.
#[doc(hidden)]
pub fn block_comment(text: &str) -> (Option<usize>, Option<Error>) {
    let (mut at, mut depth, mut deepest) = (0, 0, 0);
    let mut end = None;
    while let Some(two) = text.as_bytes().get(at..at + 2) {
        match two {
            b"/*" => (at, depth) = (at + 2, depth + 1),
            b"*/" => (at, depth) = (at + 2, depth - 1),
            _ => at += 1,
        }
        if depth == 0 {
            end = Some(at);
            break;
        }
        deepest = deepest.max(depth);
    }
    let too_deep = (deepest > MAX_EXPR_NESTING).then(|| depth_error(deepest));
    (end, too_deep)
}

/// The first 63 bytes of an identifier, ending on a whole UTF-8 character.
pub(crate) fn identifier(text: &str) -> &str {
    let mut end = text.len().min(63);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}
