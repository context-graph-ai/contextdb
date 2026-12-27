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

pub(crate) use ast::{Expr, Statement, Statement as Plan};
pub(crate) use parser::{
    MAX_EXPR_NESTING, balanced, depth_error, recognize, renamed_in_condition, route_condition,
};
pub use parser::{read_identifier, read_session_answers};
pub(crate) use plan::Effect;
pub(crate) use planner::{
    AGGREGATES, any_inside, find_asked_vector, find_vector_search, graph_expressions, holds,
    inside, inside_mut, only_in_a_search, try_inside, try_inside_mut,
};

use std::sync::Arc;

use crate::memory::{Lease, Quota};
use crate::types::excerpt;
use crate::types::{Definition, Error, Result};

/// Reads one SQL statement. Refuses text that does not read, and a statement or a
/// clause that a later version of the library reads. Costs time in proportion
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
/// parentheses or in `coalesce(<formula>, <number>)`, as the tree any expression is.
pub(crate) fn formula(text: &str, quota: &Quota) -> Result<(Expr, Lease)> {
    let held = charge(text, quota)?;
    Ok((parser::formula(text)?, held))
}

/// Plans a parsed statement, which is its own plan once it passes.
/// Looks at no table and no data.
pub(crate) fn plan(statement: Statement) -> Result<Plan> {
    planner::stands(&statement)?;
    Ok(statement)
}

/// A function's text, planned as the one statement it is.
pub(crate) struct FunctionBody {
    pub(crate) plan: Plan,
    /// Its text with each constant as `?`, for the record of statements.
    pub(crate) form: Arc<str>,
    /// Each `$name` the statement uses, once, in the order written, without the `$`.
    pub(crate) names: Vec<String>,
    /// What planning the text took. Whoever keeps `plan` keeps this with it.
    pub(crate) held: Lease,
}

/// Reads and plans a function's text. Text that holds no statement or more than one, and a
/// statement other than SELECT, INSERT, UPDATE or DELETE, are refused with
/// `FunctionNotOneStatement`. Charged to `quota`
/// before it is read.
pub(crate) fn function_body(text: &str, quota: &Quota) -> Result<FunctionBody> {
    let held = charge(text, quota)?;
    let [listed] = <[_; 1]>::try_from(parser::statements(text)?)
        .map_err(|_| Error::FunctionNotOneStatement)?;
    let (statement, form) = listed.statement?;
    if !matches!(
        statement,
        Plan::Select(_) | Plan::Insert(_) | Plan::Update(_) | Plan::Delete(_)
    ) {
        return Err(Error::FunctionNotOneStatement);
    }
    Ok(FunctionBody {
        plan: plan(statement)?,
        form: form.into(),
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
/// refused here. Text that does not read is refused with `DefinitionRefused`. A statement `sql::plan` refuses is refused with
/// `DefinitionLineRefused`. The whole text is charged to `quota` before it is read, as one
/// statement's text is.
pub(crate) fn definition<'t>(
    definition: &'t Definition,
    quota: &Quota,
) -> Result<(Vec<DefinitionStatement<'t>>, Lease)> {
    let held = charge(&definition.text, quota)?;
    let name = &*definition.name;
    let listed = parser::statements(&definition.text).map_err(|error| match error {
        error if error.is_engine_error() => error,
        error => Error::DefinitionRefused {
            definition: excerpt(name),
            error: Box::new(error),
        },
    })?;
    let mut statements = Vec::with_capacity(listed.len());
    for listed in listed {
        let plan = (listed.statement.and_then(|(statement, _)| plan(statement)))
            .map_err(|e| at_line(name, listed.line, e))?;
        statements.push(DefinitionStatement {
            plan,
            text: listed.text,
            line: listed.line,
        });
    }
    Ok((statements, held))
}

/// A statement's refusal with the definition's name and the statement's line. A refusal for
/// memory, the disk or a cancel is handed on as it is.
pub(crate) fn at_line(name: &str, line: u32, error: Error) -> Error {
    if error.is_engine_error() {
        return error;
    }
    Error::DefinitionLineRefused {
        definition: excerpt(name),
        line,
        error: Box::new(error),
    }
}

/// The block comment that `text` begins with, as PostgreSQL reads it: its length with the comments
/// inside it, `None` when it is not closed, and the refusal of one that holds others too deep.
#[doc(hidden)]
pub fn block_comment(text: &str) -> (Option<usize>, Option<Error>) {
    let mut comment = BlockComment::default();
    (comment.end_in(text), comment.too_deep())
}

/// A block comment read as far as its text has come.
#[doc(hidden)]
#[derive(Default)]
pub struct BlockComment {
    depth: usize,
    deepest: usize,
}

impl BlockComment {
    /// Reads on, and gives where in `text` the comment ends. `None`: it goes on behind `text`.
    pub fn end_in(&mut self, text: &str) -> Option<usize> {
        let mut at = 0;
        while let Some(two) = text.as_bytes().get(at..at + 2) {
            match two {
                b"/*" => (at, self.depth) = (at + 2, self.depth + 1),
                b"*/" => (at, self.depth) = (at + 2, self.depth - 1),
                _ => at += 1,
            }
            if self.depth == 0 {
                return Some(at);
            }
            self.deepest = self.deepest.max(self.depth);
        }
        None
    }

    /// The refusal of a comment that holds others too deep.
    pub fn too_deep(&self) -> Option<Error> {
        (self.deepest > MAX_EXPR_NESTING).then(|| depth_error(self.deepest))
    }
}

/// The first 63 bytes of an identifier, ending on a whole UTF-8 character.
pub(crate) fn truncate_identifier(text: &str) -> &str {
    let mut end = text.len().min(63);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}
