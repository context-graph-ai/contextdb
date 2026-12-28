//! Refuses what no table could make right; a statement that passes is its own plan.
//!
//! The planner is a set of fixed rules over the statement alone. It knows no table, so it
//! chooses no index, no join order and no search: a SELECT's plan says what was written, and
//! `query` decides how to answer it.

use std::convert::Infallible;

use super::ast::{
    BinOp, ColumnRef, Expr, FromItem, OrderByItem, Select, SortDirection::Asc, Statement,
};
use super::recognize;
use crate::types::{Error, Result, Value, VectorSearchMode, excerpt};
use crate::user_texts::NotASearch;

/// The functions that work one value out of many rows, in the order `query` names them.
pub(crate) const AGGREGATES: [&str; 5] = ["count", "sum", "min", "max", "avg"];

/// Refuses a form of `statement`, or of a statement inside it, that is refused whatever the
/// tables hold.
pub(super) fn stands(statement: &Statement) -> Result<()> {
    match statement {
        Statement::Insert(insert) => {
            insert.values.iter().flatten().try_for_each(forms_stand)?;
            insert
                .conflict_assignments()
                .iter()
                .try_for_each(|(_, value)| in_a_write(value))
        }
        Statement::Delete(_) | Statement::Update(_) => {
            let (_, written) = statement.written().expect("an UPDATE or DELETE");
            written.into_iter().try_for_each(in_a_write)
        }
        Statement::Purge(selections) => selections
            .iter()
            .flat_map(|s| &s.where_clause)
            .try_for_each(in_a_write),
        Statement::Select(select) => select_stands(select),
        Statement::Explain(statement) => stands(statement),
        // The name alone decides it, so it is refused before the statement takes the commit lock.
        Statement::DeclareNamed(super::ast::NamedDeclaration::EventType(declared), _)
            if crate::types::event::EventType::is_reserved(&declared.name) =>
        {
            Err(Error::ReservedEventType {
                name: excerpt(&declared.name),
            })
        }
        Statement::ShowReport(show) => {
            let takes = show.report.entry();
            let refused = |clause| Error::ReportTakesNoClause {
                clause,
                statement: recognize(takes.statement),
            };
            if !takes.for_column && show.column.is_some() {
                return Err(refused("FOR"));
            }
            if !takes.filter && show.filter.is_some() {
                return Err(refused("WHERE"));
            }
            if !takes.limit && (show.limit.is_some() || show.offset != 0) {
                return Err(refused("LIMIT or OFFSET"));
            }
            show.filter.iter().try_for_each(|filter| {
                calls_stand(filter, false)?;
                forms_stand(filter)
            })
        }
        _ => Ok(()),
    }
}

/// Refuses a form of the SELECT, or of a SELECT inside it, that is refused whatever the tables
/// hold.
fn select_stands(select: &Select) -> Result<()> {
    let on = select.joins.iter().filter_map(|join| join.on.as_ref());
    let before_groups = on.chain(&select.filter).chain(&select.group_by);
    let after_groups = select.columns.iter().map(|column| &column.expr);
    let after_groups = after_groups.chain(select.order_by.iter().map(|item| &item.expr));
    for expr in before_groups.clone() {
        calls_stand(expr, false)?;
    }
    // best_match stands alone: nothing is worked out from it, and the SELECT neither groups nor
    // numbers its rows.
    let scored = |expr: &Expr| matches!(expr, Expr::BestMatch(_));
    let clean = |expr| try_inside(expr, |inner| calls_stand(inner, false)).is_ok();
    let alone = |expr| clean(expr) && (scored(expr) || calls_stand(expr, false).is_ok());
    let grouped = !select.group_by.is_empty() || select.having.is_some();
    if after_groups.clone().any(|expr| holds(expr, scored))
        && (grouped || !after_groups.clone().all(alone))
    {
        let function = "best_match";
        return Err(Error::FunctionMisplaced { function });
    }
    let mut having = select.having.iter();
    having.try_for_each(|expr| calls_stand(expr, true))?;
    let written = before_groups.chain(&select.having).chain(after_groups);
    let mut written = written.chain(graph_expressions(select));
    written.try_for_each(forms_stand)?;
    if let Some(clause) = only_in_a_search(select)
        && let Err(because) = find_vector_search(select)
    {
        return Err(match because {
            NotASearch::OrderBy if select.use_rank.is_some() => Error::UseRankRequiresVectorOrder,
            NotASearch::Limit if select.use_rank.is_some() => Error::UseRankRequiresLimit,
            because => Error::NotAVectorSearch { clause, because },
        });
    }
    let by_vector =
        |key: &OrderByItem| matches!(key.expr, Expr::Distance { .. } | Expr::BestMatch(_));
    if select.use_vector.is_some() && !select.order_by.iter().any(by_vector) {
        return Err(Error::UseVectorRequiresVectorOrder);
    }
    let named = select.with.iter().map(|(_, select)| select);
    let mut inner = named.chain(select.union.iter().map(|(_, select)| select));
    inner.try_for_each(select_stands)
}

/// The expressions in the WHERE and COLUMNS of each graph pattern of a SELECT.
pub(crate) fn graph_expressions(select: &Select) -> impl Iterator<Item = &Expr> {
    let items = select.from.iter();
    let items = items.chain(select.joins.iter().map(|join| &join.item));
    let graphs = items.filter_map(|item| match item {
        FromItem::Graph(graph) => Some(graph),
        FromItem::Table { .. } => None,
    });
    graphs.flat_map(|graph| {
        let columns = graph.columns.iter().map(|column| &column.expr);
        graph.filter.iter().chain(columns)
    })
}

/// The search for the nearest rows that a SELECT is: its table, its VECTOR column and the vector
/// they are near. Or the first part of it that no search has. The table may still be a name that
/// a WITH gave, which has no index: only `query` knows those names.
pub(crate) fn find_vector_search(
    select: &Select,
) -> std::result::Result<(&String, &ColumnRef, &Expr), NotASearch> {
    use NotASearch::{BestMatch, Distinct, GroupBy, Join, RowNumber, Union};
    let listed = select.columns.iter().map(|column| &column.expr);
    let mut written = listed.chain(select.order_by.iter().map(|key| &key.expr));
    match find_asked_vector(select) {
        Err(because @ (Join | Union | GroupBy | Distinct)) => Err(because),
        _ if (written.clone()).any(|expr| holds(expr, |e| matches!(e, Expr::RowNumber { .. }))) => {
            Err(RowNumber)
        }
        // Every value of best_match counts over all rows.
        _ if written.any(|expr| matches!(expr, Expr::BestMatch(_))) => Err(BestMatch),
        asked => asked,
    }
}

/// The table, the VECTOR column and the vector of a SELECT of the rows nearest a vector, a
/// search or one that numbers its rows with ROW_NUMBER(): what is checked of them before any row
/// is read is the same for both. Or the first other part of it that no search has.
pub(crate) fn find_asked_vector(
    select: &Select,
) -> std::result::Result<(&String, &ColumnRef, &Expr), NotASearch> {
    // A rank takes the place of the distance, so no other sort key goes with it.
    let ranked_and_more = select.use_rank.is_some() && select.order_by.len() > 1;
    let (table, (column, vector)) = find_first_rows(select, |first| {
        let Expr::Distance { left, right } = first else {
            return None;
        };
        let Expr::Column(column) = &**left else {
            return None;
        };
        let of_the_row = holds(right, |expr| matches!(expr, Expr::Column(_)));
        (!ranked_and_more && !of_the_row).then_some((column, &**right))
    })?;
    Ok((table, column, vector))
}

/// The table and the first sort key of a SELECT of the first rows of one table, its least first:
/// what `by` makes of that key, `None` when it is another. Or the first other part of it that no
/// such SELECT has.
pub(crate) fn find_first_rows<'a, T>(
    select: &'a Select,
    by: impl Fn(&'a Expr) -> Option<T>,
) -> std::result::Result<(&'a String, T), NotASearch> {
    if !select.joins.is_empty() {
        return Err(NotASearch::Join);
    }
    if !select.union.is_empty() {
        return Err(NotASearch::Union);
    }
    if !select.group_by.is_empty() {
        return Err(NotASearch::GroupBy);
    }
    if select.distinct {
        return Err(NotASearch::Distinct);
    }
    let first = (select.order_by.first()).filter(|key| matches!(key.direction, Asc));
    let first = first.and_then(|key| by(&key.expr));
    let first = first.ok_or(NotASearch::OrderBy)?;
    if select.limit.is_none() && select.limit_name.is_none() {
        return Err(NotASearch::Limit);
    }
    match select.from.as_slice() {
        [FromItem::Table { name, .. }] => Ok((name, first)),
        _ => Err(NotASearch::From),
    }
}

/// The clause of a SELECT that only a search can answer: USE RANK, or USE VECTOR INDEXED.
pub(crate) fn only_in_a_search(select: &Select) -> Option<&'static str> {
    match (&select.use_rank, select.use_vector) {
        (Some(_), _) => Some("USE RANK"),
        (None, Some(VectorSearchMode::Indexed)) => Some("USE VECTOR INDEXED"),
        (None, _) => None,
    }
}

/// Refuses a window, a best_match, and an aggregate unless `grouped`, in a clause that is worked
/// out before the rows are grouped (JOIN ... ON, WHERE, GROUP BY) or, for a window, before they are
/// numbered (HAVING).
fn calls_stand(expr: &Expr, grouped: bool) -> Result<()> {
    let refused = match expr {
        Expr::RowNumber { .. } => Some("ROW_NUMBER() OVER"),
        Expr::BestMatch(_) => Some("best_match"),
        Expr::FunctionCall { name, .. } if !grouped => AGGREGATES
            .into_iter()
            .find(|known| name.eq_ignore_ascii_case(known)),
        _ => None,
    };
    if let Some(function) = refused {
        return Err(Error::FunctionMisplaced { function });
    }
    try_inside(expr, |inner| calls_stand(inner, grouped))
}

// Visits the immediate children in order. A SELECT inside an expression is a statement of its own.
macro_rules! visitors {
    ($try_visit:ident, $visit:ident $(, $mut:tt)?) => {
        #[inline]
        pub(crate) fn $try_visit<'a, E>(
            expr: &'a $($mut)? Expr,
            mut visit: impl FnMut(&'a $($mut)? Expr) -> std::result::Result<(), E>,
        ) -> std::result::Result<(), E> {
            match expr {
                Expr::BinaryOp { left, right, .. } | Expr::Distance { left, right }
                | Expr::Contains { text: left, words: right, .. } | Expr::Fit { text: left, words: right }
                | Expr::Like { expr: left, pattern: right, .. }
                | Expr::Field { json: left, key: right, .. } => {
                    visit(left)?;
                    visit(right)?;
                }
                Expr::UnaryOp { operand, .. } | Expr::IsNull { expr: operand, .. }
                | Expr::Cast { expr: operand, .. } | Expr::InSubquery { expr: operand, .. } => visit(operand)?,
                Expr::FunctionCall { args, .. } | Expr::Row(args) | Expr::BestMatch(args) => {
                    for arg in args {
                        visit(arg)?;
                    }
                }
                Expr::InList { expr, list, .. } => {
                    visit(expr)?;
                    for item in list {
                        visit(item)?;
                    }
                }
                Expr::Between { expr, low, high, .. } => {
                    visit(expr)?;
                    visit(low)?;
                    visit(high)?;
                }
                Expr::RowNumber { partition_by, order_by } => {
                    for part in partition_by {
                        visit(part)?;
                    }
                    for key in order_by {
                        visit(& $($mut)? key.expr)?;
                    }
                }
                Expr::Column(_) | Expr::Literal(_) | Expr::Parameter(_) | Expr::Subquery(_)
                | Expr::Raise { .. } => {}
            }
            Ok(())
        }

        #[inline]
        pub(crate) fn $visit<'a>(expr: &'a $($mut)? Expr, mut visit: impl FnMut(&'a $($mut)? Expr)) {
            let _ = $try_visit(expr, |child| {
                visit(child);
                Ok::<(), Infallible>(())
            });
        }
    };
}
visitors!(try_inside, inside);
visitors!(try_inside_mut, inside_mut, mut);

/// Whether `expr`, or an expression inside it, is one `is` answers true for.
pub(crate) fn holds(expr: &Expr, is: fn(&Expr) -> bool) -> bool {
    is(expr) || any_inside(expr, |inner| holds(inner, is))
}

/// Whether a SELECT stands in `expr`.
pub(crate) fn holds_select(expr: &Expr) -> bool {
    let select = |expr: &Expr| matches!(expr, Expr::Subquery(_) | Expr::InSubquery { .. });
    holds(expr, select)
}

#[inline]
pub(crate) fn any_inside<'a>(expr: &'a Expr, mut is: impl FnMut(&'a Expr) -> bool) -> bool {
    try_inside(expr, |child| if is(child) { Err(()) } else { Ok(()) }).is_err()
}

/// What an expression of an UPDATE or DELETE must pass: [`forms_stand`], and no distance, no fit
/// and no best_match, which a write does not carry. Refused here, the statement is refused
/// whatever its table holds.
fn in_a_write(expr: &Expr) -> Result<()> {
    forms_stand(expr)?;
    let refused = |written| Err(Error::NotSupportedInWrite { written });
    match expr {
        _ if holds(expr, |expr| matches!(expr, Expr::BestMatch(_))) => refused("best_match"),
        _ if holds(expr, |expr| matches!(expr, Expr::Distance { .. })) => refused("<=>"),
        _ if holds(expr, |expr| matches!(expr, Expr::Fit { .. })) => refused("<@>"),
        _ => Ok(()),
    }
}

/// Refuses what is refused whatever the tables hold: a row value that stands anywhere but on
/// either side of `=`, `<>` and `IN`, one there that has another number of values than its
/// partner, a quoted text there that is no JSON beside a JSON field, which reads it as JSON,
/// words of `<@>` that a row would give, and ROW_VECTOR, which no version has. A SELECT inside
/// the expression is checked as the statement it is.
fn forms_stand(expr: &Expr) -> Result<()> {
    let (left, list) = match expr {
        Expr::InList { expr, list, .. } => (&**expr, list.as_slice()),
        Expr::BinaryOp {
            left,
            op: BinOp::Eq | BinOp::Neq,
            right,
        } => (&**left, std::slice::from_ref(&**right)),
        Expr::Row(_) => {
            return Err(Error::RowValueMisplaced);
        }
        Expr::InSubquery { expr, query, .. } => {
            select_stands(query)?;
            return forms_stand(expr);
        }
        Expr::Subquery(query) => return select_stands(query),
        Expr::FunctionCall { name, .. } if name.eq_ignore_ascii_case("row_vector") => {
            return Err(Error::RowVectorNotSupported);
        }
        Expr::Fit { words, .. } if !matches!(**words, Expr::Literal(_) | Expr::Parameter(_)) => {
            return Err(Error::FitWordsNotFixed);
        }
        _ => return try_inside(expr, forms_stand),
    };
    // A quoted text that is no JSON, compared with a JSON field.
    let word = |one: &Expr, other: &Expr| match (one, other) {
        (Expr::Field { as_text: false, .. }, Expr::Literal(Value::Text(text))) => {
            crate::types::parse_json(text)
                .is_none()
                .then(|| text.clone())
        }
        _ => None,
    };
    for side in std::iter::once(left).chain(list) {
        if let Some(text) = word(left, side).or_else(|| word(side, left)) {
            let text = excerpt(text);
            let json = serde_json::Value::from(text.as_str()).to_string();
            return Err(Error::TextComparedWithJsonField {
                json: json.replace('\'', "''"),
                text,
            });
        }
        if side.sides().len() != left.sides().len() {
            return Err(Error::RowValueLengthsDiffer);
        }
        // What a side holds is checked as any expression is: a row value holds no row value.
        match side {
            Expr::Row(values) => values.iter().try_for_each(forms_stand)?,
            _ => forms_stand(side)?,
        }
    }
    Ok(())
}
