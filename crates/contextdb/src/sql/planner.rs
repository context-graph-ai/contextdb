//! Refuses what no table could make right; a statement that passes is its own plan.
//!
//! The planner is a set of fixed rules over the statement alone. It knows no table, so it
//! chooses no index, no join order and no search: a SELECT's plan says what was written, and
//! `query` decides how to answer it.

use std::convert::Infallible;

use super::ast::{
    BinOp, ColumnRef, Expr, FromItem, OrderByItem, Select, SortDirection::Asc, Statement,
};
use super::{not_carried, not_supported};
use crate::types::{Error, NotASearch, Result, Value, VectorSearchMode};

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
        // The name alone decides it, so it is refused before the statement takes a writing turn.
        Statement::DeclareNamed(super::ast::NamedDeclaration::EventType(declared), _)
            if crate::types::event::EventType::is_reserved(&declared.name) =>
        {
            Err(Error::SchemaInvalid {
                reason: format!(
                    "event type '{}' is a name kept for the engine's own events: commit, \
                     setting.*, schema.*, row.*, schedule.* and access.*",
                    declared.name
                ),
            })
        }
        Statement::ShowReport(show) => {
            let takes = show.report.entry();
            let refused = |clause| Error::ParseError(format!("this report accepts no {clause}"));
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
    let distance = |key: &OrderByItem| matches!(key.expr, Expr::Distance { .. });
    if select.use_vector.is_some() && !select.order_by.iter().any(distance) {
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
    use NotASearch::{Distinct, GroupBy, Join, RowNumber, Union};
    let listed = select.columns.iter().map(|column| &column.expr);
    let mut written = listed.chain(select.order_by.iter().map(|key| &key.expr));
    match find_asked_vector(select) {
        Err(because @ (Join | Union | GroupBy | Distinct)) => Err(because),
        _ if written.any(|expr| holds(expr, |e| matches!(e, Expr::RowNumber { .. }))) => {
            Err(RowNumber)
        }
        asked => asked,
    }
}

/// The table, the VECTOR column and the vector of a SELECT of the rows nearest a vector, a
/// search or one that numbers its rows with ROW_NUMBER(): what is checked of them before any row
/// is read is the same for both. Or the first other part of it that no search has.
pub(crate) fn find_asked_vector(
    select: &Select,
) -> std::result::Result<(&String, &ColumnRef, &Expr), NotASearch> {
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
    let Some(OrderByItem {
        expr: Expr::Distance { left, right },
        direction: Asc,
    }) = select.order_by.first()
    else {
        return Err(NotASearch::OrderBy);
    };
    let Expr::Column(column) = &**left else {
        return Err(NotASearch::OrderBy);
    };
    // A rank takes the place of the distance, so no other sort key goes with it.
    let ranked_and_more = select.use_rank.is_some() && select.order_by.len() > 1;
    if ranked_and_more || holds(right, |expr| matches!(expr, Expr::Column(_))) {
        return Err(NotASearch::OrderBy);
    }
    if select.limit.is_none() && select.limit_name.is_none() {
        return Err(NotASearch::Limit);
    }
    match select.from.as_slice() {
        [FromItem::Table { name, .. }] => Ok((name, column, right)),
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

/// Refuses a window, and an aggregate unless `grouped`, in a clause that is worked out before
/// the rows are grouped (JOIN ... ON, WHERE, GROUP BY) or, for a window, before they are numbered
/// (HAVING).
fn calls_stand(expr: &Expr, grouped: bool) -> Result<()> {
    let refused = match expr {
        Expr::RowNumber { .. } => Some("ROW_NUMBER() OVER"),
        Expr::FunctionCall { name, .. } if !grouped => AGGREGATES
            .into_iter()
            .find(|known| name.eq_ignore_ascii_case(known)),
        _ => None,
    };
    if let Some(name) = refused {
        return Err(Error::PlanError(format!(
            "{name} stands only in a select list, in ORDER BY or, for an aggregate, in HAVING"
        )));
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
                | Expr::Like { expr: left, pattern: right, .. }
                | Expr::Field { json: left, key: right, .. } => {
                    visit(left)?;
                    visit(right)?;
                }
                Expr::UnaryOp { operand, .. } | Expr::IsNull { expr: operand, .. }
                | Expr::InSubquery { expr: operand, .. } => visit(operand)?,
                Expr::FunctionCall { args, .. } | Expr::Row(args) => {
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

#[inline]
pub(crate) fn any_inside<'a>(expr: &'a Expr, mut is: impl FnMut(&'a Expr) -> bool) -> bool {
    try_inside(expr, |child| if is(child) { Err(()) } else { Ok(()) }).is_err()
}

/// What an expression of an UPDATE or DELETE must pass: [`forms_stand`], and no distance, which
/// a write does not carry. Refused here, the statement is refused whatever its table holds.
fn in_a_write(expr: &Expr) -> Result<()> {
    forms_stand(expr)?;
    match holds(expr, |expr| matches!(expr, Expr::Distance { .. })) {
        true => Err(not_supported("<=> in an UPDATE or DELETE")),
        false => Ok(()),
    }
}

/// Refuses what is refused whatever the tables hold: a row value that stands anywhere but on
/// either side of `=`, `<>` and `IN`, one there that has another number of values than its
/// partner, a quoted text there that is no JSON beside a JSON field, which reads it as JSON,
/// and ROW_VECTOR, which no version has. A SELECT inside the expression is checked as the
/// statement it is.
fn forms_stand(expr: &Expr) -> Result<()> {
    let (left, list) = match expr {
        Expr::InList { expr, list, .. } => (&**expr, list.as_slice()),
        Expr::BinaryOp {
            left,
            op: BinOp::Eq | BinOp::Neq,
            right,
        } => (&**left, std::slice::from_ref(&**right)),
        Expr::Row(_) => {
            return Err(not_supported(
                "a row value anywhere but beside =, <> and IN",
            ));
        }
        Expr::InSubquery { expr, query, .. } => {
            select_stands(query)?;
            return forms_stand(expr);
        }
        Expr::Subquery(query) => return select_stands(query),
        Expr::FunctionCall { name, .. } if name.eq_ignore_ascii_case("row_vector") => {
            let instead = "a scalar subquery supplies another row's vector";
            return Err(not_carried(&format!("{name}(...) beside <=>"), instead));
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
            let string = serde_json::Value::from(text.as_str());
            return Err(Error::PlanError(format!(
                "'{text}' is compared with a JSON field, which reads it as JSON, and it is no \
                 JSON: write '{string}' for the string"
            )));
        }
        if side.sides().len() != left.sides().len() {
            return Err(Error::PlanError(
                "a row value must have as many values as its partner".to_owned(),
            ));
        }
        // What a side holds is checked as any expression is: a row value holds no row value.
        match side {
            Expr::Row(values) => values.iter().try_for_each(forms_stand)?,
            _ => forms_stand(side)?,
        }
    }
    Ok(())
}
