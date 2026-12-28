//! Binding: every name of an expression resolved and every type known before a row is read, so
//! that whether a statement is refused never depends on the rows.

use std::collections::HashMap;

use super::expression::{Bindings, Scalar, Scope, cast, refused, scalar, type_of, unbound};
use crate::schema::{Table, render};
use crate::sql::Expr;
use crate::sql::ast::{BinOp, ColumnRef, UnaryOp};
use crate::types::ColumnType::{Integer, Json, Real, Text, Timestamp, Uuid, Vector};
use crate::types::{ColumnDef, ColumnType, Error, Result, Value, WordSearch, excerpt};
use crate::user_texts::qualified;

#[derive(PartialEq)]
enum Inferred {
    Deferred,
    Bound(Option<ColumnType>),
}

impl Inferred {
    fn known(self) -> Option<ColumnType> {
        match self {
            Self::Deferred => None,
            Self::Bound(kind) => kind,
        }
    }
}

/// Refuses what no row could answer: a column no table in reach has, a `$name` nothing is bound
/// to, a function this version does not work out, and a comparison between two types that
/// neither compare nor convert.
pub(super) fn bind(expr: &Expr, scope: &Scope, bindings: Bindings) -> Result<()> {
    kind(expr, scope, bindings).map(|_| ())
}

/// The type of an expression's value, or `None` where it is not known before a row is read:
/// NULL, a row value, arithmetic over either, or an unprepared subquery.
pub(super) fn kind(expr: &Expr, scope: &Scope, bindings: Bindings) -> Result<Option<ColumnType>> {
    infer(expr, scope, bindings).map(Inferred::known)
}

/// The value of an expression that is a literal or a `$name`.
pub(super) fn constant<'a>(
    expr: &'a Expr,
    params: &'a HashMap<String, Value>,
) -> Option<&'a Value> {
    match expr {
        Expr::Literal(value) => Some(value),
        Expr::Parameter(name) => params.get(name),
        _ => None,
    }
}

/// The type of `@@` or of `<@>`, when the words of `text` can be read for it. Beside [`infer`],
/// whose frame stands on the stack once for each level of an expression.
fn words_read(expr: &Expr, text: &Expr, scope: &Scope) -> Result<ColumnType> {
    let (table, column) = match text {
        Expr::Column(of) => (scope.qualifier(of), &*of.column),
        _ => ("", ""),
    };
    let create = |table: &str| {
        let index = render::name(&format!("{table}_{column}_words"));
        let [table, column] = [table, column].map(render::name);
        format!("CREATE INDEX {index} ON {table} USING words ({column})")
    };
    match (expr, scope.word_search(text)) {
        (Expr::Fit { .. }, WordSearch::Indexed(_)) => Ok(Real),
        (Expr::Fit { .. }, _) => Err(Error::NoSingleWordIndex {
            column: excerpt(qualified(table, column)),
            create: (scope.stored.filter(|_| !column.is_empty())).map_or_else(String::new, create),
        }),
        (_, WordSearch::LanguagesDiffer) => Err(Error::UnionLanguagesDiffer {
            column: excerpt(column),
        }),
        _ => Ok(ColumnType::Boolean),
    }
}

fn infer(expr: &Expr, scope: &Scope, bindings: Bindings) -> Result<Inferred> {
    use Inferred::{Bound, Deferred};
    let params = bindings.params;
    let infer = |expr: &Expr| infer(expr, scope, bindings);
    let kind = |expr: &Expr| kind(expr, scope, bindings);
    let gives = |query| bindings.prepared(query).map(|entry| entry.column_type);
    // The types of one side of IN: those of a row value, or the one type of anything else.
    let side = |expr: &Expr| expr.sides().iter().map(kind).collect::<Result<Vec<_>>>();
    // Only check_function's private plan has a parameter with no table
    // before the dot. Its TEXT value can be converted only when the row fires.
    let unknown_text = |expr: &Expr| matches!(expr, Expr::Parameter(name) if name.starts_with('.'));
    // Quoted or bound text is read as the UUID, TIMESTAMP, VECTOR or JSON value it is compared
    // with, the column `name` if it is one; JSON, and a VECTOR of no known length, with a row.
    let read = |text: &Expr, with: Option<ColumnType>, name: &Expr| {
        if unknown_text(text) && matches!(with, Some(Uuid | Timestamp | Vector(_) | Json)) {
            return Ok(None);
        }
        let (
            Some(value @ Value::Text(_)),
            Some(column_type @ (Uuid | Timestamp | Vector(_) | Json)),
        ) = (constant(text, params), with)
        else {
            return kind(text);
        };
        if !matches!(column_type, Json | Vector(0)) {
            let (table, name) = match name {
                Expr::Column(column) => (column.table.as_deref(), column.column.clone()),
                _ => (None, "a computed value".to_owned()),
            };
            let (nullable, primary_key, unique, default) = (true, false, false, None);
            let column = ColumnDef {
                name,
                column_type,
                nullable,
                primary_key,
                unique,
                default,
                word_search: Default::default(),
            };
            crate::types::typed(table.unwrap_or_default(), &column, value.clone())?;
        }
        Ok(None)
    };
    // Two sides that compare, which are not JSON values when they are `ordered`.
    let pair = |left: &Expr, right: &Expr, ordered: bool| {
        let (left, right) = (
            read(left, kind(right)?, right)?,
            read(right, kind(left)?, left)?,
        );
        comparable(left, right)?;
        match ordered && [left, right].contains(&Some(Json)) {
            true => Err(Error::JsonOrderComparisonNotSupported),
            false => Ok(()),
        }
    };
    Ok(Bound(match expr {
        Expr::Column(column) => Some(scope.one(column, bindings.outer)?.1),
        Expr::Raise { .. } => None,
        Expr::Parameter(name) if scope.open.contains(name) => None,
        Expr::Parameter(name) if !params.contains_key(name) => return Err(unbound(name)),
        Expr::Parameter(_) if unknown_text(expr) => Some(ColumnType::Text),
        Expr::Literal(_) | Expr::Parameter(_) => constant(expr, params).and_then(type_of),
        Expr::Cast { expr, to } => {
            match kind(expr)? {
                None | Some(ColumnType::Text | Uuid) => {}
                Some(from) => return Err(Error::CannotCast { from, to: *to }),
            }
            // What hangs on no row is read here, so that a text that is no UUID needs none.
            let args = match &**expr {
                Expr::FunctionCall { args, .. } => args,
                expr => std::slice::from_ref(expr),
            };
            let known = |arg| constant(arg, params).filter(|_| !unknown_text(arg));
            let first = args.iter().map(known).find(|v| *v != Some(&Value::Null));
            if let Some(value) = first.flatten() {
                cast(value, *to)?;
            }
            Some(*to)
        }
        Expr::BinaryOp { left, op, right } => {
            let (width, equality) = (side(left)?.len(), matches!(op, BinOp::Eq | BinOp::Neq));
            if width != side(right)?.len() {
                return Err(Error::RowValueLengthsDiffer);
            }
            if !equality && width > 1 {
                return Err(Error::RowValueOrderComparisonNotSupported);
            }
            if !matches!(op, BinOp::And | BinOp::Or) {
                for (left, right) in left.sides().iter().zip(right.sides()) {
                    pair(left, right, !equality)?;
                }
            }
            Some(ColumnType::Boolean)
        }
        Expr::UnaryOp { op, operand } => match (op, infer(operand)?) {
            (UnaryOp::Not, _) => Some(ColumnType::Boolean),
            (UnaryOp::Neg, operand) => return Ok(operand),
        },
        Expr::IsNull { expr, .. } => {
            kind(expr)?;
            Some(ColumnType::Boolean)
        }
        Expr::FunctionCall { name, args } => {
            let scalar = scalar(name).ok_or_else(|| refused(name))?;
            let kinds = args.iter().map(infer).collect::<Result<Vec<_>>>()?;
            match scalar {
                Scalar::Now | Scalar::Uuidv7 if !args.is_empty() => return Err(refused(name)),
                Scalar::Now => Some(ColumnType::Timestamp),
                Scalar::Uuidv7 => Some(ColumnType::Uuid),
                Scalar::AbsDiff => {
                    let known: Vec<_> = kinds.into_iter().filter_map(Inferred::known).collect();
                    let fixed = |side: &Expr| constant(side, params).is_some();
                    // Quoted or bound text is read as a time beside one.
                    let time = |text, time| read(text, Some(Timestamp), time).map(|_| Some(Real));
                    match known[..] {
                        [] | [Integer | Real | Timestamp] | [Timestamp, Timestamp] => Some(Real),
                        [Integer | Real, Integer | Real] => Some(Real),
                        [Timestamp, Text] if fixed(&args[1]) => time(&args[1], &args[0])?,
                        [Text, Timestamp] if fixed(&args[0]) => time(&args[0], &args[1])?,
                        _ => return Err(Error::ArithmeticNeedsNumbers),
                    }
                }
                _ if kinds.contains(&Deferred) => return Ok(Deferred),
                Scalar::Arithmetic(_) if kinds.contains(&Bound(Some(Real))) => Some(Real),
                Scalar::Arithmetic(_) => {
                    let whole = kinds.iter().all(|kind| *kind == Bound(Some(Integer)));
                    whole.then_some(Integer)
                }
                Scalar::Coalesce => kinds
                    .into_iter()
                    .filter_map(Inferred::known)
                    .reduce(|kind, next| super::union::meet(kind, next).unwrap_or(kind)),
            }
        }
        Expr::InList { expr, list, .. } => {
            side(expr)?;
            for item in list {
                side(item)?;
                for (left, item) in expr.sides().iter().zip(item.sides()) {
                    pair(left, item, false)?;
                }
            }
            Some(ColumnType::Boolean)
        }
        Expr::Row(items) | Expr::BestMatch(items) => {
            for item in items {
                kind(item)?;
            }
            matches!(expr, Expr::BestMatch(_)).then_some(Real)
        }
        Expr::Distance { left, right } => {
            for side in [left, right] {
                comparable(read(side, Some(Vector(0)), side)?, Some(Vector(0)))?;
            }
            Some(Real)
        }
        Expr::Contains { text, words, .. } | Expr::Fit { text, words } => {
            comparable(kind(text)?, Some(ColumnType::Text))?;
            comparable(kind(words)?, Some(ColumnType::Text))?;
            Some(words_read(expr, text, scope)?)
        }
        Expr::Like { expr, pattern, .. } => {
            comparable(kind(expr)?, Some(ColumnType::Text))?;
            comparable(kind(pattern)?, Some(ColumnType::Text))?;
            Some(ColumnType::Boolean)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            pair(expr, low, true)?;
            pair(expr, high, true)?;
            Some(ColumnType::Boolean)
        }
        Expr::Field { json, key, as_text } => {
            let of_json = matches!(kind(json)?, None | Some(ColumnType::Json));
            let key = kind(key)?;
            if !of_json || !matches!(key, None | Some(ColumnType::Text | ColumnType::Integer)) {
                return Err(Error::JsonFieldOperandsInvalid);
            }
            Some(if *as_text {
                ColumnType::Text
            } else {
                ColumnType::Json
            })
        }
        // What a subquery gives is known once its own statement is bound.
        Expr::Subquery(query) => return Ok(gives(query).map_or(Deferred, Bound)),
        Expr::InSubquery { expr, query, .. } => {
            let gives = gives(query).flatten();
            comparable(read(expr, gives, expr)?, gives)?;
            Some(ColumnType::Boolean)
        }
        Expr::RowNumber {
            partition_by,
            order_by,
        } => {
            for expr in partition_by
                .iter()
                .chain(order_by.iter().map(|key| &key.expr))
            {
                kind(expr)?;
            }
            Some(Integer)
        }
    }))
}

/// Refuses a route's WHERE that compares values that do not compare.
pub(crate) fn check_route_condition(condition: &Expr, table: &Table) -> Result<()> {
    bind(condition, &super::scope(table), (&HashMap::new()).into())?;
    check_whole_columns(condition, table)
}

/// Refuses a column that stands alone and is no BOOLEAN, and all of a JSON column beside a value.
fn check_whole_columns(condition: &Expr, table: &Table) -> Result<()> {
    let column_type = |name: &str| Ok(table.meta.columns[table.column(name)?].column_type);
    match condition {
        Expr::Column(ColumnRef { column, .. }) => match column_type(column)? {
            ColumnType::Boolean => Ok(()),
            _ => Err(Error::RouteConditionNotTaken {
                part: excerpt(column),
            }),
        },
        Expr::BinaryOp {
            op: BinOp::And | BinOp::Or,
            ..
        }
        | Expr::UnaryOp { .. } => {
            crate::sql::try_inside(condition, |inner| check_whole_columns(inner, table))
        }
        Expr::IsNull { .. } => Ok(()),
        comparison => crate::sql::try_inside(comparison, |side| match side {
            Expr::Column(ColumnRef { column, .. }) if column_type(column)? == Json => {
                Err(Error::RouteComparesJson {
                    table: excerpt(&table.name),
                    column: excerpt(column),
                })
            }
            _ => Ok(()),
        }),
    }
}

/// Whether values of the two types compare: the same type, or an INTEGER and a REAL. Only quoted
/// or bound text converts, which `read` takes first. A type that is not known compares with any.
pub(super) fn comparable(left: Option<ColumnType>, right: Option<ColumnType>) -> Result<()> {
    match (left, right) {
        (Some(left), Some(right)) if super::union::meet(left, right).is_none() => {
            Err(Error::NotComparable { left, right })
        }
        _ => Ok(()),
    }
}
