//! Binding: every name of an expression resolved and every type known before a row is read, so
//! that whether a statement is refused never depends on the rows.

use std::cell::Cell;
use std::collections::HashMap;

use super::expression::{Bindings, Scalar, Scope, refused, scalar, unbound};
use crate::sql::ast::{BinOp, UnaryOp};
use crate::sql::{Expr, not_supported};
use crate::types::ColumnType::{Integer, Json, Real, Timestamp, Uuid, Vector};
use crate::types::{ColumnDef, ColumnType, Error, Result, Value};

// An unknown TEXT parameter has no spelling that could be parsed as every type.
// Recognize the declaration's map by identity only while binding its plan. Ordinary
// parameters, including NULL values supplied by a firing row, are unaffected.
type Parameters = HashMap<String, Value>;
thread_local! {
    static DECLARING: Cell<*const Parameters> = const { Cell::new(std::ptr::null()) };
}

pub(super) fn declaring<T>(params: &Parameters, check: impl FnOnce() -> T) -> T {
    struct Restore(*const Parameters);
    impl Drop for Restore {
        fn drop(&mut self) {
            DECLARING.set(self.0);
        }
    }
    let _restore = Restore(DECLARING.replace(params));
    check()
}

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

fn infer(expr: &Expr, scope: &Scope, bindings: Bindings) -> Result<Inferred> {
    use Inferred::{Bound, Deferred};
    let params = bindings.params;
    let infer = |expr: &Expr| infer(expr, scope, bindings);
    let kind = |expr: &Expr| kind(expr, scope, bindings);
    let gives = |query| bindings.prepared(query).map(|entry| entry.column_type);
    // The types of one side of IN: those of a row value, or the one type of anything else.
    let side = |expr: &Expr| expr.sides().iter().map(kind).collect::<Result<Vec<_>>>();
    let unknown_text = |name: &str| {
        matches!(params.get(name), Some(Value::Null)) && std::ptr::eq(DECLARING.get(), params)
    };
    fn constant<'a>(expr: &'a Expr, params: &'a Parameters) -> Option<&'a Value> {
        match expr {
            Expr::Literal(value) => Some(value),
            Expr::Parameter(name) => params.get(name),
            _ => None,
        }
    }
    // Quoted or bound text is read as the UUID, TIMESTAMP, VECTOR or JSON value it is compared
    // with, the column `name` if it is one; JSON, and a VECTOR of no known length, with a row.
    let read = |text: &Expr, with: Option<ColumnType>, name: &Expr| {
        if let Expr::Parameter(name) = text
            && unknown_text(name)
            && matches!(with, Some(Uuid | Timestamp | Vector(_) | Json))
        {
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
            true => Err(not_supported("< and > between JSON values")),
            false => Ok(()),
        }
    };
    Ok(Bound(match expr {
        Expr::Column(column) => Some(scope.one(column)?.1),
        Expr::Raise { .. } => None,
        Expr::Parameter(name) if scope.open.contains(name) => None,
        Expr::Parameter(name) if !params.contains_key(name) => return Err(unbound(name)),
        Expr::Parameter(name) if unknown_text(name) => Some(ColumnType::Text),
        Expr::Literal(_) | Expr::Parameter(_) => {
            match constant(expr, params).unwrap_or(&Value::Null) {
                Value::Null => None,
                Value::Bool(_) => Some(ColumnType::Boolean),
                Value::Int64(_) => Some(Integer),
                Value::Float64(_) => Some(Real),
                Value::Text(_) => Some(ColumnType::Text),
                Value::Uuid(_) => Some(ColumnType::Uuid),
                Value::Timestamp(_) => Some(ColumnType::Timestamp),
                Value::Json(_) => Some(ColumnType::Json),
                Value::Vector(vector) => Some(ColumnType::Vector(vector.len())),
                Value::TxId(_) => Some(ColumnType::TxId),
            }
        }
        Expr::BinaryOp { left, op, right } => {
            let (width, equality) = (side(left)?.len(), matches!(op, BinOp::Eq | BinOp::Neq));
            if width != side(right)?.len() {
                return Err(Error::PlanError(
                    "a row value needs as many values as the one it is compared with".to_owned(),
                ));
            }
            if !equality && width > 1 {
                return Err(not_supported("< and > between row values"));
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
            let args = args.iter().map(infer).collect::<Result<Vec<_>>>()?;
            match scalar {
                Scalar::Now => Some(ColumnType::Timestamp),
                _ if args.contains(&Deferred) => return Ok(Deferred),
                Scalar::Arithmetic(_) if args.contains(&Bound(Some(Real))) => Some(Real),
                Scalar::Arithmetic(_) => {
                    let whole = args.iter().all(|arg| *arg == Bound(Some(Integer)));
                    whole.then_some(Integer)
                }
                Scalar::Coalesce => args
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
        Expr::Row(items) => {
            for item in items {
                kind(item)?;
            }
            None
        }
        Expr::Distance { left, right } => {
            for side in [left, right] {
                comparable(read(side, Some(Vector(0)), side)?, Some(Vector(0)))?;
            }
            Some(Real)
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
                return Err(Error::PlanError(
                    "-> and ->> take a JSON value, then a field's name or a place in an array"
                        .to_owned(),
                ));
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

/// Whether values of the two types compare: the same type, or an INTEGER and a REAL. Only quoted
/// or bound text converts, which `read` takes first. A type that is not known compares with any.
pub(super) fn comparable(left: Option<ColumnType>, right: Option<ColumnType>) -> Result<()> {
    match (left, right) {
        (Some(left), Some(right)) if super::union::meet(left, right).is_none() => Err(
            Error::PlanError(format!("cannot compare {left} with {right}")),
        ),
        _ => Ok(()),
    }
}
