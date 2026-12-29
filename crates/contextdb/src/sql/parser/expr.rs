//! Expressions. The grammar reads the boolean operators as one flat run and the arithmetic
//! operators as another; the functions here apply their precedence.
//!
//! `expr`, `comparison_expr`, `distance_expr`, `additive_expr` and `primary_expr` call each other
//! once for every level of nesting, to the limit, on the caller's stack. So each is kept small:
//! what is not on that path is in a function of its own, and a list is gathered with a loop.

use super::{
    MAX_EXPR_NESTING, Pair, Rule, child, depth_error, direction, has, ident, number, select, string,
};
use crate::sql::ast::*;
use crate::types::{ColumnType, Error, Result, Value, excerpt};

pub(super) fn expr(pair: Pair<'_>) -> Result<Expr> {
    // `[NOT] comparison {AND | OR [NOT] comparison}`. AND binds tighter than OR: `all` gathers
    // the comparisons joined by AND, `any` the runs between ORs.
    let mut any = Vec::new();
    let mut all = Vec::new();
    let mut nots = 0;
    let mut parts = pair.into_inner().peekable();
    while let Some(part) = parts.next() {
        match part.as_rule() {
            Rule::not_op => nots += 1,
            Rule::and_op => {}
            Rule::or_op => any.push(balanced(std::mem::take(&mut all), BinOp::And)),
            _ => {
                let suffix =
                    parts.next_if(|next| !matches!(next.as_rule(), Rule::and_op | Rule::or_op));
                let comparison = comparison_expr(part, suffix)?;
                all.push(
                    (0..std::mem::take(&mut nots)).fold(comparison, |operand, _| not(operand)),
                );
            }
        }
    }
    any.push(balanced(all, BinOp::And));
    within_limit(balanced(any, BinOp::Or))
}

/// The WHERE of a route: tests of a column against fixed values, joined by AND, OR and NOT, so
/// that none can fail on a row.
pub(super) fn route_condition(condition: Pair<'_>) -> Result<RouteCondition> {
    let text = condition.as_str().trim_end().to_owned();
    let expr = expr(condition.clone())?;
    check_tests_columns(condition)?;
    Ok(RouteCondition { text, expr })
}

/// Refuses the first comparison of `condition` that is no test of a column, by its own text.
fn check_tests_columns(condition: Pair<'_>) -> Result<()> {
    let mut parts = condition.into_inner().peekable();
    while let Some(side) = parts.next() {
        if side.as_rule() != Rule::distance_expr {
            continue;
        }
        let suffix = parts.next_if(|next| !matches!(next.as_rule(), Rule::and_op | Rule::or_op));
        if suffix.is_none()
            && let Some(condition) = in_parentheses(&side)
        {
            check_tests_columns(condition)?;
            continue;
        }
        let (text, start) = (side.get_input(), side.as_span().start());
        let end = suffix.as_ref().unwrap_or(&side).as_span().end();
        if !comparison_expr(side, suffix)?.tests_a_column() {
            let part = excerpt(text[start..end].trim_end());
            return Err(Error::RouteConditionNotTaken { part });
        }
    }
    Ok(())
}

/// The expression, when `side` is one in parentheses and nothing else.
fn in_parentheses<'a>(side: &Pair<'a>) -> Option<Pair<'a>> {
    let only = |pair: Pair<'a>| {
        let mut parts = pair.into_inner();
        let first = parts.next()?;
        parts.next().is_none().then_some(first)
    };
    let operand = only(side.clone()).and_then(only)?;
    (operand.as_rule() == Rule::parenthesized)
        .then_some(operand)
        .and_then(only)
}

/// `built`, refused when it nests deeper than the limit.
fn within_limit(built: Expr) -> Result<Expr> {
    let depth = depth_of(&built);
    if depth > MAX_EXPR_NESTING {
        return Err(depth_error(depth));
    }
    Ok(built)
}

/// Every expression directly inside `pair`, in order.
pub(super) fn exprs(pair: Pair<'_>) -> Result<Vec<Expr>> {
    let mut exprs = Vec::new();
    for part in pair.into_inner() {
        if part.as_rule() == Rule::expr {
            exprs.push(expr(part)?);
        }
    }
    Ok(exprs)
}

/// How many expressions deep the tree goes below its root. A SELECT inside it is a tree of its
/// own.
fn depth_of(expr: &Expr) -> usize {
    let leaf = matches!(
        expr,
        Expr::Column(_) | Expr::Literal(_) | Expr::Parameter(_) | Expr::Subquery(_)
    );
    let mut below = 0;
    crate::sql::inside(expr, |child| below = below.max(depth_of(child)));
    below + usize::from(!leaf)
}

/// Joins the operands of a run of ANDs or ORs into a tree as shallow as it can be, keeping
/// their order, so a long run does not count against the nesting limit.
pub(crate) fn balanced(operands: Vec<Expr>, op: BinOp) -> Expr {
    fn build(operands: &mut std::vec::IntoIter<Expr>, len: usize, op: BinOp) -> Expr {
        if len == 1 {
            return operands.next().expect("an operand");
        }
        let left = build(operands, len / 2, op);
        let right = build(operands, len - len / 2, op);
        Expr::BinaryOp {
            left: Box::new(left),
            op,
            right: Box::new(right),
        }
    }
    let len = operands.len();
    build(&mut operands.into_iter(), len, op)
}

fn not(operand: Expr) -> Expr {
    Expr::UnaryOp {
        op: UnaryOp::Not,
        operand: Box::new(operand),
    }
}

/// One comparison: its left side and what the grammar read after it, if anything.
fn comparison_expr(left: Pair<'_>, suffix: Option<Pair<'_>>) -> Result<Expr> {
    let left = distance_expr(left)?;
    match suffix {
        Some(suffix) => compared(Box::new(left), suffix),
        None => Ok(left),
    }
}

/// `left` with what the grammar read after it.
fn compared(left: Box<Expr>, suffix: Pair<'_>) -> Result<Expr> {
    let negated = has(&suffix, Rule::not_op);
    let rule = suffix.as_rule();
    if rule == Rule::is_null_suffix {
        return Ok(Expr::IsNull {
            expr: left,
            negated,
        });
    }
    if rule == Rule::in_suffix {
        return Ok(match child(suffix.clone(), Rule::select_stmt) {
            Some(query) => Expr::InSubquery {
                expr: left,
                query: subquery(query)?,
                negated,
            },
            None => Expr::InList {
                expr: left,
                negated,
                list: exprs(suffix)?,
            },
        });
    }
    let mut operands = suffix
        .clone()
        .into_inner()
        .filter(|part| part.as_rule() == Rule::distance_expr);
    let mut operand = || distance_expr(operands.next().expect("an operand")).map(Box::new);
    Ok(match rule {
        Rule::match_suffix => return Err(Error::MatchNotSupported),
        Rule::like_suffix => Expr::Like {
            expr: left,
            pattern: operand()?,
            negated,
        },
        Rule::between_suffix => Expr::Between {
            expr: left,
            low: operand()?,
            high: operand()?,
            negated,
        },
        _ => Expr::BinaryOp {
            left,
            op: match suffix.into_inner().next().expect("an operator").as_str() {
                "=" => BinOp::Eq,
                "!=" | "<>" => BinOp::Neq,
                "<" => BinOp::Lt,
                "<=" => BinOp::Lte,
                ">" => BinOp::Gt,
                _ => BinOp::Gte,
            },
            right: operand()?,
        },
    })
}

/// `sum {<=> | <-> | <@> | @@ | -> | ->> sum}`, read left to right. A chain of operators builds a
/// tree one deeper per operator, so its depth is checked as it grows.
fn distance_expr(pair: Pair<'_>) -> Result<Expr> {
    let mut parts = pair.into_inner();
    let mut built = additive_expr(parts.next().expect("an operand"))?;
    while let Some(op) = parts.next() {
        let right = additive_expr(parts.next().expect("an operand"))?;
        built = other_operator(op.as_str(), Box::new(built), Box::new(right))?;
    }
    Ok(built)
}

fn other_operator(op: &str, left: Box<Expr>, right: Box<Expr>) -> Result<Expr> {
    within_limit(match op {
        "<=>" => Expr::Distance { left, right },
        "<->" => Expr::FunctionCall {
            name: "__abs_diff".to_owned(),
            args: vec![*left, *right],
        },
        "<@>" => Expr::Fit {
            text: left,
            words: right,
        },
        "@@" => {
            let (words, side_by_side) = asked_words(*right)?;
            Expr::Contains {
                text: left,
                words: Box::new(words),
                side_by_side,
            }
        }
        arrow => Expr::Field {
            json: left,
            key: right,
            as_text: arrow == "->>",
        },
    })
}

/// The words behind `@@`, and whether they stand side by side. `'x'` asks what
/// `plainto_tsquery('x')` does. Behind any other operator these two are functions no version has.
fn asked_words(expr: Expr) -> Result<(Expr, bool)> {
    let Expr::FunctionCall { name, mut args } = expr else {
        return Ok((expr, false));
    };
    let known = ["plainto_tsquery", "phraseto_tsquery"];
    match known.into_iter().find(|it| it.eq_ignore_ascii_case(&name)) {
        Some(function) if args.len() == 1 => Ok((args.remove(0), function == "phraseto_tsquery")),
        Some(function) => Err(Error::TakesOnlyWords { function }),
        None => Ok((Expr::FunctionCall { name, args }, false)),
    }
}

/// A SELECT that stands inside an expression.
fn subquery(pair: Pair<'_>) -> Result<Box<Select>> {
    select(pair).map(Box::new)
}

/// `left <op> right` as a call of `__add`, `__sub`, `__mul`, `__div` or `__mod`. A chain of operators
/// builds a tree one deeper per operator, so its depth is checked as it grows.
fn arithmetic(op: &str, left: Expr, right: Expr) -> Result<Expr> {
    let name = match op {
        "+" => "__add",
        "-" => "__sub",
        "*" => "__mul",
        "/" => "__div",
        _ => "__mod",
    };
    within_limit(Expr::FunctionCall {
        name: name.to_owned(),
        args: vec![left, right],
    })
}

/// `{-} primary {::type} {(+ | - | * | / | %) {-} primary {::type}}`, read left to right with `*`, `/` and `%` binding
/// tighter; a rank formula's sum the same way.
pub(super) fn additive_expr(pair: Pair<'_>) -> Result<Expr> {
    // `sum` is everything before the last `+` or `-`, with that operator; `product` is the run
    // of `*`, `/` and `%` being read, with the operator that waits for its right side.
    let mut sum: Option<(Expr, &str)> = None;
    let mut product: Option<(Expr, &str)> = None;
    let mut minuses = 0;
    let combine = |pending, right| match pending {
        Some((left, op)) => arithmetic(op, left, right),
        None => Ok(right),
    };
    let mut parts = pair.into_inner().peekable();
    while let Some(part) = parts.next() {
        match part.as_rule() {
            Rule::unary_minus => minuses += 1,
            Rule::math_op | Rule::formula_op => {
                let (operand, _) = product.take().expect("an operand before an operator");
                let op = part.as_str();
                if matches!(op, "*" | "/" | "%") {
                    product = Some((operand, op));
                } else {
                    sum = Some((combine(sum.take(), operand)?, op));
                }
            }
            _ => {
                let mut signs = std::mem::take(&mut minuses);
                let mut operand = if signs > 0 && part.as_rule() == Rule::integer {
                    signs -= 1;
                    let magnitude: u64 = number(&part)?;
                    let whole = i64::try_from(-i128::from(magnitude))
                        .map_err(|_| super::out_of_range(part.as_str()))?;
                    Expr::Literal(Value::Int64(whole))
                } else {
                    primary_expr(part)?
                };
                while let Some(to) = parts.next_if(|next| next.as_rule() == Rule::cast_type) {
                    operand = cast(operand, &to)?;
                }
                for _ in 0..signs {
                    operand = negated(operand)?;
                }
                product = Some((combine(product.take(), operand)?, ""));
            }
        }
    }
    combine(sum, product.expect("an operand").0)
}

/// `expr` as a value of the type `to` names. Each `::` of a chain nests one deeper, so the depth
/// is checked as it grows.
fn cast(expr: Expr, to: &Pair<'_>) -> Result<Expr> {
    if !to.as_str().eq_ignore_ascii_case("UUID") {
        let what = format!("CAST to {}", excerpt(to.as_str().to_ascii_uppercase()));
        return Err(Error::NotSupported { what });
    }
    let (expr, to) = (Box::new(expr), ColumnType::Uuid);
    within_limit(Expr::Cast { expr, to })
}

/// Folds a minus into a numeric literal, including for DEFAULT.
fn negated(operand: Expr) -> Result<Expr> {
    Ok(match operand {
        Expr::Literal(Value::Int64(whole)) => {
            let negated = whole.checked_neg();
            Expr::Literal(Value::Int64(
                negated.ok_or_else(|| super::out_of_range(whole))?,
            ))
        }
        Expr::Literal(Value::Float64(real)) => Expr::Literal(Value::Float64(-real)),
        operand => Expr::UnaryOp {
            op: UnaryOp::Neg,
            operand: Box::new(operand),
        },
    })
}

/// The `*` of `SELECT *` and of `COUNT(*)`: a column of that name.
pub(super) fn star() -> Expr {
    Expr::Column(ColumnRef {
        table: None,
        column: "*".to_owned(),
    })
}

fn primary_expr(primary: Pair<'_>) -> Result<Expr> {
    match primary.as_rule() {
        // One expression in parentheses is that expression; two or more are a row value.
        Rule::parenthesized => {
            let mut items = exprs(primary)?;
            Ok(match items.len() {
                1 => items.swap_remove(0),
                _ => Expr::Row(items),
            })
        }
        Rule::exists => Err(Error::ExistsNotSupported),
        Rule::scalar_select => {
            subquery(primary.into_inner().next().expect("a SELECT")).map(Expr::Subquery)
        }
        Rule::cast => {
            let mut parts = primary.into_inner();
            let operand = expr(parts.next().expect("an operand"))?;
            cast(operand, &parts.last().expect("a type"))
        }
        Rule::function_call => function_call(primary),
        Rule::column_ref | Rule::braced => Ok(column_ref(primary)),
        // The parts of a rank formula.
        Rule::formula_sum => additive_expr(primary),
        Rule::coalesce => {
            let (name, parts) = ("coalesce".to_owned(), primary.into_inner());
            let args = parts.map(primary_expr).collect::<Result<_>>()?;
            Ok(Expr::FunctionCall { name, args })
        }
        _ => literal(&primary),
    }
}

fn literal(pair: &Pair<'_>) -> Result<Expr> {
    let value = match pair.as_rule() {
        Rule::parameter => return Ok(Expr::Parameter(pair.as_str()[1..].to_owned())),
        Rule::null_lit => Value::Null,
        Rule::bool_lit => Value::Bool(pair.as_str().eq_ignore_ascii_case("true")),
        Rule::float => match number::<f64>(pair)? {
            real if real.is_finite() => Value::Float64(real),
            _ => return Err(super::out_of_range(pair.as_str())),
        },
        Rule::integer => Value::Int64(number(pair)?),
        Rule::string => Value::Text(string(pair)),
        _ => Value::Vector(
            crate::types::vector_from_text(pair.as_str())
                .filter(|numbers| numbers.iter().all(|n| n.is_finite()))
                .ok_or_else(|| {
                    let inside = pair.as_str().trim_matches(['[', ']']);
                    let mut numbers = inside.split(',').map(str::trim);
                    let beyond = |number: &&str| !number.parse().is_ok_and(f32::is_finite);
                    super::out_of_range(numbers.find(beyond).unwrap_or(inside))
                })?,
        ),
    };
    Ok(Expr::Literal(value))
}

fn column_ref(pair: Pair<'_>) -> Expr {
    let mut names: Vec<String> = pair.into_inner().map(|name| ident(&name)).collect();
    let column = names.pop().expect("a column name");
    Expr::Column(ColumnRef {
        table: names.pop(),
        column,
    })
}

fn function_call(pair: Pair<'_>) -> Result<Expr> {
    let mut parts = pair.into_inner();
    let name = ident(&parts.next().expect("a function name"));
    let mut args = Vec::new();
    for arg in parts {
        args.push(match arg.as_rule() {
            Rule::star => star(),
            Rule::over => return row_number(&name, &args, arg),
            _ => expr(arg)?,
        });
    }
    if name.eq_ignore_ascii_case("best_match") {
        return Ok(Expr::BestMatch(args));
    }
    if !name.eq_ignore_ascii_case("raise") {
        return Ok(Expr::FunctionCall { name, args });
    }
    match <[Expr; 1]>::try_from(args) {
        Ok([Expr::Literal(crate::types::Value::Text(message))]) => Ok(Expr::Raise {
            message: message.into(),
        }),
        _ => Err(Error::RaiseNeedsText),
    }
}

/// The sort keys of an ORDER BY, in written order.
pub(super) fn sort_keys(clause: Pair<'_>) -> Result<Vec<OrderByItem>> {
    let mut keys = Vec::new();
    for item in clause.into_inner() {
        let mut parts = item.into_inner();
        keys.push(OrderByItem {
            expr: expr(parts.next().expect("a sort key"))?,
            direction: direction(parts.next()),
        });
    }
    Ok(keys)
}

/// The one window function, `ROW_NUMBER() OVER ([PARTITION BY ...] ORDER BY ...)`. Any other
/// function before OVER, and a window with no ORDER BY, is refused by name.
fn row_number(name: &str, args: &[Expr], over: Pair<'_>) -> Result<Expr> {
    let mut partition_by = Vec::new();
    let mut order_by = Vec::new();
    for part in over.into_inner() {
        if part.as_rule() == Rule::partition_by {
            partition_by = exprs(part)?;
            continue;
        }
        order_by = sort_keys(part)?;
    }
    if name.eq_ignore_ascii_case("ROW_NUMBER") && args.is_empty() && !order_by.is_empty() {
        return Ok(Expr::RowNumber {
            partition_by,
            order_by,
        });
    }
    Err(Error::WindowFunctionNotSupported {
        function: excerpt(name.to_ascii_uppercase()),
    })
}
