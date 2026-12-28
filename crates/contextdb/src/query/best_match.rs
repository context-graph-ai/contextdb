//! One order out of several clues: it brings the numbers of every clue to one scale, adds the scores
//! of a row and puts the best rows first. It never looks at a word or a vector.

use super::expression::{EvalContext, Scalar, Scope, eval, scalar, sort_order};
use super::expression_check::kind;
use super::select::{Each, Given, Source};
use super::shortlist::Shortlist;
use super::sort::put_key;
use super::spill;
use super::vector_search::{Target, column_and_vector, keep};
use crate::memory::Lease;
use crate::policy::search::{VECTOR_CLUE_ROWS, WORD_CLUE_ROWS};
use crate::schema::Table;
use crate::sql::plan::{SelectPlan, SortKey};
use crate::sql::{Expr, holds};
use crate::store::Key;
use crate::types::{ColumnType, Error, Result, Value};
use crate::user_texts::NotAClue;

#[cfg(test)]
mod tests;

/// One argument of best_match, or the `<@>` that ORDER BY begins with.
pub(super) struct Clue<'a> {
    pub(super) value: Expr,
    pub(super) kind: ClueKind,
    /// What a vector clue over one stored table searches.
    pub(super) target: Option<Target<'a>>,
}

/// The kinds of clue. Words and vectors bring rows in, a nearness and a fact lift rows already found.
#[derive(Clone, Copy)]
pub(super) enum ClueKind {
    Words,
    Vector,
    Nearness,
    Fact,
}

/// The clues of the one best_match that a SELECT writes, in ORDER BY, in its list or in both, and
/// none when it writes none.
pub(super) fn clues<'a>(
    select: &SelectPlan,
    table: Option<(&'a Table, &'a str)>,
    scope: &mut Scope,
    given: &Given,
) -> Result<Vec<Clue<'a>>> {
    let refused = |because| Err(Error::BestMatchArgumentsInvalid { because });
    let written = select.order_by.iter().map(|key| &key.expr);
    let written = written.chain(select.columns.iter().map(|column| &column.expr));
    let mut written = written.filter(|expr| matches!(expr, Expr::BestMatch(_)));
    let Some(first @ Expr::BestMatch(clues)) = written.next() else {
        return Ok(Vec::new());
    };
    if written.any(|other| other != first) {
        return refused(NotAClue::Different);
    }
    let clues = clues.iter().map(|clue| Clue::of(clue, scope, table, given));
    let clues = clues.collect::<Result<Vec<_>>>()?;
    match clues.iter().any(|clue| clue.kind.most() > 0) {
        true => Ok(clues),
        false => refused(NotAClue::FindsNoRow),
    }
}

/// Whether ORDER BY begins with these clues when `first` is its first sort key: their best_match, or
/// a `<@>` that is the only one of them.
pub(super) fn leads(clues: &[Clue], first: &Expr) -> bool {
    let alone = matches!(clues, [only] if only.value == *first);
    matches!(first, Expr::BestMatch(_)) || alone && matches!(first, Expr::Fit { .. })
}

impl<'a> Clue<'a> {
    pub(super) fn of(
        value: &Expr,
        scope: &mut Scope,
        table: Option<(&'a Table, &'a str)>,
        given: &Given,
    ) -> Result<Clue<'a>> {
        let refused = |because| Err(Error::BestMatchArgumentsInvalid { because });
        let mut target = None;
        let kind = match value {
            Expr::Fit { .. } => ClueKind::Words,
            Expr::Distance { left, right } => match (&**left, &**right) {
                (Expr::Column(column), near) | (near, Expr::Column(column))
                    if !holds(near, |expr| matches!(expr, Expr::Column(_))) =>
                {
                    let searched = |on| column_and_vector(on, (column, near), None, scope, given);
                    target = table.map(searched).transpose()?;
                    ClueKind::Vector
                }
                _ => return refused(NotAClue::VectorFromRow),
            },
            Expr::FunctionCall { name, .. } if matches!(scalar(name), Some(Scalar::AbsDiff)) => {
                ClueKind::Nearness
            }
            _ => match kind(value, scope, (&given.ctx).into())? {
                Some(ColumnType::Boolean) => ClueKind::Fact,
                _ => return refused(NotAClue::NoClue),
            },
        };
        Ok(Clue {
            value: value.clone(),
            kind,
            target,
        })
    }
}

impl ClueKind {
    /// How many rows of a clue of this kind a fact or a nearness can lift.
    pub(super) fn most(self) -> usize {
        match self {
            ClueKind::Words => WORD_CLUE_ROWS,
            ClueKind::Vector => VECTOR_CLUE_ROWS,
            ClueKind::Nearness | ClueKind::Fact => 0,
        }
    }
}

/// What turns a clue's number into its score. In every number less is better; TRUE is −1 and FALSE 0.
struct Scale {
    kind: ClueKind,
    best: f64,
    last: f64,
}

impl Scale {
    /// 1 for the best and 0 for the last, below 0 past the last.
    fn unclamped_score(&self, number: f64) -> f64 {
        match (self.last - number, self.last - self.best) {
            // Every row up to the last is as good as the best.
            (left, 0.0) if left >= 0.0 => 1.0,
            (left, 0.0) => left,
            (left, whole) => left / whole,
        }
    }
}

/// The scale of every clue, and the rows that a fact or a nearness lifts.
pub(super) struct Scales {
    scales: Vec<Scale>,
    pub(super) first: Vec<Vec<(Value, Key)>>,
}

impl Scales {
    /// Takes in one of the first rows, before a score can be given. With `nearest_known` a
    /// shortlist has found the first rows of each vector.
    fn take(
        &mut self,
        (clues, nearest_known): (&[Clue], bool),
        numbers: &[Option<f64>],
        key: &Key,
        held: &mut Lease,
    ) -> Result<()> {
        for ((clue, first), number) in clues.iter().zip(&mut self.first).zip(numbers) {
            let known = nearest_known && matches!(clue.kind, ClueKind::Vector);
            if let (Some(number), false) = (number, known) {
                let row = (Value::Float64(*number), key);
                keep(first, (clue.kind.most(), None), row, held, sort_order)?;
            }
        }
        Ok(())
    }

    /// Fixes the scales after the first rows.
    fn finish(&mut self, clues: &[Clue], rows: &spill::Rows, held: &mut Lease) -> Result<()> {
        let at = |row: Option<&(Value, Key)>| row.and_then(|row| number(&row.0)).unwrap_or(0.0);
        for (clue, first) in clues.iter().zip(&self.first) {
            let (kind, best) = (clue.kind, at(first.first()));
            let (best, last) = match kind {
                ClueKind::Words => (best, 0.0),
                ClueKind::Vector => (best, at(first.last())),
                ClueKind::Nearness => (f64::INFINITY, f64::NEG_INFINITY),
                ClueKind::Fact => (-1.0, 0.0),
            };
            self.scales.push(Scale { kind, best, last });
        }
        if !(clues.iter()).any(|clue| matches!(clue.kind, ClueKind::Nearness)) {
            return Ok(());
        }
        rows.scan(0, held, &mut |row, _, _| {
            let (numbers, key) = numbers_and_key(row, clues.len());
            if is_lifted(&self.first, &numbers, &key) {
                for (scale, number) in self.scales.iter_mut().zip(numbers) {
                    if let (ClueKind::Nearness, Some(number)) = (scale.kind, number) {
                        (scale.best, scale.last) = (scale.best.min(number), scale.last.max(number));
                    }
                }
            }
            Ok(true)
        })
    }

    /// Each clue's score between 0 and 1, and the best unclamped score on a vector clue. `None`: a row
    /// not read yet, which nothing lifts.
    pub(super) fn scores(&self, numbers: &[Option<f64>], row: Option<&Key>) -> (Vec<f64>, f64) {
        let lifted = row.is_some_and(|key| is_lifted(&self.first, numbers, key));
        let mut nearest = f64::NEG_INFINITY;
        let each = self.scales.iter().zip(&self.first).zip(numbers);
        let scores = each.map(|((scale, first), number)| {
            let score = number.map_or(f64::NEG_INFINITY, |number| scale.unclamped_score(number));
            let score = match scale.kind {
                // Of the rows at the distance of the last, some are not among the first.
                ClueKind::Vector if !row.is_some_and(|key| is_first(first, *number, key)) => {
                    score.min(-f64::MIN_POSITIVE)
                }
                ClueKind::Nearness | ClueKind::Fact if !lifted => 0.0,
                _ => score,
            };
            if let ClueKind::Vector = scale.kind {
                nearest = nearest.max(score);
            }
            score.clamp(0.0, 1.0)
        });
        (scores.collect(), nearest)
    }
}

/// Whether the row is among the first of a clue that brings rows in.
fn is_lifted(first: &[Vec<(Value, Key)>], numbers: &[Option<f64>], key: &Key) -> bool {
    let mut each = first.iter().zip(numbers);
    each.any(|(first, number)| is_first(first, *number, key))
}

fn is_first(first: &[(Value, Key)], number: Option<f64>, key: &Key) -> bool {
    let place = |number| {
        first.binary_search_by(|(held, by)| sort_order(held, &number).then_with(|| by.cmp(key)))
    };
    number.is_some_and(|number| place(Value::Float64(number)).is_ok())
}

/// How many clues less the sum of the scores, added in the written order.
pub(super) fn missing_score(scores: &[f64]) -> f64 {
    scores.len() as f64 - scores.iter().sum::<f64>()
}

/// A clue's number out of its value, or out of a held row. NULL is none, and so is what is not
/// finite: no scale could end there.
pub(super) fn number(value: &Value) -> Option<f64> {
    match value {
        Value::Bool(fact) => Some(if *fact { -1.0 } else { 0.0 }),
        Value::Float64(number) => Some(*number).filter(|number| number.is_finite()),
        _ => None,
    }
}

/// What a held row ends with: its key and the number of each clue.
pub(super) fn numbers_and_key(row: &[Value], clues: usize) -> (Vec<Option<f64>>, Key) {
    let (row, numbers) = row.split_at(row.len() - clues);
    let Some(Value::Text(key)) = row.last() else {
        unreachable!("a row is held with its key")
    };
    let key: Vec<u8> = key.chars().map(|byte| byte as u8).collect();
    (numbers.iter().map(number).collect(), Key::from_bytes(&key))
}

/// The rows of its input, whose columns are `scope`, for a [`Sort`] by `order` above. Behind its
/// values each has its key, then its best_match, then the text that stands for it in ORDER BY.
/// Holds every row until the scales are known.
///
/// [`Sort`]: super::sort::Sort
pub(super) struct Scored<'a> {
    pub(super) input: Box<dyn Source + 'a>,
    /// What reads the rows instead where not every one has to be read.
    pub(super) shortlist: Option<Shortlist<'a>>,
    pub(super) scope: Scope<'a>,
    pub(super) clues: Vec<Clue<'a>>,
    pub(super) order: &'a [SortKey],
    pub(super) ctx: &'a EvalContext<'a>,
}

impl Source for Scored<'_> {
    fn rows(&self, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        let (clues, width) = (&self.clues, self.scope.columns().count());
        // A row that has none of the words and none of the vectors is not found.
        let found = |numbers: &[Option<f64>]| {
            let mut each = clues.iter().zip(numbers);
            each.any(|(clue, number)| clue.kind.most() > 0 && number.is_some())
        };
        let leads = (self.order.first()).is_some_and(|key| leads(clues, &key.expr));
        let (mut lists, shortlist) = (lease.split(0), self.shortlist.as_ref());
        let listing = shortlist.map(|shortlist| shortlist.start(clues, &mut lists));
        let mut listing = listing.transpose()?;
        // Reads the rows of a longer list until none that is on no list belongs on the page.
        let (scales, held, done, _tried) = loop {
            let (scales, mut first) = (Vec::new(), vec![Vec::new(); clues.len()]);
            let (mut tried, mut listed) = (lists.split(0), Ok(()));
            if let (Some(shortlist), Some(listing)) = (shortlist, &mut listing) {
                listed = shortlist.list(clues, listing, &mut tried);
                first.clone_from(&listing.nearest);
            }
            let (mut scales, mut arrived) = (Scales { scales, first }, 0_u64);
            let mut held = spill::Rows::new(lease, self.ctx.disk, (&[], "sort"));
            let take = &mut |mut row: Vec<Value>, mut bytes, lease: &mut Lease| {
                // A row of a JOIN or a WITH has no key: its place of arrival tells it from the others.
                if row.len() == width {
                    bytes += put_key(&mut row, &arrived.to_be_bytes(), lease)?;
                    arrived += 1;
                }
                let numbers = clues.iter().map(|clue| {
                    let value = eval(&clue.value, &self.scope, &row, self.ctx)?;
                    Ok(number(&value).map_or(Value::Null, Value::Float64))
                });
                let numbers = numbers.collect::<Result<Vec<_>>>()?;
                // The best_match takes the place of a number.
                let room = (clues.len() * size_of::<Value>()) as u64;
                lease.grow(room)?;
                row.extend(numbers);
                let (numbers, key) = numbers_and_key(&row, clues.len());
                if leads && !found(&numbers) {
                    lease.shrink(bytes + room);
                    return Ok(true);
                }
                scales.take((clues, shortlist.is_some()), &numbers, &key, &mut tried)?;
                held.push(lease, row, bytes + room)?;
                Ok(true)
            };
            let done = listed.and_then(|()| match (shortlist, &listing) {
                (Some(list), Some(by)) => list.rows.read(by.path.as_ref(), lease, take),
                _ => self.input.rows(lease, take),
            });
            let done = done.and_then(|()| held.flush());
            let done = done.and_then(|()| scales.finish(clues, &held, lease));
            if let (Some(shortlist), Some(listing)) = (shortlist, &mut listing)
                && shortlist.widen((clues, listing), (&scales, &held, &done), lease)?
            {
                continue;
            }
            break (scales, held, done, tried);
        };
        held.drain(done, lease, &mut |mut row, mut bytes, lease| {
            let (numbers, key) = numbers_and_key(&row, clues.len());
            let (scores, nearest) = scales.scores(&numbers, Some(&key));
            let lacks = found(&numbers).then(|| missing_score(&scores));
            let lacks = lacks.map_or(Value::Null, Value::Float64);
            row.truncate(width + 1);
            row.push(lacks.clone());
            // Rows with one sum stand by the clue on which they are nearest.
            let place = Key::from_values(&[lacks, Value::Float64(-nearest)], &[])?;
            bytes += put_key(&mut row, place.as_bytes(), lease)?;
            each(row, bytes, lease)
        })
    }
}
