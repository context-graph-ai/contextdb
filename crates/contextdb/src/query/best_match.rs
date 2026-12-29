//! `best_match(..)` makes one order out of several clues: words, a vector, a nearness such as
//! `created_at <-> NOW()`, and a fact, which is any condition.
//!
//! Each clue gives a row one raw number. How well it fits the words is a number below 0, a vector
//! gives a distance, a nearness a difference (for times in seconds), a fact is TRUE or FALSE.
//! These numbers are on unlike scales, so they cannot be added up.
//!
//! So each row waits ([`WaitingRow`]) until the best and the last number of each clue are known
//! ([`Scales`]). For words the last is 0. For a vector it is that of the hundredth nearest row, or
//! of the farthest when there are fewer. A nearness or a fact counts only for the rows among the
//! 2,000 that fit the words best or the 100 nearest to a vector, and the best and the last of a
//! nearness are those of these rows. Then each number becomes a score from 0 to 1: the best and
//! TRUE give 1; the last, FALSE and no number give 0. Where the best is also the last, it gives 1.
//! What a row lacks of 1 on every clue is its `missing_score`. Its best score on a vector, below 0
//! past the last, is its `best_vector_score` ([`RowScore`]).
//!
//! | row | `body <@> 'refund'` | `v <=> $v` | `approved` | scores    | `missing_score` |
//! |-----|---------------------|------------|------------|-----------|-----------------|
//! | 1   | -0.93               | 1          | TRUE       | 1, 0.5, 1 | 0.5             |
//! | 2   | none                | 0          | FALSE      | 0, 1, 0   | 2               |
//! | 3   | none                | 2          | TRUE       | 0, 0, 1   | 2               |
//! | 4   | none                | none       | TRUE       |           | not found       |
//!
//! The order is 1, 2, 3. The least `missing_score` comes first. Rows that lack the same stand by
//! their `best_vector_score`, the greatest first: row 2 has 1 and row 3 has 0. Then the keys of
//! ORDER BY after best_match decide, and last the stored key, or for the rows of a JOIN, a WITH or
//! a graph pattern, which have none, the order they arrive in. `DESC` turns round the two scores
//! and nothing else: 3, 2, 1.
//!
//! Row 4 has none of the words and none of the vectors. It is left out, with `DESC` too, when
//! best_match is the first key of ORDER BY. Behind another key it stays in with NULL, which stands
//! last, or first with `DESC`. It stays in with NULL too where only the select list has best_match.

use super::expression::{Scalar, Scope, eval, scalar, sort_order};
use super::expression_check::kind;
use super::select::Given;
use super::shortlist::{Listing, Shortlist};
use super::sort::{Sort, key_text};
use super::spill;
use super::vector_search::{Target, column_and_vector, keep};
use crate::memory::Lease;
use crate::policy::search::{VECTOR_CLUE_ROWS, WORD_CLUE_ROWS};
use crate::schema::Table;
use crate::sql::plan::SelectPlan;
use crate::sql::{Expr, holds};
use crate::store::Key;
use crate::types::{ColumnType, Error, Result, Value, heap_bytes};
use crate::user_texts::NotAClue;

use std::borrow::Cow;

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
    fn finish(
        &mut self,
        clues: &[Clue],
        rows: &spill::Rows<WaitingRow>,
        held: &mut Lease,
    ) -> Result<()> {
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
            let (numbers, key) = row.numbers_and_key(clues.len());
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

/// A row's values, its key and the number of each clue, in this order, as they go to disk.
pub(super) struct WaitingRow(Vec<Value>);

impl WaitingRow {
    pub(super) fn numbers_and_key(&self, clues: usize) -> (Vec<Option<f64>>, Key) {
        let (row, numbers) = self.0.split_at(self.0.len() - clues);
        let Some(Value::Text(key)) = row.last() else {
            unreachable!("a row waits with its key")
        };
        let key: Vec<u8> = key.chars().map(|byte| byte as u8).collect();
        (numbers.iter().map(number).collect(), Key::from_bytes(&key))
    }
}

impl spill::Form for WaitingRow {
    fn form(&self) -> Cow<'_, [Value]> {
        Cow::Borrowed(&self.0)
    }
}
impl spill::Formed for WaitingRow {
    fn formed(values: Vec<Value>) -> Self {
        WaitingRow(values)
    }
}

/// The best_match of a row that is found.
pub(super) struct RowScore {
    pub(super) missing_score: f64,
    /// Below 0 past the hundredth nearest row, so that it still tells which row is nearer.
    pub(super) best_vector_score: f64,
}

/// Works out the best_match of each row of a [`Sort`]. Holds every row until the scales are known.
pub(super) struct Scored<'a> {
    /// What reads the rows instead where not every one has to be read.
    pub(super) shortlist: Option<Shortlist<'a>>,
    pub(super) clues: Vec<Clue<'a>>,
}

impl Scored<'_> {
    /// Whether a row has any of the words or any of the vectors.
    fn is_found(&self, numbers: &[Option<f64>]) -> bool {
        let mut each = self.clues.iter().zip(numbers);
        each.any(|(clue, number)| clue.kind.most() > 0 && number.is_some())
    }

    /// Hands on each row with its key and its best_match, `None` for a row that is not found.
    pub(super) fn rows(
        &self,
        sort: &Sort,
        lease: &mut Lease,
        mut each: impl FnMut(&Key, Option<RowScore>, Vec<Value>, u64, &mut Lease) -> Result<bool>,
    ) -> Result<()> {
        let (clues, width) = (&self.clues, sort.scope.columns().count());
        let mut lists = lease.split(0);
        let mut listing = match &self.shortlist {
            Some(shortlist) => Some((shortlist, shortlist.start(clues, &mut lists)?)),
            None => None,
        };
        // Reads the rows of a longer list until none that is on no list belongs on the page.
        let (scales, held, done, _tried) = loop {
            let mut tried = lists.split(0);
            let (scales, first) = (Vec::new(), vec![Vec::new(); clues.len()]);
            let mut scales = Scales { scales, first };
            let mut held = spill::Rows::new(lease, sort.ctx.disk, (&[], "sort"));
            let read = (&mut scales, &mut held);
            // What a try that fails has not handed to `held` goes back with this lease.
            let mut reading = lease.split(0);
            let done = self.read_one_try(sort, listing.as_mut(), read, &mut tried, &mut reading);
            if let Some((shortlist, listing)) = &mut listing
                && shortlist.widen((clues, listing), (&scales, &held, &done), lease)?
            {
                continue;
            }
            break (scales, held, done, tried);
        };
        held.drain(done, lease, &mut |waiting: WaitingRow, bytes, lease| {
            let (numbers, key) = waiting.numbers_and_key(clues.len());
            let mut row = waiting.0;
            let (scores, best_vector_score) = scales.scores(&numbers, Some(&key));
            let score = self.is_found(&numbers).then(|| RowScore {
                missing_score: missing_score(&scores),
                best_vector_score,
            });
            let behind = row.drain(width..);
            let behind = behind.map(|value| size_of::<Value>() as u64 + heap_bytes(&value));
            let behind = behind.sum::<u64>();
            row.shrink_to_fit();
            lease.shrink(behind);
            each(&key, score, row, bytes - behind, lease)
        })
    }

    /// Reads the rows of one try, or with no `listing` every row, into `held` and works out their
    /// scales. `tried` pays for the lists and the first rows of this try.
    fn read_one_try(
        &self,
        sort: &Sort,
        mut listing: Option<&mut (&Shortlist, Listing)>,
        (scales, held): (&mut Scales, &mut spill::Rows<WaitingRow>),
        tried: &mut Lease,
        lease: &mut Lease,
    ) -> Result<()> {
        let (clues, ctx, mut arrived) = (&self.clues, sort.ctx, 0_u64);
        if let Some((shortlist, listing)) = &mut listing {
            shortlist.list(clues, listing, tried)?;
            scales.first.clone_from(&listing.nearest);
        }
        let listing = listing.as_deref();
        let leads = (sort.order.first()).is_some_and(|key| leads(clues, &key.expr));
        let take = |key: Option<&Key>, mut row: Vec<Value>, bytes, lease: &mut Lease| {
            // Where the rows have no key, the place of arrival tells one from the others.
            let arrival = || Key::from_bytes(&arrived.to_be_bytes());
            let key = &key.cloned().unwrap_or_else(arrival);
            arrived += 1;
            // What a list knows is not worked out again.
            let known = |at| listing.and_then(|(_, listing)| listing.fit(at, key));
            let numbers = clues.iter().enumerate().map(|(at, clue)| match known(at) {
                Some(fit) => Ok(Some(fit)),
                None => Ok(number(&*eval(&clue.value, &sort.scope, &row, ctx)?)),
            });
            let numbers = numbers.collect::<Result<Vec<_>>>()?;
            if leads && !self.is_found(&numbers) {
                lease.shrink(bytes);
                return Ok(true);
            }
            scales.take((clues, listing.is_some()), &numbers, key, tried)?;
            let key = key_text(key);
            let behind = ((1 + clues.len()) * size_of::<Value>()) as u64 + heap_bytes(&key);
            lease.grow(behind)?;
            let numbers = numbers.into_iter();
            let numbers = numbers.map(|number| number.map_or(Value::Null, Value::Float64));
            row.reserve_exact(1 + clues.len());
            row.extend(std::iter::once(key).chain(numbers));
            held.push(lease, WaitingRow(row), bytes + behind)?;
            Ok(true)
        };
        match listing {
            Some((shortlist, listing)) => shortlist.read(listing, lease, take)?,
            None => sort.input.rows(lease, take)?,
        }
        held.flush()?;
        scales.finish(clues, held, lease)
    }
}
