//! The rows of one table that can still come onto a page in the order of best_match or `<@>`: the
//! nearest rows of each vector and the best fits of the words, in lists four times as long until no
//! other row belongs on the page. Every score it asks of [`Scales`].

use super::best_match::{Clue, Scales, leads, missing_score, number, numbers_and_key};
use super::expression::{EvalContext, Scope, eval, sort_order};
use super::expression_check::constant;
use super::question::KeptQuestion;
use super::select::Rows;
use super::sort::{infallible, infallible_predicate};
use super::spill;
use super::table::Path;
use super::vector_search::{Search, keep};
use crate::memory::Lease;
use crate::policy::search::{MOST_KEYS_BY_WORDS, VECTOR_CLUE_ROWS, WORD_CLUE_ROWS};
use crate::sql::plan::SelectPlan;
use crate::sql::{Expr, Plan, find_first_rows};
use crate::store::Key;
use crate::types::{Error, Result, Value, WordSearch};
use crate::user_texts::{NotASearch, WhyUnused};

/// Rows by a clue's number, less first, and by their stored key.
type Listed = Vec<(Value, Key)>;

/// Of one table, the rows that can still come onto the page.
pub(super) struct Shortlist<'a> {
    /// Every row that passes WHERE.
    pub(super) rows: Rows<'a>,
    /// For each clue on a vector, the search for the rows nearest it.
    pub(super) searches: Vec<Option<Search<'a>>>,
    /// Whether how well a row fits the words is the only sort key.
    pub(super) by_words_alone: bool,
    /// How many rows the page has, with those that OFFSET leaves out.
    pub(super) page: usize,
}

/// Why every row is read for an order by these clues, if for no `other` reason. `None` when a
/// shortlist can answer, for a reader on whose rows no label and no grant decides.
pub(super) fn why_every_row(
    select: &SelectPlan,
    clues: &[Clue],
    other: Option<NotASearch>,
    scope: &Scope,
    ctx: &EvalContext,
) -> Option<WhyUnused> {
    let because = find_first_rows(select, |first| leads(clues, first).then_some(())).err();
    let united = matches!(ctx.explained, Some(Plan::Select(top)) if !top.union.is_empty());
    match because.or(other) {
        // The ORDER BY behind a UNION is no part of the SELECTs inside it.
        Some(NotASearch::OrderBy) if united => Some(WhyUnused::Shape {
            because: NotASearch::Union,
        }),
        Some(NotASearch::OrderBy) => Some(WhyUnused::FirstKey),
        Some(because) => Some(WhyUnused::Shape { because }),
        // No error of a row that is not read may be passed over.
        None => {
            let sure =
                |expr| infallible(expr, scope, ctx) || infallible_predicate(expr, scope, ctx);
            let further = select.order_by.iter().skip(1).map(|key| &key.expr);
            let asked = select.filter.iter().chain(further);
            let mut asked = asked.chain(clues.iter().map(|clue| &clue.value));
            (!asked.all(sure)).then_some(WhyUnused::SortKeyCanFail)
        }
    }
}

/// What is read for the page, in one try after the other.
pub(super) struct Listing {
    /// Of each clue on a vector, the hundred rows nearest it, which set its scale on every page
    /// alike.
    pub(super) nearest: Vec<Listed>,
    /// For a longer page as many as it needs: by the doubled hundreds, so that pages close
    /// together are made from the same list, and one more to show whether it ends level.
    longer: Vec<Listed>,
    /// How many rows this try lists of each clue on words.
    most: usize,
    /// The listed rows by their keys; `None` for every row that passes WHERE.
    pub(super) path: Option<Path>,
    /// Of each clue on words, the last row of its list when there can be more.
    ends: Vec<Option<(Value, Key)>>,
}

/// How many rows with any of the words have to pass WHERE before the scales are known: those that
/// a fact or a nearness can lift, or the one that fits best.
fn needed(clues: &[Clue]) -> usize {
    let lifts = clues.iter().any(|clue| clue.kind.most() == 0);
    if lifts { WORD_CLUE_ROWS } else { 1 }
}

impl Shortlist<'_> {
    /// Finds the rows nearest each vector, before the first try.
    pub(super) fn start(&self, clues: &[Clue], held: &mut Lease) -> Result<Listing> {
        let mut nearest = |most| {
            let mut lists = vec![Vec::new(); self.searches.len()];
            for (search, list) in self.searches.iter().zip(&mut lists) {
                let Some(search) = search else { continue };
                search.row_keys((most, false), held, &mut |key, by, held| {
                    keep(list, (most, None), (by.clone(), key), held, sort_order).map(|()| true)
                })?;
            }
            Ok(lists)
        };
        let hundreds = self.page.div_ceil(VECTOR_CLUE_ROWS);
        let longer = match hundreds > 1 && self.page <= MOST_KEYS_BY_WORDS {
            true => nearest(hundreds.next_power_of_two() * VECTOR_CLUE_ROWS + 1)?,
            false => Vec::new(),
        };
        let least = usize::from(!self.by_words_alone) * VECTOR_CLUE_ROWS;
        let listing = Listing {
            nearest: nearest(VECTOR_CLUE_ROWS)?,
            longer,
            most: self.page.max(least).max(needed(clues)),
            path: None,
            ends: Vec::new(),
        };
        // Every try has a copy of them.
        held.grow(held.bytes()).map(|()| listing)
    }

    /// Lists the rows of a try, or every row when that costs less.
    pub(super) fn list(
        &self,
        clues: &[Clue],
        listing: &mut Listing,
        held: &mut Lease,
    ) -> Result<()> {
        let (Rows { table, path, .. }, most, many) =
            (&self.rows, listing.most, listing.most as u64);
        (listing.path, listing.ends) = (None, vec![None; clues.len()]);
        // The tries before, each a quarter of the next, listed a third of this one.
        if most > MOST_KEYS_BY_WORDS
            || most / 3 >= WORD_CLUE_ROWS && table.entries(path, many + 1)? <= many
        {
            return Ok(());
        }
        let mut keys = Vec::new();
        for (_, key) in listing.nearest.iter().chain(&listing.longer).flatten() {
            held.grow((size_of::<Key>() + key.as_bytes().len()) as u64)?;
            keys.push(key.clone());
        }
        for (clue, end) in clues.iter().zip(&mut listing.ends) {
            if let Expr::Fit { text, words } = &clue.value {
                let best = self.best_fits((&clue.value, text, words), most, held)?;
                *end = best.last().filter(|_| best.len() == most).cloned();
                keys.extend(best.into_iter().map(|(_, key)| key));
            }
        }
        keys.sort_unstable();
        keys.dedup();
        listing.path = Some(path.by_keys(keys));
        Ok(())
    }

    /// Whether a row can belong on the page that is not among `read`, those of this try that passed
    /// WHERE. The next try then lists more.
    pub(super) fn widen(
        &self,
        (clues, listing): (&[Clue], &mut Listing),
        (scales, read, done): (&Scales, &spill::Rows, &Result<()>),
        lease: &mut Lease,
    ) -> Result<bool> {
        match done {
            // Where the lists do not fit in memory, reading every row can.
            Err(Error::MemoryLimitExceeded { .. }) if listing.most < usize::MAX => {
                listing.most = usize::MAX;
                return Ok(true);
            }
            Err(_) => return Ok(false),
            Ok(()) => {}
        }
        // A row on no list and without a word is told apart by how near it is. Within the hundred
        // the scales put it behind every listed row. Past them the last listed row, which is no
        // farther than it, has to stand behind the page.
        let level = |(at, list): (usize, &Listed)| {
            let nearness = |row: &(Value, Key)| {
                let numbers = (0..clues.len()).map(|of| number(&row.0).filter(|_| of == at));
                scales.scores(&Vec::from_iter(numbers), None).1
            };
            list.len() > self.page
                && nearness(&list[self.page - 1]) <= nearness(&list[list.len() - 1])
        };
        if listing.path.is_some() && listing.longer.iter().enumerate().any(level) {
            listing.most = usize::MAX;
            return Ok(true);
        }
        if listing.ends.iter().all(Option::is_none) {
            return Ok(false);
        }
        // The rows that set the scales are among the listed ones.
        let known = scales.first.iter().zip(&listing.ends).all(|(first, end)| {
            let last = first.get(needed(clues) - 1);
            end.as_ref().is_none_or(|(end, key)| {
                last.is_some_and(|(by, row)| sort_order(by, end).then(row.cmp(key)).is_le())
            })
        });
        // The most that a row on no list can have: nothing lifts it, and it is near no vector.
        let ends = listing.ends.iter().map(|end| number(&end.as_ref()?.0));
        let lacks = missing_score(&scales.scores(&Vec::from_iter(ends), None).0);
        let mut before = 0;
        read.scan(0, lease, &mut |row, _, _| {
            let (numbers, key) = numbers_and_key(row, clues.len());
            let row = missing_score(&scales.scores(&numbers, Some(&key)).0);
            before += usize::from(self.by_words_alone || row < lacks);
            Ok(true)
        })?;
        listing.most *= 4;
        Ok(!known || before < self.page)
    }

    /// The `most` rows that fit words best, equal fits by their key.
    fn best_fits(
        &self,
        (fit, text, words): (&Expr, &Expr, &Expr),
        most: usize,
        held: &mut Lease,
    ) -> Result<Listed> {
        let (table, mut best, mut opening) = (&self.rows.table, Vec::new(), held.split(0));
        let (scope, ctx) = (&table.scope, table.ctx);
        let words = constant(words, ctx.params);
        let (WordSearch::Indexed(by), Some(Value::Text(words))) = (scope.word_search(text), words)
        else {
            return Ok(best);
        };
        // The key of a row is read only when the row fits no worse than the last of a full list.
        let mut offer = |fit: f64, key: &dyn Fn() -> Result<Key>| {
            let (fit, last) = (Value::Float64(fit), best.get(most - 1));
            if last.is_some_and(|(last, _)| sort_order(&fit, last).is_gt()) {
                return Ok(());
            }
            keep(&mut best, (most, None), (fit, &key()?), held, sort_order)
        };
        table.with_word_index(by, &mut opening, |index, held| {
            for key in &index.pending {
                if let Some((row, bytes)) = table.row(key, held)? {
                    let fit = number(&*eval(fit, scope, &row, ctx)?);
                    fit.map_or(Ok(()), |fit| offer(fit, &|| Ok(key.clone())))?;
                    held.shrink(bytes);
                }
            }
            let in_blocks = |asked: &KeptQuestion| {
                let (_, rarity) = asked.rarity.as_ref().expect("a prepared question");
                index.fits_by_block(&asked.question, rarity, held, &mut |fits| {
                    let mut each = fits.iter();
                    each.try_for_each(|(fit, row)| offer(*fit, &|| index.key(*row)))
                })
            };
            let (index, passed) = (Some(by.index), |bytes| ctx.passed(bytes));
            (ctx.kept).with_question(words, by.language, index, &passed, in_blocks)?
        })?;
        Ok(best)
    }
}
