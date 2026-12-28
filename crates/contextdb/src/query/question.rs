//! The questions of `@@` and `<@>` whose words are the same for every row, cut once and kept in
//! [`Kept`]. That of a `<@>` is prepared before the first row, that of a `@@` when the first row
//! asks.

use super::aggregate;
use super::expression::{Kept, Scope};
use super::expression_check::constant;
use super::row_visibility::Visible;
use super::select::Given;
use super::subquery::expressions;
use super::table::Source;
use crate::memory::Lease;
use crate::sql::plan::SelectPlan;
use crate::sql::{Expr, try_inside};
use crate::types::{IndexId, Language, Result, Value, WordIndex, WordSearch};
use crate::words::{self, Question, most_word_bytes, question, strengths};

/// A question that is the same for every row.
pub(super) struct KeptQuestion {
    pub(super) text: String,
    language: Option<Language>,
    pub(super) question: Question,
    /// For `<@>`: how rare each word is in this index for this reader.
    pub(super) rarity: Option<(IndexId, Vec<f64>)>,
}

/// The most memory a question takes while it is cut and kept: every second byte of the text may be
/// a word, which stands in three lists.
pub(super) fn question_bytes(text: &str) -> u64 {
    64 * text.len() as u64 + size_of::<KeptQuestion>() as u64
}

impl KeptQuestion {
    pub(super) fn cut(
        text: &str,
        language: Option<Language>,
        kept: &Kept,
        passed: &dyn Fn(u64) -> Result<()>,
    ) -> Result<KeptQuestion> {
        kept.keep(question_bytes(text))?;
        Ok(KeptQuestion {
            text: text.to_owned(),
            language,
            question: question(text, language, passed)?,
            rarity: None,
        })
    }

    pub(super) fn is(
        &self,
        text: &str,
        language: Option<Language>,
        index: Option<IndexId>,
    ) -> bool {
        let counted = self.rarity.as_ref().map(|(index, _)| *index);
        self.text == text && self.language == language && counted == index
    }
}

/// Cuts the question of each `<@>` of a SELECT and counts how rare its words are, unless they are
/// kept already.
pub(super) fn prepare(select: &SelectPlan, scope: &Scope, given: &Given) -> Result<()> {
    expressions(select).try_for_each(|one| prepare_fits(one.expr, scope, given))
}

fn prepare_fits(expr: &Expr, scope: &Scope, given: &Given) -> Result<()> {
    try_inside(expr, |inner| prepare_fits(inner, scope, given))?;
    let Expr::Fit { text, words } = expr else {
        return Ok(());
    };
    // The least and the greatest text of a group are read as their column is.
    let mut text = text.clone();
    aggregate::typed(&mut text);
    let (WordSearch::Indexed(index), Some(Value::Text(asked))) =
        (scope.word_search(&text), constant(words, given.params))
    else {
        return Ok(());
    };
    let (kept, passed) = (given.ctx.kept, |bytes| given.ctx.passed(bytes));
    let known = |one: &KeptQuestion| one.is(asked, index.language, Some(index.index));
    if !kept.questions.borrow().iter().any(known) {
        let mut new = KeptQuestion::cut(asked, index.language, kept, &passed)?;
        let mut held = given.quota.lease(0, "query")?;
        let rarity = rarity(&new.question, index, given, &mut held)?;
        new.rarity = Some((index.index, rarity));
        kept.questions.borrow_mut().push(new);
    }
    Ok(())
}

/// How rare each word is among the texts of the table that the reader may see, whatever the
/// statement lets through.
fn rarity(
    question: &Question,
    index: WordIndex,
    given: &Given,
    held: &mut Lease,
) -> Result<Vec<f64>> {
    let table = given.gateway.policy().by_id(index.table);
    let table = table.expect("the table of a word index");
    let mut indexes = words::indexes(table);
    let column = indexes.find(|(_, known)| known.index == index.index);
    let (column, _) = column.expect("the column of a word index");
    let mut wanted = vec![false; table.meta.columns.len()];
    wanted[column] = true;
    let mut seeing = held.split(0);
    let rows = Visible::new(table, given.gateway, &mut seeing)?;
    let rows = Source::new(None, &given.ctx, given.read, rows, None)
        .reading(vec![false; wanted.len()], &wanted);

    let (mut texts, mut with, mut strong) = (0, vec![0; question.words.len()], Vec::new());
    let mut count = |values: Vec<Value>, bytes, held: &mut Lease| {
        if let Value::Text(text) = &values[column] {
            given.ctx.kept.cover(most_word_bytes(text))?;
            let passed = |bytes| given.ctx.passed(bytes);
            strengths(text, index.language, question, &mut strong, &passed)?;
            texts += 1;
            let each = with.iter_mut().zip(&strong);
            each.for_each(|(with, strength)| *with += u64::from(*strength > 0));
        }
        held.shrink(bytes);
        Ok(true)
    };
    let in_blocks = rows.with_word_index(index, held, |index, held| {
        for key in &index.pending {
            if let Some((values, bytes)) = rows.row(key, held)? {
                count(values, bytes, held)?;
            }
        }
        index.count(question)
    })?;
    match in_blocks {
        Some((more, holders)) => {
            texts += more;
            let each = with.iter_mut().zip(holders);
            each.for_each(|(with, more)| *with += more);
        }
        None => rows.walk(&rows.choose(&[], &[])?, held, |_, values, bytes, held| {
            count(values, bytes, held)
        })?,
    }
    let of_word = |with: u64| (1.0 + ((texts - with) as f64 + 0.5) / (with as f64 + 0.5)).ln();
    Ok(with.into_iter().map(of_word).collect())
}
