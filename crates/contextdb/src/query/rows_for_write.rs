//! The rows an UPDATE or DELETE acts on, handed over a batch at a time.

use super::expression::{EvalContext, reads};
use super::gateway::{Gateway, Purpose};
use super::row_visibility::Visible;
use super::table::{Path, Place, Reach, Source};
use crate::memory::{Lease, Quota};
use crate::schema::Table;
use crate::sql::{Expr, holds};
use crate::store::{Cell, ChangeSet, Key, Read};
use crate::types::{Result, Value};

/// What an UPDATE or DELETE asks of its table, the same for every batch.
pub(crate) struct Asked<'a> {
    pub table: &'a Table,
    pub filter: Option<&'a Expr>,
    pub find_by: FindBy<'a>,
    /// The columns the statement assigns. No index over one of them is walked, so a row the
    /// statement has changed is never met again.
    pub assigned: &'a [usize],
    /// The columns the caller reads. A large value in any other column is handed over as the
    /// cell it is stored as and never loaded.
    pub needed: &'a [bool],
    pub gateway: Gateway<'a>,
    /// What the filter is worked out with: the statement's time and the values of its SELECTs.
    pub ctx: EvalContext<'a>,
}

/// How an UPDATE or DELETE finds its rows.
#[derive(Clone, Copy)]
pub(crate) enum FindBy<'a> {
    Filter,
    Keys(&'a [Key]),
    /// The path of every batch: a word index found the rows.
    Path(&'a Path),
}

/// The most rows one batch holds.
const BATCH: usize = 1024;

/// Finds rows for a rule a table declares, whoever asks, and cannot change any; the change is
/// checked through the caller's gateway.
pub(crate) struct RawSearch<'a>(Asked<'a>);

impl<'a> Asked<'a> {
    pub(crate) fn raw(self) -> RawSearch<'a> {
        RawSearch(self)
    }
}

impl RawSearch<'_> {
    /// The next batch of the rows found, as [`batch_for_write`] gives it.
    pub(crate) fn rows(
        &self,
        place: Option<&mut Option<Place>>,
        read: &dyn Read,
        quota: &Quota,
    ) -> Found {
        batch(&self.0, Purpose::Rule, place, read, quota)
    }
}

/// Rows with their keys, each row one cell for each column of its table.
pub(crate) type Batch = Vec<(Key, Vec<Cell>)>;

/// The next batch with what holds its memory, or none when no rows remain.
pub(crate) type Found = Result<Option<(Batch, Lease)>>;

/// The next batch in the source's undisturbed order. An optional place retains its charge
/// after the batch is dropped; exhaustion clears it. An absent batch means no rows remain.
///
/// The rows are read through the one table source, with the index choice and the evaluator of a
/// SELECT, so a row the reader may not see is never handed over: named by its key, it is no
/// row. The rows stay counted against the memory limit for as long as the caller holds the
/// lease that comes with them.
///
/// A batch may be staged before the next is asked for. The continuation seeks past its last
/// index entry and row key even when that row has since been deleted.
pub(crate) fn batch_for_write(
    asked: &Asked,
    place: Option<&mut Option<Place>>,
    read: &dyn Read,
    quota: &Quota,
) -> Found {
    batch(asked, Purpose::Asked, place, read, quota)
}

fn batch(
    asked: &Asked,
    purpose: Purpose,
    place: Option<&mut Option<Place>>,
    read: &dyn Read,
    quota: &Quota,
) -> Found {
    let mut lease = quota.lease(0, "query_decode")?;
    let mut batch = Vec::new();
    let mut keep = |(key, cells, _), _: &mut Lease| {
        batch.push((key, cells));
        Ok(batch.len() < BATCH)
    };
    walk(asked, purpose, place, read, &mut lease, &mut keep)?;
    Ok((!batch.is_empty()).then_some((batch, lease)))
}

/// Walks one table source without releasing or choosing its path between rows.
pub(crate) fn walk_for_write(
    asked: &Asked,
    place: Option<&mut Option<Place>>,
    read: &dyn Read,
    lease: &mut Lease,
    each: &mut impl FnMut((Key, Vec<Cell>, u64), &mut Lease) -> Result<bool>,
) -> Result<()> {
    walk(asked, Purpose::Asked, place, read, lease, each)
}

fn walk(
    asked: &Asked,
    purpose: Purpose,
    place: Option<&mut Option<Place>>,
    read: &dyn Read,
    lease: &mut Lease,
    each: &mut impl FnMut((Key, Vec<Cell>, u64), &mut Lease) -> Result<bool>,
) -> Result<()> {
    let Asked { table, filter, .. } = *asked;
    let mut filtered = vec![false; table.meta.columns.len()];
    if let Some(filter) = filter {
        reads(
            filter,
            &crate::query::scope(table),
            &asked.ctx,
            &mut filtered,
        )?;
    }
    // What the reader's filter holds is given back when the batch is found.
    let mut seeing = lease.split(0);
    let source = match purpose {
        Purpose::Rule => {
            let cover = seeing.peak_lease();
            Source::raw(filter, &asked.ctx, read, (table, asked.gateway), cover)
        }
        Purpose::Asked => {
            let visible = Visible::new(table, asked.gateway, &mut seeing)?;
            Source::new(filter, &asked.ctx, read, visible, None)
        }
    };
    let source = source.reading(filtered, asked.needed);
    let chosen;
    let path = match asked.find_by {
        FindBy::Path(path) => path,
        by => {
            let mut path = source.choose(&[], asked.assigned)?;
            if let FindBy::Keys(keys) = by {
                lease.grow(keys.iter().map(|k| k.as_bytes().len() as u64 + 24).sum())?;
                path.reach = Reach::Keys(keys.to_vec());
                path.checks = None;
            }
            chosen = path;
            &chosen
        }
    };
    let mut keep = |(key, values, left, bytes): (Key, Vec<Value>, Vec<Cell>, u64),
                    lease: &mut Lease| {
        // Source keeps every decoded cell charged, including unasked cells.
        let extra = key.as_bytes().len() as u64;
        lease.grow(extra)?;
        // A cell that was taken is left as NULL, and its value is the cell.
        let cells = values.into_iter().zip(left).map(|pair| match pair {
            (value, Cell::Here(Value::Null)) => Cell::Here(value),
            (_, left) => left,
        });
        each((key, cells.collect(), bytes + extra), lease)
    };
    source
        .cells(path, (place, &|| usize::MAX), lease, &mut keep)
        .map(drop)
}

/// The keys the filter's path reaches, in key order, when it reaches only named keys; the
/// filter is still to be tested on what each holds.
pub(crate) fn named_keys(
    asked: &Asked,
    read: &dyn Read,
    lease: &mut Lease,
) -> Result<Option<Vec<Key>>> {
    let visible = Visible::new(asked.table, asked.gateway, lease)?;
    let source = Source::new(asked.filter, &asked.ctx, read, visible, None);
    Ok(source.choose(&[], &[])?.keys())
}

/// The path for all batches of a statement that changes rows, when a word index finds the rows for
/// its filter. In `parts` it reads the rows from before the statement, and else those that a batch
/// before may have changed, which are asked the whole filter.
pub(crate) fn path_by_words(
    asked: &Asked,
    changes: &ChangeSet,
    parts: bool,
    lease: &mut Lease,
) -> Result<Option<Path>> {
    let searches = |expr: &Expr| matches!(expr, Expr::Contains { .. });
    if !asked.filter.is_some_and(|filter| holds(filter, searches)) {
        return Ok(None);
    }
    let read: &dyn Read = if parts { changes.first() } else { changes };
    let mut seeing = lease.split(0);
    let visible = Visible::new(asked.table, asked.gateway, &mut seeing)?;
    let source = Source::new(asked.filter, &asked.ctx, read, visible, None);
    let mut path = source.by_words(source.choose(&[], asked.assigned)?)?;
    path.checks = path.checks.filter(|_| parts);
    Ok(path.words.is_some().then_some(path))
}
