//! The values of a SELECT inside an expression: a list in memory while it is small, and once
//! the session is short of memory a table on disk, of each value under itself when the SELECT
//! gives one type, and in the order they came otherwise.
use super::expression::{EvalContext, among};
use super::spill::{opened, should_spill};
use crate::memory::Lease;
use crate::sql::Expr;
use crate::store::{SpillTable, StatementSpill, form};
use crate::types::{Error, Result, Value, heap_bytes};
use std::borrow::Cow;
use std::ops::Bound::Unbounded;

pub(crate) enum List {
    Memory(Vec<Value>),
    /// The values on disk, and how they are found there.
    Held(Box<SpillTable>, Found),
}

pub(crate) enum Found {
    /// By value, those of a SELECT proven to give one type, with the forms among them as bits,
    /// NULL's the first.
    Keyed(u16),
    /// In the order they came, any other SELECT's, and how many.
    Came(i64),
}

/// Conservative planning allowance for streaming writes: accounts for three additional planning
/// representations beside the original `IN` list (collected values, key tuples, encoded keys).
/// Not a hard bound on live copies; preserves strict `>` against `PART_BYTES`.
const PLANNING_COPIES: u64 = 3;

impl List {
    pub(super) fn small(&self) -> &[Value] {
        match self {
            Self::Memory(values) => values,
            Self::Held(..) => unreachable!("only the list of an IN is held on disk"),
        }
    }

    /// Writes what was put on disk and not yet written, once the last value is in.
    pub(super) fn finish(&mut self) -> Result<()> {
        match self {
            Self::Held(list, _) => list.flush(),
            Self::Memory(_) => Ok(()),
        }
    }

    /// Adds `value`, charged to `held`. A list goes to `disk` the first time the session is
    /// short of memory (or, when `capped` for a streaming write, once planning copies would pass
    /// `PART_BYTES`), found by value there when its values are of `one` type; tried, `disk`
    /// is taken, and a move refused for the disk kept beside it.
    pub(super) fn push(
        &mut self,
        value: Value,
        ((disk, refused), one, capped): (
            &mut (Option<&StatementSpill>, Option<Error>),
            bool,
            &mut bool,
        ),
        held: &mut Lease,
    ) -> Result<()> {
        let values = match self {
            Self::Held(list, found) => return put((list, found), value, held),
            Self::Memory(values) => values,
        };
        // Check the cheap byte threshold first; if disk headroom is tight, clear `capped` once
        // so we do not sweep the folder on every subsequent value.
        let early =
            *capped && held.bytes().saturating_mul(1 + PLANNING_COPIES) > crate::store::PART_BYTES;
        let list = match disk.take_if(|disk| {
            let spill_early = if early {
                let ample = disk.ample_room();
                if !ample {
                    *capped = false;
                }
                ample
            } else {
                false
            };
            spill_early || should_spill(held, disk, heap_bytes(&value))
        }) {
            Some(disk) => opened(disk.table(held, (&[], "in_list")), refused)?,
            None => None,
        };
        let Some(mut list) = list else {
            held.room(values, usize::MAX)?;
            values.push(value);
            return Ok(());
        };
        // The list's memory is given back once its values have all moved out of it.
        let old = std::mem::take(values);
        let capacity = (old.capacity() * size_of::<Value>()) as u64;
        let mut found = if one { Found::Keyed(0) } else { Found::Came(0) };
        for old in old.into_iter().chain([value]) {
            put((&mut list, &mut found), old, held)?;
        }
        held.shrink(capacity);
        *self = Self::Held(Box::new(list), found);
        Ok(())
    }
}

/// Puts a value whose heap bytes `held` holds into the list on disk, under itself or after the
/// values before it, and gives them back.
fn put((list, found): (&mut SpillTable, &mut Found), value: Value, held: &mut Lease) -> Result<()> {
    let heap = heap_bytes(&value);
    let bytes = 2 * (heap + super::row_overhead(1)) + 64;
    let row = std::slice::from_ref(&value);
    match found {
        Found::Keyed(forms) => {
            // With a VECTOR that has NaN among them the values are compared one by one.
            *forms |= match has_nan(&value) {
                true => u16::MAX,
                false => 1 << form(&value),
            };
            list.put_new(row, row, bytes)?;
        }
        Found::Came(n) => {
            *n += 1;
            list.put(&[Value::Int64(*n)], row, bytes)?;
        }
    }
    held.shrink(heap);
    Ok(())
}

/// Whether a value is a VECTOR with NaN, which SQL calls equal to none, not even itself.
fn has_nan(value: &Value) -> bool {
    matches!(value, Value::Vector(numbers) if numbers.iter().any(|number| number.is_nan()))
}

/// Whether `left` is among the held values, as `among` answers over them in the order they
/// came: NULL at once for NULL; found with one lookup when the values are of one type and of
/// its form, as only equal values of one form compare equal and none refuses; else compared
/// with each. Values of one type are all compared alike, so their order changes no answer.
pub(super) fn member(
    (list, found): (&SpillTable, &Found),
    left: Cow<'_, Value>,
    negated: bool,
    expr: &[Expr],
    ctx: &EvalContext<'_>,
) -> Result<Value> {
    if *left == Value::Null {
        return Ok(Value::Null);
    }
    let (own, mut lease) = (1 << form(&left), ctx.kept.lease());
    let (mut hit, mut unknown) = (false, false);
    match found {
        Found::Keyed(forms) if forms & !(own | 1) == 0 && !has_nan(&left) => {
            (hit, unknown) = (list.has([&*left], &mut lease)?, forms & 1 != 0);
        }
        _ => list.scan(
            (Unbounded, Unbounded),
            &mut lease,
            &mut |entry, bytes, lease| {
                let item = std::iter::once(Ok((None, [Cow::Borrowed(&entry[0])])));
                let found = among(std::slice::from_ref(&left), item, false, expr, ctx);
                lease.shrink(bytes);
                match found? {
                    Value::Bool(true) => hit = true,
                    Value::Null => unknown = true,
                    _ => {}
                }
                Ok(!hit)
            },
        )?,
    }
    Ok(match (hit, unknown) {
        (true, _) => Value::Bool(!negated),
        (false, true) => Value::Null,
        (false, false) => Value::Bool(negated),
    })
}
