//! Maintained counts: one record for each group of a count, under the count's number and the
//! group's values as a key, holding how many rows the group has. A count that reaches zero has no
//! record.

use redb::{ReadableTable, Table};

use super::failure::Stored;
use super::keys::{Span, stored};
use super::{ChangeSet, CountId, Key, MaintainedCountIter, Read, Staged, Undo, overlay, staged_in};
use crate::types::{Damage, Result};

impl ChangeSet {
    /// Stages a change to one record of a maintained count.
    pub(crate) fn add_to_maintained_count(
        &mut self,
        count: CountId,
        key: Key,
        delta: i64,
    ) -> Result<()> {
        let bytes = self.counted(&key, 0)?;
        let counts = self.maintained_counts.entry(count.0).or_default();
        let before = counts.get(&key).copied();
        *counts.entry(key.clone()).or_default() += delta;
        self.remember((Undo::MaintainedCount(count.0, key, before), bytes))
    }
}

/// A stored count of rows after a transaction's change to it. One that would fall below zero was
/// wrong before.
pub(super) fn changed(stored: u64, change: i64) -> std::result::Result<u64, Damage> {
    stored.checked_add_signed(change).ok_or(Damage::CountShort)
}

/// A maintained count as its record holds it; `None` for a record that is not eight bytes.
pub(super) fn read(record: &[u8]) -> Option<u64> {
    Some(u64::from_le_bytes(record.try_into().ok()?))
}

/// The records of a maintained count inside a span with a transaction's staged changes added to
/// them, in key order; a count the changes bring to zero is left out.
pub(super) fn with_staged<'a>(
    changes: &'a ChangeSet,
    count: CountId,
    span: &Span,
) -> Result<MaintainedCountIter<'a>> {
    let stored = changes.base.tables.maintained_count_groups(count.0, span)?;
    let staged = staged_in(&changes.maintained_counts, count.0, span.clone(), false);
    let laid = |before: Option<u64>, change: &i64| {
        let count = changed(before.unwrap_or(0), *change).map_err(|e| changes.damaged(e))?;
        Ok(Some(count).filter(|&count| count != 0))
    };
    Ok(overlay(stored, staged, false, laid))
}

/// Writes a commit's changes to the maintained counts.
pub(super) fn write(
    staged: &Staged<i64>,
    counts: &mut Table<'_, &'static [u8], &'static [u8]>,
    write: &redb::WriteTransaction,
) -> Stored<()> {
    for (count, staged) in staged {
        for (key, change) in staged {
            let key = stored(*count, &key.0);
            let before = match counts.get(key.as_slice())? {
                Some(record) => read(record.value()).ok_or(Damage::Record)?,
                None => 0,
            };
            match changed(before, *change)? {
                0 => drop(counts.remove(key.as_slice())?),
                count => counts.insert_discard(key.as_slice(), count.to_le_bytes().as_slice())?,
            }
            super::write::checkpoint(write)?;
        }
    }
    Ok(())
}
