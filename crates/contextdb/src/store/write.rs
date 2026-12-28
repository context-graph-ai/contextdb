//! Creates the storage tables and writes change sets as storage transactions.

use redb::{ReadableDatabase, ReadableTable};

use super::disk::{
    BESIDE, BLOCKS, COMMIT, COUNTS, EVENT, INDEX, NEXT_PLACE, NUMBERS, PURGE_UNFINISHED, ROWS,
    SCHEMA, SCHEMA_COMMIT, SLICE, STORE_ID_HIGH, STORE_ID_LOW, VECTORS, VERSIONS, number, places,
    row_count_key, store_id,
};
use super::export::Walked::*;
use super::failure::Stored;
use super::keys::{self, stored};
use super::{
    Beside, ChangeSet, Locked, NOTE, Row, SavedCommit, TableId, drop, locked, maintained_count,
    record,
};
use crate::memory::PeakLease;
use crate::types::{Damage, Error, Result, TxId};

const NEXT_TABLE: u64 = 6 << 32;

/// Check the whole range first. On either an insertion or checkpoint failure, `free`
/// still points at the first slice not written.
pub(super) fn save_slices(
    beside: &mut redb::Table<'_, u64, &'static [u8]>,
    free: &mut u64,
    bytes: &[u8],
    write: &redb::WriteTransaction,
) -> Stored<u64> {
    let first = *free;
    let end = first
        .checked_add(bytes.len().div_ceil(SLICE) as u64)
        .ok_or(Damage::Record)?;
    for (place, slice) in (first..end).zip(bytes.chunks(SLICE)) {
        beside.insert_discard(place, slice)?;
        *free = place + 1;
        checkpoint(write)?;
    }
    Ok(first)
}

/// Writes pending freed-page lists without committing; the fork owns the threshold.
pub(super) fn checkpoint(write: &redb::WriteTransaction) -> Stored<()> {
    Ok(write.flush_freed_pages()?)
}

/// Removes the slices of a large value.
pub(super) fn remove_slices(
    beside: &mut redb::Table<'_, u64, &'static [u8]>,
    kept: &Beside,
    write: &redb::WriteTransaction,
) -> Stored<()> {
    for place in places(kept)? {
        beside.remove(place)?;
        checkpoint(write)?;
    }
    Ok(())
}

/// Frees the large values `before` held that `after` and the newest version of its stored `key`
/// do not, and marks the key's versions as dropped as of `commit`: from it they are gone to every
/// reader, and the removal loop frees what they hold. When `erasing`, the key's versions and
/// every value they hold go in this commit instead, so an erase leaves no copy to give back
/// later.
fn release(
    (versions, beside, marks): (
        &mut ByteTable<'_>,
        &mut redb::Table<'_, u64, &'static [u8]>,
        &mut ByteTable<'_>,
    ),
    key: &[u8],
    (before, after): (Row, &[Beside]),
    (commit, erasing): (u64, bool),
    cover: &mut PeakLease,
    write: &redb::WriteTransaction,
) -> Stored<bool> {
    let mut dropped = false;
    use redb::ReadableTableMetadata as _;
    let (mut held, mut gone) = (after.to_vec(), before.besides().collect::<Vec<_>>());
    if !versions.is_empty()? {
        let (from, to) = ([key, &[0; 8]].concat(), [key, &[0xFF; 8]].concat());
        let range = from.as_slice()..=to.as_slice();
        if erasing {
            let first = |versions: &ByteTable<'_>| -> Stored<_> {
                let first = versions.range(range.clone())?.next().transpose()?;
                Ok(first.map(|(at, record)| (at.value().to_vec(), record.value().to_vec())))
            };
            while let Some((at, record)) = first(versions)? {
                gone.extend(record::decode_record(&record, cover)?.besides());
                versions.remove(at.as_slice())?;
            }
        } else if let Some((_, newest)) = versions.range(range)?.next_back().transpose()? {
            held.extend(record::decode_record(newest.value(), cover)?.besides());
            dropped = true;
            let mark = drop::mark(drop::VERSIONS, key);
            marks.insert_discard(mark.as_slice(), &commit.to_le_bytes()[..])?;
        }
    }
    for kept in unheld(&gone, &held) {
        remove_slices(beside, kept, write)?;
    }
    Ok(dropped)
}

/// The large values `held` holds that `next`, its next holder, does not: they go with it.
pub(super) fn unheld<'a>(
    held: &'a [Beside],
    next: &'a [Beside],
) -> impl Iterator<Item = &'a Beside> {
    held.iter().filter(|kept| !next.contains(kept))
}

pub(super) type ByteTable<'a> = redb::Table<'a, &'static [u8], &'static [u8]>;

/// Creates the tables and assigns a store id on the first writable open.
pub(super) fn prepare(data: &redb::Database) -> Stored<()> {
    match data.begin_read()?.open_table(NUMBERS) {
        Ok(numbers) => return store_id(&numbers).map(|_| ()),
        Err(redb::TableError::TableDoesNotExist(_)) => {}
        Err(other) => return Err(other.into()),
    }
    let write = data.begin_write()?;
    write.open_table(ROWS)?;
    write.open_table(INDEX)?;
    write.open_table(BESIDE)?;
    write.open_table(COUNTS)?;
    write.open_table(SCHEMA)?;
    write.open_table(BLOCKS)?;
    write.open_table(VECTORS)?;
    write.open_table(VERSIONS)?;
    let (high, low) = crate::system::new_store_id().0.as_u64_pair();
    let mut numbers = write.open_table(NUMBERS)?;
    numbers.insert_discard(STORE_ID_HIGH, high)?;
    numbers.insert_discard(STORE_ID_LOW, low)?;
    drop(numbers);
    checkpoint(&write)?;
    write.commit()?;
    Ok(())
}

impl ChangeSet {
    pub(crate) fn set_purge_unfinished(&mut self, unfinished: bool) -> Result<()> {
        self.put_number(PURGE_UNFINISHED, u64::from(unfinished))
    }

    /// Takes a table identity, advancing its durable counter in the declaration's commit.
    pub(crate) fn take_table_number(&mut self) -> Result<TableId> {
        let next = match self.numbers.get(&NEXT_TABLE) {
            Some(next) => *next,
            None => self.base.number(NEXT_TABLE)?,
        };
        let id = u32::try_from(next).map_err(|_| Error::SchemaNumbersUsedUp)?;
        self.put_number(NEXT_TABLE, next + 1)?;
        Ok(TableId(id))
    }
}

/// How the storage library commits a transaction: `WriteTransaction::commit` or `commit_in_group`.
pub(super) type Commit =
    fn(redb::WriteTransaction) -> std::result::Result<redb::SyncedBy, redb::CommitError>;

/// Writes a change set as one transaction of the storage library, which `commit` ends. Returns
/// which commit puts it on the disk; its number is `ChangeSet::commit_number`.
pub(super) fn write(
    data: &redb::Database,
    changes: &mut ChangeSet,
    surplus: &std::sync::Mutex<Option<u64>>,
    cut_off_readers: impl FnOnce() -> Result<(Locked, u64)>,
    commit: Commit,
) -> Stored<redb::SyncedBy> {
    // The storage library has a commit option, `set_quick_repair`, that lets reopening after a
    // kill skip its repair. It is not used: with it every commit rewrites the library's whole
    // free-page table, about 133 KB for each GiB of file. So an open after a kill reads every
    // page in use, while an open after a clean close reads almost nothing.
    let mut write = match changes.data {
        Some(_) => changes.writing()?,
        None => begin(data, changes)?,
    };
    // The fewest free pages a commit since the window began left itself; none when one grew.
    let low = write.last_commit_low_mark()?.unwrap_or(0);
    let mut fewest = locked(surplus);
    *fewest = Some(fewest.map_or(low, |fewest| fewest.min(low)));
    drop(fewest);
    put(&write, changes)?;
    // A key whose last write removed its row from a table that keeps no removed row's
    // versions takes its versions with it, as it would have in one part.
    if changes.data.is_some() && changes.keeps.values().any(|removed| !removed) {
        let mut cover = changes.reserved.peak_lease();
        let (mut versions, mut beside) = (write.open_table(VERSIONS)?, write.open_table(BESIDE)?);
        let mut marks = write.open_table(VECTORS)?;
        let notes = write.open_table(super::through::NOTES)?;
        let erasing = (changes.commit_number().0, changes.erasing);
        for note in notes.range(&[NOTE, b'N'][..]..&[NOTE, b'O'][..])? {
            let (key, flag) = note?;
            if flag.value() == [super::through::ERASED] {
                let tables = (&mut versions, &mut beside, &mut marks);
                let gone = (Row::default(), &[][..]);
                changes.versions_dropped |=
                    release(tables, &key.value()[2..], gone, erasing, &mut cover, &write)?;
            }
        }
    }
    if changes.purging {
        remove_versions(&write, &mut changes.reserved.peak_lease())?;
    }
    write.delete_table(super::through::NOTES)?;
    if number(&write.open_table(NUMBERS)?, PURGE_UNFINISHED)? != 0 {
        write.reserve(128)?;
    }
    // Before it is saved: a reader ended for nothing reads again, a copy of an erased row stays.
    let purge = changes.purging.then(cut_off_readers).transpose()?;
    let synced_by = commit(write)?;
    changes.purged = purge.map(|(_, last)| last);
    Ok(synced_by)
}

/// Removes the versions a `PURGE` noted, those of earlier rows of keys in use, each with the large
/// values that the version after it does not hold. No row holds a value of a row before it.
fn remove_versions(write: &redb::WriteTransaction, cover: &mut PeakLease) -> Stored<()> {
    let (mut versions, mut beside) = (write.open_table(VERSIONS)?, write.open_table(BESIDE)?);
    let notes = write.open_table(super::through::NOTES)?;
    for note in notes.range(&[NOTE, b'E'][..]..&[NOTE, b'F'][..])? {
        let (key, _) = note?;
        let at = &key.value()[2..];
        let mut besides = |version: Option<redb::AccessGuard<'_, &[u8]>>| -> Stored<Vec<Beside>> {
            let version = version.map(|v| record::decode_record(v.value(), cover));
            Ok(version
                .transpose()?
                .into_iter()
                .flat_map(Row::besides)
                .collect())
        };
        let gone = besides(versions.remove(at)?)?;
        let end = [&at[..at.len() - 8], &[0xFF; 8]].concat();
        let next = versions.range(at..=end.as_slice())?.next().transpose()?;
        let held = besides(next.map(|(_, version)| version))?;
        for kept in unheld(&gone, &held) {
            remove_slices(&mut beside, kept, write)?;
        }
        checkpoint(write)?;
    }
    Ok(())
}

pub(super) fn begin(data: &redb::Database, changes: &ChangeSet) -> Stored<redb::WriteTransaction> {
    let mut write = data.begin_write()?;
    // Under a disk limit a write that fits in the pages earlier commits freed takes them.
    write.release_freed()?;
    {
        let mut numbers = write.open_table(NUMBERS)?;
        let newest = number(&numbers, COMMIT)?;
        let base = changes.base.tables.commit.0;
        if base != newest {
            return Err(Error::StagedOnOlderCommit.into());
        }
        let commit = changes.commit_number().0;
        if commit == u64::MAX {
            return Err(Damage::Record.into());
        }
        numbers.insert_discard(COMMIT, commit)?;
    }
    Ok(write)
}

/// A commit that rewrites the commit number with its own value: the storage library takes the
/// pages the last commit freed, and the number a user sees stays.
pub(super) fn release_freed(data: &redb::Database) -> Stored<SavedCommit> {
    let mut write = data.begin_write()?;
    write.release_freed()?;
    let mut numbers = write.open_table(NUMBERS)?;
    let newest = number(&numbers, COMMIT)?;
    numbers.insert_discard(COMMIT, newest)?;
    drop(numbers);
    write.commit()?;
    Ok(SavedCommit(TxId(newest)))
}

pub(super) fn put(write: &redb::WriteTransaction, changes: &mut ChangeSet) -> Stored<()> {
    put_derived(write, changes)?;
    let mut cover = changes.reserved.peak_lease();
    {
        let mut numbers = write.open_table(NUMBERS)?;
        let mut rows = write.open_table(ROWS)?;
        let mut beside = write.open_table(BESIDE)?;
        let mut index = write.open_table(INDEX)?;
        let mut versions = write.open_table(VERSIONS)?;
        let notes = changes.data.as_ref();
        let mut notes = notes
            .map(|_| write.open_table(super::through::NOTES))
            .transpose()?;
        let mut counts = write.open_table(COUNTS)?;
        let (mut blocks, mut vectors) = (write.open_table(BLOCKS)?, write.open_table(VECTORS)?);
        let first_free = number(&numbers, NEXT_PLACE)?;
        let mut free = first_free;
        let commit = changes.commit_number().0;
        for (table, staged) in &changes.rows {
            let keeps = changes.keeps.get(table).filter(|_| !changes.erasing);
            for (key, row) in staged {
                let key = stored(*table, &key.0);
                // Written through, each row leaves its key's note written (see `WRITTEN`); a
                // key taken but not yet written is written for the first time here.
                let again = match &mut notes {
                    Some(notes) => {
                        use super::through::{ERASED, REPLACED, WRITTEN};
                        let note = [&[NOTE, b'N'][..], &key].concat();
                        let erased = keeps == Some(&false) && row.values.is_none();
                        let state = [if erased { ERASED } else { WRITTEN }];
                        let was = notes.insert(note.as_slice(), &state[..])?;
                        let was = was.and_then(|was| was.value().first().copied());
                        // A key new to this part that an earlier one wrote had its row deleted.
                        let another = row.after_another || row.new_key && was.is_some();
                        if row.values.is_some() && (another || was == Some(REPLACED)) {
                            notes.insert_discard(note.as_slice(), &[REPLACED][..])?;
                        }
                        was.is_some()
                    }
                    None => false,
                };
                if notes.is_some() && !again {
                    changes.tally.entry(TableId(*table)).or_default().0 += 1;
                }
                let at = [key.as_slice(), &commit.to_be_bytes()].concat();
                let ends = row.values.is_none() || row.after_another;
                let mark = |versions: &mut ByteTable<'_>| -> Stored<()> {
                    let version = versions.get(at.as_slice())?;
                    if let Some(marked) = version.map(|v| record::version(v.value(), ends)) {
                        versions.insert_discard(at.as_slice(), marked.as_slice())?;
                    }
                    Ok(())
                };
                match rows.get(key.as_slice())? {
                    // The transaction's own earlier write: the first decided the version, so
                    // only the slices neither it nor the new row holds are given back.
                    Some(old) if again && keeps.is_some() => {
                        let old = record::decode_record(old.value(), &mut cover)?;
                        let version = versions.get(at.as_slice())?;
                        let version = version.map(|v| record::decode_record(v.value(), &mut cover));
                        let kept = version.transpose()?.into_iter().flat_map(Row::besides);
                        let kept: Vec<_> =
                            kept.chain(row.left.iter().map(|l| l.1.clone())).collect();
                        for gone in old.besides().filter(|slice| !kept.contains(slice)) {
                            remove_slices(&mut beside, &gone, write)?;
                        }
                        if ends {
                            mark(&mut versions)?;
                        }
                    }
                    // An earlier part took the row out, and it is put back: it did not end.
                    None if again && !ends && !row.new_key => mark(&mut versions)?,
                    Some(old)
                        if keeps.is_some_and(|removed| {
                            *removed || row.values.is_some() || notes.is_some()
                        }) =>
                    {
                        let version = record::version(old.value(), ends);
                        versions.insert_discard(at.as_slice(), version.as_slice())?;
                    }
                    // An erased key whose row was deleted earlier still has versions to release.
                    old if old.is_some() || changes.erasing => {
                        let (before, after) = match old {
                            Some(old) => (
                                record::decode_record(old.value(), &mut cover)?,
                                row.left
                                    .iter()
                                    .map(|left| left.1.clone())
                                    .collect::<Vec<_>>(),
                            ),
                            None => (Row::default(), Vec::new()),
                        };
                        let tables = (&mut versions, &mut beside, &mut vectors);
                        let erasing = (commit, changes.erasing);
                        changes.versions_dropped |=
                            release(tables, &key, (before, &after), erasing, &mut cover, write)?;
                    }
                    _ => {}
                }
                match &row.values {
                    Some(values) => {
                        let mut bytes = record::encode_row(
                            values,
                            &row.compact,
                            (row.written, &row.left),
                            &mut cover,
                            |mut large| -> Stored<u64> {
                                // The compressor's buffer is counted until the value is written.
                                let room = large.compress(&mut changes.reserved);
                                let first = free;
                                let saved = save_slices(&mut beside, &mut free, &large, write);
                                if saved.is_err() {
                                    changes.unwritten = large
                                        .remaining()
                                        .saturating_sub((free - first) * SLICE as u64);
                                }
                                changes.reserved.shrink(room);
                                saved
                            },
                        )?;
                        let room = record::pack(&mut bytes, &mut changes.reserved);
                        rows.insert_discard(key.as_slice(), bytes.as_slice())?;
                        changes.reserved.shrink(room);
                    }
                    None => drop(rows.remove(key.as_slice())?),
                }
                checkpoint(write)?;
            }
        }
        for (id, staged) in &changes.index {
            for (joined, entry) in staged {
                let key = stored(*id, &joined.0);
                match entry {
                    Some((length, cut)) => {
                        let number = |number: usize| {
                            let number = u32::try_from(number).expect("an index entry is short");
                            number.to_le_bytes()
                        };
                        let record = [number(*length), number(cut.unwrap_or(0))];
                        let record = &record.as_flattened()[..if cut.is_some() { 8 } else { 4 }];
                        index.insert_discard(key.as_slice(), record)?;
                    }
                    None => drop(index.remove(key.as_slice())?),
                }
                checkpoint(write)?;
            }
        }

        for (table, change) in &changes.row_counts {
            let before = number(&numbers, row_count_key(*table))?;
            let count = maintained_count::changed(before, *change)?;
            numbers.insert_discard(row_count_key(*table), count)?;
            checkpoint(write)?;
        }

        maintained_count::write(&changes.maintained_counts, &mut counts, write)?;

        // Last, so that a drop takes with it what the transaction staged under its number.
        let mut tables = [
            &mut rows,
            &mut index,
            &mut counts,
            &mut blocks,
            &mut vectors,
            &mut versions,
        ];
        drop::write(changes, &mut tables, &mut beside, &mut numbers, write)?;

        let mut schema = write.open_table(SCHEMA)?;
        for (name, record) in &changes.schema {
            match record {
                Some(record) => schema.insert_discard(name.as_str(), record.as_slice())?,
                None => drop(schema.remove(name.as_str())?),
            }
            checkpoint(write)?;
        }
        if !changes.schema.is_empty() && !changes.numbers.contains_key(&SCHEMA_COMMIT) {
            numbers.insert_discard(SCHEMA_COMMIT, commit)?;
        }

        if free != first_free {
            numbers.insert_discard(NEXT_PLACE, free)?;
        }
        for (kind, key, value) in &changes.copied {
            match kind {
                Rows => rows.insert_discard(key.as_slice(), value.as_slice())?,
                Counts => counts.insert_discard(key.as_slice(), value.as_slice())?,
                Events | DroppedRanges | Words => {
                    vectors.insert_discard(key.as_slice(), value.as_slice())?
                }
                Versions => versions.insert_discard(key.as_slice(), value.as_slice())?,
                Slices => drop(beside.insert(
                    u64::from_le_bytes(key.as_slice().try_into().expect("a slice place")),
                    value.as_slice(),
                )?),
                _ => unreachable!("only rows, counts, versions and slices need raw staging"),
            }
            checkpoint(write)?;
        }
    }
    checkpoint(write)?;
    Ok(())
}

pub(super) fn put_derived(write: &redb::WriteTransaction, changes: &mut ChangeSet) -> Stored<()> {
    use super::through::NOTES;
    let mut blocks = write.open_table(BLOCKS)?;
    let mut vectors = write.open_table(VECTORS)?;
    let mut beside = write.open_table(BESIDE)?;
    let mut numbers = write.open_table(NUMBERS)?;
    let first_free = number(&numbers, NEXT_PLACE)?;
    let mut free = first_free;
    let mut temp = match changes.data {
        Some(_) => vec![write.open_table(NOTES)?],
        None => Vec::new(),
    };
    for (key, value) in &changes.vectors {
        let header = if key.0[0] == EVENT {
            let slices = (&mut beside, &mut free);
            super::events::write_or_remove_body_slices(
                &mut vectors,
                slices,
                key,
                value.as_deref(),
                write,
                &mut changes.unwritten,
                &mut changes.reserved,
            )?
        } else {
            None
        };
        let table = match key.0[0] {
            NOTE => &mut temp[0],
            kind if keys::with_blocks(kind) => &mut blocks,
            _ => &mut vectors,
        };
        match header.as_deref().or(value.as_ref()) {
            Some(value) => table.insert_discard(key.0.as_slice(), value.as_slice())?,
            None => drop(table.remove(key.0.as_slice())?),
        }
        checkpoint(write)?;
    }
    super::events::delete_old_events_and_update_log_metadata(
        (&mut vectors, &mut beside),
        &mut numbers,
        changes,
        write,
    )?;
    checkpoint(write)?;
    for (at, number) in &changes.numbers {
        numbers.insert_discard(*at, *number)?;
        checkpoint(write)?;
    }
    if free != first_free {
        numbers.insert_discard(NEXT_PLACE, free)?;
    }
    Ok(())
}
