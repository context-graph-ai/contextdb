//! What the data file holds, how one committed moment of it is read, and how a commit is
//! written into it.
//!
//! Nine tables of the storage library hold everything. Rows and index entries are keyed by
//! the number of their table or index and then their key, so one table's rows are one run of
//! keys. A large value is cut into slices of 243 bytes, each under a place number of its own:
//! the slices of one value are under consecutive places, and its row says how many bytes there
//! are and which place is the first. The vector part's blocks have a table to themselves.
//! `VECTORS` is shared by vector metadata, saved events (`EVENT`, 13), sinks' places in the
//! log (`SINK_POS`, 14), schedules, and owed ranges, each under its own first byte. Kept counts
//! and versions have one table each. `NUMBERS` holds the store id and scalar counters: newest
//! commit, schema commit, next free place, settings, per-table row counts, vector counters, and
//! saved-event accounting (oldest event and total event bytes).

use crate::settings::{Declared, RESET, Setting, UNLIMITED};
use std::cell::Cell;
use std::io;
use std::ops::{Bound, Range};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use redb::{
    LentRange, OwnedRange, ReadOnlyTable, ReadTransaction, ReadableDatabase, ReadableTable,
    TableDefinition,
};

use super::failure::{Failed, Stored, failed, unsound};
use super::keys::{self, Span, stored};
use super::{
    Beside, ChangeSet, CountId, EntryIter, IndexId, Joined, KeptIter, Key, Keys, Read, Row,
    RowIter, TableId, UnitIter, View,
};
use super::{NOTE, counts, drop, locked, record, split};
use super::{VectorId, VectorNumber, VectorRecord};
use crate::memory::{Lease, PeakLease, Quota};
use crate::types::event::EventId;
use crate::types::{Error, MemoryLimit, Result, StoreId, TxId, Value};

/// Rows: table number and key, to the row as `record` writes it.
const ROWS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("rows");
/// Index entries: index number, entry and row key, to the length of the entry in four bytes
/// and, for an entry that holds a cut value, the place its first one's kept bytes end in four
/// more.
const INDEX: TableDefinition<&[u8], &[u8]> = TableDefinition::new("index");
/// Large values: place, to one slice of the record `record` stores for the value.
const BESIDE: TableDefinition<u64, &[u8]> = TableDefinition::new("beside");
/// Versions: a row's stored key and the commit that replaced it (eight bytes), to the old row.
const VERSIONS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("versions");
/// Kept counts: count number and the group's key, to the count in eight bytes.
const COUNTS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("counts");
/// Schema records by name, as `schema` wrote them.
const SCHEMA: TableDefinition<&str, &[u8]> = TableDefinition::new("schema");
/// The numbers the store keeps.
const NUMBERS: TableDefinition<u64, u64> = TableDefinition::new("numbers");
/// The vector part's blocks, under their keys as `keys::vector` writes them, and nothing else.
/// The storage library rewrites a whole leaf when any record in it changes, and it divides a
/// leaf by bytes, so a small record that shared a leaf with a block of 256 KiB would have the
/// block rewritten every time it changed.
const BLOCKS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("vector_blocks");
/// Vector metadata, events, sink positions, schedules and owed ranges, keyed by record kind.
const VECTORS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("vectors");
/// Where a record walk found a pair, in the walk's order: a table of the store, the vectors table
/// told apart by a key's first byte into its records, event records and owed marks, then what
/// an export copies after the walk.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Walked {
    Rows,
    Index,
    Counts,
    Blocks,
    Vectors,
    Events,
    Owed,
    Versions,
    Schema,
    Numbers,
    Slices,
}
use Walked::*;

pub(crate) const SCHEDULE: u8 = 11;
/// The first byte of a saved event, then its commit's number in eight bytes and its index in
/// four. Byte 12 is unused.
pub(crate) const EVENT: u8 = 13;
/// The first byte of a sink's place in the saved events and of its pending deliveries.
pub(crate) const SINK_POS: u8 = 14;
/// The first byte of the mark of an owed range: what `drop::VECTOR` and the kinds after it
/// name, then the number of what owes, to the commit or the end place that bounds it in eight
/// bytes and the key the next batch goes on after. Kinds 15 to 35 are free.
pub(crate) const OWED: u8 = 36;
/// The oldest saved event kept, as its commit's number and its index; and the bytes of the
/// events kept, 13 for each key and the stored value.
pub(super) const OLDEST_EVENT_COMMIT: u64 = 9 << 32;
pub(super) const OLDEST_EVENT_INDEX: u64 = 10 << 32;
pub(super) const EVENT_BYTES: u64 = 11 << 32;
/// Key of the high 64 bits of the store UUID in `NUMBERS`.
pub(super) const STORE_ID_HIGH: u64 = 12 << 32;
/// Key of the low 64 bits of the store UUID in `NUMBERS`.
pub(super) const STORE_ID_LOW: u64 = 13 << 32;

/// The bytes of one slice of a large value; the last slice of a value may be shorter. A leaf
/// of the storage library is 4 bytes and, for each slice, 8 of key, 4 of length and the slice,
/// so sixteen slices fill a page of 4 KiB: 4,084 of its 4,096 bytes.
const SLICE: usize = 243;

const COMMIT: u64 = 0;
const SCHEMA_COMMIT: u64 = 1;
const NEXT_PLACE: u64 = 2;
/// The settings are kept at the numbers from here on, in the order of `settings::SETTINGS`.
const FIRST_SETTING_KEY: u64 = 3;
const NEXT_TABLE: u64 = 6 << 32;
const PUBLICATION_OWED: u64 = 7 << 32;

/// Where a table's row count is kept among the numbers.
pub(super) fn count_of(table: u32) -> u64 {
    (1 << 32) | u64::from(table)
}

/// Where the setting in row `at` of `settings::SETTINGS` is kept among the numbers.
pub(super) fn setting_key(at: usize) -> u64 {
    FIRST_SETTING_KEY + at as u64
}

/// Whether `at` is one of the setting keys in `NUMBERS`.
pub(super) fn is_setting_key(at: u64) -> bool {
    (FIRST_SETTING_KEY..FIRST_SETTING_KEY + crate::settings::SETTINGS.len() as u64).contains(&at)
}

/// Where a number of the vector part is kept among the numbers.
pub(super) fn vector_number_at(number: VectorNumber) -> u64 {
    match number {
        VectorNumber::Partitions(column) => (2 << 32) | u64::from(column.0),
        VectorNumber::NextPartition(column) => (3 << 32) | u64::from(column.0),
        VectorNumber::Pending => 4 << 32,
    }
}

/// The places of the slices of a large value: its cell gives them, so nothing is read to
/// find them.
pub(super) fn places(kept: &Beside) -> Stored<Range<u64>> {
    let end = kept
        .place
        .checked_add(kept.bytes.div_ceil(SLICE as u64))
        .ok_or_else(unsound)?;
    Ok(kept.place..end)
}

/// Reserves slice places by advancing `free`. A failed insertion moves it back to that slice.
pub(super) fn save_slices(
    beside: &mut redb::Table<'_, u64, &'static [u8]>,
    free: &mut u64,
    bytes: &[u8],
    write: &redb::WriteTransaction,
) -> Stored<u64> {
    let first = *free;
    *free = first
        .checked_add(bytes.len().div_ceil(SLICE) as u64)
        .ok_or_else(unsound)?;
    for (place, slice) in (first..*free).zip(bytes.chunks(SLICE)) {
        beside.insert_discard(place, slice).inspect_err(|_| {
            *free = place;
        })?;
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

/// Frees the large values `before` held that `after` and the newest version of its stored
/// `key` do not, and owes the key's versions as of `commit`: from it they are gone to every
/// reader, and the removal loop frees what they hold. When `erasing`, the key's versions and
/// every value they hold go in this commit instead, so an erase leaves no copy to give back later.
pub(super) fn release(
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
) -> Stored<()> {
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
            let mark = drop::mark(drop::VERSIONS, key);
            marks.insert_discard(mark.as_slice(), &commit.to_le_bytes()[..])?;
        }
    }
    for kept in unheld(&gone, &held) {
        remove_slices(beside, kept, write)?;
    }
    Ok(())
}

/// The large values `held` holds that `next`, its next holder, does not: they go with it.
pub(super) fn unheld<'a>(
    held: &'a [Beside],
    next: &'a [Beside],
) -> impl Iterator<Item = &'a Beside> {
    held.iter().filter(|kept| !next.contains(kept))
}

pub(super) type ByteTable<'a> = redb::Table<'a, &'static [u8], &'static [u8]>;

/// The hint of a disk refusal when a live reader holds back freed pages.
pub(crate) const READERS: &str =
    "a reader on an older commit holds the freed space; end that reader or raise the disk limit";

pub(super) fn number(numbers: &impl ReadableTable<u64, u64>, key: u64) -> Stored<u64> {
    Ok(numbers.get(key)?.map_or(0, |number| number.value()))
}

/// The number a declared setting is stored as.
pub(super) fn stored_setting(declared: Declared) -> u64 {
    match declared {
        Declared::Default => RESET,
        Declared::Unlimited => UNLIMITED,
        Declared::Value(n) => n,
    }
}
/// The declaration a stored setting number, or none stored, stands for.
pub(super) fn declared(stored: Option<u64>) -> Declared {
    match stored {
        None | Some(RESET) => Declared::Default,
        Some(UNLIMITED) => Declared::Unlimited,
        Some(n) => Declared::Value(n),
    }
}

/// The stored setting: absent or `DEFAULT`, explicit `UNLIMITED`, or a number.
fn setting(numbers: &impl ReadableTable<u64, u64>, at: usize) -> Stored<Declared> {
    let value = declared(numbers.get(setting_key(at))?.map(|n| n.value()));
    crate::settings::stored(at, value).ok_or_else(unsound)
}

/// The memory limit explicitly remembered by the newest commit.
pub(super) fn remembered_limit(data: &impl ReadableDatabase) -> Stored<MemoryLimit> {
    let read = data.begin_read()?;
    let numbers = read.open_table(NUMBERS)?;
    Ok(setting(&numbers, Setting::MemoryLimit as usize)?.into())
}

/// Creates the tables and assigns a store id on the first writable open without one.
pub(super) fn prepare(data: &redb::Database) -> Stored<()> {
    match data.begin_read()?.open_table(NUMBERS) {
        Ok(n) if number(&n, STORE_ID_HIGH)? != 0 || number(&n, STORE_ID_LOW)? != 0 => return Ok(()),
        Ok(_) | Err(redb::TableError::TableDoesNotExist(_)) => {}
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

/// The store's tables opened read-only as of one commit, with that commit's number, the
/// folder, and the pin that keeps its pages from reuse.
pub(crate) struct CommittedTables {
    pub(super) physical: u64,
    rows: ReadOnlyTable<&'static [u8], &'static [u8]>,
    index: ReadOnlyTable<&'static [u8], &'static [u8]>,
    beside: ReadOnlyTable<u64, &'static [u8]>,
    counts: ReadOnlyTable<&'static [u8], &'static [u8]>,
    schema: ReadOnlyTable<&'static str, &'static [u8]>,
    numbers: ReadOnlyTable<u64, u64>,
    blocks: ReadOnlyTable<&'static [u8], &'static [u8]>,
    pub(super) vectors: ReadOnlyTable<&'static [u8], &'static [u8]>,
    versions: ReadOnlyTable<&'static [u8], &'static [u8]>,
    commit: TxId,
    pub(super) folder: Arc<Path>,
    /// The store folder held open, so `work/` and `room` are found in it wherever it moves.
    pub(super) dir: Arc<std::fs::File>,
    pub(super) backend: std::sync::Weak<dyn super::StorageBackend>,
    pub(super) _pin: Option<super::Pin>,
    _roots: Option<(Lease, Lease)>,
}

// A walk over a span: forward it lends each pair, backward it is the library's range
enum Walk {
    Forward(LentRange<'static, &'static [u8], &'static [u8]>),
    // Boxed: it is nearly three times a forward walk, and a walk is moved with each scan
    Back(Box<OwnedRange<&'static [u8], &'static [u8]>>),
}

pub(super) enum Tables<'a> {
    Read(&'a ReadTransaction, (Lease, Lease)),
    Write(&'a redb::WriteTransaction, &'a CommittedTables),
}
impl Tables<'_> {
    fn open_table<K: redb::Key + 'static, V: redb::Value + 'static>(
        &mut self,
        table: TableDefinition<K, V>,
    ) -> Stored<ReadOnlyTable<K, V>> {
        Ok(match self {
            Self::Read(read, (standing, roots)) => {
                let bytes = read.root_bytes(table)?;
                standing.grow(bytes).or_else(|_| roots.grow(bytes))?;
                read.open_table(table)?
            }
            Self::Write(write, _) => write.peek_table(table)?,
        })
    }
}

impl CommittedTables {
    pub(super) fn open(
        mut read: Tables<'_>,
        (folder, dir, backend): (
            Arc<Path>,
            Arc<std::fs::File>,
            std::sync::Weak<dyn super::StorageBackend>,
        ),
        pin: Option<super::Pin>,
    ) -> Stored<CommittedTables> {
        let numbers = read.open_table(NUMBERS)?;
        let (physical, commit) = match &read {
            Tables::Read(read, _) => (read.commit_id(), TxId(number(&numbers, COMMIT)?)),
            Tables::Write(_, first) => (first.physical, first.commit),
        };
        if commit.0 == u64::MAX {
            return Err(unsound());
        }
        Ok(CommittedTables {
            physical,
            rows: read.open_table(ROWS)?,
            index: read.open_table(INDEX)?,
            beside: read.open_table(BESIDE)?,
            counts: read.open_table(COUNTS)?,
            schema: read.open_table(SCHEMA)?,
            blocks: read.open_table(BLOCKS)?,
            vectors: read.open_table(VECTORS)?,
            versions: read.open_table(VERSIONS)?,
            commit,
            numbers,
            folder,
            dir,
            backend,
            _pin: pin,
            _roots: match read {
                Tables::Read(_, roots) => Some(roots),
                Tables::Write(..) => None,
            },
        })
    }

    /// The writer's process has met no I/O failure and no purge has cut this moment off.
    fn valid(&self) -> Result<()> {
        if (self._pin.as_ref()).is_some_and(|(_, maps, ..)| maps.2.io.get().is_some()) {
            return Err(failed(&self.folder, "read", redb::StorageError::PreviousIo));
        }
        if self
            ._pin
            .as_ref()
            .is_some_and(|(p, ..)| p.load(Ordering::Acquire))
        {
            Err(Error::AuthoritativeErasure)
        } else {
            Ok(())
        }
    }

    /// The records of one table, index or count inside a span, in key order or, `back`, the
    /// reverse, each read with `read` from its key and its value. Forward both are lent; the
    /// library lends no backward pair, so a key read backward is copied from its page.
    fn scan<T, F>(
        &self,
        table: &ReadOnlyTable<&'static [u8], &'static [u8]>,
        id: u32,
        (start, end): &Span,
        back: bool,
        mut read: F,
    ) -> Result<impl Iterator<Item = Result<T>> + use<T, F>>
    where
        F: FnMut(&[u8], &[u8]) -> Stored<T>,
    {
        let folder = self.folder.clone();
        let (start, end) = (stored(id, start), stored(id, end));
        let span = start.as_slice()..end.as_slice();
        let mut walk = match back {
            false => table.lent_range(span).map(Walk::Forward),
            true => table
                .range_owned(span)
                .map(|range| Walk::Back(Box::new(range))),
        }
        .map_err(|error| failed(&folder, "read", error))?;
        Ok(std::iter::from_fn(move || {
            let mut take = |key: &[u8], record: &[u8]| {
                let key = key
                    .get(4..)
                    .ok_or_else(|| failed(&folder, "read", unsound()))?;
                read(key, record).map_err(|e| failed(&folder, "read", e))
            };
            let failed = |error| failed(&folder, "read", error);
            Some(match &mut walk {
                Walk::Back(range) => {
                    let (key, record) = match range.next_back()? {
                        Ok(pair) => pair,
                        Err(error) => return Some(Err(failed(error))),
                    };
                    take(key.value(), record.value())
                }
                Walk::Forward(range) => {
                    let entry = range.next_lent().map_err(failed);
                    entry
                        .transpose()?
                        .and_then(|(key, record)| take(key, record))
                }
            })
        }))
    }

    /// The rows of a table inside a span.
    pub(super) fn rows<'a>(
        &self,
        table: u32,
        span: &Span,
        back: bool,
        cover: &'a mut PeakLease,
    ) -> Result<impl Iterator<Item = Result<(Key, Row)>> + use<'a>> {
        self.scan(&self.rows, table, span, back, move |key, row| {
            if key.len() > super::KEY_LIMIT {
                return Err(unsound());
            }
            let row = record::decode_record(row, cover)?;
            Ok((Key(key.to_vec()), row))
        })
    }

    pub(super) fn row_keys(
        &self,
        table: u32,
        span: &Span,
    ) -> Result<impl Iterator<Item = Result<(Key, ())>> + use<>> {
        self.scan(&self.rows, table, span, false, |key, _| {
            if key.len() > super::KEY_LIMIT {
                return Err(unsound());
            }
            Ok((Key(key.to_vec()), ()))
        })
    }

    /// The entries of an index inside a span, each still joined to the key of its row, with
    /// the length of the entry and the place its first cut value's kept bytes end. A record
    /// of another size than four or eight bytes, an entry longer than its key and a place past
    /// the entry are damage.
    pub(super) fn joined(
        &self,
        index: u32,
        span: &Span,
        back: bool,
    ) -> Result<impl Iterator<Item = Result<(Key, Joined)>> + use<>> {
        self.scan(&self.index, index, span, back, move |joined, record| {
            let entry = entry_of(joined, record)
                .filter(|(n, _)| *n <= super::KEY_LIMIT && joined.len() - n <= super::KEY_LIMIT)
                .ok_or_else(unsound)?;
            Ok((Key(joined.to_vec()), entry))
        })
    }

    /// The records of a kept count inside a span. One that is not eight bytes is damage.
    pub(super) fn kept(
        &self,
        count: u32,
        span: &Span,
    ) -> Result<impl Iterator<Item = Result<(Key, u64)>> + use<>> {
        self.scan(&self.counts, count, span, false, move |key, record| {
            let count = counts::read(record).ok_or_else(unsound)?;
            Ok((Key(key.to_vec()), count))
        })
    }

    fn row(&self, table: u32, key: &Key, cover: &mut PeakLease) -> Stored<Option<Row>> {
        let row = self.rows.get(stored(table, &key.0).as_slice())?;
        let row = row.map(|row| record::decode_record(row.value(), cover));
        row.transpose()
    }

    /// Tells of a record that is not what was stored: damage, told as a failed check of the
    /// storage library is.
    fn damaged(&self, reason: &str) -> Error {
        let reason = redb::Error::Corrupted(reason.to_owned());
        failed(&self.folder, "read", reason)
    }
}

/// What an index record holds beside its entry: see [`CommittedTables::joined`].
fn entry_of(joined: &[u8], record: &[u8]) -> Option<Joined> {
    let number = |at: usize| Some(u32::from_le_bytes(*record.get(at..)?.first_chunk()?) as usize);
    let length = number(0)?;
    let cut = match record.len() {
        4 => None,
        8 => Some(number(4)?),
        _ => return None,
    };
    (length <= joined.len() && cut.is_none_or(|cut| cut <= length)).then_some((length, cut))
}

impl Read for View {
    fn committed(&self) -> &View {
        self
    }
    fn setting(&self, at: usize) -> Result<Declared> {
        self.told(setting(&self.tables.numbers, at))
    }
    fn valid(&self) -> Result<()> {
        self.tables.valid()?;
        let Some(hold) = &self.hold else {
            // A writer's own view, or the store's lock held shared: nothing a purge revokes.
            return Ok(());
        };
        match hold.valid() {
            Ok(true) => Ok(()),
            Ok(false) => Err(Error::AuthoritativeErasure),
            Err(error) => Err(failed(self.folder(), "read", error)),
        }
    }
    fn commit(&self) -> TxId {
        self.tables.commit
    }

    fn row(&self, table: TableId, key: &Key, cover: &mut PeakLease) -> Result<Option<Row>> {
        let row = self.told(self.tables.row(table.0, key, cover))?;
        self.tally(u64::from(row.is_some()));
        Ok(row)
    }

    fn rows<'a>(
        &'a self,
        table: TableId,
        from: Bound<&Key>,
        to: Bound<&Key>,
        back: bool,
        cover: &'a mut PeakLease,
    ) -> Result<RowIter<'a>> {
        let span = keys::span(from, to);
        let rows = self.tables.rows(table.0, &span, back, cover)?;
        Ok(Box::new(
            rows.inspect(|row| self.tally(u64::from(row.is_ok()))),
        ))
    }

    fn counted(&self, of: Keys, from: Bound<&Key>, to: Bound<&Key>) -> Result<UnitIter<'_>> {
        let (moment, span) = (&*self.tables, keys::span(from, to));
        let (records, id, index) = match of {
            Keys::Table(table) => (&moment.rows, table.0, false),
            Keys::Index(index) => (&moment.index, index.0, true),
        };
        let sound = move |k: &[u8], r: &[u8]| {
            (if index {
                entry_of(k, r)
                    .is_some_and(|(n, _)| n <= super::KEY_LIMIT && k.len() - n <= super::KEY_LIMIT)
            } else {
                k.len() <= super::KEY_LIMIT
            })
            .then_some(())
            .ok_or_else(unsound)
        };
        let found = moment.scan(records, id, &span, false, sound)?;
        Ok(Box::new(found.map(|found| found.map(drop))))
    }

    fn index(
        &self,
        index: IndexId,
        from: Bound<&Key>,
        to: Bound<&Key>,
        back: bool,
    ) -> Result<EntryIter<'_>> {
        let joined = self.tables.joined(index.0, &keys::span(from, to), back)?;
        Ok(Box::new(joined.map(split)))
    }

    fn kept(&self, count: CountId, from: Bound<&Key>, to: Bound<&Key>) -> Result<KeptIter<'_>> {
        let kept = self.tables.kept(count.0, &keys::span(from, to))?;
        Ok(Box::new(kept))
    }

    fn kept_one(&self, count: CountId, key: &Key) -> Result<u64> {
        let found = || -> Stored<u64> {
            let record = self.tables.counts.get(stored(count.0, &key.0).as_slice())?;
            record.map_or(Ok(0), |record| {
                counts::read(record.value()).ok_or_else(unsound)
            })
        };
        found().map_err(|error| failed(self.folder(), "read", error))
    }

    fn count(&self, table: TableId) -> Result<u64> {
        self.number(count_of(table.0))
    }

    fn load(&self, beside: &Beside, lease: &mut Lease) -> Result<Value> {
        let held = lease.bytes();
        let loaded = self.kept_beside(beside, lease);
        if loaded.is_err() {
            // A load that made no value holds nothing: what it grew is given back.
            lease.shrink(lease.bytes() - held);
        }
        loaded
    }

    fn staged(&self, _table: TableId, _each: &mut dyn FnMut(&Key) -> Result<bool>) -> Result<()> {
        Ok(())
    }

    fn vectors(
        &self,
        from: VectorRecord<'_>,
        each: &mut dyn FnMut(VectorRecord<'_>, &[u8]) -> Result<bool>,
    ) -> Result<()> {
        let moment = &*self.tables;
        // Every key of a kind begins with the kind's byte, so the kind ends before the next.
        let start = keys::vector(from);
        let end = [start[0] + 1];
        let table = if keys::with_blocks(start[0]) {
            &moment.blocks
        } else {
            &moment.vectors
        };
        let read = |error| self.mark(failed(&moment.folder, "read", error));
        let records = table.range(start.as_slice()..end.as_slice());
        let mut records = records.map_err(read)?;
        let mut key = Key(Vec::new());
        // The key and the value are lent by the storage library until the walk moves on.
        while let Some((stored, value)) = records.next_lent().map_err(read)? {
            let record = keys::vector_of(stored, &mut key).ok_or_else(unsound);
            if !each(self.told(record).map_err(|e| self.mark(e))?, value)? {
                break;
            }
        }
        Ok(())
    }

    fn vector_number(&self, number: VectorNumber) -> Result<u64> {
        self.number(vector_number_at(number))
    }

    fn damaged(&self, reason: &str) -> Error {
        self.mark(self.tables.damaged(reason))
    }
}
thread_local!(static READING: Cell<Option<(VectorId, u32)>> = const { Cell::new(None) });

/// Marks the vector group this thread reads, so damage met there names it.
pub(crate) fn reading(at: Option<(VectorId, u32)>) {
    READING.set(at);
}

/// Decoded records and their original key/value byte lengths, lent to store inspection.
pub(crate) enum Record<'a> {
    Row(TableId, Row, u64),
    Index(IndexId, Key, Joined),
    Count(CountId),
    Version(TableId, Row),
    Sink(&'a [u8], &'a [u8]),
    Schedule(&'a str, u64),
    Event(EventId, &'a [u8]),
    Vector(VectorId, bool, VectorRecord<'a>, &'a [u8]),
}

impl View {
    /// Reserves first, then gathers a large value or an event's body with one slice range.
    pub(super) fn gather(&self, kept: &Beside, lease: &mut Lease) -> Result<Vec<u8>> {
        let m = &*self.tables;
        let places = self.told(places(kept))?;
        if places.end > self.number(NEXT_PLACE)? || kept.bytes > isize::MAX as u64 {
            return Err(m.damaged("a large value's address or length is outside the store"));
        }
        lease.grow(kept.bytes)?;
        let mut stored = Vec::with_capacity(kept.bytes as usize);
        let slices = m.beside.range(places);
        for slice in slices.map_err(|error| failed(&m.folder, "read", error))? {
            let (_, slice) = slice.map_err(|error| failed(&m.folder, "read", error))?;
            stored.extend_from_slice(slice.value());
        }
        if stored.len() as u64 != kept.bytes {
            return Err(m.damaged("a large value's slices are not the bytes its row records"));
        }
        Ok(stored)
    }
    fn kept_beside(&self, kept: &Beside, lease: &mut Lease) -> Result<Value> {
        let stored = self.gather(kept, lease)?;
        // A record its own bytes do not support is damage.
        let loaded = record::load(stored, lease)?;
        loaded.map_err(|reason| self.tables.damaged(reason))
    }

    /// `read`, once this view's moment and its own protection still hold: every read of a
    /// view is checked this way, so none bypasses the protection.
    pub(super) fn told<T, E: Into<Failed>>(&self, read: std::result::Result<T, E>) -> Result<T> {
        self.valid()?;
        read.map_err(|error| failed(self.folder(), "read", error))
    }

    /// One of the numbers the store keeps; zero when it was never put.
    pub(crate) fn number(&self, at: u64) -> Result<u64> {
        self.told(number(&self.tables.numbers, at))
    }

    #[must_use = "the store identity or its read failure must be handled"]
    pub(crate) fn store_id(&self) -> Result<StoreId> {
        let high = self.number(STORE_ID_HIGH)?;
        let low = self.number(STORE_ID_LOW)?;
        Ok(StoreId(crate::Uuid::from_u64_pair(high, low)))
    }

    /// `Hold::stamp` on a cursor's own reader file.
    pub(crate) fn stamp(&self, stamp: super::Stamp) -> Result<bool> {
        let Some(hold) = &self.hold else {
            return Ok(true);
        };
        hold.stamp(stamp)
            .map_err(|e| failed(self.folder(), "read", e))
    }

    pub(crate) fn versions<'a>(
        &self,
        table: TableId,
        key: &Key,
        cover: &'a mut PeakLease,
    ) -> Result<impl Iterator<Item = Result<(TxId, Row)>> + use<'a>> {
        let span = (
            [&key.0[..], &[0; 8]].concat(),
            [&key.0[..], &[0xFF; 9]].concat(),
        );
        let m = &*self.tables;
        // A version at or below an owed mark of its table or its key is gone to every reader.
        let gone = self.retired(&table.0.to_be_bytes(), &stored(table.0, &key.0))?;
        let gone = gone.unwrap_or(0);
        let read = m.scan(&m.versions, table.0, &span, true, |key, row| {
            let commit = key
                .get(key.len().saturating_sub(8)..)
                .and_then(|c| c.try_into().ok());
            let commit = TxId(u64::from_be_bytes(commit.ok_or_else(unsound)?));
            Ok((commit, record::decode_record(row, cover)?))
        })?;
        Ok(read.filter(move |v| v.as_ref().map_or(true, |(commit, _)| commit.0 > gone)))
    }

    pub(crate) fn versioned(
        &self,
        table: TableId,
    ) -> Result<impl Iterator<Item = Result<Key>> + use<>> {
        let m = &*self.tables;
        let all = keys::span(Bound::Unbounded, Bound::Unbounded);
        m.scan(&m.versions, table.0, &all, false, |key, _| {
            let length = key.len().checked_sub(8).ok_or_else(unsound)?;
            Ok(Key(key[..length].to_vec()))
        })
    }

    /// The bound of the owed range `source` names at `named`, when one is marked.
    pub(crate) fn owed(&self, source: u8, named: &[u8]) -> Result<Option<u64>> {
        let key = drop::mark(source, named);
        let bound = || -> Stored<_> {
            let mark = self.tables.vectors.get(key.as_slice())?;
            mark.map(|value| Ok(drop::read_mark(&key, value.value())?.bound))
                .transpose()
        };
        self.told(bound())
    }

    /// The commit at and below which a version of the stored row `key` of `table` is owed: its
    /// table's mark or its key's, whichever is higher.
    fn retired(&self, table: &[u8], key: &[u8]) -> Result<Option<u64>> {
        let owed = |named| self.owed(drop::VERSIONS, named);
        Ok(owed(table)?.max(owed(key)?))
    }

    /// `error`; when it is damage met by the writer's process, [`READING`] is marked.
    fn mark(&self, error: Error) -> Error {
        match (READING.take(), &error, &self.tables._pin) {
            (Some(at), Error::StoreCorrupted { .. }, Some((.., marks))) => locked(marks).insert(at),
            _ => false,
        };
        error
    }
    /// True when the writer's process met damage in the IVF `number` of `vector`.
    pub(crate) fn marked(&self, vector: VectorId, number: u32) -> bool {
        matches!(&self.tables._pin, Some((.., marks)) if locked(marks).contains(&(vector, number)))
    }
    pub(crate) fn folder(&self) -> &Path {
        &self.tables.folder
    }
    pub(crate) fn page_slack(&self) -> Result<f64> {
        use redb::ReadableTableMetadata as _;
        let m = &self.tables;
        let a = [
            m.rows.stats(),
            m.index.stats(),
            m.beside.stats(),
            m.versions.stats(),
        ];
        let b = [m.counts.stats(), m.schema.stats(), m.numbers.stats()];
        let c = [m.blocks.stats(), m.vectors.stats()];
        let (mut held, mut slack) = (0, 0);
        for found in a.into_iter().chain(b).chain(c) {
            let found = self.told(found)?;
            held += found.stored_bytes() + found.metadata_bytes();
            slack += found.fragmented_bytes();
        }
        Ok(slack as f64 / (held + slack).max(1) as f64)
    }
    /// The folder's `space` file, read through the folder this view opened.
    pub(crate) fn space(&self) -> super::Space {
        super::Space::read(&self.tables.dir)
    }
    /// The bytes of `data`, from the active backend when held, else read through this view's folder.
    pub(crate) fn file_bytes(&self) -> Result<u64> {
        if let Some(backend) = self.tables.backend.upgrade() {
            return backend.len().map_err(|e| failed(self.folder(), "read", e));
        }
        let (dir, read) = (&self.tables.dir, crate::system::Opening::Read);
        let data = crate::system::open_in(dir, "data".as_ref(), read, false);
        let bytes = data.and_then(|data| Ok(data.metadata()?.len()));
        bytes.map_err(|e| failed(self.folder(), "read", e))
    }
    /// The bytes the store folder holds, measured: `data` and every store in `work/`.
    pub(crate) fn folder_bytes(&self) -> Result<u64> {
        use super::perishable::{Sweep, sweep};
        let work = sweep(&self.tables.dir, None, Sweep::Measure);
        Ok(self.file_bytes()? + work.map_err(|e| failed(self.folder(), "read", e))?)
    }
    pub(crate) fn free_bytes(&self) -> Result<u64> {
        // The disk `data` is on, which is another than the folder's when `data` is a link.
        let data = crate::system::open_in(
            &self.tables.dir,
            "data".as_ref(),
            crate::system::Opening::Read,
            false,
        );
        let free = data.and_then(|data| crate::system::free_bytes(&data));
        free.map_err(|e| failed(self.folder(), "read", e))
    }
    pub(crate) fn same_row(
        &self,
        other: &View,
        table: TableId,
        key: &Key,
        quota: &Quota,
        eq: impl Fn(&Value, &Value) -> bool,
    ) -> Result<bool> {
        let stored = super::keys::stored(table.0, key.as_bytes());
        let a = self.told(self.tables.rows.get(stored.as_slice()))?;
        let b = other.told(other.tables.rows.get(stored.as_slice()))?;
        if a.as_ref().map(|v| v.value()) == b.as_ref().map(|v| v.value()) {
            return Ok(true);
        }
        let (Some(a), Some(b)) = (a, b) else {
            return Ok(false);
        };
        let mut cover = quota.peak_lease("compare row")?;
        let a = self.told(record::decode_record(a.value(), &mut cover))?;
        let mut second = quota.peak_lease("compare row")?;
        let b = other.told(record::decode_record(b.value(), &mut second))?;
        Ok(a.written == b.written
            && a.cells.len() == b.cells.len()
            && a.cells.iter().zip(&b.cells).all(|(a, b)| match (a, b) {
                (super::Cell::Here(a), super::Cell::Here(b)) => eq(a, b),
                _ => a == b,
            }))
    }

    /// Visits every physical record, decoding its store-owned framing exactly once.
    pub(crate) fn records(
        &self,
        quota: &Quota,
        mut f: impl FnMut(Record<'_>, u64) -> Result<()>,
    ) -> Result<()> {
        let mut cover = quota.peak_lease("verify row")?;
        let m = &*self.tables;
        let mut lent = Key(Vec::new());
        self.pairs(|kind, key, value| {
            let bytes = (key.len() + value.len()) as u64;
            match kind {
                Owed => {
                    let mark = self.told(drop::read_mark(key, value))?;
                    if mark.source == drop::SLICES && mark.bound > self.number(NEXT_PLACE)? {
                        return Err(self.damaged("owed slices exceed allocated places"));
                    }
                    return Ok(());
                }
                Events => return f(self.runtime_record(key, value)?, bytes),
                _ => {}
            }
            // A record under an owed range is no table's and is passed by.
            let vector = matches!(kind, Blocks | Vectors);
            let at = usize::from(vector);
            let id = key
                .get(at..)
                .and_then(<[u8]>::first_chunk::<4>)
                .ok_or_else(|| m.damaged("a record key lacks its owner"))?;
            let source = match kind {
                Index => drop::INDEX,
                Counts => drop::KEPT,
                Blocks | Vectors => drop::VECTOR,
                _ => drop::ROWS,
            };
            let (row, commit) = key.split_at(key.len().saturating_sub(8));
            let commit = commit.try_into().map_or(0, u64::from_be_bytes);
            if self.owed(source, id)?.is_some()
                || kind == Versions && self.retired(id, row)?.is_some_and(|gone| commit <= gone)
            {
                return Ok(());
            }
            if vector {
                let record = keys::vector_of(key, &mut lent)
                    .ok_or_else(|| m.damaged("an invalid vector record key"))?;
                if keys::vector(record) != key || keys::with_blocks(key[0]) != (kind == Blocks) {
                    return Err(m.damaged("a vector record is under the wrong key"));
                }
                let id = VectorId(u32::from_be_bytes(*id));
                f(Record::Vector(id, kind == Blocks, record, value), bytes)?;
                return Ok(());
            }
            let id = u32::from_be_bytes(*id);
            let key = Key(key[4..].to_vec());
            let record = match kind {
                Rows => {
                    let row = self.told(record::decode_record(value, &mut cover))?;
                    let large = row
                        .cells
                        .iter()
                        .filter_map(|c| match c {
                            super::Cell::Beside(b) => {
                                Some(b.bytes.saturating_add(8 * b.bytes.div_ceil(SLICE as u64)))
                            }
                            _ => None,
                        })
                        .fold(0, u64::saturating_add);
                    Record::Row(TableId(id), row, large)
                }
                Index => {
                    let joined = self.told(entry_of(&key.0, value).ok_or_else(unsound))?;
                    Record::Index(IndexId(id), key, joined)
                }
                Versions => Record::Version(
                    TableId(id),
                    self.told(record::decode_record(value, &mut cover))?,
                ),
                _ => {
                    self.told(counts::read(value).ok_or_else(unsound))?;
                    Record::Count(CountId(id))
                }
            };
            f(record, bytes)
        })
    }

    /// The lent byte-table walk shared by inspection and record copying.
    fn pairs(&self, mut each: impl FnMut(Walked, &[u8], &[u8]) -> Result<()>) -> Result<()> {
        let m = &*self.tables;
        let tables = [Rows, Index, Counts, Blocks, Vectors, Versions];
        let at = [
            &m.rows,
            &m.index,
            &m.counts,
            &m.blocks,
            &m.vectors,
            &m.versions,
        ];
        for (kind, table) in tables.into_iter().zip(at) {
            let mut records = self.told(table.range(..))?;
            while let Some((key, value)) = self.told(records.next_lent())? {
                let kind = match (kind, key.first()) {
                    (Vectors, Some(&OWED)) => Owed,
                    (Vectors, Some(&(SCHEDULE | EVENT | SINK_POS))) => Events,
                    _ => kind,
                };
                each(kind, key, value)?;
            }
        }
        Ok(())
    }

    /// Preserves physical framing while using the existing staging methods and writer.
    pub(super) fn copy_to(
        &self,
        dest: &super::Store,
        quota: &super::Quota,
        id: StoreId,
    ) -> Result<u64> {
        let m = &*self.tables;
        let mut changes = ChangeSet::new(dest.view()?, quota)?;
        let mut records = 0;
        let mut key = Key(Vec::new());
        let mut stage = |kind, k: &[u8], v: &[u8]| -> Result<()> {
            if changes.reserved.bytes() >= super::PART_BYTES {
                let batch = std::mem::replace(&mut changes, ChangeSet::new(dest.view()?, quota)?);
                dest.commit(batch)?;
                changes.rebase(dest.view()?);
            }
            let held = quota.lease((128 + 2 * k.len() + v.len()) as u64, "export")?;
            match kind {
                Index => {
                    let id = IndexId(u32::from_be_bytes(
                        *k.first_chunk()
                            .ok_or_else(|| m.damaged("an invalid index key"))?,
                    ));
                    let joined = &k[4..];
                    let (length, cut) = self.told(entry_of(joined, v).ok_or_else(unsound))?;
                    changes.put_index(
                        id,
                        super::Entry {
                            key: Key(joined[..length].to_vec()),
                            cut,
                        },
                        Key(joined[length..].to_vec()),
                    )?;
                }
                Blocks | Vectors => {
                    let record = self.told(keys::vector_of(k, &mut key).ok_or_else(unsound))?;
                    changes.put_vector(record, v.to_vec())?;
                }
                Schema => changes.put_schema(
                    self.told(std::str::from_utf8(k).map_err(|_| unsound()))?,
                    v.to_vec(),
                )?,
                Numbers => changes.put_number(
                    u64::from_le_bytes(k.try_into().expect("a number key")),
                    u64::from_le_bytes(v.try_into().expect("a number value")),
                )?,
                _ => {
                    changes.reserved.grow(held.bytes())?;
                    changes.copied.push((kind, k.to_vec(), v.to_vec()));
                }
            }
            records += 1;
            Ok(())
        };
        self.pairs(&mut stage)?;
        let mut beside = self.told(m.beside.range(..))?;
        while let Some((k, v)) = self.told(beside.next_lent())? {
            stage(Slices, &k.to_le_bytes(), v)?;
        }
        let mut schema = self.told(m.schema.range(..))?;
        while let Some((k, v)) = self.told(schema.next_lent())? {
            stage(Schema, k.as_bytes(), v)?;
        }
        for number in self.told(m.numbers.range(..))? {
            let (k, v) = self.told(number)?;
            if !matches!(k.value(), COMMIT | STORE_ID_HIGH | STORE_ID_LOW) {
                stage(Numbers, &k.value().to_le_bytes(), &v.value().to_le_bytes())?;
            }
        }
        stage(Numbers, &COMMIT.to_le_bytes(), &m.commit.0.to_le_bytes())?;
        changes.put_store_id(id)?;
        dest.commit(changes)?;
        Ok(records + 2)
    }

    pub(crate) fn publication_owed(&self) -> Result<bool> {
        self.number(PUBLICATION_OWED).map(|n| n != 0)
    }

    pub(crate) fn runtime_record<'a>(&self, key: &'a [u8], value: &'a [u8]) -> Result<Record<'a>> {
        if key.first() == Some(&SINK_POS) {
            return Ok(Record::Sink(key, value));
        }
        if key.first() == Some(&EVENT) {
            let id = super::events::event_id(key);
            let id = id.ok_or_else(|| self.damaged("an invalid event key"))?;
            return Ok(Record::Event(id, value));
        }
        let bad = || self.damaged("an invalid schedule cursor");
        let name = key
            .strip_prefix(&[SCHEDULE])
            .and_then(|b| std::str::from_utf8(b).ok())
            .filter(|n| !n.is_empty())
            .ok_or_else(bad)?;
        let due = u64::from_le_bytes(value.try_into().map_err(|_| bad())?);
        Ok(Record::Schedule(name, due))
    }

    /// Whether an owed range still has its mark.
    pub(crate) fn any_owed(&self) -> Result<bool> {
        let mut marks = self.told(self.tables.vectors.range(&[OWED][..]..&[OWED + 1][..]))?;
        let Some((key, value)) = self.told(marks.next_lent())? else {
            return Ok(false);
        };
        self.told(drop::read_mark(key, value))?;
        Ok(true)
    }

    /// Lends the records of `VECTORS` in `range`, such as saved events, sinks' records and
    /// schedules, without cloning their bytes.
    pub(crate) fn runtime_records(
        &self,
        range: (Bound<&[u8]>, Bound<&[u8]>),
        each: &mut impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        let m = &*self.tables;
        let mut records = self.told(m.vectors.range(range))?;
        while let Some((key, value)) = self.told(records.next_lent())? {
            if !each(key, value)? {
                break;
            }
        }
        Ok(())
    }

    /// Lends each stored declaration until its callback returns.
    pub(crate) fn each_schema(&self, mut f: impl FnMut(&[u8]) -> Result<()>) -> Result<()> {
        for entry in self.told(self.tables.schema.iter())? {
            let entry = self.told(entry)?;
            f(entry.1.value())?;
        }
        Ok(())
    }

    /// The commit that last changed a schema record. A loaded catalog stays good while this
    /// does not move.
    pub(crate) fn schema_commit(&self) -> Result<TxId> {
        self.number(SCHEMA_COMMIT).map(TxId)
    }
}

impl ChangeSet {
    pub(crate) fn mark_publication(&mut self, owed: bool) -> Result<()> {
        self.put_number(PUBLICATION_OWED, u64::from(owed))
    }

    /// Takes a table identity, advancing its durable counter in the declaration's commit.
    pub(crate) fn take_table_number(&mut self) -> Result<TableId> {
        let next = match self.numbers.get(&NEXT_TABLE) {
            Some(next) => *next,
            None => self.base.number(NEXT_TABLE)?,
        };
        let id = u32::try_from(next).map_err(|_| Error::SchemaInvalid {
            reason: "the store has exhausted its table numbers".into(),
        })?;
        self.put_number(NEXT_TABLE, next + 1)?;
        Ok(TableId(id))
    }
}

/// Writes a change set as one transaction of the storage library and waits for the disk.
/// Returns the number of the commit it made.
pub(super) fn write(
    data: &redb::Database,
    changes: &mut ChangeSet,
    surplus: &std::sync::Mutex<Option<u64>>,
) -> Stored<u64> {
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
                release(tables, &key.value()[2..], gone, erasing, &mut cover, &write)?;
            }
        }
    }
    write.delete_table(super::through::NOTES)?;
    if number(&write.open_table(NUMBERS)?, PUBLICATION_OWED)? != 0 {
        write.reserve(128)?;
    }
    write.commit()?;
    Ok(changes.commit_number().0)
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
            return Err(io::Error::other("staged on an older commit; nothing was written").into());
        }
        let commit = changes.commit_number().0;
        if commit == u64::MAX {
            return Err(unsound());
        }
        numbers.insert_discard(COMMIT, commit)?;
    }
    Ok(write)
}

/// A commit that rewrites the commit number with its own value: the storage library takes the
/// pages the last commit freed, and the number a user sees stays.
pub(super) fn release_freed(data: &redb::Database) -> Stored<()> {
    let mut write = data.begin_write()?;
    write.release_freed()?;
    let mut numbers = write.open_table(NUMBERS)?;
    numbers.insert_discard(COMMIT, number(&numbers, COMMIT)?)?;
    drop(numbers);
    Ok(write.commit()?)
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
                        use super::through::{ERASED, WRITTEN};
                        let note = [&[NOTE, b'N'][..], &key].concat();
                        let erased = keeps == Some(&false) && row.values.is_none();
                        let state = [if erased { ERASED } else { WRITTEN }];
                        let was = notes.insert(note.as_slice(), &state[..])?;
                        was.is_some_and(|was| !was.value().is_empty())
                    }
                    None => false,
                };
                if notes.is_some() && !again {
                    changes.tally.entry(TableId(*table)).or_default().0 += 1;
                }
                let at = [key.as_slice(), &commit.to_be_bytes()].concat();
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
                    }
                    Some(old)
                        if keeps.is_some_and(|removed| {
                            *removed || row.values.is_some() || notes.is_some()
                        }) =>
                    {
                        versions.insert_discard(at.as_slice(), old.value())?;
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
                            |large| -> Stored<u64> {
                                // The compressor's buffer is counted until the value is written.
                                let room = record::compress(large, &mut changes.reserved);
                                let first = free;
                                let saved = save_slices(&mut beside, &mut free, large, write);
                                if saved.is_err() {
                                    changes.unwritten = (large.len() as u64)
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

        for (table, change) in &changes.counts {
            let count = number(&numbers, count_of(*table))?.saturating_add_signed(*change);
            numbers.insert_discard(count_of(*table), count)?;
            checkpoint(write)?;
        }

        counts::write(&changes.kept, &mut counts, write)?;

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
        if !changes.schema.is_empty() {
            numbers.insert_discard(SCHEMA_COMMIT, commit)?;
        }

        if free != first_free {
            numbers.insert_discard(NEXT_PLACE, free)?;
        }
        for (kind, key, value) in &changes.copied {
            match kind {
                Rows => rows.insert_discard(key.as_slice(), value.as_slice())?,
                Counts => counts.insert_discard(key.as_slice(), value.as_slice())?,
                Events | Owed => vectors.insert_discard(key.as_slice(), value.as_slice())?,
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
    for (key, value) in changes.vectors.iter_mut() {
        if key.0[0] == EVENT {
            let slices = (&mut beside, &mut free);
            let given = super::events::write_or_remove_body_slices(
                &mut vectors,
                slices,
                key,
                value.as_mut(),
                write,
            )?;
            changes.reserved.shrink(given);
            if changes.data.is_some() {
                changes.derived -= given;
            }
        }
        let table = match key.0[0] {
            NOTE => &mut temp[0],
            kind if keys::with_blocks(kind) => &mut blocks,
            _ => &mut vectors,
        };
        match value {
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
