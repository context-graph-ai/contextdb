//! What the data file holds and how one committed moment of it is read.
//!
//! Nine tables of the storage library hold everything. Rows and index entries are keyed by
//! the number of their table or index and then their key, so one table's rows are one run of
//! keys. A large value is cut into slices of 243 bytes, each under a place number of its own:
//! the slices of one value are under consecutive places, and its row says how many bytes there
//! are and which place is the first. The vector part's blocks have a table to themselves.
//! `VECTORS` is shared by vector metadata, saved events (`EVENT`, 13), sinks' places in the
//! log (`SINK_POS`, 14), schedules, and dropped ranges, each under its own first byte. Maintained
//! counts and versions have one table each. `NUMBERS` holds the store id and scalar counters:
//! newest commit, schema commit, next free place, settings, per-table row counts, vector counters,
//! and saved-event accounting (oldest event and total event bytes).

use crate::settings::{Declared, RESET, Setting, UNLIMITED};
use std::cell::Cell;
use std::ops::{Bound, Range};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use redb::{
    LentRange, OwnedRange, ReadOnlyTable, ReadTransaction, ReadableDatabase, ReadableTable,
    TableDefinition,
};

use super::failure::{Failed, Stored, failed};
use super::keys::{self, Span, stored};
use super::{
    Beside, CountId, EntryIter, IndexId, Joined, Key, Keys, MaintainedCountIter, Read, Row,
    RowIter, TableId, UnitIter, View,
};
use super::{VectorId, VectorNumber, VectorRecord};
use super::{drop, locked, maintained_count, record, split};
use crate::memory::{Lease, PeakLease, Quota};
use crate::types::event::EventId;
use crate::types::{Damage, Error, MemoryLimit, Result, StoreId, TxId, Value};

/// Rows: table number and key, to the row as `record` writes it.
pub(super) const ROWS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("rows");
/// Index entries: index number, entry and row key, to the length of the entry in four bytes
/// and, for an entry that holds a cut value, the place its first one's kept bytes end in four
/// more.
pub(super) const INDEX: TableDefinition<&[u8], &[u8]> = TableDefinition::new("index");
/// Large values: place, to one slice of the record `record` stores for the value.
pub(super) const BESIDE: TableDefinition<u64, &[u8]> = TableDefinition::new("beside");
/// Versions: a row's stored key and the commit that replaced it (eight bytes), to the old row.
pub(super) const VERSIONS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("versions");
/// Maintained counts: count number and the group's key, to the count in eight bytes.
pub(super) const COUNTS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("counts");
/// Schema records by name, as `schema` wrote them.
pub(super) const SCHEMA: TableDefinition<&str, &[u8]> = TableDefinition::new("schema");
/// The numbers the store keeps.
pub(super) const NUMBERS: TableDefinition<u64, u64> = TableDefinition::new("numbers");
/// The vector part's blocks, under their keys as `keys::vector` writes them, and nothing else.
/// The storage library rewrites a whole leaf when any record in it changes, and it divides a
/// leaf by bytes, so a small record that shared a leaf with a block of 256 KiB would have the
/// block rewritten every time it changed.
pub(super) const BLOCKS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("vector_blocks");
/// Vector metadata, events, sink positions, schedules and dropped ranges, keyed by record kind.
pub(super) const VECTORS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("vectors");
pub(crate) const SCHEDULE: u8 = 11;
/// The first byte of a saved event, then its commit's number in eight bytes and its index in
/// four. Byte 12 is unused.
pub(crate) const EVENT: u8 = 13;
/// The first byte of a sink's place in the saved events and of its pending deliveries.
pub(crate) const SINK_POS: u8 = 14;
/// The first byte of the mark of a dropped range: what `drop::VECTOR` and the kinds after it
/// name, then the number of what was dropped, to the commit or the end place that bounds it in
/// eight bytes and the key the next batch goes on after. Kinds 15 to 35 are free.
pub(crate) const DROPPED_RANGE: u8 = 36;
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
pub(super) const SLICE: usize = 243;

pub(super) const COMMIT: u64 = 0;
pub(super) const SCHEMA_COMMIT: u64 = 1;
pub(super) const NEXT_PLACE: u64 = 2;
/// The settings are kept at the numbers from here on, in the order of `settings::SETTINGS`.
const FIRST_SETTING_KEY: u64 = 3;
pub(super) const PURGE_UNFINISHED: u64 = 7 << 32;

/// Where a table's row count is kept among the numbers.
pub(super) fn row_count_key(table: u32) -> u64 {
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
        .ok_or(Damage::Record)?;
    Ok(kept.place..end)
}

pub(super) fn number(numbers: &impl ReadableTable<u64, u64>, key: u64) -> Stored<u64> {
    Ok(numbers.get(key)?.map_or(0, |number| number.value()))
}

pub(super) fn store_id(numbers: &impl ReadableTable<u64, u64>) -> Stored<StoreId> {
    let high = number(numbers, STORE_ID_HIGH)?;
    let low = number(numbers, STORE_ID_LOW)?;
    if high == 0 && low == 0 {
        return Err(Damage::StoreIdentity.into());
    }
    Ok(StoreId(crate::Uuid::from_u64_pair(high, low)))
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
    crate::settings::stored(at, value).ok_or(Damage::Record.into())
}

/// The memory limit explicitly remembered by the newest commit.
pub(super) fn remembered_limit(data: &impl ReadableDatabase) -> Stored<MemoryLimit> {
    let read = data.begin_read()?;
    let numbers = read.open_table(NUMBERS)?;
    Ok(setting(&numbers, Setting::MemoryLimit as usize)?.into())
}

/// The store's tables opened read-only as of one commit, with that commit's number, the
/// folder, and the pin that keeps its pages from reuse.
pub(crate) struct CommittedTables {
    pub(super) physical: u64,
    pub(super) rows: ReadOnlyTable<&'static [u8], &'static [u8]>,
    pub(super) index: ReadOnlyTable<&'static [u8], &'static [u8]>,
    pub(super) beside: ReadOnlyTable<u64, &'static [u8]>,
    pub(super) counts: ReadOnlyTable<&'static [u8], &'static [u8]>,
    pub(super) schema: ReadOnlyTable<&'static str, &'static [u8]>,
    pub(super) numbers: ReadOnlyTable<u64, u64>,
    pub(super) blocks: ReadOnlyTable<&'static [u8], &'static [u8]>,
    pub(super) vectors: ReadOnlyTable<&'static [u8], &'static [u8]>,
    pub(super) versions: ReadOnlyTable<&'static [u8], &'static [u8]>,
    pub(super) commit: TxId,
    pub(super) folder: Arc<Path>,
    /// The store folder held open, so `spill/` and `disk_usage` are found in it wherever it moves.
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
            return Err(Damage::Record.into());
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
        if (self._pin.as_ref()).is_some_and(|(_, state, ..)| state.2.io.get().is_some()) {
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
                    .ok_or_else(|| failed(&folder, "read", Damage::Record))?;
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
            check_key(key)?;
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
            check_key(key)?;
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
            let entry = checked_entry(joined, record)?;
            Ok((Key(joined.to_vec()), entry))
        })
    }

    /// The records of a maintained count inside a span. One that is not eight bytes is damage.
    pub(super) fn maintained_count_groups(
        &self,
        count: u32,
        span: &Span,
    ) -> Result<impl Iterator<Item = Result<(Key, u64)>> + use<>> {
        self.scan(&self.counts, count, span, false, move |key, record| {
            let count = maintained_count::read(record).ok_or(Damage::Record)?;
            Ok((Key(key.to_vec()), count))
        })
    }

    fn row(&self, table: u32, key: &Key, cover: &mut PeakLease) -> Stored<Option<Row>> {
        let row = self.rows.get(stored(table, &key.0).as_slice())?;
        let row = row.map(|row| record::decode_record(row.value(), cover));
        row.transpose()
    }

    /// Tells of a record that is not what was stored.
    pub(super) fn damaged(&self, reason: Damage) -> Error {
        failed(&self.folder, "read", reason)
    }
}

pub(super) fn check_key(key: &[u8]) -> Stored<()> {
    (key.len() <= super::KEY_LIMIT)
        .then_some(())
        .ok_or(Damage::Record.into())
}

/// What an index record holds beside its entry: see [`CommittedTables::joined`].
pub(super) fn entry_of(joined: &[u8], record: &[u8]) -> Option<Joined> {
    let number = |at: usize| Some(u32::from_le_bytes(*record.get(at..)?.first_chunk()?) as usize);
    let length = number(0)?;
    let cut = match record.len() {
        4 => None,
        8 => Some(number(4)?),
        _ => return None,
    };
    (length <= joined.len() && cut.is_none_or(|cut| cut <= length)).then_some((length, cut))
}

pub(super) fn checked_entry(joined: &[u8], record: &[u8]) -> Stored<Joined> {
    let entry = entry_of(joined, record).ok_or(Damage::Record)?;
    let (key, row) = joined.split_at(entry.0);
    check_key(key)?;
    check_key(row)?;
    Ok(entry)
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
        if self.ends.as_ref().is_some_and(|stop| stop.stopped()) {
            let path = self.folder().to_path_buf();
            return Err(Error::StoreClosed { path });
        }
        let Some(hold) = &self.hold else {
            // A writer's own view, or the store's lock held shared: nothing a purge revokes.
            return Ok(());
        };
        hold.valid()
            .map_err(|error| failed(self.folder(), "read", error))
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
            if index {
                checked_entry(k, r).map(|_| ())
            } else {
                check_key(k)
            }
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

    fn maintained_count_groups(
        &self,
        count: CountId,
        from: Bound<&Key>,
        to: Bound<&Key>,
    ) -> Result<MaintainedCountIter<'_>> {
        let kept = self
            .tables
            .maintained_count_groups(count.0, &keys::span(from, to))?;
        Ok(Box::new(kept))
    }

    fn maintained_count(&self, count: CountId, key: &Key) -> Result<u64> {
        let found = || -> Stored<u64> {
            let record = self.tables.counts.get(stored(count.0, &key.0).as_slice())?;
            record.map_or(Ok(0), |record| {
                maintained_count::read(record.value()).ok_or(Damage::Record.into())
            })
        };
        found().map_err(|error| failed(self.folder(), "read", error))
    }

    fn row_count(&self, table: TableId) -> Result<u64> {
        self.number(row_count_key(table.0))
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
            let record = keys::vector_of(stored, &mut key).ok_or(Damage::Record);
            if !each(self.told(record).map_err(|e| self.mark(e))?, value)? {
                break;
            }
        }
        Ok(())
    }

    fn vector_number(&self, number: VectorNumber) -> Result<u64> {
        self.number(vector_number_at(number))
    }

    fn damaged(&self, reason: Damage) -> Error {
        self.mark(self.tables.damaged(reason))
    }
}
thread_local! {
    static READING: Cell<Option<(VectorId, u32)>> = const { Cell::new(None) };
    /// The disk limit, and what the disk had left, when it last had no room for a growth on this
    /// thread: the storage library hands the engine only two numbers of the refusal.
    pub(super) static DISK_LEFT: Cell<(Option<u64>, u64)> = const { Cell::new((None, 0)) };
}

/// Marks the vector group this thread reads, so damage met there names it.
pub(crate) fn set_ivf_being_read(at: Option<(VectorId, u32)>) {
    READING.set(at);
}

/// Decoded records and their original key/value byte lengths, lent to store inspection.
pub(crate) enum Record<'a> {
    Row(TableId, Row, u64),
    Index(IndexId, Key, Joined),
    Count(CountId),
    Version(TableId, Row),
    Sink(&'a [u8], &'a [u8]),
    Schedule(&'a str, &'a [u8]),
    Event(EventId, &'a [u8]),
    Vector(VectorId, bool, VectorRecord<'a>, &'a [u8]),
}

impl View {
    /// Reserves first, then gathers a large value or an event's body with one slice range.
    pub(super) fn gather(&self, kept: &Beside, lease: &mut Lease) -> Result<Vec<u8>> {
        let m = &*self.tables;
        let places = self.told(places(kept))?;
        if places.end > self.number(NEXT_PLACE)? || kept.bytes > isize::MAX as u64 {
            return Err(m.damaged(Damage::LargeValuePlace));
        }
        lease.grow(kept.bytes)?;
        let mut stored = Vec::with_capacity(kept.bytes as usize);
        let slices = m.beside.range(places);
        for slice in slices.map_err(|error| failed(&m.folder, "read", error))? {
            let (_, slice) = slice.map_err(|error| failed(&m.folder, "read", error))?;
            stored.extend_from_slice(slice.value());
        }
        if stored.len() as u64 != kept.bytes {
            return Err(m.damaged(Damage::LargeValueSlices));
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
        self.told(store_id(&self.tables.numbers))
    }

    /// `Hold::stamp` on a reader's own file.
    pub(crate) fn stamp(&self, stamp: super::Stamp) -> Result<bool> {
        let Some(hold) = &self.hold else {
            return Ok(true);
        };
        hold.stamp(stamp)
            .map_err(|e| failed(self.folder(), "read", e))
    }

    /// The versions of a row that were left at commit `through` or before, the newest first.
    pub(crate) fn versions<'a>(
        &self,
        table: TableId,
        key: &Key,
        through: TxId,
        cover: &'a mut PeakLease,
    ) -> Result<impl Iterator<Item = Result<(TxId, Row)>> + use<'a>> {
        let span = (
            [&key.0[..], &[0; 8]].concat(),
            [&key.version_key(through).0[..], &[0xFF]].concat(),
        );
        let m = &*self.tables;
        // A version at or below the mark of a dropped range of its table or its key is gone to
        // every reader.
        let gone = self.retired(&table.0.to_be_bytes(), &stored(table.0, &key.0))?;
        let gone = gone.unwrap_or(0);
        let read = m.scan(&m.versions, table.0, &span, true, |key, row| {
            let commit = key
                .get(key.len().saturating_sub(8)..)
                .and_then(|c| c.try_into().ok());
            let commit = TxId(u64::from_be_bytes(commit.ok_or(Damage::Record)?));
            Ok((commit, record::decode_record(row, cover)?))
        })?;
        Ok(read.filter(move |v| v.as_ref().map_or(true, |(commit, _)| commit.0 > gone)))
    }

    /// The keys under which a row ended, once for each version that says so.
    pub(crate) fn versioned(
        &self,
        table: TableId,
    ) -> Result<impl Iterator<Item = Result<Key>> + use<>> {
        let m = &*self.tables;
        let all = keys::span(Bound::Unbounded, Bound::Unbounded);
        let keys = m.scan(&m.versions, table.0, &all, false, |key, version| {
            let length = key.len().checked_sub(8).ok_or(Damage::Record)?;
            Ok(record::row_ended(version).then(|| Key(key[..length].to_vec())))
        })?;
        Ok(keys.filter_map(Result::transpose))
    }

    /// The key of the first version of this row that was left at commit `from` or later.
    pub(crate) fn next_version(
        &self,
        table: TableId,
        key: &Key,
        from: TxId,
    ) -> Result<Option<Key>> {
        let gone = self.retired(&table.0.to_be_bytes(), &stored(table.0, &key.0))?;
        let from = key.version_key(TxId(from.0.max(gone.map_or(0, |gone| gone + 1))));
        let (m, span) = (&*self.tables, (from.0, [&key.0[..], &[0xFF; 9]].concat()));
        let whole = |key: &[u8], _: &[u8]| Ok(Key(key.to_vec()));
        let mut found = m.scan(&m.versions, table.0, &span, false, whole)?;
        found.next().transpose()
    }

    /// The bound of the dropped range `source` names at `named`, when one is marked.
    pub(crate) fn dropped_to(&self, source: u8, named: &[u8]) -> Result<Option<u64>> {
        let key = drop::mark(source, named);
        let bound = || -> Stored<_> {
            let mark = self.tables.vectors.get(key.as_slice())?;
            mark.map(|value| Ok(drop::read_mark(&key, value.value())?.bound))
                .transpose()
        };
        self.told(bound())
    }

    /// The commit at and below which a version of the stored row `key` of `table` is dropped: its
    /// table's mark or its key's, whichever is higher.
    pub(super) fn retired(&self, table: &[u8], key: &[u8]) -> Result<Option<u64>> {
        let dropped = |named| self.dropped_to(drop::VERSIONS, named);
        Ok(dropped(table)?.max(dropped(key)?))
    }

    /// `error`; when it is damage met by the writer's process, [`READING`] is marked.
    fn mark(&self, error: Error) -> Error {
        if let (Some(at), Error::StoreCorrupted { .. }, Some((.., marks))) =
            (READING.take(), &error, &self.tables._pin)
            && locked(&marks.indexes).insert(at)
            && let Some(signal) = marks.signal.get().and_then(|s| s.upgrade())
        {
            signal.name(crate::system::INDEX_DAMAGE);
        }
        error
    }
    /// True when the writer's process met damage in the IVF `number` of `vector`.
    pub(crate) fn marked(&self, vector: VectorId, number: u32) -> bool {
        matches!(&self.tables._pin, Some((.., marks)) if locked(&marks.indexes).contains(&(vector, number)))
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
    /// The folder's `refused_maintenance` file, read through the folder this view opened.
    pub(crate) fn refused_maintenance(&self) -> super::RefusedMaintenance {
        super::RefusedMaintenance::read(&self.tables.dir)
    }
    /// The bytes of `data`, from the active backend when held, else read through this view's
    /// folder.
    pub(crate) fn file_bytes(&self) -> Result<u64> {
        if let Some(backend) = self.tables.backend.upgrade() {
            return backend.len().map_err(|e| failed(self.folder(), "read", e));
        }
        let (dir, read) = (&self.tables.dir, crate::system::Opening::Read);
        let data = crate::system::open_in(dir, "data".as_ref(), read, false);
        let bytes = data.and_then(|data| Ok(data.metadata()?.len()));
        bytes.map_err(|e| failed(self.folder(), "read", e))
    }
    /// The bytes the store folder holds, measured: `data` and every store in `spill/`.
    pub(crate) fn folder_bytes(&self) -> Result<u64> {
        use super::spill::{Sweep, sweep};
        let spill = sweep(&self.tables.dir, None, Sweep::Measure);
        Ok(self.file_bytes()? + spill.map_err(|e| failed(self.folder(), "read", e))?)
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
        Ok(a.schema_version == b.schema_version
            && a.cells.len() == b.cells.len()
            && a.cells.iter().zip(&b.cells).all(|(a, b)| match (a, b) {
                (super::Cell::Here(a), super::Cell::Here(b)) => eq(a, b),
                _ => a == b,
            }))
    }

    pub(crate) fn purge_unfinished(&self) -> Result<bool> {
        self.number(PURGE_UNFINISHED).map(|n| n != 0)
    }

    pub(crate) fn runtime_record<'a>(&self, key: &'a [u8], value: &'a [u8]) -> Result<Record<'a>> {
        if key.first() == Some(&SINK_POS) {
            return Ok(Record::Sink(key, value));
        }
        if key.first() == Some(&EVENT) {
            let id = super::events::event_id(key);
            let id = id.ok_or_else(|| self.damaged(Damage::EventKey))?;
            return Ok(Record::Event(id, value));
        }
        let bad = || self.damaged(Damage::ScheduleCursor);
        let name = key
            .strip_prefix(&[SCHEDULE])
            .and_then(|b| std::str::from_utf8(b).ok())
            .filter(|n| !n.is_empty())
            .ok_or_else(bad)?;
        Ok(Record::Schedule(name, value))
    }

    /// Whether a dropped range still has its mark.
    pub(crate) fn has_dropped_records(&self) -> Result<bool> {
        let mut marks = self.told(
            self.tables
                .vectors
                .range(&[DROPPED_RANGE][..]..&[DROPPED_RANGE + 1][..]),
        )?;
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
