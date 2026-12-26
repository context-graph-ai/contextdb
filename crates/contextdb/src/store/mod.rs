//! store: the folder and the data file; how each kind of record is keyed; views of one moment;
//! reader files and locks.
//!
//! It never interprets SQL or a table's rules: it keeps rows, index entries, counts, schema
//! records and the vector part's records under the keys it is given and hands them back exactly
//! as they were written.
//!
//! Two of the things the parts meet at are defined here: [`Read`], the view to read from, and
//! [`ChangeSet`], the change set to write with.
//!
//! How the disk limit is counted across the folder's files, through `room`, and which of those
//! files last: `folder`. How a statement moves rows larger than memory to a store in `work/`:
//! `perishable`.

mod changes;
mod counts;
mod disk;
mod events;
mod export;
mod layers;
mod old_events;
mod perishable;
mod sinks;
mod through;
mod write;
/// Guesstimate for streaming write chunk size (1 MiB): balances transaction write-through memory
/// against flush frequency.
pub(crate) const PART_BYTES: u64 = crate::types::MIB;
pub(crate) const NOTE: u8 = 253;
pub(crate) type SetRecord = ((Vec<u8>, Vec<u8>), Lease);
mod drop;
mod failure;
mod folder;
mod format;
mod keys;
mod reader;
mod record;
mod recovery;
pub(crate) use recovery::{DiskMeasurement, DiskUsage};
mod jobs_file;
pub(crate) use jobs_file::{JobRow, ReportedJobs};
mod space;
#[cfg(test)]
mod tests;

use std::cell::Cell as Counter;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io;
use std::ops::Bound::{self, Excluded, Included, Unbounded};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, Weak};

/// The data file as the library reads and writes it, given by a host's [`WrapStorage`].
pub trait StorageBackend: std::fmt::Debug + Send + Sync {
    /// The length of the storage in bytes.
    fn len(&self) -> io::Result<u64>;
    /// Whether the storage holds no bytes.
    fn is_empty(&self) -> io::Result<bool> {
        Ok(self.len()? == 0)
    }
    /// Fills `out` from `offset`; a read past the end is an error.
    fn read(&self, offset: u64, out: &mut [u8]) -> io::Result<()>;
    /// Sets the length; new bytes read as zeros.
    fn set_len(&self, len: u64) -> io::Result<()>;
    /// Makes everything written durable.
    fn sync_data(&self) -> io::Result<()>;
    /// Writes `data` at `offset`.
    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()>;
    /// Releases what the backend holds. It is called once, after every other call.
    fn close(&self) -> io::Result<()> {
        Ok(())
    }
}
use redb::{ReadTransaction, ReadableDatabase, TableDefinition, WriteTransaction};

use crate::memory::{Lease, PeakLease, Quota};
pub(crate) use crate::memory::{reader_page_cache_bytes, writer_page_cache_bytes};
use crate::settings::{Declared, Setting};
use crate::system::{Opening::Folder, locked};
use crate::types::{Error, Result, RowOperation, SortDirection, StoreId, TxId, Value, heap_bytes};
pub use changes::ChangeSet;
pub(crate) use changes::ChangedTable;
pub(crate) use changes::RowGuard;
/// The transaction's row input for trigger dispatch.
pub(crate) use changes::TriggerRow;
use changes::*;
use disk::{CommittedTables, Tables};
pub(crate) use disk::{OWED, READERS, Record, SCHEDULE, reading};
pub(crate) use drop::{BATCH, Dropped, Reclaim};
pub(crate) use events::{
    Access, ChangedRow, EventRecord, EventRoute, EventScratch, PurgedRow, RowHeader, Saved,
    StoredEvent, event_bill, event_omits_column,
};
use failure::Stored;
pub use folder::Create;
use folder::{Export, Hold, Locked, Removed};
pub(crate) use folder::{Stamp, link_channel, remove_stale_socket, unlink_channel, writer_id};
pub(crate) use folder::{WriteOpenOptions, canonical, channel_directory, data_identity, data_len};
pub(crate) use keys::{Entry, EntryShape, KEY_LIMIT, Span, cells_end, encoded_len, span, working};
use layers::{overlay, staged_in};
pub(crate) use old_events::Earliest;
pub(crate) use old_events::{DELETE_BATCH_KEYS, DELETE_ROOM_KEYS, Retention, events_filling};
pub(crate) use perishable::{Perishable, Working, form};
pub(crate) use reader::ReadStore;
pub(crate) use record::{
    join_cells, most, put_value, read_value, split_cells, value_len, value_prefix,
};
pub(crate) use sinks::{
    DeliveryFailure, DoneBy, OwnedPendingId, PendingDelivery, PendingId, PendingState,
    SinkPosition, SinkRecord, read_record,
};
pub(crate) use space::{COMPACTION_ROOM, Space, fnv};

/// A reader's room to check one commit: the storage library's longest list, 8 bytes and a bit a
/// page. A writer checks only at open, with its cache empty, and sets none aside.
const CHECK: u64 = 65_536 * 8 + 65_536 / 8;

/// Storage accounting tied to redb's region layout: one 768 KiB map allowance at open plus
/// another for each complete 4 GiB of file (so 768 KiB for an empty file and 1,536 KiB at
/// exactly 4 GiB). Not exact resident bytes.
const WRITER_REGION_BYTES: u64 = 4 * crate::types::GIB;
const WRITER_REGION_INDEX_BYTES: u64 = 768 * crate::types::KIB;

/// A writer's bookkeeping for a file of `file_bytes`: its page maps, 768 KiB for each started
/// 4 GiB region.
pub(crate) const fn writer_file_index_bytes(file_bytes: u64) -> u64 {
    (file_bytes / WRITER_REGION_BYTES + 1) * WRITER_REGION_INDEX_BYTES
}

/// A reader's bookkeeping: its room to check one commit.
pub(crate) const fn reader_commit_check_bytes() -> u64 {
    CHECK
}

/// Fixed 4 KiB storage page size and our 160-byte per-page cache bookkeeping allowance.
const PAGE_BYTES: u64 = 4 * crate::types::KIB;
const PAGE_CACHE_BOOKKEEPING_BYTES: u64 = 160;

/// The bytes of pages a page cache of `cache` bytes holds: each 4 KiB page keeps 160 bytes of
/// bookkeeping inside the cache's bytes, rounded down to whole pages.
fn pages(cache: u64) -> usize {
    (cache / (PAGE_BYTES + PAGE_CACHE_BOOKKEEPING_BYTES) * PAGE_BYTES) as usize
}

/// A reading store's page cache, kept only to count what it serves.
#[derive(Clone)]
pub(crate) struct Pages(Arc<redb::ReadOnlyDatabase>);
impl Pages {
    /// Pages found in the cache and pages read from the file, since the store opened.
    pub(crate) fn counts(&self) -> (u64, u64) {
        let stats = self.0.cache_stats();
        (stats.read_hits(), stats.read_misses())
    }
}

/// The room a write transaction sets aside for the storage library's buffered changes.
pub(crate) const DRAIN_BYTES: usize = WriteTransaction::DRAIN_BYTES;

/// The memory the commit of one setting needs, the storage library's workspace included.
///
/// The undo list grows from four entries to eight while the first four are still held, so
/// twelve entries are counted. The commit saves two events, the setting's and the commit's
/// summary; each is staged with its 13-byte key kept twice and at most 256 bytes of its own.
/// The longest setting name, `storage_compaction_min_interval`, is 31 bytes, and the summary
/// names no table and no principal, because only the full handle changes a setting. Deleting
/// one batch of older events, in this commit or in one just before it, takes no more.
pub(crate) const SETTING_COMMIT_BYTES: u64 = DRAIN_BYTES as u64
    + 12 * size_of::<(Undo, u64)>() as u64
    + 2 * (STAGED_BYTES + 2 * events::EVENT_KEY_BYTES + 256)
    + old_events::delete_bill(DELETE_BATCH_KEYS);

/// What a refusal names when the memory limit cannot hold the page cache.
const CACHE_NEEDED: &str = "page cache needed to open the store";

/// A function that wraps a store's data file, so that a host sees or changes every read, write
/// and sync of it.
///
/// It is given in [`crate::DatabaseOpenOptions::storage`] or
/// [`crate::ReadSessionOptions::storage`]; with none given the file is read and written as it
/// is. The library opens and locks the data file itself and calls the function once per open.
/// It reads and writes only through the returned [`StorageBackend`]; the initial cache-setting
/// probe shares that backend through a read-only view. A session opened for reading hands over
/// a file opened for reading only. A host wraps
/// the file to keep the bytes somewhere else or to change them on the way; a test wraps it to
/// count the calls, to fail one or to stop at one.
///
/// An error returned by the function, or by a call of what it returned, is reported as
/// [`crate::Error::StoreIo`]. The two exceptions are the kinds `UnexpectedEof` and
/// `InvalidData`, which say the bytes are not what was stored and are reported as
/// [`crate::Error::StoreCorrupted`].
pub type WrapStorage = Arc<dyn Fn(File) -> io::Result<Box<dyn StorageBackend>> + Send + Sync>;

/// A table's number inside one store. `schema` gives it when the table is declared, and a
/// number is never given twice.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct TableId(pub u32);

/// An index's number inside one store, given by `schema` like a [`TableId`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct IndexId(pub u32);

/// The number of a kept count, given by `schema` like an index's.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct CountId(pub u32);

/// A VECTOR column's number inside one store, given by `schema` like a [`TableId`]. Every record
/// the vector part keeps for the column begins with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct VectorId(pub u32);

/// A record the vector part keeps. `store` decides the bytes of its key and where it is held;
/// the value is the vector part's own and comes back exactly as it was put.
///
/// Records of one kind are in the order of their fields, left to right: every record of one
/// column is one run of keys, and inside it every pending row or block of one partition is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VectorRecord<'a> {
    /// What the column keeps about one partition, under the partition's key tuple: the values
    /// of the PARTITION_KEY columns encoded as [`Key::from_values`] encodes them, ascending. A
    /// column with no PARTITION_KEY has one partition, under the key of no values.
    Partition(VectorId, &'a Key),
    /// A row whose vector is in no block yet: the partition's number, then the row's key. Its
    /// value is empty.
    Pending(VectorId, u32, &'a Key),
    /// One block: the number its blocks are kept under, then the block's own. A partition's
    /// tail blocks are kept under the partition's number and the blocks of an IVF under
    /// the IVF's; both come from the column's one run of numbers, so they never meet.
    Block(VectorId, u32, u32),
    /// An IVF of a partition's blocks, under the IVF's number: how far from its
    /// nearest group a search scans, and where each group's slots begin in its blocks.
    Ivf(VectorId, u32),
    /// The centroids of an IVF, some to a record: the IVF's number, then the record's
    /// place among them. Kept with the blocks, as records of the same size.
    Centroids(VectorId, u32, u32),
    /// An IVF being built for a partition, under the partition's number: how far it has
    /// come.
    Build(VectorId, u32),
    /// The group each slot of one block goes to in an IVF being built: the number of that
    /// IVF, then the block's place among the blocks it is built from.
    Assigned(VectorId, u32, u32),
    /// The binary codes of one block, one for each of its slots in their order: the two numbers
    /// of the block. Kept with the blocks, an eighth of a block each.
    Binary(VectorId, u32, u32),
    /// The mean the binary codes of a partition's tail blocks are taken from, under the
    /// partition's number.
    Mean(VectorId, u32),
    /// A row that had a sealed slot in a partition has left it: the partition's number and the
    /// row's key. The value is how many slots had been sealed into the partition's tail by
    /// then, so every slot of that key sealed earlier is stale.
    Left(VectorId, u32, &'a Key),
    /// The slots a row's key holds in a partition: the partition's number and the row's key. The
    /// value is the number each slot's block is kept under, the block's and the slot's, four
    /// bytes each, low byte first, so an erasure reaches exactly the blocks that hold the key.
    Slot(VectorId, u32, &'a Key),
}

/// A number the store keeps for the vector part.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VectorNumber {
    /// How many partitions a column has.
    Partitions(VectorId),
    /// The number the column's next new partition takes. It only ever rises.
    NextPartition(VectorId),
    /// How many pending records there are, over every column.
    Pending,
}

/// A vector cell that `write` asks the store to keep in one byte a number: where the cell is
/// in its row, and the scale and codes the vector part made of it. The row's value at that
/// place is each code times the scale, and that is what reading the row gives back. The store
/// works nothing out from a vector's numbers and recognises nothing in them.
pub(crate) struct Compact {
    pub at: usize,
    pub scale: f32,
    pub codes: Vec<i8>,
}

/// A primary key or an index entry, encoded so that comparing the bytes compares the values.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct Key(Vec<u8>);

impl Key {
    /// Encodes the values of a key in column order. Two keys compare as their values do, column
    /// by column; ascending, NULL after every value; a descending column is the reverse. A
    /// vector or JSON value cannot be part of a key.
    ///
    /// `directions` gives each column's declared direction; a column it does not reach is
    /// ascending, so a row key passes none. In a REAL column the two zeros are one key, and
    /// every NaN is one key above every number.
    ///
    /// The key of the leading columns of an index, made with their directions, is the bytes
    /// that every full key with those values begins with, and no other key begins with them.
    pub(crate) fn from_values(values: &[Value], directions: &[SortDirection]) -> Result<Key> {
        Ok(Key(keys::encode(values, directions, usize::MAX)?.0))
    }

    /// The bytes of the key, for a part that keeps keys inside a record of its own.
    pub(crate) fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// The key that [`Key::as_bytes`] gave these bytes for.
    pub(crate) fn from_bytes(bytes: &[u8]) -> Key {
        Key(bytes.to_vec())
    }

    /// An index entry followed by its row key, in the index's stored order.
    pub(crate) fn joined(&self, row: &Key) -> Key {
        Key([self.0.as_slice(), &row.0].concat())
    }

    /// True when this key begins with every value of `prefix`, in order. Every key begins with
    /// the key of no values.
    pub(crate) fn starts_with(&self, prefix: &Key) -> bool {
        self.0.starts_with(&prefix.0)
    }

    /// The values the key was made from, ascending columns only: what [`Key::from_values`]
    /// was given. Bytes that are no such key are `None`.
    pub(crate) fn values(&self) -> Option<Vec<Value>> {
        keys::decode(&self.0)
    }

    /// True when the complete key contains exactly this many valid ascending cells.
    pub(crate) fn has_arity(&self, expected: usize) -> bool {
        let mut key = self.0.as_slice();
        (0..expected).all(|_| keys::cell(&mut key).is_some()) && key.is_empty()
    }

    /// The first key after every key that begins with this one, `None` when there is none.
    pub(crate) fn prefix_end(&self) -> Option<Key> {
        let last = self.0.iter().rposition(|byte| *byte != 0xFF)?;
        let mut end = self.0[..=last].to_vec();
        end[last] += 1;
        Some(Key(end))
    }
}

/// One stored row as a read returns it: one cell per column, in the order the row was written.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Row {
    pub written: Option<u32>,
    pub cells: Vec<Cell>,
    pub bytes: u64,
}

impl Row {
    fn besides(self) -> impl Iterator<Item = Beside> {
        self.cells.into_iter().filter_map(|cell| match cell {
            Cell::Beside(kept) => Some(kept),
            Cell::Here(_) => None,
        })
    }
}

/// One column's value in a [`Row`].
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Cell {
    /// The value itself.
    Here(Value),
    /// A large text, JSON or vector value kept beside the row. Reading the row did not read it.
    Beside(Beside),
}

/// Where a large value is kept and how many bytes are stored for it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Beside {
    /// The bytes of the value's stored record. A large text or JSON value may be stored
    /// compressed, so this can be less than the bytes the loaded value takes.
    bytes: u64,
    /// The place of the first slice of the record; the others are under the places after it.
    place: u64,
}

/// Rows in key order.
pub(crate) type RowIter<'a> = Box<dyn Iterator<Item = Result<(Key, Row)>> + 'a>;

/// What [`Read::counted`] counts: the rows of a table, or the entries of an index.
#[derive(Clone, Copy)]
pub(crate) enum Keys {
    Table(TableId),
    Index(IndexId),
}

/// Index entries in entry order, each with the key of the row it points at and the place its
/// first cut value's kept bytes end, when it holds one.
pub(crate) type EntryIter<'a> = Box<dyn Iterator<Item = Result<(Key, Key, Option<usize>)>> + 'a>;

/// One unit for each row or entry counted.
pub(crate) type UnitIter<'a> = Box<dyn Iterator<Item = Result<()>> + 'a>;

/// The records of a kept count in key order, each with its count.
pub(crate) type KeptIter<'a> = Box<dyn Iterator<Item = Result<(Key, u64)>> + 'a>;

/// The rows a change set has staged: table, key, the new row or `None` for a delete, and
/// whether the transaction found no row at the key when it first staged it. A row is its
/// values, with NULL for each large value it left where it is, and those cells with their
/// places in the row.
pub(crate) type StagedRows<'a> =
    Box<dyn Iterator<Item = (TableId, &'a Key, Option<StagedValues<'a>>, bool)> + 'a>;

/// A staged row's values, and the large cells it left where they are.
pub(crate) type StagedValues<'a> = (&'a [Value], &'a [(usize, Beside)]);

/// The view to read rows from. `query` and `write` read a store only through this.
///
/// A [`View`] answers from one committed moment. A [`ChangeSet`] answers from its own staged
/// changes first and from its view otherwise, so a transaction reads what it has written.
/// Every call on one reader answers from the same moment, however long the reader lives.
pub(crate) trait Read {
    fn committed(&self) -> &View;
    fn setting(&self, at: usize) -> Result<Declared>;
    fn effective(&self, at: Setting) -> Result<Option<u64>> {
        Ok(at.effective(self.setting(at as usize)?))
    }
    fn settings(&self) -> Result<crate::settings::Values> {
        crate::settings::load(|at| self.setting(at)).map_err(|error| match error {
            Error::PlanError(reason) => self.damaged(&reason),
            other => other,
        })
    }
    fn valid(&self) -> Result<()> {
        Ok(())
    }
    /// The commit this reader shows.
    fn commit(&self) -> TxId;

    /// One row by key. Costs one walk down the tree: the pages on that path, through the cache.
    fn row(&self, table: TableId, key: &Key, cover: &mut PeakLease) -> Result<Option<Row>>;

    /// The rows of a table between two keys, in key order or, `back`, from the last key down.
    /// Pages are read as the iterator moves, so stopping early costs only what was visited.
    /// Nothing is collected.
    ///
    /// A bound made from the first columns of a key stands for every key that begins with
    /// those values: included, it takes them all in; excluded, it leaves them all out.
    fn rows<'a>(
        &'a self,
        table: TableId,
        from: Bound<&Key>,
        to: Bound<&Key>,
        back: bool,
        cover: &'a mut PeakLease,
    ) -> Result<RowIter<'a>>;

    /// One unit for each row [`Read::rows`] or entry [`Read::index`] gives between two keys,
    /// with no row read and nothing copied.
    fn counted(&self, of: Keys, from: Bound<&Key>, to: Bound<&Key>) -> Result<UnitIter<'_>>;

    fn contains(&self, table: TableId, key: &Key) -> Result<bool> {
        let at = Bound::Included(key);
        let mut found = self.counted(Keys::Table(table), at, at)?;
        found.next().transpose().map(|found| found.is_some())
    }

    /// The entries of an index between two entries, in entry order or, `back`, the reverse.
    /// Costs like [`Read::rows`],
    /// and a bound of fewer columns means what it means there: it is never taken as one exact
    /// key. A bound applies to the entry alone, so an entry equal to an included bound is in
    /// range whatever row it points at. A complete entry joined to its row key instead bounds
    /// that single stored pair, so an excluded lower bound resumes after it.
    fn index(
        &self,
        index: IndexId,
        from: Bound<&Key>,
        to: Bound<&Key>,
        back: bool,
    ) -> Result<EntryIter<'_>>;

    /// The records of a kept count between two keys, in key order.
    fn kept(&self, count: CountId, from: Bound<&Key>, to: Bound<&Key>) -> Result<KeptIter<'_>>;

    /// The rows of the one group of a kept count whose key, a value for each of the count's
    /// columns, is `key`: one lookup; 0 for a group with no record.
    fn kept_one(&self, count: CountId, key: &Key) -> Result<u64>;

    /// How many rows the table holds at this moment. One small record, never a scan.
    fn count(&self, table: TableId) -> Result<u64>;

    /// Loads a value kept beside its row. Grows `lease` by the bytes stored for the
    /// value first and refuses with `MemoryLimitExceeded` before reading anything if that does
    /// not fit. A value that is stored compressed can be refused a second time, after its
    /// stored bytes are read and before any byte of the value exists: the lease is then
    /// grown by the bytes the value really takes.
    ///
    /// After a load the lease holds the bytes the value takes, however it was stored;
    /// while a JSON or vector value is made it holds them twice. A load that fails gives back
    /// all it grew. A stored length the stored bytes do not support is `StoreCorrupted`.
    fn load(&self, beside: &Beside, lease: &mut Lease) -> Result<Value>;

    /// Calls `each` with the key of every row of the table that this reader has staged over
    /// its committed moment, in key order, until `each` answers false: the rows a transaction
    /// has written or removed and not yet committed. A [`View`] has none.
    fn staged(&self, table: TableId, each: &mut dyn FnMut(&Key) -> Result<bool>) -> Result<()>;

    /// Calls `each` with the vector part's records of the kind of `from`, in key order, from
    /// `from` itself or the first record after it, until `each` answers false or the kind has
    /// no more records. Records of other columns follow those of `from`'s column, so the
    /// caller stops where its own run ends.
    ///
    /// The value is lent, not copied: a block is handed over in place from the page cache, and
    /// costs one read of the file when it is not there. A partition's key tuple compares with
    /// `from` as a whole key, so the tuple of no values starts at a column's first partition.
    ///
    /// Vector records are staged only inside the commit function and by maintenance, after the last
    /// read of their change set. A [`ChangeSet`] therefore answers from its committed moment.
    fn vectors(
        &self,
        from: VectorRecord<'_>,
        each: &mut dyn FnMut(VectorRecord<'_>, &[u8]) -> Result<bool>,
    ) -> Result<()>;

    /// One of the numbers kept for the vector part; zero when it was never put.
    fn vector_number(&self, number: VectorNumber) -> Result<u64>;

    /// The refusal of a record that its own bytes, or the records it goes with, do not
    /// support: `StoreCorrupted`, naming the store's folder, with this reason. A part that
    /// keeps records of its own tells the damage it finds in them with this.
    fn damaged(&self, reason: &str) -> Error;
}

/// One committed moment of a store.
///
/// Cloning is cheap. While any clone lives, no page that this commit can reach is reused; for a
/// reader that promise is what its file in `readers/` stands for, and the file goes when the
/// last clone of it is dropped. A view made again ([`View::held_again`]) shares the moment and
/// has a file of its own.
#[derive(Clone)]
pub(crate) struct View {
    pub(crate) tables: Arc<CommittedTables>,
    /// The rows read through this copy, when a statement counts the reads it makes beside its
    /// change set.
    read: Option<Arc<AtomicU64>>,
    /// The signal of a closing store, when the work that reads this copy ends at it.
    ends: Option<Arc<crate::system::Signal>>,
    /// The reader's file in `readers/` that keeps this moment's pages from being reused, shared
    /// with this view's clones alone. `None` for a writer's own view, and in a read-only folder,
    /// where the store's lock held shared protects every moment for as long as the reading
    /// store is open, which every holder of its views also holds. After the moment, so the
    /// read is let go before its file is.
    hold: Option<Arc<Hold>>,
}

impl View {
    /// A copy of this view that counts every row read through it into `read`.
    pub(crate) fn counting(&self, read: &Arc<AtomicU64>) -> View {
        View {
            read: Some(read.clone()),
            ..self.clone()
        }
    }
    /// A copy of this view whose every read is refused once the store is closing.
    pub(crate) fn until(&self, stop: &Arc<crate::system::Signal>) -> View {
        View {
            ends: Some(stop.clone()),
            ..self.clone()
        }
    }
    fn tally(&self, rows: u64) {
        if let Some(read) = &self.read {
            read.fetch_add(rows, AtomicOrdering::Relaxed);
        }
    }
}

/// A staged row as a read returns it, `None` for a removal. Its values are in memory already,
/// so none is beside but those it left where they are.
fn shown(row: &StagedRow, cover: &mut PeakLease) -> Result<Option<Row>> {
    let Some(values) = &row.values else {
        return Ok(None);
    };
    let bytes = size_of::<Row>() as u64
        + values.len() as u64 * size_of::<Cell>() as u64
        + values.iter().map(heap_bytes).sum::<u64>();
    cover.cover(bytes)?;
    Ok(Some(Row {
        cells: join_cells(values.clone(), &row.left),
        written: row.written,
        bytes,
    }))
}

/// Parts an index entry from the key of its row.
fn split(joined: Result<(Key, Joined)>) -> Result<(Key, Key, Option<usize>)> {
    let (Key(mut entry), (length, cut)) = joined?;
    let row = entry.split_off(length);
    Ok((Key(entry), Key(row), cut))
}

/// The page maps' memory, the record that a failed growth could not be cut back, and what
/// else the store's process met that leaves it unreadable until it is opened again.
type MapCover = Arc<(Mutex<PeakLease>, AtomicBool, Failures)>;

/// What a writer met that leaves its store unreadable until it is opened again: a write, sync
/// or length of its data file that failed, and a commit that unwound once it may have written.
/// Kept beside the page maps, so a reader opened through the writer asks without holding the
/// storage library's handle.
#[derive(Default)]
struct Failures {
    io: std::sync::OnceLock<io::Error>,
    broken: AtomicBool,
    closed: AtomicBool,
}

/// What a store holds of its folder however it is held: the page maps' memory, the folder's
/// path, the quota the page cache is reserved from, and that cache.
struct Held {
    maps: MapCover,
    folder: Arc<Path>,
    dir: Arc<File>,
    backend: Weak<dyn StorageBackend>,
    quota: Quota,
    _cache: Lease,
}

/// A store that makes views of its newest commit: one held for writing, or for reading.
pub(crate) trait Viewing {
    /// A view whose table roots are drawn on `standing` first and on fresh room beyond it.
    fn view_on(&self, standing: &Quota, alone: bool) -> Result<View>;
}

/// The file of a store an open created and its own `room` page, kept under temporary names
/// until [`Self::publish_new_file`] renames them to `data` and `room`. Dropped before then, both
/// are removed, and the `data` and `room` that `Create::Fresh` would replace are left as they
/// are. It holds nothing for a store that was already there.
pub(crate) struct Unnamed(Option<folder::Creating>);

impl Unnamed {
    /// Renames the created file to `data` and its own page, counted since the open, to `room`,
    /// and flushes the folder, while holding the exclusive lock on the `readers` folder so no
    /// reader opens the store halfway through. Does nothing for a store that was already there.
    pub(crate) fn publish_new_file(self, store: &Store) -> Result<()> {
        let Some(creating) = self.0 else {
            return Ok(());
        };
        let failed = |e| failure::failed(&store.held.folder, "open", e);
        let gate = store.dir.open("readers".as_ref(), Folder);
        let gate = gate.and_then(Locked::exclusive).map_err(failed)?;
        folder::name_created(&store.dir, creating).map_err(failed)?;
        gate.release().map_err(failed)
    }
}

/// One store folder held for writing. The storage library's handle comes first, so the data
/// file is let go before the lock on the folder is. Every file the writer opens is opened in
/// `dir`, the folder as it was when the writer took it, wherever that has since moved.
pub(crate) struct Store {
    data: Option<Arc<redb::Database>>,
    pins: Pins,
    _locks: [Locked; 2],
    /// After the locks, so this process's entry goes only once they are let go.
    here: folder::Here,
    created: bool,
    dir: crate::system::Folder,
    marks: Marks,
    /// The fewest free pages a commit left itself since the tidy-up last looked.
    surplus: Mutex<Option<u64>>,
    /// The writer's copy of the folder's `space` file, and whether the file holds it.
    space: Mutex<(Space, bool)>,
    /// The folder's two numbers, once counted.
    room: Arc<std::sync::OnceLock<folder::Room>>,
    held: Held,
}

/// One shared token per pinned writer commit; weak entries do not prolong a view's life.
type Pins = Arc<Mutex<BTreeMap<u64, Weak<AtomicBool>>>>;
/// A writer's moment holds its pin, its failures, the data file, and the damaged IVFs it met.
type Pin = (Arc<AtomicBool>, MapCover, Arc<redb::Database>, Marks);
type Marks = Arc<Damage>;
#[derive(Default)]
struct Damage {
    jobs: std::sync::OnceLock<Arc<jobs_file::Live>>,
    indexes: Mutex<BTreeSet<(VectorId, u32)>>,
    signal: std::sync::OnceLock<Weak<crate::system::Signal>>,
}
impl Store {
    pub(crate) fn wake_for_index(&self, signal: &Arc<crate::system::Signal>) {
        let _ = self.marks.signal.set(Arc::downgrade(signal));
    }
}

/// A read of the storage library and, in a reading process, the file that holds its commit.
type Fixed = (ReadTransaction, Option<Arc<Hold>>, Option<Pin>);

impl Held {
    /// The moment a fixed read is of. The short lock has gone before a page of it is read.
    fn view(&self, standing: &Quota, fixed: Stored<Fixed>) -> Result<View> {
        let opened = fixed.and_then(|(read, hold, pin)| {
            let (fresh, named) = (&self.quota, "pinned view");
            let roots = (standing.lease(0, named)?, fresh.lease(0, named)?);
            let place = (self.folder.clone(), self.dir.clone(), self.backend.clone());
            let moment = CommittedTables::open(Tables::Read(&read, roots), place, pin)?;
            Ok((moment, hold))
        });
        let (moment, hold) = opened.map_err(|e| failure::failed(&self.folder, "read", e))?;
        Ok(View {
            tables: Arc::new(moment),
            read: None,
            ends: None,
            hold,
        })
    }
}

impl Viewing for Store {
    /// Writing views count their pins in memory until dropped.
    fn view_on(&self, standing: &Quota, _alone: bool) -> Result<View> {
        let fixed = (|| -> Stored<Fixed> {
            let mut held = locked(&self.pins);
            let read = self.data().begin_read()?;
            let commit = read.commit_id();
            let pin = held
                .get(&commit)
                .and_then(Weak::upgrade)
                .unwrap_or_else(|| {
                    let pin = Arc::new(AtomicBool::new(false));
                    held.retain(|_, pin| pin.strong_count() != 0);
                    held.insert(commit, Arc::downgrade(&pin));
                    pin
                });
            Ok((
                read,
                None,
                Some((
                    pin,
                    self.held.maps.clone(),
                    self.data().clone(),
                    self.marks.clone(),
                )),
            ))
        })();
        self.held.view(standing, fixed)
    }
}

/// Whether a writer's store can still be read, for a reader opened through that writer: no
/// commit of it unwound, no write, sync or length of it failed and no growth was left uncut.
/// Weak, and never of the storage library's handle, so it keeps nothing of the store and
/// never holds up its close; once the writer has let its store go a reopen answers for itself.
#[derive(Clone)]
pub(crate) struct Health(Weak<(Mutex<PeakLease>, AtomicBool, Failures)>, Arc<Path>);

impl Health {
    pub(crate) fn valid(&self) -> Result<()> {
        self.0
            .upgrade()
            .map_or(Ok(()), |maps| sound(&maps, &self.1))
    }
}

fn sound(maps: &MapCover, at: &Path) -> Result<()> {
    if maps.2.broken.load(AtomicOrdering::Acquire) {
        return Err(Error::StoreCorrupted {
            path: at.to_path_buf(),
            reason: "a commit did not finish; reopen the store to recover".into(),
        });
    }
    if maps.2.io.get().is_some() {
        return Err(failure::failed(at, "read", redb::StorageError::PreviousIo));
    }
    folder::sound(maps).map_err(|e| failure::failed(at, "read", e))
}

impl Drop for Store {
    fn drop(&mut self) {
        self.take_file();
    }
}

impl Store {
    fn data(&self) -> &Arc<redb::Database> {
        self.data.as_ref().unwrap()
    }

    // A view may outlive the folder locks. While we still hold our reference, bar
    // the storage library's eventual close from writing over a later writer.
    fn take_file(&mut self) -> Option<redb::Database> {
        match Arc::try_unwrap(self.data.take()?) {
            Ok(file) => Some(file),
            Err(_held) => {
                self.held.maps.2.closed.store(true, AtomicOrdering::Release);
                None
            }
        }
    }

    pub(crate) fn valid(&self) -> Result<()> {
        sound(&self.held.maps, &self.held.folder)
    }

    pub(crate) fn health(&self) -> Health {
        Health(Arc::downgrade(&self.held.maps), self.held.folder.clone())
    }

    /// Close a file we hold alone. With views outstanding the next open recovers it.
    pub(crate) fn close(mut self) -> Result<()> {
        let Some(data) = self.take_file() else {
            return Ok(());
        };
        let first = self
            .held
            .maps
            .2
            .io
            .get()
            .map(|e| io::Error::new(e.kind(), e.to_string()));
        data.close()
            .map_err(|e| first.map_or_else(|| failure::Failed::from(e), failure::Failed::from))
            .map_err(|e| failure::failed(&self.held.folder, "close", e))
    }

    /// The writer's open has returned: a later open of this store from its thread is refused
    /// at once, as one from any other thread with nothing to wait with is.
    pub(crate) fn admitted(&self) {
        self.here.admitted();
    }

    pub(crate) fn created(&self) -> bool {
        self.created
    }

    pub(crate) fn past_damage(&self) -> bool {
        self.data().opened_past_damaged_commit()
    }

    /// Opens the folder for writing, creating the store if the folder is missing or empty.
    ///
    /// Waits for the folder's `lock` and holds it for the life of the value.
    /// Clears what a killed reader or writer left behind.
    ///
    /// Reserves the page cache from `quota`: the cache the quota's limit calls for, and with
    /// no limit there the cache that the limit the store remembers calls for. The caller sets
    /// the remembered limit on the quota afterwards, and the cache fits under it.
    ///
    /// A store the open creates keeps its temporary name until the caller names it with
    /// [`Unnamed::publish_new_file`], or at once with [`Self::publish_new_file`].
    pub(crate) fn open_for_writing<'a>(
        folder: &Path,
        quota: &Quota,
        options: impl Into<WriteOpenOptions<'a>>,
    ) -> Result<(Store, Unnamed)> {
        let options = options.into();
        let cache = writer_page_cache_bytes(quota.ceiling().into());
        folder::writing(folder, quota, &options, cache)
    }

    /// The store just opened, named `data` if the open created it.
    pub(crate) fn publish_new_file((store, unnamed): (Store, Unnamed)) -> Result<Store> {
        unnamed.publish_new_file(&store).map(|()| store)
    }

    /// Refuses a ceiling below cache, transactions and answers plus the room to commit one
    /// setting, naming the smallest limit. It changes nothing: the caller commits the limit,
    /// which is in force once committed. Cache size changes at next open; UNLIMITED is accepted.
    pub(crate) fn count_cache_under(&self, limit: Option<u64>) -> Result<()> {
        let smallest = self.held.quota.used() + SETTING_COMMIT_BYTES;
        match limit {
            Some(limit) if limit < smallest => Err(Error::MemoryLimitExceeded {
                subsystem: "store",
                operation: "set_limit",
                requested_bytes: smallest,
                available_bytes: limit,
                limit_bytes: limit,
                hint: "the bytes needed are the smallest limit this session can take: what it \
                       holds and room to commit one setting, as its page cache keeps the size it \
                       was opened with; for a lower limit, open the store with the limit as an \
                       open option, which sizes the page cache from the limit, and declare the \
                       limit in that session for the store to remember it",
            }),
            _ => Ok(()),
        }
    }

    /// The newest committed moment.
    pub(crate) fn view(&self) -> Result<View> {
        self.view_on(&self.held.quota, false)
    }

    pub(crate) fn cut_off(&self, before: Option<&View>) -> Result<()> {
        let before = before.map_or(0, |view| view.tables.physical);
        for (_, pin) in locked(&self.pins).range(..before) {
            if let Some(pin) = pin.upgrade() {
                pin.store(true, AtomicOrdering::Release);
            }
        }
        let failed = |e| failure::failed(&self.held.folder, "purge", e);
        let readers = self.dir.open("readers".as_ref(), Folder);
        let gate = readers.and_then(Locked::exclusive).map_err(failed)?;
        let result = folder::cut_off(&gate, self.dir.1, before);
        let room = self.room.get();
        let result = result
            .and_then(|()| perishable::sweep(&self.dir.0, room, perishable::Sweep::Before(before)));
        result.and(gate.release()).map_err(failed)
    }

    /// Copies records through bounded commits into a folder of its own beside `dest`, closes
    /// it, and moves it to `dest` in one step that refuses a `dest` made meanwhile. The source's
    /// purges wait for the move; a failure before it leaves nothing behind.
    pub(crate) fn copy_view(
        view: &View,
        dest: &Path,
        quota: &Quota,
        id: StoreId,
    ) -> Result<(u64, u64)> {
        let failed = |e| failure::failed(dest, "export", e);
        let temp = Export::beside(dest).map_err(failed)?;
        let store = temp.writer(quota, &Default::default())?;
        let readers = crate::system::open_in(
            &view.tables.dir,
            "readers".as_ref(),
            crate::system::Opening::Folder,
            true,
        );
        let gate = readers.and_then(Locked::shared);
        let gate = gate.map_err(failed)?;
        view.valid()?;
        let published = match view.copy_to(&store, quota, id) {
            // The copy's page is counted and holds its limit before a reader can find it.
            Ok(records) => view
                .setting(crate::settings::DiskLimit as usize)
                .map(|limit| store.set_disk_ceiling(crate::settings::disk_ceiling(limit)))
                .and_then(|()| store.publish(temp, dest))
                .map(|bytes| (records, bytes)),
            Err(error) => Err(error),
        };
        gate.release().map_err(failed)?;
        published
    }

    /// Writes a change set as one commit and waits for the disk.
    ///
    /// Whatever is dropped whole goes after the staged records, and takes with it those staged
    /// under its number: every row of a table with its large values, every entry of an index,
    /// or one cell of every row of a table, a storage page or a row at a time. Rows, the values kept beside them, index entries, counts, schema records, the vector
    /// part's records and numbers and the list of changed keys go in one storage transaction:
    /// after a kill either all of it is there or none. A large text or JSON value is compressed
    /// on its way in, in a buffer counted against the change set's lease while it is
    /// used. The commit takes the number the change set's transaction took, or the next after
    /// the newest commit when that is higher. The caller holds the commit lock and has laid the change set over the newest
    /// moment; one over an older moment is refused with `StoreIo` and writes nothing. Returns
    /// the commit's number.
    pub(crate) fn commit(
        &self,
        mut changes: impl std::borrow::BorrowMut<ChangeSet>,
    ) -> Result<TxId> {
        // A failure the storage library meets once it may have written, it keeps itself, and
        // `valid` reads it; a commit that unwinds is kept here.
        struct Unfinished<'a>(&'a AtomicBool);
        impl Drop for Unfinished<'_> {
            fn drop(&mut self) {
                self.0.store(true, AtomicOrdering::Release);
            }
        }
        self.fit();
        let unfinished = Unfinished(&self.held.maps.2.broken);
        let written = write::write(self.data(), changes.borrow_mut(), &self.surplus);
        std::mem::forget(unfinished);
        match written {
            Ok(commit) => Ok(TxId(commit)),
            Err(error) => {
                let error = failure::failed(&self.held.folder, "commit", error);
                let mut error = changes
                    .borrow_mut()
                    .record_write_shortfall(self.data(), error);
                if let Error::DiskLimitExceeded {
                    current_bytes,
                    limit_bytes,
                    ..
                } = &mut error
                    && let Some((used, limit)) = self.room.get().map(folder::Room::numbers)
                {
                    *current_bytes = used;
                    if let crate::types::Ceiling::Bytes(limit) = limit {
                        *limit_bytes = limit;
                    }
                }
                Err(error)
            }
        }
    }

    /// The folder's live atomic `used` counter from `room`, or `None` for an in-memory store.
    pub(crate) fn room_atomic(&self) -> Option<u64> {
        self.room.get().map(|room| room.numbers().0)
    }

    /// Under the readers gate held alone, removes dead `work/` folders, measures active backend
    /// `data` plus live `work/`, publishes that exact count into `room`, and returns the count
    /// with the held gate so no spill can reserve or release bytes while `SET DISK_LIMIT` commits.
    pub(crate) fn reconcile_room(&self) -> Result<Option<(u64, impl Drop)>> {
        let (Some(room), Some(backend)) = (self.room.get(), self.held.backend.upgrade()) else {
            return Ok(None);
        };
        let fail = |e| failure::failed(&self.held.folder, "read", e);
        let gate = self.dir.open("readers".as_ref(), Folder).map_err(fail)?;
        let alone = Locked::exclusive(gate).map_err(fail)?;
        let work =
            perishable::sweep(&self.dir.0, None, perishable::Sweep::Dead(None)).map_err(fail)?;
        let data = backend.len().map_err(fail)?;
        let total = data + work;
        room.counted(total);
        Ok(Some((total, alone)))
    }
}
