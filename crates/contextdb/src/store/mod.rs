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
//! Which files the folder has and which of them last: `folder`. How the disk limit is counted
//! across them: `disk_usage`. How a statement moves rows larger than memory to a store in
//! `spill/`: `spill`.

mod changes;
mod compaction;
mod data;
mod disk;
mod disk_usage;
mod events;
mod export;
mod file_lock;
mod maintained_count;
mod old_events;
mod sinks;
mod spill;
mod staged_over_stored;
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
mod open_for_reading;
mod open_for_writing;
mod readers;
mod record;
mod recovery;
mod unfinished_files;
mod writer_lock;
pub(crate) use recovery::{DiskMeasurement, DiskUsage};
mod jobs_file;
pub(crate) use jobs_file::{JobRow, ReportedJobs};
mod refused_maintenance;
#[cfg(test)]
pub(crate) mod tests;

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
use crate::types::{
    Damage, Error, Result, RowOperation, SortDirection, StoreId, TxId, Value, heap_bytes,
};
use crate::user_texts::{HeldByRead, MemoryHelp};
pub(crate) use changes::ChangeSet;
pub(crate) use changes::ChangedTable;
pub(crate) use changes::RowGuard;
/// The transaction's row input for trigger dispatch.
pub(crate) use changes::TriggerRow;
use changes::*;
pub(crate) use changes::{RowOps, SavedBy, SavedCommit};
pub(crate) use compaction::{COMPACTION_ROOM, RELEASE_PAGES};
use disk::{CommittedTables, Tables};
pub(crate) use disk::{DROPPED_RANGE, Record, SCHEDULE, set_ivf_being_read};
pub(crate) use drop::{BATCH, Dropped, Reclaim};
pub(crate) use events::{
    Access, ChangedRow, ChangedValues, EventRecord, EventRoute, EventScratch, PurgedRow, RowHeader,
    Saved, StoredEvent, event_bill, event_omits_column,
};
use failure::Stored;
use file_lock::Locked;
pub(crate) use folder::{
    canonical, data_identity, data_len, link_writer_sock, remove_stale_socket, unlink_writer_sock,
    writer_id, writer_sock_directory,
};
pub(crate) use keys::{
    Entry, EntryShape, KEY_LIMIT, Span, cells_end, digest, encoded_len, span, working,
};
pub(crate) use old_events::Earliest;
pub(crate) use old_events::{DELETE_BATCH_KEYS, DELETE_ROOM_KEYS, Retention, events_filling};
pub(crate) use open_for_reading::ReadStore;
pub use open_for_writing::Create;
pub(crate) use open_for_writing::WriteOpenOptions;
use readers::Hold;
pub(crate) use readers::Stamp;
pub(crate) use record::{
    join_cells, measure_cells, put_value, read_value, split_cells, value_len, value_prefix,
};
pub(crate) use refused_maintenance::{RefusedMaintenance, fnv};
pub(crate) use sinks::{
    DeliveryFailure, DoneBy, OwnedPendingId, PendingDelivery, PendingId, PendingState,
    SinkPosition, SinkRecord, read_record,
};
pub(crate) use spill::{SpillTable, StatementSpill, form};
use staged_over_stored::{overlay, staged_in};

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
fn bytes_left_for_pages(cache: u64) -> usize {
    (cache / (PAGE_BYTES + PAGE_CACHE_BOOKKEEPING_BYTES) * PAGE_BYTES) as usize
}

/// A reading store's page cache, kept only to count what it serves.
#[derive(Clone)]
pub(crate) struct PageCacheCounts(Arc<redb::ReadOnlyDatabase>);
impl PageCacheCounts {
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
const CACHE_NEEDED: &str = "page cache";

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

pub(crate) use crate::types::{IndexId, TableId};

/// The number of a maintained count, given by `schema` like an index's.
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
    /// ungrouped blocks are kept under the partition's number and the blocks of an IVF under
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
    /// The mean the binary codes of a partition's ungrouped blocks are taken from, under the
    /// partition's number.
    Mean(VectorId, u32),
    /// A row that had a slot in a block of a partition has left it: the partition's number and the
    /// row's key. The value is how many slots had been written to the partition's ungrouped blocks
    /// by then, so every slot of that key written earlier is stale.
    Departed(VectorId, u32, &'a Key),
    /// The slots a row's key holds in a partition: the partition's number and the row's key. The
    /// value is the number each slot's block is kept under, the block's and the slot's, four
    /// bytes each, low byte first, so an erasure reaches exactly the blocks that hold the key.
    SlotPlaces(VectorId, u32, &'a Key),
}

/// A record of a word index. `store` makes its key; the value is the word part's own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WordRecord<'a> {
    /// A block: the Context of each row in it, or that the row has departed. The last block is
    /// first in key order.
    Block(IndexId, u32),
    /// A row's number to its key.
    KeyOf(IndexId, u32),
    /// A row's key to the number it has now.
    NumberOf(IndexId, &'a Key),
    /// A block and a word: the rows that hold it, 3 bytes each.
    Word(IndexId, u32, &'a str),
    /// A key and a number its row had, while the words of that number's row may still stand in its
    /// block. In the order of the keys, so an erasure reaches exactly the blocks it has to.
    Departed(IndexId, &'a Key, u32),
}

impl VectorRecord<'_> {
    pub(crate) fn key(self) -> Key {
        Key(keys::vector(self))
    }
}

impl WordRecord<'_> {
    pub(crate) fn key(self) -> Key {
        Key(keys::word(self))
    }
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

    /// The key of the version of this row that `commit` left.
    pub(crate) fn version_key(&self, commit: TxId) -> Key {
        Key([&self.0[..], &commit.0.to_be_bytes()].concat())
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
    pub schema_version: Option<u32>,
    pub cells: Vec<Cell>,
    pub bytes: u64,
    /// For a kept version: its commit deleted the row or gave its key to another row.
    pub row_ended: bool,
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

/// The records of a maintained count in key order, each with its count.
pub(crate) type MaintainedCountIter<'a> = Box<dyn Iterator<Item = Result<(Key, u64)>> + 'a>;

/// The rows a change set has staged: table, key, the new row or `None` for a delete, and
/// whether the transaction found no row at the key when it first staged it. A row is its
/// values, with NULL for each large value it left where it is, and those cells with their
/// places in the row.
pub(crate) type StagedRows<'a> =
    Box<dyn Iterator<Item = (TableId, &'a Key, Option<StagedValues<'a>>, bool)> + 'a>;

/// A staged row's values, and the large cells it left where they are.
pub(crate) type StagedValues<'a> = (&'a [Value], &'a [(usize, Beside)]);

/// What a walk calls with each stored key and value, until it answers false.
pub(crate) type EachRecord<'a> = dyn FnMut(&[u8], &[u8]) -> Result<bool> + 'a;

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
            Error::CompactionRatios { .. } => self.damaged(Damage::Setting {
                said: error.message(),
            }),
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

    /// The records of a maintained count between two keys, in key order.
    fn maintained_count_groups(
        &self,
        count: CountId,
        from: Bound<&Key>,
        to: Bound<&Key>,
    ) -> Result<MaintainedCountIter<'_>>;

    /// The rows of the one group of a maintained count whose key, a value for each of the count's
    /// columns, is `key`: one lookup; 0 for a group with no record.
    fn maintained_count(&self, count: CountId, key: &Key) -> Result<u64>;

    /// How many rows the table holds at this moment. One small record, never a scan.
    fn row_count(&self, table: TableId) -> Result<u64>;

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

    /// Calls `each` with the stored key and the value of the records whose key begins with the
    /// first byte of `from`, in key order, from `from` on, until `each` answers false or there are
    /// no more. [`Read::vectors`] and [`Read::words`] read the keys.
    fn records(&self, from: &[u8], each: &mut EachRecord<'_>) -> Result<()>;

    /// Calls `each` with the vector part's records of the kind of `from`, in key order, from
    /// `from` itself or the first record after it, until `each` answers false or the kind has
    /// no more records. Records of other columns follow those of `from`'s column, so the
    /// caller stops where its own run ends.
    ///
    /// The value is lent, not copied: a block is handed over in place from the page cache, and
    /// costs one read of the file when it is not there. A partition's key tuple compares with
    /// `from` as a whole key, so the tuple of no values starts at a column's first partition.
    ///
    /// A write in progress lays its staged records over the committed ones.
    fn vectors(
        &self,
        from: VectorRecord<'_>,
        each: &mut dyn FnMut(VectorRecord<'_>, &[u8]) -> Result<bool>,
    ) -> Result<()> {
        let mut key = Key(Vec::new());
        self.records(&keys::vector(from), &mut |stored, value| {
            let record = keys::vector_of(stored, &mut key);
            each(record.ok_or_else(|| self.damaged(Damage::Record))?, value)
        })
    }

    /// Calls `each` with the records of one kind of one word index, in key order, from `from` on,
    /// until `each` answers false or there are no more. A walk over words stays in its block.
    fn words(
        &self,
        from: WordRecord<'_>,
        each: &mut dyn FnMut(WordRecord<'_>, &[u8]) -> Result<bool>,
    ) -> Result<()> {
        let start = keys::word(from);
        // The run has one kind of one index, and of the words one block.
        let run = 6 + 4 * usize::from(matches!(from, WordRecord::Word(..)));
        let mut key = Key(Vec::new());
        self.records(&start, &mut |stored, value| {
            if !stored.starts_with(&start[..run]) {
                return Ok(false);
            }
            #[cfg(test)]
            tests::WORD_RECORDS_MET.with(|met| met.set(met.get() + 1));
            let record = keys::word_of(stored, &mut key);
            each(record.ok_or_else(|| self.damaged(Damage::Record))?, value)
        })
    }

    /// One of the numbers kept for the vector part; zero when it was never put.
    fn vector_number(&self, number: VectorNumber) -> Result<u64>;

    /// The refusal of a record that its own bytes, or the records it goes with, do not
    /// support: `StoreCorrupted`, naming the store's folder, with this reason. A part that
    /// keeps records of its own tells the damage it finds in them with this.
    fn damaged(&self, reason: Damage) -> Error;
}

/// What `read` gives for the value of one record of the vector part or of a word index, `None` when
/// the record is not there.
pub(crate) fn kept<T>(
    from: &dyn Read,
    key: &Key,
    mut read: impl FnMut(&[u8]) -> T,
) -> Result<Option<T>> {
    #[cfg(test)]
    tests::WORD_RECORDS_MET.with(|met| met.set(met.get() + 1));
    let mut found = None;
    from.records(&key.0, &mut |first, value| {
        found = (first == key.0).then(|| read(value));
        Ok(false)
    })?;
    Ok(found)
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
    /// with this view's clones alone. `None` for a writer's own view but a copy's, and in a
    /// read-only folder, where the store's lock held shared protects every moment for as long as the reading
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
    /// This view, whose every read is refused once the store is closing.
    pub(crate) fn until(self, stop: &Arc<crate::system::Signal>) -> View {
        View {
            ends: Some(stop.clone()),
            ..self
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
        schema_version: row.written,
        bytes,
        row_ended: false,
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
type DataFileState = Arc<(Mutex<PeakLease>, AtomicBool, Failures)>;

/// What a writer met that leaves its store unreadable until it is opened again: a write, sync
/// or length of its data file that failed, and a commit that unwound once it may have written.
/// Kept beside the page maps, so a reader opened through the writer asks without holding the
/// storage library's handle.
#[derive(Default)]
struct Failures {
    io: std::sync::OnceLock<io::Error>,
    broken: AtomicBool,
    /// The store's path, once its writer has let go of it.
    closed: std::sync::OnceLock<std::path::PathBuf>,
}

/// What a store holds of its folder however it is held: the page maps' memory, the folder's
/// path, the quota the page cache is reserved from, and that cache.
struct Held {
    state: DataFileState,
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

/// The file of a store an open created and its own `disk_usage` page, kept under temporary names
/// until [`Self::publish_new_file`] renames them to `data` and `disk_usage`. Dropped before then,
/// both are removed, and the `data` and `disk_usage` that `Create::Fresh` would replace are left as
/// they are. It holds nothing for a store that was already there.
pub(crate) struct Unnamed(Option<unfinished_files::Creating>);

impl Unnamed {
    /// Renames the created file to `data` and its own page, counted since the open, to
    /// `disk_usage`, and flushes the folder, while holding the exclusive lock on the `readers`
    /// folder so no reader opens the store halfway through. Does nothing for a store that was
    /// already there.
    pub(crate) fn publish_new_file(self, store: &Store) -> Result<()> {
        let Some(creating) = self.0 else {
            return Ok(());
        };
        let failed = |e| failure::failed(&store.held.folder, "open", e);
        let gate = store.dir.open("readers".as_ref(), Folder);
        let gate = gate.and_then(Locked::exclusive).map_err(failed)?;
        unfinished_files::name_created(&store.dir, creating).map_err(failed)?;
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
    claim: writer_lock::Claim,
    created: bool,
    dir: crate::system::Folder,
    marks: Marks,
    /// The fewest free pages a commit left itself since the tidy-up last looked.
    surplus: Mutex<Option<u64>>,
    /// The writer's copy of the folder's `refused_maintenance` file, and whether the file holds it.
    refused_maintenance: Mutex<(RefusedMaintenance, bool)>,
    /// The folder's two numbers, once counted.
    disk_usage: Arc<std::sync::OnceLock<disk_usage::SharedDiskUsage>>,
    held: Held,
}

/// One shared token per pinned writer commit; weak entries do not prolong a view's life.
type Pins = Mutex<BTreeMap<u64, Weak<AtomicBool>>>;
/// A writer's moment holds its pin, its failures, the data file, and the damaged IVFs it met.
type Pin = (Arc<AtomicBool>, DataFileState, Arc<redb::Database>, Marks);
type Marks = Arc<Marked>;
#[derive(Default)]
struct Marked {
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
type HeldRead = (ReadTransaction, Option<Arc<Hold>>, Option<Pin>);

impl Held {
    /// The moment a held read is of. The short lock has gone before a page of it is read.
    fn view(&self, standing: &Quota, held_read: Stored<HeldRead>) -> Result<View> {
        let opened = held_read.and_then(|(read, hold, pin)| {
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
        self.view_from(standing, |data| Ok(data.begin_read()?))
    }
}

impl Store {
    /// A view of the newest commit, though it may still wait for the disk. Only who holds the
    /// commit lock may see it.
    pub(crate) fn view_with_unsaved_commits(&self, standing: &Quota) -> Result<View> {
        self.view_from(
            standing,
            |data| Ok(data.begin_read_including_non_durable()?),
        )
    }

    /// A view of the commit that `begin_read` begins on.
    fn view_from(
        &self,
        standing: &Quota,
        begin_read: fn(&redb::Database) -> Stored<redb::ReadTransaction>,
    ) -> Result<View> {
        let held_read = (|| -> Stored<HeldRead> {
            let mut held = locked(&self.pins);
            let read = begin_read(self.data())?;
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
                    self.held.state.clone(),
                    self.data().clone(),
                    self.marks.clone(),
                )),
            ))
        })();
        self.held.view(standing, held_read)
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
            .map_or(Ok(()), |state| sound(&state, &self.1))
    }
}

fn sound(state: &DataFileState, at: &Path) -> Result<()> {
    if state.2.broken.load(AtomicOrdering::Acquire) {
        return Err(Error::CommitNotFinished {
            path: at.to_path_buf(),
        });
    }
    if state.2.io.get().is_some() {
        return Err(failure::failed(at, "read", redb::StorageError::PreviousIo));
    }
    data::sound(state).map_err(|e| failure::failed(at, "read", e))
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
                let _ = self.held.state.2.closed.set(self.held.folder.to_path_buf());
                None
            }
        }
    }

    pub(crate) fn valid(&self) -> Result<()> {
        sound(&self.held.state, &self.held.folder)
    }

    pub(crate) fn health(&self) -> Health {
        Health(Arc::downgrade(&self.held.state), self.held.folder.clone())
    }

    /// Close a file we hold alone. With views outstanding the next open recovers it.
    pub(crate) fn close(mut self) -> Result<()> {
        let Some(data) = self.take_file() else {
            return Ok(());
        };
        let first = self
            .held
            .state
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
    pub(crate) fn finish_opening(&self) {
        self.claim
            .set(writer_lock::Local::Holding { admitting: None });
    }

    pub(crate) fn created(&self) -> bool {
        self.created
    }

    pub(crate) fn past_damage(&self) -> bool {
        self.data().opened_past_damaged_commit()
    }

    /// The store just opened, named `data` if the open created it.
    pub(crate) fn publish_new_file((store, unnamed): (Store, Unnamed)) -> Result<Store> {
        unnamed.publish_new_file(&store).map(|()| store)
    }

    /// Refuses a ceiling below cache, transactions and answers plus the room to commit one
    /// setting, naming the smallest limit. It changes nothing: the caller commits the limit,
    /// which is in force once committed. Cache size changes at next open; UNLIMITED is accepted.
    pub(crate) fn check_memory_limit_covers_use(&self, limit: Option<u64>) -> Result<()> {
        let smallest = self.held.quota.used() + SETTING_COMMIT_BYTES;
        match limit {
            Some(limit) if limit < smallest => Err(Error::MemoryLimitExceeded {
                operation: "set_limit",
                requested_bytes: smallest,
                available_bytes: limit,
                limit_bytes: limit,
                help: MemoryHelp::OpenWithLimit,
            }),
            _ => Ok(()),
        }
    }

    /// The newest committed moment.
    pub(crate) fn view(&self) -> Result<View> {
        self.view_on(&self.held.quota, false)
    }

    /// The newest committed moment for a copy, which a write short of disk ends and a `PURGE` cuts
    /// off as it does a read session's: it is kept by a file in `readers/` and not by a pin.
    pub(crate) fn view_to_copy(&self) -> Result<View> {
        let held_read = (|| -> Stored<HeldRead> {
            let readers = self.dir.open("readers".as_ref(), Folder)?;
            let gate = Locked::shared(&readers)?;
            let read = self.data().begin_read()?;
            let hold = Hold::take(&gate, read.commit_id())?;
            gate.release()?;
            let pin = (
                Arc::default(),
                self.held.state.clone(),
                self.data().clone(),
                self.marks.clone(),
            );
            Ok((read, Some(Arc::new(hold)), Some(pin)))
        })();
        self.held.view(&self.held.quota, held_read)
    }

    /// Cuts off every reader with a file in `readers/`, of any program, for a `PURGE` about to be
    /// saved. Answers that folder, held alone so that none begins before the save is over, and the
    /// newest moment.
    fn cut_off_readers(&self) -> Result<(Locked, u64)> {
        let cut_off = || -> Stored<_> {
            let gate = Locked::exclusive(self.dir.open("readers".as_ref(), Folder)?)?;
            let newest = redb::ReadableDatabase::begin_read(&**self.data())?.commit_id();
            readers::cut_off(&gate, self.dir.1, u64::MAX)?;
            Ok((gate, newest))
        };
        cut_off().map_err(|e| failure::failed(&self.held.folder, "purge", e))
    }

    /// Cuts off the views that this program has of the moments up to `last`. It cannot fail.
    pub(crate) fn cut_off_views(&self, last: u64) {
        for (_, pin) in locked(&self.pins).range(..=last) {
            if let Some(pin) = pin.upgrade() {
                pin.store(true, AtomicOrdering::Release);
            }
        }
    }

    /// Cuts to no bytes the temporary files of the statements on a moment before `before`.
    pub(crate) fn cut_temporary_files(&self, before: &View) -> Result<()> {
        let cut = || {
            let gate = Locked::exclusive(self.dir.open("readers".as_ref(), Folder)?)?;
            let how = spill::Sweep::Before(before.tables.physical);
            spill::sweep(&self.dir.0, self.disk_usage.get(), how)?;
            gate.release()
        };
        cut().map_err(|e| failure::failed(&self.held.folder, "purge", e))
    }

    /// Writes a change set as one commit and waits for the disk.
    ///
    /// Whatever is dropped whole goes after the staged records, and takes with it those staged
    /// under its number: every row of a table with its large values, every entry of an index, or
    /// one cell of every row of a table, a storage page or a row at a time. Rows, the values kept
    /// beside them, index entries, counts, schema records, the vector part's records and numbers
    /// and the list of changed keys go in one storage transaction: after a kill either all of it
    /// is there or none. A large text or JSON value is compressed on its way in, in a buffer
    /// counted against the change set's lease while it is used. The commit takes the number the
    /// change set's transaction took, or the next after the newest commit when that is higher.
    /// The caller holds the commit lock and has laid the change set over the newest moment; one
    /// over an older moment is refused with `StoreIo` and writes nothing. Returns once the commit
    /// is on the disk, and with it every commit that waited for one.
    pub(crate) fn commit(
        &self,
        mut changes: impl std::borrow::BorrowMut<ChangeSet>,
    ) -> Result<SavedCommit> {
        let (changes, commit) = (changes.borrow_mut(), |write: WriteTransaction| {
            write.commit().map(|()| redb::SyncedBy::ThisCommit)
        });
        let _itself = self.commit_by(changes, commit)?;
        Ok(SavedCommit(changes.commit_number()))
    }

    /// The same, but it leaves the wait for the disk to the next commit where that one is sure to
    /// have room.
    pub(crate) fn commit_in_group(&self, changes: &mut ChangeSet) -> Result<SavedBy> {
        let synced_by = self.commit_by(changes, WriteTransaction::commit_in_group)?;
        Ok(match synced_by {
            redb::SyncedBy::ThisCommit => SavedBy::ThisCommit(SavedCommit(changes.commit_number())),
            redb::SyncedBy::NextCommit => SavedBy::NextCommit,
        })
    }

    fn commit_by(&self, changes: &mut ChangeSet, commit: write::Commit) -> Result<redb::SyncedBy> {
        self.refresh_data_size_limit()?;
        let written = self.mark_broken_on_panic(|| {
            let cut_off_readers = || self.cut_off_readers();
            write::write(self.data(), changes, &self.surplus, cut_off_readers, commit)
        });
        match written {
            Ok(synced_by) => Ok(synced_by),
            Err(error) => {
                let error = failure::failed(&self.held.folder, "commit", error);
                let mut error = changes.record_write_shortfall(self.data(), error);
                if let Error::DiskLimitExceeded {
                    current_bytes,
                    limit_bytes,
                    ..
                } = &mut error
                    && let Some((used, limit)) = self
                        .disk_usage
                        .get()
                        .map(disk_usage::SharedDiskUsage::numbers)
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

    /// Runs a commit. If it unwinds, the store takes no more writes. A failure the storage library
    /// meets once it may have written, it keeps itself. `valid` reads both.
    fn mark_broken_on_panic<T>(&self, commit: impl FnOnce() -> T) -> T {
        struct Unfinished<'a>(&'a AtomicBool);
        impl Drop for Unfinished<'_> {
            fn drop(&mut self) {
                self.0.store(true, AtomicOrdering::Release);
            }
        }
        let unfinished = Unfinished(&self.held.state.2.broken);
        let done = commit();
        std::mem::forget(unfinished);
        done
    }

    /// Whether commits wait for the next one to put them on the disk. Asked under the commit lock,
    /// or by who gives it up, before the next one can take it.
    pub(crate) fn has_unsaved_commits(&self) -> Result<bool> {
        let waits = self.data().has_pending_non_durable_commit();
        waits.map_err(|e| failure::failed(&self.held.folder, "commit", e))
    }

    /// Puts the commits that wait on the disk, by a commit of nothing, and returns the newest.
    /// Refused for room, it changes nothing and the store goes on.
    pub(crate) fn save_unsaved_commits(&self) -> Result<SavedCommit> {
        self.commit_to_reclaim_freed_pages()
    }

    /// What a write is told whose commit could not be put on the disk.
    pub(crate) fn unfinished_commit_error(&self) -> Error {
        let path = self.held.folder.to_path_buf();
        let not_finished = Error::CommitNotFinished { path };
        self.valid().err().unwrap_or(not_finished)
    }

    /// Ends the reads, of any program, that hold what `held` says of the disk a write is short of,
    /// and says whether any of it came free: the temporary files of all of them, or the old rows
    /// of the read sessions and cursors that alone keep freed pages. The next read of each is
    /// refused.
    ///
    /// The caller holds the commit lock and has begun nothing in storage. With a `deadline` it
    /// waits until then for the lock on `readers/` and for each reader at work, which looks every
    /// 64 KiB it reads. Without one, whoever is at work is passed by. What runs on this writer
    /// itself is not ended.
    pub(crate) fn end_reads(
        &self,
        held: HeldByRead,
        deadline: Option<std::time::SystemTime>,
    ) -> Result<bool> {
        let clock = crate::system::machine_clock();
        let within = WriteOpenOptions {
            deadline: deadline.or(Some(std::time::UNIX_EPOCH)),
            ..Default::default()
        };
        let alone = |file| Locked::exclusive_within(file, &within, &*clock).map(|taken| taken.ok());
        let ended = || -> Stored<bool> {
            if !match held {
                HeldByRead::TemporaryFiles => self.temporary_files(),
                HeldByRead::OldRows => self.readers_hold()?,
            } {
                return Ok(false);
            }
            let readers = self.dir.open("readers".as_ref(), Folder)?;
            let gate = alone(readers.try_clone()?)?;
            // Someone was stopped with it: those at work are told all the same.
            if gate.is_none() && deadline.is_none() {
                return Ok(false);
            }
            let (mut gone, told) = match held {
                HeldByRead::TemporaryFiles => {
                    let counted = self.used_bytes_counted();
                    let how = spill::Sweep::Reads {
                        cuts: gate.is_some(),
                    };
                    spill::sweep(&self.dir.0, self.disk_usage.get(), how)?;
                    (self.used_bytes_counted() < counted, Vec::new())
                }
                HeldByRead::OldRows => {
                    // A page freed after the oldest moment this writer still reads stays all the
                    // same.
                    let newest = redb::ReadableDatabase::begin_read(&**self.data())?.commit_id();
                    let pinned = locked(&self.pins);
                    let oldest = pinned.iter().find(|(_, pin)| pin.strong_count() > 0);
                    let before = oldest.map_or(newest, |(&at, _)| at.min(newest));
                    drop(pinned);
                    let readers = (&readers, gate.is_some());
                    readers::end_older(readers, self.dir.1, before, deadline.is_some())?
                }
            };
            gate.map_or(Ok(()), Locked::release)?;
            for file in told {
                gone |= alone(file)?.is_some();
            }
            Ok(gone)
        };
        ended().map_err(|e| failure::failed(&self.held.folder, "write", e))
    }

    /// Whether there are temporary files in `spill/`, of reads or of statements that write.
    pub(crate) fn temporary_files(&self) -> bool {
        let data = self.held.backend.upgrade().and_then(|data| data.len().ok());
        self.used_bytes_counted() > data
    }
}
