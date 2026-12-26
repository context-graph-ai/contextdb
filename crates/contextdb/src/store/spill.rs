//! The store a statement moves its working rows to when they do not fit in its memory.
//!
//! A sort, a GROUP BY, a DISTINCT, the right side of a join, a WITH name, an IN list, a graph
//! walk and a cursor's answer each hold rows while a statement runs. When memory runs short, a
//! holder writes its rows to a store in the database's `spill/` folder. A statement has at most one
//! such store open at a time: the first holder to move opens it, overlapping holders share it
//! (each in a table of its own), and its folder and opening charge (page cache, page maps of its
//! first 4 GiB, and a 64 KiB batch: about 1.06 MiB) are released when the last active holder
//! drops. While it stays open, each additional holder pays only its own 64 KiB batch. A holder
//! reads its table a bounded piece at a time and keeps no read open between pieces, so one table
//! can be read while another is written.
//!
//! The store lives in `spill/<commit>-<pid>-<seq>/`. The sequence counts stores in this process.
//! A live store holds its `lock`; open and spill sweep folders without a live owner. A PURGE
//! truncates older stores under the readers gate, which each step holds shared, and so does a
//! write that is short of disk with the stores of reads.
//! Nothing is synced or recovered. The last holder drops the store and gives back its room.
//! The disk limit counts `data` and `spill/` together.
#[cfg(test)]
mod tests;

use super::data::{DataFile, Plain};
use super::disk_usage::SharedDiskUsage;
use super::failure::Failed;
use super::record::spill_row as row;
use super::unfinished_files::RemovedUnlessKept;
use super::*;
use crate::policy::{IfStopped, Kind, Then, if_stopped};
use crate::system::{self, Opening};
use crate::types::Damage;
use crate::user_texts::HeldByRead;
use redb::ReadableTable as _;
use std::os::unix::fs::FileExt as _;
use std::sync::{PoisonError, atomic::AtomicU32};

/// Page-cache budget (256 KiB, one per statement spill store) and flush/scan batch target
/// (64 KiB, one per holder; large rows and `put_new` still write singly). Guesstimate: small
/// enough that spilling does not consume the RAM it is trying to free, large enough to batch
/// small rows.
const CACHE: u64 = 256 * crate::types::KIB;
const WRITE: usize = (64 * crate::types::KIB) as usize;
const LENGTH_BYTES: usize = size_of::<u64>();
/// What a store takes to open and write its first batch: its page cache, the page maps of its
/// first 4 GiB, and the batch.
pub(crate) const OPENING: u64 = CACHE + super::writer_file_index_bytes(0) + WRITE as u64;

type Rows<'t> = redb::Table<'t, &'static [u8], &'static [u8]>;
type Each<'e> = dyn FnMut(Vec<Value>, u64, &mut Lease) -> Result<bool> + 'e;

/// `name` in the open folder `dir`, never through a link.
fn at(dir: &File, name: impl AsRef<std::ffi::OsStr>, how: Opening) -> io::Result<File> {
    system::open_in(dir, name.as_ref(), how, true)
}

/// A statement's room in `spill/`: its view, and the store its holders move to while one of
/// them is there, opened by the first to move and removed with the last of their tables.
pub(crate) struct StatementSpill<'v> {
    view: &'v View,
    store: Mutex<Weak<Store>>,
    /// Whether it ends when a write is short of disk, as `policy` says of whose it is.
    gives_way: bool,
}

impl<'v> StatementSpill<'v> {
    pub(crate) const OPENING: u64 = OPENING;

    /// The room of a statement that reads.
    pub(crate) fn new(view: &'v View) -> Self {
        Self::of(Kind::Read, view)
    }

    pub(crate) fn of(kind: Kind, view: &'v View) -> Self {
        StatementSpill {
            view,
            store: Mutex::new(Weak::new()),
            gives_way: matches!(
                if_stopped(kind),
                IfStopped::CanBeDoneAgain {
                    disk_short: Then::Ends,
                    ..
                }
            ),
        }
    }

    fn store(&self) -> std::sync::MutexGuard<'_, Weak<Store>> {
        self.store.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether a streaming write may try an early `IN`-list spill: permitted when the disk limit
    /// is unlimited or unreadable, or when a known finite limit has at least `WRITE_RESERVE_CAP`
    /// (16 MiB) remaining (declined if usage cannot be measured). Distinct from
    /// `disk_usage::write_reserve` (`min(limit / 10, cap)`): on a 40 MiB limit the write reserve is
    /// 4 MiB while this heuristic still asks for 16 MiB remaining. Neither check guarantees that
    /// the next commit fits.
    pub(crate) fn ample_room(&self) -> bool {
        use crate::store::Read as _;
        let Ok(n) = self.view.setting(crate::settings::DiskLimit as usize) else {
            return true;
        };
        let Some(limit) = crate::settings::disk_ceiling(n).bytes() else {
            return true;
        };
        self.view
            .folder_bytes()
            .is_ok_and(|used| limit.saturating_sub(used) >= super::disk_usage::WRITE_RESERVE_CAP)
    }

    /// What a holder needs free to move: a store's opening, or once it is open, a batch.
    pub(crate) fn opening(&self) -> u64 {
        [OPENING, WRITE as u64][usize::from(self.store().strong_count() > 0)]
    }

    /// A table of its own in the statement's store, opened first if it is not. Each value of a
    /// key is greatest first where `descending` says; a refusal names `operation`.
    pub(crate) fn table(
        &self,
        lease: &mut Lease,
        (descending, operation): (&[bool], &'static str),
    ) -> Result<SpillTable> {
        let mut open = self.store();
        let store = match open.upgrade() {
            Some(store) => store,
            None => Arc::new(Store::open(self.view, self.gives_way, lease, operation)?),
        };
        *open = Arc::downgrade(&store);
        // A gate of its own: a table's step may run inside another's, whose lock it must keep.
        let gate = at(&self.view.tables.dir, "readers", Folder);
        Ok(SpillTable {
            gate: gate.map_err(|e| failure::failed(self.view.folder(), operation, e))?,
            table: store
                .tables
                .fetch_add(1, AtomicOrdering::Relaxed)
                .to_string(),
            store,
            operation,
            descending: descending.to_vec(),
            lease: lease.split(0),
            batch: (Vec::new(), 0),
            forms: Vec::new(),
            width: 0,
        })
    }
}

/// The one byte in a store's `lock` file, there from the start, since a full disk has no room for
/// it later: whether the store gives way to a write short of disk, and that it did.
const STAYS: [u8; 1] = *b"!";
const GIVES_WAY: [u8; 1] = *b".";
const ENDED: [u8; 1] = *b"x";

/// A statement's store in `spill/`. Dropped, it removes its folder.
struct Store {
    /// The storage transaction, dropped before its store; the file, its page maps' memory, a
    /// flag that closes it to writes, and the folder's page.
    store: Option<(WriteTransaction, redb::Database)>,
    file: DataFile,
    folder: (File, String),
    gate: File,
    view: View,
    lock: Locked,
    /// The page cache.
    _cache: Lease,
    /// How many tables were given out.
    tables: AtomicU32,
}

/// One holder's table in its statement's store, and the rows it has not yet written there.
pub(crate) struct SpillTable {
    store: Arc<Store>,
    gate: File,
    table: String,
    /// What the holder is, which a refusal names.
    operation: &'static str,
    descending: Vec<bool>,
    /// The batch of rows not yet written, as its capacity, and how many of the last rows to
    /// remove once it is written.
    lease: Lease,
    batch: (Vec<u8>, u64),
    /// The form each place of a key written or looked for has held, 0 for none yet; a row's
    /// values.
    forms: Vec<u8>,
    width: usize,
}

impl Store {
    /// A store of its own in `spill/` of the folder `view` holds open, made under the readers
    /// gate held shared. Its page cache, and the page maps of its first 4 GiB (768 KiB), are
    /// charged to `lease`'s quota. A refusal names `operation`.
    fn open(
        view: &View,
        gives_way: bool,
        lease: &mut Lease,
        operation: &'static str,
    ) -> Result<Store> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let mut lease = lease.split(0);
        let made = (|| -> Stored<Store> {
            let dir = &view.tables.dir;
            let (gate, usage) = (
                at(dir, "readers", Folder)?,
                SharedDiskUsage::open_for_spill(dir)?,
            );
            // What programs that died left goes first, when no step of any program is running.
            if let Ok(Ok(alone)) = Locked::try_exclusive(&gate) {
                let backend = view.tables.backend.upgrade();
                sweep(dir, Some(&usage), Sweep::Dead(backend.as_deref()))?;
                alone.release()?;
            }
            let held = Locked::shared(&gate)?;
            view.valid()?;
            // One made by another program meanwhile is the same folder.
            match system::create_dir_in(dir, "spill".as_ref(), 0o700) {
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
                made => made?,
            }
            let spill = at(dir, "spill", Folder)?;
            let n = NEXT.fetch_add(1, AtomicOrdering::Relaxed);
            let name = format!("{}-{}-{n}", view.tables.physical, std::process::id());
            system::create_dir_in(&spill, name.as_ref(), 0o700)?;
            let removed = RemovedUnlessKept::within(spill.try_clone()?, name.as_ref(), true);
            let made = at(&spill, &name, Folder)?;
            let lock = Locked::exclusive(at(&made, "lock", Opening::Private)?)?;
            lock.write_all_at(if gives_way { &GIVES_WAY } else { &STAYS }, 0)?;
            let data = at(&made, "data", Opening::Private)?;
            let plain = Arc::new(Plain(data.try_clone()?, false));
            lease.grow(CACHE)?;
            let state = Arc::new((Mutex::new(lease.peak_lease()), false.into(), <_>::default()));
            let file = DataFile(plain, state, Arc::new(usage.into()), Arc::new(data));
            let opened = (|| -> Stored<_> {
                let mut data = redb::Builder::new();
                let data = data.set_cache_size(super::bytes_left_for_pages(CACHE));
                let data = data.create_with_backend(file.clone())?;
                Ok((data.begin_write()?, data))
            })();
            let store = Some(opened.inspect_err(|_| emptied(&file))?);
            removed.keep();
            drop(held);
            let (view, _cache, tables) = (view.clone(), lease, AtomicU32::new(0));
            let folder = (spill, name);
            Ok(Store {
                store,
                file,
                folder,
                gate,
                view,
                lock,
                _cache,
                tables,
            })
        })();
        made.map_err(|e| failure::failed(view.folder(), operation, e))
    }

    /// Whether it may go on: refused, and closed to writes, once a `PURGE` or a write short of
    /// disk has ended it. The caller holds the readers gate.
    fn valid(&self) -> Result<()> {
        let mut mark = [0];
        let read = |()| match self.lock.read_exact_at(&mut mark, 0) {
            Ok(()) if mark == ENDED => Err(crate::types::Error::ReadEndedForWrite {
                held: HeldByRead::TemporaryFiles,
            }),
            Ok(_) => Ok(()),
            Err(e) => Err(failure::failed(self.view.folder(), "read", e)),
        };
        let whole = self.view.valid().and_then(read);
        whole.inspect_err(|_| self.file.1.1.store(true, AtomicOrdering::Release))
    }
}

impl SpillTable {
    /// Puts `row` under `key`, `bytes` being what the statement counts for it. Refused, with
    /// nothing put, for a key whose bytes do not find what SQL calls equal (see `mixes`).
    pub(crate) fn put(&mut self, key: &[Value], row: &[Value], bytes: u64) -> Result<()> {
        self.batched(key, row, bytes)?;
        match self.batch.0.len() >= WRITE {
            true => self.flush(),
            false => Ok(()),
        }
    }

    /// Adds `row` under `key` to the batch, as `put` does, writing nothing.
    fn batched(&mut self, key: &[Value], row: &[Value], bytes: u64) -> Result<()> {
        self.note(key)?;
        // The batch is given 64 KiB once and grows only for a row larger than what is left.
        let (batch, width) = (&mut self.batch.0, row.len());
        let (at, cells) = (batch.len(), row.iter().map(value_len).sum::<usize>() + 8);
        let [form, scratch] = keys::working_len(key);
        let need = (at + 2 * LENGTH_BYTES + form + cells).max(WRITE);
        if need > batch.capacity() {
            self.lease.grow((need - batch.capacity()) as u64)?;
            batch.reserve_exact(need - at);
        }
        // The lists JSON objects' pairs are ordered in while the key is written, then freed.
        let mut sorting = self.lease.split(0);
        sorting.grow(scratch as u64)?;
        batch.extend([0; LENGTH_BYTES]);
        let ordered = working(batch, key, &self.descending);
        drop(sorting);
        if !ordered {
            batch.truncate(at);
            return Err(unordered());
        }
        let start = at + LENGTH_BYTES;
        let len = batch_length(batch.len() - start);
        batch[at..start].copy_from_slice(&len);
        batch.extend_from_slice(&batch_length(cells));
        batch.extend_from_slice(&bytes.to_be_bytes());
        row.iter().for_each(|value| put_value(batch, value));
        self.width = width;
        Ok(())
    }

    /// Removes the row that comes last, once the rows before it are written.
    pub(crate) fn pop_last(&mut self) {
        self.batch.1 += 1;
    }

    /// Writes the batch, then removes as many rows from the end as were asked: the same rows as
    /// removing each after the put before it, since the last of more rows is never earlier.
    pub(crate) fn flush(&mut self) -> Result<()> {
        let (mut rest, pops) = (&self.batch.0[..], std::mem::take(&mut self.batch.1));
        self.step(|rows| {
            while !rest.is_empty() {
                rows.insert(take(&mut rest), take(&mut rest))?;
            }
            (0..pops).try_for_each(|_| rows.pop_last().map(drop))?;
            Ok(())
        })?;
        self.batch.0.clear();
        Ok(())
    }

    /// Writes `row` under `key` at once, in one step, unless a row is there, and answers
    /// whether it was written; the batch holds nothing else.
    pub(crate) fn put_new(&mut self, key: &[Value], row: &[Value], bytes: u64) -> Result<bool> {
        self.batched(key, row, bytes)?;
        let mut rest = &self.batch.0[..];
        let new = self.step(|rows| {
            let (key, value) = (take(&mut rest), take(&mut rest));
            let new = rows.get(key)?.is_none();
            if new {
                rows.insert(key, value)?;
            }
            Ok(new)
        });
        self.batch.0.clear();
        new
    }

    /// Whether a row is under `key`, its row not read, once the batch is written; refused for
    /// a key as `put` refuses it.
    pub(crate) fn has<'v>(
        &self,
        key: impl IntoIterator<Item = &'v Value> + Clone,
        lease: &mut Lease,
    ) -> Result<bool> {
        self.found(key, lease, |rows, key, _| Ok(rows.get(key)?.is_some()))
    }

    /// Whether a value of `key` has a form other than the one its place has held: bytes of
    /// one form find what SQL calls equal, and those of two forms may not.
    fn mixes<'v>(&self, key: impl IntoIterator<Item = &'v Value>) -> bool {
        let had = |at: usize| self.forms.get(at).copied().unwrap_or(0);
        let two = |(at, value)| matches!((had(at), form(value)), (had, now) if had * now != 0 && had != now);
        key.into_iter().enumerate().any(two)
    }

    /// Notes the forms of `key`'s values, refused with nothing noted when it mixes.
    fn note(&mut self, key: &[Value]) -> Result<()> {
        if self.mixes(key) {
            return Err(unordered());
        }
        self.forms.resize(self.forms.len().max(key.len()), 0);
        (key.iter().zip(&mut self.forms)).for_each(|(value, had)| *had = (*had).max(form(value)));
        Ok(())
    }

    /// Writes under `key`, in one step, the row and bytes `change` answers when handed the row
    /// there and its bytes charged to `lease`, or none; their bytes are let go once written.
    pub(crate) fn change(
        &mut self,
        key: &[Value],
        lease: &mut Lease,
        change: impl FnOnce(Option<(Vec<Value>, u64)>, &mut Lease) -> Result<(Vec<Value>, u64)>,
    ) -> Result<()> {
        self.note(key)?;
        let mut width = self.width;
        self.found(key, lease, |rows, key, lease| {
            let found = rows.get(key)?.map(|row| self.row(row.value(), lease));
            let (row, bytes) = change(found.transpose()?, lease)?;
            width = row.len();
            let mut written = lease.split(0);
            written.grow(8 + row.iter().map(value_len).sum::<usize>() as u64)?;
            let mut value = bytes.to_be_bytes().to_vec();
            row.iter()
                .for_each(|value_of| put_value(&mut value, value_of));
            rows.insert(key, &value[..])?;
            lease.shrink(bytes);
            Ok(())
        })?;
        self.width = width;
        Ok(())
    }

    /// `then` over the table and `key` as written, which is charged to `lease` before it is.
    fn found<'v, T>(
        &self,
        key: impl IntoIterator<Item = &'v Value> + Clone,
        lease: &mut Lease,
        then: impl FnOnce(&mut Rows, &[u8], &mut Lease) -> Stored<T>,
    ) -> Result<T> {
        let [form, scratch] = keys::working_len(key.clone());
        let mut keyed = lease.split(0);
        keyed.grow((form + scratch) as u64)?;
        let key = self.key(key)?;
        keyed.shrink(scratch as u64);
        self.step(|rows| then(rows, &key, lease))
    }

    /// `values` as a key is written, to be looked for, refused as `put` refuses it: a key of
    /// another form, or one the bytes do not order, would pass over what SQL finds.
    fn key<'v>(&self, values: impl IntoIterator<Item = &'v Value> + Clone) -> Result<Vec<u8>> {
        let mut key = Vec::new();
        match !self.mixes(values.clone()) && working(&mut key, values, &self.descending) {
            true => Ok(key),
            false => Err(unordered()),
        }
    }

    /// A row as it was put and its bytes, charged to `lease`; refused as `StoreCorrupted` when
    /// the bytes are no row.
    fn row(&self, value: &[u8], lease: &mut Lease) -> Result<(Vec<Value>, u64)> {
        row(value, self.width, lease)?.ok_or_else(|| crate::types::Error::StoreCorrupted {
            path: self.store.view.folder().to_owned(),
            reason: Damage::WorkRow {
                holder: self.operation,
            },
        })
    }

    /// Hands `each` the rows whose keys are within `from` and `to`, in key order, charged to
    /// `lease` as the statement counted them, until it answers false; the batch is written
    /// first. At most 64 KiB of rows, or one larger row, is read at a time.
    pub(crate) fn scan(
        &self,
        (from, to): (Bound<&[Value]>, Bound<&[Value]>),
        lease: &mut Lease,
        each: &mut Each<'_>,
    ) -> Result<()> {
        // The bounds as written, charged before they are; the key the next read begins after,
        // charged on its own across reads.
        let bytes = |key: &[Value]| keys::working_len(key).iter().sum::<usize>() as u64;
        let ends = [from, to].map(|end| match end {
            Included(key) | Excluded(key) => bytes(key),
            Unbounded => 0,
        });
        let mut bounds = lease.split(0);
        bounds.grow(ends.iter().sum())?;
        let written = |end: Bound<&[Value]>| match end {
            Included(key) => self.key(key).map(Included),
            Excluded(key) => self.key(key).map(Excluded),
            Unbounded => Ok(Unbounded),
        };
        let (mut after, mut resume) = (written(from)?, lease.split(0));
        let to = written(to)?;
        loop {
            let (mut read, mut size) = (lease.split(0), 0);
            let mut rows = self.step(|rows| {
                let mut got = Vec::new();
                let low: Bound<&[u8]> = after.as_ref().map(Vec::as_slice);
                let mut entries = rows.range((low, to.as_ref().map(Vec::as_slice)))?;
                while let Some(entry) = entries.next().filter(|_| size < WRITE) {
                    let (key, value) = entry?;
                    let (key, value) = (key.value(), value.value());
                    size += key.len() + value.len();
                    read.grow((key.len() + value.len()) as u64 + 48)?;
                    got.push((key.to_vec(), value.to_vec()));
                }
                Ok(got)
            })?;
            let Some((last, _)) = rows.last_mut() else {
                return Ok(());
            };
            resume.shrink(resume.bytes());
            read.give(&mut resume, last.len() as u64);
            after = Excluded(std::mem::take(last));
            for (_, value) in rows {
                let (row, bytes) = self.row(&value, lease)?;
                if !each(row, bytes, lease)? {
                    return Ok(());
                }
            }
        }
    }

    /// One bounded piece of work on the store's one table, under the readers gate held shared
    /// and only while no purge has cut the owner's view off.
    fn step<T>(&self, work: impl FnOnce(&mut Rows) -> Stored<T>) -> Result<T> {
        let (store, table) = (&*self.store, TableDefinition::new(&self.table));
        let failed = |e: Failed| failure::failed(store.view.folder(), self.operation, e);
        let _gate = Locked::shared(&self.gate).map_err(|e| failed(e.into()))?;
        store.valid()?;
        let write = &store.store.as_ref().expect("open until dropped").0;
        (|| work(&mut write.open_table(table)?))().map_err(failed)
    }
}

/// The form a value's bytes are written in: its type, whole and real numbers one form, and 0
/// for NULL, which meets every form.
pub(crate) fn form(value: &Value) -> u8 {
    match value {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::Int64(_) | Value::Float64(_) => 2,
        Value::Json(_) => 3,
        Value::Text(_) => 4,
        Value::Timestamp(_) => 5,
        Value::TxId(_) => 6,
        Value::Uuid(_) => 7,
        Value::Vector(_) => 8,
    }
}

/// The refusal of a key whose bytes do not find what SQL calls equal.
fn unordered() -> crate::types::Error {
    crate::types::Error::MixedKeyNotSupported
}

impl Drop for SpillTable {
    /// Removes the holder's table, its pages free for the statement's other tables; the last
    /// table goes with its store, which is removed whole.
    fn drop(&mut self) {
        let (store, table) = (
            &*self.store,
            TableDefinition::<&[u8], &[u8]>::new(&self.table),
        );
        let Some((write, _)) = store
            .store
            .as_ref()
            .filter(|_| Arc::strong_count(&self.store) > 1)
        else {
            return;
        };
        if let Ok(_gate) = Locked::shared(&self.gate)
            && store.valid().is_ok()
        {
            let _ = write.delete_table(table);
        }
    }
}

impl Drop for Store {
    /// Closes the file to writes, so the library's close writes nothing, drops the transaction
    /// and the store, empties the file and removes the folder, else left to the next cleanup.
    fn drop(&mut self) {
        let _gate = Locked::shared(&self.gate);
        self.file.1.1.store(true, AtomicOrdering::Release);
        drop(self.store.take());
        emptied(&self.file);
        let _ = system::remove_dir_all_in(&self.folder.0, self.folder.1.as_ref());
    }
}

/// Cuts a store's file to no bytes and gives them back to the folder's count.
fn emptied(file: &DataFile) {
    let len = file.0.len().unwrap_or(0);
    if let (Ok(()), Some(usage)) = (file.0.set_len(0), file.2.get()) {
        usage.give_back(len);
    }
}

/// What a pass over the stores in `spill/` does to each.
pub(super) enum Sweep<'a> {
    /// Removes those whose `lock` nobody holds, or that have none, made by a program that died.
    Dead(Option<&'a dyn StorageBackend>),
    /// Cuts to no bytes the `data` of those made at a commit older than this one.
    Before(u64),
    /// Tells those that give way to a write that they are ended, and with `cuts` cuts their `data`
    /// to no bytes. One that does not cut needs no gate.
    Reads { cuts: bool },
    /// Changes nothing, and passes over one that goes while it looks.
    Measure,
}

/// Under the readers gate held alone, but to measure or to tell, does `how` to each folder in
/// `spill/` named as a store is, and to no other; gives the bytes taken off to `usage`, if any.
/// Answers the bytes of the folders left. With `usage` and no writer growing `data`, `used` is
/// counted again from the files, so a growth a dead sort asked for and never made is let go too.
pub(super) fn sweep(
    dir: &File,
    usage: Option<&SharedDiskUsage>,
    how: Sweep<'_>,
) -> io::Result<u64> {
    let Some(spill) = found(at(dir, "spill", Folder))? else {
        return Ok(0);
    };
    let mut left = 0;
    system::each_name_in(&spill, |name| {
        let text = name.to_str().unwrap_or("");
        let parts: Vec<_> = text.split('-').map(str::parse::<u64>).collect();
        let (&[Ok(moment), Ok(_), Ok(_)], Some(made)) =
            (&parts[..], found(at(&spill, name, Folder))?)
        else {
            return Ok(());
        };
        let cuts = matches!(how, Sweep::Before(_) | Sweep::Reads { .. });
        let mode = [Opening::Read, Opening::Write][usize::from(cuts)];
        let data = found(at(&made, "data", mode))?;
        let len = data
            .as_ref()
            .map_or(Ok(0), |d| d.metadata().map(|m| m.len()))?;
        let gone = match how {
            Sweep::Measure => false,
            Sweep::Before(before) => match data.filter(|_| moment < before) {
                Some(data) => data.set_len(0).map(|()| true)?,
                None => false,
            },
            Sweep::Reads { cuts } => {
                // `lock` says whose it is before there is a `data`.
                let (lock, mut mark) = (found(at(&made, "lock", Opening::Write))?, STAYS);
                match data.zip(lock) {
                    Some((data, lock)) if lock.read_at(&mut mark, 0)? == 1 && mark != STAYS => {
                        lock.write_all_at(&ENDED, 0)?;
                        cuts && data.set_len(0).map(|()| true)?
                    }
                    _ => false,
                }
            }
            Sweep::Dead(_) => {
                let lock = found(at(&made, "lock", Opening::Read))?;
                match lock.as_ref().map(Locked::try_exclusive) {
                    Some(Err(_) | Ok(Err(_))) => false,
                    held => {
                        let gone = system::remove_dir_all_in(&spill, name).is_ok();
                        if let Some(Ok(Ok(held))) = held {
                            held.release()?;
                        }
                        gone
                    }
                }
            }
        };
        match usage.filter(|_| gone) {
            Some(usage) => usage.give_back(len),
            None => left += if gone { 0 } else { len },
        }
        Ok(())
    })?;
    if let (Some(usage), Sweep::Dead(backend)) = (usage, how) {
        let data = system::open_in(dir, "data".as_ref(), Opening::Read, false)?;
        if let Ok(Ok(held)) = Locked::try_shared(&data) {
            let len = match backend {
                Some(backend) => backend.len()?,
                None => data.metadata()?.len(),
            };
            usage.set_used_bytes(len + left);
            held.release()?;
        }
    }
    Ok(left)
}

/// `None` for a file that is not there.
fn found(opened: io::Result<File>) -> io::Result<Option<File>> {
    opened.map(Some).or_else(|e| {
        (e.kind() == io::ErrorKind::NotFound)
            .then_some(None)
            .ok_or(e)
    })
}

/// The length before each key and row in a batch.
fn batch_length(bytes: usize) -> [u8; LENGTH_BYTES] {
    (bytes as u64).to_be_bytes()
}

/// The next of the parts of a batch, each written after its length.
fn take<'b>(rest: &mut &'b [u8]) -> &'b [u8] {
    let (len, more) = rest.split_first_chunk().unwrap();
    let (part, more) = more.split_at(u64::from_be_bytes(*len) as usize);
    *rest = more;
    part
}
