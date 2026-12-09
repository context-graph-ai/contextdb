//! The store a statement moves its working rows to when they do not fit in its memory.
//!
//! A sort, a GROUP BY, a DISTINCT, the right side of a join, a WITH name, an IN list, a graph
//! walk and a cursor's answer each hold rows while a statement runs. When memory runs short, a
//! holder writes its rows to a store in the database's `work/` folder. A statement has at most one
//! such store open at a time: the first holder to move opens it, overlapping holders share it
//! (each in a table of its own), and its folder and opening charge (page cache, page maps of its
//! first 4 GiB, and a 64 KiB batch: about 1.06 MiB) are released when the last active holder
//! drops. While it stays open, each additional holder pays only its own 64 KiB batch. A holder
//! reads its table a bounded piece at a time and keeps no read open between pieces, so one table
//! can be read while another is written.
//!
//! The store is the folder `work/<commit>-<pid>-<seq>/`, holding a `data` file and a `lock`:
//! - `<commit>` is the commit the statement reads. A purge cuts the `data` of every store made
//!   at an older commit to no bytes, so purged rows do not live on in `work/`.
//! - `<pid>` is the process that made it. Its `lock` is held while the statement runs; a folder
//!   whose `lock` nobody holds was left by a process that died, and the next store opened, or
//!   the next writer open, removes it.
//! - `<seq>` counts the stores the process has opened, so statements and cursors running at the
//!   same time in one process each have their own folder.
//!
//! Normal lifecycle: nothing in `work/` is flushed to disk (no fsync) or recovered after a crash;
//! Rust ownership (`Drop`) removes the folder automatically when its last table drops (when the
//! statement ends, or when a cursor closes or finishes). External override: a concurrent writer
//! running `PURGE` truncates still-open older `work/` files so erased rows never survive on disk;
//! each table holds its own readers-gate lock shared so `PURGE` never meets a write half done. The disk limit counts `data` and `work/` together in `room`.
use super::failure::Failed;
use super::folder::{DataFile, Plain, Room};
use super::*;
use crate::system::{self, Opening};
use redb::ReadableTable as _;
use std::sync::{PoisonError, atomic::AtomicU32};

/// The page cache, charged to the owner's session, and the bytes of a batch of rows.
/// Page-cache budget (256 KiB, one per statement spill store) and flush/scan batch target
/// (64 KiB, one per holder; large rows and `put_new` still write singly). Guesstimate: small
/// enough that spilling does not consume the RAM it is trying to free, large enough to batch
/// small rows.
const CACHE: u64 = 256 * crate::types::KIB;
const WRITE: usize = (64 * crate::types::KIB) as usize;
/// What a store takes to open and write its first batch: its page cache, the page maps of its
/// first 4 GiB, and the batch.
pub(crate) const OPENING: u64 = CACHE + super::writer_file_index_bytes(0) + WRITE as u64;

type Rows<'t> = redb::Table<'t, &'static [u8], &'static [u8]>;
type Each<'e> = dyn FnMut(Vec<Value>, u64, &mut Lease) -> Result<bool> + 'e;

/// `name` in the open folder `dir`, never through a link.
fn at(dir: &File, name: impl AsRef<std::ffi::OsStr>, how: Opening) -> io::Result<File> {
    system::open_in(dir, name.as_ref(), how, true)
}

/// A statement's room in `work/`: its view, and the store its holders move to while one of
/// them is there, opened by the first to move and removed with the last of their tables.
pub(crate) struct Working<'v> {
    view: &'v View,
    store: Mutex<Weak<Store>>,
}

impl<'v> Working<'v> {
    pub(crate) const OPENING: u64 = OPENING;

    pub(crate) fn new(view: &'v View) -> Self {
        let store = Mutex::new(Weak::new());
        Working { view, store }
    }

    fn store(&self) -> std::sync::MutexGuard<'_, Weak<Store>> {
        self.store.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether a streaming write may try an early `IN`-list spill: permitted when the disk limit
    /// is unlimited or unreadable, or when a known finite limit has at least `WRITE_RESERVE_CAP`
    /// (16 MiB) remaining (declined if usage cannot be measured). Distinct from
    /// `folder::write_reserve` (`min(limit / 10, cap)`): on a 40 MiB limit the write reserve is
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
            .is_ok_and(|used| limit.saturating_sub(used) >= super::folder::WRITE_RESERVE_CAP)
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
    ) -> Result<Perishable> {
        let mut open = self.store();
        let store = match open.upgrade() {
            Some(store) => store,
            None => Arc::new(Store::open(self.view, lease, operation)?),
        };
        *open = Arc::downgrade(&store);
        // A gate of its own: a table's step may run inside another's, whose lock it must keep.
        let gate = at(&self.view.moment.dir, "readers", Folder);
        Ok(Perishable {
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

/// A statement's store in `work/`. Dropped, it removes its folder.
struct Store {
    /// The storage transaction, dropped before its store; the file, its page maps' memory, a
    /// flag that closes it to writes, and the folder's page.
    store: Option<(WriteTransaction, redb::Database)>,
    file: DataFile,
    work: (File, String),
    gate: File,
    view: View,
    _lock: Locked,
    /// The page cache.
    _cache: Lease,
    /// How many tables were given out.
    tables: AtomicU32,
}

/// One holder's table in its statement's store, and the rows it has not yet written there.
pub(crate) struct Perishable {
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
    /// A store of its own in `work/` of the folder `view` holds open, made under the readers
    /// gate held shared. Its page cache, and the page maps of its first 4 GiB (768 KiB), are
    /// charged to `lease`'s quota. A refusal names `operation`.
    fn open(view: &View, lease: &mut Lease, operation: &'static str) -> Result<Store> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let mut lease = lease.split(0);
        let made = (|| -> Stored<Store> {
            let dir = &view.moment.dir;
            let (gate, room) = (at(dir, "readers", Folder)?, Room::shared(dir)?);
            // What programs that died left goes first, when no step of any program is running.
            if gate.try_lock().is_ok() {
                let alone = Locked::taken(&gate);
                let backend = view.moment.backend.upgrade();
                sweep(dir, Some(&room), Sweep::Dead(backend.as_deref()))?;
                alone.release()?;
            }
            let held = Locked::shared(&gate)?;
            view.valid()?;
            // One made by another program meanwhile is the same folder.
            match system::create_dir_in(dir, "work".as_ref(), 0o700) {
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
                made => made?,
            }
            let work = at(dir, "work", Folder)?;
            let n = NEXT.fetch_add(1, AtomicOrdering::Relaxed);
            let name = format!("{}-{}-{n}", view.moment.physical, std::process::id());
            system::create_dir_in(&work, name.as_ref(), 0o700)?;
            let removed = Removed::within(work.try_clone()?, name.as_ref(), true);
            let made = at(&work, &name, Folder)?;
            let _lock = Locked::exclusive(at(&made, "lock", Opening::Private)?)?;
            let plain = Arc::new(Plain(at(&made, "data", Opening::Private)?, false));
            lease.grow(CACHE)?;
            let maps = Arc::new((Mutex::new(lease.peak_lease()), false.into(), <_>::default()));
            let file = DataFile(plain, maps, Arc::new(room.into()));
            let opened = (|| -> Stored<_> {
                let mut data = redb::Builder::new();
                let data = data.set_cache_size(super::pages(CACHE));
                let data = data.create_with_backend(file.clone())?;
                Ok((data.begin_write()?, data))
            })();
            let store = Some(opened.inspect_err(|_| emptied(&file))?);
            removed.keep();
            drop(held);
            let (view, _cache, tables) = (view.clone(), lease, AtomicU32::new(0));
            let work = (work, name);
            Ok(Store {
                store,
                file,
                work,
                gate,
                view,
                _lock,
                _cache,
                tables,
            })
        })();
        made.map_err(|e| failure::failed(view.folder(), operation, e))
    }
}

impl Perishable {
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
        let need = (at + 8 + form + cells).max(WRITE);
        if need > batch.capacity() {
            self.lease.grow((need - batch.capacity()) as u64)?;
            batch.reserve_exact(need - at);
        }
        // The lists JSON objects' pairs are ordered in while the key is written, then freed.
        let mut sorting = self.lease.split(0);
        sorting.grow(scratch as u64)?;
        batch.extend([0; 4]);
        let ordered = working(batch, key, &self.descending);
        drop(sorting);
        if !ordered {
            batch.truncate(at);
            return Err(unordered());
        }
        let len = (batch.len() - at - 4) as u32;
        batch[at..at + 4].copy_from_slice(&len.to_be_bytes());
        batch.extend_from_slice(&(cells as u32).to_be_bytes());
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
            path: self.store.view.folder().join("work"),
            reason: format!("a row the {} held is damaged", self.operation),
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
        if let Err(cut) = store.view.valid() {
            store.file.1.1.store(true, AtomicOrdering::Release);
            return Err(cut);
        }
        let write = &store.store.as_ref().expect("open until dropped").0;
        (|| work(&mut write.open_table(table)?))().map_err(failed)
    }
}

/// A row of `width` values as it was put and its bytes, charged to `lease`; `None` when the
/// bytes are no row.
pub(super) fn row(
    value: &[u8],
    width: usize,
    lease: &mut Lease,
) -> Result<Option<(Vec<Value>, u64)>> {
    let Some((bytes, mut cells)) = value.split_first_chunk() else {
        return Ok(None);
    };
    let bytes = u64::from_be_bytes(*bytes);
    lease.grow(bytes)?;
    let (mut row, mut values) = (Vec::with_capacity(width), lease.split(0));
    while !cells.is_empty() {
        let Some(value) = read_value(&mut cells, &mut values)? else {
            return Ok(None);
        };
        row.push(value);
    }
    Ok((row.len() == width).then_some((row, bytes)))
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
    crate::types::not_supported(
        "holding past memory a key of values of two types in one place, or a VECTOR with NaN",
    )
}

impl Drop for Perishable {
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
            && store.view.valid().is_ok()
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
        let _ = system::remove_dir_all_in(&self.work.0, self.work.1.as_ref());
    }
}

/// Cuts a store's file to no bytes and gives them back to the folder's count.
fn emptied(file: &DataFile) {
    let len = file.0.len().unwrap_or(0);
    if let (Ok(()), Some(room)) = (file.0.set_len(0), file.2.get()) {
        room.give(len);
    }
}

/// What a pass over the stores in `work/` does to each.
pub(super) enum Sweep<'a> {
    /// Removes those whose `lock` nobody holds, or that have none, made by a program that died.
    Dead(Option<&'a dyn StorageBackend>),
    /// Cuts to no bytes the `data` of those made at a commit older than this one.
    Before(u64),
    /// Changes nothing, and passes over one that goes while it looks.
    Measure,
}

/// Under the readers gate held alone, but to measure, does `how` to each folder in `work/` named
/// as a store is, and to no other; gives the bytes taken off to `room`, if any. Answers the
/// bytes of the folders left. With `room` and no writer growing `data`, `used` is counted again
/// from the files, so a growth a dead sort asked for and never made is let go too.
pub(super) fn sweep(dir: &File, room: Option<&Room>, how: Sweep<'_>) -> io::Result<u64> {
    let Some(work) = found(at(dir, "work", Folder))? else {
        return Ok(0);
    };
    let mut left = 0;
    system::each_name_in(&work, |name| {
        let text = name.to_str().unwrap_or("");
        let parts: Vec<_> = text.split('-').map(str::parse::<u64>).collect();
        let (&[Ok(moment), Ok(_), Ok(_)], Some(made)) =
            (&parts[..], found(at(&work, name, Folder))?)
        else {
            return Ok(());
        };
        let mode = [Opening::Read, Opening::Write][usize::from(matches!(how, Sweep::Before(_)))];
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
            Sweep::Dead(_) => match found(at(&made, "lock", Opening::Read))? {
                Some(lock) if lock.try_lock().is_err() => false,
                lock => {
                    let held = lock.as_ref().map(Locked::taken);
                    let gone = system::remove_dir_all_in(&work, name).is_ok();
                    held.map_or(Ok(()), Locked::release)?;
                    gone
                }
            },
        };
        match room.filter(|_| gone) {
            Some(room) => room.give(len),
            None => left += if gone { 0 } else { len },
        }
        Ok(())
    })?;
    if let (Some(room), Sweep::Dead(backend)) = (room, how) {
        let data = system::open_in(dir, "data".as_ref(), Opening::Read, false)?;
        if data.try_lock_shared().is_ok() {
            let held = Locked::taken(&data);
            let len = match backend {
                Some(backend) => backend.len()?,
                None => data.metadata()?.len(),
            };
            room.counted(len + left);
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

/// The next of the parts of a batch, each written after its length.
fn take<'b>(rest: &mut &'b [u8]) -> &'b [u8] {
    let (len, more) = rest.split_at(4);
    let (part, more) = more.split_at(u32::from_be_bytes(len.try_into().unwrap()) as usize);
    *rest = more;
    part
}
