//! What a statement holds while it runs: the rows of a sort ([`Sorted`]), rows in the order
//! they came ([`Rows`]), or entries found by a key ([`Keyed`]). Each keeps its entries in memory
//! or, once moved, in a table of its own on disk, never both.
//!
//! An entry's charge moves from the statement's lease to the holder's as it is put, and back as
//! it is handed on (Lease → Held → Lease); dropped, the holder gives back what it still has.
//!
//! A holder moves to disk while the session can still afford it: after an entry, once the
//! session has less free than twice what the move takes and two of its largest entries. The
//! move takes a store's opening when the statement has none in `spill/` yet, and only a batch
//! once another of its holders opened it (see `store::spill`). The entries stay in memory
//! until all are written, so a move refused loses nothing. On disk a holder has a table of its
//! own in the statement's store, removed with the holder: a sort's rows and keyed entries in
//! `sort_order`'s order of their keys, rows under the number of their arrival.

use std::borrow::Cow;
use std::collections::BinaryHeap;
use std::collections::btree_map::{BTreeMap, Entry};
use std::ops::Bound::{self, Excluded, Included, Unbounded};

use super::select::{To, hand_on};
use super::sort::Key;
use crate::memory::Lease;
use crate::store::{SpillTable, StatementSpill};
use crate::types::{Error, Result, Uuid, Value};

/// A row, what the statement counts for it, and what for its key and its place.
type Row = (Vec<Value>, u64, u64);

/// The values a key or an entry is written as on disk.
pub(crate) trait Form {
    fn form(&self) -> Cow<'_, [Value]>;
    fn into_form(self) -> Vec<Value>
    where
        Self: Sized,
    {
        self.form().into_owned()
    }
}

/// An entry made again from the values it was written as.
pub(crate) trait Formed: Form {
    fn formed(values: Vec<Value>) -> Self;
}

impl Form for Vec<Value> {
    fn form(&self) -> Cow<'_, [Value]> {
        Cow::Borrowed(self)
    }
    fn into_form(self) -> Vec<Value> {
        self
    }
}
impl Formed for Vec<Value> {
    fn formed(values: Vec<Value>) -> Self {
        values
    }
}
impl Form for Key<'_, ()> {
    fn form(&self) -> Cow<'_, [Value]> {
        Cow::Borrowed(&self.0)
    }
}
impl Form for () {
    fn form(&self) -> Cow<'_, [Value]> {
        Cow::Borrowed(&[])
    }
}
impl Formed for () {
    fn formed(_: Vec<Value>) -> Self {}
}
impl Form for Uuid {
    fn form(&self) -> Cow<'_, [Value]> {
        Cow::Owned(vec![Value::Uuid(*self)])
    }
}
impl Form for (Uuid, Uuid) {
    fn form(&self) -> Cow<'_, [Value]> {
        Cow::Owned(vec![Value::Uuid(self.0), Value::Uuid(self.1)])
    }
}
impl Formed for (Uuid, Uuid) {
    fn formed(values: Vec<Value>) -> Self {
        let id = |at| match values.get(at) {
            Some(Value::Uuid(id)) => *id,
            _ => Uuid::nil(),
        };
        (id(0), id(1))
    }
}
impl Form for (Uuid, Uuid, u32) {
    fn form(&self) -> Cow<'_, [Value]> {
        let (start, node, depth) = *self;
        let depth = Value::Int64(depth.into());
        Cow::Owned(vec![Value::Uuid(start), Value::Uuid(node), depth])
    }
}

/// Where a holder's entries are: in memory, or in its table in the statement's store.
enum Kept<T> {
    Memory(T),
    Disk(Box<SpillTable>),
}

/// Entries the statement holds, in memory as a `T` or on disk. What a holder can do is what its
/// `T` gives it: [`Sorted`], [`Rows`] and [`Keyed`].
pub(crate) struct Holder<'k, T> {
    kept: Kept<T>,
    /// What the entries held in memory, and the place each takes, are charged to.
    lease: Lease,
    /// Each value of a key greatest first where it says, and what the holder is, which a
    /// refusal names.
    how: (&'k [bool], &'static str),
    /// The statement's room a move goes to; `None` once a move was tried, or never to move.
    disk: Option<&'k StatementSpill<'k>>,
    /// A move refused for the disk, which a later refusal for memory is told as.
    refused: Option<Error>,
    len: usize,
    largest: u64,
}

/// A sort's rows, each value of a key greatest first where it says.
pub(crate) type Sorted<'k> = Holder<'k, BinaryHeap<Key<'k, Row>>>;
/// Rows in the order they came.
pub(crate) type Rows<'k, E = Vec<Value>> = Holder<'k, Vec<(E, u64)>>;
/// Entries of type `E` found by keys of type `K`.
pub(crate) type Keyed<'k, K, E = Vec<Value>> = Holder<'k, BTreeMap<K, (E, u64)>>;

/// Entries in memory: made empty, written to the holder's table by a move, and handed on.
pub(crate) trait Entries: Default {
    type Entry: Formed;
    fn write(&self, store: &mut SpillTable) -> Result<()>;
    /// The bytes of the places made for entries, charged as they are made.
    fn places(&self) -> u64;
    fn hand_on(self, lease: &mut Lease, to: &mut To<Self::Entry>) -> Result<()>;
}

impl Entries for BinaryHeap<Key<'_, Row>> {
    type Entry = Vec<Value>;
    fn write(&self, store: &mut SpillTable) -> Result<()> {
        (self.iter()).try_for_each(|Key(key, _, (row, bytes, _))| store.put(key, row, *bytes))
    }
    fn places(&self) -> u64 {
        (self.capacity() * size_of::<Key<Row>>()) as u64
    }
    fn hand_on(self, lease: &mut Lease, to: &mut To<Vec<Value>>) -> Result<()> {
        let rows = self.into_sorted_vec().into_iter();
        hand_on(rows.map(|Key(_, _, row)| row), lease, to)
    }
}

impl<E: Formed> Entries for Vec<(E, u64)> {
    type Entry = E;
    fn write(&self, store: &mut SpillTable) -> Result<()> {
        (self.iter().enumerate())
            .try_for_each(|(n, (row, bytes))| store.put(&[arrival(n)], &row.form(), *bytes))
    }
    fn places(&self) -> u64 {
        (self.capacity() * size_of::<(E, u64)>()) as u64
    }
    fn hand_on(self, lease: &mut Lease, to: &mut To<E>) -> Result<()> {
        hand_on(
            self.into_iter().map(|(row, bytes)| (row, bytes, 0)),
            lease,
            to,
        )
    }
}

impl<K: Ord + Form, E: Formed> Entries for BTreeMap<K, (E, u64)> {
    type Entry = E;
    fn write(&self, store: &mut SpillTable) -> Result<()> {
        (self.iter())
            .try_for_each(|(key, (entry, bytes))| store.put(&key.form(), &entry.form(), *bytes))
    }
    fn places(&self) -> u64 {
        0
    }
    fn hand_on(self, lease: &mut Lease, to: &mut To<E>) -> Result<()> {
        hand_on(
            self.into_values().map(|(entry, bytes)| (entry, bytes, 0)),
            lease,
            to,
        )
    }
}

/// What a scan hands each entry to, with the bytes the statement counts for it.
pub(super) type Seen<'s, E> = dyn FnMut(&E, u64, &mut Lease) -> Result<bool> + 's;
/// What `take` hands each row to: whether it took the row, and whether to go on.
type Taken<'s, E> = dyn FnMut(&mut E, u64, &mut Lease) -> Result<(bool, bool)> + 's;

impl<'k, T: Entries> Holder<'k, T> {
    /// Entries each value of whose key is greatest first where `descending` says, held by
    /// `operation`, which moves to `disk` when the session is short of memory.
    pub(super) fn new(
        lease: &mut Lease,
        disk: Option<&'k StatementSpill<'k>>,
        how: (&'k [bool], &'static str),
    ) -> Self {
        let (kept, lease) = (Kept::Memory(T::default()), lease.split(0));
        let (refused, len, largest) = (None, 0, 0);
        Holder {
            kept,
            lease,
            how,
            disk,
            refused,
            len,
            largest,
        }
    }

    pub(super) fn len(&self) -> usize {
        self.len
    }

    /// Takes over `bytes` from `lease` for an entry, and moves the holder to disk once the
    /// session is running short.
    fn take_charge(&mut self, lease: &mut Lease, bytes: u64) -> Result<()> {
        lease.give(&mut self.lease, bytes);
        self.largest = self.largest.max(bytes);
        if let Some(work) = self.disk
            && should_spill(lease, work, self.largest)
        {
            self.spill(work, lease)?;
        }
        Ok(())
    }

    /// Writes every entry to a table in `spill/`, once. After a refusal the entries stay in
    /// memory, where they all still are, as `opened` says.
    fn spill(&mut self, work: &StatementSpill, lease: &mut Lease) -> Result<()> {
        self.disk = None;
        let Kept::Memory(entries) = &self.kept else {
            return Ok(());
        };
        let moved = work.table(lease, self.how);
        let moved = moved.and_then(|mut store| {
            entries.write(&mut store)?;
            store.flush().map(|()| store)
        });
        if let Some(store) = opened(moved, &mut self.refused)? {
            self.kept = Kept::Disk(Box::new(store));
            self.lease.shrink(self.lease.bytes());
        }
        Ok(())
    }

    /// The entries of a holder that takes no more, kept past its statement's room: a WITH
    /// name's rows or a cursor's answer, whose store stays open with them.
    /// What was put and not yet written is written first, so its entries are all read.
    pub(super) fn finished(mut self) -> Result<Holder<'static, T>> {
        self.flush()?;
        let Holder {
            kept,
            lease,
            how,
            refused,
            len,
            largest,
            ..
        } = self;
        let (how, disk) = ((&[][..], how.1), None);
        Ok(Holder {
            kept,
            lease,
            how,
            disk,
            refused,
            len,
            largest,
        })
    }

    /// Writes what was put on disk and not yet written, before entries are read.
    pub(super) fn flush(&mut self) -> Result<()> {
        match &mut self.kept {
            Kept::Disk(store) => store.flush(),
            Kept::Memory(_) => Ok(()),
        }
    }

    /// The outcome `done` of the statement, told as the move refused for the disk when the
    /// statement was then refused for memory, which is what stopped it.
    pub(super) fn prefer_disk_refusal<R>(&mut self, done: Result<R>) -> Result<R> {
        prefer_disk_refusal(done, self.refused.take())
    }

    /// Hands every entry to `to` once, in key order or the order rows came, after the input
    /// `done`, as `prefer_disk_refusal` tells it.
    pub(super) fn drain(
        mut self,
        done: Result<()>,
        lease: &mut Lease,
        to: &mut To<T::Entry>,
    ) -> Result<()> {
        let kept = std::mem::replace(&mut self.kept, Kept::Memory(T::default()));
        let drained = done.and_then(|()| match kept {
            Kept::Disk(mut store) => {
                store.flush()?;
                let each =
                    &mut |row, bytes, lease: &mut Lease| to(Formed::formed(row), bytes, lease);
                store.scan((Unbounded, Unbounded), lease, each)
            }
            // The entries' charges go with them; their places' go with the holder.
            Kept::Memory(entries) => {
                self.lease
                    .give(lease, self.lease.bytes() - entries.places());
                entries.hand_on(lease, to)
            }
        });
        self.prefer_disk_refusal(drained)
    }
}

impl Sorted<'_> {
    /// Puts a sort's row under `key`, its bytes charged to `lease` already, which hands them
    /// over.
    pub(super) fn put(&mut self, lease: &mut Lease, key: Vec<Value>, row: Row) -> Result<()> {
        let (row, bytes, beside) = row;
        self.len += 1;
        match &mut self.kept {
            Kept::Disk(store) => store
                .put(&key, &row, bytes)
                .map(|()| lease.shrink(bytes + beside)),
            Kept::Memory(heap) => {
                self.lease.reserve(heap)?;
                heap.push(Key(key, self.how.0, (row, bytes, beside)));
                self.take_charge(lease, bytes + beside)
            }
        }
    }

    /// Removes the row of a sort that comes last.
    pub(super) fn drop_last(&mut self) {
        self.len -= 1;
        match &mut self.kept {
            Kept::Disk(store) => store.pop_last(),
            Kept::Memory(heap) => {
                if let Some(Key(_, _, (_, bytes, beside))) = heap.pop() {
                    self.lease.shrink(bytes + beside);
                }
            }
        }
    }
}

impl<E: Formed> Rows<'_, E> {
    /// Adds a row after the others, its bytes charged to `lease` already, which hands them over.
    pub(super) fn push(&mut self, lease: &mut Lease, row: E, bytes: u64) -> Result<()> {
        self.len += 1;
        match &mut self.kept {
            Kept::Disk(store) => {
                let at = [arrival(self.len - 1)];
                store
                    .put(&at, &row.form(), bytes)
                    .map(|()| lease.shrink(bytes))
            }
            Kept::Memory(rows) => {
                self.lease.reserve(rows)?;
                rows.push((row, bytes));
                self.take_charge(lease, bytes)
            }
        }
    }

    /// Hands `each` the rows from the `from`th on, in the order they came, each charged to
    /// `lease` while `each` runs, until it answers false. Changes nothing, so it runs any number
    /// of times, once what was pushed is flushed.
    pub(super) fn scan(&self, from: usize, lease: &mut Lease, each: &mut Seen<E>) -> Result<()> {
        match &self.kept {
            Kept::Disk(store) => read(store, (Included(&[arrival(from)]), Unbounded), lease, each),
            Kept::Memory(rows) => self::each(rows.iter().skip(from), lease, each),
        }
    }

    /// Hands `each` the rows from the `from`th on as `scan` does; `each` answers whether it took
    /// the row, moving it out with its charge, and whether to go on.
    pub(super) fn take(
        &mut self,
        from: usize,
        lease: &mut Lease,
        each: &mut Taken<E>,
    ) -> Result<()> {
        let rows = match &mut self.kept {
            Kept::Disk(store) => {
                let read = &mut |row, bytes, lease: &mut Lease| {
                    let (took, more) = each(&mut E::formed(row), bytes, lease)?;
                    lease.shrink(if took { 0 } else { bytes });
                    Ok(more)
                };
                return store.scan((Included(&[arrival(from)]), Unbounded), lease, read);
            }
            Kept::Memory(rows) => rows,
        };
        for (row, bytes) in rows.iter_mut().skip(from) {
            self.lease.give(lease, *bytes);
            let (took, more) = each(row, *bytes, lease)?;
            lease.give(&mut self.lease, if took { 0 } else { *bytes });
            if !more {
                break;
            }
        }
        Ok(())
    }
}

impl<K: Ord + Clone + Form, E: Formed> Keyed<'_, K, E> {
    /// Puts `entry` under `key` unless the key is there, charging its `bytes` to `lease` only
    /// then, which hands them over. Answers the key when it was not there.
    pub(super) fn insert_if_absent(
        &mut self,
        lease: &mut Lease,
        key: K,
        entry: E,
        bytes: u64,
    ) -> Result<Option<K>> {
        let map = match &mut self.kept {
            Kept::Disk(store) => {
                let new = store.put_new(&key.form(), &entry.form(), bytes)?;
                self.len += usize::from(new);
                return Ok(new.then_some(key));
            }
            Kept::Memory(map) => map,
        };
        let Entry::Vacant(vacant) = map.entry(key) else {
            return Ok(None);
        };
        lease.grow(bytes)?;
        let key = vacant.key().clone();
        vacant.insert((entry, bytes));
        self.len += 1;
        self.take_charge(lease, bytes).map(|()| Some(key))
    }

    /// Puts `entry` under `key`, which no entry is under, its bytes charged to `lease` already,
    /// which hands them over; on disk it is written with the batch, before entries are read.
    pub(super) fn add(&mut self, lease: &mut Lease, key: K, entry: E, bytes: u64) -> Result<()> {
        self.len += 1;
        match &mut self.kept {
            Kept::Disk(store) => {
                (store.put(&key.form(), &entry.form(), bytes)).map(|()| lease.shrink(bytes))
            }
            Kept::Memory(map) => {
                map.insert(key, (entry, bytes));
                self.take_charge(lease, bytes)
            }
        }
    }

    /// Whether an entry is under `key`.
    pub(super) fn contains(&self, key: &K, lease: &mut Lease) -> Result<bool> {
        match &self.kept {
            Kept::Disk(store) => store.has(key.form().iter(), lease),
            Kept::Memory(map) => Ok(map.contains_key(key)),
        }
    }

    /// Changes the entry under `key` with `change`, made by `fresh` with its bytes charged to
    /// `lease` when there is none. `change` is handed the entry's bytes and answers them as it
    /// leaves the entry, charging what they grew by to `lease`, which hands it over.
    pub(super) fn change(
        &mut self,
        lease: &mut Lease,
        key: K,
        fresh: impl FnOnce(&K, &mut Lease) -> Result<(E, u64)>,
        change: impl FnOnce(&mut E, u64, &mut Lease) -> Result<u64>,
    ) -> Result<()> {
        let map = match &mut self.kept {
            Kept::Disk(store) => {
                let len = &mut self.len;
                return store.change(&key.form(), lease, |found, lease| {
                    let (mut entry, bytes) = match found {
                        Some((values, bytes)) => (E::formed(values), bytes),
                        None => (*len += 1, fresh(&key, lease)?).1,
                    };
                    let after = change(&mut entry, bytes, lease)?;
                    lease.shrink(bytes.saturating_sub(after));
                    Ok((entry.into_form(), after))
                });
            }
            Kept::Memory(map) => map,
        };
        let (made, (entry, bytes)) = match map.entry(key) {
            Entry::Occupied(found) => (false, found.into_mut()),
            Entry::Vacant(vacant) => {
                let made = fresh(vacant.key(), lease)?;
                (true, vacant.insert(made))
            }
        };
        let (before, after) = (if made { 0 } else { *bytes }, change(entry, *bytes, lease)?);
        *bytes = after;
        self.len += usize::from(made);
        self.lease.shrink(before.saturating_sub(after));
        self.take_charge(lease, after.saturating_sub(before))
    }

    /// Hands `each` the entries whose keys are from `low` and before `high`, as `Rows::scan`
    /// does.
    pub(super) fn range(
        &self,
        (low, high): (&K, &K),
        lease: &mut Lease,
        each: &mut Seen<E>,
    ) -> Result<()> {
        match &self.kept {
            Kept::Disk(store) => {
                let (low, high) = (low.form(), high.form());
                read(store, (Included(&low), Excluded(&high)), lease, each)
            }
            Kept::Memory(map) => self::each(map.range(low..high).map(|kept| kept.1), lease, each),
        }
    }
}

/// A store a move opened, or `None` with the entries left in memory: when opening it did not fit
/// in the memory left, or when it was refused for any other cause, which `refused` keeps to be
/// told if memory then runs out. A read that a `PURGE` or a write ended is refused at once.
pub(super) fn opened<T>(made: Result<T>, refused: &mut Option<Error>) -> Result<Option<T>> {
    match made {
        Ok(made) => Ok(Some(made)),
        Err(Error::MemoryLimitExceeded { .. }) => Ok(None),
        Err(ended @ (Error::AuthoritativeErasure | Error::ReadEndedForWrite { .. })) => Err(ended),
        Err(e) => {
            *refused = Some(e);
            Ok(None)
        }
    }
}

/// Hands `each` the entries of `kept`, each with its bytes, until it answers false.
fn each<'e, E: 'e>(
    kept: impl Iterator<Item = &'e (E, u64)>,
    lease: &mut Lease,
    each: &mut Seen<E>,
) -> Result<()> {
    for (entry, bytes) in kept {
        if !each(entry, *bytes, lease)? {
            break;
        }
    }
    Ok(())
}

/// Hands `each` the entries of `store` whose keys are `within`, each charged to `lease` while
/// `each` runs.
fn read<E: Formed>(
    store: &SpillTable,
    within: (Bound<&[Value]>, Bound<&[Value]>),
    lease: &mut Lease,
    each: &mut Seen<E>,
) -> Result<()> {
    store.scan(within, lease, &mut |row, bytes, lease| {
        let more = each(&E::formed(row), bytes, lease);
        lease.shrink(bytes);
        more
    })
}

/// The outcome `done`, told as the move to disk `refused` when it was then refused for memory.
pub(super) fn prefer_disk_refusal<T>(done: Result<T>, refused: Option<Error>) -> Result<T> {
    match (done, refused) {
        (Err(Error::MemoryLimitExceeded { .. }), Some(disk)) => Err(disk),
        (done, _) => done,
    }
}

/// Whether what holds entries of at most `largest` bytes moves to disk: the session has what a
/// move to `spill` takes, and less than twice that and two such entries.
/// Spill-timing guesstimate: `should_spill` triggers when `opening <= free < 2 * (opening + largest)`
/// (inclusive lower bound so the holder can still afford the move, exclusive upper bound). The
/// opening/batch bill itself is derived from the spill store's cache, page-map allowance, and
/// batch; the `2x` factor is a guesstimate balancing earlier spillover against migration safety.
const SPILL_HEADROOM_FACTOR: u64 = 2;

pub(super) fn should_spill(lease: &Lease, work: &StatementSpill, largest: u64) -> bool {
    let free = lease.free();
    if free >= SPILL_HEADROOM_FACTOR * (StatementSpill::OPENING + largest) {
        return false;
    }
    let opening = work.opening();
    (opening..SPILL_HEADROOM_FACTOR * (opening + largest)).contains(&free)
}

/// The key a row is kept under on disk: the number of its arrival.
fn arrival(n: usize) -> Value {
    Value::Int64(n as i64)
}
