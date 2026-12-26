//! What a commit's row changes mean for the vector part, worked out once, inside the commit
//! function, from the complete change set.

use crate::settings::UnindexedVectorLimit;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::ops::Bound::{Excluded, Unbounded};

use super::calculation::quantized_vector::{slot_len, write_slot};
use super::ivf::build::{self, Build};
use super::ivf::grouped_blocks;
use super::partition::{self, Partition};
use super::partition_limit::{position, tuples};
use super::ungrouped_blocks;
use crate::memory::{Lease, Quota};
use crate::schema::{Catalog, Table, VectorColumn};
use crate::store::{Cell, ChangeSet, Key, Read, VectorId, VectorNumber, VectorRecord};
use crate::types::{Damage, Error, Result, Value};

/// Derived column totals, reconstructed once at open and published only after a commit.
/// This handle state is covered by the open's fixed 1 MiB allowance.
#[derive(Clone, Default)]
pub(crate) struct Totals {
    values: BTreeMap<VectorId, u64>,
}

impl Totals {
    pub(crate) fn live(&self, vector: VectorId) -> u64 {
        self.values.get(&vector).copied().unwrap_or(0)
    }

    /// Takes the totals `changed` holds, and, given the catalog a declaration leaves, lets
    /// go of those of the columns it no longer has.
    pub(crate) fn merge(&mut self, changed: Totals, declared: Option<&Catalog>) {
        self.values.extend(changed.values);
        if let Some(catalog) = declared {
            self.values.retain(|id, _| catalog.vector(*id).is_some());
        }
    }

    pub(crate) fn load(read: &dyn Read, catalog: &Catalog) -> Result<Self> {
        let mut totals = Self::default();
        for column in catalog.tables().iter().flat_map(|table| &table.vectors) {
            totals.load_column(read, column)?;
        }
        Ok(totals)
    }

    fn load_column(&mut self, read: &dyn Read, column: &VectorColumn) -> Result<u64> {
        let mut live = 0;
        partition::for_each(read, column, None, &mut |_, p| {
            live = plus(read, live, p.live)?;
            Ok(true)
        })?;
        self.values.insert(column.id, live);
        Ok(live)
    }
}

pub(super) fn plus(read: &dyn Read, count: u64, more: u64) -> Result<u64> {
    count
        .checked_add(more)
        .ok_or_else(|| read.damaged(Damage::VectorCount))
}

/// The totals of the columns a commit changed, to publish after the storage commit, and
/// whether a build became due.
pub(crate) struct Committed {
    pub totals: Totals,
    pub wake: bool,
}

impl Committed {
    /// A declaration can stage a new column's vectors before any commit passes run.
    pub(crate) fn include_new_columns(
        &mut self,
        read: &dyn Read,
        before: &Catalog,
        after: &Catalog,
    ) -> Result<()> {
        for column in after.tables().iter().flat_map(|table| &table.vectors) {
            if before.vector(column.id).is_none() {
                self.wake |= self.totals.load_column(read, column)? >= column.index_at();
            }
        }
        Ok(())
    }
}

/// One staged row whose vector leaves a key tuple, arrives under one, or both.
struct Move<S = Vec<u8>> {
    vector: VectorId,
    row: Key,
    leaves: Option<Key>,
    enters: Option<Key>,
    /// The slot of the vector that arrives, the value of its pending record.
    slot: S,
}

/// One partition the commit's rows touch.
struct Touched {
    /// Its record at the committed moment, `None` when it has none.
    was: Option<Partition>,
    /// Its record as the commit leaves it: with no live vector, it has none.
    now: Partition,
}

/// What the commit does to the partitions of one column.
#[derive(Default)]
struct Count {
    /// How many it makes less how many it empties.
    change: i64,
    made: u64,
}

/// Stages the vector records that the rows staged in `changes` call for.
///
/// For every staged row of a table with a VECTOR column, the row as the change set's committed
/// moment has it is compared with the row as staged. A vector that is new, changed, or under
/// other partition key values goes on its partition's pending list; the list it was on, if it
/// was on one, lets it go, and a vector that was on none leaves a sealed slot, which a `Left`
/// record says from then on. A partition is made when its first vector arrives and removed,
/// with every record kept for it, when its last one leaves. A row whose vector and partition
/// key values are as they were stages nothing.
///
/// Every vector that leaves is taken out before any arrives, so at the limit a commit may
/// move the last vector of one partition into a new one.
///
/// The commit function calls this under the commit lock, after the change set is laid over the
/// newest moment and every other rule has passed. Refuses with `VectorPartitionLimitExceeded`
/// when a column would end the commit with more partitions than it may have, and stages
/// nothing for a change set that staged no row.
pub(crate) fn track_unindexed(
    changes: &mut ChangeSet,
    catalog: &Catalog,
    quota: &Quota,
    before: &Totals,
) -> Result<Committed> {
    let mut held = quota.lease(0, "transaction")?;
    let moves = moves(changes, catalog, &mut held)?;
    apply_moves(changes, catalog, quota, before, moves, held)
}

/// Stages the new column's default vectors for the rows its declaration inherited, holding
/// only one batch of moves beside the change set and sharing one slot across all moves.
pub(crate) fn fill_default(
    changes: &mut ChangeSet,
    catalog: &Catalog,
    table: &Table,
    column: &VectorColumn,
    quota: &Quota,
    passed: impl Fn(u64) -> Result<()>,
) -> Result<()> {
    const BATCH: usize = 128;
    let at = position(table, &column.column, changes)?;
    let Value::Vector(default) = &table.missing[at] else {
        return Ok(());
    };
    let bytes = slot_len(default.len());
    let _slot = quota.lease(bytes as u64, "vector default slot")?;
    let mut slot = vec![0; bytes];
    write_slot(default, &mut slot);
    let mut cursor_held = quota.lease(0, "vector default cursor")?;
    let mut cursor = None;
    let mut totals = Totals::default();
    loop {
        let mut held = quota.lease(0, "transaction")?;
        let mut moves = Vec::new();
        {
            let mut cover = quota.peak_lease("vector default row")?;
            let _key = quota.lease(crate::store::KEY_LIMIT as u64, "vector default row key")?;
            let from = cursor.as_ref().map_or(Unbounded, Excluded);
            for old in changes.rows(table.id, from, Unbounded, false, &mut cover)? {
                let (key, row) = old?;
                passed(row.bytes)?;
                let (enters, _) = tuples(table, column, Some(&row), None, changes, &mut held)?;
                let Some(tuple) = &enters else { continue };
                held.grow((key.as_bytes().len() + tuple.as_bytes().len()) as u64)?;
                held.room(&mut moves, BATCH)?;
                moves.push(Move {
                    vector: column.id,
                    row: key,
                    leaves: None,
                    enters,
                    slot: slot.as_slice(),
                });
                if moves.len() == BATCH {
                    break;
                }
            }
        }
        if moves.len() < BATCH {
            return apply_moves(changes, catalog, quota, &totals, moves, held).map(drop);
        }
        // A full batch stopped on its last entering row. A short batch reached the end,
        // even if the scan passed over rows in states that exclude vectors.
        let last = &moves[BATCH - 1].row;
        let previous = cursor_held.bytes();
        cursor_held.grow(last.as_bytes().len() as u64)?;
        cursor = Some(last.clone());
        cursor_held.shrink(previous);
        totals = apply_moves(changes, catalog, quota, &totals, moves, held)?.totals;
    }
}

fn apply_moves<S: AsRef<[u8]>>(
    changes: &mut ChangeSet,
    catalog: &Catalog,
    quota: &Quota,
    before: &Totals,
    moves: Vec<Move<S>>,
    mut held: Lease,
) -> Result<Committed> {
    let mut result = Committed {
        totals: Totals::default(),
        wake: false,
    };
    let move_bytes = held.bytes();
    if moves.is_empty() {
        return Ok(result);
    }
    if changes.streaming() {
        changes.put_part(true)?;
    }
    let waited = changes.vector_number(VectorNumber::Pending)?;
    let mut pending = waited;
    let mut touched: BTreeMap<(VectorId, Key), Touched> = BTreeMap::new();
    let mut counts: BTreeMap<VectorId, Count> = BTreeMap::new();

    for moved in &moves {
        let Some(tuple) = &moved.leaves else { continue };
        let (table, column) = catalog.vector(moved.vector).expect("a staged column");
        let left = &mut touch(&mut touched, &*changes, column, tuple, &mut held)?.now;
        let fewer = left.live.checked_sub(1);
        left.live = fewer.ok_or_else(|| changes.damaged(Damage::VectorCountShort))?;
        let unindexed = VectorRecord::Pending(moved.vector, left.number, &moved.row);
        if partition::kept(&*changes, unindexed, |_| ())?.is_some() {
            changes.delete_vector(unindexed)?;
            left.pending_bytes = left
                .pending_bytes
                .checked_sub(ungrouped_blocks::bytes(
                    table.dimension(column).get(),
                    &moved.row,
                ))
                .ok_or_else(|| changes.damaged(Damage::VectorCountShort))?;
            left.unindexed = left
                .unindexed
                .checked_sub(1)
                .ok_or_else(|| changes.damaged(Damage::VectorCountShort))?;
            let fewer = pending.checked_sub(1);
            pending = fewer.ok_or_else(|| changes.damaged(Damage::VectorCountShort))?;
        } else {
            // The row leaves a sealed slot: every slot of its key sealed so far is stale. A
            // running build keeps the departure in force at its source view.
            let fence = changes.base().commit().0 + 1;
            let record = VectorRecord::Left(moved.vector, left.number, &moved.row);
            let mut through = (0, 0);
            if let Some((_, source)) = left.building {
                let at = |v: &[u8]| build::left_at(&*changes, left, v);
                if let Some([last, before]) = partition::kept(&*changes, record, at)?.transpose()? {
                    through = if last.1 <= source { last } else { before };
                }
            }
            let pairs = [left.sealed, fence, through.0, through.1].map(u64::to_le_bytes);
            changes.put_vector(record, pairs.concat())?;
        }
    }
    for moved in &moves {
        let Some(tuple) = &moved.enters else { continue };
        let (table, column) = catalog.vector(moved.vector).expect("a staged column");
        let entry = touch(&mut touched, &*changes, column, tuple, &mut held)?;
        let new = entry.was.is_none();
        let entered = &mut entry.now;
        if entered.live == 0 && new {
            // A new partition takes the column's next number.
            let count = counts.entry(moved.vector).or_default();
            let next = VectorNumber::NextPartition(moved.vector);
            // A number is never given twice, and a column has 4,294,967,296 of them.
            let number = plus(changes, changes.vector_number(next)?, count.made)?;
            entered.number = u32::try_from(number).map_err(|_| Error::PartitionNumbersUsedUp)?;
            (count.change, count.made) = (count.change + 1, count.made + 1);
        }
        let more = ungrouped_blocks::bytes(table.dimension(column).get(), &moved.row);
        // A tail that cannot take the arriving record is full for subsequent sealing.
        if u64::from(entered.tail_room) < more {
            entered.tail_room = 0;
        }
        let room = if entered.blocks > entered.closed && entered.tail_room > 0 {
            u64::from(entered.tail_room)
        } else {
            (super::calculation::block::BLOCK_BYTES - 4) as u64
        };
        let seal =
            |changes: &mut ChangeSet, entered: &mut Partition, pending: &mut u64| -> Result<()> {
                let record = VectorRecord::Partition(moved.vector, tuple);
                changes.put_vector(record, entered.encode())?;
                changes.put_vector_number(VectorNumber::Pending, *pending)?;
                let mut sealing =
                    quota.lease(super::calculation::block::BLOCK_BYTES as u64, "maintenance")?;
                let dimension = table.dimension(column).get();
                *pending -= ungrouped_blocks::seal_partition(
                    changes,
                    (column, dimension),
                    (tuple, *entered),
                    &mut sealing,
                    entered.unindexed as usize,
                    *pending,
                )?;
                *entered =
                    partition::partition(&*changes, column, tuple)?.expect("a sealed partition");
                Ok(())
            };
        if entered.unindexed > 0 && entered.pending_bytes + more > room {
            seal(changes, entered, &mut pending)?;
        }
        entered.live += 1;
        entered.pending_bytes += more;
        entered.unindexed = entered
            .unindexed
            .checked_add(1)
            .ok_or_else(|| changes.damaged(Damage::VectorCountShort))?;
        let unindexed = VectorRecord::Pending(moved.vector, entered.number, &moved.row);
        changes.put_vector(unindexed, moved.slot.as_ref().to_vec())?;
        pending = plus(changes, pending, 1)?;
        if changes
            .setting(UnindexedVectorLimit as usize)?
            .number()
            .is_some_and(|n| u64::from(entered.unindexed) >= n)
        {
            seal(changes, entered, &mut pending)?;
        }
    }

    drop(moves);
    held.shrink(move_bytes);
    if changes.streaming() {
        changes.put_part(false)?;
    }
    // Cleanup follows arrivals, after the row part and its owned moves have left memory.
    for ((vector, _), Touched { now: emptied, .. }) in &mut touched {
        if emptied.live == 0 {
            empty(changes, catalog, *vector, emptied, quota)?;
            counts.entry(*vector).or_default().change -= 1;
            *emptied = Partition::default();
        }
    }
    for ((vector, tuple), partition) in &touched {
        let record = VectorRecord::Partition(*vector, tuple);
        if partition.now.live == 0 {
            changes.delete_vector(record)?;
        } else if partition.was != Some(partition.now) {
            changes.put_vector(record, partition.now.encode())?;
        }
    }
    if pending != changes.vector_number(VectorNumber::Pending)? {
        changes.put_vector_number(VectorNumber::Pending, pending)?;
    }
    for (vector, count) in &counts {
        let partitions = VectorNumber::Partitions(*vector);
        let now = changes
            .vector_number(partitions)?
            .checked_add_signed(count.change)
            .ok_or_else(|| changes.damaged(Damage::VectorCountShort))?;
        changes.put_vector_number(partitions, now)?;
        if count.made == 0 {
            continue;
        }
        let next = VectorNumber::NextPartition(*vector);
        changes.put_vector_number(
            next,
            plus(changes, changes.vector_number(next)?, count.made)?,
        )?;
        // A statement over the limit was refused when it ran, so this is the refusal only a
        // commit can see: another transaction made a partition while this one was open.
        if let Some((table, declared)) = catalog.vector(*vector)
            && let Some(limit) = declared.limit()
            && now > u64::from(limit)
        {
            return Err(Error::VectorPartitionLimitExceeded {
                index: table.vector_ref(declared),
                max_partitions: limit,
            });
        }
    }
    // Derive each column's committed live total solely from the partitions already touched.
    for ((vector, _), partition) in &touched {
        let total = result.totals.values.entry(*vector);
        let total = total.or_insert_with(|| before.live(*vector));
        let left = total
            .checked_sub(partition.was.map_or(0, |was| was.live))
            .ok_or_else(|| changes.damaged(Damage::VectorCountShort))?;
        *total = plus(changes, left, partition.now.live)?;
    }
    for ((vector, _), partition) in &touched {
        let (_, column) = catalog.vector(*vector).expect("a staged vector's column");
        let old_total = before.live(*vector);
        let total = result.totals.values[vector];
        let was = partition.was.unwrap_or_default();
        result.wake |= (old_total < column.index_at()) != (total < column.index_at());
        result.wake |= partition.now.building.is_none()
            && build::due(
                &partition.now,
                u64::from(partition.now.unindexed),
                column,
                total,
            )
            && !build::due(&was, u64::from(was.unindexed), column, old_total);
    }
    Ok(result)
}

/// Removes a partition's tail blocks, codes, mean, IVF, build and departed-row records,
/// including records staged by this commit; its caller removes the partition entry.
fn empty(
    changes: &mut ChangeSet,
    catalog: &Catalog,
    vector: VectorId,
    emptied: &Partition,
    quota: &Quota,
) -> Result<()> {
    let number = emptied.number;
    for block in emptied.first..emptied.blocks {
        changes.delete_vector(VectorRecord::Block(vector, number, block))?;
        changes.delete_vector(VectorRecord::Binary(vector, number, block))?;
    }
    let (table, column) = catalog.vector(vector).expect("a staged row's column");
    let dimension = table.dimension(column).get();
    if let Some(grouped) = emptied.ivf {
        for record in grouped_blocks::records_of(vector, grouped, dimension) {
            changes.delete_vector(record)?;
        }
    }
    let mut held = quota.lease(0, "empty partition")?;
    abandon(changes, vector, emptied, dimension, &mut held)?;
    departed(changes, (vector, number), None, quota, None)?;
    Ok(())
}

/// The staged rows whose vector leaves a key tuple or arrives under one, in the order of
/// table and row key. A row with a vector before and after moves when its key tuple or its
/// vector changed: the vector it had is loaded to tell, and given back.
fn moves(changes: &ChangeSet, catalog: &Catalog, held: &mut Lease) -> Result<Vec<Move>> {
    let base = changes.base();
    let mut moves = Vec::new();
    let mut cover = held.peak_lease();
    for id in changes.changed_tables().map(|changed| changed.id) {
        let Some(table) = catalog.by_id(id).filter(|t| !t.vectors.is_empty()) else {
            continue;
        };
        let staged = changes.rows_changed();
        for (_, key, staged, _) in staged.filter(|staged| staged.0 == table.id) {
            let before = base.row(table.id, key, &mut cover)?;
            for column in &table.vectors {
                let (leaves, enters) = tuples(table, column, before.as_ref(), staged, base, held)?;
                if leaves == enters {
                    // The row has a vector under one tuple before and after, or none. A vector
                    // the row left where it is has not changed.
                    let at = position(table, &column.column, base)?;
                    let kept =
                        staged.is_some_and(|(_, left)| left.iter().any(|(slot, _)| *slot == at));
                    let (Some(row), Some((values, _)), true, false) =
                        (&before, staged, leaves.is_some(), kept)
                    else {
                        continue;
                    };
                    let taken = held.bytes();
                    let same = match &*table.cell(row, at) {
                        Cell::Here(vector) => *vector == values[at],
                        Cell::Beside(beside) => base.load(beside, held)? == values[at],
                    };
                    held.shrink(held.bytes() - taken);
                    if same {
                        continue;
                    }
                }
                let keys = [Some(key), leaves.as_ref(), enters.as_ref()];
                let keys = keys.into_iter().flatten();
                let bytes: usize = keys.map(|key| key.as_bytes().len()).sum();
                let slot = match (&enters, staged) {
                    (Some(_), Some((values, left))) => {
                        slot_of(table, column, values, left, base, held)?
                    }
                    _ => Vec::new(),
                };
                held.grow((bytes + slot.len()) as u64)?;
                held.room(&mut moves, usize::MAX)?;
                moves.push(Move {
                    vector: column.id,
                    row: key.clone(),
                    leaves,
                    enters,
                    slot,
                });
            }
        }
    }
    Ok(moves)
}

/// The slot of a staged row's vector, loaded first where it was left beside the row.
fn slot_of(
    table: &crate::schema::Table,
    column: &VectorColumn,
    values: &[Value],
    left: &[(usize, crate::store::Beside)],
    base: &dyn Read,
    held: &mut Lease,
) -> Result<Vec<u8>> {
    let at = position(table, &column.column, base)?;
    let taken = held.bytes();
    let loaded = match left.iter().find(|(slot, _)| *slot == at) {
        Some((_, beside)) => Some(base.load(beside, held)?),
        None => None,
    };
    let Value::Vector(numbers) = loaded.as_ref().unwrap_or(&values[at]) else {
        return Err(base.damaged(Damage::StagedVector));
    };
    let mut slot = vec![0; slot_len(numbers.len())];
    write_slot(numbers, &mut slot);
    held.shrink(held.bytes() - taken);
    Ok(slot)
}

/// The partition under a key tuple as the commit has it so far: read from the committed moment
/// the first time, and kept for the length of the call.
fn touch<'a>(
    touched: &'a mut BTreeMap<(VectorId, Key), Touched>,
    read: &dyn Read,
    column: &VectorColumn,
    tuple: &Key,
    held: &mut Lease,
) -> Result<&'a mut Touched> {
    // The tuple is copied to look it up: its bytes are taken first, and kept with a new entry.
    let bytes = tuple.as_bytes().len() as u64
        + crate::memory::node::<((VectorId, Key), Touched)>()
            * if touched.is_empty() { 4 } else { 1 };
    held.grow(bytes)?;
    Ok(match touched.entry((column.id, tuple.clone())) {
        Entry::Occupied(known) => {
            let known = known.into_mut();
            held.shrink(bytes);
            known
        }
        Entry::Vacant(first) => {
            let was = partition::partition(read, column, tuple)?;
            let now = was.unwrap_or_default();
            first.insert(Touched { was, now })
        }
    })
}

fn abandon(
    changes: &mut ChangeSet,
    vector: VectorId,
    partition: &Partition,
    dimension: usize,
    held: &mut Lease,
) -> Result<()> {
    let number = partition.number;
    if partition.building.is_some()
        && let Some(build) = Build::read(&*changes, vector, number, dimension, held)?
    {
        for record in build.written(vector, number, dimension) {
            changes.delete_vector(record)?;
        }
    }
    Ok(())
}

/// Deletes a partition's `Left` records of noted rows, leapfrogging the two sorted runs
/// through the store's typed lower-bound note seek, with every one, and its `Slot` record,
/// when `table` is `None`.
/// With `into`, keeps each deleted key there and stops at [`build::STEP_SLOTS`] of them: true
/// when it stopped there, so that a call again goes on after them.
fn departed(
    changes: &mut ChangeSet,
    (id, partition): (VectorId, u32),
    table: Option<crate::store::TableId>,
    quota: &Quota,
    mut into: Option<(&mut Vec<Key>, &mut Lease)>,
) -> Result<bool> {
    let _keys = quota.lease(3 * crate::store::KEY_LIMIT as u64, "departed keys")?;
    let mut cursor = Key::from_bytes(&[]);
    loop {
        let (mut next, from) = (None, VectorRecord::Left(id, partition, &cursor));
        changes.vectors(from, &mut |record, _| {
            next = match record {
                VectorRecord::Left(v, p, key) if (v, p) == (id, partition) => Some(key.clone()),
                _ => None,
            };
            Ok(false)
        })?;
        let Some(key) = next else { return Ok(false) };
        let chosen = match table {
            Some(table) => erased_from(changes, table, &key, quota)?,
            None => Some(key.clone()),
        };
        let Some(chosen) = chosen else {
            return Ok(false);
        };
        if chosen == key {
            changes.delete_vector(VectorRecord::Left(id, partition, &key))?;
            if table.is_none() {
                changes.delete_vector(VectorRecord::Slot(id, partition, &key))?;
            }
            if let Some((keys, held)) = into.as_mut() {
                held.room(&mut **keys, usize::MAX)?;
                held.grow(key.as_bytes().len() as u64)?;
                keys.push(key.clone());
                if keys.len() as u64 == build::STEP_SLOTS {
                    return Ok(true);
                }
            }
        }
        cursor = chosen;
    }
}

/// The first key from `from` whose vectors this erase takes: one it took, or one whose row
/// was deleted earlier and whose vectors left behind it selected.
fn erased_from(
    changes: &ChangeSet,
    table: crate::store::TableId,
    from: &Key,
    quota: &Quota,
) -> Result<Option<Key>> {
    let taken = changes.noted_from(b'N', table, from, quota)?;
    let left = changes.noted_from(b'V', table, from, quota)?;
    Ok(match (taken, left) {
        (Some((a, _)), Some((b, _))) => Some(a.min(b)),
        (a, b) => a.or(b).map(|(key, _)| key),
    })
}

/// Hands `each` the key of every `Left` record of `table`'s vectors, or with `only` that key's
/// for each record of it: the rows deleted earlier whose sealed vectors are still kept.
pub(crate) fn left_behind(
    read: &dyn Read,
    table: &crate::schema::Table,
    each: &mut dyn FnMut(&Key) -> Result<()>,
) -> Result<()> {
    for column in &table.vectors {
        partition::for_each(read, column, None, &mut |_, p| {
            let mut cursor = Key::from_bytes(&[]);
            loop {
                let mut next = None;
                let from = VectorRecord::Left(column.id, p.number, &cursor);
                read.vectors(from, &mut |record, _| {
                    next = match record {
                        VectorRecord::Left(v, n, key) if (v, n) == (column.id, p.number) => {
                            Some(key.clone())
                        }
                        _ => None,
                    };
                    Ok(false)
                })?;
                match next {
                    Some(key) => {
                        each(&key)?;
                        // The least key past it.
                        cursor = Key::from_bytes(&[key.as_bytes(), &[0]].concat());
                    }
                    None => return Ok(true),
                }
            }
        })?;
    }
    Ok(())
}

/// Erasure repairs vector-derived records before the commit, including in Caller mode: each
/// erased row's slots are found through its `Slot` record and blanked, and only what they
/// touched is worked out again.
pub(crate) fn erase(changes: &mut ChangeSet, catalog: &Catalog, quota: &Quota) -> Result<()> {
    let changed = changes
        .changed_tables()
        .filter_map(|changed| catalog.by_id(changed.id));
    let tables: Vec<_> = changed.filter(|t| !t.vectors.is_empty()).collect();
    for table in tables {
        if erased_from(changes, table.id, &Key::from_bytes(&[]), quota)?.is_none() {
            continue;
        }
        for column in &table.vectors {
            let (id, dim) = (column.id, table.dimension(column).get());
            let mut after = None;
            loop {
                let mut held = quota.lease(0, "purge vectors")?;
                let mut partitions = Vec::new();
                partition::for_each(&*changes, column, after.as_ref(), &mut |tuple, p| {
                    held.room(&mut partitions, 128)?;
                    held.grow(tuple.as_bytes().len() as u64)?;
                    partitions.push((tuple.clone(), p));
                    Ok(partitions.len() < 128)
                })?;
                if partitions.is_empty() {
                    break;
                }
                after = partitions.last().map(|(key, _)| key.clone());
                for (tuple, mut p) in partitions {
                    let mut room = quota.lease(0, "purge partition")?;
                    let (mut keys, mut more) = (Vec::new(), true);
                    while more {
                        let into = Some((&mut keys, &mut room));
                        more = departed(changes, (id, p.number), Some(table.id), quota, into)?;
                        if keys.is_empty() {
                            break;
                        }
                        if p.building.is_some() {
                            abandon(changes, id, &p, dim, &mut room)?;
                            p.building = None;
                            changes.put_vector(VectorRecord::Partition(id, &tuple), p.encode())?;
                        }
                        repair(changes, (id, &p, dim), &keys, &mut room)?;
                        let bytes = keys.iter().map(|key| key.as_bytes().len() as u64).sum();
                        room.shrink(bytes);
                        keys.clear();
                    }
                }
            }
        }
    }
    Ok(())
}

/// Blanks the slots of `keys`, erased rows of partition `p`, in the blocks their `Slot`
/// records name, and works out again what those slots touched: the IVF's total and the
/// centroids and codes of the groups that lost one, and the codes of the tail blocks blanked,
/// or of every tail block when the mean moved.
fn repair(
    changes: &mut ChangeSet,
    (id, p, dim): (VectorId, &Partition, usize),
    keys: &[Key],
    room: &mut Lease,
) -> Result<()> {
    use super::calculation::block::{BLOCK_BYTES, BlockWriter};
    use super::calculation::centroids;
    use super::ivf::{self, Ivf, Place};
    let before = room.bytes();
    // Each erased slot as (block's number, block, slot, key's place), read from the borrowed
    // record and charged at its exact capacity before the list grows; grouped by block.
    let mut slots: Vec<(u32, u32, u32, usize)> = Vec::new();
    for (at, key) in keys.iter().enumerate() {
        let record = VectorRecord::Slot(id, p.number, key);
        let held = partition::kept(&*changes, record, |v| {
            for [under, block, slot] in partition::slots(v) {
                room.room(&mut slots, usize::MAX)?;
                slots.push((under, block, slot, at));
            }
            Ok::<_, Error>(())
        })?;
        if held.transpose()?.is_some() {
            changes.delete_vector(record)?;
        }
    }
    slots.sort_unstable();
    let slots = slots.chunk_by(|a, b| (a.0, a.1) == (b.0, b.1));
    let slots = slots.map(|run| ((run[0].0, run[0].1), run));
    let g = p.ivf;
    let many = g.is_some_and(|g| g.groups > 1);
    let mut ivf = g.map(|g| Ivf::read(&*changes, id, g, room)).transpose()?;
    let total = |g: partition::Grouped| ivf::total(&*changes, id, g.number, dim, room);
    let mut total = g.filter(|_| many).map(total).transpose()?;
    let groups = g.map_or(0, |g| g.groups as usize);
    let (mut changed, mut moved, mut tail) = (vec![false; groups], false, Vec::new());
    for ((under, block), erased) in slots {
        let in_tail = under == p.number && (p.first..p.blocks).contains(&block);
        let grouped = g.is_some_and(|g| g.number == under && block < g.blocks);
        if !in_tail && !grouped {
            continue;
        }
        let record = VectorRecord::Block(id, under, block);
        let writer = grouped_blocks::with_block(&*changes, record, dim, &mut |reader| {
            room.grow(3 * BLOCK_BYTES as u64)?;
            let (mut writer, _) = BlockWriter::new(dim, None, &[]);
            let blank = vec![0; super::calculation::quantized_vector::slot_len(dim)];
            let (empty, mut hit) = (Key::from_bytes(&[]), false);
            for at in 0..reader.len() {
                let key = reader.key(at);
                let gone = erased
                    .iter()
                    .any(|(_, _, slot, k)| *slot as usize == at && keys[*k] == key);
                hit |= gone;
                if gone && grouped {
                    let place = Place {
                        block,
                        slot: at as u32,
                    };
                    let starts = &ivf.as_ref().expect("an IVF in force").starts;
                    changed[(starts.partition_point(|s| *s <= place) - 1).min(groups - 1)] = true;
                    if let Some((count, sum)) = &mut total {
                        centroids::scaled(sum, reader.slot(at), -1.0);
                        *count = count.saturating_sub(1);
                        moved = true;
                    }
                }
                let (key, slot) = if gone {
                    (&empty, &blank[..])
                } else {
                    (&key, reader.slot(at))
                };
                writer.push_slot(key, slot);
            }
            Ok(hit.then_some(writer))
        })?;
        if let Some(writer) = writer {
            let bytes = writer.bytes() as u64;
            room.grow(bytes)?;
            let value = writer.finish();
            room.shrink(bytes);
            changes.put_vector(record, value)?;
            if in_tail {
                tail.push(block);
            }
        }
        room.shrink(3 * BLOCK_BYTES as u64);
    }
    if let (Some(g), Some(ivf)) = (g.filter(|_| many), ivf.as_mut()) {
        regroup(changes, (id, g, dim), ivf, &changed, room)?;
    }
    let mean = match &total {
        Some(total) if moved => {
            ivf::put_mean(changes, id, g.expect("an IVF in force").number, total)?;
            room.grow(4 * dim as u64)?;
            tail = (p.first..p.blocks).collect();
            Some(centroids::mean(&total.1, total.0))
        }
        Some(_) => Some(ivf::mean(
            &*changes,
            id,
            g.expect("an IVF in force").number,
            dim,
            room,
        )?),
        None => None,
    };
    for block in tail {
        ungrouped_blocks::recode(changes, (id, p.number, block), dim, mean.as_deref(), room)?;
    }
    room.shrink(room.bytes() - before);
    Ok(())
}

/// Works out again, from their blocks as they are now, the centroids of the groups of `ivf`
/// that lost a slot and the codes of the blocks those groups span; a group left with no slot
/// is given no place.
fn regroup(
    changes: &mut ChangeSet,
    (id, g, dim): (VectorId, super::partition::Grouped, usize),
    ivf: &mut super::ivf::Ivf,
    changed: &[bool],
    room: &mut Lease,
) -> Result<()> {
    use super::calculation::binary_code::{code_len, write_code};
    use super::calculation::centroids;
    use super::ivf::{self, Place};
    let (groups, per) = (g.groups as usize, ivf::centroids_per_record(dim));
    let index = (id, g.number, g.groups, dim);
    let starts = &mut ivf.starts;
    let (mut sum, mut hand) = (vec![0.0; dim], (usize::MAX, Vec::new()));
    let (mut empty, mut spanned) = (vec![false; groups], std::collections::BTreeSet::new());
    room.grow((9 * dim + groups) as u64)?;
    let flush = |changes: &mut ChangeSet, room: &mut Lease, hand: &mut (usize, Vec<f32>)| {
        if !hand.1.is_empty() {
            room.grow(4 * hand.1.len() as u64)?;
            ivf::put_centroids_at(changes, (id, g.number, hand.0 as u32), &hand.1)?;
            room.shrink(8 * std::mem::take(&mut hand.1).len() as u64);
        }
        Ok::<_, Error>(())
    };
    for group in (0..groups).filter(|group| changed[*group]) {
        let (from, end) = (starts[group], starts[group + 1]);
        let mut live = false;
        sum.fill(0.0);
        for block in from.block..end.block + u32::from(end.slot > 0) {
            spanned.insert(block);
            let record = VectorRecord::Block(id, g.number, block);
            grouped_blocks::with_block(&*changes, record, dim, &mut |owned| {
                let (lo, len) = (from.max(Place { block, slot: 0 }).slot, owned.len() as u32);
                let hi = end.min(Place { block, slot: len }).slot;
                if (from.block == block && from.slot > len)
                    || (end.block == block && end.slot > len)
                {
                    return Err(changes.damaged(Damage::GroupBounds));
                }
                for slot in
                    (lo as usize..hi as usize).filter(|at| !owned.key(*at).as_bytes().is_empty())
                {
                    live = true;
                    centroids::add(&mut sum, owned.slot(slot));
                }
                Ok(())
            })?;
        }
        empty[group] = !live;
        if hand.0 != group / per {
            flush(changes, room, &mut hand)?;
            let from = group / per * per;
            let range = from as u32..(from + per).min(groups) as u32;
            hand = (
                group / per,
                ivf::centroid_range(&*changes, index, range, room)?,
            );
        }
        let centroid = &mut hand.1[(group % per) * dim..][..dim];
        centroid.fill(0.0);
        centroids::normalize(&sum, centroid);
    }
    flush(changes, room, &mut hand)?;
    drop(sum);
    room.shrink(8 * dim as u64);
    if empty.iter().any(|empty| *empty) {
        for group in (1..groups).rev() {
            if empty[group] {
                starts[group] = starts[group + 1];
            }
        }
        // The first groups that are empty begin, with the first that is not, at the start.
        let first =
            (0..groups).position(|group| !empty[group] && starts[group] != starts[group + 1]);
        // Keep the final block boundary at starts[groups] even when every group is empty.
        starts[..=first.unwrap_or(groups - 1)].fill(Place::default());
        let bytes = (12 + 8 * starts.len()) as u64;
        room.grow(bytes)?;
        let value = ivf.encode();
        room.shrink(bytes);
        changes.put_vector(VectorRecord::Ivf(id, g.number), value)?;
    }
    let starts = &ivf.starts;
    for block in spanned {
        let record = VectorRecord::Block(id, g.number, block);
        let codes = grouped_blocks::with_block(&*changes, record, dim, &mut |slots| {
            room.grow((4 + slots.len() * code_len(dim)) as u64)?;
            let mut codes = vec![0; 4 + slots.len() * code_len(dim)];
            codes[..4].copy_from_slice(&(slots.len() as u32).to_le_bytes());
            let (mut record, mut centroids) = (usize::MAX, Vec::new());
            for (slot, code) in codes[4..].chunks_exact_mut(code_len(dim)).enumerate() {
                let place = Place {
                    block,
                    slot: slot as u32,
                };
                let group = (starts.partition_point(|s| *s <= place) - 1).min(groups - 1);
                if record != group / per {
                    let bytes = 4 * centroids.len() as u64;
                    drop(std::mem::take(&mut centroids));
                    room.shrink(bytes);
                    record = group / per;
                    let from = record * per;
                    let range = from as u32..(from + per).min(groups) as u32;
                    centroids = ivf::centroid_range(&*changes, index, range, room)?;
                }
                write_code(
                    slots.slot(slot),
                    &centroids[(group % per) * dim..][..dim],
                    code,
                );
            }
            let held = 4 * centroids.len() as u64;
            drop(centroids);
            room.shrink(held);
            Ok(codes)
        })?;
        room.shrink(codes.len() as u64);
        changes.put_vector(VectorRecord::Binary(id, g.number, block), codes)?;
    }
    room.shrink(groups as u64);
    Ok(())
}
