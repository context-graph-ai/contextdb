//! What a commit's rows mean for the vectors: worked out once, inside the commit function, from the
//! complete change set.
//!
//! ```text
//! way in, one of these                                     by
//! the rows of a commit, or of a part of a long write       stage_records
//! ADD COLUMN .. DEFAULT, for the rows that are there       fill_default, one batch of rows at a time
//! ```
//!
//! Both functions end in [`apply_moves`]. A vector leaves its partition, enters one, or does both.
//! A vector that enters waits outside the blocks until one of these: its own commit writes the
//! partition's waiting vectors into a block ([`apply_moves`]), the maintenance worker does
//! (`ungrouped_blocks.rs`), or its row leaves first.
//! Endings: it is in a block, for a build to read; the commit is refused with
//! `VectorPartitionLimitExceeded`, and nothing of it is there; its row left, and its slot is stale
//! until a build (`ivf/build.rs`) or a PURGE (`purge.rs`) takes it out.
//! That one statement would make a partition too many is told sooner, by `partition_limit.rs`.

use crate::settings::UnindexedVectorLimit;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::ops::Bound::{Excluded, Unbounded};

use super::calculation::quantized_vector::{quantized_len, write_quantized};
use super::ivf::build::{self, Build};
use super::ivf::{Condition, grouped_blocks};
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
pub(crate) struct StagedTotals {
    pub totals: Totals,
    pub wake: bool,
}

impl StagedTotals {
    /// A declaration can stage a new column's vectors before any commit passes run.
    pub(crate) fn include_new_columns(
        &mut self,
        read: &dyn Read,
        before: &Catalog,
        after: &Catalog,
    ) -> Result<()> {
        for column in after.tables().iter().flat_map(|table| &table.vectors) {
            if before.vector(column.id).is_none() {
                self.wake |=
                    self.totals.load_column(read, column)? >= column.effective_indexing_threshold();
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
    /// The commit and whose the row was before it, as [`build::stale_slots`] gives them, when the
    /// vector that leaves is in a block; empty when it waits.
    whose: Vec<Value>,
    /// The quantized form of the vector that arrives, the value of its pending record.
    quantized: S,
}

/// One partition the commit's rows touch.
struct Touched {
    /// Its record at the committed moment, `None` when it has none.
    was: Option<Partition>,
    /// Its record as the commit leaves it: with no live vector, it has none.
    now: Partition,
}

/// The partitions touched so far, and what they take.
type Partitions = (BTreeMap<(VectorId, Key), Touched>, Lease);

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
/// moment has it is compared with the row as staged. A vector that is new, changed, or under other
/// partition key values goes on its partition's pending list; the list it was on, if it was on
/// one, lets it go, and a vector that was on none leaves a slot in a block, which a `Departed`
/// record says from then on. A partition is made when its first vector arrives and removed, with
/// every record kept for it, when its last one leaves. A row whose vector and partition key values
/// are as they were stages nothing.
///
/// The commit function calls this under the commit lock, after the change set is laid over the
/// newest moment and every other rule has passed. Refuses with `VectorPartitionLimitExceeded`
/// when a column would end the commit with more partitions than it may have, and stages
/// nothing for a change set that staged no row.
pub(crate) fn stage_records(
    changes: &mut ChangeSet,
    catalog: &Catalog,
    quota: &Quota,
    before: &Totals,
) -> Result<StagedTotals> {
    let mut held = quota.lease(0, "transaction")?;
    let mut touched = (BTreeMap::new(), held.split(0));
    let moves = moves(changes, catalog, &mut touched, &mut held)?;
    apply_moves(changes, catalog, quota, before, (moves, touched), held)
}

/// Stages the new column's default vectors for the rows its declaration inherited, holding
/// only one batch of moves beside the change set and sharing one quantized vector across all moves.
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
    let bytes = quantized_len(default.len());
    let _slot = quota.lease(bytes as u64, "vector default slot")?;
    let mut quantized = vec![0; bytes];
    write_quantized(default, &mut quantized);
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
                    whose: Vec::new(),
                    quantized: quantized.as_slice(),
                });
                if moves.len() == BATCH {
                    break;
                }
            }
        }
        if moves.len() < BATCH {
            let moves = (moves, (BTreeMap::new(), held.split(0)));
            return apply_moves(changes, catalog, quota, &totals, moves, held).map(drop);
        }
        // A full batch stopped on its last entering row. A short batch reached the end,
        // even if the scan passed over rows in states that exclude vectors.
        let last = &moves[BATCH - 1].row;
        let previous = cursor_held.bytes();
        cursor_held.grow(last.as_bytes().len() as u64)?;
        cursor = Some(last.clone());
        cursor_held.shrink(previous);
        let moves = (moves, (BTreeMap::new(), held.split(0)));
        totals = apply_moves(changes, catalog, quota, &totals, moves, held)?.totals;
    }
}

fn apply_moves<S: AsRef<[u8]>>(
    changes: &mut ChangeSet,
    catalog: &Catalog,
    quota: &Quota,
    before: &Totals,
    (moves, (mut touched, mut known)): (Vec<Move<S>>, Partitions),
    mut held: Lease,
) -> Result<StagedTotals> {
    let mut result = StagedTotals {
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
    let limit = changes.setting(UnindexedVectorLimit as usize)?.number();
    let mut counts: BTreeMap<VectorId, Count> = BTreeMap::new();

    // Every vector that leaves, before any that enters: a row changed in place has its old and its
    // new pending record under one key, so the old one goes before the new one comes.
    for moved in &moves {
        let Some(tuple) = &moved.leaves else { continue };
        let (table, column) = catalog.vector(moved.vector).expect("a staged column");
        let left = &mut touch(&mut touched, &*changes, column, tuple, &mut known)?.now;
        let fewer = left.live.checked_sub(1);
        left.live = fewer.ok_or_else(|| changes.damaged(Damage::VectorCountShort))?;
        if moved.whose.is_empty() {
            changes.delete_vector(VectorRecord::Pending(moved.vector, left.number, &moved.row))?;
            left.pending_bytes = left
                .pending_bytes
                .checked_sub(ungrouped_blocks::bytes(
                    table.dimension(column).get(),
                    &moved.row,
                ))
                .ok_or_else(|| changes.damaged(Damage::VectorCountShort))?;
            left.pending = left
                .pending
                .checked_sub(1)
                .ok_or_else(|| changes.damaged(Damage::VectorCountShort))?;
            let fewer = pending.checked_sub(1);
            pending = fewer.ok_or_else(|| changes.damaged(Damage::VectorCountShort))?;
        } else {
            // The row leaves a slot in a block: every slot of its key written so far is stale. A
            // running build keeps the departure in force at its source view. The slots the key
            // still has are the newest, so what is told of older ones goes.
            let fence = changes.base().commit().0 + 1;
            let record = VectorRecord::Departed(moved.vector, left.number, &moved.row);
            let (mut through, mut slots, mut room) = ((0, 0), Vec::new(), held.split(0));
            let told = partition::kept(&*changes, record, |v| {
                let pairs = build::decode_departed(&*changes, left, v)?;
                Ok::<_, Error>((pairs, build::stale_slots(&*changes, v, &mut room)?))
            })?;
            if let Some(([last, before], earlier)) = told.transpose()? {
                if let Some((_, source)) = left.building {
                    through = if last.1 <= source { last } else { before };
                }
                let places = VectorRecord::SlotPlaces(moved.vector, left.number, &moved.row);
                let count = |v: &[u8]| partition::slot_places(v).count();
                let still = 4 * partition::kept(&*changes, places, count)?.unwrap_or(1);
                slots = earlier;
                slots.drain(..(slots.len() + 4).saturating_sub(still));
            }
            slots.extend(moved.whose.iter().cloned());
            let pairs = [left.slots_written, fence, through.0, through.1].map(u64::to_le_bytes);
            let slots = Key::from_values(&slots, &[])?;
            changes.put_vector(record, [&pairs.concat(), slots.as_bytes()].concat())?;
        }
    }
    // Every vector that enters. It waits, until this commit or the worker writes it into a block.
    for moved in &moves {
        let Some(tuple) = &moved.enters else { continue };
        let (table, column) = catalog.vector(moved.vector).expect("a staged column");
        let entry = touch(&mut touched, &*changes, column, tuple, &mut known)?;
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
        // A last block that cannot take the arriving record is full from here on.
        if u64::from(entered.ungrouped_room) < more {
            entered.ungrouped_room = 0;
        }
        let write_block =
            |changes: &mut ChangeSet, entered: &mut Partition, pending: &mut u64| -> Result<()> {
                let record = VectorRecord::Partition(moved.vector, tuple);
                changes.put_vector(record, entered.encode())?;
                changes.put_vector_number(VectorNumber::Pending, *pending)?;
                let mut held = quota.lease(0, "maintenance")?;
                let at = (column, table.dimension(column).get());
                let to = (tuple, entered);
                *pending -= ungrouped_blocks::write_block(changes, at, to, &mut held, usize::MAX)?;
                Ok(())
            };
        // No UNINDEXED_VECTOR_LIMIT is set, and with it what waits is more than the block has room
        // for: written before it comes in.
        let full = entered.pending_bytes + more > entered.room(more);
        if limit.is_none() && entered.pending > 0 && full {
            write_block(changes, entered, &mut pending)?;
        }
        entered.live += 1;
        entered.pending_bytes += more;
        entered.pending = entered
            .pending
            .checked_add(1)
            .ok_or_else(|| changes.damaged(Damage::VectorCountShort))?;
        let waiting = VectorRecord::Pending(moved.vector, entered.number, &moved.row);
        changes.put_vector(waiting, moved.quantized.as_ref().to_vec())?;
        pending = plus(changes, pending, 1)?;
        // UNINDEXED_VECTOR_LIMIT is reached: one block of them is written with it.
        if limit.is_some_and(|n| u64::from(entered.pending) >= n) {
            write_block(changes, entered, &mut pending)?;
        }
    }

    drop(moves);
    held.shrink(move_bytes);
    if changes.streaming() {
        changes.put_part(false)?;
    }
    // A partition whose last vector left goes with every record it has, after the row part and
    // its owned moves have left memory.
    for ((vector, _), Touched { now: emptied, .. }) in &mut touched {
        if emptied.live == 0 {
            remove_emptied_partition(changes, catalog, *vector, emptied, quota)?;
            counts.entry(*vector).or_default().change -= 1;
            *emptied = Partition::default();
        }
    }
    // The records of the partitions, and how many vectors wait in the store.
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
    // How many partitions the column has now: more than its MAX_PARTITIONS refuses the commit.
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
            && let Some(limit) = declared.effective_max_partitions()
            && now > u64::from(limit)
        {
            return Err(Error::VectorPartitionLimitExceeded {
                index: table.vector_ref(declared),
                max_partitions: limit,
            });
        }
    }
    // How many vectors each column has now, from the partitions already touched alone, and
    // whether a build became due.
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
        result.wake |= (old_total < column.effective_indexing_threshold())
            != (total < column.effective_indexing_threshold());
        result.wake |= partition.now.building.is_none()
            && build::due(&partition.now, column, total)
            && !build::due(&was, column, old_total);
    }
    Ok(result)
}

/// Removes a partition's ungrouped blocks, codes, mean, IVF, build and departed-row records,
/// including records staged by this commit; its caller removes the partition entry.
fn remove_emptied_partition(
    changes: &mut ChangeSet,
    catalog: &Catalog,
    vector: VectorId,
    emptied: &mut Partition,
    quota: &Quota,
) -> Result<()> {
    let number = emptied.number;
    for block in emptied.ungrouped_start..emptied.ungrouped_end {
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
    abandon_build(changes, vector, emptied, dimension, &mut held)?;
    // Every row has left the partition and its blocks are gone, so for each row the note that it
    // left goes, and the list of where its slots are.
    let _keys = quota.lease(3 * crate::store::KEY_LIMIT as u64, "departed keys")?;
    let mut cursor = Key::from_bytes(&[]);
    while let Some(key) = next_departed_key(&*changes, (vector, number), &cursor)? {
        changes.delete_vector(VectorRecord::Departed(vector, number, &key))?;
        changes.delete_vector(VectorRecord::SlotPlaces(vector, number, &key))?;
        cursor = key;
    }
    Ok(())
}

/// The first key from `from` on whose row has departed from a slot in a block of this partition.
pub(super) fn next_departed_key(
    read: &dyn Read,
    (vector, partition): (VectorId, u32),
    from: &Key,
) -> Result<Option<Key>> {
    let mut next = None;
    let from = VectorRecord::Departed(vector, partition, from);
    read.vectors(from, &mut |record, _| {
        next = match record {
            VectorRecord::Departed(v, p, key) if (v, p) == (vector, partition) => Some(key.clone()),
            _ => None,
        };
        Ok(false)
    })?;
    Ok(next)
}

/// The staged rows whose vector leaves a key tuple or arrives under one, in the order of
/// table and row key. A row with a vector before and after moves when its key tuple or its
/// vector changed: the vector it had is loaded to tell, and given back.
fn moves(
    changes: &ChangeSet,
    catalog: &Catalog,
    (touched, known): &mut Partitions,
    held: &mut Lease,
) -> Result<Vec<Move>> {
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
                let mut whose = Vec::new();
                if let (Some(row), Some(tuple)) = (&before, &leaves) {
                    let number = touch(touched, changes, column, tuple, known)?.now.number;
                    let waiting = VectorRecord::Pending(column.id, number, key);
                    if partition::kept(changes, waiting, |_| ())?.is_none() {
                        held.grow(4 * size_of::<Value>() as u64)?;
                        whose = Vec::with_capacity(4);
                        whose.push(Value::Int64(changes.commit_number().0 as i64));
                        for at in table.sight_columns() {
                            whose.push(match at.map(|at| table.cell(row, at)).as_deref() {
                                None => Value::Null,
                                Some(Cell::Here(value)) => {
                                    held.grow(crate::types::heap_bytes(value))?;
                                    value.clone()
                                }
                                Some(Cell::Beside(beside)) => base.load(beside, held)?,
                            });
                        }
                    }
                }
                let keys = [Some(key), leaves.as_ref(), enters.as_ref()];
                let keys = keys.into_iter().flatten();
                let bytes: usize = keys.map(|key| key.as_bytes().len()).sum();
                let quantized = match (&enters, staged) {
                    (Some(_), Some((values, left))) => {
                        quantized_of(table, column, values, left, base, held)?
                    }
                    _ => Vec::new(),
                };
                held.grow((bytes + quantized.len()) as u64)?;
                held.room(&mut moves, usize::MAX)?;
                moves.push(Move {
                    vector: column.id,
                    row: key.clone(),
                    leaves,
                    enters,
                    whose,
                    quantized,
                });
            }
        }
    }
    Ok(moves)
}

/// The quantized form of a staged row's vector, loaded first where it was left beside the row.
fn quantized_of(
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
    let mut quantized = vec![0; quantized_len(numbers.len())];
    write_quantized(numbers, &mut quantized);
    held.shrink(held.bytes() - taken);
    Ok(quantized)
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
            let was = partition::find(read, column, tuple)?;
            let now = was.unwrap_or_default();
            first.insert(Touched { was, now })
        }
    })
}

/// Gives up the build under way, if there is one: every record it has written goes, also when its
/// own record is damaged. The caller writes the partition's record again, or removes it.
pub(super) fn abandon_build(
    changes: &mut ChangeSet,
    vector: VectorId,
    partition: &mut Partition,
    dimension: usize,
    held: &mut Lease,
) -> Result<()> {
    let number = partition.number;
    match Build::of(&*changes, vector, partition, dimension, held)? {
        Condition::None => (),
        Condition::Sound(build) => {
            for record in build.written(vector, number, dimension) {
                changes.delete_vector(record)?;
            }
        }
        Condition::Damaged => {
            build::discard_damaged_build(changes, vector, partition)?;
            changes.delete_vector(VectorRecord::Build(vector, number))?;
        }
    }
    partition.building = None;
    Ok(())
}
