//! Ungrouped blocks: the vectors that wait on pending lists are written into blocks, in the
//! order they are read, and stay there until a build groups them.

use super::calculation::binary_code::{code_len, codes_of};
use super::calculation::block::{self, BLOCK_BYTES, BlockReader, BlockWriter};
use super::calculation::quantized_vector::{quantized_len, valid_quantized};
use super::ivf;
use super::ivf::build::{STEP_SLOTS, Waited, Work};
use super::ivf::grouped_blocks;
use super::partition::{self, Partition};
use crate::memory::{Lease, Quota};
use crate::schema::{Catalog, VectorColumn};
use crate::settings::UnindexedVectorLimit;
use crate::store::{ChangeSet, Key, Read, VectorId, VectorNumber, VectorRecord};
use crate::types::{Damage, Result};

/// Whether the vectors that wait in a partition go into blocks now: as many wait as `limit` says,
/// or, with no limit, more than a block holds. Those of a partition an IVF is due for go into
/// blocks as its build begins. Time alone brings nothing into a block.
fn waited_enough(p: &Partition, limit: Option<u64>) -> bool {
    let reached = match limit {
        Some(limit) => u64::from(p.pending) >= limit,
        None => p.pending_bytes > BLOCK_BYTES as u64 - 4,
    };
    p.pending > 0 && reached
}

/// Finds a partition of `column` whose waiting vectors go into blocks now.
/// The scan does not need the writer's turn: [`write_waiting`] asks again.
pub(crate) fn waiting_partition(read: &dyn Read, column: &VectorColumn) -> Result<Option<Work>> {
    let mut due = None;
    let limit = read.setting(UnindexedVectorLimit as usize)?.number();
    partition::for_each(read, column, None, &mut |tuple, p| {
        if waited_enough(&p, limit) && due.as_ref().is_none_or(|w: &Work| p.number < w.number) {
            due = Some(Work {
                vector: column.id,
                number: p.number,
                tuple: tuple.clone(),
            });
        }
        Ok(true)
    })?;
    Ok(due)
}

/// Stages one block of the waiting vectors [`waiting_partition`] found, 4,096 vectors at most, and
/// answers how many.
/// Stages nothing when they may wait again.
pub(crate) fn write_waiting(
    changes: &mut ChangeSet,
    catalog: &Catalog,
    quota: &Quota,
    work: &Work,
) -> Result<u64> {
    let Some((table, column)) = catalog.vector(work.vector) else {
        return Ok(0);
    };
    let Some(mut p) = partition::find(&*changes, column, &work.tuple)? else {
        return Ok(0);
    };
    let limit = changes.setting(UnindexedVectorLimit as usize)?.number();
    if p.number != work.number || !waited_enough(&p, limit) {
        return Ok(0);
    }
    let mut held = quota.lease(0, "maintenance")?;
    let at = (column, table.dimension(column).get());
    write_block(
        changes,
        at,
        (&work.tuple, &mut p),
        &mut held,
        STEP_SLOTS as usize,
        None,
    )
    .map(|(moved, _)| moved)
}

/// Stages one block of the vectors that wait in `partition`, filed under `tuple`: `most` at most.
/// Writes the partition's record with it, and answers how many went in and the key of the first
/// left. With `waited`, only those that waited then, from its key on, as they are now.
pub(super) fn write_block(
    changes: &mut ChangeSet,
    (column, dimension): (&VectorColumn, usize),
    (tuple, partition): (&Key, &mut Partition),
    held: &mut Lease,
    most: usize,
    waited: Option<&Waited>,
) -> Result<(u64, Option<Key>)> {
    if partition.pending == 0 {
        return Ok((0, None));
    }
    let before = held.bytes();
    held.grow(BLOCK_BYTES as u64)?;
    let pending = changes.vector_number(VectorNumber::Pending)?;
    let at = (column, dimension);
    let moved = write_pending(
        changes,
        at,
        (tuple, *partition),
        held,
        (most, waited),
        pending,
    )?;
    held.shrink(held.bytes() - before);
    *partition = partition::find(&*changes, column, tuple)?.expect("a partition with blocks");
    Ok(moved)
}

/// Bytes one pending vector will occupy in a block, beside its four-byte count.
pub(super) fn bytes(dimension: usize, key: &Key) -> u64 {
    (quantized_len(dimension) + 4 + key.as_bytes().len()) as u64
}

/// Stages the move into one block of the waiting vectors of `column`'s `partition`, which is filed
/// under `tuple`: the first ones in the order they are read, as many as the block takes, and at
/// most `most`, of all or of those `waited`. `remaining` wait over every column. Answers how many
/// it moved, and the key of the first it left.
pub(super) fn write_pending(
    changes: &mut ChangeSet,
    (column, dimension): (&VectorColumn, usize),
    (tuple, mut partition): (&Key, Partition),
    held: &mut Lease,
    (most, waited): (usize, Option<&Waited>),
    remaining: u64,
) -> Result<(u64, Option<Key>)> {
    let (vector, number) = (column.id, partition.number);
    let first = Key::from_bytes(&[]);
    let (from, first): (&dyn Read, _) = match waited {
        Some(waited) => (&waited.moment, &waited.from),
        None => (&*changes, &first),
    };
    let (mut keys, mut slots): (Vec<Key>, Vec<u8>) = (Vec::new(), Vec::new());
    let (mut room, mut moved_bytes, mut next) = (0, 0, None);
    let mut take = |key: &Key, quantized: &[u8]| {
        if !valid_quantized(quantized, dimension) {
            return Err(changes.damaged(Damage::PendingVector));
        }
        let more = bytes(dimension, key);
        if keys.is_empty() {
            room = partition.room(more);
        }
        if keys.len() == most || moved_bytes + more > room {
            next = Some(key.clone());
            return Ok(false);
        }
        moved_bytes += more;
        held.room(&mut keys, most)?;
        held.grow((key.as_bytes().len() + quantized.len()) as u64)?;
        keys.push(key.clone());
        slots.extend_from_slice(quantized);
        Ok(true)
    };
    let from_first = VectorRecord::Pending(vector, number, first);
    from.vectors(from_first, &mut |record, quantized| match record {
        VectorRecord::Pending(id, part, key) if (id, part) == (vector, number) => match waited {
            None => take(key, quantized),
            Some(_) => {
                partition::kept(&*changes, record, |now| take(key, now))?.unwrap_or(Ok(true))
            }
        },
        _ => Ok(false),
    })?;
    if keys.is_empty() {
        return Ok((0, next));
    }
    let len = quantized_len(dimension);

    // The mean is read once, and held until the partition is done.
    let mean = partition
        .ivf
        .filter(|g| g.groups > 1)
        .map(|g| ivf::mean(&*changes, vector, g.number, dimension, held))
        .transpose()?;
    // Its last block is added to while it is not closed and has room for the first of them.
    let open = partition.is_open(bytes(dimension, &keys[0]));
    let block = match partition.ungrouped_end.checked_sub(1) {
        Some(last) if open => last,
        Some(last) => block::next(last).ok_or_else(|| changes.damaged(Damage::Block))?,
        None => 0,
    };
    let begun = |b: &[u8]| {
        grouped_blocks::block(&*changes, b, dimension)
            .map(|_| BlockWriter::new(dimension, Some(b), &keys))
    };
    let (mut writer, _) = if open {
        let last = VectorRecord::Block(vector, number, block);
        partition::kept(&*changes, last, begun)?.ok_or_else(|| changes.damaged(Damage::Block))??
    } else {
        BlockWriter::new(dimension, None, &keys)
    };
    for (key, quantized) in keys.iter().zip(slots.chunks_exact(len)) {
        writer.push_quantized(key, quantized);
        let at = [number, block, writer.len() as u32 - 1];
        partition::update_slot_places(changes, (vector, &partition), key, Some(at), held)?;
        changes.delete_vector(VectorRecord::Pending(vector, number, key))?;
    }
    partition.ungrouped_room = BLOCK_BYTES.saturating_sub(writer.bytes()) as u32;
    // Unlike the writing of groups, this holds BLOCK_BYTES throughout and the change set charges
    // each staged record.
    put_block(
        (vector, number, block),
        writer,
        (held, Lease::shrink),
        (dimension, mean.as_deref().map(|mean| move |_| mean)),
        |record, value| changes.put_vector(record, value),
    )?;
    partition.ungrouped_end = block + 1;
    let moved = keys.len() as u64;
    partition.ungrouped_slots += moved;
    partition.slots_written += moved;
    partition.pending_bytes = partition
        .pending_bytes
        .checked_sub(moved_bytes)
        .ok_or_else(|| changes.damaged(Damage::VectorCountShort))?;
    partition.pending = partition
        .pending
        .checked_sub(keys.len() as u32)
        .ok_or_else(|| changes.damaged(Damage::VectorCountShort))?;
    changes.put_vector(VectorRecord::Partition(vector, tuple), partition.encode())?;
    let left = remaining.checked_sub(moved);
    let left = left.ok_or_else(|| changes.damaged(Damage::VectorCountShort))?;
    changes.put_vector_number(VectorNumber::Pending, left)?;
    Ok((moved, next))
}

/// Stages again the binary codes of a block of `under` from `mean`, or, with none, removes them.
pub(super) fn recode(
    changes: &mut ChangeSet,
    (vector, under, at): (VectorId, u32, u32),
    dimension: usize,
    mean: Option<&[f32]>,
    held: &mut Lease,
) -> Result<()> {
    let code = VectorRecord::Binary(vector, under, at);
    let Some(mean) = mean else {
        return changes.delete_vector(code);
    };
    let block = VectorRecord::Block(vector, under, at);
    let codes = grouped_blocks::with_block(&*changes, block, dimension, &mut |slots| {
        held.grow((4 + slots.len() * code_len(dimension)) as u64)?;
        Ok(codes_of(slots, dimension, &mut |_| mean))
    })?;
    held.shrink(codes.len() as u64);
    changes.put_vector(code, codes)
}

/// Finishes a block with its output reserved first, then writes its binary codes and block.
/// The caller releases each finished allocation before staging it, or retains it for its sink.
pub(super) fn put_block<'a>(
    (vector, under, number): (VectorId, u32, u32),
    writer: BlockWriter,
    (held, mut release): (&mut Lease, impl FnMut(&mut Lease, u64)),
    (dimension, reference): (usize, Option<impl FnMut((u32, u32)) -> &'a [f32]>),
    mut put: impl FnMut(VectorRecord<'static>, Vec<u8>) -> Result<()>,
) -> Result<()> {
    let bytes = writer.bytes() as u64;
    held.grow(bytes)?;
    let block = writer.finish();
    release(held, bytes);
    if let Some(mut reference) = reference {
        let slots = BlockReader::new(&block, dimension);
        let bytes = (4 + slots.len() * code_len(dimension)) as u64;
        held.grow(bytes)?;
        let codes = codes_of(&slots, dimension, &mut |slot| {
            reference((number, slot as u32))
        });
        release(held, bytes);
        put(VectorRecord::Binary(vector, under, number), codes)?;
    }
    put(VectorRecord::Block(vector, under, number), block)
}
