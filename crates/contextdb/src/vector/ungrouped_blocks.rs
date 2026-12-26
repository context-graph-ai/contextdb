//! Ungrouped blocks: the vectors that wait on pending lists are written into blocks, in the
//! order they are read, and stay there until a build groups them.

use super::calculation::binary_code::{code_len, codes_of};
use super::calculation::block::{self, BLOCK_BYTES, BlockReader, BlockWriter};
use super::calculation::quantized_vector::{quantized_len, valid_quantized};
use super::ivf;
use super::ivf::build::{Work, due, due_with_waiting};
use super::ivf::grouped_blocks;
use super::partition::{self, Partition};
use crate::memory::{Lease, Quota};
use crate::schema::{Catalog, VectorColumn};
use crate::settings::UnindexedVectorLimit;
use crate::store::{ChangeSet, Key, Read, VectorId, VectorNumber, VectorRecord};
use crate::types::{Damage, Result};

/// Whether the vectors that wait in a partition go into blocks now: as many wait as `limit` says,
/// or, with no limit, more than a block holds; or an IVF is due with them alone. One that is due
/// or being built without them reads the blocks there were when it began, so they wait on. Time
/// alone brings nothing into a block.
fn waited_enough(p: &Partition, limit: Option<u64>, column: &VectorColumn, vectors: u64) -> bool {
    let reached = match limit {
        Some(limit) => u64::from(p.pending) >= limit,
        None => p.pending_bytes > BLOCK_BYTES as u64 - 4,
    };
    let due_only_with_them = || {
        p.building.is_none()
            && !due(p, p.pending.into(), column, vectors)
            && due_with_waiting(p, column, vectors)
    };
    p.pending > 0 && (reached || due_only_with_them())
}

/// Finds a partition of `column` whose waiting vectors go into blocks now. `vectors` is how many
/// the column has. The scan does not need the writer's turn: [`write_waiting`] asks again.
pub(crate) fn waiting_partition(
    read: &dyn Read,
    column: &VectorColumn,
    vectors: u64,
) -> Result<Option<Work>> {
    let mut due = None;
    let limit = read.setting(UnindexedVectorLimit as usize)?.number();
    partition::for_each(read, column, None, &mut |tuple, p| {
        if waited_enough(&p, limit, column, vectors)
            && due.as_ref().is_none_or(|w: &Work| p.number < w.number)
        {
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
    vectors: u64,
) -> Result<u64> {
    let Some((table, column)) = catalog.vector(work.vector) else {
        return Ok(0);
    };
    let Some(p) = partition::find(&*changes, column, &work.tuple)? else {
        return Ok(0);
    };
    let limit = changes.setting(UnindexedVectorLimit as usize)?.number();
    if p.number != work.number || !waited_enough(&p, limit, column, vectors) {
        return Ok(0);
    }
    let mut held = quota.lease(BLOCK_BYTES as u64, "maintenance")?;
    let pending = changes.vector_number(VectorNumber::Pending)?;
    let dimension = table.dimension(column).get();
    write_pending(
        changes,
        (column, dimension),
        (&work.tuple, p),
        &mut held,
        p.fill_a_block().min(4096),
        pending,
    )
}

/// Bytes one pending vector will occupy in a block, beside its four-byte count.
pub(super) fn bytes(dimension: usize, key: &Key) -> u64 {
    (quantized_len(dimension) + 4 + key.as_bytes().len()) as u64
}

/// Stages the move into blocks of at most `most` of the waiting vectors of `column`'s `partition`,
/// which is filed under `tuple`, of the `remaining` that wait over every column. Answers how many.
pub(super) fn write_pending(
    changes: &mut ChangeSet,
    (column, dimension): (&VectorColumn, usize),
    (tuple, mut partition): (&Key, Partition),
    held: &mut Lease,
    most: usize,
    remaining: u64,
) -> Result<u64> {
    let (vector, number) = (column.id, partition.number);
    let first = Key::from_values(&[], &[])?;
    let (mut keys, mut slots): (Vec<Key>, Vec<u8>) = (Vec::new(), Vec::new());
    changes.vectors(
        VectorRecord::Pending(vector, number, &first),
        &mut |record, quantized| {
            let VectorRecord::Pending(id, part, key) = record else {
                return Ok(false);
            };
            if (id, part) != (vector, number) {
                return Ok(false);
            }
            if !valid_quantized(quantized, dimension) {
                return Err(changes.damaged(Damage::PendingVector));
            }
            held.room(&mut keys, most)?;
            held.grow((key.as_bytes().len() + quantized.len()) as u64)?;
            keys.push(key.clone());
            slots.extend_from_slice(quantized);
            Ok(keys.len() < most)
        },
    )?;
    if keys.is_empty() {
        return Ok(0);
    }
    let len = quantized_len(dimension);

    // The mean is read once, and held until the partition is done.
    let mean = partition
        .ivf
        .filter(|g| g.groups > 1)
        .map(|g| ivf::mean(&*changes, vector, g.number, dimension, held))
        .transpose()?;
    // Unlike the writing of groups, this holds BLOCK_BYTES throughout and the change set charges
    // each staged record.
    let put = |changes: &mut ChangeSet, held: &mut Lease, block, writer| {
        let reference = mean.as_deref().map(|mean| move |_| mean);
        let sink = |record, value| changes.put_vector(record, value);
        let held = (held, Lease::shrink);
        let reference = (dimension, reference);
        put_block((vector, number, block), writer, held, reference, sink)
    };

    // Its last block is added to while it has room and is not closed. A writer is made, after
    // the block before it is staged, with room for exactly the slots still to come, which
    // `left` counts.
    let open = partition.ungrouped_end > partition.closed && partition.ungrouped_room > 0;
    let mut block = match partition.ungrouped_end.checked_sub(1) {
        Some(last) if open => last,
        Some(last) => block::next(last).ok_or_else(|| changes.damaged(Damage::Block))?,
        None => 0,
    };
    let begun = |b: &[u8]| {
        grouped_blocks::block(&*changes, b, dimension)
            .map(|_| BlockWriter::new(dimension, Some(b), &keys))
    };
    let (mut writer, mut left) = if open {
        let last = VectorRecord::Block(vector, number, block);
        partition::kept(&*changes, last, begun)?.ok_or_else(|| changes.damaged(Damage::Block))??
    } else {
        BlockWriter::new(dimension, None, &keys)
    };
    for (done, (key, quantized)) in keys.iter().zip(slots.chunks_exact(len)).enumerate() {
        if left == 0 {
            // A block that was full before this call is left as it is.
            if writer.len() > 0 {
                put(changes, held, block, writer)?;
            }
            block = block::next(block).ok_or_else(|| changes.damaged(Damage::Block))?;
            (writer, left) = BlockWriter::new(dimension, None, &keys[done..]);
        }
        writer.push_quantized(key, quantized);
        let at = [number, block, writer.len() as u32 - 1];
        partition::update_slot_places(changes, (vector, &partition), key, Some(at), held)?;
        left -= 1;
        changes.delete_vector(VectorRecord::Pending(vector, number, key))?;
    }
    partition.ungrouped_room = BLOCK_BYTES.saturating_sub(writer.bytes()) as u32;
    put(changes, held, block, writer)?;
    partition.ungrouped_end = block + 1;
    let moved = keys.len() as u64;
    partition.ungrouped_slots += moved;
    partition.slots_written += moved;
    let moved_bytes: u64 = keys.iter().map(|key| bytes(dimension, key)).sum();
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
    Ok(moved)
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
