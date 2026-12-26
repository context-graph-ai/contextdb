//! Nothing of the vector of a row that a PURGE takes is left: its slots are blanked, and what was
//! worked out from them is worked out again.
//!
//! One way in: the commit of a PURGE. `erase/mod.rs` first asks [`for_each_departed_key`] what
//! stale slots tell of the rows that left them, and says which of them the PURGE takes; then
//! `stage_records` (`write.rs`) takes the PURGE's own rows out as it does for any DELETE; then
//! [`erase`] runs, in the same commit.
//! One ending: no block, code, centroid or mean has anything of the rows it took. Refused for
//! memory, the whole statement is refused.

use super::calculation::binary_code::{code_len, write_code};
use super::calculation::block::{BLOCK_BYTES, BlockWriter};
use super::calculation::centroids;
use super::calculation::quantized_vector::quantized_len;
use super::ivf::build;
use super::ivf::grouped_blocks;
use super::ivf::{self, Ivf, Place};
use super::partition::{self, Grouped, Partition};
use super::partition_limit::tuples;
use super::ungrouped_blocks;
use super::write::{abandon_build, next_departed_key};
use crate::memory::{Lease, Quota};
use crate::schema::{Catalog, Table, VectorColumn};
use crate::store::{ChangeSet, KEY_LIMIT, Key, Read, TableId, VectorId, VectorRecord};
use crate::types::{Damage, Error, Result, Value};

/// Takes a `Departed` record's column, partition key and row key, and its stale slots.
type EachDeparted<'a> = dyn FnMut(&VectorColumn, [&Key; 2], &[Value]) -> Result<()> + 'a;

/// Hands `each` every `Departed` record of `table`'s vectors, for vectors that rows left in blocks
/// when they were deleted or changed, with what [`build::stale_slots`] reads in it.
pub(crate) fn for_each_departed_key(
    read: &dyn Read,
    table: &Table,
    held: &mut Lease,
    each: &mut EachDeparted<'_>,
) -> Result<()> {
    for column in &table.vectors {
        partition::for_each(read, column, None, &mut |tuple, p| {
            let from = VectorRecord::Departed(column.id, p.number, &Key::from_bytes(&[]));
            read.vectors(from, &mut |record, value| match record {
                VectorRecord::Departed(id, at, key) if (id, at) == (column.id, p.number) => {
                    let slots = build::stale_slots(read, value, &mut held.split(0))?;
                    each(column, [tuple, key], &slots)?;
                    Ok(true)
                }
                _ => Ok(false),
            })?;
            Ok(true)
        })?;
    }
    Ok(())
}

/// Erasure repairs vector-derived records before the commit, including in Caller mode: each
/// erased row's slots are found through its `SlotPlaces` record and blanked, and only what they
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
                        let (at, into) = ((id, p.number), (&mut keys, &mut room));
                        more = take_departed_keys(changes, at, table.id, quota, into)?;
                        if keys.is_empty() {
                            break;
                        }
                        // A build whose IVF is in force has only records of departed rows to remove:
                        // that begins again. Either way no step worked out before is staged.
                        if p.building
                            .is_some_and(|(n, _)| p.ivf.is_some_and(|g| g.number == n))
                        {
                            build::discard_damaged_build(changes, id, &mut p)?;
                        } else if p.building.is_some() {
                            abandon_build(changes, id, &mut p, dim, &mut room)?;
                            changes.put_vector(VectorRecord::Partition(id, &tuple), p.encode())?;
                        }
                        blank_slots(changes, (table, column), (&tuple, &p), &keys, &mut room)?;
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

/// Deletes the partition's `Departed` records of the rows this erase takes, and adds their keys
/// to `keys`, whose bytes `held` takes. It stops at [`build::STEP_SLOTS`] keys and answers true
/// then: what it took is gone, so a call again finds the rest. It leaps between the partition's
/// sorted keys and the erase's.
fn take_departed_keys(
    changes: &mut ChangeSet,
    (id, partition): (VectorId, u32),
    table: TableId,
    quota: &Quota,
    (keys, held): (&mut Vec<Key>, &mut Lease),
) -> Result<bool> {
    let _keys = quota.lease(3 * KEY_LIMIT as u64, "departed keys")?;
    let mut cursor = Key::from_bytes(&[]);
    while let Some(key) = next_departed_key(&*changes, (id, partition), &cursor)? {
        let Some(chosen) = erased_from(changes, table, &key, quota)? else {
            break;
        };
        if chosen == key {
            changes.delete_vector(VectorRecord::Departed(id, partition, &key))?;
            held.room(keys, usize::MAX)?;
            held.grow(key.as_bytes().len() as u64)?;
            keys.push(key);
            if keys.len() as u64 == build::STEP_SLOTS {
                return Ok(true);
            }
        }
        cursor = chosen;
    }
    Ok(false)
}

/// The first key from `from` whose vectors this erase takes: one it took, or one whose row
/// was deleted earlier and whose vectors left behind it selected.
fn erased_from(
    changes: &ChangeSet,
    table: TableId,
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

/// Blanks the slots of `keys`, erased rows of partition `p`, in the blocks their `SlotPlaces`
/// records name, all but the one of the vector that a row under the key has now, and works out
/// again what those slots touched: the IVF's total and the centroids and codes of the groups that
/// lost one, and the codes of the ungrouped blocks blanked, or of every ungrouped block when the
/// mean moved.
fn blank_slots(
    changes: &mut ChangeSet,
    (table, column): (&Table, &VectorColumn),
    (tuple, p): (&Key, &Partition),
    keys: &[Key],
    room: &mut Lease,
) -> Result<()> {
    let (id, dim, g) = (column.id, table.dimension(column).get(), p.ivf);
    let mut cover = room.peak_lease();
    let before = room.bytes();
    // Each erased slot of a block still in force as (in an ungrouped block, block's number, block,
    // slot, key's place), read from the borrowed record and charged at its exact capacity before
    // the list grows; grouped by block.
    let mut slots: Vec<(bool, u32, u32, u32, usize)> = Vec::new();
    for (at, key) in keys.iter().enumerate() {
        let record = VectorRecord::SlotPlaces(id, p.number, key);
        let from = slots.len();
        let held = partition::kept(&*changes, record, |v| {
            for [under, block, slot] in partition::slot_places(v) {
                let ungrouped =
                    under == p.number && (p.ungrouped_start..p.ungrouped_end).contains(&block);
                if ungrouped || g.is_some_and(|g| g.number == under && block < g.blocks) {
                    room.room(&mut slots, usize::MAX)?;
                    slots.push((ungrouped, under, block, slot, at));
                }
            }
            Ok::<_, Error>(())
        })?;
        if held.transpose()?.is_some() {
            changes.delete_vector(record)?;
        }
        // A row that has the key now has its vector here when none waits: in the newest slot, and
        // an ungrouped block is newer than every grouped one.
        let row = changes.row(table.id, key, &mut cover)?;
        let (now, _) = tuples(table, column, row.as_ref(), None, &*changes, room)?;
        let waiting = VectorRecord::Pending(id, p.number, key);
        if now.as_ref() == Some(tuple)
            && partition::kept(&*changes, waiting, |_| ())?.is_none()
            && let Some(newest) = (from..slots.len()).max_by_key(|&at| slots[at])
        {
            let (_, under, block, slot, _) = slots.swap_remove(newest);
            let place = [under, block, slot].map(u32::to_le_bytes).concat();
            changes.put_vector(record, place)?;
        }
    }
    slots.sort_unstable();
    let slots = slots.chunk_by(|a, b| (a.1, a.2) == (b.1, b.2));
    let slots = slots.map(|run| ((run[0].0, run[0].1, run[0].2), run));
    let many = g.is_some_and(|g| g.groups > 1);
    let mut ivf = g.map(|g| Ivf::read(&*changes, id, g, room)).transpose()?;
    let total = |g: Grouped| ivf::total(&*changes, id, g.number, dim, room);
    let mut total = g.filter(|_| many).map(total).transpose()?;
    let groups = g.map_or(0, |g| g.groups as usize);
    let (mut changed, mut moved, mut ungrouped) = (vec![false; groups], false, Vec::new());
    for ((in_ungrouped, under, block), erased) in slots {
        let record = VectorRecord::Block(id, under, block);
        let writer = grouped_blocks::with_block(&*changes, record, dim, &mut |reader| {
            room.grow(3 * BLOCK_BYTES as u64)?;
            let (mut writer, _) = BlockWriter::new(dim, None, &[]);
            let blank = vec![0; quantized_len(dim)];
            let (empty, mut hit) = (Key::from_bytes(&[]), false);
            for at in 0..reader.len() {
                let key = reader.key(at);
                let gone = erased
                    .iter()
                    .any(|(.., slot, k)| *slot as usize == at && keys[*k] == key);
                hit |= gone;
                if gone && !in_ungrouped {
                    let place = Place {
                        block,
                        slot: at as u32,
                    };
                    let starts = &ivf.as_ref().expect("an IVF in force").starts;
                    changed[(starts.partition_point(|s| *s <= place) - 1).min(groups - 1)] = true;
                    if let Some((count, sum)) = &mut total {
                        centroids::add_scaled(sum, reader.quantized(at), -1.0);
                        *count = count.saturating_sub(1);
                        moved = true;
                    }
                }
                let (key, quantized) = if gone {
                    (&empty, &blank[..])
                } else {
                    (&key, reader.quantized(at))
                };
                writer.push_quantized(key, quantized);
            }
            Ok(hit.then_some(writer))
        })?;
        if let Some(writer) = writer {
            let bytes = writer.bytes() as u64;
            room.grow(bytes)?;
            let value = writer.finish();
            room.shrink(bytes);
            changes.put_vector(record, value)?;
            if in_ungrouped {
                ungrouped.push(block);
            }
        }
        room.shrink(3 * BLOCK_BYTES as u64);
    }
    if let (Some(g), Some(ivf)) = (g.filter(|_| many), ivf.as_mut()) {
        recompute_centroids(changes, (id, g, dim), ivf, &changed, room)?;
    }
    let mean = match &total {
        Some(total) if moved => {
            ivf::put_mean(changes, id, g.expect("an IVF in force").number, total)?;
            room.grow(4 * dim as u64)?;
            ungrouped = (p.ungrouped_start..p.ungrouped_end).collect();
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
    for block in ungrouped {
        ungrouped_blocks::recode(changes, (id, p.number, block), dim, mean.as_deref(), room)?;
    }
    room.shrink(room.bytes() - before);
    Ok(())
}

/// Works out again, from their blocks as they are now, the centroids of the groups of `ivf`
/// that lost a slot and the codes of the blocks those groups span; a group left with no slot
/// is given no place.
fn recompute_centroids(
    changes: &mut ChangeSet,
    (id, g, dim): (VectorId, Grouped, usize),
    ivf: &mut Ivf,
    changed: &[bool],
    room: &mut Lease,
) -> Result<()> {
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
                    centroids::add(&mut sum, owned.quantized(slot));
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
        let bytes = (12 + 8 * starts.len() + 4 * ivf::LEVELS) as u64;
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
                    slots.quantized(slot),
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
