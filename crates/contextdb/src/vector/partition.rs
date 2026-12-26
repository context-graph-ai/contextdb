//! The partitions of a VECTOR column: one record for each key tuple under which a row has a
//! vector.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;

use crate::memory::Lease;
use crate::schema::VectorColumn;
use crate::store::{ChangeSet, Key, Read, VectorId, VectorRecord};
use crate::types::{Damage, Result};

use super::calculation::block::{BLOCK_BYTES, MAX_SLOTS, MIN_SLOT_BYTES};

/// What a column keeps about one partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct Partition {
    /// The partition's number within its column. Pending rows and blocks are kept under it.
    pub number: u32,
    /// How many rows have a vector in the partition, pending or in a block.
    pub live: u64,
    /// Rows whose vector is in no block yet.
    pub pending: u32,
    /// Encoded slots, key ends and keys of those rows.
    pub pending_bytes: u64,
    /// Bytes still available in the last ungrouped block, while it is open.
    pub ungrouped_room: u32,
    /// The number after the partition's last ungrouped block. The ungrouped blocks are the blocks
    /// pending vectors go into: they are kept under `number` and numbered from `ungrouped_start`.
    pub ungrouped_end: u32,
    /// The number of the partition's first ungrouped block. The ungrouped blocks before it went
    /// into the IVF in force and are gone.
    pub ungrouped_start: u32,
    /// Ungrouped blocks numbered below this are never added to again: an IVF being built reads
    /// them. Every ungrouped block from here on but the last is full.
    pub closed: u32,
    /// How many slots the ungrouped blocks hold, the slots rows have left behind among them.
    pub ungrouped_slots: u64,
    /// How many slots have ever been written to the partition's ungrouped blocks. It only rises:
    /// the ungrouped slots are the last `ungrouped_slots` of that count, in the order they
    /// were written.
    pub slots_written: u64,
    /// The IVF in force, `None` until one has been built.
    pub ivf: Option<Grouped>,
    /// The number an IVF being built is kept under and the committed view it reads, whose
    /// departures alone belong to it; `None` when none is.
    pub building: Option<(u32, u64)>,
    /// Live outside slots assigned since the centroids were last found anew.
    pub assigned: u64,
    /// The bytes the last step of a build here was refused for want of, the step that begins one
    /// included; zero when none was, or a step has been staged since.
    pub needing: u64,
}

/// Where an IVF's records are and how many it has: all a search of every slot, and a
/// commit that removes the IVF, need of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Grouped {
    /// The number its blocks, its centroids and its record are kept under.
    pub number: u32,
    /// How many blocks it has, numbered from zero; every one but the last is full.
    pub blocks: u32,
    /// How many groups it has.
    pub groups: u32,
    /// How many slots its blocks hold, the slots rows have left behind since among them.
    pub slots: u64,
    /// The partition's `slots_written` when the build that made it began. A row that left its slot
    /// since, a `Departed` record of that value or a greater, leaves a slot of this IVF stale.
    pub upto: u64,
}

impl Grouped {
    pub(super) fn fits(&self) -> bool {
        (1..=u32::from(u16::MAX)).contains(&self.groups)
            && (u64::from(self.blocks)..=u64::from(self.blocks) * MAX_SLOTS).contains(&self.slots)
            && self.slots <= self.upto
    }
}

impl Partition {
    /// Bytes for slots in the block the next waiting vector goes into, which takes `bytes` there:
    /// the last ungrouped block while it is open and has room for it, or a new one.
    pub(super) fn room(&self, bytes: u64) -> u64 {
        let room = u64::from(self.ungrouped_room);
        if self.ungrouped_end > self.closed && room > 0 && room >= bytes {
            return room;
        }
        BLOCK_BYTES as u64 - 4
    }

    /// How many of the waiting vectors, of which there is one at least, fill that block.
    pub(super) fn fill_a_block(&self) -> usize {
        let each = self.pending_bytes / u64::from(self.pending);
        (self.room(each) / each).max(1) as usize
    }

    /// The record of the partition, 113 bytes, every number low byte first: `number`, `live`,
    /// `ungrouped_end`, `ungrouped_start`, `closed`, `ungrouped_slots`, `slots_written`, one byte
    /// of flags (1: it has an IVF; 2: it is building one), the five numbers of the IVF in force,
    /// the number being built, the pending counts, room in the last ungrouped block, assigned
    /// count, the view being built from and the bytes a refused step needed. An unset field is
    /// zero.
    pub(super) fn encode(&self) -> Vec<u8> {
        let ivf = self.ivf.unwrap_or(Grouped {
            number: 0,
            blocks: 0,
            groups: 0,
            slots: 0,
            upto: 0,
        });
        let flags = u8::from(self.ivf.is_some()) | (u8::from(self.building.is_some()) << 1);
        let mut record = Vec::with_capacity(ENTRY);
        record.extend(self.number.to_le_bytes());
        record.extend(self.live.to_le_bytes());
        record.extend(self.ungrouped_end.to_le_bytes());
        record.extend(self.ungrouped_start.to_le_bytes());
        record.extend(self.closed.to_le_bytes());
        record.extend(self.ungrouped_slots.to_le_bytes());
        record.extend(self.slots_written.to_le_bytes());
        record.push(flags);
        record.extend(ivf.number.to_le_bytes());
        record.extend(ivf.blocks.to_le_bytes());
        record.extend(ivf.groups.to_le_bytes());
        record.extend(ivf.slots.to_le_bytes());
        record.extend(ivf.upto.to_le_bytes());
        let (building, source) = self.building.unwrap_or_default();
        record.extend(building.to_le_bytes());
        record.extend(self.pending.to_le_bytes());
        record.extend(self.pending_bytes.to_le_bytes());
        record.extend(self.ungrouped_room.to_le_bytes());
        record.extend(self.assigned.to_le_bytes());
        record.extend(source.to_le_bytes());
        record.extend(self.needing.to_le_bytes());
        record
    }

    /// The partition a stored record was written from. A record of another length, with a flag
    /// above the two, with more slots in its ungrouped blocks than were ever written, building
    /// from a view after the reader's, with its first ungrouped block after its closed one or its
    /// closed one after its last, with an IVF of no group, is damage.
    pub(super) fn read(
        read: &dyn Read,
        column: &VectorColumn,
        tuple: &Key,
        record: &[u8],
    ) -> Result<Partition> {
        if !tuple.has_arity(column.partition_key.len()) {
            return Err(read.damaged(Damage::PartitionTuple));
        }
        if record.len() != ENTRY {
            return Err(read.damaged(Damage::PartitionLength));
        }
        let short = |at: usize| u32::from_le_bytes(std::array::from_fn(|byte| record[at + byte]));
        let long = |at: usize| u64::from_le_bytes(std::array::from_fn(|byte| record[at + byte]));
        let flags = record[40];
        let partition = Partition {
            number: short(0),
            live: long(4),
            pending: short(73),
            pending_bytes: long(77),
            ungrouped_room: short(85),
            ungrouped_end: short(12),
            ungrouped_start: short(16),
            closed: short(20),
            ungrouped_slots: long(24),
            slots_written: long(32),
            ivf: (flags & 1 != 0).then(|| Grouped {
                number: short(41),
                blocks: short(45),
                groups: short(49),
                slots: long(53),
                upto: long(61),
            }),
            building: (flags & 2 != 0).then(|| (short(69), long(97))),
            assigned: long(89),
            needing: long(105),
        };
        let pending = u64::from(partition.pending);
        let grouped = partition.ivf.map_or(0, |ivf| ivf.slots);
        if flags > 3
            || partition.ungrouped_start > partition.closed
            || partition.closed > partition.ungrouped_end
            || partition.ungrouped_slots
                > u64::from(partition.ungrouped_end - partition.ungrouped_start) * MAX_SLOTS
            || !(partition.ungrouped_slots..=u64::from(partition.ungrouped_end) * MAX_SLOTS)
                .contains(&partition.slots_written)
            || partition
                .ivf
                .is_some_and(|ivf| !ivf.fits() || ivf.upto > partition.slots_written)
            || !(pending..=pending + partition.ungrouped_slots + grouped).contains(&partition.live)
            || partition.assigned > partition.slots_written
            || partition.ungrouped_room as usize > BLOCK_BYTES - 4
            || pending * MIN_SLOT_BYTES > partition.pending_bytes
            || partition.pending_bytes > pending * (BLOCK_BYTES as u64 - 4)
            || partition.building.is_some_and(|b| b.1 > read.commit().0)
        {
            return Err(read.damaged(Damage::Partition));
        }
        Ok(partition)
    }
}

/// Bytes of a partition's record.
const ENTRY: usize = 113;

/// The partition a column has under a key tuple at the committed moment, `None` when it has
/// none.
pub(crate) fn find(
    read: &dyn Read,
    column: &VectorColumn,
    tuple: &Key,
) -> Result<Option<Partition>> {
    let record = VectorRecord::Partition(column.id, tuple);
    let decode = |entry: &[u8]| Partition::read(read, column, tuple, entry);
    kept(read, record, decode)?.transpose()
}

/// Calls `each` with every partition after `after` and its key tuple until `each` answers false.
pub(super) fn for_each(
    read: &dyn Read,
    column: &VectorColumn,
    after: Option<&Key>,
    each: &mut dyn FnMut(&Key, Partition) -> Result<bool>,
) -> Result<()> {
    let first = Key::from_values(&[], &[])?;
    let from = VectorRecord::Partition(column.id, after.unwrap_or(&first));
    read.vectors(from, &mut |record, entry| match record {
        VectorRecord::Partition(vector, tuple) if vector == column.id => {
            if after == Some(tuple) {
                return Ok(true);
            }
            each(tuple, Partition::read(read, column, tuple, entry)?)
        }
        _ => Ok(false),
    })
}

/// What `read` gives for the value of one record of the vector part at the committed moment,
/// `None` when the record is not there.
pub(super) fn kept<T>(
    from: &dyn Read,
    record: VectorRecord<'_>,
    mut read: impl FnMut(&[u8]) -> T,
) -> Result<Option<T>> {
    let mut found = None;
    from.vectors(record, &mut |first, value| {
        found = (first == record).then(|| read(value));
        Ok(false)
    })?;
    Ok(found)
}

/// Bytes [`selected`] reserves for each partition it answers, beside its key tuple: its entry
/// while the partitions are gathered and its entry in the list they are answered in.
pub(super) const HELD: u64 = 2 * size_of::<(Key, Partition)>() as u64;

/// The partitions a search covers: those whose key tuple begins with one of `scope`, or every
/// partition of the column when `scope` is empty. Each comes once with its key tuple, in the
/// order of the numbers, whatever the order of `scope`. A tuple no row has a vector under
/// selects nothing. [`HELD`] bytes and those of its key tuple are taken from `lease` for
/// each before it is kept; the caller gives them back when it lets the list go.
pub(super) fn selected(
    read: &dyn Read,
    column: &VectorColumn,
    scope: &[Key],
    lease: &mut Lease,
) -> Result<Vec<(Key, Partition)>> {
    // Every key tuple begins with the key of no values.
    let every = [Key::from_values(&[], &[])?];
    let scope = if scope.is_empty() { &every } else { scope };
    let mut found = BTreeMap::new();
    for prefix in scope {
        read.vectors(
            VectorRecord::Partition(column.id, prefix),
            &mut |record, entry| match record {
                VectorRecord::Partition(vector, tuple)
                    if vector == column.id && tuple.starts_with(prefix) =>
                {
                    let partition = Partition::read(read, column, tuple, entry)?;
                    if let Entry::Vacant(place) = found.entry(partition.number) {
                        lease.grow(HELD + tuple.as_bytes().len() as u64)?;
                        place.insert((tuple.clone(), partition));
                    }
                    Ok(true)
                }
                _ => Ok(false),
            },
        )?;
    }
    Ok(found.into_values().collect())
}

/// Notes in `key`'s `SlotPlaces` record of partition `p` the slot `at` when given: the number its
/// block is kept under, the block's and the slot's. Of the slots noted before, those in no block
/// of `p` any more are let go: only its ungrouped blocks from `ungrouped_start`, its IVF and the
/// IVF being built hold blocks. A key left with no slot has no record. The copy is allocated at
/// its exact length, charged to `held` before it is made and given back once it is staged.
pub(super) fn update_slot_places(
    changes: &mut ChangeSet,
    (vector, p): (VectorId, &Partition),
    key: &Key,
    at: Option<[u32; 3]>,
    held: &mut Lease,
) -> Result<()> {
    let record = VectorRecord::SlotPlaces(vector, p.number, key);
    let live = |held: &&[u8]| {
        let [under, block] =
            [0, 4].map(|at| u32::from_le_bytes(held[at..at + 4].try_into().unwrap()));
        (under == p.number && block >= p.ungrouped_start)
            || [p.ivf.map(|g| g.number), p.building.map(|(n, _)| n)].contains(&Some(under))
    };
    let before = held.bytes();
    let added = at.into_iter().flatten().flat_map(u32::to_le_bytes);
    let mut copy = |v: &[u8]| {
        let length = 12 * v.chunks_exact(12).filter(live).count() + added.clone().count();
        held.grow(length as u64)?;
        let mut value = Vec::with_capacity(length);
        value.extend(v.chunks_exact(12).filter(live).flatten().copied());
        value.extend(added.clone());
        Ok::<_, crate::types::Error>((v.len(), value))
    };
    let (was, value) = match kept(&*changes, record, &mut copy)?.transpose()? {
        Some(kept) => kept,
        None => copy(&[])?,
    };
    let staged = match (at, value.is_empty()) {
        (None, _) if value.len() == was => Ok(()),
        (_, true) => changes.delete_vector(record),
        (_, false) => changes.put_vector(record, value),
    };
    held.shrink(held.bytes() - before);
    staged
}

/// The slots a `SlotPlaces` record notes.
pub(super) fn slot_places(value: &[u8]) -> impl Iterator<Item = [u32; 3]> + '_ {
    let number = |at: &[u8]| u32::from_le_bytes(at.try_into().unwrap());
    value
        .chunks_exact(12)
        .map(move |c| [number(&c[..4]), number(&c[4..8]), number(&c[8..])])
}
