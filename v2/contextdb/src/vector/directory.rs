//! The partitions of a VECTOR column: one record for each key tuple under which a row has a
//! vector.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;

use crate::memory::Lease;
use crate::schema::VectorColumn;
use crate::store::{ChangeSet, Key, Read, VectorId, VectorRecord};
use crate::types::Result;

use super::block::{BLOCK_BYTES, MAX_SLOTS, MIN_SLOT_BYTES};

/// What a column keeps about one partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct Partition {
    /// The partition's number within its column. Pending rows and blocks are kept under it.
    pub number: u32,
    /// How many rows have a vector in the partition, pending or in a block.
    pub live: u64,
    /// Rows not yet sealed into a block.
    pub unindexed: u32,
    /// Encoded slots, key ends and keys unindexed until sealed.
    pub pending_bytes: u64,
    /// Bytes still available in the last tail block, while it is open.
    pub tail_room: u32,
    /// The exclusive end of the tail block range.
    pub blocks: u32,
    /// The first tail block after the IVF took over earlier blocks.
    pub first: u32,
    /// Blocks below this are closed to appends while a build reads them.
    pub closed: u32,
    /// How many slots the tail blocks hold, the slots rows have left behind among them.
    pub slots: u64,
    /// Total slots ever sealed. The tail holds the last `slots` of them.
    pub sealed: u64,
    /// The IVF in force, `None` until one has been built.
    pub ivf: Option<Grouped>,
    /// The build number and source commit. Only departures through that commit belong to it.
    pub building: Option<(u32, u64)>,
    /// Live outside slots assigned since the centroids were last found anew.
    pub assigned: u64,
}

/// The ownership and bounds of an IVF.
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
    /// The partition's `sealed` when the build that made it began. A row that left its slot
    /// since, a `Left` record of that value or a greater, leaves a slot of this IVF stale.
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
    /// Writes the 105-byte little-endian partition record. Unset fields are zero.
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
        record.extend(self.blocks.to_le_bytes());
        record.extend(self.first.to_le_bytes());
        record.extend(self.closed.to_le_bytes());
        record.extend(self.slots.to_le_bytes());
        record.extend(self.sealed.to_le_bytes());
        record.push(flags);
        record.extend(ivf.number.to_le_bytes());
        record.extend(ivf.blocks.to_le_bytes());
        record.extend(ivf.groups.to_le_bytes());
        record.extend(ivf.slots.to_le_bytes());
        record.extend(ivf.upto.to_le_bytes());
        let (building, source) = self.building.unwrap_or_default();
        record.extend(building.to_le_bytes());
        record.extend(self.unindexed.to_le_bytes());
        record.extend(self.pending_bytes.to_le_bytes());
        record.extend(self.tail_room.to_le_bytes());
        record.extend(self.assigned.to_le_bytes());
        record.extend(source.to_le_bytes());
        record
    }

    /// Decodes a partition and bounds its counters by the records that can hold them.
    pub(super) fn read(
        read: &dyn Read,
        column: &VectorColumn,
        tuple: &Key,
        record: &[u8],
    ) -> Result<Partition> {
        if !tuple.has_arity(column.partition_key.len()) {
            return Err(read.damaged("a vector partition tuple differs from its declared arity"));
        }
        if record.len() != ENTRY {
            return Err(read.damaged("a partition record of the vector part is not 105 bytes"));
        }
        let short = |at: usize| u32::from_le_bytes(std::array::from_fn(|byte| record[at + byte]));
        let long = |at: usize| u64::from_le_bytes(std::array::from_fn(|byte| record[at + byte]));
        let flags = record[40];
        let partition = Partition {
            number: short(0),
            live: long(4),
            unindexed: short(73),
            pending_bytes: long(77),
            tail_room: short(85),
            blocks: short(12),
            first: short(16),
            closed: short(20),
            slots: long(24),
            sealed: long(32),
            ivf: (flags & 1 != 0).then(|| Grouped {
                number: short(41),
                blocks: short(45),
                groups: short(49),
                slots: long(53),
                upto: long(61),
            }),
            building: (flags & 2 != 0).then(|| (short(69), long(97))),
            assigned: long(89),
        };
        let pending = u64::from(partition.unindexed);
        let grouped = partition.ivf.map_or(0, |ivf| ivf.slots);
        if flags > 3
            || partition.first > partition.closed
            || partition.closed > partition.blocks
            || partition.slots > u64::from(partition.blocks - partition.first) * MAX_SLOTS
            || !(partition.slots..=u64::from(partition.blocks) * MAX_SLOTS)
                .contains(&partition.sealed)
            || partition
                .ivf
                .is_some_and(|ivf| !ivf.fits() || ivf.upto > partition.sealed)
            || !(pending..=pending + partition.slots + grouped).contains(&partition.live)
            || partition.assigned > partition.sealed
            || partition.tail_room as usize > BLOCK_BYTES - 4
            || pending * MIN_SLOT_BYTES > partition.pending_bytes
            || partition.pending_bytes
                > match pending {
                    0 => 0,
                    1 => u64::from(u32::MAX) + crate::store::KEY_LIMIT as u64 + MIN_SLOT_BYTES - 1,
                    _ => BLOCK_BYTES as u64 - 4,
                }
            || partition.building.is_some_and(|b| b.1 > read.commit().0)
        {
            return Err(read.damaged("a partition record of the vector part disagrees with itself"));
        }
        Ok(partition)
    }
}

/// Bytes of a partition's record.
const ENTRY: usize = 105;

/// What a store is told when a count the vector part keeps is below what it counts.
pub(super) const SHORT: &str = "a count of the vector part is below what it counts";

/// The partition a column has under a key tuple at the committed moment, `None` when it has
/// none.
pub(super) fn partition(
    read: &dyn Read,
    column: &VectorColumn,
    tuple: &Key,
) -> Result<Option<Partition>> {
    let record = VectorRecord::Partition(column.id, tuple);
    let decode = |entry: &[u8]| Partition::read(read, column, tuple, entry);
    kept(read, record, decode)?.transpose()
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

/// Reads partitions under the selected prefixes, or all when none are given.
/// Each number appears once in numeric order. The lease pays for entries and their keys.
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

/// Updates a row's slot notes, dropping notes for the blocks its partition no longer owns.
/// The lease covers the replacement until it is staged.
pub(super) fn hold(
    changes: &mut ChangeSet,
    (vector, p): (VectorId, &Partition),
    key: &Key,
    at: Option<[u32; 3]>,
    held: &mut Lease,
) -> Result<()> {
    let record = VectorRecord::Slot(vector, p.number, key);
    let live = |held: &&[u8]| {
        let [under, block] =
            [0, 4].map(|at| u32::from_le_bytes(held[at..at + 4].try_into().unwrap()));
        (under == p.number && block >= p.first)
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

/// The slots a `Slot` record notes.
pub(super) fn slots(value: &[u8]) -> impl Iterator<Item = [u32; 3]> + '_ {
    let number = |at: &[u8]| u32::from_le_bytes(at.try_into().unwrap());
    value
        .chunks_exact(12)
        .map(move |c| [number(&c[..4]), number(&c[4..8]), number(&c[8..])])
}
