//! What inspection reads of a VECTOR column: its partitions as their records describe them.
//! It reads the vector part's small records and no block, no centroid and no row.

use std::collections::HashMap;
use std::sync::Arc;

use super::ivf::build::{self, Build, Phase};
use super::ivf::{Condition, Ivf, record_bytes};
use super::partition::{self, Partition};
use crate::memory::Lease as Held;
use crate::policy::search::{self, Index};
use crate::schema::{Table, VectorColumn};
use crate::store::{Cell, Key, Read, VectorRecord, set_ivf_being_read};
use crate::types::{Damage, Result, Value};
use crate::user_texts::AvailabilityReason;

/// What a partition is doing about its IVF, in the order a column's state is taken: the
/// last of these that any of its partitions is in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum State {
    /// Nothing is due.
    Idle,
    /// An IVF is due and its build has not begun.
    Pending,
    /// A build is under way.
    Building,
    /// The last step of a build, the one that begins it included, was refused for memory.
    MemoryLimit,
    /// Its last step was refused because the store's folder was at its declared limit, as the
    /// folder's `refused_maintenance` file says while the partition stays as it was then.
    DiskLimit,
    /// The same, because the disk itself was full.
    DiskFull,
}

/// One partition as its records describe it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Inspected {
    /// The partition's key tuple.
    pub tuple: Key,
    /// Rows with a vector in the partition.
    pub live: u64,
    /// Those of them not yet in a block.
    pub pending: u64,
    /// Slots in its blocks that rows have left behind, and whether they alone are enough for
    /// an IVF to be due.
    pub stale: u64,
    pub enough_tombstones: bool,
    /// Slots in ungrouped blocks: in no IVF yet.
    pub ungrouped: u64,
    /// The bytes of its slots; and of its IVF's centroids and record, its binary codes and its
    /// mean.
    pub slot_bytes: u64,
    pub index_bytes: u64,
    /// The groups of the IVF in force and the most of them a search scanned for the
    /// questions its build asked; zero and zero when there is none.
    pub groups: u32,
    pub probes: u32,
    /// Why a search of the nearest groups may not be given this partition; `None` when it may.
    pub availability_reason: Option<AvailabilityReason>,
    pub state: State,
    /// Of a build under way: the slots it reads and those it has grouped; of an IVF that
    /// is due and not begun: the partition's slots and zero.
    pub total: u64,
    pub done: u64,
    /// The bytes a refused step needed; zero unless `state` is `MemoryLimit`.
    pub needing: u64,
    /// True when the IVF in force or the record of the build cannot be read, or the writer's
    /// process met damage in the IVF.
    pub damage: bool,
}

/// The partitions of a column in the order of their key tuples, leaving out the first `skip`
/// and stopping after `most`. A column with no PARTITION_KEY has its one partition before its
/// first vector.
pub(crate) fn partitions(
    read: &dyn Read,
    column: &VectorColumn,
    dimension: usize,
    skip: u64,
    most: Option<u64>,
    held: &mut Held,
) -> Result<Vec<Inspected>> {
    let mut full = read.committed().refused_maintenance().full;
    full.retain(|f| f.0 == column.id);
    full.sort_by_key(|f| (f.1, f.2));
    // Whether an IVF is due depends on the rows with a vector in the whole column.
    let mut vectors = Some(0_u64);
    let mut entries = Vec::new();
    partition::for_each(read, column, None, &mut |tuple, partition| {
        held.reserve(&mut entries)?;
        held.grow(tuple.as_bytes().len() as u64)?;
        vectors = vectors.and_then(|sum| sum.checked_add(partition.live));
        entries.push((tuple.clone(), partition));
        Ok(true)
    })?;
    if entries.is_empty() && column.partition_key.is_empty() {
        entries.push((Key::from_values(&[], &[])?, Partition::default()));
    }
    let vectors = vectors.ok_or_else(|| read.damaged(Damage::VectorCount))?;
    let count = |number: u64| usize::try_from(number).unwrap_or(usize::MAX);
    let asked = entries.into_iter().skip(count(skip));
    let asked = asked.take(most.map_or(usize::MAX, count));
    held.grow((asked.len() * size_of::<Inspected>()) as u64)?;
    asked
        .map(|(tuple, partition)| {
            let before = held.bytes();
            let sizes = (dimension as u64, vectors);
            let found = inspected(read, column, sizes, tuple, &partition, held, &full);
            held.shrink(held.bytes() - before);
            found
        })
        .collect()
}

/// One partition from its entry, its pending count, its IVF's record and its build's; `n` is
/// the column's dimension and `vectors` its rows with a vector.
fn inspected(
    read: &dyn Read,
    column: &VectorColumn,
    (n, vectors): (u64, u64),
    tuple: Key,
    p: &Partition,
    held: &mut Held,
    full: &[(crate::store::VectorId, u32, u64, bool)],
) -> Result<Inspected> {
    let pending = u64::from(p.pending);
    let grouped = p.ivf.map_or(0, |ivf| ivf.slots);
    let slots = grouped + p.ungrouped_slots;
    let blocks =
        u64::from(p.ungrouped_end - p.ungrouped_start) + p.ivf.map_or(0, |g| u64::from(g.blocks));
    if slots * (n + 12) > blocks * super::calculation::block::BLOCK_BYTES as u64 {
        return Err(read.damaged(Damage::BlockSlots));
    }
    let mut index_bytes = 0;
    let (mut groups, mut probes, mut damage) = (0, 0, false);
    if let Some(ivf) = p.ivf {
        groups = ivf.groups;
        index_bytes = record_bytes(groups, n as usize);
        if groups > 1 {
            index_bytes += slots * (n.div_ceil(8) + 2) + 4 * blocks;
        }
    }
    match Ivf::of(read, column.id, p, held)? {
        Condition::None => (),
        Condition::Sound(ivf) => probes = ivf.probes,
        Condition::Damaged => damage = true,
    }
    let (build, damaged_build) = match Build::of(read, column.id, p, n as usize, held)? {
        Condition::Sound(build) => (Some(build), false),
        build => (None, matches!(build, Condition::Damaged)),
    };
    let refused = if full.is_empty() {
        None
    } else {
        let key = (p.number, state_hash(p, build.as_ref()));
        let at = full.partition_point(|f| (f.1, f.2) < key);
        full.get(at).filter(|f| (f.1, f.2) == key)
    };
    let due = damage || damaged_build || build::due(p, column, vectors);
    let of = |build: &Build| {
        (
            build.slots,
            build.slots.saturating_sub(build.left_to_group()),
        )
    };
    let (total, done) = build.as_ref().map_or((slots, 0), of);
    let (state, total, done, needing) = match build {
        _ if refused.is_some_and(|f| f.3) => (State::DiskFull, slots, 0, 0),
        _ if refused.is_some() => (State::DiskLimit, slots, 0, 0),
        _ if p.needing > 0 && (build.is_some() || due) => {
            (State::MemoryLimit, total, done, p.needing)
        }
        Some(_) => (State::Building, total, done, 0),
        None if due => (State::Pending, slots, 0, 0),
        None => (State::Idle, 0, 0, 0),
    };
    let counts = build::counts(p, column);
    Ok(Inspected {
        tuple,
        live: p.live,
        pending,
        stale: (slots + pending).saturating_sub(p.live),
        enough_tombstones: search::enough_tombstones(&counts, build::sized(column, vectors)),
        ungrouped: p.ungrouped_slots,
        slot_bytes: slots * (8 + n),
        index_bytes,
        groups,
        probes,
        availability_reason: match search::index_state(&counts, damage) {
            Index::Unusable(reason) => Some(reason),
            Index::NotBuilt | Index::Usable => None,
        },
        state,
        total,
        done,
        needing,
        damage: damage || damaged_build,
    })
}

/// The hash of a partition's committed state: its record and its build's count of steps.
fn state_hash(p: &Partition, build: Option<&Build>) -> u64 {
    let steps = build.map_or(u64::MAX, |build| build.steps);
    crate::store::fnv(&[p.encode(), steps.to_le_bytes().to_vec()].concat())
}

/// The hash of the committed state of the partition of `vector` numbered `number`, found
/// under `tuple` when it is given and else among the column's partitions; `None` when the
/// column or the partition is gone.
pub(crate) fn partition_state_hash(
    read: &dyn Read,
    catalog: &crate::schema::Catalog,
    (vector, number, tuple): (crate::store::VectorId, u32, Option<&Key>),
    held: &mut Held,
) -> Result<Option<u64>> {
    let Some((table, column)) = catalog.vector(vector) else {
        return Ok(None);
    };
    let mut found = None;
    match tuple {
        Some(tuple) => found = partition::find(read, column, tuple)?,
        None => partition::for_each(read, column, None, &mut |_, p| {
            found = (p.number == number).then_some(p);
            Ok(found.is_none())
        })?,
    }
    let Some(p) = found.filter(|p| p.number == number) else {
        return Ok(None);
    };
    let n = table.dimension(column).get();
    let build = match Build::of(read, vector, &p, n, held)? {
        Condition::Sound(build) => Some(build),
        _ => None,
    };
    Ok(Some(state_hash(&p, build.as_ref())))
}

/// Numbers owned by a column, resolved once before inspecting its records.
pub(crate) struct Owners(HashMap<u32, Arc<(Partition, Option<Build>)>>);

fn owned(
    id: crate::store::VectorId,
    p: Partition,
    b: Option<&Build>,
    n: usize,
) -> impl Iterator<Item = VectorRecord<'static>> + use<> {
    let from = b.and_then(|b| b.from).filter(|g| Some(*g) != p.ivf);
    let written = b.map(|b| b.written(id, p.number, n)).into_iter().flatten();
    p.ivf
        .into_iter()
        .chain(from)
        .flat_map(move |g| super::ivf::grouped_blocks::records_of(id, g, n))
        .chain(written)
        .chain(
            (p.ungrouped_start..p.ungrouped_end)
                .map(move |at| VectorRecord::Block(id, p.number, at)),
        )
}

pub(crate) fn owners(
    read: &dyn Read,
    column: &VectorColumn,
    n: usize,
    held: &mut Held,
) -> Result<Owners> {
    use super::ivf;
    let id = column.id;
    let mut owners = Owners(Default::default());
    for (_, p) in partition::selected(read, column, &[], held)? {
        set_ivf_being_read(p.ivf.map(|grouped| (id, grouped.number)));
        let before = held.bytes();
        let b = Build::read(read, id, p.number, n, held)?;
        let building = b.as_ref().map(|b| b.number);
        if p.building.map(|(n, _)| n) != building {
            return Err(read.damaged(Damage::VectorOwner));
        }
        let from = b.as_ref().and_then(|b| b.from);
        for grouped in p.ivf.into_iter().chain(from.filter(|g| Some(*g) != p.ivf)) {
            Ivf::read(read, id, grouped, held)?;
            if grouped.groups > 1 {
                ivf::check_centroids(read, (id, grouped.number, grouped.groups, n))?;
            }
        }
        if let Some(b) = &b
            && b.groups > 1
            && b.phase != (Phase::Train { round: 0 })
        {
            ivf::check_centroids(read, (id, b.number, b.groups, n))?;
        }
        for record in owned(id, p, b.as_ref(), n) {
            match record {
                VectorRecord::Block(..) => super::ivf::grouped_blocks::with_verified_block(
                    read,
                    record,
                    n,
                    (&p, b.as_ref()),
                    None,
                    &mut |_| Ok(()),
                )?,
                VectorRecord::Mean(_, number) => {
                    ivf::mean(read, id, number, n, held)?;
                }
                _ => (),
            }
        }
        held.shrink(held.bytes() - before);
        let lists =
            |b: &Build| 4 * b.counts.len() + 8 * (b.starts.len() + b.tens.len() + b.sum.len());
        let lists = b.as_ref().map_or(0, lists);
        held.grow((lists + size_of::<(Partition, Option<Build>)>() + 16) as u64)?;
        let old = b.as_ref().and_then(|b| b.from.map(|g| g.number));
        let numbers = [Some(p.number), p.ivf.map(|g| g.number), old, building];
        let owner = Arc::new((p, b));
        for number in numbers.into_iter().flatten() {
            held.grow(64)?;
            owners.0.insert(number, owner.clone());
        }
    }
    Ok(owners)
}

/// Checks each payload with its column's already resolved owner.
pub(crate) fn verify_record(
    read: &dyn Read,
    table: &Table,
    column: &VectorColumn,
    owners: &Owners,
    record: VectorRecord<'_>,
    bytes: &[u8],
    cover: &mut crate::memory::PeakLease,
) -> Result<()> {
    use super::ivf::grouped_blocks;
    use super::partition::kept;
    use VectorRecord::*;
    let damage = || read.damaged(Damage::VectorOwner);
    let owner = |n| {
        let found = owners.0.get(&n).map(Arc::as_ref).ok_or_else(damage);
        found.inspect(|(p, _)| set_ivf_being_read(p.ivf.map(|g| (column.id, g.number))))
    };
    let (id, n) = (column.id, table.dimension(column).get());
    let sound = match record {
        Partition(_, tuple) => return self::Partition::read(read, column, tuple, bytes).map(drop),
        Ivf(_, number) | Centroids(_, number, _) | Build(_, number) | Mean(_, number) => {
            let (p, b) = owner(number)?;
            owned(id, *p, b.as_ref(), n).any(|r| r == record)
        }
        Pending(_, number, key) => {
            owner(number)?;
            let at = table.column(&column.column)?;
            let row = read.row(table.id, key, cover)?;
            super::calculation::quantized_vector::valid_quantized(bytes, n)
                && row.is_some_and(|r| !matches!(&*table.cell(&r, at), Cell::Here(Value::Null)))
        }
        Block(_, number, block) | Binary(_, number, block) => {
            let (p, b) = owner(number)?;
            let mut rows = |data: &super::calculation::block::BlockReader<'_>| {
                let len = if matches!(record, Block(..)) {
                    data.len()
                } else {
                    0
                };
                for at in 0..len {
                    let key = data.key(at);
                    // Every slot a row holds is noted in the row's `SlotPlaces` record.
                    let here = [number, block, at as u32];
                    let noted = |v: &[u8]| partition::slot_places(v).any(|slot| slot == here);
                    if !key.as_bytes().is_empty()
                        && kept(read, SlotPlaces(id, p.number, &key), noted)? != Some(true)
                    {
                        return Err(damage());
                    }
                    let at_left = |v: &[u8]| build::decode_departed(read, p, v);
                    if !key.as_bytes().is_empty()
                        && !read.contains(table.id, &key)?
                        && kept(read, Departed(id, p.number, &key), at_left)?
                            .transpose()?
                            .is_none()
                    {
                        return Err(damage());
                    }
                }
                Ok(())
            };
            return grouped_blocks::with_verified_block(
                read,
                record,
                n,
                (p, b.as_ref()),
                Some(bytes),
                &mut rows,
            );
        }
        Assigned(_, number, place) => {
            let (p, build) = owner(number)?;
            let b = build.as_ref().ok_or_else(damage)?;
            if b.number != number || place >= b.blocks() {
                return Err(damage());
            }
            grouped_blocks::with_block(read, b.block(id, p.number, place), n, &mut |block| {
                Ok(bytes.len() == 2 * block.len()
                    && bytes.as_chunks::<2>().0.iter().all(|pair| {
                        let group = u16::from_le_bytes(*pair);
                        group == u16::MAX || u32::from(group) < b.groups
                    }))
            })?
        }
        Departed(_, number, _) => {
            return build::decode_departed(read, &owner(number)?.0, bytes).map(drop);
        }
        SlotPlaces(_, number, _) => {
            owner(number)?;
            !bytes.is_empty() && bytes.len().is_multiple_of(12)
        }
    };
    sound.then_some(()).ok_or_else(damage)
}
