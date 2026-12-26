//! Building the IVF of a partition, one step at a time.
//!
//! The maintenance worker asks [`unindexed_work`] which partitions have work, and for each:
//! [`prepare_step`] works out one step from one committed moment, with no lock; [`stage_step`]
//! stages it under the commit lock, and only if the build has not moved since; or, when the step
//! had no memory, [`stage_memory_refusal`] writes that down. [`progress`] counts what is left,
//! for the report.
//!
//! ```text
//! Phase           what a step does                           where                    the next one
//! (none)          begins the build                           stage_step               Train or Assign
//! Train           one round of ten over a sample             train.rs                 Train, Assign
//! Assign          gives slots their groups                   assign.rs                Assign, WriteGroups
//! WriteGroups     writes the next groups' blocks and codes   grouped_blocks.rs        WriteGroups, MeasureGap
//! MeasureGap      how many groups must a search read         measure_search::gap      itself, MeasureWidth
//! MeasureWidth    how wide is a code's estimate to be taken  measure_search::width    itself, PutInForce
//! PutInForce      this IVF takes the old one's place         put_in_force             RemoveDeparted, end
//! RemoveDeparted  records of rows that have departed go      remove_departed          itself, end
//! ```
//!
//! Three ways off that line. A build begins at Assign when it has one group or takes over the old
//! IVF's centroids; Assign goes back to Train when too many vectors came since those were found;
//! WriteGroups goes straight to PutInForce when there is one group, or fewer than two slots to ask about.
//!
//! The old IVF and the ungrouped blocks serve every search until PutInForce. A build that does not
//! get there: the partition emptied (`write.rs`) or a PURGE blanked a slot of it (`purge.rs`), and
//! the build is given up; or the build's record does not decode, and [`discard_damaged_build`]
//! throws it away.
//!
//! [`Build`], the record of how far a build is, stands at the end of the file.

use super::{assign, grouped_blocks, measure_search, train};
use crate::memory::{Lease, Quota};
use crate::schema::{Catalog, VectorColumn};
use crate::store::{ChangeSet, Key, Read, VectorId, VectorNumber, VectorRecord, View};
use crate::types::{Damage, Result, VectorSearchMode};
use crate::user_texts::AvailabilityReason;
use crate::vector::calculation::block::{BlockReader, MAX_SLOTS};
use crate::vector::calculation::centroids::{ROUNDS, groups_for};
use crate::vector::ivf::{self, Condition, Ivf, LEVELS, Place, centroids_per_record};
use crate::vector::partition::{self, Grouped, Partition, kept};
use crate::vector::ungrouped_blocks;

/// The most slots one step gives a group or writes into groups, unless one group is larger.
pub(in crate::vector) const STEP_SLOTS: u64 = 4096;

/// The most comparisons of a slot with a centroid in one step that gives slots their groups or
/// measures: 4,194,304. A round over the sample is one step whatever it compares.
pub(in crate::vector) const STEP_COMPARISONS: u64 = 1 << 22;

/// How many questions a build asks of its new IVF to measure how far a search scans
/// and how wide it takes a binary code's estimate to be. Odd questions use one stored
/// direction. Even questions use the normalized sum of two separated directions.
pub(in crate::vector) const MEASURED: u32 = 128;

/// More bytes than the fields of a build's record take besides its lists.
const FIELDS: u64 = 256;

/// The most `Departed` records one step removes.
const SWEPT: usize = 4096;

/// Bytes of a build's record before its lists.
pub(super) const HEAD: usize = 166 + 4 * LEVELS;

/// What a build does next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::vector) enum Phase {
    /// The next round over the sample, counted from zero; the centroids so far are stored.
    Train { round: u32 },
    /// Giving slots their groups: the next block to read, by its place among those the build
    /// reads.
    Assign { next: u32 },
    /// Writing the grouped blocks: the next group to write, and the block of the new IVF it starts in.
    WriteGroups { group: u32 },
    /// Measuring the gap: how many questions have been asked, and the largest gap any of them
    /// needed for its ten nearest, in ten-thousandths.
    MeasureGap { done: u32, most: u32 },
    /// Measuring the width, with the gap settled: how many questions have been asked again,
    /// the most groups any of them had inside the gap, and for each width from 2 to 16
    /// quarters how many of their neighbours the binary codes of those groups kept, of `asked`
    /// neighbours in all.
    MeasureWidth {
        gap: u32,
        probes: u32,
        done: u32,
        asked: u32,
        kept: [u32; 15],
    },
    /// Everything is written: the next step makes the IVF the one in force.
    PutInForce { gap: u32, probes: u32, width: u8 },
    /// The IVF is in force. The next steps remove the `Departed` records the build applied, then
    /// let go of the slots its rows held in what it replaced, from the IVF's block `block` on,
    /// and the last removes the build's record.
    RemoveDeparted { block: u32 },
}

/// One partition with work for a build: one that is due, or one under way.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Work {
    pub vector: VectorId,
    /// The partition's number within its column.
    pub number: u32,
    /// The partition's key tuple.
    pub tuple: Key,
}

/// What one step read and worked out, to be staged under the commit lock.
pub(crate) struct Step {
    pub(crate) work: Work,
    /// The column as it was declared when the step was worked out: what the step that begins
    /// a build asks [`due`] of again under the lock.
    pub(in crate::vector) column: VectorColumn,
    pub(in crate::vector) dimension: std::num::NonZeroUsize,
    /// The partition's number when the step was worked out, and the build's number and count
    /// of steps then; `None` for the step that begins a build.
    pub(in crate::vector) at: (u32, Option<(u32, u64)>),
    /// What [`write_waited`] has still to write of what waited when it was first called.
    pub(in crate::vector) waited: Option<Waited>,
    /// The records the step writes and removes. A build's records hold no key, so they
    /// outlive what they were read from.
    pub(in crate::vector) puts: Vec<(VectorRecord<'static>, Vec<u8>)>,
    pub(in crate::vector) removes: Vec<VectorRecord<'static>>,
    /// The keys of the partition's `Departed` records the step removes.
    pub(in crate::vector) departed: Vec<(Key, u64)>,
    /// What the partition's record takes from the step: nothing, or the IVF the step
    /// puts in force.
    pub(in crate::vector) in_force: Option<Grouped>,
    /// The centroids a round made, in the order of the groups; empty for any other step.
    pub(in crate::vector) centroids: Vec<f32>,
    /// The finished grouped members' total, staged under this build's number.
    pub(in crate::vector) mean: Option<ivf::Total>,
    /// The keys whose `SlotPlaces` records the step writes again, each with its new slot.
    pub(in crate::vector) slot_places: Vec<(Key, Option<[u32; 3]>)>,
    /// How many vectors the step finished: those it wrote into groups.
    pub(in crate::vector) done: u64,
    /// The comparisons assigning made, apart from `done`.
    pub(crate) compared: u64,
    /// Never read: holds what the records above take until they are staged.
    pub(in crate::vector) held: Lease,
}

/// The vectors of a partition that waited at a moment, from a key on.
pub(in crate::vector) struct Waited {
    pub moment: View,
    pub from: Key,
}

/// What a build is given to work on: one partition at one committed moment.
pub(in crate::vector) struct Ground<'a> {
    pub read: &'a dyn Read,
    pub column: &'a VectorColumn,
    pub dimension: usize,
    pub partition: Partition,
    pub build: Build,
}

/// True when an IVF is due for a partition that is building none. `vectors` is how many
/// rows have a vector in the column, every partition together; the column is at its size when
/// that is its `effective_indexing_threshold` or more, or when it declares `SEARCH_MODE INDEXED`.
///
/// The vectors outside its IVF are those in ungrouped blocks and those that wait: a build takes
/// the waiting ones too, which [`write_waited`] writes into blocks before it begins.
///
/// In a column at its size: the partition has no IVF and at least the column's `grouped_from`
/// vectors outside it (a hundredth of `effective_indexing_threshold`, and one at least); or it has
/// an IVF of one group, holds that many slots, and a build now would give it more than one
/// group, the square root of its slots rounding to two or more, so that a partition whose
/// IVF already has the groups a new build would give it is never due on its size alone;
/// or it has an IVF and the vectors outside it together with
/// the slots left behind come to `CHANGE_PERCENT` of the IVF's slots, or the slots left behind
/// alone to `TOMBSTONE_PERCENT`. In any other column only the
/// slots left behind count, against every slot the partition has: the build then has one
/// group and writes no centroid and no binary code. Under `COMPACTION NONE` only a first IVF
/// of a column at its size is ever due. The slots left behind are the slots of the IVF
/// and the ungrouped blocks less the rows with a vector that are not pending.
pub(in crate::vector) fn due(partition: &Partition, column: &VectorColumn, vectors: u64) -> bool {
    let pending = u64::from(partition.pending);
    let out = partition.ungrouped_slots + pending;
    let behind = enough_tombstones(partition, pending, column, vectors);
    if !sized(column, vectors) {
        return behind;
    }
    let Some(ivf) = partition.ivf else {
        return out >= column.grouped_from();
    };
    let slots = ivf.slots + out;
    let stale = slots.saturating_sub(partition.live);
    let grows = ivf.groups == 1 && slots >= column.grouped_from() && groups_for(slots) > 1;
    let reached = |(change, _): (u8, u8)| {
        grows || behind || (out + stale) * 100 >= u64::from(change) * ivf.slots
    };
    column.effective_compaction().is_some_and(reached)
}

/// True when the slots rows have left behind are alone enough for an IVF to be due: they
/// come to the column's `TOMBSTONE_PERCENT` of the slots of the IVF in force in a column
/// at its size, and of every slot of the partition in any other. [`due`] asks it, and
/// inspection gives it as the reason.
pub(in crate::vector) fn enough_tombstones(
    partition: &Partition,
    pending: u64,
    column: &VectorColumn,
    vectors: u64,
) -> bool {
    let grouped = partition.ivf.map_or(0, |ivf| ivf.slots);
    let slots = grouped + partition.ungrouped_slots;
    let stale = (slots + pending).saturating_sub(partition.live);
    let of = if sized(column, vectors) {
        grouped
    } else {
        slots
    };
    let reached = |(_, share): (u8, u8)| stale * 100 >= u64::from(share) * of;
    stale > 0 && column.effective_compaction().is_some_and(reached)
}

/// True when the column is at its size, `vectors` being its rows with a vector.
fn sized(column: &VectorColumn, vectors: u64) -> bool {
    vectors >= column.effective_indexing_threshold()
        || column.effective_search_mode() == VectorSearchMode::Indexed
}

/// Why a search of the nearest groups may not be given this partition, `None` while it may: the
/// vectors outside its IVF, in ungrouped blocks and pending, are fewer than twice what makes an
/// IVF due. A partition with no IVF, or with one of one group, is searched whole, and so while the
/// vectors outside its IVF are fewer than twice the column's INDEXING_THRESHOLD in force. Under
/// `COMPACTION NONE` an IVF may be searched however many are outside it, and one [`Ivf::of`] finds
/// `damaged` never may.
pub(in crate::vector) fn availability_reason(
    p: &Partition,
    damaged: bool,
    pending: u64,
    column: &VectorColumn,
) -> Option<AvailabilityReason> {
    if damaged {
        return Some(AvailabilityReason::Damaged);
    }
    let out = p.ungrouped_slots + pending;
    let kept_for_good = column.effective_compaction().is_none();
    let (unavailable, reason) = match p.ivf.filter(|ivf| ivf.groups > 1 || kept_for_good) {
        None => {
            let most = column.effective_indexing_threshold().saturating_mul(2);
            (out >= most, AvailabilityReason::NotBuilt)
        }
        Some(ivf) => {
            let behind = column.effective_compaction().is_some_and(|(change, _)| {
                let minimum = column.grouped_from().saturating_mul(100);
                let due = minimum.max(u64::from(change) * ivf.slots);
                out.saturating_mul(100) >= due.saturating_mul(2)
            });
            (behind, AvailabilityReason::BehindWrites)
        }
    };
    unavailable.then_some(reason)
}

/// The vectors of `column` waiting in every one of its partitions, unindexed.
pub(crate) fn pending_count(read: &dyn Read, column: &VectorColumn) -> Result<u64> {
    let mut pending = 0;
    partition::for_each(read, column, None, &mut |_, partition| {
        pending = crate::vector::write::plus(read, pending, u64::from(partition.pending))?;
        Ok(true)
    })?;
    Ok(pending)
}

/// Whether the IVF record requires a rebuild. Its temporary bytes are always counted against the quota.
fn ivf_is_damaged(
    read: &dyn Read,
    vector: VectorId,
    partition: &Partition,
    held: &mut Lease,
) -> Result<bool> {
    let before = held.bytes();
    let found = Ivf::of(read, vector, partition, held)?;
    held.shrink(held.bytes() - before);
    Ok(matches!(found, Condition::Damaged))
}

/// Partitions of a column with a build, a due or damaged index, or waiting vectors.
pub(crate) fn unindexed_work(
    read: &dyn Read,
    column: &VectorColumn,
    held: &mut Lease,
    vectors: u64,
) -> Result<Vec<Work>> {
    let mut found = Vec::new();
    partition::for_each(read, column, None, &mut |tuple, partition| {
        if partition.building.is_some()
            || partition.pending > 0
            || due(&partition, column, vectors)
            || ivf_is_damaged(read, column.id, &partition, held)?
        {
            held.room(&mut found, usize::MAX)?;
            held.grow(tuple.as_bytes().len() as u64)?;
            found.push((
                partition.ivf.is_some(),
                column.id,
                partition.number,
                tuple.clone(),
            ));
        }
        Ok(true)
    })?;
    found.sort();
    held.grow((found.len() * size_of::<Work>()) as u64)?;
    Ok(found
        .into_iter()
        .map(|(_, vector, number, tuple)| Work {
            vector,
            number,
            tuple,
        })
        .collect())
}

/// Works out the next step for one partition from this moment: the beginning of a build that
/// is due, or the next step of the one under way. `None` when the partition has no work left.
/// It reads and works out only, and holds what it made through a lease named
/// `maintenance`; a refusal for memory is the step's answer, with nothing changed.
pub(crate) fn prepare_step(
    work: &Work,
    read: &dyn Read,
    catalog: &Catalog,
    quota: &Quota,
    vectors: u64,
) -> Result<Option<Step>> {
    let vector = work.vector;
    let Some((table, column)) = catalog.vector(vector) else {
        return Ok(None);
    };
    let Some(partition) = partition::find(read, column, &work.tuple)? else {
        return Ok(None);
    };
    if partition.number != work.number {
        return Ok(None);
    }
    let dimension = table.dimension(column);
    let mut step = Step {
        work: work.clone(),
        column: column.clone(),
        dimension,
        at: (partition.number, None),
        waited: None,
        puts: Vec::new(),
        removes: Vec::new(),
        departed: Vec::new(),
        in_force: None,
        centroids: Vec::new(),
        mean: None,
        slot_places: Vec::new(),
        done: 0,
        compared: 0,
        held: quota.lease(0, "maintenance")?,
    };
    let dimension = dimension.get();
    let build = match Build::of(read, vector, &partition, dimension, &mut step.held)? {
        Condition::Sound(build) => build,
        // The step that begins a build throws the damaged one away.
        Condition::Damaged => return Ok(Some(step)),
        Condition::None => {
            let due = due(&partition, column, vectors)
                || ivf_is_damaged(read, vector, &partition, &mut step.held)?;
            return Ok(due.then_some(step));
        }
    };
    step.at.1 = Some((build.number, build.steps));
    let ground = Ground {
        read,
        column,
        dimension,
        partition,
        build,
    };
    match ground.build.phase {
        Phase::Train { round } => train::train(&ground, &mut step, round)?,
        Phase::Assign { next } => assign::assign(&ground, &mut step, next)?,
        Phase::WriteGroups { group } => grouped_blocks::write_groups(&ground, &mut step, group)?,
        Phase::MeasureGap { done, most } => measure_search::gap(&ground, &mut step, [done, most])?,
        Phase::MeasureWidth {
            gap,
            probes,
            done,
            asked,
            kept,
        } => measure_search::width(&ground, &mut step, ([gap, probes, done, asked], kept))?,
        Phase::PutInForce { gap, probes, width } => {
            put_in_force(&ground, &mut step, (gap, probes, width))?
        }
        Phase::RemoveDeparted { block } => remove_departed(&ground, &mut step, block)?,
    }
    Ok(Some(step))
}

/// Stages, for the step that begins a build, one block of the vectors that wait, and answers how
/// many, and whether another call in a commit after this one has more to write; for any other step
/// nothing. A build takes in what waited at the first call. Its keys are passed once, in their
/// order, so the calls come to an end however many vectors come meanwhile: a key among them whose
/// vector changes is taken as it is when it is passed, and one that comes later waits on.
pub(crate) fn write_waited(
    step: &mut Step,
    changes: &mut ChangeSet,
    vectors: u64,
) -> Result<(u64, bool)> {
    let (column, tuple, held) = (&step.column, &step.work.tuple, &mut step.held);
    let found = partition::find(&*changes, column, tuple)?;
    let Some(mut partition) = found.filter(|partition| partition.number == step.at.0) else {
        return Ok((0, false));
    };
    if step.at.1.is_some()
        || step.waited.is_none()
            && !due(&partition, column, vectors)
            && !ivf_is_damaged(&*changes, column.id, &partition, held)?
    {
        return Ok((0, false));
    }
    let waited = step.waited.take().unwrap_or_else(|| Waited {
        moment: changes.base().clone(),
        from: Key::from_bytes(&[]),
    });
    let at = (column, step.dimension.get());
    let to = (tuple, &mut partition);
    let (done, left) =
        ungrouped_blocks::write_block(changes, at, to, held, STEP_SLOTS as usize, Some(&waited))?;
    step.waited = left.map(|from| Waited { from, ..waited });
    Ok((done, step.waited.is_some()))
}

/// Stages a step, under the commit lock, over the newest moment. Stages nothing and answers
/// zero when the partition is gone or has another number, or is not building the IVF,
/// at the count of steps, the step was worked out for: the one place that is checked. A step
/// that begins a build stages nothing either when no IVF is due any more. Otherwise
/// answers how many vectors the step finished.
///
/// The step that begins a build comes after [`write_waited`]. It takes the build's number from the
/// column's run of partition numbers, writes the build's record, and closes the partition's
/// ungrouped blocks. Any other
/// stages its records, and writes the partition's record again, from what it says now, when
/// it stages the mean, puts an IVF in force or removes the build's record.
pub(crate) fn stage_step(step: Step, changes: &mut ChangeSet, vectors: u64) -> Result<u64> {
    let (vector, tuple, dimension) = (step.work.vector, &step.work.tuple, step.dimension.get());
    let found = partition::find(&*changes, &step.column, tuple)?;
    let Some(mut partition) = found.filter(|partition| partition.number == step.at.0) else {
        return Ok(0);
    };
    let entry = VectorRecord::Partition(vector, tuple);
    let own = VectorRecord::Build(vector, partition.number);
    let mut held = step.held;
    let build = match Build::of(&*changes, vector, &partition, dimension, &mut held)? {
        Condition::Damaged if step.at.1.is_none() => {
            let removing = discard_damaged_build(changes, vector, &mut partition)?;
            changes.put_vector(entry, partition.encode())?;
            removing
        }
        Condition::Sound(build) => Some(build),
        _ => None,
    };
    // The step begins a build.
    let Some((number, steps)) = step.at.1 else {
        if build.is_some()
            || !(due(&partition, &step.column, vectors)
                || ivf_is_damaged(&*changes, vector, &partition, &mut held)?)
        {
            return Ok(0);
        }
        let next = VectorNumber::NextPartition(vector);
        let number = changes.vector_number(next)?;
        let number =
            u32::try_from(number).map_err(|_| crate::types::Error::PartitionNumbersUsedUp)?;
        changes.put_vector_number(next, u64::from(number) + 1)?;
        let slots = partition.ivf.map_or(0, |ivf| ivf.slots) + partition.ungrouped_slots;
        let stale = slots + u64::from(partition.pending) > partition.live;
        let grouped = sized(&step.column, vectors) && slots >= step.column.grouped_from();
        let mut groups = if grouped { groups_for(slots) } else { 1 };
        let mut reusing = false;
        let keep = partition.ivf.filter(|g| {
            grouped
                && g.groups > 1
                && g.groups <= groups
                && partition.assigned + if stale { 0 } else { partition.ungrouped_slots }
                    < u64::from(g.groups).pow(2)
        });
        if let Some(g) = keep
            && !ivf_is_damaged(&*changes, vector, &partition, &mut held)?
            && kept(&*changes, VectorRecord::Ivf(vector, g.number), |v| {
                v[v.len() - 8..].iter().any(|byte| *byte != 0)
            })? == Some(true)
        {
            let before = held.bytes();
            match ivf::centroids(&*changes, vector, g.number, g.groups, dimension, &mut held) {
                Ok(centroids) => {
                    groups = g.groups;
                    reusing = true;
                    ivf::put_centroids(changes, vector, number, dimension, &centroids)?;
                }
                Err(crate::types::Error::StoreCorrupted { .. }) => (),
                Err(other) => return Err(other),
            }
            held.shrink(held.bytes() - before);
        }
        held.grow(HEAD as u64 + 8 * u64::from(groups))?;
        let build = Build {
            number,
            steps: 0,
            from: partition.ivf,
            ungrouped: (partition.ungrouped_start, partition.ungrouped_end),
            slots,
            upto: partition.slots_written,
            stale,
            reusing,
            outside: 0,
            sum: Vec::new(),
            groups,
            phase: if groups == 1 || reusing {
                Phase::Assign { next: 0 }
            } else {
                Phase::Train { round: 0 }
            },
            counts: vec![0; groups as usize],
            starts: Vec::new(),
            tens: Vec::new(),
            reach: [0; LEVELS],
        };
        changes.put_vector(own, build.encode())?;
        partition.building = Some((number, changes.base().commit().0));
        partition.needing = 0;
        partition.closed = partition.ungrouped_end;
        changes.put_vector(entry, partition.encode())?;
        return Ok(0);
    };
    // The step goes on with the build it was worked out for.
    let Some(build) = build.filter(|build| (build.number, build.steps) == (number, steps)) else {
        return Ok(0);
    };
    let was = partition;
    partition.needing = 0;
    for (record, value) in step.puts {
        held.shrink(value.len() as u64);
        changes.put_vector(record, value)?;
    }
    for record in &step.removes {
        changes.delete_vector(*record)?;
    }
    for (key, fence) in &step.departed {
        let record = VectorRecord::Departed(vector, partition.number, key);
        if kept(&*changes, record, |v| {
            decode_departed(&*changes, &partition, v)
        })?
        .transpose()?
        .is_some_and(|[(_, now), _]| now == *fence)
        {
            changes.delete_vector(record)?;
            // Its stale slots went with the old IVF: only those still in a block stay noted.
            partition::update_slot_places(changes, (vector, &partition), key, None, &mut held)?;
        }
    }
    if !step.centroids.is_empty() {
        ivf::put_centroids(changes, vector, number, dimension, &step.centroids)?;
    }
    if let Some(mean) = &step.mean {
        ivf::put_mean(changes, vector, number, mean)?;
    }
    if step.in_force.is_some() {
        let mean = (build.groups > 1)
            .then(|| ivf::mean(&*changes, vector, number, dimension, &mut held))
            .transpose()?;
        for at in partition.closed..partition.ungrouped_end {
            let block = (vector, partition.number, at);
            ungrouped_blocks::recode(changes, block, dimension, mean.as_deref(), &mut held)?;
        }
    }
    if let Some(grouped) = step.in_force {
        // The ungrouped blocks the build read go with the old IVF, and their slots with them.
        let read = build.slots - build.from.map_or(0, |from| from.slots);
        let slots = partition.ungrouped_slots.checked_sub(read);
        partition.ungrouped_slots =
            slots.ok_or_else(|| changes.damaged(Damage::VectorCountShort))?;
        partition.assigned = if build.reusing {
            partition.assigned + build.outside
        } else {
            0
        };
        (partition.ivf, partition.ungrouped_start) = (Some(grouped), build.ungrouped.1);
    }
    if step.removes.contains(&own) {
        partition.building = None;
    }
    // After that, so that the slots of what it replaced are let go of.
    for (key, at) in &step.slot_places {
        partition::update_slot_places(changes, (vector, &partition), key, *at, &mut held)?;
    }
    if partition != was {
        changes.put_vector(entry, partition.encode())?;
    }
    Ok(step.done)
}

/// Stages the removal of a build [`Build::of`] finds damaged: the record and every record
/// numbered for the build, found by scanning; the partition then builds none, and the notes
/// of slots in the build's blocks are let go of as the next build writes their rows. A build
/// whose IVF is in force has departed records to remove yet: it is answered with their removal
/// begun again, from the IVF's first block, and the rest of its records are the IVF's.
pub(in crate::vector) fn discard_damaged_build(
    changes: &mut ChangeSet,
    vector: VectorId,
    partition: &mut Partition,
) -> Result<Option<Build>> {
    let own = VectorRecord::Build(vector, partition.number);
    let Some((n, _)) = partition.building else {
        return changes.delete_vector(own).map(|()| None);
    };
    if let Some(ivf) = partition.ivf.filter(|ivf| ivf.number == n) {
        let build = Build {
            number: n,
            steps: 0,
            from: None,
            ungrouped: (0, 0),
            slots: ivf.slots,
            upto: ivf.upto,
            stale: false,
            reusing: false,
            outside: 0,
            sum: Vec::new(),
            groups: ivf.groups,
            phase: Phase::RemoveDeparted { block: 0 },
            counts: vec![0; ivf.groups as usize],
            starts: vec![Place::default(); ivf.groups as usize + 1],
            tens: Vec::new(),
            reach: [0; LEVELS],
        };
        changes.put_vector(own, build.encode())?;
        return Ok(Some(build));
    }
    changes.delete_vector(own)?;
    changes.delete_vector(VectorRecord::Mean(vector, n))?;
    partition.building = None;
    let kinds: [fn(_, _, _) -> VectorRecord<'static>; 4] = [
        VectorRecord::Assigned,
        VectorRecord::Centroids,
        VectorRecord::Block,
        VectorRecord::Binary,
    ];
    // Each kind's records are numbered from the first place on, one after another.
    for kind in kinds {
        let mut places = 0;
        changes.vectors(kind(vector, n, 0), &mut |record, _| {
            let ours = record == kind(vector, n, places);
            places += u32::from(ours);
            Ok(ours)
        })?;
        for at in 0..places {
            changes.delete_vector(kind(vector, n, at))?;
        }
    }
    Ok(None)
}

/// Records, in a commit of its own, that the next step of a partition's build was refused
/// for memory and how many bytes it needed, so that every reader's inspection can say so.
/// Stages nothing when the partition's record says so already.
pub(crate) fn stage_memory_refusal(
    work: &Work,
    needed: u64,
    changes: &mut ChangeSet,
    catalog: &Catalog,
) -> Result<()> {
    if let Some((_, column)) = catalog.vector(work.vector)
        && let Some(mut partition) = partition::find(&*changes, column, &work.tuple)?
        && partition.number == work.number
        && partition.needing != needed
    {
        partition.needing = needed;
        let entry = VectorRecord::Partition(work.vector, &work.tuple);
        changes.put_vector(entry, partition.encode())?;
    }
    Ok(())
}

/// Work left for one partition, from its kept records.
pub(crate) fn progress(
    work: &Work,
    read: &dyn Read,
    catalog: &Catalog,
    held: &mut Lease,
    vectors: u64,
) -> Result<(u64, u64, u64)> {
    let Some((table, column)) = catalog.vector(work.vector) else {
        return Ok((0, 0, 0));
    };
    let Some(partition) = partition::find(read, column, &work.tuple)? else {
        return Ok((0, 0, 0));
    };
    let dimension = table.dimension(column).get();
    match Build::of(read, work.vector, &partition, dimension, held)? {
        Condition::Sound(_) if partition.needing > 0 => Ok((0, 1, 1)),
        Condition::Sound(build) => Ok((build.left_to_group(), 1, 0)),
        Condition::None
            if !due(&partition, column, vectors)
                && !ivf_is_damaged(read, work.vector, &partition, held)? =>
        {
            Ok((0, 0, 0))
        }
        _ => {
            let slots = partition.ungrouped_slots + partition.ivf.map_or(0, |g| g.slots);
            let refused = partition.needing > 0;
            Ok((if refused { 0 } else { slots }, 1, u64::from(refused)))
        }
    }
}

/// Gives `each` the block the build reads at this place, read in place, and answers what it
/// answers. A block that is missing or is not whole is damage.
pub(super) fn input<T>(
    ground: &Ground<'_>,
    place: u32,
    each: &mut dyn FnMut(&BlockReader<'_>) -> Result<T>,
) -> Result<T> {
    let record = (ground.build).block(ground.column.id, ground.partition.number, place);
    grouped_blocks::with_block(ground.read, record, ground.dimension, each)
}

/// Whether a slot was already departed at the build's source fence.
pub(super) fn stale(ground: &Ground<'_>, place: u32, written: u64, key: &Key) -> Result<bool> {
    let build = &ground.build;
    let (inside, upto) = build.from.map_or((0, 0), |from| (from.blocks, from.upto));
    Ok(key.as_bytes().is_empty()
        || (build.stale
            && departed_at(ground, key)?.is_some_and(|left| {
                (place >= inside && written < left) || (place < inside && left >= upto)
            })))
}

/// Adds the build's record as a step leaves it to the step's records: one more step staged.
pub(in crate::vector) fn put_build(ground: &Ground<'_>, step: &mut Step, mut build: Build) {
    build.steps = ground.build.steps + 1;
    let own = VectorRecord::Build(ground.column.id, ground.partition.number);
    step.puts.push((own, build.encode()));
}

/// When the row of this key last left a slot in a block of the partition through the build's
/// source view: how many slots had been written to the partition's ungrouped blocks by then,
/// `None` when it never did. A record that disagrees with its partition or view is damage.
fn departed_at(ground: &Ground<'_>, key: &Key) -> Result<Option<u64>> {
    let record = VectorRecord::Departed(ground.column.id, ground.partition.number, key);
    let at = |v: &[u8]| decode_departed(ground.read, &ground.partition, v);
    let found = kept(ground.read, record, at)?.transpose()?;
    let source = ground.partition.building.map_or(0, |(_, source)| source);
    let through = |p: [(u64, u64); 2]| p.into_iter().find(|(_, f)| (1..=source).contains(f));
    Ok(found.and_then(through).map(|(s, _)| s))
}

/// A row's last departure and, while a build runs, the last through its source view: each a
/// count of slots written and commit fence, the second zero when unset. A record that is not 32
/// bytes, or is not bounded by its partition and view, is damage.
pub(in crate::vector) fn decode_departed(
    read: &dyn Read,
    p: &Partition,
    value: &[u8],
) -> Result<[(u64, u64); 2]> {
    let pairs = <&[u8; 32]>::try_from(value).ok().map(|v| {
        let long = |at: usize| u64::from_le_bytes(std::array::from_fn(|byte| v[8 * at + byte]));
        [(long(0), long(1)), (long(2), long(3))]
    });
    let sound = |&(s, f): &(u64, u64)| s <= p.slots_written && f <= read.commit().0;
    let sound = |pairs: &[(u64, u64); 2]| pairs[0].1 > 0 && pairs.iter().all(sound);
    let damage = Damage::LeftSlot;
    pairs.filter(sound).ok_or_else(|| read.damaged(damage))
}

/// A copy of the build for a step to move on. What its lists can come to (a count and a
/// place a group, ten places a question) is taken twice first: for the copy, and for the
/// record the step puts.
pub(super) fn copy(ground: &Ground<'_>, step: &mut Step) -> Result<Build> {
    let lists = 12 * u64::from(ground.build.groups) + 8 + 80 * u64::from(MEASURED);
    let sums = 8 * ground.build.sum.len() as u64;
    step.held.grow(2 * (lists + sums) + FIELDS)?;
    Ok(ground.build.clone())
}

/// The IVF a build has written, as the partition's record names it once it is in force.
pub(super) fn grouped(build: &Build) -> Grouped {
    let end = build.starts.last().copied().unwrap_or_default();
    Grouped {
        number: build.number,
        blocks: end.blocks(),
        groups: build.groups,
        slots: build.counts.iter().map(|count| u64::from(*count)).sum(),
        upto: build.upto,
    }
}

/// The IVF of the build's places with these three numbers, its places reserved first.
pub(super) fn ivf_of(
    build: &Build,
    step: &mut Step,
    (gap, probes, width): (u32, u32, u8),
) -> Result<Ivf> {
    step.held.grow(8 * build.starts.len() as u64)?;
    Ok(Ivf {
        gap,
        probes,
        width,
        starts: build.starts.clone(),
        reach: build.reach,
    })
}

/// The last step: writes the IVF's record and has the partition's record name it, and
/// removes what it replaces: the IVF the build read, the ungrouped blocks it read with their
/// binary codes, and the records of the build: all of them, or all but its own when some slot
/// it read was stale, and its own, which stays for [`remove_departed`].
fn put_in_force(
    ground: &Ground<'_>,
    step: &mut Step,
    (gap, probes, width): (u32, u32, u8),
) -> Result<()> {
    let (vector, dimension) = (step.work.vector, ground.dimension);
    let number = ground.partition.number;
    let mut build = copy(ground, step)?;
    let ivf = ivf_of(&build, step, (gap, probes, width))?;
    // The IVF's record, and the list of what is removed: at most a record, the centroids
    // and two records a block of the IVF the build read, two an ungrouped block, and the
    // build's own with one for each block it read.
    let removed = 3 * u64::from(build.blocks()) + build.from.map_or(0, |from| from.groups.into());
    let listed = (removed + 2) * size_of::<VectorRecord<'_>>() as u64;
    step.held
        .grow((12 + 8 * build.starts.len() + 4 * LEVELS) as u64 + listed)?;
    let record = VectorRecord::Ivf(vector, build.number);
    step.puts.push((record, ivf.encode()));
    step.in_force = Some(grouped(&build));
    if let Some(from) = build.from {
        step.removes
            .extend(grouped_blocks::records_of(vector, from, dimension));
    }
    for block in build.ungrouped.0..build.ungrouped.1 {
        let code = VectorRecord::Binary(vector, number, block);
        step.removes
            .extend([VectorRecord::Block(vector, number, block), code]);
    }
    // The centroids, blocks and binary codes the build wrote are the IVF's now.
    let written = build.written(vector, number, dimension);
    let blocks = grouped(&build).blocks;
    let next = release(ground, step, (build.number, blocks), 0)?;
    let removing = build.stale || next < blocks;
    step.removes.extend(written.filter(|record| match record {
        VectorRecord::Assigned(..) => true,
        VectorRecord::Build(..) => !removing,
        _ => false,
    }));
    if removing {
        build.from = None;
        build.tens.clear();
        build.phase = Phase::RemoveDeparted { block: next };
        put_build(ground, step, build);
    }
    Ok(())
}

/// Has each row of the IVF `number`'s blocks, from `block` on, let go of the slots it held in
/// the blocks the new IVF replaced, [`SWEPT`] rows a step at most; answers the block after the
/// last it read.
fn release(
    ground: &Ground<'_>,
    step: &mut Step,
    (number, blocks): (u32, u32),
    mut block: u32,
) -> Result<u32> {
    while block < blocks && step.slot_places.len() < SWEPT {
        let record = VectorRecord::Block(step.work.vector, number, block);
        grouped_blocks::with_block(ground.read, record, ground.dimension, &mut |slots| {
            for at in (0..slots.len()).filter(|at| !slots.key(*at).as_bytes().is_empty()) {
                step.held
                    .grow((slots.key(at).as_bytes().len() + 64) as u64)?;
                step.slot_places.push((slots.key(at), None));
            }
            Ok(())
        })?;
        block += 1;
    }
    Ok(block)
}

/// With the IVF in force, removes up to 4,096 deletions through the source commit, inclusive.
/// Newer deletions stay for the next build. When none is left, removes the build record.
fn remove_departed(ground: &Ground<'_>, step: &mut Step, mut block: u32) -> Result<()> {
    let (vector, number) = (step.work.vector, ground.partition.number);
    let cutoff = ground.partition.building.map_or(0, |(_, source)| source);
    let first = Key::from_values(&[], &[])?;
    let (held, left) = (&mut step.held, &mut step.departed);
    let from = VectorRecord::Departed(vector, number, &first);
    ground.read.vectors(from, &mut |record, value| {
        let VectorRecord::Departed(column, partition, key) = record else {
            return Ok(false);
        };
        if (column, partition) != (vector, number) {
            return Ok(false);
        }
        let [(_, fence), _] = decode_departed(ground.read, &ground.partition, value)?;
        if fence <= cutoff {
            held.room(left, SWEPT)?;
            held.grow(key.as_bytes().len() as u64)?;
            left.push((key.clone(), fence));
        }
        Ok(left.len() < SWEPT)
    })?;
    let ivf = ground
        .partition
        .ivf
        .filter(|g| g.number == ground.build.number);
    let blocks = (ground.build.number, ivf.map_or(0, |g| g.blocks));
    if step.departed.is_empty() {
        block = release(ground, step, blocks, block)?;
    }
    if step.departed.is_empty() && block >= blocks.1 {
        step.removes.push(VectorRecord::Build(vector, number));
    } else {
        let mut build = copy(ground, step)?;
        build.phase = Phase::RemoveDeparted { block };
        put_build(ground, step, build);
    }
    Ok(())
}

/// How far the build of a partition's next IVF has come.
#[derive(Debug, Clone, PartialEq)]
pub(in crate::vector) struct Build {
    /// The number the new IVF's records are kept under.
    pub number: u32,
    /// How many steps of this build have been staged. A step that was worked out for another
    /// count is not staged.
    pub steps: u64,
    /// The IVF the build reads, the one in force when it began; `None` when there was
    /// none.
    pub from: Option<Grouped>,
    /// The ungrouped blocks the build reads: from this number up to, not including, the next.
    pub ungrouped: (u32, u32),
    /// How many slots those blocks held when the build began.
    pub slots: u64,
    /// The partition's `slots_written` when the build began: the ungrouped slots it reads are the
    /// last before that count.
    pub upto: u64,
    /// Whether any of them had been left behind by its row, so that every slot's key is
    /// looked up among the partition's `Departed` records. No row is read.
    pub stale: bool,
    /// Kept centroids, live outside assignments, and the grouped members' sum.
    pub reusing: bool,
    pub outside: u64,
    pub sum: Vec<f64>,
    /// How many groups the new IVF has: one in a column that is not at its size, and
    /// then the build finds no centroid, writes no binary code and asks no question.
    pub groups: u32,
    pub phase: Phase,
    /// How many slots each group has been given so far, by group.
    pub counts: Vec<u32>,
    /// Where each group written so far begins in the new blocks, and where the next begins.
    pub starts: Vec<Place>,
    /// The ten slots nearest each question asked so far, in the order asked: what measuring
    /// the gap found and measuring the width reads. Empty until the first question.
    pub tens: Vec<Place>,
    /// For each likeness level, the most groups any question asked so far needed (`Ivf::reach`):
    /// what measuring the gap finds and [`put_in_force`] writes. Zero until then.
    pub reach: [u32; LEVELS],
}

impl Build {
    /// The record of the build, every number low byte first. Seven numbers of eight bytes:
    /// `steps`, `slots`, `upto`, the `slots` and `upto` of `from`, outside assignments
    /// and sum length. Flags (1: stale; 2: has `from`; 4: kept centroids) and one phase byte,
    /// counted from zero in the order of [`Phase`]. Then numbers of four bytes: `number`, the two
    /// of `ungrouped`, `groups`, the `number`, `blocks` and `groups` of `from`, nineteen for the
    /// fields of the phase in their order, `reach`, the count of `starts`, `counts`, and the two
    /// numbers of every place of `starts` and `tens`, then the f64 sum. Unfilled fields are zero.
    pub(in crate::vector) fn encode(&self) -> Vec<u8> {
        let from = self.from.map(|from| {
            let short = [from.number, from.blocks, from.groups];
            ([from.slots, from.upto], short)
        });
        let (long, short) = from.unwrap_or_default();
        let (phase, fields) = match self.phase {
            Phase::Train { round } => (0, vec![round]),
            Phase::Assign { next } => (1, vec![next]),
            Phase::WriteGroups { group } => (2, vec![group]),
            Phase::MeasureGap { done, most } => (3, vec![done, most]),
            Phase::MeasureWidth {
                gap,
                probes,
                done,
                asked,
                kept,
            } => (4, [&[gap, probes, done, asked], &kept[..]].concat()),
            Phase::PutInForce { gap, probes, width } => (5, vec![gap, probes, width.into()]),
            Phase::RemoveDeparted { block } => (6, vec![block]),
        };
        let mut carried = [0; 19];
        carried[..fields.len()].copy_from_slice(&fields);
        let flags = u8::from(self.stale)
            | (u8::from(self.from.is_some()) << 1)
            | (u8::from(self.reusing) << 2);
        let places = self.starts.iter().chain(&self.tens);
        let places = places.flat_map(|place| [place.block, place.slot]);
        let head = [self.number, self.ungrouped.0, self.ungrouped.1, self.groups];
        let short = head.into_iter().chain(short).chain(carried);
        let short = short.chain(self.reach).chain([self.starts.len() as u32]);
        let short = short.chain(self.counts.iter().copied()).chain(places);
        let mut record = Vec::new();
        let first = [self.steps, self.slots, self.upto];
        let rest = [self.outside, self.sum.len() as u64];
        let long = first.into_iter().chain(long).chain(rest);
        record.extend(long.flat_map(u64::to_le_bytes));
        record.extend([flags, phase]);
        record.extend(short.flat_map(u32::to_le_bytes));
        record.extend(self.sum.iter().flat_map(|n| n.to_le_bytes()));
        record
    }

    /// Reads the build's lists and verifies that its checkpoint can resume its phase.
    /// Group boundaries start at the first slot and advance in order. The phase determines
    /// how many boundaries and sampled answers must already be present.
    fn decode(record: &[u8], dimension: usize) -> Option<Build> {
        let (head, lists) = record.split_at_checked(HEAD)?;
        let long = |at: usize| u64::from_le_bytes(std::array::from_fn(|byte| head[8 * at + byte]));
        let size = usize::try_from(long(6)).ok()?;
        if ![0, dimension].contains(&size) {
            return None;
        }
        let size = size.checked_mul(8)?;
        let (lists, sum) = lists.split_at_checked(lists.len().checked_sub(size)?)?;
        let sum: Vec<f64> = sum
            .chunks_exact(8)
            .map(|n| f64::from_le_bytes(std::array::from_fn(|at| n[at])))
            .collect();
        let (lists, []) = lists.as_chunks::<4>() else {
            return None;
        };
        let short =
            |at: usize| u32::from_le_bytes(std::array::from_fn(|byte| head[58 + 4 * at + byte]));
        let listed = |at: usize| u32::from_le_bytes(lists[at]);
        let (flags, groups, begun) = (head[56], short(3) as usize, short(26 + LEVELS) as usize);
        if flags > 7
            || !(1..=usize::from(u16::MAX)).contains(&groups)
            || begun > groups + 1
            || !(groups + 2 * begun..=groups + 2 * (begun + 10 * MEASURED as usize))
                .contains(&lists.len())
            || !(lists.len() - groups).is_multiple_of(2)
        {
            return None;
        }
        let phase = match head[57] {
            0 => Phase::Train { round: short(7) },
            1 => Phase::Assign { next: short(7) },
            2 => Phase::WriteGroups { group: short(7) },
            3 => Phase::MeasureGap {
                done: short(7),
                most: short(8),
            },
            4 => Phase::MeasureWidth {
                gap: short(7),
                probes: short(8),
                done: short(9),
                asked: short(10),
                kept: std::array::from_fn(|at| short(11 + at)),
            },
            5 => Phase::PutInForce {
                gap: short(7),
                probes: short(8),
                width: u8::try_from(short(9)).ok()?,
            },
            6 => Phase::RemoveDeparted { block: short(7) },
            _ => return None,
        };
        let mut places = (groups..lists.len()).step_by(2).map(|at| Place {
            block: listed(at),
            slot: listed(at + 1),
        });
        let build = Build {
            number: short(0),
            steps: long(0),
            from: (flags & 2 != 0).then(|| Grouped {
                number: short(4),
                blocks: short(5),
                groups: short(6),
                slots: long(3),
                upto: long(4),
            }),
            ungrouped: (short(1), short(2)),
            slots: long(1),
            upto: long(2),
            stale: flags & 1 != 0,
            reusing: flags & 4 != 0,
            outside: long(5),
            sum,
            groups: short(3),
            phase,
            counts: (0..groups).map(listed).collect(),
            starts: places.by_ref().take(begun).collect(),
            tens: places.collect(),
            reach: std::array::from_fn(|at| short(26 + at)),
        };
        let (inside, grouped) = build.from.map_or((0, 0), |from| (from.blocks, from.slots));
        let ungrouped_blocks = build.ungrouped.1.checked_sub(build.ungrouped.0)?;
        let blocks = ungrouped_blocks.checked_add(inside)?;
        let ungrouped = build.slots.checked_sub(grouped)?;
        let members: u64 = build.counts.iter().map(|&count| u64::from(count)).sum();
        let each = members.min(10) as usize;
        let questions = build.tens.len().checked_div(each).unwrap_or(0);
        let whole = build.tens.len() == each * questions && questions <= MEASURED as usize;
        let ended = begun == groups + 1;
        let measuring = ended && groups > 1 && members >= 2;
        let agrees = match phase {
            Phase::Train { round } => round < ROUNDS && begun == 0 && questions == 0,
            Phase::Assign { next } => next < blocks && begun == 0 && questions == 0,
            Phase::WriteGroups { group } => {
                (group as usize) < groups && begun == group as usize + 1
            }
            Phase::MeasureGap { done, .. } => measuring && done as usize == questions,
            Phase::MeasureWidth {
                done, asked, kept, ..
            } => {
                measuring
                    && questions as u64 == members.min(u64::from(MEASURED))
                    && done as usize <= questions
                    && asked as usize == each * done as usize
                    && kept.iter().all(|kept| *kept <= asked)
            }
            Phase::PutInForce { .. } => ended,
            Phase::RemoveDeparted { .. } => ended && questions == 0,
        };
        let end = build.starts.last().copied().unwrap_or_default();
        let placed = build.starts.is_sorted()
            && build.starts.first().is_none_or(|p| *p == Place::default())
            && build.starts.iter().all(Place::fits)
            && u64::from(end.blocks()) <= members;
        let removing = matches!(phase, Phase::RemoveDeparted { .. });
        // Removing departed records no longer reads the source, and departures can leave the groups
        // fewer slots than there are groups.
        let source = removing
            || (groups as u64 <= build.slots
                && build.outside <= ungrouped
                && ungrouped <= build.upto
                && ungrouped <= u64::from(ungrouped_blocks) * MAX_SLOTS
                && (!build.reusing
                    || build
                        .from
                        .is_some_and(|g| g.groups == build.groups && g.groups > 1)));
        (agrees
            && whole
            && placed
            && source
            && members <= build.slots
            && (!measuring || end != Place::default())
            && build.from.is_none_or(|g| g.fits() && g.upto <= build.upto)
            && build.steps < u64::MAX
            && build.upto <= u64::from(u32::MAX) * MAX_SLOTS
            && ivf::reach_holds(&build.reach, build.groups)
            && build.sum.iter().all(|n| n.is_finite()))
        .then_some(build)
    }

    /// The build of the partition of this number, `None` when it has none. A record that
    /// disagrees with itself is damage.
    pub(in crate::vector) fn read(
        read: &dyn Read,
        id: VectorId,
        at: u32,
        n: usize,
        held: &mut Lease,
    ) -> Result<Option<Build>> {
        let found = kept(read, VectorRecord::Build(id, at), |v| -> Result<_> {
            held.grow(v.len() as u64)?;
            Ok(Build::decode(v, n))
        })?
        .transpose()?;
        let damage = Damage::Build;
        found
            .map(|b| b.ok_or_else(|| read.damaged(damage)))
            .transpose()
    }

    /// The build under way of a partition of `id`.
    pub(in crate::vector) fn of(
        read: &dyn Read,
        id: VectorId,
        partition: &Partition,
        n: usize,
        held: &mut Lease,
    ) -> Result<Condition<Build>> {
        let build = match Build::read(read, id, partition.number, n, held) {
            Err(crate::types::Error::StoreCorrupted { .. }) => return Ok(Condition::Damaged),
            build => build?,
        };
        let named = partition.building.map(|(number, _)| number);
        Ok(match build {
            build if build.as_ref().map(|build| build.number) != named => Condition::Damaged,
            Some(build) => Condition::Sound(build),
            None => Condition::None,
        })
    }

    /// Every record the build has written so far, for the commit that removes them: its own
    /// record, the groups it gave, its centroids and the blocks it wrote with their binary codes.
    /// Once its IVF is in force those are the IVF's and it has its record alone.
    pub(in crate::vector) fn written(
        &self,
        vector: VectorId,
        partition: u32,
        dimension: usize,
    ) -> impl Iterator<Item = VectorRecord<'static>> + use<> {
        let number = self.number;
        let many = u32::from(self.groups > 1);
        let centroids = self.groups.div_ceil(centroids_per_record(dimension) as u32);
        let blocks = self.starts.last().map_or(0, |end| end.blocks());
        let (given, centroids, blocks) = match self.phase {
            Phase::RemoveDeparted { .. } => (0, 0, 0),
            Phase::Train { round } => (0, centroids * u32::from(round > 0), blocks),
            Phase::Assign { next } => (next, centroids * many, blocks),
            _ => (self.blocks(), centroids * many, blocks),
        };
        let removing = matches!(self.phase, Phase::RemoveDeparted { .. });
        let mean = many > 0 && self.starts.len() > self.groups as usize && !removing;
        std::iter::once(VectorRecord::Build(vector, partition))
            .chain(mean.then_some(VectorRecord::Mean(vector, number)))
            .chain((0..given).map(move |place| VectorRecord::Assigned(vector, number, place)))
            .chain((0..centroids).map(move |place| VectorRecord::Centroids(vector, number, place)))
            .chain((0..blocks).map(move |block| VectorRecord::Block(vector, number, block)))
            .chain((0..blocks * many).map(move |block| VectorRecord::Binary(vector, number, block)))
    }

    /// How many slots the build has still to group: every slot it reads until each has its
    /// group, then those of the groups it has not written.
    pub(in crate::vector) fn left_to_group(&self) -> u64 {
        let counts = match self.phase {
            Phase::Train { .. } | Phase::Assign { .. } => return self.slots,
            Phase::WriteGroups { group } => &self.counts[group as usize..],
            _ => &[],
        };
        counts.iter().map(|count| u64::from(*count)).sum()
    }

    /// How many blocks the build reads: those of `from`, then its ungrouped blocks.
    pub(in crate::vector) fn blocks(&self) -> u32 {
        self.from.map_or(0, |from| from.blocks) + (self.ungrouped.1 - self.ungrouped.0)
    }

    /// The block the build reads at this place, counted from zero: `from`'s blocks in order,
    /// then the ungrouped blocks of the partition.
    pub(in crate::vector) fn block(
        &self,
        vector: VectorId,
        partition: u32,
        place: u32,
    ) -> VectorRecord<'static> {
        match self.from {
            Some(from) if place < from.blocks => VectorRecord::Block(vector, from.number, place),
            from => {
                let after = place - from.map_or(0, |from| from.blocks);
                VectorRecord::Block(vector, partition, self.ungrouped.0 + after)
            }
        }
    }
}
