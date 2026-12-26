//! The IVF of a partition: its slots sorted by the centroid each is nearest, written into full
//! blocks, with the centroids, the place where each group's slots begin, and a binary code of every
//! slot taken from its group's centroid.
//!
//! An IVF is written once, by the build that made it, and never changed: the partition's
//! record names the IVF in force, and one commit replaces that name. The IVF owns
//! its grouped members' mean, which supplies the reference for the partition's ungrouped codes.

mod assign;
pub(super) mod build;
pub(super) mod grouped_blocks;
mod measure_search;
mod train;

use std::cmp::Ordering;

use super::calculation::block::BLOCK_BYTES;
use super::calculation::quantized_vector::summed;
use super::partition::{Grouped, Partition, kept};
use crate::memory::Lease;
use crate::store::{ChangeSet, Read, VectorId, VectorRecord};
use crate::types::{Damage, Error, Result};

/// How the IVF of a partition, or its build under way, stands. Whatever has to know asks [`Ivf::of`] and
/// `Build::of`: SHOW, PURGE, DELETE, a search, and the maintenance that mends it.
pub(in crate::vector) enum Condition<T> {
    /// The partition names none, and there is no record of one.
    None,
    Sound(T),
    /// The partition names one whose record is missing, cannot be read or is of another, or one
    /// that damage was met in.
    Damaged,
}

/// A slot of an IVF: the block it is in and its place in that block, both from zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub(in crate::vector) struct Place {
    pub block: u32,
    pub slot: u32,
}

impl Place {
    pub(in crate::vector) fn blocks(self) -> u32 {
        self.block + u32::from(self.slot > 0)
    }

    pub(in crate::vector) fn fits(&self) -> bool {
        u64::from(self.slot) <= super::calculation::block::MAX_SLOTS
            && (self.slot == 0 || self.block < u32::MAX)
    }
}

/// How many likeness levels the build measures a reach for: 0.20 to 0.95 by 0.05.
pub(in crate::vector) const LEVELS: usize = 16;

/// Likeness level `at`, from 2,000 ten-thousandths by 500: the build and the walk compare
/// against this one number.
pub(in crate::vector) fn level(at: usize) -> f64 {
    (2000 + 500 * at) as f64 / 10_000.0
}

/// How many levels lower than its cutoff's a walk reads the reach at, where the cutoff's level
/// is `MARGIN_FROM` (0.75) or above: the build's questions are not every question.
pub(in crate::vector) const MARGIN: usize = 1;
pub(in crate::vector) const MARGIN_FROM: usize = 11;

/// Whether a reach is one a build can measure: no level above a lower one, none past `groups`.
pub(in crate::vector) fn reach_holds(reach: &[u32; LEVELS], groups: u32) -> bool {
    reach.is_sorted_by(|lower, higher| lower >= higher) && reach[0] <= groups
}

/// What a search of the nearest groups reads of an IVF.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::vector) struct Ivf {
    /// How far a search scans, in ten-thousandths of a product, from 0 to 20,000: every group
    /// whose centroid's product with the vector of the search is within this of the best
    /// centroid's. The most any of the questions the build asked needed for its ten nearest.
    pub gap: u32,
    /// The most groups that gap took in for any of those questions, from one to the number of
    /// groups: what inspection prints. No search reads it.
    pub probes: u32,
    /// How wide a search takes a binary code's estimate to be, in quarters of the binary code's factor:
    /// the least of 2 to 16 that kept 99 in 100 of the neighbours the build measured, and 0
    /// when none did, in which case a search screens the slots of its groups directly.
    pub width: u8,
    /// Where each group's slots begin, in the order of the groups, and after the last of them
    /// where the slots end: one more place than there are groups. Group `g` is the slots from
    /// `starts[g]` up to `starts[g + 1]`.
    pub starts: Vec<Place>,
    /// For each likeness level, the most groups, nearest first, any of the build's questions
    /// needed for 999 in 1,000 of its slots whose high end is at least that alike and for every
    /// such slot of its ten nearest; no level below a higher one; zero where no slot was.
    pub reach: [u32; LEVELS],
}

impl Ivf {
    pub(in crate::vector) fn nonempty(&self, group: u32) -> bool {
        let group = group as usize;
        self.starts[group] != self.starts[group + 1]
    }

    /// How many groups a walk whose cutoff is `c` takes by the build's evidence: the reach of
    /// the greatest level at or below `c`, lowered by the margin; `None` where no question
    /// reached that level, or `c` is below every level.
    pub(in crate::vector) fn reach_at(&self, c: f64) -> Option<usize> {
        let at = (0..LEVELS).rev().find(|at| level(*at) <= c)?;
        let groups = self.reach[if at >= MARGIN_FROM { at - MARGIN } else { at }];
        (groups > 0).then_some(groups as usize)
    }

    /// The record of the IVF: `gap`, `width` and `probes` as four bytes each, then every place
    /// as two numbers of four bytes, then `reach`, all low byte first.
    pub(in crate::vector) fn encode(&self) -> Vec<u8> {
        let head = [self.gap, u32::from(self.width), self.probes];
        let places = self.starts.iter();
        let places = places.flat_map(|place| [place.block, place.slot]);
        let numbers = head.into_iter().chain(places).chain(self.reach);
        numbers.flat_map(u32::to_le_bytes).collect()
    }

    /// The IVF kept under `grouped.number`. A record that is missing, of a length other
    /// than `12 + 8 * (grouped.groups + 1) + 4 * LEVELS`, with a `gap` above 20,000, with
    /// `probes` outside `1..=grouped.groups`, with a
    /// `width` of 1 or above 16, with a first place other than the first slot, with a place
    /// before the one ahead of it or a last place whose block count differs from `grouped.blocks`,
    /// or with a reach past `grouped.groups` or above the reach of a lower level, is damage.
    pub(in crate::vector) fn read(
        read: &dyn Read,
        vector: VectorId,
        grouped: Grouped,
        held: &mut Lease,
    ) -> Result<Ivf> {
        let record = VectorRecord::Ivf(vector, grouped.number);
        let found = kept(read, record, |value| -> Result<_> {
            if value.len() as u64 != 20 + 4 * LEVELS as u64 + 8 * u64::from(grouped.groups) {
                return Ok(None);
            }
            held.grow(value.len() as u64)?;
            let (numbers, _) = value.as_chunks::<4>();
            let number = |at: usize| u32::from_le_bytes(numbers[at]);
            let (gap, width, probes) = (number(0), number(1), number(2));
            let tail = numbers.len() - LEVELS;
            let reach: [u32; LEVELS] = std::array::from_fn(|at| number(tail + at));
            let places = (3..tail).step_by(2);
            let starts: Vec<Place> = places
                .map(|at| Place {
                    block: number(at),
                    slot: number(at + 1),
                })
                .collect();
            let last = starts[starts.len() - 1];
            let agrees = gap <= 20_000
                && (1..=grouped.groups).contains(&probes)
                && (width == 0 || (2..=16).contains(&width))
                && starts[0] == Place::default()
                && starts.is_sorted()
                && starts.iter().all(Place::fits)
                && last.blocks() == grouped.blocks
                && reach_holds(&reach, grouped.groups);
            Ok(agrees.then_some(Ivf {
                gap,
                probes,
                width: width as u8,
                starts,
                reach,
            }))
        })?
        .transpose()?;
        let damage = Damage::Ivf;
        found.flatten().ok_or_else(|| read.damaged(damage))
    }

    /// The IVF in force of a partition of `vector`.
    pub(in crate::vector) fn of(
        read: &dyn Read,
        vector: VectorId,
        partition: &Partition,
        held: &mut Lease,
    ) -> Result<Condition<Ivf>> {
        let Some(grouped) = partition.ivf else {
            return Ok(Condition::None);
        };
        match Ivf::read(read, vector, grouped, held) {
            Err(Error::StoreCorrupted { .. }) => Ok(Condition::Damaged),
            Ok(_) if read.committed().marked(vector, grouped.number) => Ok(Condition::Damaged),
            ivf => ivf.map(Condition::Sound),
        }
    }
}

/// The numbers of four bytes, low byte first, that these bytes hold.
fn numbers(bytes: &[u8]) -> impl Iterator<Item = f32> {
    let (numbers, _) = bytes.as_chunks::<4>();
    numbers.iter().map(|number| f32::from_le_bytes(*number))
}

/// How many centroids of this dimension one record holds: as many as fit the bytes of a block.
pub(in crate::vector) fn centroids_per_record(dimension: usize) -> usize {
    (BLOCK_BYTES / (4 * dimension)).max(1)
}

/// Stages the centroids of an IVF, `centroids_per_record` to a record, in the order of the
/// groups. Each centroid is `dimension` numbers of four bytes, low byte first, of length one.
pub(in crate::vector) fn put_centroids(
    changes: &mut ChangeSet,
    vector: VectorId,
    number: u32,
    dimension: usize,
    centroids: &[f32],
) -> Result<()> {
    let records = centroids.chunks(centroids_per_record(dimension) * dimension);
    for (place, record) in records.enumerate() {
        put_centroids_at(changes, (vector, number, place as u32), record)?;
    }
    Ok(())
}

pub(in crate::vector) fn put_centroids_at(
    changes: &mut ChangeSet,
    (vector, number, place): (VectorId, u32, u32),
    centroids: &[f32],
) -> Result<()> {
    let value = centroids.iter().flat_map(|n| n.to_le_bytes()).collect();
    changes.put_vector(VectorRecord::Centroids(vector, number, place), value)
}

/// Hands `each` the bytes of every centroid of an IVF, in the order of the groups, read in
/// place. Records that do not hold `groups` centroids of this dimension are damage.
fn each_centroid(
    read: &dyn Read,
    (vector, number, groups, dimension): (VectorId, u32, u32, usize),
    range: std::ops::Range<u32>,
    each: &mut dyn FnMut(&[u8]) -> Result<()>,
) -> Result<()> {
    let damage = || read.damaged(Damage::Centroids);
    if range.start > range.end || range.end > groups {
        return Err(damage());
    }
    let per = centroids_per_record(dimension) as u32;
    let (mut count, mut whole) = (range.start, true);
    let mut place = range.start / per;
    let from = VectorRecord::Centroids(vector, number, place);
    read.vectors(from, &mut |record, value| match record {
        VectorRecord::Centroids(column, ivf, at) if column == vector && ivf == number => {
            whole &= at == place
                && at * per < groups
                && value.len() == (groups - at * per).min(per) as usize * 4 * dimension;
            if whole {
                for centroid in value
                    .chunks(4 * dimension)
                    .skip((count - at * per) as usize)
                    .take((range.end - count) as usize)
                {
                    each(centroid)?;
                    count += 1;
                }
                place += 1;
            }
            Ok(whole && (count < range.end || range.end == groups))
        }
        _ => Ok(false),
    })?;
    if whole && count == range.end {
        Ok(())
    } else {
        Err(damage())
    }
}

/// The centroids of an IVF, one after another, read into memory that `held` is grown by
/// first: four bytes a number. Records that do not hold `groups` centroids of this dimension, or
/// a number that is not finite, are damage.
pub(in crate::vector) fn centroids(
    read: &dyn Read,
    vector: VectorId,
    number: u32,
    groups: u32,
    dimension: usize,
    held: &mut Lease,
) -> Result<Vec<f32>> {
    centroid_range(read, (vector, number, groups, dimension), 0..groups, held)
}

pub(in crate::vector) fn centroid_range(
    read: &dyn Read,
    ivf: (VectorId, u32, u32, usize),
    range: std::ops::Range<u32>,
    held: &mut Lease,
) -> Result<Vec<f32>> {
    let (count, dimension) = (range.len(), ivf.3);
    held.grow((4 * dimension * count) as u64)?;
    let mut centroids = Vec::with_capacity(dimension * count);
    each_centroid(read, ivf, range, &mut |centroid| {
        centroids.extend(numbers(centroid));
        Ok(())
    })?;
    if centroids.iter().all(|number| number.is_finite()) {
        Ok(centroids)
    } else {
        Err(read.damaged(Damage::CentroidNotFinite))
    }
}

/// Checks the centroids of an IVF record by record, keeping none: the same damage as `centroids`.
pub(in crate::vector) fn check_centroids(
    read: &dyn Read,
    ivf: (VectorId, u32, u32, usize),
) -> Result<()> {
    each_centroid(read, ivf, 0..ivf.2, &mut |centroid| {
        let finite = numbers(centroid).all(f32::is_finite);
        let damage = Damage::CentroidNotFinite;
        finite.then_some(()).ok_or_else(|| read.damaged(damage))
    })
}

/// Every group of an IVF with the product of its centroid with `unit`, nearest first: by that product,
/// greatest first, groups of one product in the order of their numbers. The centroids are read
/// in place; `held` is grown by eight bytes a group for the list. An IVF of one group has
/// no centroid: its group is answered with a product of zero and nothing is read. A product
/// that is not finite is damage.
pub(in crate::vector) fn nearest(
    read: &dyn Read,
    vector: VectorId,
    grouped: Grouped,
    unit: &[f32],
    held: &mut Lease,
    count: Option<&dyn Fn(u64) -> Result<()>>,
) -> Result<Vec<(u32, f32)>> {
    held.grow(8 * u64::from(grouped.groups))?;
    if grouped.groups == 1 {
        return Ok(vec![(0, 0.0)]);
    }
    let mut found = Vec::with_capacity(grouped.groups as usize);
    let centroid = &mut |centroid: &[u8]| {
        if let Some(count) = count {
            count(1)?;
        }
        let (centroid, _) = centroid.as_chunks::<4>();
        found.push((
            found.len() as u32,
            summed(centroid, unit, f32::from_le_bytes),
        ));
        Ok(())
    };
    let ivf = (vector, grouped.number, grouped.groups, unit.len());
    each_centroid(read, ivf, 0..grouped.groups, centroid)?;
    if found.iter().any(|(_, product)| !product.is_finite()) {
        return Err(read.damaged(Damage::CentroidNotFinite));
    }
    // The sort keeps groups of one product in the order they were read, that of their numbers.
    found.sort_by(|one, other| other.1.partial_cmp(&one.1).unwrap_or(Ordering::Equal));
    Ok(found)
}

/// The bytes that the records of an IVF take beside its blocks and their binary codes: its places
/// and reach, and of more than one group its centroids and the total of its grouped members.
pub(in crate::vector) fn record_bytes(groups: u32, dimension: usize) -> u64 {
    let (groups, dimension) = (u64::from(groups), dimension as u64);
    let places = 12 + 8 * (groups + 1) + 4 * LEVELS as u64;
    let centroids = 4 * dimension * groups + 8 + 8 * dimension;
    places + if groups > 1 { centroids } else { 0 }
}

/// The running total of an IVF's grouped members: how many, and the sum of their vectors.
pub(in crate::vector) type Total = (u64, Vec<f64>);

/// Stages the total of an IVF's grouped members: the count, then `dimension` numbers of eight
/// bytes, low byte first. An erasure takes its slots away from it, never summing the rest.
pub(in crate::vector) fn put_mean(
    changes: &mut ChangeSet,
    vector: VectorId,
    ivf: u32,
    total: &Total,
) -> Result<()> {
    let sum = total.1.iter().flat_map(|number| number.to_le_bytes());
    let value = total.0.to_le_bytes().into_iter().chain(sum);
    changes.put_vector(VectorRecord::Mean(vector, ivf), value.collect())
}

/// The total of an IVF's grouped members, read into memory that `held` is grown by first. A
/// record that is missing for a partition whose entry says it has one, of another length, or
/// with a number that is not finite, is damage.
pub(in crate::vector) fn total(
    read: &dyn Read,
    vector: VectorId,
    ivf: u32,
    dimension: usize,
    held: &mut Lease,
) -> Result<Total> {
    held.grow(8 * dimension as u64)?;
    let found = kept(read, VectorRecord::Mean(vector, ivf), |value| {
        let (count, sum) = value.split_first_chunk::<8>()?;
        let (sum, []) = sum.as_chunks::<8>() else {
            return None;
        };
        let sum: Vec<f64> = sum.iter().map(|n| f64::from_le_bytes(*n)).collect();
        (sum.len() == dimension && sum.iter().all(|n| n.is_finite()))
            .then(|| (u64::from_le_bytes(*count), sum))
    })?;
    let found = found.flatten();
    found.ok_or_else(|| read.damaged(Damage::PartitionMean))
}

/// The mean of an IVF's grouped members, held as four bytes a number.
pub(in crate::vector) fn mean(
    read: &dyn Read,
    vector: VectorId,
    ivf: u32,
    dimension: usize,
    held: &mut Lease,
) -> Result<Vec<f32>> {
    let (count, sum) = total(read, vector, ivf, dimension, held)?;
    held.shrink(4 * dimension as u64);
    Ok(super::calculation::centroids::mean(&sum, count))
}
