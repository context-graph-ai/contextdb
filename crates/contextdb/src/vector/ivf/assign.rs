//! The step that gives each vector the group whose centroid is nearest.

use super::build::{Ground, HEAD, Phase, STEP_COMPARISONS, Step, input, put_build, stale};
use super::{Ivf, Place};
use crate::store::VectorRecord;
use crate::types::{Damage, Result};
use crate::vector::calculation::block::MAX_SLOTS;
use crate::vector::calculation::centroids::{groups_for, nearest_among};

/// The step that gives the slots of the next blocks their groups: whole blocks while their
/// slots times the build's groups come to at most `STEP_COMPARISONS`, and one block at least.
/// A block's groups are one record, two bytes a slot, `0xFFFF` for a stale slot. After the
/// last block the build writes, from the first place.
///
/// A slot goes to the group whose centroid is nearest; a build of one group reads no centroid.
/// A build with stale slots first looks up when the row of the slot's key last left a slot,
/// and the slot is stale when it was written before then: a slot of the IVF the build
/// reads, all written before that IVF's `upto`, when the row left at that count or
/// later; an ungrouped slot when its own place among the slots ever written is below the count.
///
/// The step's lease is grown first by the build's record and its copy, the centroids,
/// and two bytes for each slot of a block.
pub(super) fn assign(ground: &Ground<'_>, step: &mut Step, next: u32) -> Result<()> {
    let (build, read, dimension) = (&ground.build, ground.read, ground.dimension);
    let (vector, groups, held) = (ground.column.id, build.groups, &mut step.held);
    held.grow(HEAD as u64 + 8 * u64::from(groups))?;
    let mut after = build.clone();
    let mut centroids = Vec::new();
    if groups > 1 {
        centroids = super::centroids(read, vector, build.number, groups, dimension, held)?;
    }
    let starts = if build.reusing {
        Ivf::read(read, vector, build.from.expect("kept IVF"), held)?.starts
    } else {
        Vec::new()
    };
    let from = build.from.map(|from| (from.blocks, from.slots, from.upto));
    let (inside, grouped, _) = from.unwrap_or_default();
    // The place of the next ungrouped slot among the slots ever written. The build's ungrouped
    // slots are the last before its `upto`, and the records of the ungrouped blocks whose slots
    // have their groups say how many came before this step's.
    let mut written = build.upto - (build.slots - grouped);
    if build.stale {
        let given = VectorRecord::Assigned(vector, build.number, inside);
        read.vectors(given, &mut |record, given| {
            let earlier = matches!(record, VectorRecord::Assigned(column, number, place)
                if (column, number) == (vector, build.number) && place < next);
            if earlier && (given.len() % 2 != 0 || given.len() as u64 / 2 > MAX_SLOTS) {
                return Err(read.damaged(Damage::BuildGroups));
            }
            written += u64::from(earlier) * given.len() as u64 / 2;
            Ok(earlier)
        })?;
    }
    let (mut place, mut taken) = (next, 0);
    while place < build.blocks() {
        let more = input(ground, place, &mut |block| {
            let slots = block.len() as u64;
            if taken > 0 && (taken + slots) * u64::from(groups) > STEP_COMPARISONS {
                return Ok(false);
            }
            held.grow(2 * slots)?;
            let mut given = Vec::with_capacity(2 * block.len());
            for at in 0..block.len() {
                let stale = stale(ground, place, written + at as u64, &block.key(at))?;
                let here = Place {
                    block: place,
                    slot: at as u32,
                };
                let group = match (stale, groups) {
                    (true, _) => u16::MAX,
                    (false, _) if build.reusing && place < inside => {
                        (starts[..groups as usize].partition_point(|start| *start <= here) - 1)
                            as u16
                    }
                    (false, 1) => 0,
                    (false, _) => {
                        let live = |group: usize| starts[group] != starts[group + 1];
                        let eligible = build.reusing.then_some(&live as &dyn Fn(usize) -> bool);
                        let fine = (0..centroids.len() / dimension)
                            .filter(|at| eligible.is_none_or(|e| e(*at)));
                        step.compared += fine.count() as u64;
                        nearest_among(&centroids, dimension, block.quantized(at), eligible).0 as u16
                    }
                };
                if !stale {
                    let count = &mut after.counts[usize::from(group)];
                    *count = count
                        .checked_add(1)
                        .ok_or_else(|| read.damaged(Damage::BuildGroups))?;
                    after.outside += u64::from(place >= inside);
                }
                given.extend(group.to_le_bytes());
            }
            let record = VectorRecord::Assigned(vector, build.number, place);
            step.puts.push((record, given));
            written += if place < inside { 0 } else { slots };
            taken += slots;
            Ok(true)
        })?;
        if !more {
            break;
        }
        place += 1;
    }
    after.phase = Phase::Assign { next: place };
    if place == build.blocks() {
        after.phase = Phase::WriteGroups { group: 0 };
        after.starts = vec![Place::default()];
        if build.reusing && ground.partition.assigned + after.outside >= u64::from(groups).pow(2) {
            held.grow((place as u64 + u64::from(groups)) * size_of::<VectorRecord<'_>>() as u64)?;
            step.puts.clear();
            step.removes.extend(
                build
                    .written(vector, ground.partition.number, dimension)
                    .skip(1),
            );
            after.groups = groups_for(build.slots);
            held.grow(4 * u64::from(after.groups))?;
            after.counts = vec![0; after.groups as usize];
            after.starts.clear();
            after.reusing = false;
            after.outside = 0;
            after.phase = Phase::Train { round: 0 };
        }
    }
    put_build(ground, step, after);
    Ok(())
}
