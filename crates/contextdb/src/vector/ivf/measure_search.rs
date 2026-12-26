//! The two steps that ask a new IVF questions: how many groups a search must read, and how wide
//! the estimate of a binary code is to be taken.

use super::build::{
    Ground, MEASURED, Phase, STEP_COMPARISONS, Step, copy, grouped, ivf_of, put_build,
};
use super::grouped_blocks::with_block;
use super::{Place, mean, nearest};
use crate::store::{VectorId, VectorRecord};
use crate::types::{Damage, Result};
use crate::vector::calculation::binary_code::WIDEST;
use crate::vector::calculation::centroids;
use crate::vector::search::{gap_needed, kept_by_width};

/// Makes question `number` of a build over `slots` slots in `query`, from the vectors that
/// slots of the new IVF keep (scale times codes), brought to length one. An even
/// question is the middle of two: the slot at `number * slots / M`, with `M` the lesser of
/// `MEASURED` and `slots`, and the one half the IVF and half a question's step (one slot at
/// least) further on, added, so that no two questions are the middle of one pair. An odd
/// question is the first of those alone, a stored vector, whose nearest slot is itself: a
/// search asks both kinds. A slot is found from the running sum of the groups' counts and the
/// place where its group begins; no row is read.
fn question(
    ground: &Ground<'_>,
    vector: VectorId,
    slots: u64,
    number: u32,
    query: &mut Vec<f32>,
) -> Result<()> {
    let build = &ground.build;
    let mut sum = vec![0.0; ground.dimension];
    query.clear();
    query.resize(ground.dimension, 0.0);
    let first = u64::from(number) * slots / slots.min(u64::from(MEASURED));
    let taken = 2 - number as usize % 2;
    let second = (first + slots / 2 + (slots / u64::from(2 * MEASURED)).max(1)) % slots;
    for mut ordinal in [first, second].into_iter().take(taken) {
        let mut group = 0;
        while ordinal >= u64::from(build.counts[group]) {
            ordinal -= u64::from(build.counts[group]);
            group += 1;
        }
        let Place { mut block, slot } = build.starts[group];
        let end = build.starts[group + 1];
        let mut at = Some(u64::from(slot) + ordinal);
        while let Some(place) = at {
            if block >= end.blocks() {
                return Err(ground.read.damaged(Damage::BuildSlots));
            }
            let record = VectorRecord::Block(vector, build.number, block);
            with_block(ground.read, record, ground.dimension, &mut |data| {
                at = place.checked_sub(data.len() as u64);
                if at.is_none() {
                    if block == end.block && place >= u64::from(end.slot) {
                        return Err(ground.read.damaged(Damage::BuildSlots));
                    }
                    centroids::add(&mut sum, data.quantized(place as usize));
                }
                Ok(())
            })?;
            block += 1;
        }
    }
    centroids::normalize(&sum, query);
    Ok(())
}

/// The step that asks the new IVF the next of its questions (`build::MEASURED`) and
/// keeps the largest gap any of them needed for its ten nearest: how far the centroid of the
/// furthest group holding one of them falls short of the best centroid's product; and, in the
/// same pass, at each likeness level the most groups any of them needed (`Build::reach`).
pub(super) fn gap(
    ground: &Ground<'_>,
    step: &mut Step,
    [mut done, mut most]: [u32; 2],
) -> Result<()> {
    let (read, vector, dimension) = (ground.read, step.work.vector, ground.dimension);
    let mut build = copy(ground, step)?;
    let grouped = grouped(&build);
    let ivf = ivf_of(&build, step, (0, 1, 0))?;
    step.held.grow(12 * dimension as u64)?;
    let mut query = Vec::with_capacity(dimension);
    let questions = grouped.slots.min(u64::from(MEASURED));
    let fitting = (STEP_COMPARISONS / grouped.slots).max(1);
    let until = (u64::from(done) + fitting).min(questions) as u32;
    while done < until {
        question(ground, vector, grouped.slots, done, &mut query)?;
        let taken = step.held.bytes();
        step.held.grow(80)?;
        let held = &mut step.held;
        let reach = &mut build.reach;
        let (gap, places) = gap_needed(read, vector, grouped, &ivf, &query, held, reach)?;
        most = most.max(gap);
        build.tens.extend(places);
        step.held.shrink(step.held.bytes() - taken);
        done += 1;
    }
    build.phase = if u64::from(done) < questions {
        Phase::MeasureGap { done, most }
    } else {
        Phase::MeasureWidth {
            gap: most,
            probes: 1,
            done: 0,
            asked: 0,
            kept: [0; 15],
        }
    };
    put_build(ground, step, build);
    Ok(())
}

/// The step that asks the next of the same questions again, of the groups inside the gap alone,
/// keeps the most groups any of them had inside, and counts for each width how many of the
/// question's ten the binary codes kept: both the binary code a slot has from its group's centroid
/// and the one an ungrouped block would keep of it, from the partition's mean, so that the one
/// width serves a search of the IVF and of its ungrouped blocks. When the last is asked, the width
/// is the least that kept 99 in 100 of all the neighbours asked for, and 0 when none did.
pub(super) fn width(ground: &Ground<'_>, step: &mut Step, at: ([u32; 4], [u32; 15])) -> Result<()> {
    let ([gap, mut probes, mut done, mut asked], mut keeps) = at;
    let (read, vector, dimension) = (ground.read, step.work.vector, ground.dimension);
    let build = copy(ground, step)?;
    let grouped = grouped(&build);
    let ivf = ivf_of(&build, step, (gap, 1, 0))?;
    step.held.grow(12 * dimension as u64)?;
    let mut query = Vec::with_capacity(dimension);
    let mean = mean(read, vector, build.number, dimension, &mut step.held)?;
    let questions = grouped.slots.min(u64::from(MEASURED)) as u32;
    let each = build.tens.len() / questions as usize;
    let (first, mut estimated) = (done, 0);
    while done < questions {
        question(ground, vector, grouped.slots, done, &mut query)?;
        // The binary codes the question has estimated: the slots of the groups inside the gap.
        let taken = step.held.bytes();
        let inside: u64 = {
            let mut groups = nearest(read, vector, grouped, &query, &mut step.held, None)?;
            groups.retain(|(group, _)| ivf.nonempty(*group));
            let short = |product: f32| f64::from(groups[0].1 - product) * 10_000.0;
            let inside = groups
                .iter()
                .take_while(|(_, product)| short(*product) <= f64::from(gap));
            inside
                .map(|(group, _)| u64::from(build.counts[*group as usize]))
                .sum()
        };
        step.held.shrink(step.held.bytes() - taken);
        if done > first && estimated + inside > STEP_COMPARISONS {
            break;
        }
        estimated += inside;
        let wanted = &build.tens[done as usize * each..][..each];
        let held = &mut step.held;
        let both = (query.as_slice(), mean.as_slice());
        let (more, inside) = kept_by_width(read, vector, grouped, &ivf, both, wanted, held)?;
        step.held.shrink(step.held.bytes() - taken);
        asked += each as u32;
        keeps
            .iter_mut()
            .zip(more)
            .for_each(|(kept, more)| *kept += more);
        probes = probes.max(inside);
        done += 1;
    }
    let mut build = build;
    build.phase = if done < questions {
        Phase::MeasureWidth {
            gap,
            probes,
            done,
            asked,
            kept: keeps,
        }
    } else {
        let enough =
            |width: &u8| u64::from(keeps[usize::from(*width) - 2]) * 100 >= u64::from(asked) * 99;
        let width = (2..=WIDEST).find(enough).unwrap_or(0);
        Phase::PutInForce { gap, probes, width }
    };
    put_build(ground, step, build);
    Ok(())
}
