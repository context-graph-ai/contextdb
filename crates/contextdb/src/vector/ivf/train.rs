//! The step that finds centroids, by rounds over a sample of the partition's vectors.

use super::build::{Build, Ground, HEAD, Phase, Step, input, put_build, stale};
use super::centroids;
use crate::types::Result;
use crate::vector::calculation::centroids::{
    DRAWN, Mean, ROUNDS, Round, SAMPLE_TO_A_CENTROID, first_centroids, sampled,
};

/// Walks only live slots, numbered consecutively, without holding their keys or bytes.
fn live_slots(ground: &Ground<'_>, each: &mut dyn FnMut(u64, &[u8]) -> Result<()>) -> Result<u64> {
    let build = &ground.build;
    let inside = build.from.map_or(0, |from| from.blocks);
    let mut written = build.upto - (build.slots - build.from.map_or(0, |from| from.slots));
    let mut live = 0;
    for place in 0..build.blocks() {
        input(ground, place, &mut |block| {
            for at in 0..block.len() {
                if !stale(ground, place, written + at as u64, &block.key(at))? {
                    each(live, block.quantized(at))?;
                    live += 1;
                }
            }
            if place >= inside {
                written += block.len() as u64;
            }
            Ok(())
        })?;
    }
    Ok(live)
}

/// Samples evenly over live ordinals, using the same liveness test as assignment.
fn sample(
    ground: &Ground<'_>,
    live: u64,
    each: &mut dyn FnMut(u64, &[u8]) -> Result<()>,
) -> Result<()> {
    let mut wanted = sampled(live, ground.build.groups).zip(0..).peekable();
    live_slots(ground, &mut |slot, bytes| {
        if let Some((_, at)) = wanted.next_if(|(wanted, _)| *wanted == slot) {
            each(at, bytes)?;
        }
        Ok(())
    })?;
    Ok(())
}

/// The step that finds centroids: one round over the sample. The first round of a build first
/// takes its centroids from the sample. After the last round the build gives slots their groups.
pub(super) fn train(ground: &Ground<'_>, step: &mut Step, round: u32) -> Result<()> {
    let (build, dimension) = (&ground.build, ground.dimension);
    let (groups, held) = (build.groups, &mut step.held);
    let live = live_slots(ground, &mut |_, _| Ok(()))?;
    held.grow(HEAD as u64 + 8 * u64::from(groups))?;
    let mut centroids = if round == 0 {
        let sample_of = live.min(SAMPLE_TO_A_CENTROID * u64::from(groups));
        let seeds = sample_of.min(u64::from(groups)) as u32;
        held.grow((4 * dimension as u64 + 8 + DRAWN) * u64::from(groups))?;
        let first = first_centroids(sample_of, seeds);
        held.shrink(DRAWN * u64::from(groups));
        let mut first = first.into_iter().peekable();
        let mut centroids = Vec::with_capacity(dimension * groups as usize);
        sample(ground, live, &mut |at, slot| {
            // The vector a slot keeps is the mean of that slot alone.
            if first.next_if_eq(&at).is_some() {
                let mut centroid = Mean::new(dimension, held)?;
                centroid.take(slot);
                held.grow(4 * dimension as u64)?;
                centroids.extend(centroid.finish());
                held.shrink(12 * dimension as u64);
            }
            Ok(())
        })?;
        centroids.resize(dimension * groups as usize, 0.0);
        for group in seeds..groups {
            centroids.copy_within(..dimension, group as usize * dimension);
        }
        centroids
    } else {
        let (read, vector) = (ground.read, ground.column.id);
        centroids(read, vector, build.number, groups, dimension, held)?
    };
    let mut sums = Round::new(groups, dimension, held)?;
    sample(ground, live, &mut |_, slot| {
        sums.take(&centroids, slot);
        Ok(())
    })?;
    sums.finish(&mut centroids);
    step.centroids = centroids;
    let phase = match round + 1 {
        ROUNDS => Phase::Assign { next: 0 },
        round => Phase::Train { round },
    };
    put_build(
        ground,
        step,
        Build {
            phase,
            ..build.clone()
        },
    );
    Ok(())
}
