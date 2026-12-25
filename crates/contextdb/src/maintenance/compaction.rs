//! Give free space back to disk, one step without waiting for readers.
use super::jobs::*;
use crate::{
    settings::{CompactionInterval, CompactionStart, CompactionStop, Setting},
    store::Read,
    system::{locked, ordered},
    types::{Error, Result, TxId},
};
use std::sync::atomic::Ordering::Relaxed;

// A walk may free pages only later walks can use. Bound the wait under continuous writes.
const WALKS_WITHOUT_SHRINKING: u32 = 32;

/// A request belongs to the next run. Keep its answer across later runs.
#[derive(Default)]
pub(super) enum Vacuum {
    #[default]
    Idle,
    Asked,
    Running {
        walk: Option<(u64, TxId, u32)>,
    },
    Answer(JobState),
}

impl super::State {
    pub(super) fn vacuum_requested(&self) -> bool {
        !matches!(*locked(&self.vacuum), Vacuum::Idle)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Compaction;

impl EngineJob for Compaction {
    fn run_step(&self, step: &mut StepContext<'_>) -> Result<JobState> {
        let (open, state) = (step.store, step.state);
        let asked = match *locked(&state.vacuum) {
            Vacuum::Asked => return Ok(JobState::Done),
            Vacuum::Running { .. } => true,
            _ => false,
        };
        let next = compact(step, asked)?;
        if matches!(next, JobState::Done)
            && !asked
            && let Some(at) = *locked(&state.last_sweep)
            && let Ok((view, _)) = open.newest()
            && let Ok(interval) = view.setting(CompactionInterval as usize)
        {
            let delay = interval.number().unwrap_or(CompactionInterval.default());
            let ms = delay.saturating_sub(
                open.clock
                    .now()
                    .duration_since(at)
                    .unwrap_or_default()
                    .as_millis() as u64,
            );
            if ms > 0 {
                return Ok(JobState::Waits(vec![WaitsFor::Interval { ms }]));
            }
        }
        Ok(next)
    }
}

/// Takes one step of the pass. `Done` says that the pass rests until its interval is over.
fn compact(step: &mut StepContext<'_>, asked: bool) -> Result<JobState> {
    let (open, state) = (step.store, step.state);
    let (view, _) = open.newest()?;
    let settings = view.settings()?;
    let at = |at: Setting| settings[at as usize].number().unwrap_or(at.default());
    let (ratio, interval) = (|s| f64::from_bits(at(s)), at(CompactionInterval));
    drop(view);
    let now = open.clock.now();
    let held = open.turn_for_job()?;
    let mut window = locked(&state.last_sweep);
    let (free, total, freed, rested) = open.store.compaction_state()?;
    // A file with no page of room left starts a pass at once, as one over its limit does.
    let disk = open.store.recovery_state()?;
    let left = (disk.limit.bytes()).map(|limit| limit.saturating_sub(disk.used_bytes));
    let forced = asked || left.is_some_and(|left| left < 4096);
    // With no disk limit a refused step met only the tidy-up's own rule that it never lengthens
    // the file, which is no disk refusal and owes no smaller move.
    let unlimited = disk.limit == crate::types::Ceiling::Unlimited;
    let refused = |readers: bool| match readers {
        true => JobState::Waits(vec![WaitsFor::Readers]),
        false if unlimited => JobState::Done,
        false => JobState::Waits(vec![WaitsFor::DiskLimit]),
    };
    let mark = open.store.compaction_mark()?;
    let (at, k, terminal) = open.store.space().retry;
    let (k, terminal) = if at == mark {
        (k, terminal)
    } else {
        (0, false)
    };
    if !asked && (terminal || forced && rested) {
        return Ok(if terminal {
            refused(open.store.readers_hold()?)
        } else {
            JobState::Done
        });
    }
    // A live retry at the same mark goes on with the pass it was admitted to.
    let running = !forced && (k > 0 || open.store.compaction_position()?.is_some());
    if !running && !forced {
        // The first window starts at the first look, from nothing.
        let due = window.map_or(interval == 0, |at| {
            now.duration_since(at).is_err()
                || now
                    .duration_since(at)
                    .is_ok_and(|d| d.as_millis() as u64 >= interval)
        });
        if !due {
            if window.is_none() {
                (*window, _) = (Some(now), open.store.surplus());
            }
            return Ok(JobState::Done);
        }
        let surplus = open
            .store
            .surplus()
            .filter(|_| interval > 0)
            .unwrap_or(free + freed);
        *window = Some(now);
        if rested || (surplus as f64) < total as f64 * ratio(CompactionStart) {
            return Ok(JobState::Done);
        }
    }
    state.count(|c| c.compaction_free_ratio = Some(free as f64 / total.max(1) as f64));
    let _room = open
        .quota
        .lease(crate::store::COMPACTION_ROOM, "transaction")?;
    let stop = if running {
        (total as f64 * ratio(CompactionStop)).ceil() as u64
    } else {
        0
    };
    let (packed, selected, read) = open.store.compaction_step(stop, k);
    state.count(|c| {
        *c.compaction_pages_read.get_or_insert(0) += read;
        *c.compaction_pages_written.get_or_insert(0) += packed.as_ref().map_or(0, |p| p.written);
    });
    // The newest view is read again, so it holds no page the step let go.
    let commit = {
        let mut newest = ordered(&open.newest);
        newest.view = None;
        newest.commit
    };
    let packed = match packed {
        Err(Error::DiskLimitExceeded { .. } | Error::DiskFull { .. }) => {
            let readers = open.store.readers_hold()?;
            let seen = OutOfSpace {
                unlimited,
                selected,
                freed_pages_wait: freed > 0,
                reclaimed: state.released.load(Relaxed),
                readers,
            };
            match compaction_refusal_action(seen) {
                RefusalAction::ReclaimFreedPages => {
                    open.store.commit_to_reclaim_freed_pages()?;
                    state.released.store(true, Relaxed);
                    return Ok(JobState::MoreToDo);
                }
                RefusalAction::Stop { terminal } => {
                    drop(held);
                    let terminal = terminal || k == u32::MAX;
                    open.store
                        .remember(|space| space.retry = (mark, k.saturating_add(1), terminal));
                    return Ok(match asked && !readers {
                        true if terminal => JobState::Done,
                        true => JobState::MoreToDo,
                        false => refused(readers),
                    });
                }
            }
        }
        packed => packed?,
    };
    let mut ended = packed.ended;
    if asked && let Vacuum::Running { walk } = &mut *locked(&state.vacuum) {
        let (bytes, at, walks) = walk.get_or_insert((disk.used_bytes, commit, 0));
        if packed.walked {
            let after = open.store.recovery_state()?.used_bytes;
            if after < *bytes {
                *walk = Some((after, commit, 0));
            } else {
                // Compaction itself never advances the store's commit number.
                *walks += 1;
                ended |= commit != *at && *walks >= WALKS_WITHOUT_SHRINKING;
            }
        }
    }
    // Asked before the turn is given back: the next write's own snapshot is no reader.
    let readers = open.store.readers_hold()?;
    drop(held);
    open.store
        .remember(|space| space.retry = Default::default());
    if packed.moved > 0 {
        state.released.store(false, Relaxed);
    }
    let more = step.go_on(Saved::Yes, packed.moved);
    state.count(|c| *c.compacted_pages.get_or_insert(0) += packed.moved);
    if ended {
        (*window, _) = (Some(now), open.store.surplus());
    }
    Ok(match readers {
        true => JobState::Waits(vec![WaitsFor::Readers]),
        false if ended => JobState::Done,
        false => more,
    })
}

/// What the store looked like when a compaction step ran out of space.
struct OutOfSpace {
    unlimited: bool,
    /// The step had chosen a page to move.
    selected: bool,
    /// The last commit freed pages that are not reusable yet.
    freed_pages_wait: bool,
    /// A commit of nothing already ran since a step last moved a page.
    reclaimed: bool,
    /// A reader holds back freed pages.
    readers: bool,
}

/// What `compact` does about a step that ran out of space.
#[derive(Debug, PartialEq, Eq)]
enum RefusalAction {
    /// With no disk limit, commit nothing once so the pages the last commit freed become
    /// reusable, and run the pass on.
    ReclaimFreedPages,
    /// Stop the pass; a terminal stop is not retried unasked while the mark stands.
    Stop { terminal: bool },
}

fn compaction_refusal_action(seen: OutOfSpace) -> RefusalAction {
    let reclaim = seen.unlimited && seen.selected && seen.freed_pages_wait;
    if reclaim && !seen.reclaimed && !seen.readers {
        return RefusalAction::ReclaimFreedPages;
    }
    let terminal = !seen.selected || seen.unlimited && !seen.readers;
    RefusalAction::Stop { terminal }
}
