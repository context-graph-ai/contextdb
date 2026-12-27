//! Give free space back to disk, one step without waiting for readers.
use super::jobs::*;
use crate::{
    commit::{Guard, OpenStore},
    policy::background::WALKS_WITHOUT_SHRINKING,
    settings::{CompactionInterval, CompactionStart, CompactionStop, Setting, Values},
    store::Read,
    system::{locked, ordered},
    types::{Error, Result},
};
use std::{sync::atomic::Ordering::Relaxed, time::Duration};

/// A request belongs to the next run. Keep its answer across later runs.
#[derive(Default)]
pub(super) enum Vacuum {
    #[default]
    Idle,
    Asked,
    Running,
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
            Vacuum::Running => true,
            _ => false,
        };
        let now = open.clock.monotonic();
        let guard = open.acquire_commit_lock_for_job(step.priority)?;
        // Read under the lock: a view kept while others commit holds the pages they free.
        let settings = open.last_committed_state()?.view.settings()?;
        let next = compact(step, guard, now, &settings, asked)?;
        if matches!(next, JobState::Done)
            && !asked
            && let Some(at) = *locked(&state.last_sweep)
        {
            let passed = open.clock.monotonic().saturating_sub(at);
            let interval = number(&settings, CompactionInterval);
            let ms = interval.saturating_sub(passed.as_millis() as u64);
            if ms > 0 {
                return Ok(JobState::Waits(vec![WaitsFor::Interval { ms }]));
            }
        }
        Ok(next)
    }
}

fn number(settings: &Values, at: Setting) -> u64 {
    settings[at as usize].number().unwrap_or(at.default())
}

/// Whether pages freed now give the job nothing to do until its interval is over. They do after a
/// step that was refused for room, and in a full file.
pub(super) fn rests(open: &OpenStore, state: &JobState) -> bool {
    matches!(state.waits(), [WaitsFor::Interval { .. }])
        && open.store.refused_maintenance().retry.1 == 0
        && (open.store.recovery_state()).is_ok_and(|disk| !disk.is_full())
}

/// Nothing is worth moving now. What readers hold may be when they have gone.
fn at_rest(readers: bool) -> JobState {
    match readers {
        true => JobState::Waits(vec![WaitsFor::Readers]),
        false => JobState::Done,
    }
}

/// Takes one step of the pass. `Done` says that the pass rests until its interval is over.
fn compact(
    step: &mut StepContext<'_>,
    guard: Guard<'_>,
    now: Duration,
    settings: &Values,
    asked: bool,
) -> Result<JobState> {
    let (open, state) = (step.store, step.state);
    let ratio = |at| f64::from_bits(number(settings, at));
    let interval = number(settings, CompactionInterval);
    let mut window = locked(&state.last_sweep);
    let (free, total, freed, rested) = open.store.compaction_state()?;
    // A full file starts a pass at once, as one over its limit does.
    let disk = open.store.recovery_state()?;
    let forced = asked || disk.is_full();
    let unlimited = disk.limit == crate::types::Ceiling::Unlimited;
    // After each commit the newest view is read again, so it holds no page the commit let go.
    let drop_view = || ordered(&open.last_committed_state).view = None;
    let reclaim = || {
        open.store
            .commit_to_reclaim_freed_pages()
            .map(|()| drop_view())
    };
    let mark = open.store.compaction_mark()?;
    let (at, k, terminal) = open.store.refused_maintenance().retry;
    let (k, terminal) = if at == mark {
        (k, terminal)
    } else {
        (0, false)
    };
    if !asked && (terminal || forced && rested) {
        return Ok(at_rest(open.store.readers_hold()?));
    }
    // A live retry at the same mark goes on with the pass it was admitted to.
    let running = !forced && (k > 0 || open.store.compaction_position()?.is_some());
    if !running && !forced {
        // The first window starts at the first look, from nothing.
        let due = window.map_or(interval == 0, |at| {
            now.saturating_sub(at).as_millis() as u64 >= interval
        });
        if !due {
            if window.is_none() {
                (*window, _) = (Some(now), open.store.surplus());
            }
            return Ok(JobState::Done);
        }
        // The last commit freed more than its rows' pages, so as many that wait are of older
        // commits: a reader held them, and nothing was written after him.
        if open.store.reclaimable_pages()?.1 >= freed.max(1) {
            reclaim()?;
            return Ok(JobState::MoreToDo);
        }
        let surplus = open
            .store
            .surplus()
            .filter(|_| interval > 0)
            .unwrap_or(free + freed);
        *window = Some(now);
        if rested || (surplus as f64) < total as f64 * ratio(CompactionStart) {
            return Ok(at_rest(open.store.readers_hold()?));
        }
    }
    state.count(|c| c.compaction_free_ratio = Some(free as f64 / total.max(1) as f64));
    let _room = open
        .quota
        .lease(crate::store::COMPACTION_ROOM, "transaction")?;
    // Pages that go round without a shorter file are not worth moving: the pass ends here.
    let spent = matches!(*locked(&state.walks), Some((_, WALKS_WITHOUT_SHRINKING)));
    let stop = if spent {
        u64::MAX
    } else if running {
        (total as f64 * ratio(CompactionStop)).ceil() as u64
    } else {
        0
    };
    let (packed, selected, read) = open.store.compaction_step(stop, k);
    state.count(|c| {
        *c.compaction_pages_read.get_or_insert(0) += read;
        *c.compaction_pages_written.get_or_insert(0) += packed.as_ref().map_or(0, |p| p.written);
    });
    drop_view();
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
                    reclaim()?;
                    state.released.store(true, Relaxed);
                    return Ok(JobState::MoreToDo);
                }
                RefusalAction::Stop { terminal } => {
                    drop(guard);
                    let terminal = terminal || k == u32::MAX;
                    open.store
                        .remember(|refused| refused.retry = (mark, k.saturating_add(1), terminal));
                    // No page could be moved inside the file, which a step never lengthens. The
                    // next step tries a smaller move.
                    state.count(|c| c.compaction_disk_refused = Some(!readers && !unlimited));
                    let ms = open.interval.load(Relaxed);
                    return Ok(match readers || terminal {
                        true => at_rest(readers),
                        false if asked => JobState::MoreToDo,
                        false => JobState::Waits(vec![WaitsFor::Interval { ms }]),
                    });
                }
            }
        }
        packed => packed?,
    };
    if packed.ended {
        *locked(&state.walks) = None;
    } else if packed.walked {
        let after = open.store.recovery_state()?.used_bytes;
        let mut walks = locked(&state.walks);
        let (shortest, n) = walks.unwrap_or((disk.used_bytes, 0));
        *walks = Some(if after < shortest {
            (after, 0)
        } else {
            (shortest, n + 1)
        });
    }
    // Asked before the lock is given back: the next write's own snapshot is no reader.
    let readers = open.store.readers_hold()?;
    let retry = if spent {
        (open.store.compaction_mark()?, 0, true)
    } else {
        Default::default()
    };
    drop(guard);
    open.store.remember(|refused| refused.retry = retry);
    if packed.moved > 0 {
        state.released.store(false, Relaxed);
    }
    let more = step.go_on(Saved::Yes, packed.moved);
    state.count(|c| *c.compacted_pages.get_or_insert(0) += packed.moved);
    if packed.ended {
        (*window, _) = (Some(now), open.store.surplus());
    }
    Ok(match readers || packed.ended {
        true => at_rest(readers),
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
