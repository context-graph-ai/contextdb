//! The one finite maintenance cycle: advance each listed build once, remove what is due in
//! batches, then seal partial tails for caller or timer cycles and step the tidy-up. Every step uses the one commit function; no lock is
//! held between steps or while build arithmetic runs. Worker ownership lives in `database`
//! and thread creation and waiting live in `system`.

mod deliver;
mod remove;
mod verify;

pub use crate::types::{
    ContentSize, Maintenance, MaintenanceReport, VectorMaintenanceReport, VerifyReport, WaitingOn,
};
pub(crate) use deliver::{deliver, skip_event};
pub(crate) use verify::verify;

use crate::settings::{CompactionInterval, CompactionStart, CompactionStop, Setting};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

use crate::commit::CommitKind::{Bookkeeping, Engine, Refusals, ScheduleDue};
use crate::commit::{Open, Work, set_firing};
use crate::sql::ast::NamedDeclaration;
use crate::store::{Read, VectorNumber};
use crate::system::locked;
use crate::types::event::{Change, Commit};
use crate::types::{Error, Kind, Result, ScheduleKind};
use crate::vector;

pub(crate) type Expiry = std::collections::BTreeMap<crate::store::IndexId, crate::store::Key>;

/// What maintenance keeps between the cycles of one open store.
#[derive(Default)]
pub(crate) struct State {
    /// When the tidy-up's window began, the commit and file length a pass that moved nothing
    /// ended at, and whether the pass under way has moved a page.
    pub(crate) last_sweep: Mutex<Option<std::time::SystemTime>>,
    removal: Mutex<remove::Sweep>,
    pub(crate) expiry: Mutex<Expiry>,
    /// Whether, with no disk limit, a commit of nothing was made for a refused step and no step
    /// has moved a page since: one per pass end, and one more after each open.
    pub(crate) released: AtomicBool,
}

/// The most vectors one cycle seals.
pub(crate) const SEAL_ROWS: usize = 4096;

/// The single finite cycle, with no commit lock held between its bounded steps. Its report is
/// kept as far as it went however it ends, a panic included, and every end wakes the waiters.
pub(crate) fn cycle(
    open: &std::sync::Arc<Open>,
    state: &State,
    partial: bool,
) -> Result<(MaintenanceReport, bool)> {
    let mut report = MaintenanceReport::default();
    let result = catch_unwind(AssertUnwindSafe(|| {
        let length = || {
            open.store
                .recovery_state()
                .ok()
                .map(|state| state.used_bytes)
        };
        let before = length();
        let result = stages(open, state, partial, &mut report);
        report.reclaimed_bytes = before.zip(length()).map(|(was, is)| was.saturating_sub(is));
        result
    }));
    let result = result
        .unwrap_or_else(|panic| Err(crate::system::panicked(&*panic)))
        .and_then(|(again, schedule_failure)| {
            // A delivery held by another pass, a PURGE or a seek is work left, though this cycle
            // does not wait for it.
            let busy = report.work_remaining == Some(true);
            report.work_remaining = Some(again || busy || report.compaction_waiting_on.is_some());
            schedule_failure.map_or(Ok(again), Err)
        });
    if let Err(error) = &result {
        // A failure a step named in full is kept.
        report.failure.get_or_insert_with(|| error.to_string());
    }
    publish(open, report.clone());
    result.map(|again| (report, again))
}

/// Keeps `report` as the last cycle's and wakes the writers that wait on maintenance.
pub(crate) fn publish(open: &Open, report: MaintenanceReport) {
    *locked(&open.last_cycle) = Some(report);
    open.signal.progress();
}

/// One step of the free-page recovery a crash left owed, recorded in `report`: the pages left
/// to it, or `None` when none was owed. Until it ends no tidy-up step runs.
pub(crate) fn recover(open: &Open, report: &mut MaintenanceReport) -> Result<Option<u64>> {
    let recovery = if open.store.recovery_state()?.finding.is_some() {
        let held = crate::commit::Turn::take(open)?;
        let result = open.store.recovery_step(4096);
        drop(held);
        Some(result?)
    } else {
        None
    };
    report.recovery_pages_remaining = Some(recovery.unwrap_or(0));
    report.recovery_advanced = Some(recovery.is_some());
    Ok(recovery)
}

fn stages(
    open: &std::sync::Arc<Open>,
    state: &State,
    partial: bool,
    report: &mut MaintenanceReport,
) -> Result<(bool, Option<Error>)> {
    let recovery = recover(open, report)?;
    // A cancel returns the interruption from the stage it reaches.
    let begun = open.cancels(0);
    let check = || match open.cancels(0) == begun {
        true => Ok(()),
        false => Err(Error::QueryCanceled {
            statement_timeout: false,
        }),
    };
    let delivery = deliver(open, report)?;
    let mut changed = delivery.progressed;
    let schedules = run_schedules(open, &mut changed);
    // Rows removed in this cycle are gone before its vector steps, which build for what stays.
    let more_removal = remove::run(open, state, report, &check)?;
    changed |= report.removed_records.unwrap_or(0) > 0 || report.removal_advanced == Some(true);
    let more_delivery = delivery.has_more_deliveries(open)?.unwrap_or_else(|| {
        report.work_remaining = Some(true);
        false
    });
    let delivery_deferred = delivery.deferred;
    drop(delivery);
    {
        let turn = open.turn()?;
        let before = open.newest()?.0.commit();
        open.delete_old_events_over_cap(&turn, None)?;
        changed |= open.newest()?.0.commit() != before;
    }
    let more_denials = open.access_denials.save_each(&mut |principal, counts| {
        let mut staged = open.turn()?.begin()?;
        let changes = staged.work().changes;
        // The commit summary supplies the time of every refusal saved with it.
        let commit = Commit::new(changes.commit_number(), 0, principal, None);
        let result = counts.iter().try_for_each(|denial| {
            let change = Change::AccessDenied {
                target: &denial.target,
                rule: denial.rule,
                count: denial.count,
            };
            changes.put_event(commit, change).map(drop)
        });
        let (staged, ()) = staged.finish_staging(result).map_err(|r| r.into_error())?;
        staged.commit(Refusals { principal })?;
        changed = true;
        Ok(())
    })?;
    let (view, catalog) = open.newest()?;
    let mut listed = open.quota.lease(0, "maintenance")?;
    let totals = locked(&open.live).clone();
    let work = vector::unindexed_work(&view, &catalog, &mut listed, &totals)?;
    drop((view, catalog));
    let mut done = 0;
    // Partitions whose step was refused for disk room, each stamped in a writer turn at the
    // committed state the refused attempt began from, and not if a commit came between, with
    // whether the disk was full; the cycle goes on to the others.
    let mut full = Vec::new();
    let mut stamp = |base, work: &vector::Work, refused: &Error| {
        let disk = matches!(refused, Error::DiskFull { .. });
        let _turn = open.turn()?;
        let (view, catalog) = open.newest()?;
        let work = (work.vector, work.number, Some(&work.tuple));
        let at = match view.commit() == base {
            true => vector::stamp(&view, &catalog, work, &mut listed)?,
            false => None,
        };
        Ok::<_, Error>(at.map(|at| (work.0, work.1, at, disk)))
    };
    if recovery.is_none() {
        for item in work.iter() {
            check()?;
            let (view, catalog) = open.newest()?;
            let vectors = locked(&open.live).live(item.vector);
            let step = vector::prepare(item, &view, &catalog, &open.quota, vectors);
            drop((view, catalog));
            let mut staged = open.turn()?.begin()?;
            let step = step.and_then(|step| match step {
                Some(step) => {
                    locked(&open.work).vectors_compared += step.compared;
                    let vectors = locked(&open.live).live(item.vector);
                    vector::stage_step(step, staged.work().changes, vectors)
                }
                None => Ok(0),
            });
            let staged_rows = match step {
                Ok(rows) => rows,
                Err(Error::MemoryLimitExceeded {
                    requested_bytes, ..
                }) => {
                    staged.again()?;
                    let s = staged.work();
                    vector::stage_refusal(
                        item,
                        requested_bytes,
                        s.changes,
                        s.catalog,
                        &mut open.quota.lease(0, "maintenance")?,
                    )?;
                    0
                }
                Err(other) => return Err(other),
            };
            let (staging, base) = (!staged.changes.is_empty(), staged.changes.first().commit());
            match staged.commit(Bookkeeping) {
                Err(e @ (Error::DiskLimitExceeded { .. } | Error::DiskFull { .. })) => {
                    full.extend(stamp(base, item, &e)?)
                }
                result => {
                    result?;
                    done += staged_rows;
                    changed |= staging;
                }
            }
        }
    }
    check()?;
    let mut more_compaction = false;
    if recovery.is_none() {
        // A seal refused for room is tried again for its first partition alone, which is the
        // one refused if that is too; the others are left pending.
        if partial {
            let mut alone = false;
            loop {
                let mut staged = open.turn()?.begin()?;
                let (quota, rows, s) = (&open.quota, SEAL_ROWS, staged.work());
                let (sealed, first) = match alone {
                    true => vector::sealing(s.changes, s.catalog, quota, rows, true)?,
                    false => (vector::seal(s.changes, s.catalog, quota, rows)?, None),
                };
                let staging = !staged.changes.is_empty();
                let base = staged.changes.first().commit();
                match staged.commit(Bookkeeping) {
                    Err(Error::DiskLimitExceeded { .. } | Error::DiskFull { .. }) if !alone => {
                        alone = true;
                        continue;
                    }
                    Err(e @ (Error::DiskLimitExceeded { .. } | Error::DiskFull { .. })) => full
                        .extend(
                            first
                                .map(|first| stamp(base, &first, &e))
                                .transpose()?
                                .flatten(),
                        ),
                    result => {
                        result?;
                        done += sealed;
                        changed |= staging;
                    }
                }
                break;
            }
        }
        stalls(open, full, &mut listed)?;
        check()?;
        more_compaction = compact(open, state, false, report)?;
        changed |= more_compaction;
    }
    let (view, catalog) = open.newest()?;
    let mut remaining = view.vector_number(VectorNumber::Pending)?;
    let (mut partitions, mut stalled) = (0, 0);
    for item in &work {
        let (vectors, waiting, blocked) = vector::progress(
            item,
            &view,
            &catalog,
            &mut listed,
            locked(&open.live).live(item.vector),
        )?;
        remaining = remaining.checked_add(vectors).ok_or_else(|| {
            view.damaged("maintenance vectors remaining exceed their largest count")
        })?;
        partitions += waiting;
        stalled += blocked;
    }
    let runnable = partitions > stalled
        || (partial && remaining > 0)
        || more_removal == remove::Remaining::Owed;
    report.vector = VectorMaintenanceReport {
        maintenance_vectors_done: Some(done),
        maintenance_vectors_remaining: Some(remaining),
        remaining_partitions: Some(partitions),
        stalled_partitions: Some(stalled),
    };
    deliver::defer(open, report.deferred.get_or_insert(0), delivery_deferred)?;
    // Recovery leaves vector work and compaction for the following cycle, even
    // when this step classified the final page. Deliveries ready now and unfinished removal
    // sweeps can go on even when this cycle removed nothing.
    let again = recovery.is_some()
        || more_delivery
        || more_denials
        || more_removal == remove::Remaining::Ready
        || changed && (runnable || more_compaction);
    Ok((again, schedules.err()))
}

/// Keeps in the folder's `space` file the partitions refused for room, each with the stamp of
/// its committed state when it was refused, and drops those whose state has changed since.
fn stalls(
    open: &Open,
    full: Vec<(crate::store::VectorId, u32, u64, bool)>,
    held: &mut crate::memory::Lease,
) -> Result<()> {
    let kept = open.store.space().full;
    if kept.is_empty() && full.is_empty() {
        open.store.remember(|_| {});
        return Ok(());
    }
    let (view, catalog) = open.newest()?;
    let mut stamped = Vec::new();
    let again = |v, n| full.iter().any(|w| w.0 == v && w.1 == n);
    for (vector, number, at, disk) in kept {
        let now = vector::stamp(&view, &catalog, (vector, number, None), held)?;
        if now == Some(at) && !again(vector, number) {
            stamped.push((vector, number, at, disk));
        }
    }
    stamped.extend(full);
    open.store.remember(|space| space.full = stamped);
    Ok(())
}

/// One step of the tidy-up when one is due, recorded in `report`; true while a pass goes on.
/// A pass starts at the end of a window of `MIN_INTERVAL` when the fewest free pages a commit
/// of the window left itself are at least `START_RATIO` of the file, and runs a step a cycle
/// until free pages fall below `STOP_RATIO`, which ends it; `asked`, or a file at its disk limit,
/// takes a step whatever the share. After a pass that moved nothing, none starts again until a
/// commit releases a page that can open a lower place, as the store records across a reopen.
/// A step refused for room that had chosen a page owes the next poll's attempt the next page
/// alone, kept in the folder's `space` file under the release mark; one that had chosen none is
/// not retried unasked while the mark stands. With no disk limit, the pages the last commit freed
/// become reusable only after another commit, so a step that runs out of space while such pages
/// wait is followed once by a commit of nothing; another such commit waits until a step moves a
/// page.
pub(crate) fn compact(
    open: &Open,
    state: &State,
    asked: bool,
    report: &mut MaintenanceReport,
) -> Result<bool> {
    let (view, _) = open.newest()?;
    let settings = view.settings()?;
    let at = |at: Setting| settings[at as usize].number().unwrap_or(at.default());
    let (ratio, interval) = (|s| f64::from_bits(at(s)), at(CompactionInterval));
    drop(view);
    (report.compacted_pages, report.compaction_pages_read) = (Some(0), Some(0));
    report.compaction_pages_written = Some(0);
    let now = open.clock.now();
    let mut window = locked(&state.last_sweep);
    let held = open.turn()?;
    let (free, total, freed, rested) = open.store.compaction_state()?;
    // A file with no page of room left starts a pass at once, as one over its limit does.
    let disk = open.store.recovery_state()?;
    let left = (disk.limit.bytes()).map(|limit| limit.saturating_sub(disk.used_bytes));
    let forced = asked || left.is_some_and(|left| left < 4096);
    // With no disk limit a refused step met only the tidy-up's own rule that it never lengthens
    // the file, which is no disk refusal and owes no smaller move.
    let unlimited = disk.limit == crate::types::Ceiling::Unlimited;
    let refused = |report: &mut MaintenanceReport, readers: bool| match readers {
        true => report.compaction_waiting_on = Some(WaitingOn::Readers),
        false if unlimited => {}
        false => report.compaction_disk_refused = Some(true),
    };
    let mark = open.store.compaction_mark()?;
    let (at, k, terminal) = open.store.space().retry;
    let (k, terminal) = if at == mark {
        (k, terminal)
    } else {
        (0, false)
    };
    if !asked && (terminal || forced && rested) {
        if terminal {
            refused(report, open.store.readers_hold()?);
        }
        return Ok(false);
    }
    // A live retry at the same mark goes on with the pass it was admitted to.
    let running = !forced && (k > 0 || open.store.compaction_position()?.is_some());
    if !running && !forced {
        // The first window starts at the first look, from nothing.
        let due = window.map_or(interval == 0, |at| {
            now.duration_since(at)
                .is_ok_and(|d| d.as_millis() as u64 >= interval)
        });
        if !due {
            if window.is_none() {
                (*window, _) = (Some(now), open.store.surplus());
            }
            return Ok(false);
        }
        let surplus = open
            .store
            .surplus()
            .filter(|_| interval > 0)
            .unwrap_or(free + freed);
        *window = Some(now);
        if rested || (surplus as f64) < total as f64 * ratio(CompactionStart) {
            return Ok(false);
        }
    }
    report.compaction_free_ratio = Some(free as f64 / total.max(1) as f64);
    let _room = open
        .quota
        .lease(crate::store::COMPACTION_ROOM, "transaction")
        .inspect_err(|_| report.memory_refused = Some(true))?;
    let stop = if running {
        (total as f64 * ratio(CompactionStop)).ceil() as u64
    } else {
        0
    };
    let (step, selected, read) = open.store.compaction_step(stop, k);
    // The newest view is read again, so it holds no page the step let go.
    locked(&open.newest).view = None;
    let step = match step {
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
                    (report.compaction_advanced, report.compaction_pages_read) =
                        (Some(true), Some(read));
                    return Ok(true);
                }
                RefusalAction::Stop { terminal } => {
                    drop(held);
                    refused(report, readers);
                    let terminal = terminal || k == u32::MAX;
                    open.store
                        .remember(|space| space.retry = (mark, k.saturating_add(1), terminal));
                    (report.compaction_advanced, report.compaction_pages_read) =
                        (Some(!terminal), Some(read));
                    return Ok(false);
                }
            }
        }
        step => step?,
    };
    drop(held);
    open.store
        .remember(|space| space.retry = Default::default());
    if step.moved > 0 {
        state.released.store(false, Relaxed);
    }
    let readers = open.store.readers_hold()?;
    report.compaction_waiting_on = readers.then_some(WaitingOn::Readers);
    report.compacted_pages = Some(step.moved);
    report.compaction_pages_read = Some(step.read);
    report.compaction_pages_written = Some(step.written);
    report.compaction_advanced = Some(step.moved > 0 || !step.ended);
    if step.ended {
        (*window, _) = (Some(now), open.store.surplus());
    }
    Ok(!step.ended && !readers)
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

/// A complete record copy returned by [`crate::Database::export_snapshot`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct ExportReport {
    /// The source commit held throughout the copy.
    pub snapshot_tx: crate::TxId,
    /// Physical records copied, including slices and metadata, rather than logical rows.
    pub records: u64,
    /// Length of the completed destination data file, including physical page overhead.
    pub bytes_written: u64,
}

/// Validates and copies the same pinned moment through the store's bounded writer.
pub(crate) fn export(
    view: &crate::store::View,
    dest: &std::path::Path,
    quota: &crate::memory::Quota,
    id: crate::types::StoreId,
) -> Result<ExportReport> {
    let quota = quota.for_statement();
    let catalog = crate::schema::Catalog::load(view, &quota)?;
    verify(view, &catalog, &quota)?;
    let (records, bytes_written) = crate::store::Store::copy_view(view, dest, &quota, id)?;
    Ok(ExportReport {
        snapshot_tx: view.commit(),
        records,
        bytes_written,
    })
}

/// Runs due schedules against one clock sample. Keeps committed progress even on failure.
/// TX schedules pause on an open without code. An event schedule saves its
/// tick and next due time together even when no route matches.
fn run_schedules(open: &Arc<Open>, changed: &mut bool) -> Result<()> {
    use crate::types::MissedTickPolicy::*;
    let Some(_running) = crate::system::try_locked(&open.triggers.running) else {
        return Ok(());
    };
    let now = crate::system::now_millis(&*open.clock).max(0) as u64;
    let (_, catalog) = open.newest()?;
    let mut failure = None;
    for name in catalog.schedules.keys() {
        loop {
            // Looked at under the turn, and numbered only when the schedule is due.
            let guard = open.turn()?;
            let Some(&due) = open.newest()?.1.schedules.get(name) else {
                break;
            };
            if due > now {
                break;
            }
            let mut staged = guard.stage(false, &crate::query::Reader::admin())?;
            let mut held = open
                .quota
                .lease((name.len() * 2 + 160) as u64, "schedule dispatch")?;
            // Keep a handle on this exact schedule declaration. If the run fails and the schedule
            // was dropped or declared again meanwhile, the new one's due time must not move.
            let key = (Kind::Schedule, name.clone());
            let Some(declared) = staged.catalog.named.get(&key).cloned() else {
                break;
            };
            let (NamedDeclaration::Schedule(schedule), _) = &**declared else {
                break;
            };
            let every = schedule.every_ms;
            // Every tick due by now; the next due time is the first one after now.
            let ticks = (now - due) / every + 1;
            let after = |advance: u64| {
                every
                    .checked_mul(advance)
                    .and_then(|step| due.checked_add(step))
                    .ok_or_else(|| {
                        Error::PlanError(format!(
                            "schedule '{name}' has no representable next due time"
                        ))
                    })
            };
            let move_due = |work: Work<'_>, next| {
                let mut catalog = work.catalog.next(work.quota)?;
                catalog.advance_schedule(name, next, work.changes)?;
                *work.catalog = Arc::new(catalog);
                Ok::<(), Error>(())
            };
            let ScheduleKind::Callback {
                name: code,
                missed_tick_policy,
                catch_up_within_seconds,
            } = &schedule.kind
            else {
                // An event schedule saves one tick, and moves its due time past every interval
                // elapsed.
                let saved = after(ticks).and_then(|next| {
                    move_due(staged.work(), next)?;
                    staged.commit(ScheduleDue { schedule: name })
                });
                match saved {
                    Ok(()) => *changed = true,
                    Err(Error::SinkBacklogFull { .. }) => break,
                    Err(error) => {
                        failure.get_or_insert(error);
                        break;
                    }
                }
                continue;
            };
            if open.triggers.without_code {
                break;
            }
            held.grow(code.len() as u64)?;
            let catching = *missed_tick_policy == CatchUp;
            let mut first = 0;
            if catching {
                let window = u64::from(catch_up_within_seconds.unwrap_or(0)) * 1000;
                let cutoff = now.saturating_sub(window);
                first = cutoff.saturating_sub(due).div_ceil(every).min(ticks);
            }
            let advance = (if catching { first + 1 } else { ticks }).min(ticks);
            let next = after(advance)?;
            let missed = *missed_tick_policy == FailLoud && ticks > 1;
            let callback = open.triggers.schedule_callback(name, code)?;
            move_due(staged.work(), next)?;
            let crate::commit::HostRun {
                write: staged,
                result,
            } = staged.bound(|save| {
                set_firing(open, Some(name.clone()), true);
                if missed {
                    return Err(Error::MissedTicksExceeded {
                        ticks: ticks.min(u64::from(u32::MAX)) as u32,
                        policy: "fail-loud".into(),
                    });
                }
                if first == ticks {
                    return Ok(());
                }
                catch_unwind(AssertUnwindSafe(|| callback(save)))
                    .unwrap_or_else(|_| Err(Error::PlanError("schedule callback panicked".into())))
            });
            // A callback that wrote rows makes a commit that saves events, stamped `system`;
            // one that only moved the schedule's due time is bookkeeping and saves none.
            let wrote = staged.changes.changed_tables().next().is_some();
            let kind = if wrote { Engine } else { Bookkeeping };
            let result = result.and_then(|()| staged.commit(kind));
            if let Err(error) = result {
                if matches!(error, Error::SinkBacklogFull { .. }) {
                    break;
                }
                let mut settlement = open.turn()?.begin()?;
                let current = settlement.catalog.named.get(&key);
                let same = current.is_some_and(|entry| Arc::ptr_eq(entry, &declared));
                if same && settlement.catalog.schedules.get(name) == Some(&due) {
                    move_due(settlement.work(), next)?;
                    settlement.commit(Bookkeeping)?;
                    *changed = true;
                }
                failure.get_or_insert(error);
                break;
            }
            *changed = true;
        }
    }
    failure.map_or(Ok(()), Err)
}
