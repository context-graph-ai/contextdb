//! The commit lock. A store commits one write at a time. Who lets go of the lock has its answer
//! once everything it saw is on the disk.

use super::disk_control::is_no_room;
use super::*;
use crate::policy::{IfStopped, Kind, Priority, Then, if_stopped};
use std::sync::MutexGuard;

#[cfg(test)]
mod tests;

/// Writers and at most one job queue in arrival order. Each departing job lets one more join.
/// The first variable wakes who stands in the line, the second who has left it and waits for the
/// disk: with one for both, each save would wake everybody twice.
#[derive(Default)]
pub(crate) struct Lock(
    pub(crate) Mutex<Queue>,
    pub(crate) std::sync::Condvar,
    pub(super) std::sync::Condvar,
);

#[derive(Default)]
pub(crate) struct Queue {
    next: u64,
    /// Who stands in the line, in the order of their numbers. The first holds the lock.
    pub(super) saves: std::collections::VecDeque<u64>,
    /// Who waits for `job`, and comes to the line after it.
    pub(super) jobs: std::collections::VecDeque<Arc<std::sync::Condvar>>,
    job: Option<u64>,
    /// The write that closes the group: only those with a lower number may join.
    group_closer: u64,
    /// How many waits for the disk have ended well.
    pub(super) disk_waits_ended: u64,
    /// The last of those who wait that stood in the line again, to save the group.
    pub(super) stepped_in: u64,
    /// The last of these that the disk refused.
    pub(super) last_refused: u64,
}

// Model: models/group_commit/line.qnt
impl Queue {
    pub(super) fn somebody_behind(&self) -> bool {
        self.saves.len() > 1
    }

    /// Comes to the end of the line.
    pub(super) fn join(&mut self) -> u64 {
        self.next += 1;
        self.saves.push_back(self.next);
        self.next
    }

    /// Whether all who are to save the group have left the line: its closer, and who stepped in. A
    /// group that still waits then needs somebody else.
    fn closer_has_left(&self) -> bool {
        let last = self.group_closer.max(self.stepped_in);
        self.saves.front().is_none_or(|&number| number > last)
    }

    /// Comes to the line again, to save the group at its turn.
    fn step_in(&mut self) -> u64 {
        self.stepped_in = self.join();
        self.stepped_in
    }

    /// The group is for those who stand in the line by now.
    pub(super) fn begin_group(&mut self) {
        self.group_closer = self.next;
    }

    pub(super) fn may_join_group(&self, number: u64) -> bool {
        number < self.group_closer
    }

    fn leave(&mut self, n: u64) {
        if self.saves.front() == Some(&n) {
            self.saves.pop_front();
        } else {
            self.saves.retain(|id| *id != n);
        }
        if self.job == Some(n) {
            self.job = self.jobs.pop_front().map(|wake| {
                wake.notify_one();
                self.join()
            });
        }
    }
}

impl Lock {
    /// Gives up this place in the line and wakes the rest of it. Those who wait for the disk are woken
    /// where one of them is to step in, or has its turn.
    // Model: models/group_commit/group_commit.qnt
    fn leave(&self, line: &mut Queue, number: u64) {
        line.leave(number);
        self.1.notify_all();
        if line.closer_has_left() || line.saves.front() == Some(&line.stepped_in) {
            self.2.notify_all();
        }
    }

    /// Takes the lock for work of this kind, which goes to the line that `policy` gives it.
    // Model: models/group_commit/group_commit.qnt
    pub(super) fn acquire(open: &OpenStore, kind: Kind) -> Result<Guard<'_>> {
        let job = matches!(
            if_stopped(kind),
            IfStopped::CanBeDoneAgain {
                line_for_saving: Then::Waits,
                ..
            }
        );
        let place = crate::memory::Place::take();
        let this = &open.commit_lock;
        let mut taken = locked(&this.0);
        let mine;
        if job && taken.job.is_some() {
            let wake = Arc::new(std::sync::Condvar::new());
            taken.jobs.push_back(wake.clone());
            while taken.jobs.iter().any(|waits| Arc::ptr_eq(waits, &wake)) {
                taken = wake.wait(taken).unwrap_or_else(PoisonError::into_inner);
            }
            mine = taken.job.expect("this job, until it leaves the line");
        } else {
            mine = taken.join();
            if job {
                taken.job = Some(mine)
            }
        }
        let mut first = None;
        let mut sampled = None;
        while taken.saves.front() != Some(&mine) {
            let Some(callback) = open.triggers.firing_elsewhere() else {
                sampled = None;
                first = None;
                taken = this.1.wait(taken).unwrap_or_else(PoisonError::into_inner);
                continue;
            };
            let Some(now) = sampled.take() else {
                // Sample the host clock unlocked, then recheck who holds the commit lock.
                drop(taken);
                let time = system::sample(&*open.clock, |clock| clock.monotonic());
                taken = locked(&this.0);
                match time {
                    Ok(now) => sampled = Some(now),
                    Err(panic) => {
                        this.leave(&mut taken, mine);
                        drop(taken);
                        std::panic::resume_unwind(panic);
                    }
                }
                continue;
            };
            let waited = now.saturating_sub(*first.get_or_insert(now));
            let Some(left) = open.callback_wait.checked_sub(waited) else {
                this.leave(&mut taken, mine);
                return Err(Error::CallbackActive {
                    callback: excerpt(callback),
                    waited_ms: waited.as_millis() as u64,
                });
            };
            taken = system::wait_at_most(&this.1, taken, left);
        }
        drop(taken);
        Ok(Guard {
            open,
            number: Some(mine),
            save_with: SaveWith::NobodyElse,
            ends_reads: !job,
            waits_until: Default::default(),
            events_deleted: Default::default(),
            ran: Default::default(),
            _place: place,
        })
    }
}

/// The commit lock of one open store, held. Work is committed only as a [`StagedUnderLock`] made
/// from it, which carries it, so the lock of one store never commits the work of another.
pub(crate) struct Guard<'a> {
    pub(super) open: &'a OpenStore,
    /// Its number in the line, until it leaves.
    pub(super) number: Option<u64>,
    /// With whom its commit shares the wait for the disk.
    pub(super) save_with: SaveWith,
    /// Whether reads end when this work is short of disk. A job waits instead, but ends them while
    /// commits wait for the disk, for those are of users.
    pub(super) ends_reads: bool,
    /// When the waits for the reads that it ends are over, all of them together: `callback_wait`
    /// after the first began.
    pub(super) waits_until: std::cell::OnceCell<std::time::SystemTime>,
    /// Whether old events were deleted for the room of this work.
    pub(super) events_deleted: std::cell::Cell<bool>,
    /// The statement that ran under this lock, for the record of statements.
    pub(super) ran: std::cell::Cell<Option<super::statement::Ran>>,
    _place: crate::memory::Place<1>,
}

impl<'a> Guard<'a> {
    /// Lets go of the lock, and returns once everything the work under it saw is on the disk.
    pub(crate) fn wait_for_disk(mut self) -> Result<()> {
        if let Some(line) = self.leave_line() {
            self.ensure_group_saved(line)?;
        }
        // Until here nobody is told of the rows that the statement changed.
        if let Some(ran) = self.ran.take() {
            self.open.recorded(((), ran));
        }
        Ok(())
    }

    /// Lets go of the lock for work that `refusal` ended. The answer is the refusal, or that the
    /// row it rests on was not saved. What the disk refused rests on no row and waits for none.
    pub(super) fn refusal_once_saved(mut self, refusal: Error) -> Error {
        let of_disk = is_no_room(&refusal) || matches!(refusal, Error::StoreIo { .. });
        if !of_disk
            && let Some(line) = self.leave_line()
            && let Err(not_saved) = self.ensure_group_saved(line)
        {
            return not_saved;
        }
        refusal
    }

    /// Gives up the place in the line, and hands back the line, still locked. `None` when it was
    /// given up before.
    fn leave_line(&mut self) -> Option<MutexGuard<'a, Queue>> {
        let number = self.number.take()?;
        let mut line = locked(&self.open.commit_lock.0);
        self.open.commit_lock.leave(&mut line, number);
        Some(line)
    }

    /// Waits until the commits that wait now are on the disk.
    ///
    /// Whoever closes the group saves it. If it left the line without that, for whatever reason, one
    /// of those who wait steps in: it stands in the line itself, and tries at its turn. So everybody
    /// who stands there now has a turn before it, for one of them may save the group: a higher disk
    /// limit for example. And nobody waits for as long as others come.
    // Model: models/group_commit/group_commit.qnt
    fn ensure_group_saved(&mut self, mut line: MutexGuard<'a, Queue>) -> Result<()> {
        let (store, ended) = (&self.open.store, line.disk_waits_ended);
        let last_in_line = line.next;
        if !store.has_unsaved_commits()? {
            return Ok(());
        }
        // A wait that ended well is looked at first: after a refused try another may have saved them.
        while line.disk_waits_ended == ended {
            // One tries for all who wait at its turn, but for those that somebody behind it may help.
            if line.last_refused >= last_in_line {
                return Err(store.unfinished_commit_error());
            }
            if line.closer_has_left() {
                self.number = Some(line.step_in());
            }
            if self.number.is_some() && self.number.as_ref() == line.saves.front() {
                drop(line);
                let saved = self.save_group();
                line = self.leave_line().expect("the place just taken");
                if saved.is_ok() {
                    return Ok(());
                }
                // Noted in the hold of the line in which it leaves, before anybody else steps in.
                line.last_refused = line.stepped_in;
                continue;
            }
            let woken = self.open.commit_lock.2.wait(line);
            line = woken.unwrap_or_else(PoisonError::into_inner);
        }
        Ok(())
    }
}

/// An early way out lets go too, and waits for nothing: its answer rests on no row that waits for
/// the disk, and each whose own commit waits is there to save it.
impl Drop for Guard<'_> {
    fn drop(&mut self) {
        drop(self.leave_line());
        if let Some(ran) = self.ran.take() {
            self.open.recorded(((), ran.of_a_refused()));
        }
    }
}

impl OpenStore {
    /// Takes the commit lock for work that is saved with these, first finishing a `PURGE` that is
    /// not finished yet.
    fn acquire_lock_for(&self, kind: Kind, save_with: SaveWith) -> Result<Guard<'_>> {
        let mut guard = Lock::acquire(self, kind)?;
        self.finish_purge(&guard)?;
        guard.share_wait_with(save_with)?;
        Ok(guard)
    }

    pub(crate) fn acquire_commit_lock(&self) -> Result<Guard<'_>> {
        self.acquire_lock_for(Kind::Write, SaveWith::NobodyElse)
    }

    /// For a transaction that is to commit. With nothing staged it needs no room: only its row
    /// guards are checked. Otherwise it is moved onto the newest commit before any old
    /// event is deleted for room, so that it keeps no older page from being used again, and its
    /// declarations, guards and changed rows are checked. One that staged nothing can still change
    /// the catalog when it runs again.
    pub(super) fn acquire_commit_lock_for_staged(
        &self,
        staged: Staged,
    ) -> Result<StagedUnderLock<'_>> {
        let prepare = |guard: &Guard<'_>, staged: &mut Staged| {
            let empty = staged.changes.is_empty() && staged.declared.is_empty();
            guard.move_onto_newest_commit(staged)?;
            self.check_declarations(staged)?;
            Ok(match empty {
                true => Room::NotNeeded,
                false => Room::Needed,
            })
        };
        let (guard, staged) =
            self.acquire_commit_lock_with_room(staged, &SaveWith::of_transaction, &prepare)?;
        Ok(StagedUnderLock { staged, guard })
    }

    pub(crate) fn acquire_commit_lock_for_job(&self, priority: Priority) -> Result<Guard<'_>> {
        self.acquire_lock_for(Kind::Background(priority), SaveWith::NobodyElse)
    }

    /// For the delivery of an event to a sink's code: it is on the disk itself before the code is
    /// called.
    pub(crate) fn acquire_commit_lock_for_delivery(&self, priority: Priority) -> Result<Guard<'_>> {
        self.acquire_lock_for(Kind::Background(priority), SaveWith::ThoseBefore)
    }
}
