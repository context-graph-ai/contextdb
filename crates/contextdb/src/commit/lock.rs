//! The commit lock. A store commits one write at a time.

use super::*;
use crate::policy::{IfStopped, Kind, Priority, Then, if_stopped};

/// Writers and at most one job queue in arrival order. Each departing job lets one more join.
#[derive(Default)]
pub(crate) struct Lock(pub(crate) Mutex<Queue>, pub(crate) std::sync::Condvar);

#[derive(Default)]
pub(crate) struct Queue {
    next: u64,
    saves: std::collections::VecDeque<u64>,
    jobs: std::collections::VecDeque<(u64, Arc<std::sync::Condvar>)>,
    job: Option<u64>,
}

impl Queue {
    fn leave(&mut self, n: u64) {
        if self.saves.front() == Some(&n) {
            self.saves.pop_front();
        } else {
            self.saves.retain(|id| *id != n);
        }
        if self.job == Some(n) {
            self.job = self.jobs.pop_front().map(|(next, wake)| {
                self.saves.push_back(next);
                wake.notify_one();
                next
            });
        }
    }
}

impl Lock {
    /// Takes the lock for work of this kind, which goes to the line that `policy` gives it.
    fn acquire(open: &OpenStore, kind: Kind) -> Result<Guard<'_>> {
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
        taken.next += 1;
        let mine = taken.next;
        if job && taken.job.is_some() {
            let wake = Arc::new(std::sync::Condvar::new());
            taken.jobs.push_back((mine, wake.clone()));
            while taken.job != Some(mine) {
                taken = wake.wait(taken).unwrap_or_else(PoisonError::into_inner);
            }
        } else {
            taken.saves.push_back(mine);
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
                        taken.leave(mine);
                        this.1.notify_all();
                        drop(taken);
                        std::panic::resume_unwind(panic);
                    }
                }
                continue;
            };
            let waited = now.saturating_sub(*first.get_or_insert(now));
            let Some(left) = open.callback_wait.checked_sub(waited) else {
                taken.leave(mine);
                this.1.notify_all();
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
            number: mine,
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
    number: u64,
    /// Whether reads end when this work is short of disk: not for a job, which waits.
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

impl Drop for Guard<'_> {
    fn drop(&mut self) {
        if let Some(ran) = self.ran.take() {
            self.open.recorded(((), ran));
        }
        locked(&self.open.commit_lock.0).leave(self.number);
        self.open.commit_lock.1.notify_all();
    }
}

impl OpenStore {
    /// Takes the commit lock, first finishing a `PURGE` that is not finished yet.
    pub(crate) fn acquire_commit_lock(&self) -> Result<Guard<'_>> {
        let guard = Lock::acquire(self, Kind::Write)?;
        self.finish_purge(&guard)?;
        Ok(guard)
    }

    /// For a transaction that is to commit. With nothing staged it needs no room: only its row
    /// guards are checked. Otherwise it is moved onto the last committed state before any old
    /// event is deleted for room, so that it keeps no older page from being used again, and its
    /// declarations, guards and changed rows are checked. One that staged nothing can still change
    /// the catalog when it runs again.
    pub(super) fn acquire_commit_lock_for_staged(&self, staged: &mut Staged) -> Result<Guard<'_>> {
        if staged.changes.is_empty() && staged.declared.is_empty() {
            return self.acquire_commit_lock();
        }
        self.acquire_commit_lock_with_room(&mut || {
            self.move_onto_last_committed_state(staged)?;
            self.check_declarations(staged)
        })
    }

    pub(crate) fn acquire_commit_lock_for_job(&self, priority: Priority) -> Result<Guard<'_>> {
        let guard = Lock::acquire(self, Kind::Background(priority))?;
        self.finish_purge(&guard)?;
        Ok(guard)
    }
}
