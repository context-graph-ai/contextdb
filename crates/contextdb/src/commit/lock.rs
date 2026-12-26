//! The commit lock. A store commits one write at a time.

use super::*;

/// Writers and at most one job queue in arrival order. Each departing job lets one more join.
#[derive(Default)]
pub(crate) struct Turn(pub(crate) Mutex<Line>, pub(crate) std::sync::Condvar);

#[derive(Default)]
pub(crate) struct Line {
    next: u64,
    saves: std::collections::VecDeque<u64>,
    jobs: std::collections::VecDeque<(u64, Arc<std::sync::Condvar>)>,
    job: Option<u64>,
}

impl Line {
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

impl Turn {
    pub(super) fn take(open: &OpenStore, job: bool) -> Result<Held<'_>> {
        let place = crate::memory::Place::take();
        let this = &open.committing;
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
                // Sample the host clock unlocked, then recheck who holds the turn.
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
        Ok(Held(open, mine, place))
    }
}

/// The turn of one open store, held. Work is committed only as a [`Stage`] made from the turn,
/// which carries it, so a turn of one store never commits the work of another.
pub(crate) struct Held<'a>(pub(super) &'a OpenStore, u64, crate::memory::Place<1>);

impl Drop for Held<'_> {
    fn drop(&mut self) {
        locked(&self.0.committing.0).leave(self.1);
        self.0.committing.1.notify_all();
    }
}

impl OpenStore {
    /// Takes the writer's turn, first finishing a `PURGE` that is not finished yet.
    pub(crate) fn turn(&self) -> Result<Held<'_>> {
        let held = Turn::take(self, false)?;
        self.publish(&held)?;
        Ok(held)
    }

    pub(crate) fn turn_for_job(&self) -> Result<Held<'_>> {
        let held = Turn::take(self, true)?;
        self.publish(&held)?;
        Ok(held)
    }
}
