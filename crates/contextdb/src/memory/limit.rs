//! Wake the worker on returned memory only while a job needs it. No job runs here.
use super::{Arc, Quota, SeqCst};
use std::sync::{Condvar, Mutex};
thread_local! {
    static ENGINE: std::cell::Cell<(*const Notice,bool)> = const { std::cell::Cell::new((std::ptr::null(), false)) };
    // In order from 0: staged work, turn, connected code, newest, counters,
    // outstanding calls, jobs, change count. Only debug builds keep a count.
    #[cfg(debug_assertions)]
    static HELD: std::cell::Cell<[u16; 8]> = const { std::cell::Cell::new([0; 8]) };
}
/// A trigger's code or a plug-in's hook runs in the turn of its store and may use another store,
/// whose locks have an order of their own.
pub(crate) struct OuterLocks(#[cfg(debug_assertions)] [u16; 8]);
impl OuterLocks {
    pub(crate) fn take() -> Self {
        Self(
            #[cfg(debug_assertions)]
            HELD.take(),
        )
    }
}
#[cfg(debug_assertions)]
impl Drop for OuterLocks {
    fn drop(&mut self) {
        HELD.set(self.0);
    }
}
pub(crate) struct Place<const N: usize>;
impl<const N: usize> Place<N> {
    pub(crate) fn take() -> Self {
        #[cfg(debug_assertions)]
        {
            let mut held = HELD.get();
            let ordered = held[N + 1..].iter().all(|&n| n == 0);
            assert!(ordered, "lock {N} after {held:?}");
            held[N] += 1;
            HELD.set(held);
        }
        Self
    }
}
#[cfg(debug_assertions)]
impl<const N: usize> Drop for Place<N> {
    fn drop(&mut self) {
        let mut held = HELD.get();
        held[N] -= 1;
        HELD.set(held);
    }
}

#[derive(Default)]
pub(crate) struct Notice {
    baseline: u64,
    pub(crate) changes: Mutex<u64>,
    pub(crate) woken: Condvar,
}
impl Notice {
    /// Each worker, run and callback thread belongs to one open for its whole life.
    pub(crate) fn enter(&self, run: bool) {
        ENGINE.set((self, run));
    }
    pub(crate) fn here(&self) -> bool {
        std::ptr::eq(self, ENGINE.get().0)
    }
    /// The worker joins its runs, but never a thread handed to program code.
    pub(crate) fn running_here(&self) -> bool {
        self.here() && ENGINE.get().1
    }
    fn for_runs(&self, limit: u64) -> u64 {
        limit - (limit.saturating_sub(self.baseline) / 16).min(super::MIB)
    }
    pub(super) fn available_limit(&self, limit: u64) -> u64 {
        if self.running_here() {
            self.for_runs(limit)
        } else {
            limit
        }
    }

    pub(crate) fn changed(&self) {
        let _change = Place::<7>::take();
        *self
            .changes
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) += 1;
        self.woken.notify_all();
    }
}
impl Quota {
    pub(crate) fn wake_on_return(&self, waiting: bool) {
        self.counts.waiting.store(waiting, SeqCst);
    }
    pub(crate) fn notice(&self, workspace: usize) -> Arc<Notice> {
        self.counts
            .notice
            .get_or_init(|| {
                Arc::new(Notice {
                    baseline: self.used().saturating_add(workspace as u64),
                    ..Default::default()
                })
            })
            .clone()
    }
    pub(crate) fn free_for_runs(&self) -> u64 {
        let limit = self.ceiling().bytes().unwrap_or(u64::MAX);
        self.counts
            .notice
            .get()
            .map_or(limit, |notice| notice.for_runs(limit))
            .saturating_sub(self.used())
    }
}
