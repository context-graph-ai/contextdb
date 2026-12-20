//! Counts refused writes until maintenance can save them, charged to the writer's quota.

use std::collections::VecDeque;
use std::hash::{BuildHasher, RandomState};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::atomic::{
    AtomicBool, AtomicU64,
    Ordering::{Acquire, Relaxed, Release},
};
use std::sync::{Arc, Mutex};

use crate::memory::{Lease, Quota};
use crate::system::locked;
use crate::types::event::{AccessDenialRule as Rule, PrincipalRef};
use crate::types::{Error, Principal, Result};

#[derive(Clone)]
pub(crate) struct Count {
    pub(crate) target: String,
    pub(crate) rule: Rule,
    pub(crate) count: u64,
}

struct Caller {
    principal: Arc<Principal>,
    counts: Fifo<Tally>,
    saving: usize,
}

struct Tally {
    total: Count,
    since_snapshot: u64,
}

const EMPTY: usize = usize::MAX;

/// Bucket ids are stable as the FIFO advances. A bucket stores an id in the ring of
/// twice the queue's capacity, and subtracting `front` gives its current position.
struct Fifo<T> {
    entries: VecDeque<(u64, T)>,
    buckets: Vec<usize>,
    front: usize,
    held: Lease,
}

impl<T> Fifo<T> {
    fn new(held: Lease) -> Self {
        Self {
            entries: VecDeque::new(),
            buckets: Vec::new(),
            front: 0,
            held,
        }
    }

    fn slot(buckets: &[usize], hash: u64, matches: impl Fn(usize) -> bool) -> usize {
        let mask = buckets.len() - 1;
        let mut slot = hash as usize & mask;
        while buckets[slot] != EMPTY && !matches(buckets[slot]) {
            slot = (slot + 1) & mask;
        }
        slot
    }

    fn find(&self, hash: u64, matches: impl Fn(&T) -> bool) -> Option<usize> {
        if self.entries.is_empty() {
            return None;
        }
        let position = |id: usize| id.wrapping_sub(self.front) & (self.buckets.len() - 1);
        let slot = Self::slot(&self.buckets, hash, |id| {
            let (stored, value) = &self.entries[position(id)];
            *stored == hash && matches(value)
        });
        let id = self.buckets[slot];
        (id != EMPTY).then(|| position(id))
    }

    fn reindex(&mut self) {
        self.front = 0;
        self.buckets.fill(EMPTY);
        for (id, (hash, _)) in self.entries.iter().enumerate() {
            let slot = Self::slot(&self.buckets, *hash, |_| false);
            self.buckets[slot] = id;
        }
    }

    fn room(&mut self, bytes: u64) -> Result<()> {
        if self.entries.len() < self.buckets.len() / 2 {
            return self.held.grow(bytes);
        }
        let capacity = self.buckets.len().max(1);
        let old_bytes = self.entries.capacity() * size_of::<(u64, T)>()
            + self.buckets.capacity() * size_of::<usize>();
        let bytes_per_entry = size_of::<(u64, T)>() + 2 * size_of::<usize>();
        self.held
            .grow(bytes + (capacity * bytes_per_entry) as u64)?;
        self.entries.reserve_exact(capacity - self.entries.len());
        self.buckets = vec![EMPTY; 2 * capacity];
        self.reindex();
        self.held.shrink(old_bytes as u64);
        Ok(())
    }

    fn push(&mut self, hash: u64, value: T) {
        let slot = Self::slot(&self.buckets, hash, |_| false);
        self.buckets[slot] = (self.front + self.entries.len()) & (self.buckets.len() - 1);
        self.entries.push_back((hash, value));
    }

    fn pop(&mut self) -> (u64, T) {
        let entry = self.entries.pop_front().expect("a queued entry");
        let mask = self.buckets.len() - 1;
        let mut hole = Self::slot(&self.buckets, entry.0, |id| id == self.front);
        self.front = (self.front + 1) & mask;
        // Move a colliding bucket back when its search would cross the hole.
        let mut slot = (hole + 1) & mask;
        while self.buckets[slot] != EMPTY {
            let index = self.buckets[slot].wrapping_sub(self.front) & mask;
            let home = self.entries[index].0 as usize & mask;
            if (hole.wrapping_sub(home) & mask) < (slot.wrapping_sub(home) & mask) {
                self.buckets[hole] = self.buckets[slot];
                hole = slot;
            }
            slot = (slot + 1) & mask;
        }
        self.buckets[hole] = EMPTY;
        entry
    }
}

impl Caller {
    fn finish_save(&mut self, success: bool) {
        let saving = std::mem::take(&mut self.saving);
        if !success {
            for (_, tally) in self.counts.entries.iter_mut().take(saving) {
                let more = std::mem::take(&mut tally.since_snapshot);
                tally.total.count = tally.total.count.saturating_add(more);
            }
            return;
        }
        let mut released = 0;
        // Rotate the whole queue so surviving targets keep their first arrival order.
        for index in 0..self.counts.entries.len() {
            let (hash, mut tally) = self.counts.pop();
            if index < saving {
                tally.total.count = std::mem::take(&mut tally.since_snapshot);
            }
            if tally.total.count == 0 {
                released += tally.total.target.capacity() as u64;
            } else {
                self.counts.push(hash, tally);
            }
        }
        self.counts.held.shrink(released);
    }
}

/// Groups refused writes by caller, target and rule until maintenance records them.
pub(crate) struct AccessDenials {
    pending: Mutex<Option<Fifo<Caller>>>,
    hashes: RandomState,
    saving: AtomicBool,
    dropped: Arc<AtomicU64>,
}

impl AccessDenials {
    pub(crate) fn new(dropped: Arc<AtomicU64>) -> Self {
        Self {
            pending: Mutex::default(),
            hashes: RandomState::new(),
            saving: AtomicBool::new(false),
            dropped,
        }
    }

    /// Counts a refused write in memory, leaving even a memory refusal out of the caller's result.
    pub(crate) fn note(&self, quota: &Quota, principal: PrincipalRef<'_>, error: &Error) {
        let (target, rule) = match error.cause() {
            Error::ContextScopeViolation { table } => (table, Rule::Context),
            Error::ScopeLabelViolation { table } => (table, Rule::ScopeLabel),
            Error::AclDenied { table } => (table, Rule::Grant),
            Error::PrincipalRequired { table } => (table, Rule::Principal),
            Error::AdminRequired { statement } => (statement, Rule::Admin),
            _ => return,
        };
        let one = || Tally {
            total: Count {
                target: target.as_str().to_owned(),
                rule,
                count: 1,
            },
            since_snapshot: 0,
        };
        let mut pending = locked(&self.pending);
        let lease = || quota.lease(0, "access denials").expect("a zero-byte lease");
        let callers = pending.get_or_insert_with(|| Fifo::new(lease()));
        let principal_hash = self.hashes.hash_one(principal);
        let count_hash = self.hashes.hash_one((target.as_str(), rule.code()));
        let noted = if let Some(index) =
            callers.find(principal_hash, |c| c.principal.as_deref() == principal)
        {
            let caller = &mut callers.entries[index].1;
            let counts = &mut caller.counts;
            if let Some(index) = counts.find(count_hash, |c| {
                c.total.target == *target && c.total.rule == rule
            }) {
                let tally = &mut counts.entries[index].1;
                let count = if index < caller.saving {
                    &mut tally.since_snapshot
                } else {
                    &mut tally.total.count
                };
                *count = count.saturating_add(1);
                return;
            }
            counts
                .room(target.len() as u64)
                .map(|()| counts.push(count_hash, one()))
        } else {
            let mut counts = Fifo::new(lease());
            counts
                .room(target.len() as u64 + principal.shared_bytes())
                .and_then(|()| callers.room(0))
                .map(|()| {
                    counts.push(count_hash, one());
                    callers.push(
                        principal_hash,
                        Caller {
                            principal: Arc::new(principal.into_owned()),
                            counts,
                            saving: 0,
                        },
                    );
                })
        };
        if callers.entries.is_empty() {
            *pending = None;
        }
        if noted.is_err() {
            self.dropped.fetch_add(1, Relaxed);
        }
    }

    /// Saves one caller at a time, without holding the pending counts lock during the write.
    /// A failed save keeps its counts. New refusals from the caller being saved stay queued.
    pub(crate) fn save_each(
        &self,
        save: &mut dyn FnMut(PrincipalRef<'_>, &[Count]) -> Result<()>,
    ) -> Result<u64> {
        let mut pending = locked(&self.pending);
        if pending.is_none() || self.saving.swap(true, Acquire) {
            return Ok(0);
        }
        let result = catch_unwind(AssertUnwindSafe(move || {
            let callers = pending.as_ref().expect("pending callers").entries.len();
            for _ in 0..callers {
                let queue = pending.as_mut().expect("pending callers");
                let caller = &mut queue.entries.front_mut().expect("a caller to save").1;
                let mut copy = caller.counts.held.split(0);
                let counts = caller.counts.entries.iter().map(|(_, tally)| &tally.total);
                let bytes = counts.len() * size_of::<Count>()
                    + counts.clone().map(|c| c.target.len()).sum::<usize>();
                copy.grow(bytes as u64)?;
                let principal = caller.principal.clone();
                let saved: Vec<_> = counts.cloned().collect();
                caller.saving = saved.len();
                drop(pending);
                save(principal.as_deref(), &saved)?;
                drop(principal);
                pending = locked(&self.pending);
                let queue = pending.as_mut().expect("pending callers");
                let (hash, mut caller) = queue.pop();
                caller.finish_save(true);
                if !caller.counts.entries.is_empty() {
                    queue.push(hash, caller);
                }
                if queue.entries.is_empty() {
                    *pending = None;
                }
            }
            Ok(callers as u64)
        }));
        if !matches!(&result, Ok(Ok(_)))
            && let Some(queue) = locked(&self.pending).as_mut()
            && let Some((_, caller)) = queue.entries.front_mut()
        {
            caller.finish_save(false);
        }
        self.saving.store(false, Release);
        result.unwrap_or_else(|payload| resume_unwind(payload))
    }
}
