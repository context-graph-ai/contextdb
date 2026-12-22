//! Counts refused writes until maintenance can save them, charged to the writer's quota.

use std::collections::{BTreeSet, VecDeque};
use std::hash::{BuildHasher, RandomState};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

use crate::memory::{Lease, Quota, node};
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
    counts: Fifo<Count>,
    saving: bool,
}

const INDEX_BYTES: u64 = node::<(u64, usize)>();
const SAVE_COUNTS: usize = 32;

/// A first-in, first-out queue that can also find an entry by its hash.
///
/// Every entry gets a number when it joins the queue, one more than the entry before it, and
/// that number never changes while the entry waits. `index` holds each entry's hash with its
/// number; several entries can share a hash. `front` is the number of the entry now at the
/// front of the queue, so an entry's place in `entries` is its number minus `front`. Taking the
/// front entry off only adds one to `front`; no other entry's number has to change.
struct Fifo<T> {
    entries: VecDeque<(u64, T)>,
    /// Each entry's hash and its number, so the entries with one hash are found together.
    index: BTreeSet<(u64, usize)>,
    /// The number of the entry at the front of the queue. Numbers wrap around at the end of
    /// `usize`, so subtraction from them wraps too.
    front: usize,
    held: Lease,
}

impl<T> Fifo<T> {
    fn new(held: Lease) -> Self {
        Self {
            entries: VecDeque::new(),
            index: BTreeSet::new(),
            front: 0,
            held,
        }
    }

    fn find(&mut self, hash: u64, matches: impl Fn(&T) -> bool) -> Option<&mut T> {
        let position = self
            .index
            .range((hash, 0)..=(hash, usize::MAX))
            .map(|(_, id)| id.wrapping_sub(self.front))
            .find(|&i| matches(&self.entries[i].1))?;
        Some(&mut self.entries[position].1)
    }

    fn room(&mut self, bytes: u64) -> Result<()> {
        let retained = INDEX_BYTES + bytes;
        self.held.grow(retained)?;
        self.held
            .room(&mut self.entries, usize::MAX)
            .inspect_err(|_| self.held.shrink(retained))
    }

    fn push(&mut self, hash: u64, value: T) {
        self.index
            .insert((hash, self.front.wrapping_add(self.entries.len())));
        self.entries.push_back((hash, value));
    }

    fn pop(&mut self) -> (u64, T) {
        let entry = self.entries.pop_front().expect("a queued entry");
        self.index.remove(&(entry.0, self.front));
        self.front = self.front.wrapping_add(1);
        entry
    }
}

/// Groups refused writes by caller, target and rule until maintenance records them.
pub(crate) struct AccessDenials {
    pending: Mutex<Option<Fifo<Caller>>>,
    hashes: RandomState,
    dropped: Arc<AtomicU64>,
}

impl AccessDenials {
    pub(crate) fn new(dropped: Arc<AtomicU64>) -> Self {
        Self {
            pending: Mutex::default(),
            hashes: RandomState::new(),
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
        let one = || Count {
            target: target.as_str().to_owned(),
            rule,
            count: 1,
        };
        let mut pending = locked(&self.pending);
        let lease = || quota.lease(0, "access denials").expect("a zero-byte lease");
        let callers = pending.get_or_insert_with(|| Fifo::new(lease()));
        let principal_hash = self.hashes.hash_one(principal);
        let count_hash = self.hashes.hash_one((target.as_str(), rule.code()));
        let noted = if let Some(caller) =
            callers.find(principal_hash, |c| c.principal.as_deref() == principal)
        {
            let counts = &mut caller.counts;
            if let Some(count) = counts.find(count_hash, |c| c.target == *target && c.rule == rule)
            {
                count.count = count.count.saturating_add(1);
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
                    let caller = Caller {
                        principal: Arc::new(principal.into_owned()),
                        counts,
                        saving: false,
                    };
                    callers.push(principal_hash, caller);
                })
        };
        if callers.entries.is_empty() {
            *pending = None;
        }
        if noted.is_err() {
            self.dropped.fetch_add(1, Relaxed);
        }
    }

    /// Saves at most one batch per caller, without holding the pending lock during a write.
    /// Returns whether a caller that made progress still has counts queued. Callers refused
    /// for room keep their counts and move to the back so the other callers get a turn.
    pub(crate) fn save_each(
        &self,
        save: &mut dyn FnMut(PrincipalRef<'_>, &[Count]) -> Result<()>,
    ) -> Result<bool> {
        let mut pending = locked(&self.pending);
        let Some(queue) = pending.as_ref() else {
            return Ok(false);
        };
        let callers = queue.entries.len();
        let mut more = false;
        for _ in 0..callers {
            let queue = pending.as_mut().expect("the queue being saved");
            let Some((_, caller @ Caller { saving: false, .. })) = queue.entries.front_mut() else {
                break;
            };
            let counts = caller
                .counts
                .entries
                .iter()
                .take(SAVE_COUNTS)
                .map(|(_, count)| count);
            let bytes = counts.len() * size_of::<Count>()
                + counts.clone().map(|c| c.target.len()).sum::<usize>();
            let mut copy = caller.counts.held.split(0);
            if let Err(error) = copy.grow(bytes as u64) {
                if !matches!(error, Error::MemoryLimitExceeded { .. }) {
                    return Err(error);
                }
                let (hash, caller) = queue.pop();
                queue.push(hash, caller);
                continue;
            }
            let principal = caller.principal.clone();
            let saved: Vec<_> = counts.cloned().collect();
            caller.saving = true;
            drop(pending);
            let result = catch_unwind(AssertUnwindSafe(|| save(principal.as_deref(), &saved)));
            drop(principal);
            pending = locked(&self.pending);
            // Other saves cannot move the front while its write is in flight.
            let queue = pending.as_mut().expect("the queue being saved");
            let (_, caller) = queue.entries.front_mut().expect("the caller being saved");
            caller.saving = false;
            let progressed = match result {
                Ok(Ok(())) => {
                    // Return only increments noted during this save to the back of the queue.
                    let counts = &mut caller.counts;
                    for old in &saved {
                        let (hash, mut count) = counts.pop();
                        count.count = count.count.saturating_sub(old.count);
                        if count.count == 0 {
                            let bytes = INDEX_BYTES + count.target.capacity() as u64;
                            counts.held.shrink(bytes);
                        } else {
                            counts.push(hash, count);
                        }
                    }
                    true
                }
                Ok(Err(
                    Error::DiskLimitExceeded { .. }
                    | Error::DiskFull { .. }
                    | Error::MemoryLimitExceeded { .. },
                )) => false,
                Ok(Err(error)) => return Err(error),
                Err(panic) => {
                    drop(pending);
                    resume_unwind(panic);
                }
            };
            let (hash, caller) = queue.pop();
            if caller.counts.entries.is_empty() {
                queue.held.shrink(INDEX_BYTES);
            } else {
                more |= progressed;
                queue.push(hash, caller);
            }
        }
        if pending.as_ref().is_some_and(|q| q.entries.is_empty()) {
            *pending = None;
        }
        Ok(more)
    }
}
