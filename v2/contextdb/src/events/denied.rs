//! Counts refused writes until maintenance can save them, charged to the writer's quota.

use std::collections::LinkedList;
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
    counts: Vec<Count>,
    held: Lease,
}

/// Groups refused writes by caller, target and rule until maintenance records them.
pub(crate) struct AccessDenials {
    pending: Mutex<LinkedList<Caller>>,
    saving: AtomicBool,
    dropped: Arc<AtomicU64>,
}

impl AccessDenials {
    pub(crate) fn new(dropped: Arc<AtomicU64>) -> Self {
        Self {
            pending: Mutex::default(),
            saving: AtomicBool::new(false),
            dropped,
        }
    }

    /// Counts a refused write in memory, leaving even a memory refusal out of the caller's result.
    pub(crate) fn note(&self, quota: &Quota, principal: PrincipalRef<'_>, mut error: &Error) {
        while let Error::TriggerFunctionFailed { error: cause, .. } = error {
            error = cause;
        }
        let (target, rule) = match error {
            Error::ContextScopeViolation { table } => (table, Rule::Context),
            Error::ScopeLabelViolation { table } => (table, Rule::ScopeLabel),
            Error::AclDenied { table } => (table, Rule::Grant),
            Error::PrincipalRequired { table } => (table, Rule::Principal),
            Error::AdminRequired { statement } => (statement, Rule::Admin),
            _ => return,
        };
        let one = || Count {
            target: target.clone(),
            rule,
            count: 1,
        };
        let mut pending = locked(&self.pending);
        let caller = pending
            .iter_mut()
            .find(|c| c.principal.as_deref() == principal);
        let noted = if let Some(Caller { counts, held, .. }) = caller {
            if let Some(c) = counts
                .iter_mut()
                .find(|c| c.target == *target && c.rule == rule)
            {
                c.count = c.count.saturating_add(1);
                return;
            }
            held.room(counts, usize::MAX)
                .and_then(|()| held.grow(target.len() as u64))
                .map(|()| counts.push(one()))
        } else {
            let bytes = (size_of::<(Caller, [usize; 2], Count)>() + target.len()) as u64
                + principal.shared_bytes();
            quota.lease(bytes, "access denials").map(|held| {
                pending.push_back(Caller {
                    principal: Arc::new(principal.into_owned()),
                    counts: vec![one()],
                    held,
                });
            })
        };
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
        if pending.is_empty() || self.saving.swap(true, Acquire) {
            return Ok(0);
        }
        let result = catch_unwind(AssertUnwindSafe(move || {
            let callers = pending.len();
            for _ in 0..callers {
                let caller = pending.front_mut().expect("a caller to save");
                let mut copy = caller.held.split(0);
                let bytes = size_of_val(caller.counts.as_slice())
                    + caller.counts.iter().map(|c| c.target.len()).sum::<usize>();
                copy.grow(bytes as u64)?;
                let principal = caller.principal.clone();
                let saved = caller.counts.clone();
                drop(pending);
                save(principal.as_deref(), &saved)?;
                drop(principal);
                pending = locked(&self.pending);
                let mut caller = pending.pop_front().expect("the saved caller");
                // New targets and rules follow the counts copied for this commit.
                let mut saved = saved.iter().map(|c| c.count);
                caller.counts.retain_mut(|current| {
                    current.count -= saved.next().unwrap_or(0);
                    if current.count == 0 {
                        caller.held.shrink(current.target.len() as u64);
                    }
                    current.count > 0
                });
                if !caller.counts.is_empty() {
                    pending.push_back(caller);
                }
            }
            Ok(callers as u64)
        }));
        self.saving.store(false, Release);
        result.unwrap_or_else(|payload| resume_unwind(payload))
    }
}
