//! Counts refused writes until maintenance can save them, charged to the writer's quota.

use std::collections::LinkedList;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::atomic::{
    AtomicBool,
    Ordering::{Acquire, Relaxed, Release},
};
use std::sync::{Arc, Mutex};

use crate::memory::{Lease, Quota};
use crate::system::locked;
use crate::types::event::{AccessDenialRule, PrincipalRef};
use crate::types::{Error, Principal, Result};

type Count = (String, AccessDenialRule, u64);
type Caller = (Principal, Vec<Count>, Lease);

#[derive(Default)]
pub(crate) struct AccessDenials {
    pending: Mutex<LinkedList<Caller>>,
    saving: AtomicBool,
    /// The status registry shares the dropped count with live read sessions.
    pub(crate) deliveries: Arc<super::Deliveries>,
}

impl AccessDenials {
    /// Counts a refused write in memory, leaving even a memory refusal out of the caller's result.
    pub(crate) fn note(&self, quota: &Quota, principal: PrincipalRef<'_>, mut error: &Error) {
        use AccessDenialRule::*;
        while let Error::TriggerFunctionFailed { error: cause, .. } = error {
            error = cause;
        }
        let (target, rule) = match error {
            Error::ContextScopeViolation { table } => (table, Context),
            Error::ScopeLabelViolation { table } => (table, ScopeLabel),
            Error::AclDenied { table } => (table, Grant),
            Error::PrincipalRequired { table } => (table, Principal),
            Error::AdminRequired { statement } => (statement, Admin),
            _ => return,
        };
        let one = || (target.clone(), rule, 1);
        let mut pending = locked(&self.pending);
        let noted = if let Some((_, counts, held)) = pending
            .iter_mut()
            .find(|entry| entry.0.as_deref() == principal)
        {
            if let Some((_, _, count)) = counts
                .iter_mut()
                .find(|entry| entry.0 == *target && entry.1 == rule)
            {
                *count = count.saturating_add(1);
                return;
            }
            held.room(counts, usize::MAX)
                .and_then(|()| held.grow(target.len() as u64))
                .map(|()| counts.push(one()))
        } else {
            let bytes =
                size_of::<(Caller, [usize; 2], Count)>() + principal.printed_len() + target.len();
            quota.lease(bytes as u64, "access denials").map(|held| {
                pending.push_back((principal.into_owned(), vec![one()], held));
            })
        };
        if noted.is_err() {
            self.deliveries.access_denials_dropped.fetch_add(1, Relaxed);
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
                let (principal, counts, held) = pending.front_mut().expect("a caller to save");
                let mut copy = held.split(0);
                let bytes = size_of_val(counts.as_slice())
                    + counts.iter().map(|entry| entry.0.len()).sum::<usize>();
                copy.grow(principal.shared_bytes() + bytes as u64)?;
                let (principal, saved) = (principal.clone(), counts.clone());
                drop(pending);
                save(principal.as_deref(), &saved)?;
                pending = locked(&self.pending);
                let (principal, mut counts, mut held) =
                    pending.pop_front().expect("the saved caller");
                // New keys are appended after those in the saved snapshot.
                let mut saved_counts = saved.iter().map(|entry| entry.2);
                counts.retain_mut(|(target, _, count)| {
                    *count -= saved_counts.next().unwrap_or(0);
                    if *count == 0 {
                        held.shrink(target.len() as u64);
                    }
                    *count > 0
                });
                if !counts.is_empty() {
                    pending.push_back((principal, counts, held));
                }
            }
            Ok(callers as u64)
        }));
        self.saving.store(false, Release);
        result.unwrap_or_else(|payload| resume_unwind(payload))
    }
}
