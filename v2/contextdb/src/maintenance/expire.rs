//! Stored trigger firings judged against the audit retention period, a bounded batch a cycle.
use crate::commit::Open;
use crate::events::{EXPIRED, retained};
use crate::store::{AUDIT, LAST_AUDIT, Read};
use crate::system;
use crate::system::locked;
use crate::types::Result;
use std::ops::Bound::{Excluded, Included};
use std::sync::atomic::Ordering::Relaxed;

/// Judges up to 1,024 stored trigger firings by their own stamps, going on from where the last
/// cycle stopped, and from the oldest again once it reaches the newest, so an entry behind a
/// newer stamp is judged too. An expired one is removed or, while among the newest 1,024 the
/// log shows, kept with its stamp marked expired, so no later period or clock returns it to the
/// history. Returns how many it judged expired.
pub(super) fn audit(open: &Open, state: &super::State) -> Result<u64> {
    let now = system::now_millis(&*open.clock);
    let period = open.audit_retention.load(Relaxed);
    let mut staged = open.turn()?.begin()?;
    let (view, _) = open.newest()?;
    let head = view.number(LAST_AUDIT)?;
    let mut swept = locked(&state.audit_swept);
    let from = [&[AUDIT][..], &swept.to_be_bytes()].concat();
    let mut next = *swept;
    let (mut judged, mut expired) = (0, 0);
    view.runtime_records(
        (Included(&from), Excluded(&[AUDIT + 1])),
        &mut |key, value| {
            let number = key
                .get(1..)
                .and_then(|n| n.try_into().ok())
                .map(u64::from_be_bytes);
            let stamp = value.first_chunk().map(|stamp| i64::from_be_bytes(*stamp));
            let bad = || view.damaged("an invalid audit record");
            let (number, stamp) = number.zip(stamp).ok_or_else(bad)?;
            let logged = number + 1024 >= head;
            let kept = retained(stamp, now, period) || logged && stamp == EXPIRED;
            if !kept {
                crate::events::expire_audit(staged.work().changes, key, logged.then_some(value))?;
                expired += 1;
            }
            (judged, next) = (judged + 1, number + 1);
            Ok(judged < 1024)
        },
    )?;
    if judged < 1024 {
        next = 0;
    }
    if expired > 0 {
        staged.commit(crate::commit::CommitKind::Bookkeeping)?;
    }
    // The prune goes on from a batch only once it has committed.
    *swept = next;
    Ok(expired)
}
