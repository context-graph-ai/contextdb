//! Who gives way when the disk runs short, and how a vector search is done: every rule of the
//! engine that more than one part has to answer alike and that a user would notice if they did not.
//!
//! What can be done again gives way to what would be lost. A part asks here with kinds and
//! numbers and obeys the answer; nothing here reads a store or knows a table, a column or a job.

use crate::types::SinkOverflowPolicy;

/// How soon a kind of background work matters, first to last. Which job is of which is said
/// beside the jobs.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub(crate) enum Priority {
    AfterCrash,
    FreesDisk,
    UserWork,
    Speeds,
}

/// Whether a sink declares how much may wait for it (`MAX_WAITING_BYTES`).
#[derive(Clone, Copy)]
pub(crate) enum WaitingLimit {
    Set,
    NotSet,
}

/// Why the oldest saved events are deleted.
#[derive(Clone, Copy)]
pub(crate) enum DeletedFor {
    PastRetention,
    DiskShort,
}

/// Whether a sink keeps the events still waiting for it from being deleted.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn keeps_events(
    limit: WaitingLimit,
    when_full: SinkOverflowPolicy,
    why: DeletedFor,
) -> bool {
    use {DeletedFor::*, SinkOverflowPolicy::*, WaitingLimit::*};
    match (limit, when_full, why) {
        (NotSet, _, _) => false,
        (Set, _, PastRetention) | (Set, RefuseWrites, DiskShort) => true,
        (Set, DropOldest, DiskShort) => false,
    }
}
