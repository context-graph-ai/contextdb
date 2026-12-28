//! Who gives way when the disk runs short, and how a vector search is done: every rule of the
//! engine that more than one part has to answer alike and that a user would notice if they did not.
//!
//! What can be done again gives way to what would be lost. A part asks here with kinds and
//! numbers and obeys the answer; nothing here reads a store or knows a table, a column or a job.

use crate::types::SinkOverflowPolicy;
use crate::user_texts::HeldByRead;

#[cfg(test)]
mod tests;

/// How soon a kind of background work matters, first to last. Which job is of which is said
/// beside the jobs.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub(crate) enum Priority {
    AfterCrash,
    FreesDisk,
    UserWork,
    Speeds,
}

/// The kinds of work that ask for disk and time.
#[derive(Clone, Copy)]
pub(crate) enum Kind {
    /// A statement of the program that changes something.
    Write,
    /// A SELECT, a cursor or a session held at one moment.
    Read,
    /// `EXPORT` and a snapshot.
    Copy,
    Background(Priority),
}

/// What is lost when a kind of work is stopped.
pub(crate) enum IfStopped {
    /// What a user changed, and with it his work.
    ChangeLost,
    /// Nothing: it can be done again. What becomes of it
    CanBeDoneAgain {
        /// when a write is short of disk,
        disk_short: Then,
        /// when a write stands in the line for saving,
        line_for_saving: Then,
        /// when a `PURGE` erases rows that it read.
        erased: Then,
    },
}

/// What becomes of work that gives way.
pub(crate) enum Then {
    GoesOn,
    Waits,
    Ends,
    StartsOver,
}

/// Who gives way to whom. A new kind of work does not compile before it has its line. Saved data
/// gives way to nothing but the oldest saved events, last of all: see [`keeps_events`].
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn if_stopped(kind: Kind) -> IfStopped {
    use {IfStopped::*, Kind::*, Priority::*, Then::*};
    match kind {
        Write => ChangeLost,
        Read => CanBeDoneAgain {
            disk_short: Ends,
            line_for_saving: GoesOn,
            erased: Ends,
        },
        // On a full disk it does not start over: it would only take the same space again.
        Copy => CanBeDoneAgain {
            disk_short: Ends,
            line_for_saving: GoesOn,
            erased: StartsOver,
        },
        Background(AfterCrash | FreesDisk) => CanBeDoneAgain {
            disk_short: GoesOn,
            line_for_saving: Waits,
            erased: StartsOver,
        },
        Background(UserWork | Speeds) => CanBeDoneAgain {
            disk_short: Waits,
            line_for_saving: Waits,
            erased: StartsOver,
        },
    }
}

/// What a write short of disk takes from the reads, in this order, before a saved event goes.
pub(crate) const READS_GIVE: [HeldByRead; 2] = [HeldByRead::TemporaryFiles, HeldByRead::OldRows];

/// How often a statement that found no room runs again by itself: once for each thing that can
/// give way, the commits that wait for the disk, the reads' two and the oldest saved events.
pub(crate) const RUNS_AGAIN: usize = READS_GIVE.len() + 2;

/// What a background job may take while it runs.
pub(crate) mod background {
    /// Of `room`, the memory the limit leaves above the opening, what runs may fill: half, so
    /// that the program keeps the other. A step too large for that goes further, `alone`, so that
    /// a small limit does not stop its work.
    pub(crate) fn may_fill(room: u64, alone: bool) -> u64 {
        room - if alone {
            (room / 16).min(1 << 20)
        } else {
            room / 2
        }
    }

    /// Whether a job that asks for `asks` bytes gets on only if it runs alone: it needs more than
    /// the program's share, `share`, or every run goes before it (`last`) and would always take
    /// the room first.
    pub(crate) const fn only_alone(asks: u64, share: u64, last: bool) -> bool {
        asks > share || last
    }

    /// The most runs of sinks at one time. Each reads one moment of the store, whose pages no
    /// write uses again until the run lets it go, and only one of them can save at a time.
    pub(crate) const SINK_RUNS: usize = 2;

    /// The walks that give nothing back after which a compaction ends. A walk may free pages only
    /// later walks can use, and under continuous writes there is always one more.
    pub(crate) const WALKS_WITHOUT_SHRINKING: u32 = 32;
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

/// How a vector search is done, and when a partition's index is due.
pub(crate) mod search {
    use crate::types::VectorSearchMode::{self, Auto, Exact, Indexed};
    use crate::user_texts::AvailabilityReason::{self, BehindWrites, Damaged};

    /// INDEXING_THRESHOLD of a column that declares none: a comparison of every vector of this
    /// many takes about a hundredth of a second on one core, and past it an index is worth using.
    pub(crate) const INDEXING_THRESHOLD: u64 = 100_000;
    /// CHANGE_PERCENT and TOMBSTONE_PERCENT of a column that declares none.
    pub(crate) const COMPACTION: (u8, u8) = (20, 10);

    /// How many vectors a partition holds outside an index when its first one is due: one in a
    /// hundred of INDEXING_THRESHOLD and one at least, so that the indexes of a store spread over
    /// many partitions are in place before AUTO begins to use them.
    pub(crate) const fn first_index_from(indexing_threshold: u64) -> u64 {
        match indexing_threshold / 100 {
            0 => 1,
            from => from,
        }
    }

    /// How many rows of a vector clue of best_match a fact or a nearness can lift: the distance of
    /// the last of them ends the scale of the vector.
    pub(crate) const VECTOR_CLUE_ROWS: usize = 100;
    /// How many rows of a word clue a fact or a nearness can lift.
    pub(crate) const WORD_CLUE_ROWS: usize = 2_000;
    /// Rows in one block of a word index.
    pub(crate) const WORD_BLOCK_ROWS: u32 = 4_096;
    /// Pending rows at which a commit puts them into blocks.
    pub(crate) const WORD_PENDING_ROWS: u64 = 250;
    /// Bytes of text held at most while blocks of a word index are filled.
    pub(crate) const WORD_TEXT_BYTES: u64 = 8 << 20;
    /// Rows a path reaches at least before a word index is asked about them: to read and to cut
    /// fewer costs less than to go through the blocks of a million rows.
    pub(crate) const FEWEST_ROWS_BY_WORDS: u64 = 100;
    /// The most rows that are read by the keys a word index gives for `@@`.
    pub(crate) const MOST_KEYS_BY_WORDS: usize = 50_000;

    /// All vectors that a search is asked for: fewer than INDEXING_THRESHOLD, or not.
    #[derive(Clone, Copy)]
    pub(crate) enum Size {
        Small,
        Large,
    }

    impl Size {
        pub(crate) const fn of(vectors: u64, indexing_threshold: u64) -> Size {
            if vectors < indexing_threshold {
                Size::Small
            } else {
                Size::Large
            }
        }
    }

    /// What there is of a partition's index. `NotBuilt` is a partition still small enough to be
    /// compared whole; one that outgrew this is `Unusable`, its index not built yet.
    #[derive(Clone, Copy)]
    pub(crate) enum Index {
        NotBuilt,
        Usable,
        Unusable(AvailabilityReason),
    }

    /// How the vectors of one partition are found.
    #[derive(Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Way {
        CompareAll,
        UseIndex,
        Refused,
    }

    /// How one partition is searched.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) const fn way(mode: VectorSearchMode, size: Size, index: Index) -> Way {
        use {Index::*, Size::*, Way::*};
        match (mode, size, index) {
            (Exact, _, _) | (Auto, Small, _) => CompareAll,
            (Auto, Large, Usable) => UseIndex,
            (Auto, Large, NotBuilt) => CompareAll,
            (Auto, Large, Unusable(AvailabilityReason::NotBuilt | BehindWrites | Damaged)) => {
                CompareAll
            }
            (Indexed, _, Usable) => UseIndex,
            (Indexed, _, NotBuilt) => CompareAll,
            (Indexed, _, Unusable(AvailabilityReason::NotBuilt | BehindWrites | Damaged)) => {
                Refused
            }
        }
    }

    /// The mode a search of so many vectors runs in: AUTO that would use no index is EXACT.
    pub(crate) fn resolved(mode: VectorSearchMode, size: Size) -> VectorSearchMode {
        match way(mode, size, Index::Usable) {
            Way::CompareAll => Exact,
            Way::UseIndex | Way::Refused => mode,
        }
    }

    /// What the rows are ordered by: their distance, or with USE RANK their rank.
    #[derive(Clone, Copy)]
    pub(crate) enum SortedBy {
        Distance,
        Rank,
    }

    /// What costs less where a filter leaves few rows: reading those rows, or searching.
    #[derive(Clone, Copy)]
    pub(crate) enum Cheaper {
        ReadingRows,
        Searching,
    }

    /// Whether the rows a filter leaves are read and the search of their partition left out. It
    /// is asked before a search and while it runs.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) const fn read_rows(
        mode: VectorSearchMode,
        sorted_by: SortedBy,
        cheaper: Cheaper,
    ) -> bool {
        use {Cheaper::*, SortedBy::*};
        match (mode, sorted_by, cheaper) {
            (Indexed, _, _) => false,
            (Exact, Rank, _) => true,
            (Exact, Distance, ReadingRows) | (Auto, _, ReadingRows) => true,
            (Exact, Distance, Searching) | (Auto, _, Searching) => false,
        }
    }

    /// The numbers of one partition and the limits that hold for its column.
    pub(crate) struct Counts {
        /// Slots and groups of the index in force.
        pub index: Option<(u64, u32)>,
        /// Slots in blocks outside the index.
        pub ungrouped: u64,
        /// Vectors in no block yet.
        pub pending: u64,
        /// Rows with a vector.
        pub live: u64,
        pub indexing_threshold: u64,
        /// CHANGE_PERCENT and TOMBSTONE_PERCENT, `None` under `COMPACTION NONE`.
        pub compaction: Option<(u8, u8)>,
    }

    /// Whether an index is due for a partition that is building none, `large` telling whether the
    /// column is large enough to have indexes and `groups` how many a build now would make.
    ///
    /// In such a column: the partition has no index and at least [`first_index_from`] vectors; or
    /// its index has one group, it holds that many slots and a build now would make more, so
    /// that a partition whose index already has the groups a new build would give it is never due
    /// on its size alone; or the vectors outside its index together with the slots left behind
    /// come to CHANGE_PERCENT of the index's slots; or [`enough_tombstones`]. In any other column
    /// only the last counts: the build then has one group and writes no centroid and no binary
    /// code. Under `COMPACTION NONE` only a first index of a large column is ever due.
    pub(crate) fn index_due(counts: &Counts, large: bool, groups: u32) -> bool {
        let out = counts.ungrouped + counts.pending;
        let behind = enough_tombstones(counts, large);
        if !large {
            return behind;
        }
        let first = first_index_from(counts.indexing_threshold);
        let Some((indexed, made)) = counts.index else {
            return out >= first;
        };
        let slots = indexed + out;
        let stale = slots.saturating_sub(counts.live);
        let grows = made == 1 && slots >= first && groups > 1;
        counts.compaction.is_some_and(|(change, _)| {
            grows || behind || (out + stale) * 100 >= u64::from(change) * indexed
        })
    }

    /// Whether the slots that rows have left behind are alone enough for an index to be due: they
    /// come to TOMBSTONE_PERCENT of the slots of the index in force in a `large` column, and of
    /// every slot of the partition in any other. Inspection gives it as the reason.
    pub(crate) fn enough_tombstones(counts: &Counts, large: bool) -> bool {
        let indexed = counts.index.map_or(0, |(slots, _)| slots);
        let slots = indexed + counts.ungrouped;
        let stale = (slots + counts.pending).saturating_sub(counts.live);
        let of = if large { indexed } else { slots };
        let reached = |(_, share): (u8, u8)| stale * 100 >= u64::from(share) * of;
        stale > 0 && counts.compaction.is_some_and(reached)
    }

    /// What a search finds of the partition's index. An index of more than one group may be
    /// searched while the vectors outside it are fewer than twice what makes a new one due. A
    /// partition with none, or with one of one group, is compared whole, and so while the vectors
    /// outside it are fewer than twice INDEXING_THRESHOLD. Under `COMPACTION NONE` an index may be
    /// searched however many are outside it, and a `damaged` one never may.
    pub(crate) fn index_state(counts: &Counts, damaged: bool) -> Index {
        if damaged {
            return Index::Unusable(Damaged);
        }
        let out = counts.ungrouped + counts.pending;
        match (counts.index, counts.compaction) {
            (Some(_), None) => Index::Usable,
            (Some((slots, 2..)), Some((change, _))) => {
                let least = first_index_from(counts.indexing_threshold).saturating_mul(100);
                let due = least.max(u64::from(change) * slots);
                if out.saturating_mul(100) >= due.saturating_mul(2) {
                    Index::Unusable(BehindWrites)
                } else {
                    Index::Usable
                }
            }
            (None | Some((_, 0..=1)), _) => {
                if out >= counts.indexing_threshold.saturating_mul(2) {
                    Index::Unusable(AvailabilityReason::NotBuilt)
                } else {
                    Index::NotBuilt
                }
            }
        }
    }
}
