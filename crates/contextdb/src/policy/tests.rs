//! Every line of the policy's tables. A change of a line is a change of what a user meets.

use super::search::{Cheaper, Index, Size, SortedBy, Way, read_rows, way};
use super::{DeletedFor, IfStopped, Kind, Priority, Then, WaitingLimit, if_stopped, keeps_events};
use crate::types::SinkOverflowPolicy::{DropOldest, RefuseWrites};
use crate::types::VectorSearchMode::{Auto, Exact, Indexed};
use crate::user_texts::AvailabilityReason;

/// Whether `$kind` can be done again, and does these things when a write is short of disk, when
/// one stands in the line for saving, and when a `PURGE` erases rows it read.
macro_rules! gives_way {
    ($kind:expr, $disk_short:ident, $line_for_saving:ident, $erased:ident) => {
        matches!(
            if_stopped($kind),
            IfStopped::CanBeDoneAgain {
                disk_short: Then::$disk_short,
                line_for_saving: Then::$line_for_saving,
                erased: Then::$erased,
            }
        )
    };
}

#[test]
fn what_can_be_done_again_gives_way_to_what_would_be_lost() {
    use {Kind::*, Priority::*};
    assert!(
        matches!(if_stopped(Write), IfStopped::ChangeLost),
        "what a user changed cannot be had again, so a write gives way to nothing"
    );
    assert!(gives_way!(Read, Ends, GoesOn, Ends), "a read is run again");
    assert!(
        gives_way!(Copy, Ends, GoesOn, StartsOver),
        "a copy that started over on a full disk would only take the same space again"
    );
    for job in [AfterCrash, FreesDisk] {
        assert!(
            gives_way!(Background(job), GoesOn, Waits, StartsOver),
            "{job:?} is what gives a full disk room again, so it goes on"
        );
    }
    for job in [UserWork, Speeds] {
        assert!(
            gives_way!(Background(job), Waits, Waits, StartsOver),
            "{job:?} is done once there is room again"
        );
    }
}

#[test]
fn a_sink_keeps_its_waiting_events_as_it_declares() {
    use {DeletedFor::*, WaitingLimit::*};
    for when_full in [RefuseWrites, DropOldest] {
        for why in [PastRetention, DiskShort] {
            assert!(
                !keeps_events(NotSet, when_full, why),
                "a sink that declares no limit keeps nothing: {when_full:?}"
            );
        }
        assert!(
            keeps_events(Set, when_full, PastRetention),
            "retention waits for a sink that says how much may wait for it: {when_full:?}"
        );
    }
    assert!(
        keeps_events(Set, RefuseWrites, DiskShort),
        "the owner of the sink chose that writes are refused rather than an event missed"
    );
    assert!(
        !keeps_events(Set, DropOldest, DiskShort),
        "the owner of the sink chose that the oldest are missed rather than a write refused"
    );
}

#[test]
fn a_vector_search_uses_an_index_only_where_it_may_and_it_helps() {
    use {Index::*, Size::*};
    let unusable = [
        AvailabilityReason::NotBuilt,
        AvailabilityReason::BehindWrites,
        AvailabilityReason::Damaged,
    ]
    .map(Unusable);
    for size in [Small, Large] {
        for index in [NotBuilt, Usable].into_iter().chain(unusable) {
            assert!(
                way(Exact, size, index) == Way::CompareAll,
                "EXACT leaves no vector out, whatever index there is"
            );
        }
        assert!(way(Indexed, size, Usable) == Way::UseIndex);
        assert!(
            way(Indexed, size, NotBuilt) == Way::CompareAll,
            "a partition too small for an index is compared whole under INDEXED too"
        );
        for index in unusable {
            assert!(
                way(Indexed, size, index) == Way::Refused,
                "INDEXED does not compare a large partition whole without saying so"
            );
        }
    }
    for index in [NotBuilt, Usable].into_iter().chain(unusable) {
        assert!(
            way(Auto, Small, index) == Way::CompareAll,
            "below INDEXING_THRESHOLD AUTO compares every vector"
        );
    }
    assert!(way(Auto, Large, Usable) == Way::UseIndex);
    for index in [NotBuilt].into_iter().chain(unusable) {
        assert!(
            way(Auto, Large, index) == Way::CompareAll,
            "AUTO answers without an index it cannot use"
        );
    }
}

#[test]
fn the_rows_a_filter_leaves_are_read_where_that_costs_less_or_no_index_may_choose() {
    use {Cheaper::*, SortedBy::*};
    for sorted_by in [Distance, Rank] {
        for cheaper in [ReadingRows, Searching] {
            assert!(!read_rows(Indexed, sorted_by, cheaper), "INDEXED searches");
        }
        assert!(read_rows(Auto, sorted_by, ReadingRows));
        assert!(!read_rows(Auto, sorted_by, Searching));
    }
    for cheaper in [ReadingRows, Searching] {
        assert!(
            read_rows(Exact, Rank, cheaper),
            "an exact order by rank needs the rank of every row the filter leaves"
        );
    }
    assert!(read_rows(Exact, Distance, ReadingRows));
    assert!(!read_rows(Exact, Distance, Searching));
}
