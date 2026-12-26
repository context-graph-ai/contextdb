use super::{BASE_CUSHION_BYTES, Quota};
use crate::types::{Ceiling, Error};

/// A quota with `room` bytes left after its cushion, and what it counts as used when new.
fn quota_with_room(room: u64) -> (Quota, u64) {
    let limit = BASE_CUSHION_BYTES + room;
    let quota = Quota::new(Ceiling::Bytes(limit)).expect("a limit that holds the cushion");
    assert_eq!(quota.ceiling(), Ceiling::Bytes(limit));
    let baseline = quota.used();
    (quota, baseline)
}

#[test]
fn a_refusal_names_what_was_asked_and_what_was_left_and_counts_nothing() {
    let (quota, baseline) = quota_with_room(100);
    let mut held = quota.lease(60, "sort").expect("60 of 100");
    for refusal in [quota.lease(41, "sort").err(), held.grow(41).err()] {
        match refusal {
            Some(Error::MemoryLimitExceeded {
                operation: "sort",
                requested_bytes: 41,
                available_bytes: 40,
                limit_bytes,
                ..
            }) => assert_eq!(limit_bytes, BASE_CUSHION_BYTES + 100),
            other => panic!("41 bytes of 40 gave {other:?}"),
        }
    }
    assert_eq!((held.bytes(), quota.used()), (60, baseline + 60));
    held.grow(40).expect("exactly what was left");
}

#[test]
fn a_limit_below_what_is_in_use_is_refused_and_the_old_one_stays() {
    assert!(Quota::new(Ceiling::Bytes(BASE_CUSHION_BYTES - 1)).is_err());
    let (quota, baseline) = quota_with_room(100);
    let held = quota.lease(60, "result").expect("60 of 100");
    match quota.set_ceiling(Ceiling::Bytes(baseline + 59)) {
        Err(Error::MemoryLimitExceeded {
            requested_bytes,
            available_bytes,
            ..
        }) => assert_eq!(
            (requested_bytes, available_bytes),
            (baseline + 60, baseline + 59)
        ),
        other => panic!("a limit one byte below what is in use gave {other:?}"),
    }
    assert_eq!(quota.ceiling(), Ceiling::Bytes(BASE_CUSHION_BYTES + 100));
    quota
        .set_ceiling(Ceiling::Bytes(baseline + 60))
        .expect("exactly what is in use");
    assert!(quota.lease(1, "result").is_err());
    quota.set_ceiling(Ceiling::Unlimited).expect("no ceiling");
    assert_eq!(quota.ceiling(), Ceiling::Unlimited);
    drop(held);
    assert_eq!(quota.used(), baseline);
}

#[test]
fn a_lower_limit_holds_leases_while_it_commits_and_shows_the_limit_in_force() {
    let (quota, baseline) = quota_with_room(100);
    let held = quota.lease(60, "result").expect("60 of 100");
    assert!(
        quota
            .enforce_during_save(Ceiling::Bytes(baseline + 59))
            .is_err()
    );
    assert!(
        quota.lease(40, "result").is_ok(),
        "a refused hold holds nothing"
    );
    // While a lower limit commits, no lease takes past it and the limit shown is the old one.
    let lowering = quota
        .enforce_during_save(Ceiling::Bytes(baseline + 70))
        .expect("above what is held");
    assert!(quota.lease(11, "result").is_err());
    assert_eq!(quota.ceiling(), Ceiling::Bytes(baseline + 100));
    drop(lowering);
    assert!(
        quota.lease(11, "result").is_ok(),
        "the hold ends with its guard"
    );
    drop(held);
}

// The default limit is a quarter of what the process may use, never below the door's floor,
// and 2 GiB where that is unknown; a process allowed 32 MiB gets the floor, not 8 MiB. The floor
// of a 9 GiB file is 1,536 KiB above an empty one's, and a process allowed 32 MiB gets that.
#[test]
fn a_process_allowed_32_mib_gets_the_floor_as_its_default() {
    let floor = (10 << 20) + (768 << 10);
    for floor in [floor, floor + (1536 << 10)] {
        assert_eq!(
            super::default_writer_memory_limit_bytes(Some(32 << 20), floor),
            floor
        );
    }
    assert_eq!(
        super::default_writer_memory_limit_bytes(None, floor),
        2 << 30
    );
    assert_eq!(
        super::default_writer_memory_limit_bytes(Some(64 << 30), floor),
        16 << 30
    );
}

#[test]
fn page_cache_bounds_under_unlimited_and_shares() {
    use super::{reader_ceiling, reader_page_cache_bytes, writer_page_cache_bytes};
    use crate::types::MemoryLimit;
    use MemoryLimit::{Default, Unlimited};

    let writers = [
        (Unlimited, 8 << 20),
        (Default, 8 << 20),
        (MemoryLimit::from_gib(1), 256 << 20),
    ];
    for (limit, bytes) in writers {
        assert_eq!(writer_page_cache_bytes(limit), bytes, "{limit:?}");
    }
    let readers = [
        (Unlimited, None, 8 << 20),
        (Unlimited, Some(50), 8 << 20),
        (Unlimited, Some(100), 8 << 20),
        (Unlimited, Some(0), 0),
        (Default, None, 8 << 20),
        (
            Default,
            Some(10),
            (16 << 20) / 100 * 10 + (16 << 20) % 100 * 10 / 100,
        ),
        (Default, Some(50), 8 << 20),
        (MemoryLimit::from_mib(64), Some(50), 32 << 20),
    ];
    for (limit, share, bytes) in readers {
        let cache = reader_page_cache_bytes(reader_ceiling(limit), share);
        assert_eq!(cache, bytes, "{limit:?} {share:?}");
    }
}
