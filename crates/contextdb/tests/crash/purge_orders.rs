//! Kills, failed writes and damaged files for the subject of `behaviour/purge_orders.rs`.

use crate::support;
use crate::support::purge_orders::*;
use contextdb::{Error, params};
use support::*;

/// An answer another program moved to `spill/`: the PURGE empties it, whether that program still
/// has its cursor open or was killed before.
#[test]
fn a_purge_empties_the_working_rows_of_another_program_alive_or_killed() {
    let words = letters(41, 60);
    if let Some(role) = role() {
        let reader = open_reader(&role.folder, Some(16 << 20));
        let big = params! {"big" => letters(1, 512 << 10)};
        let sql = "SELECT DISTINCT id, name, $big FROM t";
        let mut cursor = reader.open_cursor(sql, &big).unwrap();
        cursor.fetch(std::num::NonZeroUsize::new(1)).unwrap();
        say("holding");
        hear();
        let cut = cursor.fetch(None).unwrap_err();
        assert!(matches!(cut, Error::AuthoritativeErasure), "{cut:?}");
        say("cut off");
        return;
    }
    let test = "a_purge_empties_the_working_rows_of_another_program_alive_or_killed";
    for killed in [false, true] {
        let folder = folder(&format!("purge-other-work-{killed}"));
        let db = open(&folder);
        declare(&db);
        insert_together(&db, 1..=60);
        run(&db, &format!("UPDATE t SET name = '{words}'"));
        let mut child = Child::start(test, "reader", &folder);
        child.expect("holding");
        if killed {
            child.kill();
        }
        let kept = || {
            let work = folder.join("spill");
            let stores = listing(&work).into_iter();
            let read = |name| std::fs::read(work.join(name).join("data")).unwrap_or_default();
            stores.map(read).any(|bytes| has(&bytes, words.as_bytes()))
        };
        assert!(kept(), "the answer is in spill/ before");
        run(&db, "PURGE FROM t");
        assert!(!kept(), "the erased rows stay in spill/ (killed: {killed})");
        if !killed {
            child.tell("go");
            child.expect("cut off");
        }
    }
}

/// A row erased while an index is being built stands in a block of the partition and in one the
/// build wrote. When the build's own record is gone the PURGE erases both all the same.
fn purge_erases_lost_build(phase: u8) {
    const GONE: [i64; 4] = [5, 300, 500, 590];
    let keys = GONE.map(support::records::key_of);
    // The numbers of each erased vector, as the blocks of a closed store have them.
    let copies = |folder: &std::path::Path| -> Vec<Vec<u8>> {
        let records = raw::vector_records(folder);
        let blocks = records.iter().filter(|(key, _)| key[0] == 0);
        let slots = blocks.flat_map(|(_, block)| support::records::slots_of(block, 512));
        let gone = slots.filter(|(key, _)| keys.iter().any(|gone| gone == key));
        gone.map(|(_, slot)| slot[8..].to_vec()).collect()
    };
    let folder = build_without_record("missing-build-purged", phase);
    let before = copies(&folder);
    assert!(before.len() >= GONE.len(), "the search finds them before");
    if (3..=5).contains(&phase) {
        let twice = 2 * GONE.len();
        assert_eq!(before.len(), twice, "the build has written its own copies");
    }
    let db = open(&folder);
    let purged = run(&db, "PURGE FROM docs WHERE id IN (5, 300, 500, 590)");
    assert_eq!(purged.rows_affected(), 4);
    close(db);
    assert_eq!(
        copies(&folder).len(),
        0,
        "no block keeps a vector of an erased row, whatever the lost build wrote"
    );
    let db = open(&folder);
    let after = folder.join("after");
    db.export_snapshot(&after).unwrap();
    let file = std::fs::read(after.join("data")).unwrap();
    assert!(
        before.iter().all(|numbers| !has(&file, numbers)),
        "the numbers of an erased vector are nowhere in the file"
    );
    db.verify().expect("the PURGE leaves a sound store");
}

/// One test for each of the phases of building an index, which gives `$check` its number.
macro_rules! in_phases {
    ($check:ident: $($name:ident $phase:literal,)*) => {$(
        #[test]
        fn $name() { $check($phase); }
    )*};
}

in_phases! {
    purge_erases_lost_build:
    a_purge_erases_what_a_build_lost_when_training_wrote 0,
    a_purge_erases_what_a_build_lost_when_assigning_wrote 1,
    a_purge_erases_what_a_build_lost_when_writing_groups_wrote 2,
    a_purge_erases_what_a_build_lost_when_measuring_the_gap_wrote 3,
    a_purge_erases_what_a_build_lost_when_measuring_the_width_wrote 4,
    a_purge_erases_what_a_build_lost_when_put_in_force_wrote 5,
    a_purge_erases_what_a_build_lost_when_removing_departed_rows_wrote 6,
}
