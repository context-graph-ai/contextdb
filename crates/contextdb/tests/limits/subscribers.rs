//! The memory and disk limits for the subject of `behaviour/subscribers.rs`.

use crate::support;
use support::*;

#[test]
fn a_commit_summary_is_charged_until_its_last_copy_drops() {
    // A table whose name is the longest a name may be, 63 bytes.
    let name = "n".repeat(63);
    let folder = folder("observers-summary-charged");
    let db = open_limited(&folder, 16 << 20);
    run(
        &db,
        &format!("CREATE TABLE \"{name}\" (id INT PRIMARY KEY)"),
    );
    let hear = db.subscribe_with_capacity(1).unwrap();
    run(&db, &format!("INSERT INTO \"{name}\" VALUES (1)"));
    let notice = hear.try_recv().expect("the commit is heard");
    assert_eq!(notice.tables_changed(), std::slice::from_ref(&name));
    let (kept, held) = (notice.clone(), used(&db));
    drop(notice);
    assert_eq!(used(&db), held, "a copy keeps the charge");
    drop(kept);
    let given = held - used(&db);
    let made = 2 * size_of::<usize>() + size_of::<String>() + name.len();
    assert!(
        given >= made,
        "the last copy gives back the whole charge, {given} bytes, of what was made, {made}"
    );
}
