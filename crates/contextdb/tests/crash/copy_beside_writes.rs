//! Kills, failed writes and damaged files for the subject of `behaviour/store/copy_beside_writes.rs`.

use crate::support::copy_beside_writes::*;
use crate::support::{self, Child};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

#[test]
fn a_purge_whose_writer_died_before_it_ended_the_readers_makes_a_copy_start_over() {
    const TEST: &str = "copy_beside_writes::a_purge_whose_writer_died_before_it_ended_the_readers_makes_a_copy_start_over";
    if let Some(role) = support::role() {
        return purges_when_told(&role.folder);
    }
    let around = support::folder("purge-by-a-dead-writer");
    let (folder, dest) = (around.join("store"), around.join("copy"));
    support::close(Arc::into_inner(three_rows(&folder, Default::default())).unwrap());
    let mut writer = Child::start(TEST, "writer", &folder);
    writer.expect("open");
    let writer = Mutex::new(writer);
    let watched = around.clone();
    let (session, restarts) = copying(&folder, move || being_filled(&watched), {
        let first = AtomicBool::new(true);
        move || {
            if !first.swap(false, SeqCst) {
                return;
            }
            let mut writer = writer.lock().unwrap();
            writer.ask("purge", "saving");
            writer.ask("save", "durable");
            writer.ask("show", "saved");
            writer.kill();
        }
    });
    let report = session
        .export_snapshot(&dest)
        .expect("a PURGE does not end a copy");
    let copy = support::open(&dest);
    assert_eq!(
        support::ids(&copy, "SELECT id FROM t"),
        [3],
        "the PURGE was saved, so no copy made after it holds an erased row"
    );
    support::close(copy);
    assert_eq!(report.started_over, 1, "once for the PURGE");
    assert_eq!(*restarts.heard.lock().unwrap(), [1]);
}
