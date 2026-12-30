//! The operations counted for the subject of `behaviour/readers/sessions.rs`.

use crate::support;
use contextdb::{ReadSession, params};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

#[test]
fn a_reader_does_the_same_counted_work_early_and_late_while_a_writer_never_stops() {
    let db = support::open(&support::folder("counted-early-late"));
    support::declare_docs(&db, 4, "PARTITION_KEY (ctx) INDEXING_THRESHOLD 4");
    support::load_docs(&db, 1..=200, "a", |n| support::vector(n, 4));
    support::run(&db, "CREATE TABLE other (id INTEGER PRIMARY KEY)");
    let reader = db.read_session(Default::default()).unwrap();
    let sql = support::by_mode(None, "EXACT", 5);
    let q = params! {"q" => support::vector(3, 4)};
    let counted = || {
        let result = reader.execute(&sql, &q).unwrap();
        (result.rows_examined(), result.distance_evaluations())
    };
    let early = counted();
    let (writing, heard) = std::sync::mpsc::channel();
    let stop = AtomicBool::new(false);
    let late = std::thread::scope(|scope| {
        scope.spawn(|| {
            for id in 1.. {
                support::run(&db, &format!("INSERT INTO other VALUES ({id})"));
                if id == 20 {
                    writing.send(()).unwrap();
                }
                if stop.load(Ordering::SeqCst) {
                    break;
                }
            }
        });
        heard.recv().unwrap();
        let late = counted();
        stop.store(true, Ordering::SeqCst);
        late
    });
    assert_eq!(late, early, "counted work grows with commits");
}

/// A reader reads the format lines again only for a commit it has not checked them for: a raise
/// is synced before the first commit holding anything new, so views of a checked commit read no
/// format line, and each new commit costs one read.
#[test]
fn a_reader_reads_the_format_lines_once_for_each_commit_it_comes_to_see() {
    let folder = support::folder("format-lines-per-commit");
    let db = support::open(&folder);
    support::declare(&db);
    support::insert(&db, 1..=3);
    let lines = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let mut options = support::reader_options(None);
    options.storage = Some(support::storage({
        let lines = lines.clone();
        move |call| match call {
            support::Call::Read(at, bytes) if at < 4096 && at + bytes.len() as u64 > 3840 => {
                lines.fetch_add(1, Ordering::SeqCst);
            }
            _ => {}
        }
    }));
    let reader = ReadSession::open_with_options(&folder, options).unwrap();
    let opened = lines.load(Ordering::SeqCst);
    assert!(opened > 0, "the open reads the lines");
    for (rows, said, read) in [
        (3, "five views of the first commit a reader sees", 1),
        (4, "five views after one new commit", 2),
    ] {
        if rows == 4 {
            support::insert(&db, 4..=4);
        }
        for _ in 0..5 {
            assert_eq!(support::int(&reader, "SELECT COUNT(*) FROM t"), rows);
        }
        let reads = lines.load(Ordering::SeqCst) - opened;
        assert_eq!(
            reads, read,
            "{said} read the lines {read} times since the open"
        );
    }
    support::close(db);
}
