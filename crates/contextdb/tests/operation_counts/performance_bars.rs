//! The operations counted for the subject of `limits/performance_bars.rs`.

use crate::support;
use crate::support::performance_bars::*;
use contextdb::{Database, ReadSession, params};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering::SeqCst},
};

#[test]
fn imports_and_one_row_commits_keep_their_counted_write_bounds() {
    let folder = support::folder("consumer-write-pages");
    let counts = Arc::new([AtomicU64::new(0), AtomicU64::new(0)]);
    let mut options = support::clock_options(Arc::new(support::At(Arc::default())));
    options.storage = Some(support::storage({
        let counts = counts.clone();
        move |call| match call {
            support::Call::Write(at, bytes) => {
                counts[0].fetch_add((at % 4096 + bytes.len() as u64).div_ceil(4096), SeqCst);
            }
            support::Call::Sync => {
                counts[1].fetch_add(1, SeqCst);
            }
            _ => (),
        }
    }));
    let db = support::open_with(&folder, options).unwrap();
    consumer(&db);
    let (mut work, mut imported, mut level) = (Vec::new(), None, Vec::new());
    // consumer_schema.sql: 87 tables, 9 passage indexes, 512-byte text and VECTOR(768); bounds count 4 KiB units written, including repeats.
    // Refill grows a compacted file, so its ceiling is above the import's: 1,835 writes under the
    // 0.05/0.02 defaults. Lowest-address recovery bookkeeping lets small stores shrink after
    // deletes.
    // Each statement form runs once before the first measure, so the capped statement record gains no line later.
    support::run(
        &db,
        "DELETE FROM event_search_passages WHERE passage_ordinal < 1001",
    );
    let find = |at: i64| {
        let sql = "SELECT id FROM event_search_passages ORDER BY vector_text <=> $q USE VECTOR EXACT LIMIT 1";
        db.execute(sql, &params! {"q" => support::vector(at, 768)})
            .unwrap()
    };
    // Passage `id` holds vector(id % 1000): after the one-row commit ids 1 and 1001 hold
    // vector(1), and in the second thousand 1001 and 2001 do. vector(2) is held by exactly one
    // row at every point (2, 2, then 1002), so every find reads one exact match and the peaks
    // compare like for like.
    let asked = 2;
    find(asked);
    // A one-row commit writes 32 pages. Each sealed row's slot record is kept in the vector part,
    // and the pending record carries the row's 776-byte slot. The commit saves its own event
    // after the newest saved one, which adds the page of the newest saved events (31 pages when
    // no event is saved).
    for (first, rows, pages) in [(1, 1000, 1815), (1001, 1, 32), (1002, 1000, 1835)] {
        if first == 1002 {
            support::run(
                &db,
                "DELETE FROM event_search_passages WHERE passage_ordinal < 1001",
            );
            support::maintenance(&db);
        }
        counts.iter().for_each(|c| c.store(0, SeqCst));
        let tx = db.transaction().unwrap();
        for id in first..first + rows {
            passage(&tx, id);
        }
        tx.commit().unwrap();
        imported.get_or_insert_with(|| support::data_file(&folder));
        let written = counts[0].load(SeqCst);
        work.push((rows, written, pages, counts[1].load(SeqCst)));
        let found = find(asked);
        assert_eq!(found.rows().len(), 1);
        level.push((support::memory_used(&db), found.peak_bytes()));
        for part in support::shown(
            &db,
            "SHOW VECTOR_PARTITIONS FOR event_search_passages.vector_text",
        ) {
            assert!(
                support::whole(&part, "unindexed_vectors") <= 328,
                "a commit left more than one block of unindexed vectors: 328 for a UUID key and 768 dimensions"
            );
        }
    }
    // One event row: a commit of no more pages than a passage's, with no large value or vector.
    let events = |db: &Database| {
        let rows = support::rows(db, "SHOW CONTENT_SIZE");
        rows.into_iter()
            .find(|r| r[0] == support::text("events"))
            .unwrap()
    };
    let before = events(&db);
    counts.iter().for_each(|c| c.store(0, SeqCst));
    db.execute("INSERT INTO events(id,context_id,connector_id,adapter_version,anchor_declaration_version,source_instance_ref,session_ref,source_event_key,source_position,seq,content_hash,anchor_count,anchor_set_hash,author,kind,render_role,coverage) VALUES($c,$c,'c','1','1','s','s','k','{}',1,'h',0,'h','a','k','r','full')", &params! {"c" => support::context(1)}).unwrap();
    let (pages, syncs) = (counts[0].load(SeqCst), counts[1].load(SeqCst));
    assert!(
        pages <= work[1].2 && syncs == 1,
        "pages {pages}, syncs {syncs}"
    );
    let after = events(&db);
    assert_eq!(
        [&after[2], &after[4], &after[5]],
        [&before[2], &before[4], &before[5]],
        "no large value, vector or block"
    );
    // A table of two vector columns: no one-row commit leaves either column a block of 336 unindexed or more (vectors_maintenance.rs:204-210).
    support::run(
        &db,
        "CREATE TABLE twin (id UUID PRIMARY KEY, a VECTOR(768), b VECTOR(768))",
    );
    for n in 1..=700 {
        db.execute(
            "INSERT INTO twin VALUES ($n, $v, $v)",
            &params! {"n" => support::context(n as u128), "v" => support::vector(n, 768)},
        )
        .unwrap();
        for part in support::shown(&db, "SHOW VECTOR_PARTITIONS") {
            let pending = support::whole(&part, "unindexed_vectors");
            assert!(pending <= 328, "after commit {n}: {pending} unindexed");
        }
    }
    println!("import-size {} bytes", imported.unwrap());
    // The second thousand, appended after the first, holds no more memory than the first did.
    assert!(
        level[2].0 <= level[0].0 && level[2].1 <= level[0].1,
        "memory and peak: {level:?}"
    );
    for (rows, written, pages, syncs) in &work {
        assert_eq!(*syncs, 1, "one durable commit: {work:?}");
        assert!(
            written <= pages,
            "rows, pages, bound, syncs: {work:?}; {rows} rows exceeded bound"
        );
    }
    support::close(db);
}

#[test]
fn a_readers_second_run_reuses_its_pages() {
    let folder = support::folder("reader-keeps-pages");
    let db = support::open_with_rows(&folder, 1..=1000);
    let (storage, bytes) = support::counting_bytes_read();
    let mut options = support::reader_options(None);
    options.storage = Some(storage);
    let reader = ReadSession::open_with_options(&folder, options).unwrap();
    bytes.store(0, SeqCst);
    let sql = "SELECT id,name,tag FROM t ORDER BY id LIMIT 100";
    let cold = support::run(&reader, sql);
    let first = bytes.swap(0, SeqCst);
    let warm = support::run(&reader, sql);
    let second = bytes.load(SeqCst);
    assert_eq!(cold.rows(), warm.rows());
    assert!(
        first > second.saturating_mul(2),
        "cold {first} bytes, warm {second}: no page reuse"
    );
    support::close(db);
}
