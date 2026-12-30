//! The right answers and refusals for the subject of `limits/memory.rs`.

use crate::support;
use crate::support::memory_helpers::*;
use contextdb::params;

#[test]
fn rows_that_wait_on_disk_for_their_order_keep_every_clue() {
    let folder = support::folder("memory-best-match-disk");
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
    );
    let tx = db.transaction().unwrap();
    for id in 1..=5_000_i64 {
        let note = params! { "id" => id, "body" => format!("red {}", "x".repeat(1_900)) };
        tx.execute("INSERT INTO notes VALUES ($id, $body)", &note)
            .unwrap();
    }
    tx.commit().unwrap();
    support::run(&db, "CREATE INDEX notes_words ON notes USING words (body)");
    // All fit equally well, so the 2,000 lowest keys are lifted: 100 is the nearest of them and 2,000
    // the farthest. The others have the whole fit and nothing of the nearness.
    let far = |id: i64| match id {
        ..=2_000 => (id - 100).abs() as f64 / 1_900.0,
        _ => 1.0,
    };
    let mut wanted: Vec<_> = (1..=5_000).map(|id| (id, Some(far(id)))).collect();
    wanted.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap());
    let reader = support::open_reader(&folder, Some(16 * MIB));
    let clues = "best_match(body <@> 'red', id <-> 100)";
    let sql = format!("SELECT id, {clues}, body FROM notes ORDER BY {clues}");
    let mut cursor = reader.open_cursor(&sql, &params! {}).unwrap();
    let mut rows = Vec::new();
    loop {
        let page = cursor.fetch(None).unwrap().rows().to_vec();
        if page.is_empty() {
            break;
        }
        if rows.is_empty() {
            let kept = support::listing(&folder.join("spill"));
            assert!(!kept.is_empty(), "10 MB of texts wait in `spill/`");
        }
        rows.extend(page.into_iter().map(|row| row[..2].to_vec()));
    }
    support::assert_numbers(&rows, &wanted, "by nearness, then by key");
}

#[test]
fn rows_that_wait_on_disk_count_for_each_of_two_questions_of_one_text() {
    let (folder, db) = notes_past_the_memory("memory-two-questions-disk");
    support::run(&db, "CREATE INDEX notes_words ON notes USING words (body)");
    let reader = support::open_reader(&folder, Some(16 * MIB));
    let clues = "best_match(body <@> 'red', body <@> 'blue')";
    let sql = format!("SELECT id, {clues}, page FROM notes ORDER BY {clues}");
    let mut cursor = reader.open_cursor(&sql, &params! {}).unwrap();
    let mut rows = Vec::new();
    loop {
        let page = cursor.fetch(None).unwrap().rows().to_vec();
        if page.is_empty() {
            break;
        }
        if rows.is_empty() {
            let kept = support::listing(&folder.join("spill"));
            assert!(!kept.is_empty(), "18 MB of pages wait in `spill/`");
        }
        rows.extend(page.into_iter().map(|row| row[..2].to_vec()));
    }
    // All fit `red` equally well, which is 0 off the best. The last is the best for `blue` too, and
    // the others lack that word, which is a whole 1.
    let mut wanted = vec![(36, Some(0.0))];
    wanted.extend((1..=35).map(|id| (id, Some(1.0))));
    support::assert_numbers(&rows, &wanted, "both words, then by key");
}
