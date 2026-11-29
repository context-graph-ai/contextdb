//! Extends readers.rs's one-moment test.
mod support;
use contextdb::{Database, Error, ReadSession, params};

/// A session through `db` answering from the newest commit now, as long as it is kept.
fn pinned(db: &Database) -> ReadSession {
    let session = db.read_session(Default::default()).unwrap();
    session.into_one_moment().unwrap()
}

#[test]
fn a_pinned_moment_survives_changes_and_reopen_under_the_handles_memory_cap() {
    let folder = support::folder("pinned-moment-cap");
    let db = support::open(&folder);
    support::declare(&db);
    support::insert_together(&db, 1..=3);
    let snapshot = pinned(&db);
    let receipt = snapshot.committed_watermark().unwrap();
    assert_eq!(receipt, db.committed_watermark().unwrap());
    support::run(&db, "UPDATE t SET name = 'changed' WHERE id = 2");
    support::run(&db, "DELETE FROM t WHERE id = 1");
    let sql = "SELECT id, name, tag FROM t ORDER BY id";
    assert!(pinned(&db).committed_watermark().unwrap() > receipt);
    support::close(db);
    let db = support::open_limited(&folder, 16 << 20);
    support::run(&db, "DELETE FROM t WHERE id <= 3");
    support::insert(&db, 4..=4);
    support::cycle(&db);
    assert_eq!(snapshot.committed_watermark().unwrap(), receipt);
    let after = snapshot.execute(sql, &params! {}).unwrap();
    assert_eq!(after.rows(), (1..=3).map(support::row).collect::<Vec<_>>());
    let q = params! {"body" => "x".repeat(17 << 20)};
    let read = || snapshot.execute("SELECT $body FROM t WHERE id = 1", &q);
    // The first run records the statement's form.
    let (_, before) = (read(), support::memory_used(&snapshot));
    let refused = read();
    assert_eq!(
        support::memory_used(&snapshot),
        before,
        "a refused read allocates nothing"
    );
    assert!(matches!(refused, Err(Error::MemoryBudgetExceeded { .. })));
    assert_eq!(support::ids(&db, "SELECT id FROM t ORDER BY id"), [4]);
    // One moment, by file or through the writer: a later commit is not seen.
    let seen = |s: &contextdb::ReadSession| {
        let key = [contextdb::Value::Int64(4)];
        let versions = s.row_versions("t", &key, 4).unwrap();
        let (rows, ddl) = (s.execute(sql, &params! {}).unwrap(), s.declaration("t"));
        format!("{:?}", (rows.rows(), ddl.unwrap(), versions.rows.rows()))
    };
    let file = contextdb::ReadSession::open(&folder, Default::default());
    for (n, one) in [file, db.read_session(Default::default())]
        .into_iter()
        .enumerate()
    {
        let one = one.unwrap().into_one_moment().unwrap();
        let before = seen(&db.read_session(Default::default()).unwrap());
        support::run(&db, &format!("ALTER TABLE t ADD COLUMN c{n} TEXT"));
        support::run(&db, &format!("UPDATE t SET name = 'moved{n}' WHERE id = 4"));
        assert_eq!(seen(&one), before, "row, declaration and versions");
    }
}

#[test]
fn a_snapshot_searches_the_vectors_of_its_own_moment() {
    let db = support::open(&support::folder("snapshot-vectors"));
    support::declare_docs(&db, 4, "PARTITION_KEY (ctx) INDEXING_THRESHOLD 4");
    support::load_docs(&db, 1..=10, "a", |n| support::vector(n, 4));
    let query = support::vector(3, 4);
    let kept = support::stored(&db, support::DOCS).nearest(|_| true, &query, 10);
    let snapshot = pinned(&db);
    support::run(&db, "DELETE FROM docs WHERE id <= 5");
    support::insert_doc(&db, 11, "a", Some(query.clone())).unwrap();
    support::maintenance(&db);
    let at = |mode| {
        let sql = support::by_mode(None, mode, 10);
        let found = snapshot.execute(&sql, &params! {"q" => query.clone()});
        (found, sql)
    };
    let [(exact, sql), (auto, _)] = ["EXACT", "AUTO"].map(at);
    let (exact, auto) = (exact.unwrap(), auto.unwrap());
    for (mode, found) in [("EXACT", &exact), ("AUTO", &auto)] {
        support::assert_same_rows(&support::found(found, &sql), &kept, mode);
    }
    assert_eq!(auto.distance_evaluations(), exact.distance_evaluations());
    support::assert_indexed_refused(
        at("INDEXED").0,
        "a snapshot taken while the index was behind",
    );
    support::search(&db, &support::by_mode(None, "INDEXED", 5), &query).expect("rebuilt");
}
