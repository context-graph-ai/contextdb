//! Kills, failed writes and damaged files for the subject of `behaviour/schema_shared.rs`.

use crate::support;
use crate::support::schema_shared::*;
use contextdb::Error;

#[test]
fn a_declaration_whose_storage_commit_is_refused_leaves_the_schema_as_it_was() {
    let folder = support::folder("declaration-refused");
    let db = support::open(&folder);
    support::declare(&db);
    support::insert(&db, 1..=3);
    let names = support::names(&db);
    let meta = db.table_meta("t").unwrap().columns.len();
    // Under a limit below the file's size, a declaration of two megabytes of text is refused.
    let bytes = std::fs::metadata(folder.join("data")).unwrap().len();
    db.set_disk_limit(bytes / 2).unwrap();
    let text = support::letters(3, 2 << 20);
    let create = format!("CREATE TABLE big (id INTEGER PRIMARY KEY, note TEXT DEFAULT '{text}')");
    let alter = format!("ALTER TABLE t ADD COLUMN note TEXT DEFAULT '{text}'");
    for (what, sql) in [("a new table", create), ("a new column", alter)] {
        let error = support::refusal(&db, &sql);
        assert!(
            matches!(error, Error::DiskLimitExceeded { .. }),
            "{what}: the declaration was refused as {error:?}, not for the disk limit"
        );
        assert_eq!(
            support::names(&db),
            names,
            "{what}: a refused declaration leaves the tables of the schema as they were"
        );
        assert_eq!(
            db.table_meta("t").unwrap().columns.len(),
            meta,
            "{what}: a refused declaration leaves the columns of a table as they were"
        );
        support::assert_rows_are(&db, 1..=3);
    }
    assert!(
        matches!(
            support::refusal(&db, "SELECT * FROM big"),
            Error::TableNotFound { .. }
        ),
        "a table whose declaration was refused does not exist"
    );
    db.set_disk_limit(contextdb::DiskLimit::Unlimited).unwrap();
    support::run(&db, "CREATE TABLE big (id INTEGER PRIMARY KEY, note TEXT)");
    support::run(&db, "ALTER TABLE t ADD COLUMN note TEXT");
    support::insert(&db, 4..=4);
    assert_eq!(count(&db, "t"), 4, "a write after the refusal is kept");
    let db = support::reopen(db, &folder);
    assert_eq!(count(&db, "t"), 4);
    assert_eq!(db.table_meta("t").unwrap().columns.len(), meta + 1);
}

#[test]
fn a_purge_whose_later_part_fails_leaves_the_schema_and_the_rows_as_they_were() {
    let folder = support::folder("purge-later-part-fails");
    let db = support::open(&folder);
    support::declare_docs(&db, 8, "INDEXING_THRESHOLD 100");
    support::load_docs(&db, 1..=40, "a", |n| support::gathered(n, 8));
    support::run(
        &db,
        "CREATE TABLE other (id INTEGER PRIMARY KEY, n INTEGER)",
    );
    support::run(&db, "INSERT INTO other VALUES (1, 1), (2, 2)");
    let names = support::names(&db);
    let vectors = |db: &contextdb::Database| indexes(db, "docs").0;
    assert_eq!(vectors(&db), 40);
    // The first part removes 20 rows; the second divides by zero on its first row.
    let error = support::refusal(
        &db,
        "PURGE FROM docs WHERE id <= 20, other WHERE 1 / (id - 1) = 1",
    );
    assert!(
        !matches!(error, Error::TableNotFound { .. }),
        "the later part must fail while it runs, not when it is named: {error:?}"
    );
    assert_eq!(support::names(&db), names, "the schema is as it was");
    assert_eq!(count(&db, "docs"), 40, "the first part removed nothing");
    assert_eq!(count(&db, "other"), 2, "the later part removed nothing");
    assert_eq!(vectors(&db), 40, "the vector count is as it was");
    // The same purge with a part that succeeds removes the rows of both, and the count follows.
    support::run(&db, "PURGE FROM docs WHERE id <= 20, other WHERE id = 1");
    assert_eq!(count(&db, "docs"), 20);
    assert_eq!(
        count(&db, "other"),
        1,
        "the second table's part removed its row"
    );
    assert_eq!(
        vectors(&db),
        20,
        "the count follows the rows a purge removes"
    );
}
