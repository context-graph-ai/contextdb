// ---- scope labels ----

#[test]
fn a_simple_label_is_checked_when_a_row_is_written_and_hides_no_row() {
    let db = support::open(&support::folder("visibility-simple-label"));
    support::run(
        &db,
        "CREATE TABLE memos (id INTEGER PRIMARY KEY, label TEXT SCOPE_LABEL ('public', \
         'internal'), payload TEXT)",
    );
    let new = |id: i64, label: &str| {
        format!("INSERT INTO memos (id, label, payload) VALUES ({id}, {label}, 'new')")
    };
    support::run(&db, &new(1, "'public'"));
    support::run(&db, &new(2, "'internal'"));
    let memos = "SELECT id, label, payload FROM memos ORDER BY id";
    let public = with_labels(&db, &["public"]);
    let other = with_labels(&db, &["other"]);

    // The simple form has no read side: a handle with labels reads every row, by key too.
    assert_eq!(seen(&public, "memos", "ORDER BY id"), [1, 2]);
    assert_eq!(seen(&public, "memos", "WHERE id = 2"), [2]);

    // It writes rows under a label the table lists and the handle holds.
    assert_eq!(changed(&public, &new(3, "'public'")), 1);
    let renamed = "UPDATE memos SET payload = 'uno' WHERE id = 1";
    assert_eq!(changed(&public, renamed), 1);
    let before = support::rows(&db, memos);
    // Refused: a label the table lists and the handle does not hold, a label the handle
    // holds and the table does not list, and no label.
    for (handle, id, label) in [
        (&public, 4, "'internal'"),
        (&other, 5, "'other'"),
        (&public, 6, "NULL"),
    ] {
        refused(handle, &new(id, label), Rule::Label, "memos");
        support::assert_same_rows(&support::rows(&db, memos), &before, label);
    }
    // Refused: a row it reads and may not write, changed, relabelled or removed.
    for sql in [
        "UPDATE memos SET payload = 'dos' WHERE id = 2",
        // Setting the value the row holds is the same write to the same row.
        "UPDATE memos SET payload = 'new' WHERE id = 2",
        "INSERT INTO memos (id, label, payload) VALUES (2, 'public', 'x') \
         ON CONFLICT (id) DO UPDATE SET payload = 'dos'",
        "INSERT INTO memos (id, label, payload) VALUES (2, 'public', 'x') \
         ON CONFLICT (id) DO UPDATE SET payload = 'new'",
        "UPDATE memos SET label = 'internal' WHERE id = 1",
        "DELETE FROM memos WHERE id = 2",
        "DELETE FROM memos",
    ] {
        refused(&public, sql, Rule::Label, "memos");
        support::assert_same_rows(&support::rows(&db, memos), &before, sql);
    }
    // The handle with no labels writes a row with none.
    assert_eq!(changed(&db, &new(7, "NULL")), 1);
    assert_eq!(seen(&db, "memos", "ORDER BY id"), [1, 2, 3, 7]);
}

/// A label this long is kept beside its row.
#[test]
fn a_long_label_decides_whether_a_saved_row_with_the_key_is_skipped_or_refused() {
    let db = support::open(&support::folder("visibility-long-label"));
    let long = "private".repeat(1500);
    support::run(
        &db,
        &format!(
            "CREATE TABLE briefs (id INTEGER PRIMARY KEY, label TEXT SCOPE_LABEL_READ ('{long}', \
             'public') WRITE ('{long}', 'public'))"
        ),
    );
    support::run(&db, &format!("INSERT INTO briefs VALUES (1, '{long}')"));
    let insert = |label: &str| {
        let sql = format!("INSERT INTO briefs VALUES (1, '{label}') ON CONFLICT DO NOTHING");
        let answer = with_labels(&db, &[label]).execute(&sql, &params! {});
        let answer = answer.map(|answer| answer.rows_affected());
        answer.map_err(|error| error.name())
    };
    assert_eq!(insert(&long), Ok(0), "it holds the label, so it sees row 1");
    assert_eq!(
        insert("public"),
        Err("UniqueViolation"),
        "it does not hold the label, so it is not told of a row it skips"
    );
}

#[test]
fn a_label_with_a_read_side_hides_rows_and_is_checked_when_a_row_is_written() {
    let db = support::open(&support::folder("visibility-split-label"));
    // Read under 'public' and 'internal'; written under 'internal' and 'draft'.
    support::run(
        &db,
        "CREATE TABLE briefs (id INTEGER PRIMARY KEY, label TEXT SCOPE_LABEL_READ ('public', \
         'internal') WRITE ('internal', 'draft'), payload TEXT)",
    );
    let new = |id: i64, label: &str| {
        format!("INSERT INTO briefs (id, label, payload) VALUES ({id}, {label}, 'new')")
    };
    for (id, label) in [
        (1, "'public'"),
        (2, "'internal'"),
        (3, "'draft'"),
        (4, "NULL"),
    ] {
        support::run(&db, &new(id, label));
    }
    let all = "ORDER BY id";
    let briefs = "SELECT id, label, payload FROM briefs ORDER BY id";

    // A row is read under a label the table lists for reading and the handle holds: 'draft'
    // is no label the table is read under, whoever holds it.
    let reads: [(&[&str], &[i64]); 7] = [
        (&["public"], &[1]),
        (&["internal"], &[2]),
        (&["public", "internal"], &[1, 2]),
        (&["draft"], &[]),
        (&["public", "internal", "draft"], &[1, 2]),
        (&["other"], &[]),
        (&[], &[]),
    ];
    for (names, wanted) in reads {
        let handle = with_labels(&db, names);
        assert_eq!(seen(&handle, "briefs", all), wanted, "labels {names:?}");
    }
    // A handle that declares no label is not narrowed by a table's labels.
    assert_eq!(seen(&in_contexts(&db, &[1]), "briefs", all), [1, 2, 3, 4]);
    assert_eq!(seen(&db, "briefs", all), [1, 2, 3, 4]);

    // Named by key, a row under a label the handle may not read is not there: one it does not
    // hold, one the table is not read under, and a row with no label.
    let every = with_labels(&db, &["public", "internal", "draft"]);
    let public = with_labels(&db, &["public"]);
    for (handle, id) in [(&public, 2), (&every, 3), (&every, 4)] {
        let by_key = format!("SELECT payload FROM briefs WHERE id = {id}");
        assert_nothing_there(handle, &by_key, &params! {});
    }
    assert_eq!(seen(&every, "briefs", "WHERE id = 2"), [2]);

    // Written under a label the table lists for writing and the handle holds, though a row
    // under 'draft' cannot be read back.
    assert_eq!(changed(&every, &new(5, "'internal'")), 1);
    assert_eq!(changed(&every, &new(6, "'draft'")), 1);
    let renamed = "UPDATE briefs SET payload = 'dos' WHERE id = 2";
    assert_eq!(changed(&every, renamed), 1);
    assert_eq!(seen(&every, "briefs", all), [1, 2, 5]);
    // A hidden row is not matched, whatever label it is under.
    let hidden = "UPDATE briefs SET payload = 'tres' WHERE id = 3";
    assert_eq!(changed(&every, hidden), 0);
    assert_eq!(changed(&every, "DELETE FROM briefs WHERE id = 6"), 0);

    let before = support::rows(&db, briefs);
    // Refused: 'public' is read and not written; 'internal' is written and `public` does not
    // hold it; and no label.
    for (handle, id, label) in [
        (&every, 7, "'public'"),
        (&public, 8, "'internal'"),
        (&public, 9, "NULL"),
    ] {
        refused(handle, &new(id, label), Rule::Label, "briefs");
        support::assert_same_rows(&support::rows(&db, briefs), &before, label);
    }
    for sql in [
        "UPDATE briefs SET payload = 'uno' WHERE id = 1",
        "DELETE FROM briefs WHERE id = 1",
        "UPDATE briefs SET label = 'public' WHERE id = 2",
    ] {
        refused(&every, sql, Rule::Label, "briefs");
        support::assert_same_rows(&support::rows(&db, briefs), &before, sql);
    }
    assert_eq!(seen(&db, "briefs", all), [1, 2, 3, 4, 5, 6]);
}

// ---- access-controlled rows, written ----

#[test]
fn a_principal_writes_only_rows_under_an_id_it_holds_a_grant_for() {
    let db = notes("visibility-grant-writes");
    let reader = named(&db, agent("report-reader"));
    let payloads = "SELECT id, acl_id, payload FROM notes ORDER BY id";

    note(&reader, 60, Some(1), Some(1)).expect("a new row under an id the principal holds");
    assert_eq!(ids(&reader, ALL_NOTES), [1, 3, 7, 60]);
    assert_eq!(
        changed(&reader, "UPDATE notes SET payload = 'mine' WHERE id = 60"),
        1
    );

    let before = support::rows(&db, payloads);
    // A new row under an id granted to somebody else, to nobody, and under no id.
    for (id, acl_number) in [(61_i64, Some(2)), (62, Some(3)), (63, None)] {
        match note(&reader, id, Some(1), acl_number) {
            Err(Error::AclDenied { table }) => assert_eq!(table, "notes"),
            other => panic!("a new row under access id {acl_number:?} gave {other:?}"),
        }
        support::assert_same_rows(
            &support::rows(&db, payloads),
            &before,
            "after a refused insert",
        );
    }
    // A row it sees may not be moved under an id it does not hold.
    refused_with(
        &reader,
        "UPDATE notes SET acl_id = $acl WHERE id = 1",
        &params! { "acl" => acl(2) },
        Rule::Grant,
        "notes",
    );
    support::assert_same_rows(
        &support::rows(&db, payloads),
        &before,
        "after a refused update",
    );

    // Rows under other ids are not matched by its writes.
    assert_eq!(
        changed(&reader, "UPDATE notes SET payload = 'mine' WHERE id = 2"),
        0
    );
    assert_eq!(
        changed(&reader, "DELETE FROM notes WHERE id IN (2, 4, 5, 6)"),
        0
    );
    assert_eq!(changed(&reader, "DELETE FROM notes WHERE id >= 1"), 4);
    assert_eq!(ids(&db, ALL_NOTES), [2, 4, 5, 6]);
    assert_eq!(
        texts(&db, "SELECT payload FROM notes WHERE id = 2"),
        ["note-2"]
    );
}

// ---- a handle made from a narrowed handle ----

#[test]
fn a_handle_made_from_a_narrowed_handle_sees_no_more_than_it() {
    let db = items("visibility-narrowed-again");
    let one = in_contexts(&db, &[1]);
    // Asking for more Contexts, or for none, gives no more than the handle already has.
    let widened = one.scoped_with_contexts(context_set(&[1, 2]));
    assert_eq!(ids(&widened, ALL_ITEMS), [1, 3, 5, 7, 9, 11]);
    let undeclared = one.scoped_with_constraints(None, None, None);
    assert_eq!(ids(&undeclared, ALL_ITEMS), [1, 3, 5, 7, 9, 11]);
    for handle in [&widened, &undeclared] {
        assert_nothing_there(handle, "SELECT kind FROM items WHERE id = 2", &params! {});
    }
    // Asking for other Contexts leaves none.
    let other = one.scoped_with_contexts(context_set(&[2]));
    assert_eq!(ids(&other, ALL_ITEMS), [0_i64; 0]);
    // Narrowing a handle of two Contexts to one of them keeps that one.
    let both = in_contexts(&db, &[1, 2]);
    assert_eq!(
        ids(&both.scoped_with_contexts(context_set(&[2, 3])), ALL_ITEMS),
        [2, 4, 6, 8, 10, 12]
    );

    // A handle that names a principal keeps it: another name asked of it does not replace it.
    let store = notes("visibility-narrowed-again-notes");
    let reader = named(&store, agent("report-reader"));
    let renamed = reader.scoped_with_constraints(None, None, Some(human("ana")));
    assert_eq!(ids(&renamed, ALL_NOTES), [1, 3, 7]);
    let unnamed = reader.scoped_with_constraints(Some(context_set(&[1])), None, None);
    assert_eq!(ids(&unnamed, ALL_NOTES), [1]);
}
