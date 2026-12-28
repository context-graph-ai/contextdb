// ---- shared by the tests of this file ----

// ---- a commit of rows that a table's rules tie together ----

/// The body of a child: 3,400 bytes, of which the first 3,000 are the same for every child, so
/// that in the index over `body` the children differ only past what an entry keeps of a value.
fn body(n: i64) -> String {
    format!("{}{}", "m".repeat(3000), support::letters(n, 400))
}

/// The children before the commit of the test below and after it, as (id, parent, body).
fn children(committed: bool) -> Vec<(i64, i64, String)> {
    match committed {
        false => (1..=6).map(|n| (n, n % 2 + 1, body(n))).collect(),
        true => {
            let mut children: Vec<_> = (3..=6).map(|n| (n, n % 2 + 1, body(n))).collect();
            children[0].2 = body(103);
            children[1].1 = 3;
            children.extend((7..=18).map(|n| (n, n % 3 + 1, body(n))));
            children
        }
    }
}

/// A closed store with two parents and six children. A child references its parent, the table
/// keeps a count of the children of each parent, and `body` is indexed, by its words too. The six
/// stand in a block of the word index; 249 notes are pending in another.
fn store_with_children(name: &str) -> PathBuf {
    let folder = support::folder(name);
    let db = support::open(&folder);
    db.run_all(&[
        "CREATE TABLE parents (id INTEGER PRIMARY KEY)",
        "CREATE TABLE children (id INTEGER PRIMARY KEY, \
         parent_id INTEGER NOT NULL REFERENCES parents(id), body TEXT NOT NULL)",
        "CREATE INDEX children_parent ON children (parent_id)",
        "CREATE INDEX children_body ON children (body)",
        "ALTER TABLE children SET MAINTAIN COUNT (parent_id)",
        "INSERT INTO parents (id) VALUES (1), (2)",
    ]);
    let tx = db.transaction().expect("begin");
    for child in children(false) {
        insert_child(&tx, child).expect("insert a child");
    }
    tx.commit().expect("commit");
    db.run_all(&[
        "CREATE INDEX children_words ON children USING words (body)",
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
        "CREATE INDEX notes_words ON notes USING words (body)",
    ]);
    let tx = db.transaction().expect("begin");
    for id in 1..250 {
        let note = format!("INSERT INTO notes VALUES ({id}, 'a refund of {id}')");
        support::run(&tx, &note);
    }
    tx.commit().expect("commit the notes");
    support::close(db);
    folder
}

fn insert_child(
    on: &impl Run,
    (id, parent, body): (i64, i64, String),
) -> contextdb::Result<contextdb::QueryResult> {
    on.run(
        "INSERT INTO children (id, parent_id, body) VALUES ($id, $parent, $body)",
        &params! { "id" => id, "parent" => parent, "body" => body },
    )
}

/// Asserts that the store holds exactly these children and that everything kept beside the rows
/// says the same as the rows: the parent of every child is there, the kept count of each parent
/// is the number of its children and reads no row, every child is found by its body through
/// the index, alone and in the order of the bodies, and the word indexes hold what the rows say.
fn assert_children_are(db: &Database, wanted: &[(i64, i64, String)], when: &str) {
    db.verify()
        .unwrap_or_else(|error| panic!("{when}: the store is damaged: {error}"));
    let rows: Vec<Vec<Value>> = wanted
        .iter()
        .map(|(id, parent, body)| {
            vec![
                Value::Int64(*id),
                Value::Int64(*parent),
                support::text(body),
            ]
        })
        .collect();
    let found = support::rows(db, "SELECT id, parent_id, body FROM children ORDER BY id");
    support::assert_same_rows(&found, &rows, &format!("{when}: the children"));

    let parents = support::rows(db, "SELECT id FROM parents ORDER BY id");
    for parent in 1..=3_i64 {
        let children = wanted.iter().filter(|child| child.1 == parent).count();
        assert!(
            children == 0 || parents.contains(&vec![Value::Int64(parent)]),
            "{when}: parent {parent} is gone and {children} children name it"
        );
        let count = support::run(
            db,
            &format!("SELECT COUNT(*) FROM children WHERE parent_id = {parent}"),
        );
        assert_eq!(
            count.rows(),
            [[Value::Int64(children as i64)]],
            "{when}: the kept count of parent {parent}"
        );
        assert_eq!(count.rows_examined(), 0, "{when}: rows read by the count");
    }
    for (id, _, body) in wanted {
        let by_body = db
            .execute(
                "SELECT id FROM children WHERE body = $body",
                &params! { "body" => body.as_str() },
            )
            .expect("look a child up by its body");
        assert_eq!(
            by_body.rows(),
            [[Value::Int64(*id)]],
            "{when}: child {id} by its body"
        );
    }
    let mut by_body: Vec<&(i64, i64, String)> = wanted.iter().collect();
    by_body.sort_by(|a, b| a.2.cmp(&b.2));
    let in_order: Vec<[Value; 1]> = by_body
        .iter()
        .map(|child| [Value::Int64(child.0)])
        .collect();
    let found = support::rows(db, "SELECT id FROM children ORDER BY body");
    support::assert_same_rows(&found, &in_order, &format!("{when}: the children by body"));
}

#[test]
fn a_kill_inside_a_commit_keeps_references_counts_and_long_entries_with_their_rows() {
    if let Some(role) = support::role() {
        return one_commit_of_children(role);
    }
    let test = "a_kill_inside_a_commit_keeps_references_counts_and_long_entries_with_their_rows";
    // Run once to the end to learn which storage calls belong to the commit.
    let folder = store_with_children("kill-children-count");
    let (begins, calls, _) = learned(test, "writer", &folder, Some("committing"));
    assert!(calls > begins, "the commit made no write and no sync");
    assert_children_are(
        &support::open(&folder),
        &children(true),
        "after the whole commit",
    );
    let in_blocks = !support::word_records(&folder).is_empty();
    assert!(in_blocks, "the 250 notes stand in a block");

    let store = store_with_children("kill-children-source");
    for_each_stop(
        test,
        "writer",
        begins + 1..=calls,
        store,
        |k, folder, before| {
            let returned = before.iter().any(|line| line == "committed");

            // The store holds what it held before the commit, or everything the commit brought.
            let db = support::open(folder);
            let when = format!("killed at storage call {k}");
            let committed = match support::int(&db, "SELECT COUNT(*) FROM children") {
                6 if !returned => false,
                16 => true,
                rows => panic!(
                    "{when}: {rows} children are there; the commit had {}returned",
                    if returned { "" } else { "not " }
                ),
            };
            assert_children_are(&db, &children(committed), &when);
            let notes = support::int(&db, "SELECT COUNT(*) FROM notes");
            assert_eq!(
                notes,
                if committed { 250 } else { 249 },
                "{when}: the notes"
            );
            let parents = support::int(&db, "SELECT COUNT(*) FROM parents");
            assert_eq!(
                parents,
                if committed { 3 } else { 2 },
                "{when}: the parents"
            );

            // The store goes on from that state, and its rules with it.
            let mut wanted = children(committed);
            wanted.push((50, 1, body(50)));
            insert_child(&db, (50, 1, body(50))).expect("insert a child after reopening");
            assert_children_are(&db, &wanted, &format!("{when}, and one more child"));
            assert!(matches!(
                insert_child(&db, (51, 404, body(51))),
                Err(Error::ParentRowMissing { .. })
            ));
        },
    );
}

/// In one transaction adds a parent and twelve children, removes two children, gives one another
/// body and one another parent: half the block of the word index over the children departs, so it
/// is given back. The 250th pending note fills a block of the other. Announces `committing <n>`
/// with the storage calls made so far when the commit is about to begin, `committed` when it has
/// returned, and `calls <total>` once the store is closed.
fn one_commit_of_children(role: support::Role) {
    let (db, calls) = open_stopping(&role);
    let tx = db.transaction().expect("begin");
    support::run(&tx, "INSERT INTO parents (id) VALUES (3)");
    for child in children(true).split_off(4) {
        insert_child(&tx, child).expect("insert a child");
    }
    support::run(&tx, "DELETE FROM children WHERE id <= 2");
    tx.execute(
        "UPDATE children SET body = $body WHERE id = 3",
        &params! { "body" => body(103) },
    )
    .expect("change a body");
    support::run(&tx, "UPDATE children SET parent_id = 3 WHERE id = 4");
    support::run(&tx, "INSERT INTO notes VALUES (250, 'one more refund')");
    support::say(format!("committing {}", calls.load(Ordering::SeqCst)));
    tx.commit().expect("commit");
    support::say("committed");
    support::close(db);
    support::say(format!("calls {}", calls.load(Ordering::SeqCst)));
}

#[test]
fn a_kill_in_a_commit_with_an_event_route_keeps_rows_and_actions_together() {
    if let Some(role) = support::role() {
        // Rows 11 to 310 into an empty table: 300 rows, more than the 256 a cycle delivers.
        return one_large_commit(role, 310);
    }
    let test = "a_kill_in_a_commit_with_an_event_route_keeps_rows_and_actions_together";
    let routed = |name| {
        let folder = store_with_rows(name, 0);
        let db = support::open(&folder);
        let wiring = "CREATE SINK out TYPE callback; CREATE EVENT TYPE added WHEN INSERT ON t; ";
        for sql in wiring.split_terminator("; ") {
            support::run(&db, sql);
        }
        support::run(&db, "CREATE ROUTE notify EVENT added TO out");
        support::close(db);
        folder
    };
    let counted = routed("kill-events-count");
    let (begins, calls, lines) = learned(test, "writer", &counted, Some("committing"));
    assert!(calls > begins, "the commit made no write and no sync");
    // Both stores are made by the same commits, so the commit under test has one number in both.
    let number = support::last_number(&lines, "commit").expect("the writer announces its commit");
    for_each_stop(
        test,
        "writer",
        begins + 1..=calls,
        routed("kill-events-source"),
        |k, folder, before| {
            if let Some(announced) = support::last_number(before, "commit") {
                assert_eq!(
                    announced, number,
                    "killed at call {k}: the same commit number"
                );
            }
            let db = support::open(folder);
            let rows = support::int(&db, "SELECT COUNT(*) FROM t");
            // A commit's own event is saved in the commit's write: the rows and the `commit`
            // event of that commit are there together or not at all.
            let saved = db
                .execute(
                    "SHOW EVENTS WHERE type = 'commit' AND commit = $number",
                    &params! { "number" => number as i64 },
                )
                .expect("read the saved events")
                .rows()
                .len();
            assert_eq!(
                (rows, saved),
                if rows == 0 { (0, 0) } else { (300, 1) },
                "killed at call {k}: the commit's rows and its one commit event go together"
            );
            let heard = Arc::new(AtomicU64::new(0));
            let sink = heard.clone();
            let _connected = db
                .connect_sink("out", None, move |_, _, answer| {
                    sink.fetch_add(1, Ordering::SeqCst);
                    answer.success()
                })
                .unwrap();
            let queued = db.sink_metrics("out").unwrap().waiting as i64;
            let delivered = count(db.finish_background_work().unwrap().delivered) as i64;
            let all = (queued, delivered, heard.load(Ordering::SeqCst) as i64);
            assert!(rows == 0 || rows == 300, "killed at call {k}: {rows} rows");
            assert_eq!(all, (rows, rows, rows), "killed at call {k}: one per row");
        },
    );
}

#[test]
fn a_kill_while_definitions_apply_or_a_function_runs_keeps_all_or_nothing() {
    if let Some(role) = support::role() {
        return defined_then_inserted(role);
    }
    let test = "a_kill_while_definitions_apply_or_a_function_runs_keeps_all_or_nothing";
    let empty = |name| {
        let folder = support::folder(name);
        support::close(support::open(&folder));
        folder
    };
    let (_, calls, _) = learned(test, "writer", &empty("kill-defined-count"), None);
    let source = empty("kill-defined-source");
    for_each_stop(test, "writer", 1..=calls, source, |k, folder, _| {
        let db = support::open(folder);
        // The definitions' commit: every declaration of it, or none.
        let functions = support::rows(&db, "SHOW FUNCTIONS").len();
        let d = db.declared_events().unwrap();
        let declared = (
            functions,
            d.triggers.len(),
            d.event_types.len(),
            d.sinks.len(),
        );
        let tables = support::names(&db).len();
        let all = (declared, tables, d.routes.len());
        assert!(
            all == ((0, 0, 0, 0), 0, 0) || all == ((1, 1, 1, 2), 1, 2),
            "killed at call {k}: {all:?}"
        );
        if tables == 0 {
            return;
        }
        // The insert's commit: the row with its note and its row events, or none of them.
        let notes = support::rows(&db, "SELECT notes FROM camera_checks");
        let events = support::rows(&db, "SHOW EVENTS WHERE type = 'row.insert'").len();
        match notes.len() {
            0 => assert_eq!(events, 0, "killed at call {k}: an event of no row"),
            _ => {
                let noted = vec![vec![support::text("Check camera connection")]];
                assert_eq!((notes, events > 0), (noted, true), "killed at call {k}");
            }
        }
        db.verify().unwrap();
    });
}

/// Opens the child's store with the walkthrough's definitions, inserts the row its trigger
/// notes, and announces `calls <total>` once the store is closed.
fn defined_then_inserted(role: support::Role) {
    let (storage, calls) = faulting_before_call(role.number("stop_at"), true, false);
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(storage);
    options.definition("base.sql", support::WALKTHROUGH_BASE);
    options.definition("camera.sql", support::WALKTHROUGH_CAMERA);
    let db = support::open_with(&role.folder, options).expect("open");
    support::run(
        &db,
        "INSERT INTO camera_checks (id, missed_checks) VALUES (7, 4)",
    );
    support::close(db);
    support::say(format!("calls {}", calls.load(Ordering::SeqCst)));
}

/// A closed store with the table declared and rows 1 to `rows` committed.
fn store_with_rows(name: &str, rows: i64) -> PathBuf {
    let folder = support::folder(name);
    support::close(support::open_with_rows(&folder, 1..=rows));
    folder
}

/// Opens the child's store through a door that stops before the call the role names, and gives
/// the store with the door's count of calls.
fn open_stopping(role: &support::Role) -> (Database, Arc<AtomicU64>) {
    let (storage, calls) = faulting_before_call(role.number("stop_at"), true, false);
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(storage);
    (
        support::open_with(&role.folder, options).expect("open"),
        calls,
    )
}
