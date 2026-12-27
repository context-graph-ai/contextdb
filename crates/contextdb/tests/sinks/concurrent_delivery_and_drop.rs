/// The store's clock, which runs `action` at the `n`-th read after `arm_at(n)`. A pass reads
/// it under the writer's turn after choosing a delivery, once a sink's code has answered. A
/// statement reads it first to time itself and then, with every lock it takes held, to stamp
/// what it declares.
#[derive(Default)]
struct Hooked {
    ignore: std::sync::OnceLock<std::thread::ThreadId>,
    reads_left: std::sync::atomic::AtomicU64,
    action: Mutex<Option<Box<dyn FnMut() + Send>>>,
}

impl Hooked {
    fn arm(&self) {
        self.arm_at(1);
    }

    fn arm_at(&self, n: u64) {
        self.reads_left
            .store(n, std::sync::atomic::Ordering::SeqCst);
    }
}

impl contextdb::Clock for Hooked {
    fn monotonic(&self) -> std::time::Duration {
        crate::support::elapsed(self)
    }

    fn now(&self) -> std::time::SystemTime {
        let ordering = std::sync::atomic::Ordering::SeqCst;
        let left = self.reads_left.fetch_update(ordering, ordering, |n| {
            if self.ignore.get() == Some(&std::thread::current().id()) {
                None
            } else {
                n.checked_sub(1)
            }
        });
        if left == Ok(1)
            && let Some(action) = self.action.lock().unwrap().as_mut()
        {
            action();
        }
        std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_800_000_000)
    }
}

/// A store opened with `options` whose notes each name an ACL list, every new note routed to
/// callback sink `out`, grant 1 giving agent `a` list 1, `more` declared, and `notes` saved as
/// (id, list).
fn store_with_grants(
    folder: &std::path::Path,
    options: contextdb::DatabaseOpenOptions,
    more: &[&str],
    notes: &[(i64, u128)],
) -> Database {
    let db = open_with(folder, options).expect("open");
    let declared = [
        "CREATE TABLE grants (id INT PRIMARY KEY, issuer TEXT, subject TEXT, acl_id UUID)",
        "CREATE TABLE notes (id INT PRIMARY KEY, acl_id UUID ACL REFERENCES grants(acl_id))",
        "CREATE EVENT TYPE made WHEN INSERT ON notes",
        "CREATE SINK out TYPE callback",
        "CREATE ROUTE to_out EVENT made TO out",
    ];
    for sql in declared.iter().chain(more) {
        run(&db, sql);
    }
    grant(&db, 1);
    for &(id, list) in notes {
        let insert = "INSERT INTO notes VALUES ($id, $acl)";
        (db.execute(insert, &params! { "id" => id, "acl" => acl(list) })).unwrap();
    }
    db
}

/// Gives agent `a` ACL list 1 by grant `id`.
fn grant(db: &Database, id: i64) {
    let grant = "INSERT INTO grants VALUES ($id, 'agent', 'a', $acl)";
    (db.execute(grant, &params! { "id" => id, "acl" => acl(1) })).unwrap();
}

/// Disconnect after choosing a delivery, before saving the decision to pass
/// over a hidden row or to call the code for a visible one.
#[test]
fn code_disconnected_after_a_delivery_is_chosen_is_not_called() {
    let folder = folder("disconnect-before-saving-choice");
    let mut options = contextdb::DatabaseOpenOptions::default();
    let during_admission = Arc::new(Mutex::new(None::<SinkConnection>));
    let armed = during_admission.clone();
    options.plugin = Some(refusing_plugin(move || {
        if let Some(connection) = armed.lock().unwrap().take() {
            connection.disconnect();
        }
        None
    }));
    // Agent `a` may see rows 1 and 3. Only the next connection may see row 2.
    let db = store_with_grants(&folder, options, &[], &[(1, 1), (2, 2), (3, 1)]);
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (tell, answers) = mpsc::channel();
    let into = seen.clone();
    let code = db.connect_sink("out", Some(agent("a")), move |_, event, answer| {
        into.lock().unwrap().push(event.values()["id"].clone());
        tell.send(answer).unwrap();
    });
    let code = code.expect("connect code that reads as agent a");
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(0));
    // The first call has returned. Its answer and the decision to pass over
    // row 2 share the next save. Disconnect in that save's before_commit.
    *during_admission.lock().unwrap() = Some(code);
    answers.try_recv().unwrap().success();
    let report = db.finish_background_work().unwrap();
    assert!(during_admission.lock().unwrap().is_none());
    assert_eq!(
        *seen.lock().unwrap(),
        [Value::Int64(1)],
        "called only while connected"
    );
    assert_eq!(report.delivered, Some(1));
    let metrics = db.sink_metrics("out").unwrap();
    assert_eq!(metrics.entries_examined, Some(2), "the hidden row was chosen");
    assert_eq!(
        metrics.waiting, 2,
        "the next connection is owed rows 2 and 3"
    );
    let next = connect(&db, "out");
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(2));
    assert_eq!(row_ids(&next.events), [2, 3]);
    // After an idle gap the sink starts at its first new delivery. Disconnect this time
    // from before_commit, after selection and the check under the turn but before the call.
    run(&db, "CREATE TABLE quiet (id INT PRIMARY KEY)");
    db.execute(
        "INSERT INTO notes VALUES (4, $acl)",
        &params! { "acl" => acl(1) },
    )
    .unwrap();
    let event = shown_event_id(&row_events(&db)[0]);
    assert_eq!(sink_row(&db, "out")["next_event"], text(&event.to_string()));
    *during_admission.lock().unwrap() = Some(next.connection);
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(0));
    assert_eq!(row_ids(&next.events), [2, 3]);
    let metrics = db.sink_metrics("out").unwrap();
    assert_eq!((metrics.waiting, metrics.uncertain), (1, 0));
    let pending = sink_row(&db, "out");
    assert_eq!(pending["next_event"], text(&event.to_string()));
    assert_eq!(whole(&pending, "attempts"), 0);
    db.verify().unwrap();
    let replacement = connect(&db, "out");
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));
    assert_eq!(row_ids(&replacement.events), [4]);
    assert_eq!(replacement.events.lock().unwrap()[0].event_id, event);
    drop(replacement);
    close(db);
}

/// A pass chooses a row its sink's code may see, then waits for the writer's turn to mark it,
/// while a DELETE of the grant that lets the code see it holds the turn inside its trigger. The
/// pass's wait lets the trigger go on, and the DELETE commits before the pass takes the turn.
/// The row is settled without a call or failure. Restoring the grant does not revive it.
#[test]
fn a_row_whose_grant_goes_while_its_delivery_waits_for_the_turn_is_not_handed_over() {
    let folder = folder("grant-gone-before-mark");
    let clock = Arc::new(Hooked::default());
    // The trigger meets row 1's call holding the turn, then the pass's wait for the turn.
    let (inside, go) = (Arc::new(Barrier::new(2)), Arc::new(Barrier::new(2)));
    let (meet, wait) = (inside.clone(), go.clone());
    let mut options = clock_options(clock.clone());
    options.trigger("revoking", move |_, _| {
        _ = (meet.wait(), wait.wait());
        Ok(())
    });
    let revoking = ["CREATE TRIGGER revoking ON grants WHEN DELETE"];
    let db = store_with_grants(&folder, options, &revoking, &[(1, 1), (2, 1)]);
    // Row 1's call starts the DELETE and returns once it holds the turn. The pass then chooses
    // row 2, and its next clock read is made waiting for the turn the trigger holds.
    *clock.action.lock().unwrap() = Some(Box::new(move || _ = go.wait()));
    let (seen, (start, started)) = (Arc::new(Mutex::new(Vec::new())), mpsc::channel());
    let (into, arm) = (seen.clone(), clock.clone());
    let code = db.connect_sink("out", Some(agent("a")), move |_, event, answer| {
        into.lock().unwrap().push(event.values()["id"].clone());
        if event.values()["id"] == Value::Int64(1) {
            start.send(()).unwrap();
            inside.wait();
            arm.arm();
        }
        answer.success()
    });
    let code = code.expect("connect code that reads as agent a");
    std::thread::scope(|scope| {
        let db = &db;
        let revoking = scope.spawn(move || {
            started.recv().unwrap();
            run(db, "DELETE FROM grants WHERE id = 1");
        });
        assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));
        revoking.join().unwrap();
    });
    let sink = sink_row(&db, "out");
    assert_eq!(sink["waiting"], Value::Int64(0));
    assert_eq!(sink["waiting_bytes"], Value::Int64(0));
    assert_eq!(sink["missed_deliveries"], Value::Int64(0));
    assert_eq!(sink["last_failure"], Value::Null);
    grant(&db, 2);
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(0));
    assert_eq!(*seen.lock().unwrap(), [Value::Int64(1)]);
    code.disconnect();
    close(db);
}

#[test]
fn scoped_sinks_see_a_move_and_purge_from_their_own_contexts() {
    let db = open(&folder("sink-context-move"));
    db.run_all(&[
        "CREATE TABLE notes (id INT PRIMARY KEY, ctx UUID CONTEXT_ID, body TEXT)",
        "CREATE EVENT TYPE moved WHEN UPDATE ON notes",
        "CREATE EVENT TYPE erased WHEN PURGE ON notes",
        "CREATE SINK a",
        "CREATE SINK b",
        "CREATE ROUTE move_a EVENT moved TO a",
        "CREATE ROUTE move_b EVENT moved TO b",
        "CREATE ROUTE purge_a EVENT erased TO a",
        "CREATE ROUTE purge_b EVENT erased TO b",
    ]);
    let a = connect(&in_contexts(&db, &[1]), "a").events;
    let b = connect(&in_contexts(&db, &[2]), "b").events;
    db.execute(
        "INSERT INTO notes VALUES (1, $ctx, 'private')",
        &params! {"ctx" => context(1)},
    )
    .unwrap();
    db.execute(
        "UPDATE notes SET ctx = $ctx WHERE id = 1",
        &params! {"ctx" => context(2)},
    )
    .unwrap();
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(2));
    run(&db, "PURGE FROM notes WHERE id = 1");
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));
    let payloads = |kept: &Mutex<Vec<SinkEvent>>| -> Vec<SinkPayload> {
        kept.lock()
            .unwrap()
            .iter()
            .map(|e| e.payload.clone())
            .collect()
    };
    let (a, b) = (payloads(&a), payloads(&b));
    let [
        SinkPayload::Row {
            operation: RowOperation::Delete,
            values,
            ..
        },
    ] = a.as_slice()
    else {
        panic!("the old context gets a key-only delete: {a:?}");
    };
    assert_eq!(values.len(), 1);
    assert_eq!(values["id"], Value::Int64(1));
    let [
        SinkPayload::Row {
            operation: RowOperation::Insert,
            values,
            ..
        },
        SinkPayload::Purge { table, key, .. },
    ] = b.as_slice()
    else {
        panic!("the new context gets an insert and a purge: {b:?}");
    };
    assert_eq!(values["body"], text("private"));
    assert_eq!(table, "notes");
    assert_eq!(key.len(), 1);
    assert_eq!(key["id"], Value::Int64(1));
    let hidden = sink_row(&db, "a");
    assert_eq!(hidden["waiting"], Value::Int64(0));
    assert_eq!(hidden["missed_deliveries"], Value::Int64(0));
}

/// Code replaced between choosing and marking a delivery is never called.
#[test]
fn code_replaced_after_each_choice_is_never_called_and_the_job_finishes() {
    let folder = folder("replaced-after-choice");
    let arm = Arc::new(Mutex::new(None::<Box<dyn FnMut() + Send>>));
    let before = arm.clone();
    let mut options = contextdb::DatabaseOpenOptions::default();
    options.plugin = Some(refusing_plugin(move || {
        if let Some(replace) = before.lock().unwrap().as_mut() {
            std::thread::scope(|s| s.spawn(replace).join().unwrap());
        }
        None
    }));
    let db = Arc::new(open_with(&folder, options).unwrap());
    declare_out(&db);
    run(&*db, "CREATE ROUTE to_out EVENT made TO out");
    run(&*db, "INSERT INTO t VALUES (1)");
    let called = Arc::new(Mutex::new(Vec::new()));
    let mut replace = {
        let (db, called) = (Arc::downgrade(&db), called.clone());
        let mut made = 0;
        move || {
            if made == 4 {
                return;
            }
            let (into, number) = (called.clone(), made);
            made += 1;
            db.upgrade()
                .unwrap()
                .connect_sink("out", None, move |_, _, answer| {
                    into.lock().unwrap().push(number);
                    answer.success();
                })
                .unwrap();
        }
    };
    replace();
    *arm.lock().unwrap() = Some(Box::new(replace));
    let report = db.finish_background_work().unwrap();
    assert_eq!(report.delivered, Some(1));
    assert_eq!(*called.lock().unwrap(), [3]);
    assert_eq!(sink_row(&db, "out")["waiting"], Value::Int64(0));
    close(Arc::into_inner(db).unwrap());
}

#[test]
fn replacing_sink_code_voids_a_response_kept_after_the_call_returns() {
    let db = delivery_queue(&folder("replaced-after-call"), 0, 2);
    let (keep, answers) = mpsc::channel();
    db.connect_sink("outgoing", None, move |_, _, answer| {
        keep.send(answer).unwrap();
    })
    .unwrap();
    db.finish_background_work().unwrap();
    let stale = answers.try_recv().unwrap();

    let replacement = connect(&db, "outgoing");
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(2));
    let settled = db.sink_metrics("outgoing").unwrap();

    stale.success();
    db.finish_background_work().unwrap();
    assert_eq!(row_ids(&replacement.events), [1, 2]);
    assert_eq!(db.sink_metrics("outgoing").unwrap(), settled);
}

/// A sink is dropped only once no route sends to it, and then wholly: `SHOW SINKS` no longer
/// lists it, a `schema.drop` event is saved, its place and pending deliveries leave the store,
/// which verifies, and its connected code is called no more and is not connected to a sink
/// declared again under the name. That sink starts after the drop, with no attempt, failure or
/// pending delivery left over.
#[test]
fn a_dropped_sink_leaves_nothing_behind_and_its_name_starts_clean() {
    let folder = folder("dropped-sink");
    let db = open(&folder);
    declare_out(&db);
    run(&db, "CREATE ROUTE a EVENT made TO out");
    run(&db, "CREATE ROUTE z EVENT made TO out");
    run(&db, "INSERT INTO t VALUES (1), (2)");
    // Code that asks for every delivery again leaves the sink owing them, some as pending.
    let calls = Arc::new(Mutex::new(0));
    let refusing = |db: &Database| {
        let counted = calls.clone();
        let code = db.connect_sink("out", None, move |_, _, answer| {
            *counted.lock().unwrap() += 1;
            answer.failure(contextdb::SinkError::Transient("later".into()))
        });
        code.expect("connect code that asks again")
    };
    let code = refusing(&db);
    db.finish_background_work().unwrap();
    drop(code);
    close(db);
    assert!(!raw::pending_deliveries(&folder).is_empty());
    let db = open(&folder);
    let code = refusing(&db);
    run(&db, "CREATE OR REPLACE SINK out SUSPEND_AFTER_FAILURES 3");
    let refused = refusal(&db, "DROP SINK out");
    assert!(
        matches!(&refused, Error::DeclarationStillUsed { .. } if refused.message().contains("route 'a'")),
        "{refused:?}"
    );
    let dropped = listed(&db, "schema.drop");
    for sql in ["DROP ROUTE a", "DROP ROUTE z", "DROP SINK out"] {
        run(&db, sql);
    }
    assert_eq!(listed(&db, "schema.drop"), dropped + 3);
    let names = shown(&db, "SHOW SINKS");
    assert!(
        names.iter().all(|row| row["name"] != text("out")),
        "{names:?}"
    );
    let called = *calls.lock().unwrap();
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(0));
    assert_eq!(
        *calls.lock().unwrap(),
        called,
        "the dropped sink's code is not called"
    );
    drop(db.verify().expect("a store with a dropped sink is sound"));
    run(&db, "CREATE SINK out TYPE callback");
    let connected = &sink_row(&db, "out")["connected"];
    assert_eq!(
        connected,
        &Value::Bool(false),
        "the old code went with the drop"
    );
    run(&db, "DROP SINK out");
    code.disconnect();
    close(db);
    let records = raw::vector_records(&folder);
    let sinks = records.keys().filter(|key| key.first() == Some(&14));
    assert_eq!(sinks.count(), 0, "no place or pending delivery is left");
    let db = open(&folder);
    db.run_all(&[
        "CREATE SINK out TYPE callback",
        "CREATE ROUTE a EVENT made TO out",
        "INSERT INTO t VALUES (3)",
    ]);
    let next = connect(&db, "out");
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));
    assert_eq!(
        row_ids(&next.events),
        [3],
        "only what was saved after it was declared again"
    );
    let shown = sink_row(&db, "out");
    assert_eq!(shown["waiting"], Value::Int64(0));
    assert_eq!(shown["attempts"], Value::Int64(0));
    assert_eq!(shown["last_failure"], Value::Null);
    drop(next);
    close(db);
}

/// DROP SINK runs only as a statement of its own. Inside a transaction it is refused as PURGE
/// is, and inside a sink's code, whose pass it would wait for, with `StatementInSink`; the sink
/// stays until it is dropped alone.
#[test]
fn drop_sink_is_refused_inside_a_transaction_or_a_sinks_code() {
    let folder = folder("drop-sink-alone");
    let db = Arc::new(open(&folder));
    declare_out(&db);
    run(&*db, "CREATE SINK spare TYPE callback");
    run(&*db, "CREATE ROUTE to_out EVENT made TO out");
    run(&*db, "INSERT INTO t VALUES (1)");
    let tx = db.transaction().unwrap();
    let refused = refusal(&tx, "DROP SINK spare");
    assert!(
        matches!(
            refused,
            Error::RequiresStandaloneExecution {
                statement: "DROP SINK"
            }
        ),
        "{refused:?}"
    );
    drop(tx);
    let inside = Arc::new(Mutex::new(None));
    let (into, handle) = (inside.clone(), Arc::downgrade(&db));
    let code = db.connect_sink("out", None, move |_, _, answer| {
        let db = handle.upgrade().expect("the store is open");
        *into.lock().unwrap() = db.execute("DROP SINK spare", &params! {}).err();
        answer.success()
    });
    let code = code.expect("connect code that drops a sink");
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));
    let refused = inside.lock().unwrap().take();
    assert!(
        matches!(&refused, Some(Error::StatementInSink { statement }) if statement == "DROP SINK"),
        "{refused:?}"
    );
    assert!(
        shown(&*db, "SHOW SINKS")
            .iter()
            .any(|row| row["name"] == text("spare"))
    );
    run(&*db, "DROP SINK spare");
    code.disconnect();
    close(Arc::into_inner(db).expect("the only handle"));
}

/// A store whose sink `out` is owed two rows by route `a`, opened with `clock`.
fn store_with_one_sink(folder: &std::path::Path, clock: &Arc<Hooked>) -> Arc<Database> {
    let options = clock_options(clock.clone());
    let db = Arc::new(open_with(folder, options).expect("open"));
    declare_out(&db);
    run(&*db, "CREATE ROUTE a EVENT made TO out");
    run(&*db, "INSERT INTO t VALUES (1), (2)");
    db
}

/// A seek of a sink begun while a DROP SINK of it holds delivery waits for the drop and is then
/// refused, so no place is made for the dropped sink. The store verifies, and a sink declared
/// again under the name can be sent back like any other.
#[test]
fn a_seek_begun_during_a_drop_sink_is_refused_and_makes_no_place() {
    let folder = folder("seek-during-drop");
    let clock = Arc::new(Hooked::default());
    let db = store_with_one_sink(&folder, &clock);
    run(&*db, "DROP ROUTE a");
    // The drop, holding delivery and the writer's turn, waits until the seek is about to begin.
    let ((held, holding), (seeking, seek_begins)) = (mpsc::channel(), mpsc::channel());
    let wait = move || {
        held.send(()).unwrap();
        seek_begins.recv().unwrap();
    };
    *clock.action.lock().unwrap() = Some(Box::new(wait));
    clock.arm_at(2);
    let seek = std::thread::scope(|scope| {
        let dropping = scope.spawn(|| run(&*db, "DROP SINK out"));
        holding.recv().unwrap();
        seeking.send(()).unwrap();
        let seek = db.seek_sink("out", None);
        dropping.join().unwrap();
        seek
    });
    assert!(
        matches!(&seek, Err(Error::SinkNotDeclared { sink_name }) if sink_name == "out"),
        "{seek:?}"
    );
    drop(db.verify().expect("no place is kept for the dropped sink"));
    run(&*db, "CREATE SINK out TYPE callback");
    db.seek_sink("out", None)
        .expect("the sink declared again is sent back");
    drop(db.verify().expect("its place is sound"));
    close(Arc::into_inner(db).expect("the only handle"));
}

/// Code connected while a DROP SINK of its sink holds delivery and the writer's turn is
/// connected to the declaration being dropped, and the drop disconnects it. A sink declared
/// again under the name starts with no code, and the code connected to it then stays.
#[test]
fn code_connected_during_a_drop_sink_goes_with_it() {
    let folder = folder("connect-during-drop");
    let clock = Arc::new(Hooked::default());
    let db = store_with_one_sink(&folder, &clock);
    run(&*db, "DROP ROUTE a");
    let during = Arc::new(Mutex::new(None));
    let (handle, into) = (Arc::downgrade(&db), during.clone());
    let connect_during = move || {
        let db = handle.upgrade().expect("the store is open");
        *into.lock().unwrap() = Some(db.connect_sink("out", None, |_, _, answer| answer.success()));
    };
    *clock.action.lock().unwrap() = Some(Box::new(connect_during));
    clock.arm_at(2);
    run(&*db, "DROP SINK out");
    let during = during
        .lock()
        .unwrap()
        .take()
        .expect("the code was connected");
    let during = during.expect("the sink was still declared");
    run(&*db, "CREATE SINK out TYPE callback");
    assert_eq!(sink_row(&db, "out")["connected"], Value::Bool(false));
    let next = connect(&db, "out");
    assert_eq!(sink_row(&db, "out")["connected"], Value::Bool(true));
    during.disconnect();
    let connected = &sink_row(&db, "out")["connected"];
    assert_eq!(
        connected,
        &Value::Bool(true),
        "the old connection takes nothing away"
    );
    drop(next);
    close(Arc::into_inner(db).expect("the only handle"));
}

/// Disconnects its connection when it is let go.
struct DisconnectOnDrop(Option<SinkConnection>);

impl Drop for DisconnectOnDrop {
    fn drop(&mut self) {
        if let Some(connection) = self.0.take() {
            connection.disconnect();
        }
    }
}

/// A DROP SINK whose code holds something that disconnects another sink's code when it is let
/// go returns, and that other code is disconnected.
#[test]
fn a_drop_sink_whose_code_disconnects_other_code_when_let_go_returns() {
    let folder = folder("drop-sink-releases-code");
    let clock = Arc::new(Hooked::default());
    let db = store_with_one_sink(&folder, &clock);
    run(&*db, "CREATE SINK spare TYPE callback");
    let spare = db
        .connect_sink("spare", None, |_, _, answer| answer.success())
        .unwrap();
    let held = DisconnectOnDrop(Some(spare));
    let code = db.connect_sink("out", None, move |_, _, answer| {
        let _held = &held;
        answer.success()
    });
    let code = code.expect("connect code that holds the other connection");
    run(&*db, "DROP ROUTE a");
    run(&*db, "DROP SINK out");
    assert_eq!(sink_row(&db, "spare")["connected"], Value::Bool(false));
    code.disconnect();
    close(Arc::into_inner(db).expect("the only handle"));
}

/// The code of a dropped sink is let go only after the plug-in's `post_query` has heard of the
/// DROP SINK, and `post_query` hears of it even when that code panics as it is let go.
#[test]
fn the_plugin_hears_of_a_drop_sink_before_its_code_is_let_go_even_when_that_panics() {
    #[derive(Clone, Default)]
    struct Heard(Arc<Mutex<Vec<String>>>);
    impl contextdb::DatabasePlugin for Heard {
        fn post_query(&self, sql: &str, _: std::time::Duration, _: &contextdb::QueryOutcome) {
            self.0.lock().unwrap().push(format!("post_query {sql}"));
        }
    }
    struct LetGo(Heard, bool);
    impl Drop for LetGo {
        fn drop(&mut self) {
            self.0.0.lock().unwrap().push("code let go".into());
            assert!(!self.1, "this code panics as it is let go");
        }
    }
    for panics in [false, true] {
        let heard = Heard::default();
        let mut options = contextdb::DatabaseOpenOptions::default();
        options.plugin = Some(Arc::new(heard.clone()));
        let folder = folder(&format!("drop-sink-told-first-{panics}"));
        let db = open_with(&folder, options).expect("open");
        run(&db, "CREATE SINK out TYPE callback");
        let held = LetGo(heard.clone(), panics);
        let code = db.connect_sink("out", None, move |_, _, answer| {
            let _held = &held;
            answer.success()
        });
        // Dropping the connection leaves the code connected: the sink's registry is its only hold.
        drop(code.expect("connect code that tells when it is let go"));
        heard.0.lock().unwrap().clear();
        // Whether the panic reaches the caller is not what this test holds.
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            db.execute("DROP SINK out", &params! {}).map(drop)
        }));
        let order = std::mem::take(&mut *heard.0.lock().unwrap());
        assert_eq!(
            order,
            ["post_query DROP SINK out", "code let go"],
            "the plug-in hears the end of the DROP SINK before the sink's code runs its \
             destructor (which panics: {panics})"
        );
        assert!(rows(&db, "SHOW SINKS").is_empty(), "the sink is dropped");
        close(db);
    }
}

/// A place kept in the store for a sink that is not declared is damage to `verify`. A sink with
/// no code whose place counts the most deliveries waiting a count holds, beside a sink whose
/// code asks to retry, is damage to the delivery pass, which adds up what it leaves owed.
#[test]
fn a_place_kept_for_a_sink_not_declared_or_counting_past_a_count_is_damage() {
    let clock = Arc::new(Hooked::default());
    type Meets = fn(&Database) -> contextdb::Result<()>;
    let damaged = |name, places, change: fn(&mut [u8]), (meets, said): (Meets, &str)| {
        let folder = folder(name);
        let db = store_with_one_sink(&folder, &clock);
        run(&*db, "CREATE SINK spare TYPE callback");
        run(&*db, "CREATE ROUTE b EVENT made TO spare");
        run(&*db, "INSERT INTO t VALUES (3)");
        close(Arc::into_inner(db).expect("the only handle"));
        raw::copy_sink_place(&folder, places, change);
        let db = open(&folder);
        let damage = meets(&db);
        assert!(
            matches!(&damage, Err(Error::StoreCorrupted { reason, .. }) if reason.to_string().contains(said)),
            "{name}: {damage:?}"
        );
        close(db);
    };
    let verified: Meets = |db| db.verify().map(drop);
    let ghost = (verified, "sink ghost, which is not declared");
    damaged("place-without-sink", ("out", "ghost"), |_| {}, ghost);
    let more: fn(&mut [u8]) = |place| place[12..20].copy_from_slice(&9_u64.to_le_bytes());
    let miscounted = (verified, "sink out has an inconsistent count");
    damaged("place-of-another-count", ("out", "out"), more, miscounted);
    // `out`, with no code, is owed the most a count holds; `spare` asks to retry its row.
    let delivered: Meets = |db| {
        let retry = |_, _, answer: contextdb::SinkResponse| {
            answer.failure(contextdb::SinkError::Transient("later".into()))
        };
        let _code = db.connect_sink("spare", None, retry)?;
        db.finish_background_work().map(drop)
    };
    let most = |place: &mut [u8]| place[12..20].copy_from_slice(&u64::MAX.to_le_bytes());
    let counted = (delivered, "inconsistent sink position");
    damaged("place-past-a-count", ("out", "out"), most, counted);
}

/// A transaction that drops an event type no route uses is refused at its commit when another
/// write has since routed that event type, and the route stays, still from that event type to
/// its sink. (`event_retention`'s cap tests show the refusal deletes no saved event.)
#[test]
fn a_dropped_event_type_another_write_routed_since_is_refused_at_commit() {
    let folder = folder("drop-event-type-overtaken");
    let clock = Arc::new(Hooked::default());
    let db = store_with_one_sink(&folder, &clock);
    run(&*db, "DROP ROUTE a");
    overtaken_drop(&db, || {});
    close(Arc::into_inner(db).expect("the only handle"));
}

/// A sink declared again while the DROP SINK of its name is still telling its plug-in starts
/// with no code connected and counts from nothing: the drop took the old code and counters
/// away before it let the writer's turn go. The code taken away is the dropping statement's
/// alone: the statement declaring the sink again never lets it go, and the drop lets it go on
/// its own thread once it holds no lock, so a destructor of what the code captured that runs a
/// DROP SINK runs it.
#[test]
fn a_sink_declared_again_while_its_drop_tells_the_plugin_starts_disconnected_and_clean() {
    let folder = folder("declared-again-during-drop-hook");
    let (paused, options) = paused_commit();
    let db = Arc::new(open_with(&folder, options).expect("open"));
    declare_out(&db);
    run(&*db, "CREATE SINK spare TYPE callback");
    run(&*db, "CREATE ROUTE a EVENT made TO out");
    run(&*db, "INSERT INTO t VALUES (1)");
    let returned = Arc::new(Mutex::new(None));
    let guard = RunsWhenLetGo {
        db: Arc::downgrade(&db),
        sql: "DROP SINK spare",
        returned: returned.clone(),
    };
    let kept = Arc::new(Mutex::new(Vec::new()));
    let into = kept.clone();
    let code = db.connect_sink("out", None, move |_, event, answer| {
        let _guard = &guard;
        into.lock().unwrap().push(event.clone());
        answer.success()
    });
    // Dropping the connection leaves the code connected: the sink's registry is its only hold.
    drop(code.expect("connect code that runs a drop when let go"));
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));
    assert_eq!(db.sink_metrics("out").unwrap().delivered, Some(1));
    run(&*db, "DROP ROUTE a");
    paused
        .armed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (connected, delivered, during, dropper) = std::thread::scope(|scope| {
        let dropping = scope.spawn(|| run(&*db, "DROP SINK out"));
        // The drop is saved and its plug-in is being told; the writer's turn is free.
        paused.meet.wait();
        run(&*db, "CREATE SINK out TYPE callback");
        let connected = sink_row(&db, "out")["connected"].clone();
        let delivered = db.sink_metrics("out").unwrap().delivered;
        let during = returned.lock().unwrap().is_some();
        let dropper = dropping.thread().id();
        paused.meet.wait();
        dropping.join().expect("the drop's thread");
        (connected, delivered, during, dropper)
    });
    assert_eq!(
        (connected, delivered),
        (Value::Bool(false), Some(0)),
        "the sink declared again has neither the old code nor the old counts"
    );
    assert!(!during, "the CREATE let no code go");
    let returned = returned.lock().unwrap().take();
    assert!(
        matches!(&returned, Some((Ok(()), on)) if *on == dropper),
        "the drop let its code go on its own thread, with no lock held: {returned:?}"
    );
    assert!(
        db.event_bus_status()
            .unwrap()
            .sinks
            .iter()
            .all(|sink| sink.name != "spare")
    );
    assert_eq!(row_ids(&kept), [1]);
    close(Arc::into_inner(db).expect("the only handle"));
}

/// What a `DROP SINK spare` run by a destructor returned, and the thread it ran on.
type Returned = Option<(contextdb::Result<()>, std::thread::ThreadId)>;

/// Runs `sql` on the store when it is let go, and keeps what that returned and the thread it ran
/// on.
struct RunsWhenLetGo {
    db: std::sync::Weak<Database>,
    sql: &'static str,
    returned: Arc<Mutex<Returned>>,
}

impl Drop for RunsWhenLetGo {
    fn drop(&mut self) {
        if let Some(db) = self.db.upgrade() {
            let ran = db.execute(self.sql, &params! {}).map(drop);
            *self.returned.lock().unwrap() = Some((ran, std::thread::current().id()));
        }
    }
}

/// A program's own code may run a statement whenever contextdb lets it go, also when its sink is
/// declared again with a function. A statement that waited for the one that lets it go would
/// never return.
#[test]
fn code_let_go_as_its_sink_is_replaced_may_run_a_statement() {
    for in_transaction in [false, true] {
        let db = Arc::new(open(&folder(&format!("let-go-replaced-{in_transaction}"))));
        declare_out(&db);
        run(&*db, "CREATE FUNCTION f AS 'SELECT 1'");
        let returned = Arc::new(Mutex::new(None));
        let writes = RunsWhenLetGo {
            db: Arc::downgrade(&db),
            sql: "INSERT INTO t VALUES (99)",
            returned: returned.clone(),
        };
        let code = db.connect_sink("out", None, move |_, _, answer| {
            let _writes = &writes;
            answer.success()
        });
        drop(code.expect("connect code that writes as it is let go"));
        let replace = "CREATE OR REPLACE SINK out FUNCTION f";
        if in_transaction {
            let tx = db.transaction().unwrap();
            run(&tx, replace);
            tx.commit().unwrap();
        } else {
            run(&*db, replace);
        }
        let returned = returned.lock().unwrap().take();
        assert!(matches!(&returned, Some((Ok(()), _))), "{returned:?}");
        assert_eq!(ids(&*db, "SELECT id FROM t"), [99], "its row is saved");
        close(Arc::into_inner(db).expect("the only handle"));
    }
}

/// A callback that disconnects itself during its call leaves the delivery pass the last hold on
/// it. What it captured is let go as a sink call is, so a destructor that runs `DROP SINK` is
/// refused `StatementInSink`, and maintenance returns.
#[test]
fn a_callback_let_go_by_the_pass_whose_destructor_drops_a_sink_is_refused_reentry() {
    let folder = folder("callback-destructor-drops-sink");
    let clock = Arc::new(Hooked::default());
    let db = store_with_one_sink(&folder, &clock);
    run(&*db, "CREATE SINK spare TYPE callback");
    let returned = Arc::new(Mutex::new(None));
    let guard = RunsWhenLetGo {
        db: Arc::downgrade(&db),
        sql: "DROP SINK spare",
        returned: returned.clone(),
    };
    let own: Arc<Mutex<Option<SinkConnection>>> = Arc::new(Mutex::new(None));
    let slot = own.clone();
    let code = db.connect_sink("out", None, move |_, _, answer| {
        let _guard = &guard;
        if let Some(connection) = slot.lock().unwrap().take() {
            connection.disconnect();
        }
        answer.success()
    });
    *own.lock().unwrap() = Some(code.expect("connect code that disconnects itself"));
    // The connection holds the code, and the code holds its own slot: let go of the test's
    // hold so the code's only other hold is the delivery pass's.
    drop(own);
    db.finish_background_work().expect("maintenance returns");
    let returned = returned.lock().unwrap().take();
    assert!(
        matches!(&returned, Some((Err(Error::StatementInSink { .. }), _))),
        "{returned:?}"
    );
    assert_eq!(sink_row(&db, "spare")["name"], text("spare"));
    close(Arc::into_inner(db).expect("the only handle"));
}

/// A disconnect during admission lets go of the code on the disconnecting thread.
/// Its destructor writes a row, which needs the turn currently held by admission.
#[test]
fn code_disconnected_while_a_pass_holds_the_turn_is_let_go_by_the_disconnect() {
    struct OnDrop(Arc<Barrier>, RunsWhenLetGo);
    impl Drop for OnDrop {
        fn drop(&mut self) {
            self.0.wait();
        }
    }
    let folder = folder("let-go-by-disconnect");
    let gate = Arc::new(Barrier::new(2));
    let armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (inside, once) = (gate.clone(), armed.clone());
    let mut opts = contextdb::DatabaseOpenOptions::default();
    opts.plugin = Some(refusing_plugin(move || {
        if once.swap(false, std::sync::atomic::Ordering::SeqCst) {
            inside.wait();
            inside.wait();
        }
        None
    }));
    let db = Arc::new(open_with(&folder, opts).unwrap());
    declare_out(&db);
    run(&*db, "CREATE ROUTE a EVENT made TO out");
    run(&*db, "INSERT INTO t VALUES (1)");
    run(&*db, "CREATE TABLE gone (id INT PRIMARY KEY)");
    let returned = Arc::new(Mutex::new(None));
    let guard = OnDrop(
        gate.clone(),
        RunsWhenLetGo {
            db: Arc::downgrade(&db),
            sql: "INSERT INTO gone VALUES (1)",
            returned: returned.clone(),
        },
    );
    let connection = db
        .connect_sink("out", None, move |_, _, _| {
            let _guard = &guard.1;
            panic!("disconnected code must not run");
        })
        .unwrap();
    armed.store(true, std::sync::atomic::Ordering::SeqCst);
    std::thread::scope(|scope| {
        let drive = scope.spawn(|| db.finish_background_work().unwrap());
        gate.wait();
        connection.disconnect();
        assert_eq!(drive.join().unwrap().delivered, Some(0));
    });
    let returned = returned.lock().unwrap().take();
    assert!(
        matches!(&returned,Some((Ok(()),on)) if *on==std::thread::current().id()),
        "{returned:?}"
    );
    assert_eq!(rows(&*db, "SELECT id FROM gone"), [[Value::Int64(1)]]);
    assert_eq!(db.sink_metrics("out").unwrap().waiting, 1);
    close(Arc::into_inner(db).unwrap());
}

/// One cycle of `rotation`: its report's delivered and deferred counts, calls in order and readiness.
type Pass = ((Option<u64>, Option<u64>), Vec<(String, i64)>, Option<bool>);

/// Runs `passes` cycles over callback sinks `sinks`, each sent rows 1 to `rows` of `t`, whose code
/// asks to retry each call `ready` refuses, given the sink, the row and its calls before;
/// `between` runs before each cycle after the first. Answers each cycle, and the store.
fn rotation(
    name: &str,
    (sinks, rows): (&[String], i64),
    ready: fn(&str, i64, usize) -> bool,
    (passes, between): (usize, fn(&Database, usize)),
) -> (Database, Vec<Pass>) {
    let (now, opts) = sink_clock();
    let db = open_with(&folder(name), opts).unwrap();
    let tx = db.transaction().unwrap();
    run(&tx, "CREATE TABLE t (id INT PRIMARY KEY)");
    run(&tx, "CREATE EVENT TYPE made WHEN INSERT ON t");
    for sink in sinks {
        run(&tx, &format!("CREATE SINK {sink} TYPE callback"));
        run(&tx, &format!("CREATE ROUTE r_{sink} EVENT made TO {sink}"));
    }
    tx.commit().unwrap();
    insert_rows(&db, 1..rows + 1);
    let calls: Arc<Mutex<Vec<(String, i64)>>> = Arc::default();
    let codes: Vec<SinkConnection> = (sinks.iter())
        .map(|sink| {
            let (name, calls) = (sink.clone(), calls.clone());
            let code = db.connect_sink(sink, None, move |_, event, answer| {
                let Value::Int64(id) = event.values()["id"] else {
                    panic!("a row id");
                };
                let mut calls = calls.lock().unwrap();
                let before = calls.iter().filter(|c| c.0 == name && c.1 == id).count();
                calls.push((name.clone(), id));
                match ready(&name, id, before) {
                    true => answer.success(),
                    false => answer.failure(contextdb::SinkError::Transient("later".into())),
                }
            });
            code.expect("connect code that retries")
        })
        .collect();
    let mut made = Vec::new();
    for pass in 0..passes {
        if pass > 0 {
            next_poll(&now);
            between(&db, pass);
        }
        let before = calls.lock().unwrap().len();
        let report = db.finish_background_work().unwrap();
        let called = calls.lock().unwrap()[before..].to_vec();
        made.push((
            (report.delivered, report.deferred_deliveries),
            called,
            report.work_remaining,
        ));
    }
    codes.into_iter().for_each(SinkConnection::disconnect);
    (db, made)
}

/// Saves the rows `ids` of `t`.
fn insert_rows(db: &Database, ids: std::ops::Range<i64>) {
    let values: Vec<String> = ids.map(|id| format!("({id})")).collect();
    run(db, &format!("INSERT INTO t VALUES {}", values.join(", ")));
}

/// A failed callback stops its sink there. Recovery retries the failed row before later rows.
#[test]
fn a_failure_stops_its_sink_and_the_retry_comes_first() {
    let out = ["out".to_owned()];
    let ready = |_: &str, id: i64, before: usize| id != 1 || before > 0;
    let (db, made) = rotation("resume-within-sink", (&out, 257), ready, (3, |_, _| {}));
    assert_eq!(made[0].0, (Some(0), Some(1)));
    assert_eq!(made[0].2, Some(false));
    assert_eq!(made[0].1, [("out".to_owned(), 1)], "stop at the failure");
    assert_eq!(made[1].0.0, Some(257));
    let ids: Vec<i64> = made[1].1.iter().map(|(_, id)| *id).collect();
    assert_eq!(
        ids,
        (1..=257).collect::<Vec<_>>(),
        "retry first, then in order"
    );
    assert!(made[2].1.is_empty());
    assert_eq!(db.sink_metrics("out").unwrap().waiting, 0);
    close(db);
}

/// A failed callback stops only its sink: the last of 257 sinks is sent its row though every other
/// one failed before it.
#[test]
fn a_failure_of_every_other_sink_does_not_stop_the_last() {
    let sinks: Vec<String> = (0..257).map(|at| format!("s{at:03}")).collect();
    let ready = |sink: &str, _: i64, _: usize| sink == "s256";
    let (db, made) = rotation("resume-across-sinks", (&sinks, 1), ready, (2, |_, _| {}));
    assert_eq!((made[0].0.0, made[0].1.len()), (Some(1), 257));
    assert_eq!(made[1].0.0, Some(0));
    assert_eq!(made[1].1.len(), 256);
    let s256 = db.sink_metrics("s256").unwrap();
    assert_eq!((s256.delivered, s256.waiting), (Some(1), 0));
    close(db);
}

/// One cycle drains the backlogs of all sinks, each in the order its rows were saved.
#[test]
fn one_cycle_drains_every_sinks_backlog_in_order() {
    let sinks = ["a", "b", "c"].map(str::to_owned);
    let ready = |_: &str, _: i64, _: usize| true;
    let (db, made) = rotation("resume-each-sink", (&sinks, 100), ready, (2, |_, _| {}));
    assert_eq!(made[0].0.0, Some(300));
    for sink in &sinks {
        let ids = made[0]
            .1
            .iter()
            .filter(|(s, _)| s == sink)
            .map(|(_, id)| *id);
        assert!(ids.eq(1..=100));
    }
    assert_eq!(made[1].0.0, Some(0));
    assert_eq!(db.sink_metrics("b").unwrap().delivered, Some(100));
    close(db);
}

/// While one sink waits to try a failed row again, another drains its backlog; the retry then comes
/// before the rows saved since.
#[test]
fn a_retry_comes_before_newer_rows_while_another_sink_drains() {
    let sinks = ["a", "b"].map(str::to_owned);
    let ready = |sink: &str, id: i64, before: usize| (sink, id) != ("a", 1) || before > 0;
    let more = |db: &Database, pass: usize| {
        insert_rows(db, 128 * pass as i64 + 1..128 * (pass as i64 + 1) + 1)
    };
    let (db, made) = rotation("retry-among-new-rows", (&sinks, 128), ready, (3, more));
    assert_eq!(made[0].1.len(), 129, "the other sink drains its backlog");
    assert_eq!(made[0].0, (Some(128), Some(1)));
    assert_eq!(made[1].1.len(), 384);
    assert_eq!(
        made[1].1.iter().find(|(s, _)| s == "a").unwrap().1,
        1,
        "the retry first"
    );
    assert_eq!(made[2].1.len(), 256);
    assert_eq!(db.sink_metrics("a").unwrap().retried, Some(1));
    close(db);
}

/// A seek and a DROP SINK of a sink owed a backlog of pending deliveries each remove the whole
/// backlog in one write, under one fixed memory limit however long the backlog is.
#[test]
fn a_seek_or_drop_removes_a_backlog_of_any_length_under_one_memory_limit() {
    let limit = (support::opening::open_floor() + (2 << 20)) as u64;
    for rows in [1_000, 4_000, 16_000] {
        let folder = folder(&format!("backlog-under-one-limit-{rows}"));
        let db = open(&folder);
        db.run_all(&[
            "CREATE TABLE grants (id INT PRIMARY KEY, issuer TEXT, subject TEXT, acl_id UUID)",
            "CREATE TABLE t (id INT PRIMARY KEY, c UUID ACL REFERENCES grants(acl_id))",
            "CREATE EVENT TYPE made WHEN INSERT ON t",
            "CREATE SINK out TYPE callback",
            "CREATE ROUTE r_out EVENT made TO out",
        ]);
        pending_backlog(&db, rows, 1000);
        run(&db, "DROP ROUTE r_out");
        close(db);
        assert!(raw::pending_deliveries(&folder).is_empty());
        type Removal = fn(&Database) -> contextdb::Result<()>;
        let seek: Removal = |db| db.seek_sink("out", None);
        let drop_sink: Removal = |db| db.execute("DROP SINK out", &params! {}).map(drop);
        for (name, removal) in [("seek", seek), ("drop", drop_sink)] {
            let copy = support::folder("backlog-under-one-limit-copy");
            std::fs::copy(folder.join("data"), copy.join("data")).unwrap();
            let db = open_limited(&copy, limit as usize);
            assert_eq!(db.sink_metrics("out").unwrap().waiting, rows as u64);
            let removed = removal(&db);
            if name == "seek" {
                assert_eq!(db.sink_metrics("out").unwrap().waiting, rows as u64);
            } else {
                assert!(shown(&db, "SHOW SINKS").is_empty());
            }
            close(db);
            let left = raw::pending_deliveries(&copy).len();
            assert!(
                removed.is_ok() && left == 0,
                "{name} of {rows}: {removed:?}, {left} left"
            );
        }
    }
    // Even at the disk limit, moving one offset over a long backlog fits without
    // spending a record for each delivery or discarding events to make room.
    let folder = folder("many-routes");
    let db = open(&folder);
    run(
        &db,
        "CREATE TABLE grants (id INT PRIMARY KEY, issuer TEXT, subject TEXT, acl_id UUID)",
    );
    run(
        &db,
        "CREATE TABLE t (id INT PRIMARY KEY, c UUID ACL REFERENCES grants(acl_id))",
    );
    run(&db, "CREATE EVENT TYPE made WHEN INSERT ON t");
    run(&db, "CREATE SINK out TYPE callback");
    let tx = db.transaction().unwrap();
    for n in 0..40 {
        tx.execute(
            &format!("CREATE ROUTE r{n:x<62} EVENT made TO out"),
            &params! {},
        )
        .unwrap();
    }
    tx.commit().unwrap();
    pending_backlog(&db, 8000, 8000);
    assert_eq!(db.sink_metrics("out").unwrap().waiting, 320_000);
    close(db);
    let oldest = raw::saved_event_ids(&folder)[0];
    let db = open(&folder);
    let limit = data_file(&folder);
    db.set_disk_limit(limit).unwrap();
    db.seek_sink("out", None).unwrap();
    assert_eq!(db.sink_metrics("out").unwrap().waiting, 320_000);
    assert!(data_file(&folder) <= limit);
    assert!(still_saved(&db, oldest));
    close(db);
    assert!(raw::pending_deliveries(&folder).is_empty());
}

/// A grant lookup that exceeds the remaining quota leaves all routes owed.
/// The principal is shared. The filter would have to make several copies of its name.
fn pending_backlog(db: &Database, rows: usize, batch: usize) {
    let other = context(2);
    for first in (0..rows).step_by(batch) {
        let values: Vec<_> = (first..first + batch)
            .map(|id| format!("({id}, '{other}')"))
            .collect();
        run(db, &format!("INSERT INTO t VALUES {}", values.join(", ")));
    }
    let room = if rows == 8000 { 256 } else { 24 };
    let principal = agent(&"x".repeat(room << 19));
    let code = db
        .connect_sink("out", Some(principal), |_, _, _| {
            panic!("grant lookup should fail")
        })
        .unwrap();
    db.set_memory_limit(db.memory_used().unwrap() + (room << 20) as u64)
        .unwrap();
    assert_eq!(
        db.finish_background_work().unwrap().memory_refused,
        Some(true)
    );
    code.disconnect();
    db.set_memory_limit(contextdb::MemoryLimit::Unlimited)
        .unwrap();
}

/// Refuses the first commit once armed, and arms its clock when it hears that refusal.
#[derive(Default)]
struct RefusesOnce {
    armed: std::sync::atomic::AtomicBool,
    clock: Arc<AfterRefusal>,
}

impl contextdb::DatabasePlugin for RefusesOnce {
    fn before_commit(
        &self,
        _: &contextdb::ChangeSet,
        _: contextdb::CommitSource,
    ) -> contextdb::Result<()> {
        match self.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
            true => Err(Error::Raised {
                message: "refused by the host".into(),
            }),
            false => Ok(()),
        }
    }

    fn commit_failed(&self, _: &contextdb::ChangeSet, _: contextdb::CommitSource, _: &Error) {
        *self.clock.refused.lock().unwrap() = Some(std::thread::current().id());
    }
}

/// A clock that runs its action at the refused thread's next reading.
#[derive(Default)]
struct AfterRefusal {
    refused: Mutex<Option<std::thread::ThreadId>>,
    action: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl contextdb::Clock for AfterRefusal {
    // A SQL sink reads elapsed time to set its retry before it saves the refusal.
    fn monotonic(&self) -> std::time::Duration {
        crate::support::elapsed(self)
    }

    fn now(&self) -> std::time::SystemTime {
        let refused = self
            .refused
            .lock()
            .unwrap()
            .take_if(|id| *id == std::thread::current().id());
        if refused.is_some() {
            let action = self.action.lock().unwrap().take().expect("replacement");
            action();
        }
        std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_800_000_000)
    }
}

/// Only the replacement may save the delivery if the old function is replaced
/// before its refusal can be saved.
#[test]
fn a_function_replaced_while_its_refusal_is_saved_leaves_the_replacement_clean() {
    let folder = folder("function-replaced-during-refusal");
    let plugin = Arc::new(RefusesOnce::default());
    let mut options = support::clock_options(plugin.clock.clone());
    options.plugin = Some(plugin.clone());
    let db = Arc::new(open_with(&folder, options).expect("open"));
    db.run_all(&[
        "CREATE TABLE jobs (id INT PRIMARY KEY)",
        "CREATE TABLE runs (id INT PRIMARY KEY)",
        "CREATE FUNCTION record_run AS 'INSERT INTO runs (id) VALUES ($jobs.id)'",
        "CREATE EVENT TYPE job_made WHEN INSERT ON jobs",
        "CREATE SINK runner FUNCTION record_run",
        "CREATE ROUTE jobs_to_runner EVENT job_made TO runner",
        "INSERT INTO jobs VALUES (1)",
    ]);
    let (handle, replaced) = (Arc::downgrade(&db), Arc::new(Mutex::new(None)));
    let into = replaced.clone();
    *plugin.clock.action.lock().unwrap() = Some(Box::new(move || {
        let db = handle.upgrade().expect("the store is open");
        let sql = "CREATE OR REPLACE FUNCTION record_run AS \
                   'INSERT INTO runs (id) VALUES ($jobs.id + 100)'";
        *into.lock().unwrap() = Some(db.execute(sql, &params! {}).map(drop));
    }));
    plugin
        .armed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let report = db.step_background_work().unwrap();
    let replaced = replaced.lock().unwrap().take();
    assert!(matches!(replaced, Some(Ok(()))), "{replaced:?}");
    assert_eq!(report.delivered, Some(0));
    assert_eq!(report.work_remaining, Some(true));
    assert!(rows(&*db, "SELECT id FROM runs").is_empty());
    let shown = sink_row(&db, "runner");
    assert_eq!(shown["waiting"], Value::Int64(1));
    assert_eq!(shown["attempts"], Value::Int64(0));
    assert_eq!(shown["last_failure"], Value::Null);

    let report = db.finish_background_work().unwrap();
    assert_eq!(report.delivered, Some(1));
    assert_eq!(rows(&*db, "SELECT id FROM runs"), [[Value::Int64(101)]]);
    let shown = sink_row(&db, "runner");
    assert_eq!(
        (&shown["waiting"], &shown["last_failure"]),
        (&Value::Int64(0), &Value::Null),
        "the old function's refusal is not saved on the sink"
    );
    close(Arc::into_inner(db).expect("the only handle"));
}

/// A change of delivery kind is refused before making room, even when the event only
/// arrived after a transaction staged the change and the schema has stayed the same.
#[test]
fn a_change_of_sink_kind_never_deletes_the_events_that_refuse_it() {
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
    let callback = "CREATE OR REPLACE SINK out TYPE callback";
    let function = "CREATE OR REPLACE SINK out FUNCTION noop";
    for (kind, change) in [("callback", function), ("function", callback)] {
        for transaction in [false, true] {
            let folder = folder(&format!("sink-change-{kind}-{transaction}"));
            let now = Arc::new(AtomicU64::new(1_000_000));
            let db = open_with(&folder, clock_options(Arc::new(At(now.clone())))).unwrap();
            declare_out(&db);
            db.run_all(&[
                "CREATE FUNCTION noop AS 'SELECT $t.id'",
                "CREATE ROUTE a EVENT made TO out",
            ]);
            if kind == "function" {
                run(&db, function);
            }
            let pending = if transaction {
                run(&db, "SET EVENT_RETENTION_AGE '1 day'");
                let tx = db.transaction().unwrap();
                run(&tx, change);
                Some(tx)
            } else {
                run(&db, "CREATE TABLE fill (id INTEGER PRIMARY KEY, body TEXT)");
                fill_to_limit(&db, &folder);
                None
            };
            run(&db, "INSERT INTO t VALUES (1)");
            let saved = saved_events(&db);
            assert_eq!(sink_row(&db, "out")["waiting"], Value::Int64(1));
            let refused = match pending {
                Some(tx) => {
                    // Retention can retire the event even with the transaction's snapshot open.
                    now.fetch_add(2 * 24 * 60 * 60, SeqCst);
                    tx.commit().unwrap_err()
                }
                None => {
                    let tx = db.transaction().unwrap();
                    run(&tx, change);
                    let refused = tx.commit().unwrap_err();
                    assert!(
                        matches!(&refused, Error::SinkKindInUse { .. } if refused.message().contains("waiting deliveries")),
                        "{refused:?}"
                    );
                    assert_eq!(saved_events(&db), saved);
                    refusal(&db, change)
                }
            };
            assert!(
                matches!(&refused, Error::SinkKindInUse { .. } if refused.message().contains("waiting deliveries")),
                "{refused:?}"
            );
            assert_eq!(saved_events(&db), saved);
            assert_eq!(sink_row(&db, "out")["waiting"], Value::Int64(1));
        }
    }
}

/// The final declaration decides which code to release. The old callbacks can run a
/// standalone statement in their destructors, which takes both delivery and the turn.
#[test]
fn a_change_of_sink_kind_releases_only_replaced_callbacks_outside_the_turn() {
    let function = "CREATE OR REPLACE SINK out FUNCTION noop";
    let callback = "CREATE OR REPLACE SINK out TYPE callback";
    for transaction in [false, true] {
        let (paused, options) = paused_commit();
        let path = folder(&format!("sink-change-release-{transaction}"));
        let db = Arc::new(open_with(&path, options).unwrap());
        declare_out(&db);
        db.run_all(&[
            "CREATE FUNCTION noop AS 'SELECT $t.id'",
            "CREATE SINK second",
            "CREATE SINK spare",
            "CREATE SINK extra",
        ]);
        let attach = |sink, sql| {
            let returned = Arc::new(Mutex::new(None));
            let guard = RunsWhenLetGo {
                db: Arc::downgrade(&db),
                sql,
                returned: returned.clone(),
            };
            let code = db
                .connect_sink(sink, None, move |_, _, answer| {
                    let _guard = &guard;
                    answer.success()
                })
                .unwrap();
            (code, returned)
        };
        let (out, first) = attach("out", "DROP SINK spare");
        let (_second, second) = attach("second", "DROP SINK extra");
        let invalid = db.transaction().unwrap();
        run(&invalid, function);
        run(&*db, "DROP FUNCTION noop");
        assert!(matches!(
            invalid.commit(),
            Err(Error::DeclarationNotFound { .. })
        ));
        run(&*db, "CREATE FUNCTION noop AS 'SELECT $t.id'");
        let keep = db.transaction().unwrap();
        keep.run_all(&[function, callback]);
        keep.commit().unwrap();
        assert!(first.lock().unwrap().is_none());
        assert_eq!(sink_row(&db, "out")["connected"], Value::Bool(true));
        // While the replacement is notifying its host, switch back and reconnect. The old
        // callback must already be detached, and its later release must spare the new code.
        paused
            .armed
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let (connected, _new) = std::thread::scope(|scope| {
            let replacing = scope.spawn(|| {
                if transaction {
                    let tx = db.transaction().unwrap();
                    tx.run_all(&[function, "CREATE OR REPLACE SINK second FUNCTION noop"]);
                    tx.commit().unwrap();
                } else {
                    run(&*db, function);
                }
            });
            paused.meet.wait();
            run(&*db, callback);
            let connected = sink_row(&db, "out")["connected"].clone();
            let new = db
                .connect_sink("out", None, |_, _, answer| answer.success())
                .unwrap();
            paused.meet.wait();
            replacing.join().unwrap();
            (connected, new)
        });
        assert_eq!(connected, Value::Bool(false));
        assert!(matches!(*first.lock().unwrap(), Some((Ok(()), _))));
        if transaction {
            assert!(matches!(*second.lock().unwrap(), Some((Ok(()), _))));
        } else {
            assert!(second.lock().unwrap().is_none());
        }
        out.disconnect();
        assert_eq!(sink_row(&db, "out")["connected"], Value::Bool(true));
    }
}

include!("callback_metrics.rs");

mod delivery_turn {
    use super::*;

    // One step runs ready sinks in name order. Pause after the first sink's
    // commit, take the turn in the trigger, then let out read its event.
    fn step_during_write(
        open: impl FnOnce(contextdb::DatabaseOpenOptions) -> Database,
        write: &str,
        sql_sink: bool,
    ) -> Database {
        let (paused, mut options) = paused_commit();
        let clock = Arc::new(Hooked::default());
        options.clock = Some(clock.clone());
        let first = paused.clone();
        let waiting = Arc::new(Barrier::new(2));
        let release = waiting.clone();
        let arm = clock.clone();
        options.trigger("writing", move |_, _| {
            arm.arm_at(3 + u64::from(sql_sink));
            first.meet.wait();
            release.wait();
            Ok(())
        });
        let db = open(options);
        db.run_all(&[
            "CREATE TABLE start_step(id INT PRIMARY KEY)",
            "CREATE TABLE started(id INT PRIMARY KEY)",
            "CREATE FUNCTION mark_start AS 'INSERT INTO started VALUES ($start_step.id)'",
            "CREATE EVENT TYPE ready WHEN INSERT ON start_step",
            "CREATE SINK first FUNCTION mark_start",
            "CREATE ROUTE begin_step EVENT ready TO first",
            "INSERT INTO start_step VALUES (1)",
        ]);
        // The listener reads first. Ignore its later readings. On the job
        // thread the first sink reports both clocks, a SQL sink dates its
        // attempt, then either kind samples the clock waiting for the turn.
        let listener = Arc::downgrade(&clock);
        *clock.action.lock().unwrap() = Some(Box::new(move || {
            listener
                .upgrade()
                .unwrap()
                .ignore
                .set(std::thread::current().id())
                .unwrap();
        }));
        clock.arm();
        paused
            .armed
            .store(true, std::sync::atomic::Ordering::SeqCst);
        std::thread::scope(|scope| {
            let step = scope.spawn(|| db.step_background_work().unwrap());
            paused.meet.wait();
            *clock.action.lock().unwrap() = Some(Box::new(move || {
                waiting.wait();
            }));
            run(&db, write);
            step.join().unwrap();
        });
        let jobs = db.maintenance_jobs().unwrap();
        let job = jobs
            .iter()
            .find(|j| matches!(&j.job, contextdb::JobName::Sink { sink } if sink == "out"))
            .unwrap();
        assert_eq!(job.overtaken, 0, "{job:?}");
        drop(jobs);
        db
    }

    #[test]
    fn a_principal_sink_delivers_a_large_event_across_an_unrelated_commit() {
        let body = "x".repeat((1 << 20) - 1024);
        let (send, seen) = mpsc::channel();
        let db = step_during_write(
            |options| {
                let db = open_with(&folder("large-principal"), options).unwrap();
                db.run_all(&[
                    "CREATE TABLE busy(id INT PRIMARY KEY)",
                    "CREATE TRIGGER writing ON busy WHEN INSERT",
                    "CREATE TABLE notes(id INT PRIMARY KEY, body TEXT)",
                    "SET EVENT_INLINE_LIMIT 1M",
                    "CREATE EVENT TYPE made WHEN INSERT ON notes",
                    "CREATE SINK out MAX_WAITING_BYTES 1M",
                    "CREATE ROUTE to_out EVENT made TO out",
                ]);
                db.execute(
                    "INSERT INTO notes VALUES (1,$body)",
                    &params! {"body"=>body.clone()},
                )
                .unwrap();
                db.connect_sink("out", Some(agent("a")), move |_, event, answer| {
                    send.send(event.values()["body"].clone()).unwrap();
                    answer.success()
                })
                .unwrap();
                db
            },
            "INSERT INTO busy VALUES (1)",
            false,
        );
        db.finish_background_work().unwrap();
        assert_eq!(seen.try_iter().collect::<Vec<_>>(), [text(&body)]);
        assert_eq!(sink_row(&db, "out")["waiting"], Value::Int64(0));
        close(db);
    }

    #[test]
    fn a_revoked_grant_hides_the_event_in_the_same_step() {
        let (send, seen) = mpsc::channel();
        let db = step_during_write(
            |options| {
                let db = store_with_grants(
                    &folder("revoke-at-turn"),
                    options,
                    &["CREATE TRIGGER writing ON grants WHEN DELETE"],
                    &[(1, 1)],
                );
                db.connect_sink("out", Some(agent("a")), move |_, _, answer| {
                    send.send(()).unwrap();
                    answer.success()
                })
                .unwrap();
                db
            },
            "DELETE FROM grants WHERE id = 1",
            false,
        );
        assert_eq!(sink_row(&db, "out")["waiting"], Value::Int64(0));
        db.finish_background_work().unwrap();
        assert_eq!(seen.try_iter().count(), 0);
        close(db);
    }

    #[test]
    fn a_function_sink_reads_the_live_value_at_its_turn() {
        for (table, action, write, expected) in [
            ("busy", "INSERT", "INSERT INTO busy VALUES (1)", "before"),
            (
                "notes",
                "UPDATE",
                "UPDATE notes SET body = 'after' WHERE id = 1",
                "after",
            ),
        ] {
            let db = step_during_write(
                |options| {
                    let db = open_with(&folder(table), options).unwrap();
                    db.run_all(&[
                    "CREATE TABLE busy(id INT PRIMARY KEY)",
                    "CREATE TABLE notes(id INT PRIMARY KEY, body TEXT)",
                    "CREATE TABLE copies(body TEXT)",
                    "CREATE FUNCTION copy_note AS 'INSERT INTO copies VALUES (''old'')'",
                    "CREATE EVENT TYPE made WHEN INSERT ON notes",
                    "CREATE SINK out FUNCTION copy_note",
                    "CREATE ROUTE to_out EVENT made TO out",
                    &format!("INSERT INTO notes VALUES (1, '{}')", "x".repeat(2048)),
                    "UPDATE notes SET body = 'before' WHERE id = 1",
                    "CREATE OR REPLACE FUNCTION copy_note AS 'INSERT INTO copies VALUES ($notes.body)'",
                    &format!("CREATE TRIGGER writing ON {table} WHEN {action}"),
                ]);
                    assert_eq!(
                        json(&row_events(&db)[0], "body")["omitted_columns"][0],
                        "body"
                    );
                    db
                },
                write,
                true,
            );
            assert_eq!(rows(&db, "SELECT body FROM copies"), [vec![text(expected)]]);
            assert_eq!(sink_row(&db, "out")["waiting"], Value::Int64(0));
            close(db);
        }
    }
}

/// Admission saved the delivery, but the program has not been given its body yet.
#[test]
fn a_purge_before_the_callback_starts_keeps_the_erased_body_out_of_the_call() {
    let (pause, options) = paused_commit();
    let db = open_with(&folder("purge-before-callback"), options).unwrap();
    run(&db, "CREATE TABLE t (id INT PRIMARY KEY, body TEXT)");
    run(&db, "CREATE EVENT TYPE made WHEN INSERT ON t");
    run(&db, "CREATE SINK out TYPE callback");
    run(&db, "CREATE ROUTE send EVENT made TO out");
    run(&db, "INSERT INTO t VALUES (1, 'river violet'), (2, 'kept')");
    db.finish_background_work().unwrap();
    let seen = connect(&db, "out").events;
    pause.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    std::thread::scope(|scope| {
        let pass = scope.spawn(|| db.finish_background_work());
        pause.meet.wait();
        run(&db, "PURGE FROM t WHERE id = 1");
        let before = seen.lock().unwrap().len();
        let left = row_events(&db);
        pause.meet.wait();
        pass.join().unwrap().unwrap();
        assert_eq!(before, 0);
        assert_eq!(left.len(), 1);
    });
    let seen = seen.lock().unwrap();
    let bodies: Vec<_> = seen.iter().map(|e| e.values()["body"].clone()).collect();
    assert_eq!(bodies, [text("kept")]);
}

/// The call for row 1 of `t` is admitted and has not begun when `meanwhile` runs. Gives the store
/// and the bodies the sink's code was given after that. One failure would suspend the sink.
fn bodies_given_after<R>(
    name: &str,
    meanwhile: impl FnOnce(&Database) -> R,
) -> (Database, R, Vec<Option<Value>>) {
    let (pause, options) = paused_commit();
    let db = open_with(&folder(name), options).unwrap();
    run(&db, "CREATE TABLE t (id INT PRIMARY KEY, body TEXT)");
    run(&db, "CREATE TABLE other (id INT PRIMARY KEY)");
    run(&db, "INSERT INTO other VALUES (5)");
    run(&db, "CREATE EVENT TYPE made WHEN INSERT ON t");
    run(&db, "CREATE SINK out TYPE callback SUSPEND_AFTER_FAILURES 1");
    run(&db, "CREATE ROUTE send EVENT made TO out");
    run(&db, "INSERT INTO t VALUES (1, 'river violet')");
    db.finish_background_work().unwrap();
    let seen = connect(&db, "out").events;
    pause.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    let done = std::thread::scope(|scope| {
        let pass = scope.spawn(|| db.finish_background_work());
        pause.meet.wait();
        let done = meanwhile(&db);
        let before = seen.lock().unwrap().len();
        pause.meet.wait();
        pass.join().unwrap().unwrap();
        assert_eq!(before, 0, "the code is called only after all that");
        done
    });
    db.finish_background_work().unwrap();
    let body = |event: &SinkEvent| event.values().get("body").cloned();
    let given = seen.lock().unwrap().iter().map(body).collect();
    (db, done, given)
}

/// `first` runs, retention deletes the event of row 1, and a PURGE of the row answers that it is
/// done.
fn bodies_given_after_a_purge_without_the_event(name: &str, first: &[&str]) -> Vec<Option<Value>> {
    let (_db, (event, left), given) = bodies_given_after(name, |db| {
        let event = shown_event_id(&row_events(db)[0]);
        for sql in first {
            run(db, sql);
        }
        run(db, "SET EVENT_RETENTION_SIZE 1");
        run(db, "INSERT INTO t VALUES (2, 'kept')");
        run(db, "INSERT INTO t VALUES (3, 'kept')");
        let left = row_events(db);
        run(db, "PURGE FROM t WHERE id = 1");
        (event, left)
    });
    assert!(
        left.iter().all(|row| shown_event_id(row) != event),
        "retention deleted the event before the PURGE: {left:?}"
    );
    given
}

#[test]
fn a_purge_keeps_the_erased_body_out_of_a_call_whose_event_retention_deleted() {
    let given = bodies_given_after_a_purge_without_the_event("purge-after-retention", &[]);
    assert!(
        given.iter().all(|body| *body == Some(text("kept"))),
        "the PURGE answered that the row is erased, so nobody is told its text: {given:?}"
    );
}

#[test]
fn a_purge_of_a_deleted_row_keeps_its_body_out_of_a_call_whose_event_retention_deleted() {
    let delete = ["DELETE FROM t WHERE id = 1"];
    let given = bodies_given_after_a_purge_without_the_event("purge-deleted-retention", &delete);
    assert!(
        given.iter().all(|body| *body == Some(text("kept"))),
        "the PURGE answered that the row is erased, so nobody is told its text: {given:?}"
    );
}

#[test]
fn a_call_that_a_purge_of_another_table_cancelled_is_given_again_once_and_in_order() {
    let (db, (), given) = bodies_given_after("purge-cancels-a-waiting-call", |db| {
        run(db, "INSERT INTO t VALUES (2, 'kept')");
        run(db, "PURGE FROM other WHERE id = 5");
    });
    assert_eq!(
        given,
        [Some(text("river violet")), Some(text("kept"))],
        "both events are still there, and the code was called for neither before the PURGE"
    );
    let sink = sink_row(&db, "out");
    assert_eq!(sink["waiting"], Value::Int64(0));
    assert_ne!(
        sink["state"],
        text("suspended"),
        "the code never failed, and one failure is what suspends it"
    );
}

#[test]
fn a_dropped_tables_text_is_kept_out_of_a_call_whose_event_retention_deleted() {
    let (_db, (event, left), given) = bodies_given_after("drop-table-after-retention", |db| {
        let event = shown_event_id(&row_events(db)[0]);
        run(db, "CREATE EVENT TYPE noted WHEN INSERT ON other");
        run(db, "CREATE ROUTE send_noted EVENT noted TO out");
        run(db, "SET EVENT_RETENTION_SIZE 1");
        run(db, "INSERT INTO other VALUES (6)");
        run(db, "INSERT INTO other VALUES (7)");
        let left = row_events(db);
        run(db, "DROP ROUTE send");
        run(db, "DROP EVENT TYPE made");
        run(db, "DROP TABLE t");
        (event, left)
    });
    assert!(
        left.iter().all(|row| shown_event_id(row) != event),
        "retention deleted the event before the DROP: {left:?}"
    );
    assert!(
        given.iter().all(Option::is_none),
        "DROP TABLE answered that the table is gone, so nobody is told a row of it: {given:?}"
    );
}

/// Code for sink `out` that tells what it was called for and answers success once `go` is given.
fn answers_when_told(
    db: &Database,
) -> (
    SinkConnection,
    mpsc::Receiver<SinkEvent>,
    mpsc::Sender<()>,
) {
    let (told, called) = mpsc::channel();
    let (go, held) = mpsc::channel();
    let held = Mutex::new(held);
    let code = db.connect_sink("out", None, move |_, event, answer| {
        told.send(event).ok();
        held.lock().unwrap().recv().ok();
        answer.success();
    });
    (code.unwrap(), called, go)
}

fn response_awaited(db: &Database) -> Vec<WaitsFor> {
    let jobs = db.maintenance_jobs().unwrap();
    let out = |job: &&contextdb::MaintenanceJob| job.job == JobName::Sink { sink: "out".into() };
    match &jobs.iter().find(out).unwrap().state {
        JobState::Waits(on) => on.clone(),
        other => panic!("the sink's code has not answered: {other:?}"),
    }
}

/// The event of the call is gone by retention, and nothing says what row it was of.
#[test]
fn a_purge_of_another_table_starts_no_call_beside_one_whose_event_retention_deleted() {
    let db = open(&folder("purge-beside-a-running-call"));
    run(&db, "CREATE TABLE aside (id INT PRIMARY KEY)");
    run(&db, "INSERT INTO aside VALUES (1)");
    crate::support::declare_out(&db);
    run(&db, "CREATE ROUTE send EVENT made TO out");
    let (_code, called, go) = answers_when_told(&db);
    run(&db, "INSERT INTO t VALUES (1)");
    db.step_background_work().unwrap();
    let first = called.recv().unwrap().event_id;
    run(&db, "SET EVENT_RETENTION_SIZE 1");
    run(&db, "INSERT INTO t VALUES (2)");
    run(&db, "SET EVENT_RETENTION_SIZE 2M");
    run(&db, "INSERT INTO t VALUES (3)");
    let left: Vec<_> = row_events(&db).iter().rev().map(shown_event_id).collect();
    assert!(!left.contains(&first), "retention deleted it: {left:?}");
    run(&db, "PURGE FROM aside WHERE id = 1");
    for _ in 0..2 {
        db.step_background_work().unwrap();
        assert_eq!(
            response_awaited(&db),
            [WaitsFor::Response { event_id: first }],
            "a sink's code is called for one event at a time, and it still runs for the first"
        );
    }
    drop(go);
    db.finish_background_work().unwrap();
    let after: Vec<_> = called.try_iter().map(|event| event.event_id).collect();
    assert_eq!(after, left, "it goes on with the events that are left, oldest first");
}

/// One event waits for the sink by two routes, and there is room for one of them.
#[test]
fn a_purge_of_no_row_repeats_no_call_whose_event_lost_its_other_route_to_overflow() {
    let db = open(&folder("purge-beside-a-route-that-overflowed"));
    crate::support::declare_out(&db);
    run(&db, "CREATE ROUTE a EVENT made TO out");
    run(&db, "CREATE ROUTE b EVENT made TO out");
    run(&db, "INSERT INTO t VALUES (1)");
    let both = db.sink_metrics("out").unwrap().waiting_bytes;
    let first = connect(&db, "out");
    db.finish_background_work().unwrap();
    assert_eq!(first.events.lock().unwrap().len(), 2);
    first.connection.disconnect();
    let room = both * 3 / 4;
    run(
        &db,
        &format!(
            "CREATE OR REPLACE SINK out MAX_WAITING_BYTES {room} OVERFLOW_POLICY 'drop-oldest'"
        ),
    );
    run(&db, "INSERT INTO t VALUES (2)");
    let full = db.sink_metrics("out").unwrap();
    assert_eq!((full.waiting, full.missed_deliveries), (1, 1));

    let (_code, called, go) = answers_when_told(&db);
    db.step_background_work().unwrap();
    let call = called.recv().unwrap();
    assert_eq!((&*call.route, &call.values()["id"]), ("b", &Value::Int64(2)));
    run(&db, "PURGE FROM t WHERE id = 99");
    drop(go);
    db.finish_background_work().unwrap();
    let again: Vec<_> = called.try_iter().map(|event| event.event_id).collect();
    assert_eq!(again, [], "the code answered that it is done with this event");
    let done = db.sink_metrics("out").unwrap();
    assert_eq!(
        (done.waiting, done.delivered, done.uncertain),
        (0, Some(3), 0),
        "the PURGE erased nothing, so the answer counts"
    );
}

/// The two ways to erase row 1 of `t`, and the event of its insert with it.
const ERASES: [(&str, &[&str]); 2] = [
    ("purge", &["PURGE FROM t WHERE id = 1"]),
    (
        "drop table",
        &["DROP ROUTE send", "DROP EVENT TYPE made", "DROP TABLE t"],
    ),
];

/// A store whose sink `out` is sent the inserts into `t` by the route `send` and those into
/// `stays` by the route `keep`.
fn two_tables_to_out(name: &str) -> Database {
    let db = open(&folder(name));
    crate::support::declare_out(&db);
    db.run_all(&[
        "CREATE ROUTE send EVENT made TO out",
        "CREATE TABLE stays (id INT PRIMARY KEY)",
        "CREATE EVENT TYPE noted WHEN INSERT ON stays",
        "CREATE ROUTE keep EVENT noted TO out",
    ]);
    db
}

/// The user's code need not bear two calls at once, so when the row it works on is erased, by a
/// PURGE or with its table, the next event waits until that code has returned.
#[test]
fn erasing_the_row_a_sinks_code_works_on_starts_no_second_call_beside_it() {
    for ((way, erase), panics) in ERASES.into_iter().flat_map(|w| [(w, false), (w, true)]) {
        let db = two_tables_to_out(&format!("erase-the-running-row-{way}-{panics}"));
        let (told, called) = mpsc::channel();
        let (go, held) = mpsc::channel::<()>();
        let held = Mutex::new(held);
        let running = std::sync::atomic::AtomicBool::new(false);
        let _code = db
            .connect_sink("out", None, move |_, event, answer| {
                use std::sync::atomic::Ordering::SeqCst;
                let beside = running.swap(true, SeqCst);
                let id = event.values()["id"].clone();
                told.send((event.event_id, id.clone(), beside)).unwrap();
                held.lock().unwrap().recv().ok();
                running.store(false, SeqCst);
                assert!(!panics || id != Value::Int64(1), "on purpose");
                answer.success();
            })
            .unwrap();
        run(&db, "INSERT INTO t VALUES (1)");
        db.step_background_work().unwrap();
        assert_eq!(called.recv().unwrap().1, Value::Int64(1));
        run(&db, "INSERT INTO stays VALUES (2)");
        let second = shown_event_id(&row_events(&db)[0]);
        db.run_all(erase);
        for _ in 0..2 {
            db.step_background_work().unwrap();
            assert!(
                !response_awaited(&db).contains(&WaitsFor::Response { event_id: second }),
                "{way}, panics: {panics}: the code still works on row 1, so it is not given row 2"
            );
        }
        drop(go);
        db.finish_background_work().unwrap();
        let after: Vec<_> = called.try_iter().collect();
        assert_eq!(
            after,
            [(second, Value::Int64(2), false)],
            "{way}, panics: {panics}: once it has returned it is given row 2, and row 1 never again"
        );
        assert_eq!(sink_row(&db, "out")["waiting"], Value::Int64(0));
    }
}

/// Code that never comes back holds up its sink until a user passes over its event. That works
/// too when the event was erased, by a PURGE or with its table: the job report still names it, SKIP
/// EVENT of that name lets the sink go on, and since the event is gone the skip loses no delivery.
#[test]
fn skipping_the_erased_event_a_sinks_code_hangs_on_lets_the_sink_go_on() {
    for (way, erase) in ERASES {
        skip_an_erased_event(way, erase, "");
        skip_an_erased_event(way, erase, " ROUTE send");
    }
}

/// `route` is what the last SKIP of the erased event says after its id.
fn skip_an_erased_event(way: &str, erase: &[&str], route: &str) {
    let db = two_tables_to_out(&format!("skip-erased-{way}{route}"));
    let (told, called) = mpsc::channel();
    let (go, held) = mpsc::channel::<()>();
    let held = Mutex::new(held);
    let _code = db
        .connect_sink("out", None, move |_, event, answer| {
            let id = event.values()["id"].clone();
            let hangs = id == Value::Int64(1);
            told.send((event.event_id, id, answer)).unwrap();
            if hangs {
                held.lock().unwrap().recv().ok();
            }
        })
        .unwrap();
    run(&db, "INSERT INTO t VALUES (1)");
    db.step_background_work().unwrap();
    let (erased, _, late) = called.recv().unwrap();
    for id in [2, 3] {
        run(&db, &format!("INSERT INTO stays VALUES ({id})"));
    }
    let [third, second] = [0, 1].map(|at| shown_event_id(&row_events(&db)[at]));
    db.run_all(erase);
    let missed = || db.sink_metrics("out").unwrap().missed_deliveries;
    let missed_before = missed();
    let skip = |event: EventId| format!("ALTER SINK out SKIP EVENT '{event}'");
    let not_there = |sql: &str| {
        let error = refusal(&db, sql);
        assert!(
            matches!(&error, Error::SinkNotAtEvent { event_id, .. } if *event_id == erased),
            "{way}{route}: {sql}: {error:?}"
        );
    };
    // The event came by the route `send`, so by `keep` nothing waits at it. Passing over the next
    // event is one delivery missed, and says nothing of the code that hangs.
    not_there(&format!("{} ROUTE keep", skip(erased)));
    run(&db, &skip(second));
    db.step_background_work().unwrap();
    assert_eq!(
        response_awaited(&db),
        [WaitsFor::Response { event_id: erased }],
        "{way}{route}: the code still hangs on row 1, so the sink is given nothing else"
    );
    let kept = || (missed(), watermark(&db), support::saved_events(&db));
    let before = kept();
    assert_eq!(before.0, missed_before + 1, "{way}: row 2 was passed over");
    run(&db, &format!("{}{route}", skip(erased)));
    assert_eq!(
        kept(),
        before,
        "{way}{route}: row 1 was erased already: the skip of its event misses no delivery and saves nothing"
    );
    db.step_background_work().unwrap();
    assert_eq!(
        response_awaited(&db),
        [WaitsFor::Response { event_id: third }],
        "{way}{route}: the sink goes on with row 3 while the code still hangs on row 1"
    );
    let (at, row, answer) = called.recv().unwrap();
    assert_eq!((at, row), (third, Value::Int64(3)));
    not_there(&skip(erased)); // nothing waits there any more
    late.success();
    drop(go);
    db.finish_background_work().unwrap();
    let counts = || {
        let now = db.sink_metrics("out").unwrap();
        (now.waiting, now.delivered)
    };
    assert_eq!(counts(), (1, Some(0)), "{way}: the late answer is no answer to row 3");
    answer.success();
    db.finish_background_work().unwrap();
    assert_eq!(counts(), (0, Some(1)), "{way}: row 3 is delivered");
    assert_eq!(missed(), missed_before + 1, "{way}: row 2 alone was missed");
    assert!(called.try_recv().is_err(), "{way}{route}: no other call was made");
}
