/// Only a failure reported by the first call changes the durable failure field.
#[test]
fn last_callback_failure_follows_delivery_order() {
    use contextdb::SinkError;

    for (failure, error) in [
        ("transient", SinkError::Transient("later".into())),
        ("uncertain", SinkError::OutcomeUncertain("unknown".into())),
    ] {
        for (order, sizes, expected) in [
            ("before", [2 << 20, 8], Value::Null),
            ("after", [8, 2 << 20], text(failure)),
        ] {
            let path = folder(&format!("callback-memory-{order}-{failure}"));
            let db = queue_sizes_on(open(&path), sizes);
            run(
                &db,
                "CREATE OR REPLACE SINK outgoing SUSPEND_AFTER_FAILURES 1",
            );
            let error = error.clone();
            let _connected = db
                .connect_sink("outgoing", None, move |_, _, answer| {
                    answer.failure(error.clone())
                })
                .unwrap();
            db.set_memory_limit((opening::open_floor() + (1 << 20)) as u64)
                .unwrap();
            let report = db.finish_background_work().unwrap();
            assert_eq!(
                (report.delivered, report.deferred_deliveries),
                (Some(0), Some(1))
            );
            let metrics = db.sink_metrics("outgoing").unwrap();
            assert_eq!(
                (metrics.waiting, metrics.memory_refusals),
                (2, Some(u64::from(order == "before")))
            );
            assert_eq!(sink_row(&db, "outgoing")["last_failure"], expected);
            let db = reopen(db, &path);
            assert_eq!(sink_row(&db, "outgoing")["last_failure"], expected);
            assert_eq!(
                sink_row(&db, "outgoing")["failures_in_a_row"],
                Value::Int64(i64::from(order == "after"))
            );
            db.set_memory_limit(contextdb::MemoryLimit::Unlimited)
                .unwrap();
            if order == "after" {
                run(&db, "ALTER SINK outgoing RESUME");
            }
            let recovered = connect(&db, "outgoing");
            assert_eq!(db.finish_background_work().unwrap().delivered, Some(2));
            assert_eq!(row_ids(&recovered.events), [1, 2]);
            close(db);
        }
    }
}

fn insert_small_callback_rows(db: &Database, ids: std::ops::RangeInclusive<i64>) {
    let values: Vec<_> = ids.map(|id| format!("({id}, 'small')")).collect();
    run(
        db,
        &format!("INSERT INTO queued VALUES {}", values.join(", ")),
    );
}

/// Sibling routes keep order across a memory wait. Each event is examined once.
#[test]
fn waiting_sibling_routes_keep_log_counts_and_order() {
    for (name, more) in [("empty-log", false), ("share-spent", true)] {
        let path = folder(&format!("callback-wrap-{name}"));
        let options = clock_options(Arc::new(At(Default::default())));
        let db = queue_sizes_on(open_with(&path, options).unwrap(), []);
        run(&db, "CREATE ROUTE sibling EVENT added TO outgoing");
        db.execute(
            "INSERT INTO queued VALUES (1, $body)",
            &params! { "body" => "x".repeat(2 << 20) },
        )
        .unwrap();
        insert_small_callback_rows(&db, 2..=129);

        let seen = Arc::new(Mutex::new(Vec::new()));
        let calls = seen.clone();
        let _connected = db
            .connect_sink("outgoing", None, move |_, event, answer| {
                let Value::Int64(id) = event.values()["id"] else {
                    panic!("integer row id");
                };
                calls.lock().unwrap().push((id, event.route.clone()));
                answer.success()
            })
            .unwrap();
        db.set_memory_limit((opening::open_floor() + (1 << 20)) as u64)
            .unwrap();
        assert_eq!(db.finish_background_work().unwrap().delivered, Some(0));
        let before = db.sink_metrics("outgoing").unwrap();
        assert_eq!((before.waiting, before.memory_refusals), (258, Some(1)));
        assert!(seen.lock().unwrap().is_empty());

        db.set_memory_limit(contextdb::MemoryLimit::Unlimited)
            .unwrap();
        run(&db, "CREATE TABLE other_events (id INT PRIMARY KEY)");
        run(
            &db,
            "CREATE EVENT TYPE other_made WHEN INSERT ON other_events",
        );
        run(&db, "CREATE SINK elsewhere TYPE callback");
        run(
            &db,
            "CREATE ROUTE other_route EVENT other_made TO elsewhere",
        );
        run(&db, "INSERT INTO other_events VALUES (1)");
        if more {
            insert_small_callback_rows(&db, 130..=258);
        }
        let last = if more { 258 } else { 129 };
        let expected: Vec<_> = (1..=last)
            .flat_map(|id| ["notify", "sibling"].map(|r| (id, r.to_owned())))
            .collect();
        assert_eq!(
            db.finish_background_work().unwrap().delivered,
            Some(2 * last as u64)
        );
        assert_eq!(*seen.lock().unwrap(), expected);
        assert_eq!(
            db.sink_metrics("outgoing").unwrap().entries_examined,
            Some(last as u64)
        );
        assert_eq!(db.sink_metrics("outgoing").unwrap().waiting, 0);
        close(db);
    }
}

/// Interrupt a large delivery twice. Its identity and uncertainty survive both kills.
#[test]
fn interrupted_callback_uncertainty_stays_visible_as_calls_recover() {
    if let Some(role) = role() {
        let db = open(&role.folder);
        let expected = 1;
        let _connected = db
            .connect_sink("outgoing", None, move |_, event, _answer| {
                assert_eq!(event.values()["id"], Value::Int64(expected));
                say(format!("cut {}", event.event_id));
                wait_to_be_killed("inside callback")
            })
            .unwrap();
        db.finish_background_work().unwrap();
        panic!("expected the callback to wait to be killed");
    }

    let path = folder("callback-uncertainty-after-two-kills");
    close(queue_sizes_on(open(&path), [2 << 20, 8]));
    let mut interrupted = Vec::new();
    // The call a kill cut was the event's first, then its second: only the second finds a call
    // that did not succeed, so only then is the event what the sink is blocked on.
    for (name, attempts) in [("large", 0), ("retry", 1)] {
        let mut child = Child::start(
            "interrupted_callback_uncertainty_stays_visible_as_calls_recover",
            name,
            &path,
        );
        let before = child.until("inside callback");
        let id = before
            .iter()
            .find_map(|line| line.strip_prefix("cut "))
            .unwrap();
        interrupted.push(id.parse::<EventId>().unwrap());
        child.kill();
        let blocked = (attempts > 0).then(|| interrupted[0]);
        let reader = ReadSession::open(&path, Default::default()).unwrap();
        let status = reader.event_bus_status().unwrap();
        assert_eq!(
            status.sinks[0].metrics.blocked_on_event, blocked,
            "{name}: the status names an event once it is called again after a call cut off"
        );
        let row = &shown(&reader, "SHOW SINKS")[0];
        let named = blocked.map_or(Value::Null, |id| text(&id.to_string()));
        assert_eq!(
            (&row["blocked_on_event"], &row["attempts"]),
            (&named, &Value::Int64(attempts)),
            "{name}: SHOW SINKS says the same"
        );
    }

    let reader = ReadSession::open(&path, Default::default()).unwrap();
    let offline = reader.event_bus_status().unwrap();
    assert_eq!(
        (
            offline.sinks[0].metrics.waiting,
            offline.sinks[0].metrics.uncertain
        ),
        (2, 1)
    );
    drop((offline, reader));
    assert_eq!(interrupted[0], interrupted[1]);
    let (now, opts) = sink_clock();
    now.store(1_700_000_000, std::sync::atomic::Ordering::SeqCst);
    let db = Arc::new(open_with(&path, opts).unwrap());
    db.set_memory_limit(contextdb::MemoryLimit::Unlimited)
        .unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let blocked = Arc::new(Mutex::new(Vec::new()));
    let (writer, called, naming) = (Arc::downgrade(&db), seen.clone(), blocked.clone());
    let _connected = db
        .connect_sink("outgoing", None, move |_, event, answer| {
            let writer = writer.upgrade().unwrap();
            let mut calls = called.lock().unwrap();
            let first = !calls.iter().any(|(id, _)| *id == event.event_id);
            let during = writer.sink_metrics("outgoing").unwrap();
            calls.push((event.event_id, during.uncertain));
            naming.lock().unwrap().push(during.blocked_on_event);
            if event.values()["id"] == Value::Int64(3) && first {
                answer.failure(contextdb::SinkError::OutcomeUncertain("unknown".into()))
            } else {
                answer.success()
            }
        })
        .unwrap();
    assert_eq!(db.sink_metrics("outgoing").unwrap().uncertain, 1);
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(2));
    {
        let events = seen.lock().unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0], (interrupted[0], 1));
        assert!(events[1].0 > events[0].0);
    }
    let metrics = db.sink_metrics("outgoing").unwrap();
    assert_eq!((metrics.waiting, metrics.uncertain), (0, 1));

    insert_small_callback_rows(&db, 3..=3);
    assert_eq!(
        db.finish_background_work().unwrap().deferred_deliveries,
        Some(1)
    );
    let pending = db.sink_metrics("outgoing").unwrap();
    assert_eq!((pending.waiting, pending.uncertain), (1, 2));
    next_poll(&now);
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));
    let calls = seen.lock().unwrap();
    assert_eq!(calls[2], calls[3], "retry of a known uncertain outcome");
    assert_eq!(calls[3].1, 2);
    assert_eq!(
        *blocked.lock().unwrap(),
        [Some(interrupted[0]), None, None, Some(calls[3].0)],
        "each event is named during a repeated call and not during its first"
    );
    let metrics = db.sink_metrics("outgoing").unwrap();
    assert_eq!((metrics.waiting, metrics.uncertain), (0, 2));
}

#[test]
fn an_uncertain_delivery_settled_after_grant_revocation_still_counts_as_uncertain() {
    let path = folder("uncertain-callback-grant-revoked");
    let db = store_with_grants(&path, Default::default(), &[], &[(1, 1)]);
    let connection = db
        .connect_sink("out", Some(agent("a")), |_, _, answer| {
            answer.failure(contextdb::SinkError::OutcomeUncertain("unknown".into()))
        })
        .unwrap();
    let first = db.finish_background_work().unwrap();
    assert_eq!(
        (first.delivered, first.deferred_deliveries),
        (Some(0), Some(1))
    );
    run(&db, "DELETE FROM grants WHERE id = 1");
    connection.disconnect();

    let db = reopen(db, &path);
    let before = db.sink_metrics("out").unwrap();
    assert_eq!((before.waiting, before.uncertain), (1, 1));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let calls = seen.clone();
    let connection = db
        .connect_sink("out", Some(agent("a")), move |_, event, answer| {
            calls.lock().unwrap().push(event.event_id);
            answer.success()
        })
        .unwrap();
    let settled = db.finish_background_work().unwrap();
    assert_eq!(
        (settled.delivered, settled.deferred_deliveries),
        (Some(0), Some(0))
    );
    let after = db.sink_metrics("out").unwrap();
    assert_eq!((after.waiting, after.uncertain), (0, 1));
    assert_eq!(
        (after.delivered, after.retried, after.missed_deliveries),
        (Some(0), Some(0), 0)
    );
    assert!(seen.lock().unwrap().is_empty());
    connection.disconnect();
    close(db);
}

/// `SHOW SINKS` names the oldest failed event, for the user to give up with `SKIP EVENT`. While
/// code runs on an event for the first time nothing has failed: the call may just succeed.
#[test]
fn a_sink_is_blocked_on_an_event_only_after_a_first_call_did_not_succeed() {
    let db = delivery_queue(&folder("blocked-from-the-second-call"), 8, 1);
    let event = shown_event_id(&row_events(&db)[0]);
    let named = |case: &str, blocked: Option<EventId>| {
        let (metrics, shown) = (
            db.sink_metrics("outgoing").unwrap(),
            sink_row(&db, "outgoing"),
        );
        assert_eq!(metrics.blocked_on_event, blocked, "{case}");
        assert_reported_metrics(&metrics, &shown);
        assert_eq!(
            shown["attempts"],
            Value::Int64(i64::from(blocked.is_some())),
            "{case}"
        );
    };
    // The code keeps its answer, so the call is out until the answer comes.
    let connect_slow = || {
        let (keep, answers) = mpsc::channel();
        let code = db.connect_sink("outgoing", None, move |_, _, answer| {
            keep.send(answer).unwrap();
        });
        (code.unwrap(), answers)
    };
    let (code, answers) = connect_slow();
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(0));
    let first = answers.try_recv().expect("the first call is out");
    named("while the first call is out", None);
    code.disconnect();
    drop(first);
    let (code, answers) = connect_slow();
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(0));
    let second = answers.try_recv().expect("the second call is out");
    named("while it is called again after a call cut off", Some(event));
    second.success();
    db.finish_background_work().unwrap();
    assert_eq!(sink_row(&db, "outgoing")["waiting"], Value::Int64(0));
    assert_eq!(
        db.sink_metrics("outgoing").unwrap().blocked_on_event,
        None,
        "once it is delivered nothing blocks the sink"
    );
    code.disconnect();
    close(db);
}

/// Disconnects the sink it holds in the commit that hands the sink an event, before its code runs.
#[derive(Default)]
struct DisconnectBeforeTheCall(Mutex<Option<contextdb::SinkConnection>>);
impl contextdb::DatabasePlugin for DisconnectBeforeTheCall {
    fn after_commit(&self, _: &contextdb::ChangeSet, _: contextdb::CommitSource) {
        if let Some(code) = self.0.lock().unwrap().take() {
            code.disconnect();
        }
    }
}

/// Ends another program in its call for the first event of the `delivery_queue` at `path`.
fn end_in_the_first_call(path: &std::path::Path) {
    // The child is called with that event and waits there to be killed.
    let mut child = Child::start(
        "interrupted_callback_uncertainty_stays_visible_as_calls_recover",
        "cut",
        path,
    );
    child.until("inside callback");
    child.kill();
}

/// The store at `path`, and what disconnects the code it is given before the call.
fn open_with_early_disconnect(path: &std::path::Path) -> (Database, Arc<DisconnectBeforeTheCall>) {
    let early = Arc::new(DisconnectBeforeTheCall::default());
    let mut options = contextdb::DatabaseOpenOptions::default();
    options.plugin = Some(early.clone());
    let db = open_with(path, options).unwrap();
    db.finish_background_work().unwrap();
    (db, early)
}

/// A call that the end of a program cut off may have done its work or not. `uncertain` counts it
/// once, whatever programs that disconnect before their call, and the next call itself, do after.
#[test]
fn a_call_cut_off_by_the_end_of_a_program_is_counted_uncertain_once() {
    for (disconnects, panics) in [(0, false), (1, false), (3, true)] {
        let what = format!("{disconnects} early disconnects, then a call that panics: {panics}");
        let path = folder(&format!("cut-off-counted-once-{disconnects}"));
        close(delivery_queue(&path, 8, 1));
        end_in_the_first_call(&path);
        let (db, early) = open_with_early_disconnect(&path);
        for _ in 0..disconnects {
            let code = db.connect_sink("outgoing", None, |_, _, _| panic!("it was called"));
            *early.0.lock().unwrap() = Some(code.unwrap());
            db.finish_background_work().unwrap();
            assert!(early.0.lock().unwrap().is_none(), "{what}: disconnected");
        }
        // No later try comes: the first failure suspends the sink.
        run(
            &db,
            "CREATE OR REPLACE SINK outgoing TYPE callback SUSPEND_AFTER_FAILURES 1",
        );
        let _code = db
            .connect_sink("outgoing", None, move |_, _, answer| {
                assert!(!panics, "on purpose");
                answer.failure(contextdb::SinkError::Transient("later".into()));
            })
            .unwrap();
        db.finish_background_work().unwrap();
        let shown = sink_row(&db, "outgoing");
        assert_eq!(shown["state"], text("suspended"), "{what}: it was called");
        let counted = db.sink_metrics("outgoing").unwrap().uncertain;
        assert_eq!(counted, 1, "{what}: one call was cut off");
    }
}

/// A program that disconnects before its code was called has tried nothing. So the first call that
/// does come names no event for the user to give up; where an earlier program ended in a call,
/// that call is the one attempt, however often a program disconnected since.
#[test]
fn a_disconnect_before_the_code_was_called_is_no_attempt() {
    for (case, tried) in [("no call yet", 0), ("a program ended in a call", 1)] {
        let path = folder(&format!("disconnect-before-the-call-{tried}"));
        let db = delivery_queue(&path, 8, 1);
        let event = shown_event_id(&row_events(&db)[0]);
        close(db);
        if tried > 0 {
            end_in_the_first_call(&path);
        }
        let (db, early) = open_with_early_disconnect(&path);
        let (keep, answers) = mpsc::channel();
        let connect_slow = || {
            let keep = keep.clone();
            db.connect_sink("outgoing", None, move |_, _, answer| {
                keep.send(answer).unwrap();
            })
            .unwrap()
        };
        for _ in 0..3 {
            *early.0.lock().unwrap() = Some(connect_slow());
            db.finish_background_work().unwrap();
            assert!(early.0.lock().unwrap().is_none(), "it was disconnected");
            assert!(answers.try_recv().is_err(), "its code was not called");
        }
        let retried = || db.sink_metrics("outgoing").unwrap().retried;
        assert_eq!(retried(), Some(0), "{case}: nothing was called again");
        let code = connect_slow();
        db.finish_background_work().unwrap();
        let answer = answers.try_recv().expect("the call is out");
        let shown = sink_row(&db, "outgoing");
        let named = if tried > 0 {
            text(&event.to_string())
        } else {
            Value::Null
        };
        assert_eq!(
            (&shown["blocked_on_event"], &shown["attempts"]),
            (&named, &Value::Int64(tried)),
            "{case}: only a call that was made is an attempt"
        );
        assert_eq!(
            retried(),
            Some(tried as u64),
            "{case}: the one call that was made is counted, if it is a call again"
        );
        assert_reported_metrics(&db.sink_metrics("outgoing").unwrap(), &shown);
        answer.success();
        db.finish_background_work().unwrap();
        assert_eq!(sink_row(&db, "outgoing")["waiting"], Value::Int64(0));
        code.disconnect();
        close(db);
    }
}

/// A commit whose last event key is damaged stops its delivery before the sink's code hears of
/// it: code that sends an alert must not send it on the word of a damaged log.
#[test]
fn a_damaged_event_key_is_told_before_a_sinks_code_is_called() {
    let path = folder("damaged-key-before-the-call");
    let db = delivery_queue(&path, 8, 1);
    let commit = shown_event_id(&row_events(&db)[0]).commit();
    close(db);
    let saved = support::raw::saved_event_records(&path);
    let last = saved.iter().rfind(|(id, _)| id.commit() == commit);
    // No event may have this index.
    let reserved = EventId::new(commit, u32::MAX);
    support::raw::insert_saved_event(&path, reserved, last.expect("the commit's summary").1);
    let db = open(&path);
    let kept = connect(&db, "outgoing");
    db.finish_background_work().unwrap();
    assert!(
        kept.events.lock().unwrap().is_empty(),
        "the sink's code is not called for a commit whose keys are damaged"
    );
    // Deleting old events comes on the same damage, so the sink's own job is asked.
    let told = sink_job(&db, "outgoing").last_failure;
    assert!(
        told.as_ref()
            .is_some_and(|told| told.contains("an invalid event key")),
        "the damage is told: {told:?}"
    );
}
