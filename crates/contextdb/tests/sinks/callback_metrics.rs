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
                (2, u64::from(order == "before"))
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
        assert_eq!((before.waiting, before.memory_refusals), (258, 1));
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
            last as u64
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
    for name in ["large", "retry"] {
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
    let (writer, during) = (Arc::downgrade(&db), seen.clone());
    let _connected = db
        .connect_sink("outgoing", None, move |_, event, answer| {
            let writer = writer.upgrade().unwrap();
            let mut calls = during.lock().unwrap();
            let first = !calls.iter().any(|(id, _)| *id == event.event_id);
            calls.push((
                event.event_id,
                writer.sink_metrics("outgoing").unwrap().uncertain,
            ));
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
        (0, 0, 0)
    );
    assert!(seen.lock().unwrap().is_empty());
    connection.disconnect();
    close(db);
}
