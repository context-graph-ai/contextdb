/// Memory refusals and call failures share a durable last-failure field.
#[test]
fn last_callback_failure_follows_delivery_order() {
    use contextdb::SinkError;

    for (failure, error) in [
        ("permanent", SinkError::Permanent("stop".into())),
        ("transient", SinkError::Transient("later".into())),
        ("uncertain", SinkError::OutcomeUncertain("unknown".into())),
    ] {
        for (order, sizes, expected) in [
            ("before", [2 << 20, 8], failure),
            ("after", [8, 2 << 20], "out of memory"),
        ] {
            let path = folder(&format!("callback-memory-{order}-{failure}"));
            let db = queue_sizes_on(open(&path), sizes);
            // A failed retry can settle on its first call, so the pass can visit the next row.
            run(&db, "CREATE OR REPLACE SINK outgoing MAX_ATTEMPTS 1");
            let error = error.clone();
            let _connected = db
                .connect_sink("outgoing", None, move |_| Err(error.clone()))
                .unwrap();
            db.set_memory_limit((opening::open_floor() + (1 << 20)) as u64)
                .unwrap();
            let report = db.run_maintenance_cycle().unwrap();
            assert_eq!((report.delivered, report.deferred), (Some(0), Some(1)));
            let metrics = db.sink_metrics("outgoing").unwrap();
            assert_eq!((metrics.queued, metrics.window_refusals), (1, 1));
            assert_eq!(sink_row(&db, "outgoing")["last_failure"], text(expected));
            let db = reopen(db, &path);
            assert_eq!(sink_row(&db, "outgoing")["last_failure"], text(expected));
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

/// A capped pass resumes the log, then wraps to an earlier delivery. Unrelated entries
/// examined before the wrap and sibling pending routes add nothing to the log metric.
#[test]
fn wrapping_to_pending_sibling_routes_keeps_log_counts_and_order() {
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
            .connect_sink("outgoing", None, move |event| {
                let Value::Int64(id) = event.values()["id"] else {
                    panic!("integer row id");
                };
                calls.lock().unwrap().push((id, event.route.clone()));
                Ok(())
            })
            .unwrap();
        db.set_memory_limit((opening::open_floor() + (1 << 20)) as u64)
            .unwrap();
        assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(256));
        let before = db.sink_metrics("outgoing").unwrap();
        assert_eq!((before.queued, before.window_refusals), (2, 1));
        seen.lock().unwrap().clear();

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
        let expected_examined = if more {
            insert_small_callback_rows(&db, 130..=258);
            assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(256));
            seen.lock().unwrap().clear();
            before.entries_examined + 128
        } else {
            before.entries_examined
        };

        let wrapped = db.run_maintenance_cycle().unwrap();
        assert_eq!(wrapped.delivered, Some(2));
        assert_eq!(
            *seen.lock().unwrap(),
            [(1, "notify"), (1, "sibling")].map(|(id, route)| (id, route.to_owned()))
        );
        assert_eq!(
            db.sink_metrics("outgoing").unwrap().entries_examined,
            expected_examined
        );
        if more {
            seen.lock().unwrap().clear();
            assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(2));
            assert_eq!(
                *seen.lock().unwrap(),
                [(258, "notify"), (258, "sibling")].map(|(id, route)| (id, route.to_owned()))
            );
        }
        assert_eq!(db.sink_metrics("outgoing").unwrap().queued, 0);
        close(db);
    }
}

/// Interrupt a large delivery, reopen under a smaller cap, then interrupt a small delivery
/// while the large one is still owed. Both are uncertain throughout recovery.
#[test]
fn interrupted_callback_uncertainty_stays_visible_as_calls_recover() {
    if let Some(role) = role() {
        let db = open(&role.folder);
        let expected = if role.name == "large" {
            1
        } else {
            db.set_memory_limit((opening::open_floor() + (1 << 20)) as u64)
                .unwrap();
            2
        };
        let _connected = db
            .connect_sink("outgoing", None, move |event| {
                assert_eq!(event.values()["id"], Value::Int64(expected));
                say(format!("cut {}", event.event_id));
                wait_to_be_killed("inside callback")
            })
            .unwrap();
        db.run_maintenance_cycle().unwrap();
        panic!("expected the callback to wait to be killed");
    }

    let path = folder("callback-uncertainty-after-two-kills");
    close(queue_sizes_on(open(&path), [2 << 20, 8]));
    let mut interrupted = Vec::new();
    for name in ["large", "small"] {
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
            offline.sinks[0].metrics.queued,
            offline.sinks[0].metrics.uncertain
        ),
        (2, 2)
    );
    drop((offline, reader));

    let db = Arc::new(open(&path));
    db.set_memory_limit(contextdb::MemoryLimit::Unlimited)
        .unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (writer, during) = (Arc::downgrade(&db), seen.clone());
    let _connected = db
        .connect_sink("outgoing", None, move |event| {
            let writer = writer.upgrade().unwrap();
            let mut calls = during.lock().unwrap();
            let first = !calls.iter().any(|(id, _)| *id == event.event_id);
            calls.push((
                event.event_id,
                writer.sink_metrics("outgoing").unwrap().uncertain,
            ));
            if event.values()["id"] == Value::Int64(3) && first {
                Err(contextdb::SinkError::OutcomeUncertain("unknown".into()))
            } else {
                Ok(())
            }
        })
        .unwrap();
    assert_eq!(db.sink_metrics("outgoing").unwrap().uncertain, 2);
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(2));
    assert_eq!(
        *seen.lock().unwrap(),
        [(interrupted[0], 2), (interrupted[1], 2)]
    );
    let metrics = db.sink_metrics("outgoing").unwrap();
    assert_eq!((metrics.queued, metrics.uncertain), (0, 2));

    insert_small_callback_rows(&db, 3..=3);
    assert_eq!(db.run_maintenance_cycle().unwrap().deferred, Some(1));
    let pending = db.sink_metrics("outgoing").unwrap();
    assert_eq!((pending.queued, pending.uncertain), (1, 3));
    assert_eq!(db.run_maintenance_cycle().unwrap().delivered, Some(1));
    let calls = seen.lock().unwrap();
    assert_eq!(calls[2], calls[3], "retry of a known uncertain outcome");
    assert_eq!(calls[3].1, 3);
    let metrics = db.sink_metrics("outgoing").unwrap();
    assert_eq!((metrics.queued, metrics.uncertain), (0, 3));
}

#[test]
fn an_uncertain_delivery_settled_after_grant_revocation_still_counts_as_uncertain() {
    let path = folder("uncertain-callback-grant-revoked");
    let db = store_with_grants(&path, Default::default(), &[], &[(1, 1)]);
    let connection = db
        .connect_sink("out", Some(agent("a")), |_| {
            Err(contextdb::SinkError::OutcomeUncertain("unknown".into()))
        })
        .unwrap();
    let first = db.run_maintenance_cycle().unwrap();
    assert_eq!((first.delivered, first.deferred), (Some(0), Some(1)));
    run(&db, "DELETE FROM grants WHERE id = 1");
    connection.disconnect();

    let db = reopen(db, &path);
    let before = db.sink_metrics("out").unwrap();
    assert_eq!((before.queued, before.uncertain), (1, 1));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let calls = seen.clone();
    let connection = db
        .connect_sink("out", Some(agent("a")), move |event| {
            calls.lock().unwrap().push(event.event_id);
            Ok(())
        })
        .unwrap();
    let settled = db.run_maintenance_cycle().unwrap();
    assert_eq!((settled.delivered, settled.deferred), (Some(0), Some(0)));
    let after = db.sink_metrics("out").unwrap();
    assert_eq!((after.queued, after.uncertain), (0, 1));
    assert_eq!(
        (after.delivered, after.retried, after.missed_deliveries),
        (0, 0, 0)
    );
    assert!(seen.lock().unwrap().is_empty());
    connection.disconnect();
    close(db);
}
