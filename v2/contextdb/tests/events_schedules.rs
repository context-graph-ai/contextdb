mod support;
#[path = "support/workev.rs"]
mod workev;
use contextdb::{DatabaseOpenOptions, Error, params};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use support::*;
use workev::open_with;
#[test]
fn a_schedule_runs_its_callback_on_any_handle() {
    for (kind, (policy, within, missed)) in [
        ("", "", 1),
        ("skip-and-audit", "", 1),
        ("catch-up", "", 0),
        ("catch-up", " WITHIN 120 SECONDS", 3),
        ("catch-up", " WITHIN 10 SECONDS", 1),
        ("fail-loud", "", 0),
        ("refused", "", 1),
        ("drop-other", "", 1),
        ("row-tx", "", 1),
        ("purge", "", 1),
    ]
    .into_iter()
    .enumerate()
    {
        let folder = folder(&format!("schedule-{policy}-{missed}"));
        let now = Arc::new(AtomicU64::new(100));
        let refusing = Arc::new(AtomicBool::new(policy == "refused"));
        let unnamed = || {
            let mut options = DatabaseOpenOptions::default();
            options.clock = Some(Arc::new(At(now.clone())));
            options
        };
        let options = || {
            let (mut options, refusing) = (unnamed(), refusing.clone());
            options.schedule("advance", move |save| {
                save.execute("UPDATE ticks SET calls = calls + 1", &params! {})?;
                if refusing.load(SeqCst) {
                    return Err(Error::PlanError("callback refused".into()));
                }
                Ok(())
            });
            options.schedule("other", |_| {
                Err(Error::PlanError("not this schedule's TX".into()))
            });
            options
        };
        let db = open_with(&folder, options()).unwrap();
        run(&db, "CREATE TABLE ticks (id INT PRIMARY KEY, calls INT)");
        run(&db, "INSERT INTO ticks VALUES (1, 0)");
        run(&db, "CREATE TABLE unrelated (id INT PRIMARY KEY)");
        run(&db, "CREATE EVENT TYPE tick WHEN UPDATE ON ticks");
        run(&db, "CREATE SINK audit TYPE callback");
        run(&db, "CREATE ROUTE ticks_to_audit EVENT tick TO audit");
        let suffix = match policy {
            "" | "refused" | "drop-other" | "row-tx" | "purge" => String::new(),
            _ => format!(" MISSED_TICK_POLICY '{policy}'{within}"),
        };
        let ddl = format!("CREATE SCHEDULE timer EVERY '10 seconds' TX (advance){suffix}");
        let narrow = |db: &contextdb::Database| match kind % 3 {
            0 => in_contexts(db, &[]),
            1 => with_labels(db, &[]),
            _ => named(db, agent("a")),
        };
        let narrowed = narrow(&db);
        let denied = refusal(&narrowed, &ddl);
        assert!(matches!(denied, Error::AdminRequired { .. }));
        drop(narrowed);
        run(&db, &ddl);
        // The status lists the schedule, and says it is not paused.
        let status = serde_json::to_value(&*db.event_bus_status().unwrap()).unwrap();
        let listed = &status["schedules"][0];
        assert_eq!(listed["name"], "timer");
        assert_eq!(listed["paused"], false);
        db.run_maintenance_cycle().unwrap();
        assert_eq!(
            int(&db, "SELECT calls FROM ticks"),
            0,
            "CREATE SCHEDULE fires nothing"
        );
        now.store(109, SeqCst);
        if policy == "drop-other" {
            run(&db, "CREATE ROUTE timer EVENT tick TO audit");
            run(&db, "DROP ROUTE timer");
        }
        if policy == "purge" {
            run(&db, "INSERT INTO unrelated VALUES (1)");
            run(&db, "PURGE FROM unrelated");
        }
        db.run_maintenance_cycle().unwrap();
        assert_eq!(int(&db, "SELECT calls FROM ticks"), 0);
        let pending = (policy == "row-tx").then(|| {
            let tx = db.transaction().unwrap();
            run(&tx, "INSERT INTO unrelated VALUES (1)");
            tx
        });
        now.store(110, SeqCst);
        let first = db.run_maintenance_cycle();
        assert_eq!(first.is_err(), policy == "refused", "{policy}: {first:?}");
        if let Some(tx) = pending {
            tx.commit()
                .expect("due tick must preserve row transactions");
            assert_eq!(int(&db, "SELECT id FROM unrelated"), 1);
        }
        let prior = i64::from(policy != "refused");
        assert_eq!(int(&db, "SELECT calls FROM ticks"), prior);
        close(db);
        let db = open_with(&folder, options()).unwrap();
        refusing.store(false, SeqCst);
        db.run_maintenance_cycle().unwrap();
        // No repeat at 110 after reopen: the due time advanced durably.
        assert_eq!(int(&db, "SELECT calls FROM ticks"), prior);
        close(db);
        now.store(145, SeqCst); // Closed across the ticks at 120, 130 and 140.
        let db = open_with(&folder, options()).unwrap();
        let (delivered, ids) = (
            Arc::new(AtomicU64::new(0)),
            Arc::new(Mutex::new(Vec::new())),
        );
        let (seen, rising) = (delivered.clone(), ids.clone());
        let _connected = db
            .connect_sink("audit", None, move |event| {
                seen.fetch_add(1, SeqCst);
                rising.lock().unwrap().push(event.action_id);
                Ok(())
            })
            .unwrap();
        let result = db.run_maintenance_cycle();
        assert_eq!(result.is_err(), policy == "fail-loud", "{policy}");
        let calls = int(&db, "SELECT calls FROM ticks");
        assert_eq!(calls, prior + missed, "{policy}");
        assert_eq!(delivered.load(SeqCst), prior as u64);
        db.run_maintenance_cycle().unwrap();
        assert_eq!(delivered.load(SeqCst), (prior + missed) as u64);
        assert!(
            ids.lock().unwrap().windows(2).all(|pair| pair[0] < pair[1]),
            "action ids rise, never repeat"
        );
        close(db);
        let db = open_with(&folder, options()).unwrap();
        db.run_maintenance_cycle().unwrap();
        assert_eq!(int(&db, "SELECT calls FROM ticks"), prior + missed);
        now.store(150, SeqCst);
        db.run_maintenance_cycle().unwrap();
        assert_eq!(int(&db, "SELECT calls FROM ticks"), prior + missed + 1);
        // Reopened at a due tick without the schedule's code: the open is refused by name.
        now.store(160, SeqCst);
        close(db);
        let refused = open_with(&folder, unnamed()).map(drop);
        assert!(
            matches!(&refused, Err(Error::CallbackMissing { code, .. }) if code == "advance"),
            "{refused:?}"
        );
        // Opened without code, as a tool that does not own the store's code opens it, the
        // schedule is paused and said to be: a cycle the caller runs leaves its due tick
        // pending, and the next open that has the code runs it.
        let calls = int(&open_reader(&folder, None), "SELECT calls FROM ticks");
        let bare = || {
            let mut options = unnamed();
            options.without_code();
            options
        };
        let db = open_with(&folder, bare()).unwrap();
        let status = serde_json::to_value(&*db.event_bus_status().unwrap()).unwrap();
        assert_eq!(status["schedules"][0]["paused"], true, "{policy}");
        db.run_maintenance_cycle().unwrap();
        assert_eq!(
            int(&db, "SELECT calls FROM ticks"),
            calls,
            "{policy}: paused"
        );
        close(db);
        let db = open_with(&folder, options()).unwrap();
        db.run_maintenance_cycle().unwrap();
        assert_eq!(
            int(&db, "SELECT calls FROM ticks"),
            calls + 1,
            "{policy}: the tick the paused open left pending runs once the code is there"
        );
        close(db);
        // Without code, DROP SCHEDULE drops it: then an open without its code is no longer
        // refused.
        let db = open_with(&folder, bare()).unwrap();
        run(&db, "DROP SCHEDULE timer");
        close(db);
        close(open_with(&folder, unnamed()).expect("no schedule is left to need code"));
    }
}
#[test]
fn a_write_behind_a_schedules_callback_is_refused_naming_the_schedule() {
    let mut options = DatabaseOpenOptions::default();
    options.clock = Some(Observer::new(Arc::new(AtomicU64::new(0)), 1000, false));
    options.callback_wait = Some(std::time::Duration::from_millis(10));
    // The schedule's code writes through a handle made after the open, taken back at the end.
    let writer: Arc<Mutex<Option<contextdb::ScopedDatabase>>> = Default::default();
    let held = writer.clone();
    options.schedule("advance", move |_| {
        let writer = held.lock().unwrap().clone().expect("a handle");
        let write = || writer.execute("INSERT INTO ticks VALUES (1)", &params! {});
        std::thread::scope(|s| s.spawn(write).join().unwrap()).map(|_| ())
    });
    let db = open_with(&folder("schedule-wait"), options).unwrap();
    run(&db, "CREATE TABLE ticks (id INT PRIMARY KEY)");
    run(&db, "CREATE SCHEDULE timer EVERY '1 seconds' TX (advance)");
    *writer.lock().unwrap() = Some(db.scoped_with_constraints(None, None, None));
    let error = db.run_maintenance_cycle().unwrap_err();
    writer.lock().unwrap().take();
    assert!(
        matches!(&error, Error::CallbackReentry { operation } if operation.contains("timer")),
        "a write behind a schedule's callback is refused as reentry, not after a wait, naming the schedule: {error:?}"
    );
}
