//! Extends events.rs's commit outcomes; the absent plug-in/subscriber API is isolated here.
mod support;
use contextdb::{
    ChangeSet, CommitEvent, CommitSource, DatabaseOpenOptions, DatabasePlugin, Error, MemoryLimit,
    Result,
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicU64, Ordering::SeqCst},
    mpsc::{Receiver, TryRecvError::Empty},
};
use support::*;
struct Probe(
    Mutex<&'static str>,
    Mutex<Vec<Receiver<CommitEvent>>>,
    AtomicU64,
    Mutex<Vec<String>>,
);
impl DatabasePlugin for Probe {
    fn before_commit(&self, changes: &ChangeSet, _: CommitSource) -> Result<()> {
        assert!(!changes.is_empty());
        match *self.0.lock().unwrap() {
            "veto" => {
                return Err(Error::Raised {
                    message: "host veto".into(),
                });
            }
            "panic" => panic!("host panic"),
            _ => {}
        }
        Ok(())
    }
    fn after_commit(&self, _: &ChangeSet, _: CommitSource) {
        self.2.fetch_add(1, SeqCst);
    }
    fn commit_failed(&self, _: &ChangeSet, _: CommitSource, error: &Error) {
        self.3.lock().unwrap().push(error.to_string());
    }
}
#[test]
fn a_plug_in_refusal_leaves_nothing_and_subscribers_hear_only_after_disk_confirms() {
    for outcome in ["commit", "veto"] {
        let folder = folder(&format!("observers-{outcome}"));
        let db = open(&folder);
        run(&db, "CREATE TABLE notes (id INT PRIMARY KEY)");
        close(db);
        let probe = Arc::new(Probe(
            Mutex::new(outcome),
            Mutex::default(),
            AtomicU64::new(0),
            Mutex::default(),
        ));
        let watching = probe.clone();
        let armed = Arc::new(AtomicBool::new(true));
        let checking = armed.clone();
        let mut options = DatabaseOpenOptions::default();
        options.plugin = Some(probe.clone());
        options.storage = Some(storage(move |call| {
            if checking.load(SeqCst) && matches!(call, Call::Write(..) | Call::Sync) {
                assert_eq!(watching.2.load(SeqCst), 0);
                for rx in watching.1.lock().unwrap().iter() {
                    assert_eq!(rx.try_recv(), Err(Empty));
                }
            }
        }));
        let db = open_with(&folder, options).unwrap();
        probe.1.lock().unwrap().push(db.subscribe().unwrap());
        let bounded = db.subscribe_with_capacity(1).unwrap();
        probe.1.lock().unwrap().push(bounded);
        let before = watermark(&db);
        let tx = db.transaction().unwrap();
        run(&tx, "INSERT INTO notes VALUES (1), (2)");
        for rx in probe.1.lock().unwrap().iter() {
            assert_eq!(rx.try_recv(), Err(Empty));
        }
        let result = tx.commit();
        armed.store(false, SeqCst);
        assert_eq!(result.is_ok(), outcome == "commit");
        if outcome == "veto" {
            assert!(
                matches!(result, Err(Error::Raised { message: s }) if s.as_ref() == "host veto")
            );
            let failed = probe.3.lock().unwrap();
            assert!(
                failed[0].contains("host veto"),
                "the hook gets the refusal: {failed:?}"
            );
        }
        assert_eq!(probe.2.load(SeqCst), u64::from(outcome == "commit"));
        for rx in probe.1.lock().unwrap().iter() {
            if outcome == "commit" {
                let event = rx.try_recv().expect("confirmed commit");
                assert_eq!(event.source, CommitSource::User);
                assert_eq!(event.commit, watermark(&db));
                assert_eq!(event.tables_changed(), ["notes"]);
                assert_eq!(event.row_count, 2);
                assert_eq!(
                    serde_json::to_value(&event).unwrap(),
                    serde_json::json!({
                        "source": "User",
                        "commit": event.commit.get().to_string(),
                        "row_count": 2,
                        "tables_changed": ["notes"],
                    })
                );
            }
            assert_eq!(rx.try_recv(), Err(Empty));
        }
        if outcome != "commit" {
            assert_eq!(watermark(&db), before);
        }
        // A memory limit whose commit is refused or panics is not in force, nor remembered.
        let gib = MemoryLimit::from_gib;
        if outcome == "veto" {
            *probe.0.lock().unwrap() = "commit";
            db.set_memory_limit(gib(1)).unwrap();
            *probe.0.lock().unwrap() = "veto";
            for limit in [gib(2), MemoryLimit::from_mib(512)] {
                assert!(db.set_memory_limit(limit).is_err());
                assert_eq!(db.memory_limit().unwrap(), gib(1));
            }
            *probe.0.lock().unwrap() = "panic";
            let set = std::panic::AssertUnwindSafe(|| db.set_memory_limit(gib(2)));
            assert!(std::panic::catch_unwind(set).is_err());
            assert_eq!(db.memory_limit().unwrap(), gib(1));
        }
        probe.1.lock().unwrap().clear();
        let db = reopen(db, &folder);
        if outcome == "veto" {
            assert_eq!(db.memory_limit().unwrap(), gib(1));
        }
        assert_eq!(
            int(&db, "SELECT COUNT(*) FROM notes"),
            if outcome == "commit" { 2 } else { 0 }
        );
    }
}
#[test]
fn statistics_limits_take_effect_in_commit_order_when_the_first_hook_finishes_last() {
    let (paused, options) = paused_commit();
    let db = open_with(&folder("statistics-commit-order"), options).unwrap();
    run(&db, "CREATE TABLE t (id INT PRIMARY KEY)");
    paused.armed.store(true, SeqCst);
    std::thread::scope(|scope| {
        let first = scope.spawn(|| run(&db, "SET STATEMENT_STATISTICS_LIMIT 1"));
        paused.meet.wait();
        let second = db.execute("SET STATEMENT_STATISTICS_LIMIT 2", &Default::default());
        paused.meet.wait();
        first.join().unwrap();
        second.unwrap();
    });
    run(&db, "SELECT id FROM t");
    run(&db, "SELECT COUNT(*) FROM t");
    assert_eq!(run(&db, "SHOW STATEMENT_STATISTICS").rows().len(), 2);
}

struct Heard(Mutex<Vec<String>>);
impl DatabasePlugin for Heard {
    fn after_commit(&self, _: &ChangeSet, source: CommitSource) {
        self.0.lock().unwrap().push(format!("{source:?}"));
    }
    fn post_query(&self, _: &str, _: std::time::Duration, o: &contextdb::QueryOutcome) {
        self.0.lock().unwrap().push(format!("{o:?}"));
    }
    fn on_query(&self, _: &str) -> Result<()> {
        self.0.lock().unwrap().push("Query".into());
        Ok(())
    }
    fn on_ddl(&self, _: &str) -> Result<()> {
        self.0.lock().unwrap().push("Ddl".into());
        Ok(())
    }
    fn health(&self) -> contextdb::PluginHealth {
        contextdb::PluginHealth::Degraded("heard".into())
    }
    fn describe(&self) -> serde_json::Value {
        serde_json::json!({"heard": true})
    }
}
#[test]
fn a_plug_in_hears_statements_and_commit_sources_while_a_full_subscriber_only_loses_events() {
    let heard = Arc::new(Heard(Mutex::default()));
    let mut options = DatabaseOpenOptions::default();
    options.plugin = Some(heard.clone());
    let db = open_with(&folder("observers-heard"), options).unwrap();
    run(&db, "CREATE TABLE notes (id INT PRIMARY KEY)");
    let rx = db.subscribe_with_capacity(1).unwrap();
    let (tx, insert) = (db.transaction().unwrap(), "INSERT INTO notes VALUES (1)");
    let _ = (run(&tx, insert), refusal(&tx, insert));
    tx.commit().unwrap();
    run(&db, "INSERT INTO notes VALUES (2)");
    let log = heard.0.lock().unwrap();
    let kinds: Vec<_> = log.iter().map(|l| l.split(' ').next().unwrap()).collect();
    let want =
        "Query Ddl AutoCommit Success Query Success Query Error User Query AutoCommit Success";
    assert_eq!(
        kinds.join(" "),
        want,
        "outcomes in a transaction, commit sources"
    );
    assert_eq!(rx.try_recv().unwrap().row_count, 1, "first event kept");
    assert_eq!(rx.try_recv().unwrap_err(), Empty, "later events dropped");
    let health = contextdb::PluginHealth::Degraded("heard".into());
    assert_eq!(
        (db.plugin_health(), db.plugin_describe()),
        (health, serde_json::json!({"heard": true}))
    );
    // Under memory pressure the write pays for its own notice: the commit stands and is heard.
    let db = open_limited(&folder("observers-summary"), 16 << 20);
    run(&db, "CREATE TABLE notes (id INT PRIMARY KEY)");
    let full = db.subscribe_with_capacity(1).unwrap();
    run(&db, "INSERT INTO notes VALUES (1)");
    let tx = db.transaction().unwrap();
    run(&tx, "INSERT INTO notes VALUES (2)");
    // The commit also stages its own event: a kept number and a record, each staged at 320
    // bytes, the record's key of 9 bytes twice and at most 256 bytes of event.
    let (free, slot) = (limit_bytes(&db) - used(&db), size_of::<CommitEvent>() + 64);
    let event = 2 * 320 + 18 + 256;
    let first = db
        .subscribe_with_capacity((free - 128 - event) / slot)
        .unwrap();
    let left = limit_bytes(&db) - used(&db);
    assert!(
        left < 128 + 143 + event,
        "under one table's summary and the commit's event: {left}"
    );
    tx.commit().expect("a notice never refuses its commit");
    let notice = first.try_recv().expect("the last commit is heard");
    assert_eq!(notice.tables_changed(), ["notes"]);
    assert_eq!(notice.commit, watermark(&db));
    assert!(full.try_recv().unwrap().commit < notice.commit && full.try_recv() == Err(Empty));
    let health = db.subscription_health().unwrap();
    assert_eq!([health.events_sent, health.events_dropped], [2, 1]);
    assert_eq!(health.active_channels, 2);
    let (kept, held) = (notice.clone(), used(&db));
    drop(notice);
    assert_eq!(used(&db), held, "a copy keeps the charge");
    drop(kept);
    assert!(used(&db) < held, "the last copy gives it back");
    // The subscription above holds nearly the whole limit. Reopen so the empty notice has room.
    close(db);
    let db = open_limited(&folder("observers-summary"), 16 << 20);
    let hear = db.subscribe_with_capacity(1).unwrap();
    run(&db, "CREATE TABLE more (id INT PRIMARY KEY)");
    let empty = hear
        .try_recv()
        .map(|e| (e.commit, e.tables_changed().len()));
    assert_eq!(empty, Ok((watermark(&db), 0)), "no row, no table named");
}
#[test]
fn a_commit_summary_is_charged_until_its_last_copy_drops() {
    // A table whose name is the longest a name may be, 63 bytes.
    let name = "n".repeat(63);
    let folder = folder("observers-summary-charged");
    let db = open_limited(&folder, 16 << 20);
    run(
        &db,
        &format!("CREATE TABLE \"{name}\" (id INT PRIMARY KEY)"),
    );
    let hear = db.subscribe_with_capacity(1).unwrap();
    run(&db, &format!("INSERT INTO \"{name}\" VALUES (1)"));
    let notice = hear.try_recv().expect("the commit is heard");
    assert_eq!(notice.tables_changed(), std::slice::from_ref(&name));
    let (kept, held) = (notice.clone(), used(&db));
    drop(notice);
    assert_eq!(used(&db), held, "a copy keeps the charge");
    drop(kept);
    let given = held - used(&db);
    let made = 2 * size_of::<usize>() + size_of::<String>() + name.len();
    assert!(
        given >= made,
        "the last copy gives back the whole charge, {given} bytes, of what was made, {made}"
    );
}

#[test]
fn scoped_commit_wakeups_coalesce_and_report_only_commit_numbers() {
    let db = open(&folder("scoped-commit-wakeups"));
    run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY)");
    let scoped = in_contexts(&db, &[1]);
    let wakeups = scoped.subscribe_commit_ids().unwrap();
    run(&db, "INSERT INTO t VALUES (1)");
    let first = watermark(&db);
    run(&db, "INSERT INTO t VALUES (2)");
    assert_eq!(wakeups.try_recv().unwrap(), first);
    assert_eq!(wakeups.try_recv(), Err(Empty));
    run(&db, "INSERT INTO t VALUES (3)");
    assert_eq!(wakeups.try_recv().unwrap(), watermark(&db));
    assert_eq!(wakeups.try_recv(), Err(Empty));
}

#[test]
fn a_ddl_veto_only_hears_declarations_the_transaction_can_run() {
    struct Veto(Mutex<Vec<String>>);
    impl DatabasePlugin for Veto {
        fn on_ddl(&self, sql: &str) -> Result<()> {
            if sql.starts_with("DROP") || sql.contains("blocked") {
                self.0.lock().unwrap().push(sql.into());
                return Err(Error::Raised {
                    message: "veto".into(),
                });
            }
            Ok(())
        }
    }
    fn refused_in_write(on: &impl Run) {
        assert!(matches!(
            refusal(on, "DROP SINK spare"),
            Error::RequiresStandaloneExecution {
                statement: "DROP SINK"
            }
        ));
        assert!(matches!(
            refusal(on, "CREATE TABLE blocked (id INT PRIMARY KEY)"),
            Error::MixedSchemaAndRowWrite
        ));
    }
    let veto = Arc::new(Veto(Mutex::default()));
    let now = Arc::new(AtomicU64::new(100));
    let mut options = clock_options(Arc::new(At(now.clone())));
    options.plugin = Some(veto.clone());
    let calls = Arc::new(AtomicU64::new(0));
    let triggered = calls.clone();
    options.trigger("check_write", move |save, _| {
        refused_in_write(save);
        triggered.fetch_add(1, SeqCst);
        Ok(())
    });
    let scheduled = calls.clone();
    options.schedule("tick", move |save| {
        refused_in_write(save);
        scheduled.fetch_add(1, SeqCst);
        Ok(())
    });
    let db = open_with(&folder("ddl-admission"), options).unwrap();
    db.run_all(&[
        "CREATE SINK spare",
        "CREATE TABLE t (id INT PRIMARY KEY)",
        "CREATE TRIGGER check_write ON t WHEN INSERT",
        "CREATE SCHEDULE timer EVERY '10 seconds' EXECUTE CALLBACK tick",
    ]);
    let tx = db.transaction().unwrap();
    let allowed = "CREATE TABLE blocked (id INT PRIMARY KEY)";
    assert!(matches!(refusal(&tx, allowed), Error::Raised { message: s } if s.as_ref() == "veto"));
    run(&tx, "INSERT INTO t VALUES (1)");
    refused_in_write(&tx);
    tx.commit().unwrap();
    run(&db, "INSERT INTO t VALUES (2)");
    assert_eq!(calls.load(SeqCst), 2);
    now.store(110, SeqCst);
    db.finish_background_work().unwrap();
    assert_eq!(calls.load(SeqCst), 3);
    assert_eq!(*veto.0.lock().unwrap(), [allowed]);
}

/// Sends a statement to its own store from each hook that a statement reaches.
#[derive(Default)]
struct CallsBack {
    store: Mutex<Option<contextdb::Database<contextdb::Scoped>>>,
    answers: Mutex<Vec<(&'static str, Result<contextdb::QueryResult>)>>,
}
impl CallsBack {
    fn call(&self, hook: &'static str) {
        if let Some(db) = &*self.store.lock().unwrap() {
            let answer = db.execute("SELECT COUNT(*) FROM t", &Default::default());
            self.answers.lock().unwrap().push((hook, answer));
        }
    }
}
impl DatabasePlugin for CallsBack {
    fn on_query(&self, _: &str) -> Result<()> {
        self.call("on_query");
        Ok(())
    }
    fn on_ddl(&self, _: &str) -> Result<()> {
        self.call("on_ddl");
        Ok(())
    }
    fn before_commit(&self, _: &ChangeSet, _: CommitSource) -> Result<()> {
        self.call("before_commit");
        Ok(())
    }
    fn after_commit(&self, _: &ChangeSet, _: CommitSource) {
        self.call("after_commit");
    }
    fn post_query(&self, _: &str, _: std::time::Duration, _: &contextdb::QueryOutcome) {
        self.call("post_query");
    }
}

#[test]
fn a_statement_sent_from_a_plug_in_hook_is_refused() {
    let plugin = Arc::new(CallsBack::default());
    let mut options = DatabaseOpenOptions::default();
    options.plugin = Some(plugin.clone());
    let db = open_with(&folder("plug-in-calls-back"), options).unwrap();
    run(&db, "CREATE TABLE t (id INT PRIMARY KEY)");
    *plugin.store.lock().unwrap() = Some(db.scoped_with_constraints(None, None, None));
    run(&db, "CREATE TABLE u (id INT PRIMARY KEY)");
    run(&db, "INSERT INTO t VALUES (1)");
    plugin.store.lock().unwrap().take();
    let answers = plugin.answers.lock().unwrap();
    for hook in [
        "on_query",
        "on_ddl",
        "before_commit",
        "after_commit",
        "post_query",
    ] {
        assert!(
            answers.iter().any(|(called, _)| *called == hook),
            "{hook} was not called"
        );
    }
    for (hook, answer) in answers.iter() {
        assert!(
            matches!(answer, Err(Error::ControlInCallback)),
            "{hook}: {answer:?}"
        );
    }
    assert_eq!(int(&db, "SELECT COUNT(*) FROM t"), 1);
}

#[test]
fn another_thread_may_use_the_store_while_a_plug_in_hook_runs() {
    let (paused, options) = paused_commit();
    let db = open_with(&folder("store-used-beside-a-hook"), options).unwrap();
    run(&db, "CREATE TABLE t (id INT PRIMARY KEY)");
    paused.armed.store(true, SeqCst);
    std::thread::scope(|scope| {
        let held = scope.spawn(|| run(&db, "INSERT INTO t VALUES (1)"));
        paused.meet.wait();
        let written = db.execute("INSERT INTO t VALUES (2)", &Default::default());
        let read = db.execute("SELECT id FROM t ORDER BY id", &Default::default());
        paused.meet.wait();
        held.join().unwrap();
        assert_eq!(written.unwrap().rows_affected(), 1);
        assert_eq!(read.unwrap().rows().len(), 2);
    });
}

#[test]
fn the_plug_in_hears_of_a_commit_refused_before_it_could_write() {
    let probe = Arc::new(Probe(
        Mutex::new("commit"),
        Mutex::default(),
        AtomicU64::new(0),
        Mutex::default(),
    ));
    let mut options = DatabaseOpenOptions::default();
    options.plugin = Some(probe.clone());
    let db = open_with(&folder("refused-before-writing"), options).unwrap();
    run(&db, "CREATE TABLE notes (id INT PRIMARY KEY)");
    let tx = db.transaction().unwrap();
    run(&tx, "INSERT INTO notes VALUES (1)");
    run(&db, "CREATE TABLE other (id INT PRIMARY KEY)");
    let refused = tx.commit().unwrap_err();
    assert_eq!(*probe.3.lock().unwrap(), [refused.to_string()]);
}
