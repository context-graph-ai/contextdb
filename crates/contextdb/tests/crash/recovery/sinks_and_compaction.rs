// ---- a kill while SQL sinks deliver ----

/// The seconds the SQL-sink store is made at, and the later seconds its deliveries run at: the
/// schedule declared at the first is due at the second.
const MADE_AT: u64 = 100;
const RUN_AT: u64 = 1000;
/// The ids of the rows inserted into `t`, in order.
const ROWS: [i64; 3] = [1, 2, 4];
/// The rows of the wide table and the bytes of each: together more than one streamed part.
const WIDE: (i64, usize) = (1200, 1000);

/// Options whose clock stands at `seconds`.
fn at(seconds: u64) -> DatabaseOpenOptions {
    support::clock_options(Arc::new(support::At(Arc::new(AtomicU64::new(seconds)))))
}

/// A closed store whose three rows of `t` each owe: two deliveries, by routes `a` and `z`, to a
/// function that adds one to that row's mark; one to a function that only reads, so its delivery
/// moves the sink's bookmark alone; and one to a function whose UPDATE matches no row. Its
/// schedule, due at `RUN_AT`, routes its tick to a function that adds one to a counter. Each
/// mark and counter update is routed on to a sink with no code connected.
fn store_with_sql_sinks(name: &str) -> PathBuf {
    let folder = support::folder(name);
    let db = support::open_with(&folder, at(MADE_AT)).expect("open");
    db.run_all(&[
        "CREATE TABLE t (id INT PRIMARY KEY)",
        "CREATE TABLE marks (id INT PRIMARY KEY, n INT)",
        "CREATE TABLE counter (id INT PRIMARY KEY, n INT)",
        "INSERT INTO marks VALUES (1, 0), (2, 0), (4, 0)",
        "INSERT INTO counter VALUES (1, 0)",
        "CREATE FUNCTION bump AS 'UPDATE marks SET n = n + 1 WHERE id = $t.id'",
        "CREATE FUNCTION look AS 'SELECT COUNT(*) FROM t'",
        "CREATE FUNCTION miss AS 'UPDATE marks SET n = n + 1 WHERE id = -$t.id'",
        "CREATE FUNCTION beat AS 'UPDATE counter SET n = n + 1'",
        "CREATE SINK bumps FUNCTION bump",
        "CREATE SINK looks FUNCTION look",
        "CREATE SINK misses FUNCTION miss",
        "CREATE SINK beats FUNCTION beat",
        "CREATE EVENT TYPE added WHEN INSERT ON t",
        "CREATE ROUTE a EVENT added TO bumps",
        "CREATE ROUTE z EVENT added TO bumps",
        "CREATE ROUTE seen EVENT added TO looks",
        "CREATE ROUTE missed EVENT added TO misses",
        "CREATE SCHEDULE pulse EVERY 60 SECONDS",
        "CREATE EVENT TYPE pulsed WHEN SCHEDULE pulse",
        "CREATE ROUTE on_pulse EVENT pulsed TO beats",
        "CREATE EVENT TYPE marked WHEN UPDATE ON marks",
        "CREATE EVENT TYPE counted WHEN UPDATE ON counter",
        "CREATE SINK watch TYPE callback",
        "CREATE ROUTE watched EVENT marked TO watch",
        "CREATE ROUTE counted_out EVENT counted TO watch",
    ]);
    for id in ROWS {
        support::run(&db, &format!("INSERT INTO t VALUES ({id})"));
    }
    support::close(db);
    folder
}

/// Runs the SQL-sink store's maintenance through a door that stops before the call the role
/// names: one cycle delivers the rows and saves the tick, the next delivers the tick.
fn sql_sinks_delivered(role: support::Role) {
    let (storage, calls) = faulting_before_call(role.number("stop_at"), true, false);
    let mut options = at(RUN_AT);
    options.storage = Some(storage);
    let db = support::open_with(&role.folder, options).expect("open");
    support::say(format!("delivering {}", calls.load(Ordering::SeqCst)));
    for _ in 0..2 {
        db.run_maintenance_cycle().expect("a cycle");
    }
    support::close(db);
    support::say(format!("calls {}", calls.load(Ordering::SeqCst)));
}

fn recover_sql_sinks(folder: &Path, cycles: usize) -> Database {
    let db = support::open_with(folder, at(RUN_AT)).expect("open");
    for _ in 0..cycles {
        let report = db.run_maintenance_cycle().expect("a cycle after the kill");
        if report.work_remaining == Some(false) {
            break;
        }
    }
    db
}

fn assert_no_redelivery(db: &Database, k: u64) {
    let report = db.run_maintenance_cycle().expect("another cycle");
    assert_eq!(
        report.delivered,
        Some(0),
        "killed at call {k}: nothing runs twice"
    );
}

/// What `SHOW SINKS` says of one sink.
struct ShownSink {
    /// The deliveries it still waits for.
    waiting: i64,
    /// The event it reads next; `None` when the column is empty.
    next: Option<contextdb::EventId>,
}

/// What `SHOW SINKS` says of sink `sink`. A next event that is not an event id fails the test.
fn shown_sink(db: &Database, sink: &str) -> ShownSink {
    let row = support::sink_row(db, sink);
    let waiting = support::whole(&row, "waiting");
    let next = match &row["next_event"] {
        Value::Null => None,
        Value::Text(next) => Some(next.parse().expect("SHOW SINKS names an event id")),
        other => panic!("SHOW SINKS names {sink}'s next event: {other:?}"),
    };
    ShownSink { waiting, next }
}

/// What the SQL-sink store holds: each row's mark, and the deliveries each sink still waits for.
struct SqlSinks {
    marks: [i64; 3],
    counted: i64,
    /// `bumps`, `looks`, `misses` and `beats`.
    waiting: [i64; 4],
    /// The event `looks` and `misses` each read next.
    next: [Option<contextdb::EventId>; 2],
    ticks: i64,
    updates: i64,
}

impl SqlSinks {
    fn read(db: &Database) -> Self {
        let mark = |id: i64| support::int(db, &format!("SELECT n FROM marks WHERE id = {id}"));
        let saved = |kind: &str| support::listed(db, kind) as i64;
        Self {
            marks: ROWS.map(mark),
            counted: support::int(db, "SELECT n FROM counter WHERE id = 1"),
            waiting: ["bumps", "looks", "misses", "beats"].map(|sink| shown_sink(db, sink).waiting),
            next: ["looks", "misses"].map(|sink| shown_sink(db, sink).next),
            ticks: saved("schedule.due"),
            updates: saved("row.update"),
        }
    }
}

/// The events the rows of `t` saved, in the order they were inserted.
#[test]
fn a_kill_while_sql_sinks_deliver_runs_each_delivery_and_tick_exactly_once() {
    if let Some(role) = support::role() {
        return sql_sinks_delivered(role);
    }
    let test = "a_kill_while_sql_sinks_deliver_runs_each_delivery_and_tick_exactly_once";
    let counted = store_with_sql_sinks("kill-sql-sinks-count");
    let (begins, calls, _) = learned(test, "writer", &counted, Some("delivering"));
    assert!(calls > begins, "the deliveries made no write and no sync");
    let source = store_with_sql_sinks("kill-sql-sinks-source");
    for_each_stop(
        test,
        "writer",
        begins + 1..=calls,
        source,
        |k, folder, _| {
            let db = support::open_with(folder, at(RUN_AT)).expect("open");
            db.verify().expect("sound as the kill left it");
            let found = SqlSinks::read(&db);
            let events = support::insert_events(&db);
            support::close(db);
            // Routes `a` then `z` of each row in turn, each increment saved with its bookmark:
            // the marks are a run of twos, at most one one, then zeros.
            let bumped: i64 = found.marks.iter().sum();
            let expected = [0, 1, 2].map(|at| (bumped - 2 * at).clamp(0, 2));
            assert_eq!(found.marks, expected, "killed at call {k}: marks");
            assert_eq!(
                found.waiting[0],
                6 - bumped,
                "killed at call {k}: bumps owed"
            );
            // A row half delivered owes its route `z` as a pending delivery; nothing else is
            // pending in any sink.
            let half = found.marks.iter().position(|&mark| mark == 1);
            let pending = half.map(|at| ("bumps".to_owned(), events[at], "z".to_owned()));
            assert_eq!(
                support::raw::pending_deliveries(folder),
                pending.into_iter().collect::<Vec<_>>(),
                "killed at call {k}: pending"
            );
            // A pass hands each sink one delivery a round, in name order: `bumps`, then `looks`,
            // then `misses`. So `looks` is at most one round behind `bumps` and `misses` at most
            // one sink behind `looks`. A bookmark-only delivery and one whose UPDATE matched no
            // row change no row: the marks and the update events count only the increments.
            let (looked, missed) = (3 - found.waiting[1], 3 - found.waiting[2]);
            let rounds = |n: i64| n.clamp(0, 3);
            assert!(
                rounds(bumped) >= looked && looked >= missed && missed >= rounds(bumped - 1),
                "killed at call {k}: {bumped} bumped, {looked} looked, {missed} missed"
            );
            // Each reads next the first row's event, or the event just after the last row it was
            // handed.
            for (next, done) in found.next.into_iter().zip([looked, missed]) {
                let expected = match done as usize {
                    0 => events[0],
                    done => {
                        let last = events[done - 1];
                        contextdb::EventId::new(last.commit(), last.index() + 1)
                    }
                };
                assert_eq!(
                    next,
                    Some(expected),
                    "killed at call {k}: after {done} rows"
                );
            }
            // A tick and its schedule's next due time are saved together.
            assert!(
                found.ticks <= 1,
                "killed at call {k}: {} ticks",
                found.ticks
            );
            let beaten = found.counted + found.waiting[3];
            assert_eq!(
                beaten, found.ticks,
                "killed at call {k}: the tick's delivery"
            );
            // A function's write saves its own routed events with it.
            let updates = bumped + found.counted;
            assert_eq!(
                found.updates, updates,
                "killed at call {k}: one update event each"
            );
            let db = recover_sql_sinks(folder, 8);
            // Recovery runs each owed delivery once, the bookmark-only ones included.
            let ran =
                ["bumps", "looks", "misses"].map(|sink| db.sink_metrics(sink).unwrap().delivered);
            let owed = [6 - bumped, 3 - looked, 3 - missed].map(|n| n as u64);
            assert_eq!(ran, owed, "killed at call {k}: deliveries run in recovery");
            let done = |db: &Database| {
                let found = SqlSinks::read(db);
                assert_eq!(found.marks, [2, 2, 2], "killed at call {k}: marks");
                assert_eq!(found.counted, 1, "killed at call {k}: counter");
                assert_eq!(found.waiting, [0; 4], "killed at call {k}: waiting");
                assert_eq!((found.ticks, found.updates), (1, 7), "killed at call {k}");
            };
            done(&db);
            assert_no_redelivery(&db, k);
            done(&db);
            db.verify().unwrap();
            support::close(db);
            assert!(support::raw::pending_deliveries(folder).is_empty());
        },
    );
}

/// A closed store whose two rows of `t`, ids 1 and 2, each owe a delivery to a function that adds
/// the row's id to the tag of every row of a wide table: an UPDATE larger than a streamed part.
fn store_with_wide_sink(name: &str) -> PathBuf {
    let folder = support::folder(name);
    let db = support::open_with(&folder, at(MADE_AT)).expect("open");
    db.run_all(&[
        "CREATE TABLE t (id INT PRIMARY KEY)",
        "CREATE TABLE wide (id INT PRIMARY KEY, tag INT, body TEXT)",
        "CREATE FUNCTION spread AS 'UPDATE wide SET tag = tag + $t.id'",
        "CREATE SINK spreads FUNCTION spread",
        "CREATE EVENT TYPE added WHEN INSERT ON t",
        "CREATE ROUTE wide_out EVENT added TO spreads",
    ]);
    let tx = db.transaction().unwrap();
    for id in 0..WIDE.0 {
        let row = params! { "id" => id, "body" => support::letters(id, WIDE.1) };
        tx.execute("INSERT INTO wide VALUES ($id, 0, $body)", &row)
            .unwrap();
    }
    tx.commit().unwrap();
    support::run(&db, "INSERT INTO t VALUES (1)");
    support::run(&db, "INSERT INTO t VALUES (2)");
    support::close(db);
    folder
}

/// The least and the most tag of the wide table's rows.
fn tags(db: &Database) -> (i64, i64) {
    let found = support::rows(db, "SELECT MIN(tag), MAX(tag) FROM wide");
    match found.as_slice() {
        [row] => match row.as_slice() {
            [Value::Int64(least), Value::Int64(most)] => (*least, *most),
            other => panic!("two tags: {other:?}"),
        },
        other => panic!("one row of tags: {other:?}"),
    }
}

/// Two SQL deliveries each write an UPDATE larger than a streamed part, so each writes parts
/// before it commits. Killed at 32 storage calls spread evenly over them, each delivery is saved
/// whole with its bookmark or not at all: every wide row carries the same sum, the ids of the
/// rows delivered in order, and the sink waits for the rest.
#[test]
fn a_kill_while_a_sql_sink_streams_its_update_saves_each_delivery_whole_or_not_at_all() {
    if let Some(role) = support::role() {
        return sql_sinks_delivered(role);
    }
    let test = "a_kill_while_a_sql_sink_streams_its_update_saves_each_delivery_whole_or_not_at_all";
    let counted = store_with_wide_sink("kill-wide-sink-count");
    let (begins, calls, _) = learned(test, "writer", &counted, Some("delivering"));
    let stride = ((calls - begins) / 32).max(1) as usize;
    let source = store_with_wide_sink("kill-wide-sink-source");
    for_each_stop(
        test,
        "writer",
        (begins + 1..=calls).step_by(stride),
        source,
        |k, folder, _| {
            let db = support::open_with(folder, at(RUN_AT)).expect("open");
            db.verify().expect("sound as the kill left it");
            let (least, most) = tags(&db);
            assert_eq!(
                least, most,
                "killed at call {k}: one whole update at a time"
            );
            let delivered = [0, 1, 3].iter().position(|&sum| sum == least);
            let delivered = delivered.unwrap_or_else(|| panic!("killed at call {k}: tag {least}"));
            assert_eq!(
                shown_sink(&db, "spreads").waiting,
                2 - delivered as i64,
                "killed at call {k}"
            );
            support::close(db);
            assert!(support::raw::pending_deliveries(folder).is_empty());
            let db = recover_sql_sinks(folder, 4);
            assert_eq!(tags(&db), (3, 3), "killed at call {k}: recovered");
            assert_no_redelivery(&db, k);
            assert_eq!((tags(&db), shown_sink(&db, "spreads").waiting), ((3, 3), 0));
            db.verify().unwrap();
            support::close(db);
        },
    );
}

// ---- a kill inside the tidy-up ----

/// The body of row `id` of the tidy-up's store: a large value for rows 0 and -1, one page for
/// the rest.
fn tidied(id: i64) -> String {
    let len = match id {
        // The page each commit's saved event adds moves where the packed rows end. With rows up
        // to 60, at 240,000 a step of the tidy-up is refused for room, at 200,000 or 280,000
        // none is (measured).
        -1 => 240_000,
        0 => 60_000,
        _ => 2000,
    };
    support::letters(id + 1000, len)
}

/// A closed store at its disk limit whose tidy-up moves pages, releases them, and has a whole
/// step refused for room at commit, so it writes its retry into `space`: rows of one page
/// around two large values, packed, with the low large value deleted.
fn store_to_tidy(name: &str) -> PathBuf {
    let folder = support::folder(name);
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT)");
    for id in [-1].into_iter().chain(1..=40).chain([0]).chain(41..=60) {
        let row = params! { "id" => id, "body" => tidied(id) };
        db.execute("INSERT INTO t VALUES ($id, $body)", &row)
            .unwrap();
    }
    while db.compact_now().unwrap().work_remaining != Some(false) {}
    support::run(&db, "DELETE FROM t WHERE id = -1");
    db.set_disk_limit(support::data_file(&folder)).unwrap();
    support::close(db);
    folder
}

/// Asks for tidy-up steps alone until the pass ends with no step refused for room, and closes
/// the store; the data file's length then. After a kill the first steps are the recovery of the
/// free pages it left unknown, so no maintenance cycle is needed before them.
fn tidied_to_the_end(db: Database, folder: &Path, state: &str) -> u64 {
    for step in 0.. {
        assert!(
            step < 64,
            "{state}: the tidy-up of a small store, its recovery first, ends"
        );
        let report = db.compact_now().expect("a step");
        if report.recovery_advanced == Some(true) {
            continue;
        }
        if report.compaction_disk_refused != Some(true) && report.work_remaining == Some(false) {
            support::close(db);
            return support::data_file(folder);
        }
    }
    unreachable!()
}

#[test]
fn a_kill_at_any_storage_call_of_the_tidy_up_keeps_every_row_and_ends_at_the_same_size() {
    if let Some(role) = support::role() {
        return tidying(role);
    }
    let test =
        "a_kill_at_any_storage_call_of_the_tidy_up_keeps_every_row_and_ends_at_the_same_size";
    let rows: Vec<Vec<Value>> = [0]
        .into_iter()
        .chain(1..=60)
        .map(|id| vec![Value::Int64(id), Value::Text(tidied(id))])
        .collect();
    let all = "SELECT id, body FROM t ORDER BY id";
    // Run once to the end: the cycles of a whole run, and where its tidy-up ends.
    let folder = store_to_tidy("kill-tidy-count");
    let (begins, calls, lines) = learned(test, "tidier", &folder, Some("tidying"));
    assert!(
        lines.iter().any(|line| line == "refused") && lines.iter().any(|line| line == "moved"),
        "the cycles were to have a step refused for room and one that moves pages: {lines:?}"
    );
    let whole = tidied_to_the_end(support::open(&folder), &folder, "uninterrupted");

    let store = store_to_tidy("kill-tidy-source");
    for_each_stop(test, "tidier", begins + 1..=calls, store, |k, folder, _| {
        // The store opens whole with nothing to mend, every row is there as written, and the
        // tidy-up goes on from where the kill left it to the length an unbroken run ends at.
        let state = format!("killed at storage call {k} of the tidy-up");
        let db = support::open(folder);
        db.verify().unwrap_or_else(|e| panic!("{state}: {e:?}"));
        assert!(support::rows(&db, all) == rows, "{state}: the rows");
        let ended = tidied_to_the_end(db, folder, &state);
        assert_eq!(
            ended, whole,
            "{state}: the tidy-up ends where an unbroken one does"
        );
        let db = support::open(folder);
        assert!(
            support::rows(&db, all) == rows,
            "{state}: the rows after the tidy-up"
        );
        support::close(db);
    });
}

/// Runs three cycles of the tidy-up. Announces `tidying <n>` with the storage calls made so far
/// when they begin, `refused` or `moved` after each cycle that had its step refused for room or
/// moved pages, and `calls <total>` once the store is closed.
fn tidying(role: support::Role) {
    let (db, calls) = open_stopping(&role);
    support::say(format!("tidying {}", calls.load(Ordering::SeqCst)));
    for _ in 0..3 {
        let report = db.run_maintenance_cycle().expect("a cycle");
        if report.compaction_disk_refused == Some(true) {
            support::say("refused");
        }
        if count(report.compacted_pages) > 0 {
            support::say("moved");
        }
    }
    support::close(db);
    support::say(format!("calls {}", calls.load(Ordering::SeqCst)));
}
