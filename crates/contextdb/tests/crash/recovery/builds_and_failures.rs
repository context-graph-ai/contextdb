// ---- a kill inside a build ----

/// A closed store whose `docs` has `rows` pending vectors in a column that is at its size from
/// a third of them on: the cycles seal them and build one IVF of `round(sqrt(rows))`
/// groups, 17 for 300 rows and 3 for 12.
fn store_to_build(name: &str, rows: i64) -> PathBuf {
    let folder = support::folder(name);
    let db = support::open(&folder);
    support::declare_docs(&db, DIMENSION, &format!("INDEXING_THRESHOLD {}", rows / 3));
    support::load_docs(&db, 1..=rows, "a", |n| support::gathered(n, DIMENSION));
    support::run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    support::close(db);
    folder
}

/// Asserts that an exact search returns every one of the `rows` rows once, and that INDEXED
/// answers with true distances or is refused by its own kind.
fn every_vector_is_found(db: &Database, rows: usize, state: &str) {
    let stored = support::stored(db, support::DOCS);
    assert_eq!(stored.rows().len(), rows, "{state}: the rows of docs");
    for seed in [98_101, 98_102] {
        let query = support::gathered(seed, DIMENSION);
        let wanted = stored.nearest(|_| true, &query, 1000);
        let sql = support::by_mode(None, "EXACT", 1000);
        support::assert_nearest(db, &sql, &query, &wanted, state);
        match support::search(db, &support::by_mode(None, "INDEXED", 10), &query) {
            Ok(result) => {
                support::assert_sound(&result, &stored, |_| true, &query, 10, state);
            }
            Err(Error::VectorIndexedRouteUnavailable { .. }) => {}
            Err(other) => panic!("{state}: INDEXED gave {other:?}"),
        }
    }
}

fn groups(db: &Database) -> Value {
    support::field(&support::the_partition(db), "lists").clone()
}

#[test]
fn a_kill_in_any_step_of_a_build_leaves_every_vector_found() {
    if let Some(role) = support::role() {
        return one_build(role);
    }
    let test = "a_kill_in_any_step_of_a_build_leaves_every_vector_found";
    // Twelve rows: a build finds centroids only for more than one group, which takes
    // `round(sqrt(rows))` of 2 or more, and the INDEXED search asks for ten rows.
    const ROWS: i64 = 12;
    // Run once to the end to learn the storage calls of each cycle of the build. Every call of
    // one commit is killed by the first test of this file; here each cycle's commits are
    // killed at their first call, their middle one and their last, three kills a cycle.
    let folder = store_to_build("kill-build-count", ROWS);
    let (begins, _, lines) = learned(test, "builder", &folder, Some("building"));
    assert_eq!(groups(&support::open(&folder)), Value::Int64(3));
    let mut ends = vec![begins];
    ends.extend(
        lines
            .iter()
            .filter_map(|line| line.strip_prefix("called ")?.parse::<u64>().ok()),
    );
    let stops: BTreeSet<u64> = (ends.windows(2).filter(|cycle| cycle[1] > cycle[0]))
        .flat_map(|cycle| [cycle[0] + 1, (cycle[0] + 1 + cycle[1]) / 2, cycle[1]])
        .collect();

    let store = store_to_build("kill-build-source", ROWS);
    for_each_stop(test, "builder", stops, store, |k, folder, _| {
        // The store opens with nothing to mend and every vector is found, whichever step's
        // commit the kill fell in; the next cycles finish the build.
        let db = support::open(folder);
        let state = format!("killed at storage call {k} of a build");
        every_vector_is_found(&db, ROWS as usize, &state);
        support::maintenance(&db);
        assert_eq!(groups(&db), Value::Int64(3), "{state}");
        every_vector_is_found(&db, ROWS as usize, &format!("{state}, then built"));
    });
}

#[test]
fn a_killed_build_goes_on_from_its_record() {
    if let Some(role) = support::role() {
        return one_build(role);
    }
    let test = "a_killed_build_goes_on_from_its_record";
    let folder = store_to_build("killed-build-count", 300);
    let (begins, calls, lines) = learned(test, "builder", &folder, Some("building"));
    let whole = support::last_number(&lines, "cycles").expect("the builder counts its cycles");

    // Killed at the middle storage call of the build's cycles.
    let folder = store_to_build("killed-build-goes-on", 300);
    let stop_at = begins + (calls - begins) / 2;
    let mut builder = Child::start(test, &format!("builder stop_at={stop_at}"), &folder);
    let told = builder.until("stopped");
    builder.kill();
    let returned = support::last_number(&told, "cycles").unwrap_or(0);
    assert!(
        0 < returned && returned + 1 < whole,
        "{returned} of {whole} cycles had returned at storage call {stop_at}"
    );
    // The cycles after reopening are those the build had left: the killed cycle's step is
    // there or it is not, and no step that was committed is worked out again.
    let db = support::open(&folder);
    // Finish recovery without consuming a committed vector-build step.
    let position = support::watermark(&db);
    loop {
        let report = db.step_background_work().unwrap();
        assert_eq!(report.vector.maintenance_vectors_done, Some(0));
        assert_eq!(support::watermark(&db), position);
        if count(report.recovery_pages_remaining) == 0 {
            break;
        }
    }
    let (ran, _) = support::maintenance(&db);
    assert!(
        ran == whole - returned || ran == whole - returned - 1,
        "{returned} of {whole} cycles had returned; the build then took {ran} more"
    );
    assert_eq!(groups(&db), Value::Int64(17));
    every_vector_is_found(&db, 300, "built after the kill");
}

/// Runs maintenance cycles until nothing is left. Announces `building <n>` with the storage
/// calls made so far before the first, `cycles <n>` and `called <n>` with the calls made so far
/// as each returns, and `calls <total>` once the store is closed.
fn one_build(role: support::Role) {
    let (db, calls) = open_stopping(&role);
    support::say(format!("building {}", calls.load(Ordering::SeqCst)));
    for cycles in 1_u64.. {
        let report = support::cycle(&db);
        support::say(format!("cycles {cycles}"));
        support::say(format!("called {}", calls.load(Ordering::SeqCst)));
        if count(report.maintenance_vectors_remaining) == 0
            && count(report.remaining_partitions) <= count(report.stalled_partitions)
        {
            break;
        }
    }
    support::close(db);
    support::say(format!("calls {}", calls.load(Ordering::SeqCst)));
}

// A killed open reads the allocator record/log and the last commit, not every stored page: at
// most 4 pages more at 20,000 rows than at 1,000. The close of that open
// finishes the rebuild, and a read that fails there is what the close returns.
#[test]
fn a_killed_open_reads_the_log_and_last_commit_pages() {
    if let Some(role) = support::role() {
        let db = support::open(&role.folder);
        support::insert(&db, 0..=0);
        support::wait_to_be_killed("committed");
    }
    let (mut reads, mut readers) = (Vec::new(), Vec::new());
    for rows in [1_000, 20_000] {
        let folder = store_with_rows(&format!("killed-open-{rows}"), rows);
        let mut child = Child::start(
            "a_killed_open_reads_the_log_and_last_commit_pages",
            "writer",
            &folder,
        );
        child.until("committed");
        child.kill();
        let (seen, read) = support::counting_bytes_read();
        let size = || fs::metadata(folder.join("data")).unwrap().len();
        let (before, mut as_reader) = (size(), support::reader_options(None));
        as_reader.storage = Some(seen);
        drop(ReadSession::open_with_options(&folder, as_reader).unwrap());
        readers.push(read.load(Ordering::SeqCst).div_ceil(4096));
        assert_eq!(size(), before, "a read mends nothing");
        let bytes = Arc::new(AtomicU64::new(0));
        let armed = Arc::new(AtomicBool::new(false));
        let (counted, failing) = (bytes.clone(), armed.clone());
        let mut options = DatabaseOpenOptions::default();
        options.storage = Some(support::failing_storage(move |call| match call {
            Call::Read(..) if failing.load(Ordering::SeqCst) => {
                Err(io::Error::other("a rebuild read this test makes fail"))
            }
            Call::Read(_, out) => {
                counted.fetch_add(out.len() as u64, Ordering::SeqCst);
                Ok(())
            }
            _ => Ok(()),
        }));
        let db = support::open_with(&folder, options).unwrap();
        reads.push(bytes.load(Ordering::SeqCst).div_ceil(4096));
        assert_eq!(support::int(&db, "SELECT COUNT(*) FROM t"), rows + 1);
        armed.store(true, Ordering::SeqCst);
        let closed = db.close().map_err(contextdb::CloseError::into_error);
        assert!(
            matches!(&closed, Err(Error::StoreIo { reason, .. }) if reason.contains("rebuild read")),
            "the close finishes the rebuild, and its failed read is what the last close returns: {closed:?}"
        );
    }
    // The count follows the depth of the trees on the open's path, not the rows.
    for (opens, what) in [(&reads, "writer"), (&readers, "read session")] {
        let more = opens[1].saturating_sub(opens[0]);
        assert!(
            more <= 4,
            "a {what}'s open after a kill reads at most 4 pages more at 20,000 rows than at 1,000: {opens:?}"
        );
    }
}

/// A call that fails in an INSERT leaves its row whole or absent, and its handle serves the disk.
#[test]
fn a_call_that_fails_anywhere_in_an_insert_leaves_the_row_whole_or_absent() {
    let source = support::folder("read-fault-source");
    let create = "CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT)";
    support::run(&support::open(&source), create);
    let trial = |stop_at: u64| {
        let folder = support::folder(&format!("read-fault-{stop_at}"));
        fs::copy(source.join("data"), folder.join("data")).unwrap();
        let (storage, calls) = support::faulting_before_call(stop_at, false, true);
        let mut options = DatabaseOpenOptions::default();
        options.storage = Some(storage);
        let (count, mut same) = ("SELECT COUNT(*) FROM t", None);
        let done = support::open_with(&folder, options).and_then(|db| {
            let done = db.execute("INSERT INTO t VALUES (1, 'x')", &params! {});
            same = db.run(count, &params! {}).ok();
            done
        });
        let db = support::open(&folder);
        let rows = support::int(&db, count);
        let whole = rows == 1 || (rows == 0 && done.is_err());
        assert!(whole, "call {stop_at}: {rows} rows, {done:?}");
        if let Some(same) = same {
            assert_eq!(same.rows(), [[Value::Int64(rows)]], "call {stop_at}");
        }
        db.verify().unwrap();
        calls.load(Ordering::SeqCst)
    };
    (1..=trial(0)).for_each(|n| _ = trial(n));
}
#[test]
fn a_cut_sink_call_is_uncertain_and_retried() {
    if let Some(role) = support::role() {
        let db = support::open(&role.folder);
        let _connected = db
            .connect_sink("outgoing", None, |_, e, answer| match e.values()["id"] {
                Value::Int64(2) => {
                    support::say(format!("cut {} {}", e.event_id, e.route));
                    support::wait_to_be_killed("calling 2")
                }
                _ => answer.success(),
            })
            .unwrap();
        return assert!(db.finish_background_work().is_ok());
    }
    let folder = support::folder("kill-in-sink-call");
    support::close(support::delivery_queue(&folder, 8, 2));
    let mut child = Child::start("a_cut_sink_call_is_uncertain_and_retried", "sink", &folder);
    let before = child.until("calling 2");
    let cut = before
        .iter()
        .rev()
        .find_map(|line| line.strip_prefix("cut "));
    let (event_id, route) = cut
        .and_then(|cut| cut.split_once(' '))
        .expect("the child named the delivery it was cut in");
    let cut: (contextdb::EventId, String) = (event_id.parse().unwrap(), route.to_owned());
    child.kill();
    // A reader opens at once on what the killed writer last saved: the cut call is queued and
    // uncertain.
    let reader = contextdb::ReadSession::open(&folder, contextdb::ReadLimits::default()).unwrap();
    let status = reader.event_bus_status().unwrap();
    let saved = &status.sinks[0].metrics;
    assert_eq!(
        (saved.waiting, saved.uncertain),
        (1, 1),
        "a reader sees the cut call uncertain"
    );
    drop((status, reader));
    let db = support::open(&folder);
    let _connected = db
        .connect_sink("outgoing", None, move |_, e, answer| {
            assert_eq!(
                e.values()["id"],
                Value::Int64(2),
                "only the cut one comes again"
            );
            let again = (e.event_id, e.route.clone());
            assert_eq!(again, cut, "it comes again by the same event id and route");
            answer.success()
        })
        .unwrap();
    assert_eq!(db.finish_background_work().unwrap().delivered, Some(1));
    let uncertain = db.sink_metrics("outgoing").unwrap().uncertain;
    assert_eq!(uncertain, 1, "a call begun and never finished is uncertain");
}
