/// One row of an inspection statement: each column's name with its value.
pub type Shown = BTreeMap<String, Value>;

/// The rows of any statement, each column's name with its value.
pub fn shown(on: &impl Run, sql: &str) -> Vec<Shown> {
    shown_rows(&run(on, sql))
}

/// The rows of an answer, each column's name with its value.
pub fn shown_rows(result: &QueryResult) -> Vec<Shown> {
    let names = result.columns();
    let named = |row: &Vec<Value>| names.iter().cloned().zip(row.iter().cloned()).collect();
    result.rows().iter().map(named).collect()
}

/// One field of an inspection row.
pub fn field<'a>(row: &'a Shown, name: &str) -> &'a Value {
    row.get(name)
        .unwrap_or_else(|| panic!("inspection has no field {name}: {row:?}"))
}

/// A field that is a whole number.
pub fn whole(row: &Shown, name: &str) -> i64 {
    match field(row, name) {
        Value::Int64(number) => *number,
        other => panic!("the field {name} is {other:?}, not a whole number"),
    }
}

/// A field that is text.
pub fn word(row: &Shown, name: &str) -> String {
    match field(row, name) {
        Value::Text(text) => text.clone(),
        other => panic!("the field {name} is {other:?}, not text"),
    }
}

/// A field that holds JSON, whether the engine hands it over as JSON or as its text.
pub fn json(row: &Shown, name: &str) -> contextdb::serde_json::Value {
    match field(row, name) {
        Value::Json(value) => value.clone(),
        Value::Text(text) => contextdb::serde_json::from_str(text)
            .unwrap_or_else(|error| panic!("the field {name} is no JSON: {error}")),
        other => panic!("the field {name} is {other:?}, not JSON"),
    }
}

/// The one partition of a store whose `docs.v` has one.
pub fn the_partition(on: &impl Run) -> Shown {
    let mut rows = shown(on, "SHOW VECTOR_PARTITIONS FOR docs.v");
    assert_eq!(rows.len(), 1, "partitions of docs.v");
    rows.remove(0)
}

/// A storage door that adds up the bytes read from the data file.
pub fn counting_bytes_read() -> (WrapStorage, Arc<AtomicU64>) {
    let (door, [read, _]) = counting_bytes();
    (door, read)
}

/// A storage door that adds up the bytes read from the data file, and the bytes written to it.
pub fn counting_bytes() -> (WrapStorage, [Arc<AtomicU64>; 2]) {
    let bytes = [(); 2].map(|()| Arc::new(AtomicU64::new(0)));
    let [read, written] = bytes.clone();
    let door = storage(move |call| match call {
        Call::Read(_, data) => _ = read.fetch_add(data.len() as u64, Ordering::SeqCst),
        Call::Write(_, data) => _ = written.fetch_add(data.len() as u64, Ordering::SeqCst),
        _ => {}
    });
    (door, bytes)
}

/// The child's store opened for reading through [`pausing_at_read`]'s door, with its flag and
/// count.
pub fn reader_pausing(role: &Role) -> (ReadSession, Arc<AtomicBool>, Arc<AtomicU64>) {
    let (door, searching, reads) = pausing_at_read(role.number("pause_at"));
    let mut options = reader_options(None);
    options.storage = Some(door);
    let reader =
        ReadSession::open_with_options(&role.folder, options).expect("open the store for reading");
    (reader, searching, reads)
}

/// A storage door for a child that is to be stopped inside one statement. While the flag it
/// returns is set it counts the reads of the data file, and at read number `pause_at` it
/// announces `reading` and waits for a line from the parent; `pause_at` 0 never stops. Returns
/// the door, the flag and the count.
pub fn pausing_at_read(pause_at: u64) -> (WrapStorage, Arc<AtomicBool>, Arc<AtomicU64>) {
    let counting = Arc::new(AtomicBool::new(false));
    let reads = Arc::new(AtomicU64::new(0));
    let door = storage({
        let (counting, reads) = (counting.clone(), reads.clone());
        move |call| {
            if matches!(call, Call::Read(..))
                && counting.load(Ordering::SeqCst)
                && reads.fetch_add(1, Ordering::SeqCst) + 1 == pause_at
            {
                say("reading");
                hear();
            }
        }
    });
    (door, counting, reads)
}

/// Starts the child `role` stopped halfway through the storage reads of its statement, once it
/// says so. Where halfway is comes from a run of the same role to its end, `pause_at=0`: the
/// store is the same for both, so both make the same reads. Gives that run's lines and the child.
pub fn stopped_halfway(test: &str, role: &str, folder: &Path) -> (Vec<String>, Child) {
    let lines = Child::start(test, &format!("{role} pause_at=0"), folder).end();
    let reads = last_number(&lines, "reads").expect("the child announces its reads");
    assert!(
        reads > 1,
        "{role} made {reads} storage reads: no halfway inside it"
    );
    let halfway = format!("{role} pause_at={}", reads.div_ceil(2));
    let mut child = Child::start(test, &halfway, folder);
    child.expect("reading");
    (lines, child)
}
/// A controllable clock, shared by retention and maintenance tests.
pub struct At(pub Arc<AtomicU64>);
impl contextdb::Clock for At {
    fn monotonic(&self) -> std::time::Duration {
        crate::support::elapsed(self)
    }

    fn now(&self) -> std::time::SystemTime {
        std::time::UNIX_EPOCH + std::time::Duration::from_secs(self.0.load(Ordering::SeqCst))
    }
}
pub struct Millis(pub Arc<AtomicU64>);
impl Clock for Millis {
    fn monotonic(&self) -> std::time::Duration {
        crate::support::elapsed(self)
    }

    fn now(&self) -> SystemTime {
        UNIX_EPOCH + Duration::from_millis(self.0.load(SeqCst))
    }
}
#[derive(Default)]
pub struct Observer {
    pub samples: Mutex<Vec<[u64; 4]>>,
    pub now: Arc<AtomicU64>,
    pub advance: AtomicU64,
    pub cancel: AtomicBool,
    pub session: Mutex<Weak<ReadSession>>,
}
impl Observer {
    pub fn new(now: Arc<AtomicU64>, advance: u64, cancel: bool) -> Arc<Self> {
        Arc::new(Self {
            now,
            advance: AtomicU64::new(advance),
            cancel: AtomicBool::new(cancel),
            ..Self::default()
        })
    }
}
impl ReadProgressObserver for Observer {
    fn progress(&self, p: ReadProgress) {
        let sample = [p.rows, p.bytes, p.work, p.active.as_millis() as u64];
        self.samples.lock().unwrap().push(sample);
        self.now.fetch_max(self.advance.load(SeqCst), SeqCst);
        if self.cancel.swap(false, SeqCst) {
            self.session.lock().unwrap().upgrade().unwrap().cancel();
        }
    }
}
#[derive(Default)]
pub struct Bytes(pub Mutex<u64>);
impl ReadProgressObserver for Bytes {
    fn progress(&self, p: ReadProgress) {
        *self.0.lock().unwrap() = p.bytes;
    }
    fn completed(&self, p: ReadProgress) {
        self.progress(p);
    }
}
impl Clock for Observer {
    fn monotonic(&self) -> std::time::Duration {
        crate::support::elapsed(self)
    }

    fn now(&self) -> SystemTime {
        if self.cancel.load(SeqCst) {
            self.session.lock().unwrap().upgrade().unwrap().cancel();
        }
        UNIX_EPOCH + Duration::from_millis(self.now.fetch_add(self.advance.load(SeqCst), SeqCst))
    }
}
pub fn delivery_queue(path: &Path, bytes: usize, count: i64) -> Database {
    queue_sizes_on(
        open(path),
        (1..=count).map(|id| if id == 1 { bytes } else { 8 }),
    )
}
/// Declares the `queued` table routed to the callback sink `outgoing` on `db` and inserts one
/// row for each size, its body that many bytes.
pub fn queue_sizes_on(db: Database, sizes: impl IntoIterator<Item = usize>) -> Database {
    for sql in [
        "CREATE TABLE queued(id INTEGER PRIMARY KEY, body TEXT) \
         HISTORY CURRENT ONLY SYNC CONFLICT KEEP LATEST",
        "CREATE EVENT TYPE added WHEN INSERT ON queued INCLUDE (body)",
        "CREATE SINK outgoing TYPE callback",
        "CREATE ROUTE notify EVENT added TO outgoing",
    ] {
        run(&db, sql);
    }
    for (id, bytes) in (1i64..).zip(sizes) {
        let body = "x".repeat(bytes);
        db.execute(
            "INSERT INTO queued VALUES ($id,$body)",
            &params! {"id"=>id,"body"=>body},
        )
        .unwrap();
    }
    db
}

/// The saved `row.insert` events, oldest first.
pub fn insert_events(db: &Database) -> Vec<EventId> {
    let mut saved = listed_event_ids(&rows(
        db,
        "SHOW EVENTS WHERE type = 'row.insert' LIMIT 1000000",
    ));
    saved.sort();
    saved
}

/// The documented vector records from a public exported store.
pub fn vector_records(folder: &Path) -> BTreeMap<Vec<u8>, Vec<u8>> {
    raw::vector_records(folder)
}

/// The records of the word indexes of a closed store, whose keys begin with 15.
pub fn word_records(folder: &Path) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut records = vector_records(folder);
    records.retain(|key, _| key[0] == 15);
    records
}
/// A store whose data file cancels the handle at the first sync after the flag is set: a
/// maintenance batch is one commit, so the cycle ends after it.
pub fn cancelling(
    folder: &Path,
    mut options: DatabaseOpenOptions,
) -> (Arc<Database>, Arc<AtomicBool>) {
    let armed = Arc::new(AtomicBool::new(false));
    let handle = Arc::new(std::sync::OnceLock::new());
    options.storage = Some(storage({
        let (armed, handle) = (armed.clone(), handle.clone());
        move |call| {
            if matches!(call, Call::Sync) && armed.swap(false, SeqCst) {
                let db: Option<Arc<Database>> = handle.get().and_then(Weak::upgrade);
                db.expect("the cancelling handle").cancel();
            }
        }
    }));
    let db = Arc::new(open_with(folder, options).expect("open through the cancelling door"));
    handle.set(Arc::downgrade(&db)).ok();
    (db, armed)
}

/// Runs at most `most` cycles through [`cancelling`]'s door, ending early at one that commits
/// nothing. Each that commits must return the interruption with its report kept and
/// leave `verify` clean. Gives each batch's report and the `verify` after it.
pub fn batches(
    db: &Database,
    armed: &AtomicBool,
    most: usize,
) -> Vec<(contextdb::WorkCounts, contextdb::VerifyReport)> {
    let mut batches = Vec::new();
    while batches.len() < most {
        armed.store(true, SeqCst);
        let outcome = db.step_background_work();
        if armed.swap(false, SeqCst) {
            outcome.expect("a cycle that committed nothing");
            return batches;
        }
        let report = outcome.expect("one step per job");
        let verified = db.verify().expect("verify is clean after every batch");
        batches.push((report, (*verified).clone()));
    }
    batches
}

/// The row of `SHOW SINKS` for `sink`.
pub fn sink_row(db: &Database, sink: &str) -> Shown {
    let rows = shown(db, "SHOW SINKS");
    let named = rows.into_iter().find(|row| row["name"] == text(sink));
    named.unwrap_or_else(|| panic!("SHOW SINKS lists {sink}"))
}

/// Fill the remaining pages at the current file size.
pub fn fill_to_limit(db: &Database, path: &Path) {
    db.set_disk_limit(data_file(path)).unwrap();
    let refused = fill_until_refused(db, "fill", 3000, 1025);
    assert!(
        matches!(refused, Error::DiskLimitExceeded { .. }),
        "{refused:?}"
    );
}
/// Fills the table `fill (id INTEGER PRIMARY KEY)` until the disk refuses a row of a few bytes.
pub fn fill_until_no_save_fits(db: &Database) {
    let refused = (1i64..).find_map(|id| {
        let insert = "INSERT INTO fill VALUES ($id)";
        db.execute(insert, &params! { "id" => id }).err()
    });
    assert!(
        matches!(
            refused,
            Some(Error::DiskLimitExceeded { .. } | Error::DiskFull { .. })
        ),
        "{refused:?}"
    );
}
pub fn fill_until_refused(db: &Database, table: &str, bytes: usize, limit: i64) -> Error {
    let sql = format!("INSERT INTO {table} VALUES ($id, $body)");
    (0..limit)
        .find_map(|id| {
            db.execute(&sql, &params! { "id" => id, "body" => letters(id, bytes) })
                .err()
        })
        .expect("the free pages run out")
}
pub fn filled(path: &Path, tables: &[&str]) -> Database {
    let db = open(path);
    for sql in tables {
        run(&db, sql);
    }
    run(&db, "CREATE TABLE fill (id INTEGER PRIMARY KEY, body TEXT)");
    fill_to_limit(&db, path);
    db
}

pub fn clock_options(clock: Arc<dyn Clock>) -> DatabaseOpenOptions {
    let mut options = DatabaseOpenOptions::default();
    options.clock = Some(clock);
    options
}

/// The new route prevents the older transaction from dropping its event type.
/// The callback sink `out` and the event type `made` on inserts into `t`, unrouted.
pub fn declare_out(db: &Database) {
    run(db, "CREATE TABLE t (id INT PRIMARY KEY)");
    run(db, "CREATE EVENT TYPE made WHEN INSERT ON t");
    run(db, "CREATE SINK out TYPE callback");
}

pub fn overtaken_drop(db: &Database, intervening: impl FnOnce()) {
    let dropping = db.transaction().unwrap();
    run(&dropping, "DROP EVENT TYPE made");
    run(db, "CREATE ROUTE b EVENT made TO out");
    intervening();
    let saved = saved_events(db);
    let refused = dropping.commit().map(drop);
    assert!(
        matches!(&refused, Err(error @ Error::DeclarationStillUsed { .. }) if error.message().contains("route 'b'")),
        "{refused:?}"
    );
    assert_eq!(saved_events(db), saved, "the refusal deleted nothing");
    let status = db.event_bus_status().unwrap();
    let route = status.routes.iter().find(|route| route.name == "b");
    let route = route.expect("route b stays");
    assert_eq!((&*route.event_type, &*route.sink), ("made", "out"));
}

/// Options whose store fails the save of a disk limit given to the open.
pub fn failing_limit_save(limit: contextdb::DiskLimit) -> DatabaseOpenOptions {
    let mut options = DatabaseOpenOptions::default();
    options.disk_limit = Some(limit);
    options.storage = Some(failing_storage(|call| match call {
        // The event of the change names the setting.
        Call::Write(_, data) if holds(data, b"DISK_LIMIT") => {
            Err(std::io::Error::other("limit refused"))
        }
        _ => Ok(()),
    }));
    options
}

/// Whether these bytes hold `word`, in capitals or not.
pub fn holds(data: &[u8], word: &[u8]) -> bool {
    data.windows(word.len())
        .any(|at| at.eq_ignore_ascii_case(word))
}

pub fn assert_disk_refusal<T: fmt::Debug>(result: contextdb::Result<T>) {
    assert!(
        matches!(result, Err(Error::DiskLimitExceeded { .. })),
        "{result:?}"
    );
}

/// A growing write can be refused only after all earlier events have given way.
pub fn assert_log_exhausted(db: &Database, error: Error) {
    assert!(
        matches!(error, Error::DiskLimitExceeded { .. }),
        "{error:?}"
    );
    assert!(
        rows(db, "SHOW EVENTS LIMIT 1").is_empty(),
        "the first refusal comes once every saved event was deleted"
    );
    assert!(saved_events(db).is_empty(), "every saved event was deleted");
}

/// Move the time of day and elapsed milliseconds independently.
#[derive(Default)]
pub struct TwoClocks {
    pub wall: AtomicU64,
    pub elapsed: AtomicU64,
}

impl Clock for TwoClocks {
    fn now(&self) -> SystemTime {
        UNIX_EPOCH + Duration::from_millis(self.wall.load(SeqCst))
    }
    fn monotonic(&self) -> Duration {
        Duration::from_millis(self.elapsed.load(SeqCst))
    }
}

/// Test clocks with a single dial use it for both readings, including any action on a tick.
#[allow(
    clippy::disallowed_methods,
    reason = "these test clocks count elapsed time from the epoch"
)]
pub fn elapsed(clock: &dyn Clock) -> Duration {
    clock.now().duration_since(UNIX_EPOCH).unwrap()
}

/// A cursor with two pages left, on clocks the reader and writer share.
pub fn first_page(folder: &Path) -> (Database, Arc<TwoClocks>, contextdb::Cursor) {
    let clock = Arc::new(TwoClocks::default());
    let db = open_with(folder, clock_options(clock.clone())).unwrap();
    declare(&db);
    insert(&db, 1..=3);
    let mut options = contextdb::ReadSessionOptions::default();
    options.clock = Some(clock.clone());
    options.limits.cursor_page_rows = 1;
    let session = ReadSession::open_with_options(folder, options).unwrap();
    let mut cursor = session.open_cursor(SCAN, &params! {}).unwrap();
    assert_eq!(cursor.fetch(None).unwrap().rows(), [row(1)]);
    (db, clock, cursor)
}

/// The store's clock, which runs `action` at the `n`-th read after `arm_at(n)`. A save reads it
/// under the commit lock. A pass reads it under the writer's turn after choosing a delivery, once
/// a sink's code has answered. A statement reads it with every lock it takes held, to date itself
/// and then to stamp what it saves.
#[derive(Default)]
pub struct Acting {
    pub ignore: std::sync::OnceLock<std::thread::ThreadId>,
    reads_left: AtomicU64,
    pub action: Mutex<Option<Box<dyn FnMut() + Send>>>,
}

impl Acting {
    pub fn arm(&self) {
        self.arm_at(1);
    }

    pub fn arm_at(&self, n: u64) {
        self.reads_left.store(n, SeqCst);
    }

    /// Runs `action` at the next read.
    pub fn at_next(&self, action: impl FnMut() + Send + 'static) {
        *self.action.lock().unwrap() = Some(Box::new(action));
        self.arm();
    }
}

impl Clock for Acting {
    fn monotonic(&self) -> Duration {
        crate::support::elapsed(self)
    }

    fn now(&self) -> SystemTime {
        let left = self.reads_left.fetch_update(SeqCst, SeqCst, |n| {
            if self.ignore.get() == Some(&std::thread::current().id()) {
                None
            } else {
                n.checked_sub(1)
            }
        });
        if left == Ok(1) {
            // Out of its place for the call, which may panic.
            let action = self.action.lock().unwrap().take();
            if let Some(mut action) = action {
                action();
                self.action.lock().unwrap().get_or_insert(action);
            }
        }
        UNIX_EPOCH + Duration::from_secs(1_800_000_000)
    }
}
