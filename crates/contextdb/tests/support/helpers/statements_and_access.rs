/// The memory the commit of one setting needs: the storage library's bounded freed-page
/// workspace, the first room of the commit's undo list, four entries of 136 bytes, and its next,
/// eight, and the commit's two events, each a record staged at 320 bytes, its key of 13 bytes
/// twice and at most 256 bytes of event; and the retirement of 64 older events, a page number
/// of 12 bytes for each page a range removal frees, at most two for each key and two paths of
/// 128, three times over while its list doubles.
pub fn limit_commit_bytes() -> usize {
    raw::DRAIN_BYTES + 12 * 136 + 2 * (320 + 26 + 256) + 12 * 3 * (2 * 64 + 2 * 128)
}

/// Spare for changing a limit and observing it, beside the data room a test specifies.
pub fn limit_work_bytes() -> usize {
    limit_commit_bytes().max(statement_text_bytes("SHOW MEMORY_LIMIT"))
}

/// Opens a store for writing under a memory limit of this many bytes. It must open.
pub fn open_limited(folder: &Path, limit: usize) -> Database {
    let mut options = DatabaseOpenOptions::default();
    options.memory_limit = contextdb::MemoryLimit::Bytes(limit as u64);
    open_with(folder, options).unwrap_or_else(|error| {
        panic!("an open under a limit of {limit} bytes was refused: {error:?}")
    })
}

/// Holds a snapshot of the writer's current commit under default read limits.
pub fn snapshot_reader(db: &Database) -> ReadSession {
    db.read_session(Default::default())
        .unwrap()
        .into_one_moment()
        .unwrap()
}

/// Opens a roomy reader under the given memory cap, or 512 MiB for `None`. It must open.
pub fn open_reader(folder: &Path, limit: Option<usize>) -> ReadSession {
    let options = reader_options(limit);
    ReadSession::open_with_options(folder, options).unwrap_or_else(|error| {
        panic!("a reader under a limit of {limit:?} was refused: {error:?}")
    })
}

/// Roomy limits; `None` selects 512 MiB, not the shipped default. A given cap stays exact.
pub fn reader_options(limit: Option<usize>) -> ReadSessionOptions {
    let mut options = ReadSessionOptions::default();
    options.limits.result_rows = None;
    options.limits.result_bytes = None;
    options.limits.work = None;
    options.limits.statement_timeout = None;
    options.limits.memory = contextdb::MemoryLimit::Bytes(limit.unwrap_or(512 << 20) as u64);
    options
}
pub fn read_session(
    db: &Database,
    path: &Path,
    file: bool,
    limits: ReadLimits,
) -> contextdb::Result<ReadSession> {
    if file {
        ReadSession::open(path, limits)
    } else {
        db.read_session(limits)
    }
}
/// What the statement record holds for one form of a statement once it has run: a line of
/// 136 bytes (the form's text at 16, seven counts at 8 each, the unused-index note at 32 and
/// the line's own charge at 32) and the text of the form, constants as `?`.
pub fn form_charge(form: &str) -> usize {
    136 + form.len()
}
/// A statement's form: its text with each number and each quoted text written in it as `?`.
pub fn form_of(sql: &str) -> String {
    let mut form = String::new();
    let (mut digits, mut quoted) = (false, false);
    for c in sql.chars() {
        if c == '\'' {
            if !quoted {
                form.push('?');
            }
            quoted = !quoted;
        } else if quoted {
        } else if c.is_ascii_digit() {
            if !digits {
                form.push('?');
            }
            digits = true;
        } else {
            digits = false;
            form.push(c);
        }
    }
    form
}
/// `memory_used`, in the `usize` the tests count room in.
pub fn used(db: &Database) -> usize {
    usize::try_from(db.memory_used().unwrap()).unwrap()
}
pub fn limit(db: &Database) -> contextdb::MemoryLimit {
    db.memory_limit().unwrap()
}
/// The limit in force, which must be a size.
pub fn limit_bytes(db: &Database) -> usize {
    match limit(db) {
        contextdb::MemoryLimit::Bytes(bytes) => usize::try_from(bytes).unwrap(),
        other => panic!("the limit in force is {other:?}, not a size"),
    }
}
pub fn names(db: &Database) -> Vec<String> {
    db.table_names().unwrap().to_vec()
}
pub fn watermark(db: &Database) -> contextdb::TxId {
    db.committed_watermark().unwrap()
}

// ---- statements ----

/// Whatever runs a statement: the writer, one of its transactions, or a reader.
pub trait Run {
    fn run(&self, sql: &str, params: &HashMap<String, Value>) -> contextdb::Result<QueryResult>;

    /// Runs each statement in order; each must succeed.
    fn run_all(&self, statements: &[&str])
    where
        Self: Sized,
    {
        statements.iter().for_each(|sql| drop(run(self, sql)));
    }
}

impl<A> Run for Database<A> {
    fn run(&self, sql: &str, params: &HashMap<String, Value>) -> contextdb::Result<QueryResult> {
        self.execute(sql, params)
    }
}

impl Run for Transaction<'_> {
    fn run(&self, sql: &str, params: &HashMap<String, Value>) -> contextdb::Result<QueryResult> {
        self.execute(sql, params)
    }
}

impl Run for contextdb::InSave<'_> {
    fn run(&self, sql: &str, params: &HashMap<String, Value>) -> contextdb::Result<QueryResult> {
        self.execute(sql, params)
    }
}

impl Run for ReadSession {
    fn run(&self, sql: &str, params: &HashMap<String, Value>) -> contextdb::Result<QueryResult> {
        self.execute(sql, params)
    }
}

/// A reference to something that runs a statement runs it too, so a test can hand the writer,
/// a transaction or a reader to one function as `&dyn Run`.
impl<R: Run + ?Sized> Run for &R {
    fn run(&self, sql: &str, params: &HashMap<String, Value>) -> contextdb::Result<QueryResult> {
        (**self).run(sql, params)
    }
}

/// Runs a statement that must succeed.
pub fn run(on: &impl Run, sql: &str) -> QueryResult {
    match on.run(sql, &params! {}) {
        Ok(result) => result,
        Err(error) => panic!("{sql}\nwas refused: {error:?}"),
    }
}

/// Parsing plus planning's one copy (M5), measured through the parse refusal on an empty
/// reader with no spare bytes. The reader is shared only by fixtures in this test process.
pub fn statement_text_bytes(sql: &str) -> usize {
    static READER: std::sync::OnceLock<ReadSession> = std::sync::OnceLock::new();
    let reader = READER.get_or_init(|| {
        let folder = folder(&format!("statement-charge-{}", std::process::id()));
        close(open(&folder));
        let used = opening::reader_charge(&folder, Some(32 << 20));
        open_reader(&folder, Some(used))
    });
    match reader.execute(sql, &params! {}) {
        Err(Error::MemoryLimitExceeded {
            operation: "SQL parsing",
            requested_bytes,
            ..
        }) => 2 * usize::try_from(requested_bytes).expect("a statement's charge fits usize"),
        other => panic!("text admission with no spare bytes gave {other:?}"),
    }
}

/// The rows a statement returns.
pub fn rows(on: &impl Run, sql: &str) -> Vec<Vec<Value>> {
    run(on, sql).rows().to_vec()
}

/// What `<@>` gives a text of one word that `with` of `texts` texts have: how rare the word is times
/// how strongly the text holds it, kept as one of 255 steps.
pub fn word_fit(with: f64, texts: f64) -> f64 {
    let strength = (255.0_f64 / (1.0 + 1.2 * (0.25 + 0.75 / 120.0))).ceil() / 255.0;
    -(1.0 + (texts - with + 0.5) / (with + 0.5)).ln() * strength
}

/// Asserts these ids, each with its number, or NULL.
pub fn assert_numbers(rows: &[Vec<Value>], wanted: &[(i64, Option<f64>)], what: &str) {
    let same = |(row, (id, number)): (&Vec<Value>, &(i64, Option<f64>))| {
        let right = match (&row[1], number) {
            (Value::Float64(given), Some(number)) => (given - number).abs() < 1e-9,
            (given, None) => *given == Value::Null,
            _ => false,
        };
        row.len() == 2 && row[0] == Value::Int64(*id) && right
    };
    assert!(
        rows.len() == wanted.len() && rows.iter().zip(wanted).all(same),
        "{what}: {wanted:?}, not {rows:?}"
    );
}

/// The one integer a statement returns.
pub fn int(on: &impl Run, sql: &str) -> i64 {
    match rows(on, sql).as_slice() {
        [row] => match row.as_slice() {
            [Value::Int64(number)] => *number,
            other => panic!("{sql}\nreturned {other:?}, not one integer"),
        },
        other => panic!("{sql}\nreturned {} rows, not one", other.len()),
    }
}

/// The refusal of a statement that must be refused.
pub fn refusal(on: &impl Run, sql: &str) -> Error {
    match on.run(sql, &params! {}) {
        Err(error) => error,
        Ok(result) => panic!("{sql}\nwas not refused: {result:?}"),
    }
}

/// One column of what `SHOW MEMORY_LIMIT` reports.
pub fn memory_shown(on: &impl Run, column: &str) -> Value {
    let report = run(on, "SHOW MEMORY_LIMIT");
    let at = report
        .columns()
        .iter()
        .position(|name| name == column)
        .unwrap_or_else(|| panic!("SHOW MEMORY_LIMIT has no column {column}"));
    match report.rows() {
        [row] => row[at].clone(),
        rows => panic!("SHOW MEMORY_LIMIT returned {} rows", rows.len()),
    }
}

/// Asserts that `limit` is the default a handle with no limit declared takes (M4): a quarter of
/// the memory the process may use, the smallest of `MemTotal` and every cgroup `memory.max`
/// from its own group up to the root, 2 GiB where that is unknown, never below a writer's floor
/// on a store under 4 GiB, 10 MiB and 768 KiB.
#[track_caller]
pub fn assert_default_limit(limit: contextdb::MemoryLimit, when: &str) {
    let contextdb::MemoryLimit::Bytes(limit) = limit else {
        panic!("{when}: the default holds a size, never {limit:?}");
    };
    let read = |path: &str| fs::read_to_string(path).unwrap_or_default();
    let number = |text: &str| {
        text.trim()
            .trim_end_matches("kB")
            .trim()
            .parse::<u64>()
            .ok()
    };
    let meminfo = read("/proc/meminfo");
    let total = meminfo
        .lines()
        .find_map(|line| number(line.strip_prefix("MemTotal:")?));
    let cgroup = read("/proc/self/cgroup");
    let group = cgroup
        .lines()
        .find_map(|line| line.strip_prefix("0::"))
        .unwrap_or("");
    let groups = Path::new(group)
        .ancestors()
        .map(|at| at.to_string_lossy().into_owned());
    let maxes = groups.filter_map(|at| number(&read(&format!("/sys/fs/cgroup{at}/memory.max"))));
    let allowed = total.map(|kib| kib * 1024).into_iter().chain(maxes).min();
    if cfg!(target_os = "linux") {
        let quarter = allowed.map_or(2 << 30, |bytes| bytes / 4);
        assert_eq!(
            limit,
            quarter.max((10 << 20) + (768 << 10)),
            "{when}: the default"
        );
    }
}

/// The bytes `SHOW MEMORY_LIMIT` reports as used.
pub fn memory_used(on: &impl Run) -> usize {
    match memory_shown(on, "used") {
        Value::Int64(bytes) => bytes as usize,
        other => panic!("SHOW MEMORY_LIMIT reports {other:?} as used"),
    }
}

/// The first column of every row a statement returns, which must be an INTEGER.
pub fn ids(on: &impl Run, sql: &str) -> Vec<i64> {
    rows(on, sql)
        .iter()
        .map(|row| match row.first() {
            Some(Value::Int64(id)) => *id,
            other => panic!("{sql}\nreturned {other:?} where an INTEGER was wanted"),
        })
        .collect()
}

/// What a table is printed back as.
pub fn printed(db: &Database, table: &str) -> String {
    db.declaration(table)
        .unwrap_or_else(|error| panic!("the declaration of {table} was refused: {error:?}"))
        .to_string()
}

/// Asserts that what these tables are printed back as declares the same tables in an empty
/// store (made under `prefix`), printed the same. The tables are named in the order they may be
/// declared in. Gives back the printed texts, in that order.
pub fn assert_roundtrips(prefix: &str, db: &Database, tables: &[&str]) -> Vec<String> {
    let texts: Vec<String> = tables.iter().map(|table| printed(db, table)).collect();
    let again = open(&folder(&format!("{prefix}-again")));
    for text in &texts {
        for statement in text.split_inclusive(";\n") {
            run(&again, statement);
        }
    }
    for (table, text) in tables.iter().zip(&texts) {
        let declared = again.declaration(table).expect("the declaration");
        assert_eq!(
            declared.as_str(),
            text.as_str(),
            "{prefix}: {table} declared from its printed text"
        );
    }
    texts
}

// ---- who is asking ----

/// Context number `n`.
pub fn context(n: u128) -> Uuid {
    Uuid::from_u128(0x00C0_0000 + n)
}

/// Access-control id number `n`.
pub fn acl(n: u128) -> Uuid {
    Uuid::from_u128(0x00AC_0000 + n)
}

/// A handle narrowed to the Contexts with these numbers.
pub fn in_contexts<A>(db: &Database<A>, numbers: &[u128]) -> ScopedDatabase {
    db.scoped_with_contexts(context_set(numbers))
}

/// The length of the store's data file, in bytes.
pub fn data_file(folder: &Path) -> u64 {
    fs::metadata(folder.join("data"))
        .expect("the store's data file")
        .len()
}

/// The bytes that `SHOW DISK_LIMIT` says the files take, temporary ones included.
pub fn used_bytes(on: &impl Run) -> u64 {
    match rows(on, "SHOW DISK_LIMIT")[0][3] {
        Value::Int64(used) => used as u64,
        ref other => panic!("SHOW DISK_LIMIT on_disk {other:?}"),
    }
}

/// The id of the event at `index` in commit `commit`.
pub fn event_id(commit: u64, index: u64) -> EventId {
    format!("{commit}.{index}").parse().expect("an event id")
}

/// The id of the event a `SHOW EVENTS` row lists, from its `commit` and `index` columns.
pub fn listed_event_id(row: &[Value]) -> EventId {
    let number = |value: &Value| match value {
        Value::Int64(n) => u64::try_from(*n).expect("a commit and an index are not negative"),
        other => panic!("SHOW EVENTS gave the number {other:?}"),
    };
    event_id(number(&row[0]), number(&row[1]))
}

/// The ids of the events the `SHOW EVENTS` rows `rows` list, in their order.
pub fn listed_event_ids(rows: &[Vec<Value>]) -> Vec<EventId> {
    rows.iter().map(|row| listed_event_id(row)).collect()
}

/// How many saved events of type `kind` the store lists.
pub fn listed(on: &impl Run, kind: &str) -> usize {
    rows(
        on,
        &format!("SHOW EVENTS WHERE type = '{kind}' LIMIT 1000000"),
    )
    .len()
}

/// Code connected to a sink that keeps every event it is given, and its connection.
pub struct RecordingSink {
    pub events: Arc<Mutex<Vec<contextdb::SinkEvent>>>,
    pub connection: contextdb::SinkConnection,
}

/// Connects code to `sink` on `on` that takes every event it is given and keeps it. Dropping
/// the connection leaves the code connected.
pub fn connect<A>(on: &Database<A>, sink: &str) -> RecordingSink {
    connect_as(on, sink, None)
}
pub fn connect_as<A>(on: &Database<A>, sink: &str, principal: Option<Principal>) -> RecordingSink {
    let events = Arc::new(Mutex::new(Vec::new()));
    let into = events.clone();
    let connection = on.connect_sink(sink, principal, move |_, event, response| {
        into.lock().unwrap().push(event);
        response.success();
    });
    let connection = connection.expect("connect code that keeps its events");
    RecordingSink { events, connection }
}

/// The ids of the rows the kept events carry, in the order they came.
pub fn row_ids(kept: &Mutex<Vec<contextdb::SinkEvent>>) -> Vec<i64> {
    let kept = kept.lock().unwrap();
    let id = |event: &contextdb::SinkEvent| match event.values()["id"] {
        Value::Int64(id) => id,
        ref other => panic!("a row id, not {other:?}"),
    };
    kept.iter().map(id).collect()
}

/// The ids of the saved events, oldest first: the newest-first `SHOW EVENTS` rows reversed.
pub fn saved_events(on: &impl Run) -> Vec<EventId> {
    let rows = rows(on, "SHOW EVENTS LIMIT 1000000");
    rows.iter().rev().map(|row| listed_event_id(row)).collect()
}

/// Whether the store still keeps the saved event `id`, asked of the events' headers alone.
pub fn still_saved(on: &impl Run, id: EventId) -> bool {
    let (commit, index) = (id.commit().get(), id.index());
    let sql = format!("SHOW EVENTS WHERE commit = {commit} AND index = {index} LIMIT 1");
    !rows(on, &sql).is_empty()
}

/// The oldest and the newest saved event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SavedRange {
    pub oldest: EventId,
    pub newest: EventId,
}

/// The oldest and the newest event the store's commits saved.
pub fn saved_range(on: &impl Run) -> SavedRange {
    let saved = saved_events(on);
    let (Some(&oldest), Some(&newest)) = (saved.first(), saved.last()) else {
        panic!("the store saved no event")
    };
    SavedRange { oldest, newest }
}

/// A store format line as contextdb keeps it at the end of page 0 of `data`: its text, zeros to
/// byte 120, then the FNV-1a 64 of those 120 bytes, low byte first.
pub fn format_line(number: u32, release: &str) -> Vec<u8> {
    let text = format!("contextdb store format {number} marked by contextdb {release}");
    let mut line = text.into_bytes();
    line.resize(120, 0);
    let step = |hash: u64, byte: &u8| (hash ^ u64::from(*byte)).wrapping_mul(0x100_0000_01b3);
    let check = line.iter().fold(0xcbf2_9ce4_8422_2325, step);
    line.extend(check.to_le_bytes());
    line
}

/// Bytes 3840 to 4095 of a store's `data`: its two format lines.
pub fn format_lines(folder: &Path) -> Vec<u8> {
    let file = fs::File::open(folder.join("data")).expect("the store's data file");
    let mut lines = vec![0; 256];
    std::os::unix::fs::FileExt::read_exact_at(&file, &mut lines, 3840).unwrap();
    lines
}

/// Writes `line` as format line `at` (0 or 1) of a store's `data` and syncs it, as a release
/// that marks or raises the store does.
pub fn write_format_line(folder: &Path, at: u64, line: &[u8]) {
    let file = fs::OpenOptions::new().write(true).open(folder.join("data"));
    let file = file.expect("the store's data file");
    std::os::unix::fs::FileExt::write_all_at(&file, line, 3840 + 128 * at).unwrap();
    file.sync_data().unwrap();
}

/// A store format refusal, read by its meaning: it says each
/// of `says`, never calls the store corrupt and never suggests a reset.
pub fn assert_format_refusal(error: &Error, says: &[&str]) {
    let text = error.to_string();
    assert!(
        matches!(
            error,
            Error::StoreFormatNewer { .. } | Error::NotAStore { .. }
        ),
        "a format refusal, not {error:?}"
    );
    for part in says {
        assert!(text.contains(part), "the refusal says {part:?}: {text}");
    }
    let lower = text.to_lowercase();
    let damage = lower.contains("corrupt") || lower.contains("reset");
    assert!(!damage, "a format refusal never reads as damage: {text}");
}

/// The history of a table that keeps no old version of a row.
pub const NO_VERSIONS: &str = "HISTORY CURRENT ONLY SYNC CONFLICT KEEP LATEST";

/// Declares `t` with 400 rows, a page each. `history` says whether it keeps old versions too:
/// with [`NO_VERSIONS`] only a read keeps the pages of its deleted rows from use.
pub fn fill_pages(db: &Database, history: &str) {
    run(db, "SET STORAGE_COMPACTION MIN_INTERVAL 1 HOURS");
    run(
        db,
        &format!("CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT) {history}"),
    );
    let tx = db.transaction().unwrap();
    for id in 1..=400 {
        let row = params! { "id" => id, "body" => letters(id, 3000) };
        tx.execute("INSERT INTO t VALUES ($id, $body)", &row)
            .unwrap();
    }
    tx.commit().unwrap();
}

/// Deletes the rows of [`fill_pages`] and brings the store to its disk limit. One more row takes
/// the free pages left but those the commit of the limit takes for its setting and its two events.
/// The limit is the file's length and `spare_pages` more.
pub fn delete_to_the_limit(db: &Database, folder: &Path, spare_pages: u64) {
    run(db, "DELETE FROM t");
    let row = params! { "id" => 2, "body" => letters(2, 750) };
    db.execute("INSERT INTO t VALUES ($id, $body)", &row)
        .expect("the free pages left hold one row");
    db.set_disk_limit(data_file(folder) + spare_pages * 4096)
        .unwrap();
}

/// Brings a store to its disk limit while what `hold` returns keeps the old rows of `t`: it is a
/// read that began before they were deleted.
pub fn full_beside<T>(
    db: &Database,
    folder: &Path,
    spare_pages: u64,
    history: &str,
    hold: impl FnOnce() -> T,
) -> T {
    fill_pages(db, history);
    let held = hold();
    delete_to_the_limit(db, folder, spare_pages);
    held
}

/// [`full_beside`] a transaction, with no page to spare. While the transaction is open, a writer
/// starts at zero free pages, so its admission itself waits for maintenance, and a cycle can give
/// back nothing. A read of a session would be ended for the writer; a transaction of the writing
/// handle never is.
pub fn pinned_at_the_limit<'a>(db: &'a Database, folder: &Path) -> Transaction<'a> {
    full_beside(db, folder, 0, "", || db.transaction().unwrap())
}

/// A session held at one moment by [`full_beside`], in which it still reads the 400 rows.
pub fn full_beside_a_session(db: &Database, folder: &Path, spare_pages: u64) -> ReadSession {
    let session = full_beside(db, folder, spare_pages, NO_VERSIONS, || {
        let session = db.read_session(ReadLimits::default()).unwrap();
        session.into_one_moment().unwrap()
    });
    assert_eq!(
        int(&session, "SELECT COUNT(*) FROM t"),
        400,
        "the session keeps the rows deleted since its moment"
    );
    session
}

/// Asserts that a read was refused because a write took the space of the old rows it kept.
pub fn assert_ended_for_old_rows<T: fmt::Debug>(read: contextdb::Result<T>) {
    assert!(
        matches!(
            read,
            Err(Error::ReadEndedForWrite {
                held: contextdb::HeldByRead::OldRows
            })
        ),
        "the read says what took its rows, and gives no answer with rows missing: {read:?}"
    );
}

/// A store's storage door that refuses every growth of its file while the switch is on, as a disk
/// with no room left does.
pub fn full_disk(folder: &Path) -> (WrapStorage, Arc<AtomicBool>) {
    refusing_growth(folder, false)
}

/// [`full_disk`], whose switch goes off with the first growth it refuses.
pub fn disk_full_once(folder: &Path) -> (WrapStorage, Arc<AtomicBool>) {
    refusing_growth(folder, true)
}

fn refusing_growth(folder: &Path, once: bool) -> (WrapStorage, Arc<AtomicBool>) {
    let (full, file) = (Arc::new(AtomicBool::new(false)), folder.join("data"));
    let armed = full.clone();
    let door = failing_storage(move |call| match call {
        Call::Resize(len) if armed.load(SeqCst) && len > fs::metadata(&file)?.len() => {
            armed.store(!once, SeqCst);
            Err(std::io::ErrorKind::StorageFull.into())
        }
        _ => Ok(()),
    });
    (door, full)
}

/// The keys of a search's answer, in its order; each must be an INTEGER.
pub fn near_ids(answer: &[Near]) -> Vec<i64> {
    answer
        .iter()
        .map(|near| match near.key {
            Value::Int64(id) => id,
            ref other => panic!("the key {other:?} is not an INTEGER"),
        })
        .collect()
}

/// The Contexts with these numbers.
pub fn context_set(numbers: &[u128]) -> BTreeSet<ContextId> {
    numbers
        .iter()
        .map(|n| ContextId::new(context(*n)))
        .collect()
}

/// The scope labels with these names.
pub fn label_set(names: &[&str]) -> BTreeSet<ScopeLabel> {
    names.iter().map(|name| ScopeLabel::new(*name)).collect()
}

/// A handle narrowed to these scope labels.
pub fn with_labels<A>(db: &Database<A>, names: &[&str]) -> ScopedDatabase {
    db.scoped_with_constraints(None, Some(label_set(names)), None)
}

/// A handle that acts as this principal and declares nothing else.
pub fn named<A>(db: &Database<A>, principal: Principal) -> ScopedDatabase {
    db.scoped_with_constraints(None, None, Some(principal))
}

pub fn agent(name: &str) -> Principal {
    Principal::agent(name).expect("a named agent")
}

pub fn human(name: &str) -> Principal {
    Principal::human(name).expect("a named person")
}

/// The documented grant table.
pub const GRANTS: &str = "CREATE TABLE acl_grants (id UUID PRIMARY KEY, issuer TEXT, \
                          subject TEXT, acl_id UUID)";

/// Grants a principal one access-control id. `number` makes the grant row's own key.
pub fn grant(db: &Database, number: u128, kind: &str, name: &str, acl_id: Uuid) {
    let values = params! {
        "id" => Uuid::from_u128(0x0060_0000 + number), "kind" => kind, "name" => name,
        "acl" => acl_id,
    };
    let sql = "INSERT INTO acl_grants (id, issuer, subject, acl_id) \
               VALUES ($id, $kind, $name, $acl)";
    if let Err(error) = db.execute(sql, &values) {
        panic!("granting {acl_id} to {kind} {name} was refused: {error:?}");
    }
}
