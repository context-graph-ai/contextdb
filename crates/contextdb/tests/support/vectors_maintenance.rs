//! Shared by `behaviour/vectors/maintenance.rs` and `operation_counts/vectors/maintenance.rs` and `limits/vectors/maintenance.rs`.

use crate::support;
use crate::support::vecmaint;
use contextdb::{Database, DatabaseOpenOptions, JobName, QueryResult, Value};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use support::Run;

/// What one cycle reports: the vectors it sealed and the vectors still unindexed.
pub fn cycle(db: &Database) -> (u64, u64) {
    vecmaint::done_left(&support::cycle(db))
}

/// A storage door that counts each write and sync of the store in `writes`.
pub fn counting_writes(writes: &Arc<AtomicU64>) -> contextdb::WrapStorage {
    let writes = writes.clone();
    support::storage(move |call| {
        if matches!(call, support::Call::Write(..) | support::Call::Sync) {
            writes.fetch_add(1, Ordering::SeqCst);
        }
    })
}

/// Options whose clock reads the second held in `at`.
pub fn at_clock(at: &Arc<AtomicU64>) -> DatabaseOpenOptions {
    support::clock_options(Arc::new(support::At(at.clone())))
}

/// The vectors of the one partition of `docs` that are in no block yet.
pub fn waiting(db: &Database) -> i64 {
    support::whole(&support::the_partition(db), "unindexed_vectors")
}

/// A clock whose second is what `F` answers. `F` runs on the thread that asks for the time.
pub struct Asked<F>(pub F);

impl<F: Fn() -> u64 + Send + Sync + 'static> contextdb::Clock for Asked<F> {
    fn monotonic(&self) -> std::time::Duration {
        crate::support::elapsed(self)
    }

    fn now(&self) -> std::time::SystemTime {
        std::time::UNIX_EPOCH + std::time::Duration::from_secs((self.0)())
    }
}

/// Options whose clock stands at second 10, before the first poll interval is over, and panics
/// on every thread but the test's while `broken` holds.
pub fn breaking_clock(broken: &Arc<AtomicBool>) -> DatabaseOpenOptions {
    let (test, broken) = (std::thread::current().id(), broken.clone());
    support::clock_options(Arc::new(Asked(move || {
        let fails = std::thread::current().id() != test && broken.load(Ordering::SeqCst);
        assert!(!fails, "the clock fails");
        10
    })))
}

/// Creates the table `kept` of rows retained one second, with `rows` rows.
pub fn kept(db: &Database, rows: i64) {
    support::run(
        db,
        "CREATE TABLE kept (id INT PRIMARY KEY) RETAIN 1 SECONDS",
    );
    let values: Vec<String> = (1..=rows).map(|n| format!("({n})")).collect();
    support::run(
        db,
        &format!("INSERT INTO kept VALUES {}", values.join(", ")),
    );
}

/// What `maintenance_jobs` says of one job.
pub fn job(db: &Database, name: &JobName) -> contextdb::MaintenanceJob {
    let jobs = db.maintenance_jobs().expect("a handle that sees every job");
    let found = jobs.iter().find(|job| job.job == *name).cloned();
    found.unwrap_or_else(|| panic!("{name:?} is among the jobs"))
}

/// Asserts that the last failure of `job` names `cause`. It stays when the job runs again.
pub fn assert_told(job: &contextdb::MaintenanceJob, cause: &str) {
    let told = job.last_failure.as_deref().unwrap_or_default();
    assert!(
        told.contains(cause),
        "the job says why it failed ({cause}): {job:?}"
    );
}

/// The dimension, the vector and the statement of the searches in the next test.
pub const SEARCHED: usize = 16;

pub fn searched_for() -> Vec<f32> {
    support::vector(95_000, SEARCHED)
}

pub fn search_of_ten() -> String {
    support::nearest_sql("docs", "v", None, 10)
}

/// What one commit shows a reader as one line: the vectors still waiting to be sealed as
/// `SHOW VECTOR_INDEXES` gives them, the rows a search read, then each key with the bits of its
/// distance. Two readings of one commit give the same line.
pub fn told(progress: &support::Shown, result: &QueryResult) -> String {
    let pending = support::whole(progress, "unindexed_vectors");
    let rows: Vec<String> = support::found(result, "the search of ten")
        .iter()
        .map(|near| format!("{:?}:{:016x}", near.key, near.distance.to_bits()))
        .collect();
    let read = result.rows_examined();
    format!("{pending} | {read} | {}", rows.join(","))
}

/// The seal progress of `docs.v` that a door reads now.
pub fn seal_progress(on: &impl Run) -> support::Shown {
    let mut shown = support::shown(on, "SHOW VECTOR_INDEXES");
    assert_eq!(shown.len(), 1, "docs.v is the store's one vector column");
    shown.remove(0)
}

/// Opens the store for reading and searches once. At storage read number `pause_at` of that
/// search it announces `reading` and waits for a line; `pause_at` 0 never stops. Then it
/// announces the answer's line and `reads <n>`, the storage reads the search made. Then it
/// searches once more and announces that answer's line.
pub fn stopped(role: &support::Role) {
    let (reader, searching, reads) = support::reader_pausing(role);
    let (sql, query) = (search_of_ten(), searched_for());

    // The writer makes no commit until this reader is stopped inside its search, and none
    // after the parent lets it go, so each search and the progress read before it are of one
    // commit.
    let sealing = seal_progress(&reader);
    searching.store(true, Ordering::SeqCst);
    let result = support::search(&reader, &sql, &query).expect("a reader's search is not refused");
    searching.store(false, Ordering::SeqCst);
    support::say(told(&sealing, &result));
    support::say(format!("reads {}", reads.load(Ordering::SeqCst)));
    let sealing = seal_progress(&reader);
    let next = support::search(&reader, &sql, &query).expect("the reader's next search");
    support::say(told(&sealing, &next));
}

/// The dimension of the tests of an IVF, and the clause under which a partition of 2,000
/// rows is cut into groups.
pub const GROUPED: usize = 16;

pub fn gathered(n: i64) -> Vec<f32> {
    support::gathered(n, GROUPED)
}

/// A partition's `maintenance_state` and `maintenance_reason`.
pub fn state_of(partition: &support::Shown) -> (String, String) {
    (
        support::word(partition, "maintenance_state"),
        support::word(partition, "maintenance_reason"),
    )
}

/// A partition's `lists`: the groups of the IVF in force, `None` with none.
pub fn lists_of(partition: &support::Shown) -> Option<i64> {
    match support::field(partition, "lists") {
        Value::Null => None,
        _ => Some(support::whole(partition, "lists")),
    }
}

/// The state and reason, and the groups, of the one partition of `docs`.
pub fn state(db: &Database) -> (String, String) {
    state_of(&support::the_partition(db))
}

/// What a build reports of itself in a partition's row: the slots it reads, has packed and
/// has left.
pub fn progress(partition: &support::Shown) -> [i64; 3] {
    ["total", "done", "remaining"]
        .map(|part| support::whole(partition, &format!("maintenance_vectors_{part}")))
}

/// A vector of which a block has room for 491.
pub const WIDE: usize = 512;

/// `docs` with `rows` waiting vectors of `dimension` numbers, whose first index has just become
/// due. Under COMPACTION NONE it is the only one there will ever be.
pub fn due(db: &Database, dimension: usize, rows: i64) {
    let clauses = format!("INDEXING_THRESHOLD {rows} COMPACTION NONE");
    support::declare_docs(db, dimension, &clauses);
    support::run(db, "SET UNINDEXED_VECTOR_LIMIT 5000");
    support::load_docs(db, 1..=rows, "a", |n| support::gathered(n, dimension));
    assert_eq!(waiting(db), rows, "the limit is 5,000");
}
