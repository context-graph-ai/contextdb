//! A second writer waits once for the store: until the writer that holds it lets go, or until
//! the caller's own deadline or cancel ends the wait. Nothing else ends it, a refused open
//! names what it waited on, and no caller needs to try the open again.

mod support;

use std::ops::RangeInclusive;
use std::path::Path;
#[cfg(target_os = "linux")]
use std::sync::Barrier;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
#[cfg(target_os = "linux")]
use std::thread::ScopedJoinHandle;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[cfg(target_os = "linux")]
use contextdb::Create;
use contextdb::{Clock, Database, DatabaseOpenOptions, Error, ReadSession, WrapStorage};

use support::Child;

/// The second at which the clocks of this file start.
fn second(n: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(1_700_000_000 + n)
}

/// Run by the clock while the open waits.
type Then = Box<dyn FnOnce() + Send>;

/// (case, deadline, cancel, run once the store refused the open, the readings of the clock the
/// refusal may come at, cancelled)
type Case = (
    &'static str,
    Option<SystemTime>,
    Option<Arc<AtomicBool>>,
    Then,
    RangeInclusive<u64>,
    bool,
);

/// A clock whose n-th reading is [`second`]`(n)`. A waiting open reads its clock for the
/// deadline after each try that found the store held, so a clock read twice has seen the store
/// refuse the open at least once: at its second reading this one runs `then`, once.
struct Ticking {
    reads: AtomicU64,
    then: Mutex<Option<Then>>,
}

impl Clock for Ticking {
    fn now(&self) -> SystemTime {
        let n = self.reads.fetch_add(1, Ordering::SeqCst) + 1;
        if n == 2 {
            let then = lock(&self.then).take();
            if let Some(then) = then {
                then();
            }
        }
        second(n)
    }
}

/// Opens the store with this deadline and cancel on a [`Ticking`] clock. Gives the outcome and
/// how many times the open read the clock.
fn open_waiting(
    folder: &Path,
    deadline: Option<SystemTime>,
    cancel: Option<Arc<AtomicBool>>,
    then: Then,
) -> (contextdb::Result<Database>, u64) {
    let clock = Arc::new(Ticking {
        reads: AtomicU64::new(0),
        then: Mutex::new(Some(then)),
    });
    let mut options = support::clock_options(clock.clone());
    options.deadline = deadline;
    options.cancel = cancel;
    let outcome = support::open_with(folder, options);
    (outcome, clock.reads.load(Ordering::SeqCst))
}

/// A refused open as its kind and its sentence.
fn said(outcome: contextdb::Result<Database>) -> String {
    match outcome {
        Ok(db) => {
            support::close(db);
            "opened".to_owned()
        }
        Err(e) => format!("{e:?}: {e}"),
    }
}

/// What three opens of `folder` from inside an open of it answer: with nothing to wait with,
/// with a deadline, and with only a cancel that is never set. None is asked after one answers
/// apart from the first, as an open that waits on its own outer open with only that cancel
/// would wait for ever.
fn reentries(folder: &Path) -> Vec<String> {
    let never = Some(Arc::new(AtomicBool::new(false)));
    let mut answers: Vec<String> = Vec::new();
    for (deadline, cancel) in [(None, None), (Some(second(5)), None), (None, never)] {
        if answers
            .first()
            .is_some_and(|first| answers.last() != Some(first))
        {
            break;
        }
        answers.push(said(
            open_waiting(folder, deadline, cancel, Box::new(|| {})).0,
        ));
    }
    answers
}

/// A host whose `on_open` opens its own store again, keeping what [`reentries`] answered.
struct Reentering {
    folder: std::path::PathBuf,
    said: Mutex<Vec<String>>,
}

impl contextdb::DatabasePlugin for Reentering {
    fn on_open(&self) -> contextdb::Result<()> {
        *lock(&self.said) = reentries(&self.folder);
        Ok(())
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Tells the holder `word` and waits for its `answer`.
fn ask(holder: &Mutex<Child>, word: &str, answer: &str) {
    let mut holder = lock(holder);
    holder.tell(word);
    holder.expect(answer);
}

#[test]
fn a_cancelled_open_says_the_store_was_held_by_a_writer_or_by_readers() {
    let folder = support::folder("cancelled-holder");
    support::close(support::open(&folder));
    let file = std::fs::File::open(folder.join("lock")).unwrap();
    for holder in ["writer", "reader"] {
        match holder {
            "writer" => file.lock().unwrap(),
            _ => file.lock_shared().unwrap(),
        }
        let cancel = Arc::new(AtomicBool::new(false));
        let set = cancel.clone();
        let then = Box::new(move || set.store(true, Ordering::SeqCst));
        let (outcome, _) = open_waiting(&folder, Some(second(5)), Some(cancel), then);
        file.unlock().unwrap();
        let error = outcome.err().expect("a cancelled open");
        assert!(
            matches!(&error, Error::OpenCancelled { path } if path == &folder),
            "{holder}: {error:?}"
        );
        assert_eq!(
            error.to_string(),
            format!(
                "the open was cancelled while the store at {} was held, by a writer or by readers",
                folder.display()
            ),
            "{holder}"
        );
    }
}

#[test]
fn an_open_stopped_by_readers_after_dropping_a_damaged_commit_reports_the_loss() {
    let dir = support::folder("readers-past-damage");
    let live = support::open(&dir.join("live"));
    support::declare(&live);
    support::insert(&live, 1..=5);
    for cancelled in [false, true] {
        let store = dir.join(if cancelled { "cancelled" } else { "deadline" });
        support::damage::left_damaged(&dir.join("live"), &store);
        std::fs::create_dir(store.join("readers")).unwrap();
        let gate = std::fs::File::open(store.join("readers")).unwrap();
        let cancel = Arc::new(AtomicBool::new(false));
        let set = cancel.clone();
        let first = AtomicBool::new(true);
        let mut options = DatabaseOpenOptions::default();
        options.deadline = Some(UNIX_EPOCH);
        options.cancel = Some(cancel);
        // Take the readers gate after admission, while the open reads the damaged file.
        options.storage = Some(support::storage(move |call| {
            if matches!(call, support::Call::Read(..)) && first.swap(false, Ordering::SeqCst) {
                gate.lock_shared().unwrap();
                set.store(cancelled, Ordering::SeqCst);
            }
        }));
        let error = support::open_with(&store, options)
            .err()
            .expect("the gate is held");
        let Error::OpenedPastDamage { path, error } = error else {
            panic!("the dropped commit was not reported: {error:?}");
        };
        assert_eq!(path, store);
        match *error {
            Error::OpenCancelled { path } if cancelled => assert_eq!(path, store),
            Error::HeldByReaders { path } if !cancelled => assert_eq!(path, store),
            other => panic!("wrong cause for cancelled={cancelled}: {other:?}"),
        }
    }
    support::close(live);
}

#[test]
fn a_second_writer_waits_once_until_the_first_closes_or_the_callers_deadline_or_cancel() {
    const TEST: &str =
        "a_second_writer_waits_once_until_the_first_closes_or_the_callers_deadline_or_cancel";
    if let Some(role) = support::role() {
        if role.name == "lock-io" {
            let deadline = (role.number("deadline") != 0).then(|| second(5));
            let (result, _) = open_waiting(&role.folder, deadline, None, Box::new(|| {}));
            assert!(matches!(result, Err(Error::StoreIo { path, .. }) if path == role.folder));
            support::say("refused");
            return;
        }
        if let Some(how) = role.name.strip_prefix("gate-") {
            // The gate held whole as a writer does, or shared as readers do, or left at the deadline.
            let gate = Arc::new(std::fs::File::open(role.folder.join("readers")).unwrap());
            let (held, leaves) = (gate.clone(), how == "leaves");
            match how {
                "cancelled" | "writer" => gate.lock().unwrap(),
                _ => gate.lock_shared().unwrap(),
            }
            let cancel = Some(Arc::new(AtomicBool::new(how == "cancelled")));
            let then: Then = Box::new(move || drop(leaves.then(|| held.unlock())));
            let (answer, _) = open_waiting(&role.folder, Some(second(2)), cancel, then);
            let said = answer.map(support::close);
            let said = said.map_err(|e| format!("{e:?}: {e}"));
            support::say(format!("{said:?}"));
            return;
        }
        return holder(role);
    }
    let folder = support::folder("second-writer");
    // Each refusal is its typed holder and the store's path, and says this sentence of them; no
    // refusal names a process, as nothing the store has proves which one holds its lock.
    let (p, at) = (|| folder.clone(), folder.display());
    let (w, r) = (
        Error::DatabaseLocked { path: p() },
        Error::HeldByReaders { path: p() },
    );
    let c = Error::OpenCancelled { path: p() };
    let writer = format!(
        "{w:?}: a writer holds the store at {at}; wait for it to close, or open a read session beside it as a user who may write in the store's folder"
    );
    let readers = format!(
        "{r:?}: readers hold the store at {at}; retry in a moment, or once the readers have closed"
    );
    let stopped = format!(
        "{c:?}: the open was cancelled while the store at {at} was held, by a writer or by readers"
    );
    let db = support::open(&folder);
    support::declare(&db);
    let here = Error::DatabaseOpenInThisProcess { path: p() };
    let here = format!("{here:?}: {here}");
    // A store this process already writes is refused to a second open at once, unless that
    // open gives a deadline or cancel to wait with; `clone()` is the second handle.
    let held_here = [
        ("no deadline and no cancel", None, None, &here, 0..=0),
        (
            "a deadline already due",
            Some(second(0)),
            None,
            &writer,
            1..=1,
        ),
        ("a cancel already set", None, Some(true), &stopped, 0..=0),
        (
            "a deadline that passes",
            Some(second(5)),
            None,
            &writer,
            5..=5,
        ),
    ];
    for (case, deadline, cancel, wanted, readings) in held_here {
        let cancel = cancel.map(|set| Arc::new(AtomicBool::new(set)));
        let (outcome, reads) = open_waiting(&folder, deadline, cancel, Box::new(|| {}));
        assert_eq!(
            said(outcome),
            *wanted,
            "{case}: a second open of a store this process writes"
        );
        assert!(
            readings.contains(&reads),
            "{case}: the open read its clock {reads} times, not {readings:?}: a wait on a \
             holder in this process reads its clock as a wait on another process's does"
        );
    }
    support::close(db);
    let db = support::open(&folder);
    support::close(db);
    // The readers gate held here as readers hold it: the writer lock is taken first, and the
    // open is refused after it, as held by readers. That refusal leaves no entry behind, so an
    // open with no deadline right after it opens.
    let gate = std::fs::File::open(folder.join("readers")).unwrap();
    gate.lock_shared().unwrap();
    let (outcome, _) = open_waiting(&folder, Some(second(2)), None, Box::new(|| {}));
    assert_eq!(said(outcome), readers, "the gate is held by readers here");
    gate.unlock().unwrap();
    support::close(support::open(&folder));
    // An open that holds the writer lock and waits on the readers gate is the holder here from
    // the moment it took the lock: host code its wait runs (here its clock) opening the store
    // again is refused at once as this process's, whatever it gave to wait with, and the outer
    // open then opens.
    gate.lock_shared().unwrap();
    let nested = Arc::new(Mutex::new(Vec::new()));
    let (inside, gate) = (nested.clone(), Arc::new(gate));
    let (released, reentered) = (gate.clone(), folder.clone());
    let (outcome, _) = open_waiting(
        &folder,
        Some(second(1_000_000)),
        None,
        Box::new(move || {
            *lock(&inside) = reentries(&reentered);
            released.unlock().unwrap();
        }),
    );
    support::close(outcome.expect("the outer open opens once the gate is let go"));
    assert_eq!(
        *lock(&nested),
        [&*here, &here, &here],
        "an open from inside this process's own open, during its readers-gate wait"
    );
    // The same from the host's `on_open`, run on the opening thread after the locks. Once the
    // open has returned, a later open on this thread is refused as any other here is: at once
    // with nothing to wait with, and by its deadline with one.
    let plugin = Arc::new(Reentering {
        folder: folder.clone(),
        said: Mutex::new(Vec::new()),
    });
    let mut options = DatabaseOpenOptions::default();
    options.plugin = Some(plugin.clone());
    let db = support::open_with(&folder, options).expect("the outer open opens");
    assert_eq!(
        *lock(&plugin.said),
        [&*here, &here, &here],
        "an open from the host's on_open, inside this process's own open"
    );
    let (outcome, _) = open_waiting(&folder, None, None, Box::new(|| {}));
    assert_eq!(
        said(outcome),
        here,
        "an open after the outer one has returned"
    );
    let (outcome, _) = open_waiting(&folder, Some(second(0)), None, Box::new(|| {}));
    assert_eq!(
        said(outcome),
        writer,
        "an open with a due deadline after the outer one has returned waits by that deadline, \
         as any second open here does"
    );
    support::close(db);
    let holder = Arc::new(Mutex::new(Child::start(TEST, "holder", &folder)));
    lock(&holder).expect("holding");

    let options = DatabaseOpenOptions::default();
    assert!(
        options.deadline.is_none() && options.cancel.is_none(),
        "an open that names no deadline and no cancel waits until the store is free"
    );

    // Only the caller's deadline or cancel ends a wait while the holder keeps the store. The
    // refusal names what was waited on, a deadline's as the store held and a cancel's as
    // cancelled; the holder commits after each, so a refused open took nothing from it.
    let cancel_now = Arc::new(AtomicBool::new(false));
    let set = cancel_now.clone();
    let cases: [Case; 4] = [
        (
            "an open past its deadline is refused at once",
            Some(second(0)),
            None,
            Box::new(|| {}),
            0..=1,
            false,
        ),
        (
            "a deadline that passes while the holder keeps the store",
            Some(second(5)),
            None,
            Box::new(|| {}),
            5..=u64::MAX,
            false,
        ),
        (
            "an open cancelled before it began says cancelled",
            None,
            Some(Arc::new(AtomicBool::new(true))),
            Box::new(|| {}),
            0..=u64::MAX,
            true,
        ),
        (
            "an open cancelled while it waits says cancelled",
            Some(second(1_000_000)),
            Some(cancel_now),
            Box::new(move || set.store(true, Ordering::SeqCst)),
            2..=u64::MAX,
            true,
        ),
    ];
    for (case, deadline, cancel, then, readings, cancelled) in cases {
        let (outcome, reads) = open_waiting(&folder, deadline, cancel, then);
        let Err(refusal) = outcome else {
            panic!("{case}: a second writer was let in beside the first");
        };
        let said = format!("{refusal:?}: {refusal}");
        let wanted = if cancelled { &stopped } else { &writer };
        assert_eq!(&said, wanted, "{case}: a holder, never a process");
        assert!(
            readings.contains(&reads),
            "{case}: the open ended at the clock's reading {reads}, not in {readings:?}: at once \
             is one reading, and a wait ends no earlier than what ends it"
        );
        ask(&holder, "commit", "committed");
    }

    // An open waiting behind another process's writer does not hold the store here: host code
    // its wait runs (here its clock) opening the store again is told a writer holds it, at once
    // whatever it gave to wait with, and is not refused as this process's own, nor kept
    // waiting on its own outer open.
    let nested = Arc::new(Mutex::new(Vec::new()));
    let (inside, reentered) = (nested.clone(), folder.clone());
    let then: Then = Box::new(move || *lock(&inside) = reentries(&reentered));
    let (outcome, _) = open_waiting(&folder, Some(second(5)), None, then);
    assert_eq!(
        said(outcome),
        writer,
        "the outer open waited past its deadline"
    );
    assert_eq!(
        *lock(&nested),
        [&*writer, &writer, &writer],
        "an open from inside this process's own wait behind another process's writer"
    );

    // A writer that waits opens in its one call once the holder lets go. The holder is told to
    // close only from inside the wait, after the store has refused the open once.
    let release = holder.clone();
    let (outcome, _) = open_waiting(
        &folder,
        Some(second(1_000_000)),
        None,
        Box::new(move || ask(&release, "close", "closed")),
    );
    let db = outcome.expect("the waiting writer opens when the first closes");
    support::assert_rows_are(&db, 1..=4);
    support::insert(&db, 5..=5);
    support::close(db);
    lock(&holder).end();
    for (role, wanted) in [
        ("cancelled", Err(&stopped)),
        ("writer", Err(&writer)),
        ("readers", Err(&readers)),
        ("leaves", Ok(())),
    ] {
        let mut child = Child::start(TEST, &format!("gate-{role}"), &folder);
        child.expect(&format!("{wanted:?}"));
        child.end();
    }
    #[cfg(target_os = "linux")]
    for deadline in [0, 1] {
        let role = format!("lock-io deadline={deadline}");
        let mut child = Child::start(TEST, &role, &folder);
        child.expect("refused");
        child.end();
        let trace = std::fs::read_to_string(folder.join(format!("{role}.trace"))).unwrap();
        assert!(
            trace.contains("ENOLCK")
                && trace.contains("INJECTED")
                && trace.contains(if deadline == 0 { "LOCK_EX" } else { "LOCK_NB" })
        );
        support::close(support::open(&folder));
    }
}

#[test]
fn a_reader_opens_at_once_while_a_second_writer_waits_for_the_store() {
    const TEST: &str = "a_reader_opens_at_once_while_a_second_writer_waits_for_the_store";
    if let Some(role) = support::role() {
        return match role.name.as_str() {
            "gate" => {
                let gate = std::fs::File::open(role.folder.join("readers")).unwrap();
                gate.lock_shared().unwrap();
                support::say("held");
                assert_eq!(support::hear().as_deref(), Some("release"));
                gate.unlock().unwrap();
            }
            "waiter" => waiter(role),
            "reader" => reader(role),
            _ => holder(role),
        };
    }
    let folder = support::folder("reader-beside-a-waiting-writer");
    let db = support::open(&folder);
    support::declare(&db);
    support::close(db);
    let mut holder = Child::start(TEST, "holder", &folder);
    holder.expect("holding");
    holder.ask("commit", "committed");

    // A second writer waiting for the store holds no reader back: a reader started in a third
    // process after the wait began opens and reads what the holder committed.
    let mut waiter = Child::start(TEST, "waiter", &folder);
    waiter.expect("waiting");
    let mut reader = Child::start(TEST, "reader", &folder);
    reader.expect("read");
    let mut second_reader = Child::start(TEST, "reader", &folder);
    second_reader.expect("read");
    reader.end();
    second_reader.end();

    holder.ask("close", "closed");
    waiter.expect("opened");
    waiter.end();
    holder.end();
    #[cfg(target_os = "linux")]
    {
        // A gate released before the open is no wait at all.
        let mut early = Child::start(TEST, "gate", &folder);
        early.expect("held");
        early.tell("release");
        early.end();
        let mut quick = Child::start(TEST, "holder", &folder);
        quick.expect("holding");
        quick.ask("close", "closed");
        quick.end();
        let mut gates = [(); 2].map(|()| Child::start(TEST, "gate", &folder));
        gates.iter_mut().for_each(|gate| gate.expect("held"));
        let mut writer = Child::start(TEST, "holder", &folder);
        writer.blocked_on(&folder.join("readers"));
        let mut reader = Child::start(TEST, "reader", &folder);
        reader.blocked_on(&folder.join("writer"));
        let [mut first, mut last] = gates;
        first.tell("release");
        first.end();
        writer.blocked_on(&folder.join("readers"));
        last.tell("release");
        last.end();
        writer.expect("holding");
        reader.expect("read");
        reader.end();
        writer.ask("close", "closed");
        writer.end();
    }
}

/// Holds the store for writing, commits the next row when told to, and closes the store when
/// told to.
fn holder(role: support::Role) {
    let mut db = Some(support::open(&role.folder));
    support::say("holding");
    let mut next = 1;
    while let Some(word) = support::hear() {
        match word.as_str() {
            "commit" => {
                support::insert(db.as_ref().expect("open"), next..=next);
                next += 1;
                support::say("committed");
            }
            "close" => {
                support::close(db.take().expect("open"));
                support::say("closed");
            }
            other => panic!("the holder was told {other:?}"),
        }
    }
}

/// Opens the store for reading, reads the one row the holder committed, and says so.
fn reader(role: support::Role) {
    let session = support::open_reader(&role.folder, None);
    support::assert_rows_are(&session, 1..=1);
    support::say("read");
    support::hear();
}

/// Opens the store for writing and waits for it, saying so once the store has refused it.
fn waiter(role: support::Role) {
    let say = Box::new(|| support::say("waiting"));
    let (outcome, _) = open_waiting(&role.folder, Some(second(1_000_000)), None, say);
    let db = outcome.expect("the waiting writer opens when the holder closes");
    support::say("opened");
    support::hear();
    support::close(db);
}

/// A copy of the descriptor this process holds a store's `lock` file open with: the same open
/// file, as every child process has it that is started while the store is open, until the
/// child replaces itself with its program. The descriptor is found among those the operating
/// system lists for this process, which is how Linux lists them.
#[cfg(target_os = "linux")]
fn copy_of_the_lock(folder: &std::path::Path) -> std::os::fd::OwnedFd {
    use std::fs;
    use std::os::fd::{BorrowedFd, RawFd};

    let lock = fs::canonicalize(folder.join("lock")).expect("the store's lock file");
    let mut found: Vec<RawFd> = Vec::new();
    for entry in fs::read_dir("/proc/self/fd").expect("the descriptors of this process") {
        let entry = entry.expect("a descriptor of this process");
        // Other tests open and close files meanwhile: a descriptor that has gone is not it.
        if fs::read_link(entry.path()).is_ok_and(|open| open == lock) {
            let number = entry.file_name().to_string_lossy().parse();
            found.push(number.expect("a descriptor is a number"));
        }
    }
    let [descriptor] = found.as_slice() else {
        panic!(
            "{} descriptors of this process are of {lock:?}, not one",
            found.len()
        );
    };
    // SAFETY: the caller has the store open, and the store keeps this descriptor open until
    // it is closed; the copy made here is a descriptor of its own.
    let held = unsafe { BorrowedFd::borrow_raw(*descriptor) };
    held.try_clone_to_owned()
        .expect("copy the descriptor of the lock")
}

/// A program that starts another process from one thread while another thread closes a store
/// and opens it again meets this for an instant: the child, until it has replaced itself with
/// its program, holds a copy of every file its parent had open, the store's lock among them.
/// Here a child is handed that copy to keep, so that the instant lasts.
#[cfg(target_os = "linux")]
#[test]
fn a_store_closed_here_opens_again_while_a_child_process_holds_a_copy_of_its_lock() {
    if support::role().is_some() {
        // The child opens nothing. It has the copy it was started with, and waits.
        support::say("holding");
        support::hear();
        return;
    }
    let folder = support::folder("lock-copied-to-a-child");
    let db = support::open(&folder);
    support::declare(&db);
    support::insert(&db, 1..=3);
    let mut heir = support::Child::start_holding(
        "a_store_closed_here_opens_again_while_a_child_process_holds_a_copy_of_its_lock",
        "heir",
        &folder,
        copy_of_the_lock(&folder),
    );
    heir.expect("holding");

    // Closing lets go of the store, so that the next writer can open it. No handle in this
    // process holds it now, and no other process ever opened it: the next open gets it. Its
    // deadline has already passed, so an open that found the store held is refused, not kept
    // waiting on a child that never lets go.
    support::close(db);
    let mut options = DatabaseOpenOptions::default();
    options.deadline = Some(UNIX_EPOCH);
    match support::open_with(&folder, options) {
        Ok(db) => {
            support::assert_rows_are(&db, 1..=3);
            support::insert(&db, 4..=4);
            support::close(db);
        }
        Err(Error::DatabaseLocked { .. }) => panic!(
            "the store this process closed was refused to it as held by a writer; this process \
             is {}, and the child that has a copy of the lock is {}",
            std::process::id(),
            heir.id()
        ),
        Err(other) => panic!("the store this process closed did not open again: {other:?}"),
    }
    heir.end();
    support::assert_rows_are(&support::open(&folder), 1..=4);
}

#[test]
fn a_second_open_in_the_same_process_past_its_deadline_names_a_writer_and_the_store() {
    let folder = support::folder("locked-same-process");
    let db = support::open(&folder);
    let mut options = DatabaseOpenOptions::default();
    options.deadline = Some(UNIX_EPOCH);
    let Err(refusal) = support::open_with(&folder, options) else {
        panic!("a store held in this process opened again");
    };
    let (path, at) = (folder.clone(), folder.display());
    let w = Error::DatabaseLocked { path };
    let said = format!(
        "{w:?}: a writer holds the store at {at}; wait for it to close, or open a read session beside it as a user who may write in the store's folder"
    );
    assert_eq!(format!("{refusal:?}: {refusal}"), said, "no process");
    support::close(db);
    support::close(support::open(&folder));
}

// ---- read sessions and a writer's open ----

/// A storage door that stops the open it is given to at its first read of the store, inside the
/// storage library's open, until the test lets it go: `stopped` is met once the open stands
/// there, and `go` lets it on.
#[cfg(target_os = "linux")]
fn stopping_at_first_read() -> (WrapStorage, Arc<Barrier>, Arc<Barrier>) {
    let (stopped, go) = (Arc::new(Barrier::new(2)), Arc::new(Barrier::new(2)));
    let first = AtomicBool::new(true);
    let door = support::storage({
        let (stopped, go) = (stopped.clone(), go.clone());
        move |call| {
            if matches!(call, support::Call::Read(..)) && first.swap(false, Ordering::SeqCst) {
                stopped.wait();
                go.wait();
            }
        }
    });
    (door, stopped, go)
}

/// Whether a thread of this process came to wait for a lock on one of the store's `files`
/// before `other` ended: false when `other` went on without being held back. Nothing bounds the
/// look but the runner's own limit.
#[cfg(target_os = "linux")]
fn held_back<T>(folder: &Path, files: &[&str], other: &ScopedJoinHandle<'_, T>) -> bool {
    let me = std::process::id();
    loop {
        if files
            .iter()
            .any(|file| support::blocked_on(me, &folder.join(file)))
        {
            return true;
        }
        if other.is_finished() {
            return false;
        }
        std::thread::yield_now();
    }
}

/// Makes a store whose writer, in another process, committed rows 1 to `rows` one commit each
/// and was killed: a store stopped uncleanly, which the next writer's open recovers.
#[cfg(target_os = "linux")]
fn killed_after(test: &str, folder: &Path, rows: usize) {
    let db = support::open(folder);
    support::declare(&db);
    support::close(db);
    let mut holder = Child::start(test, "holder", folder);
    holder.expect("holding");
    for _ in 0..rows {
        holder.ask("commit", "committed");
    }
    holder.kill();
}

/// The ids of table `t` a read session opened on `folder` with these options is served, or why
/// the session was refused.
fn served(folder: &Path, options: contextdb::ReadSessionOptions) -> Result<Vec<i64>, String> {
    let session = ReadSession::open_with_options(folder, options).map_err(|e| format!("{e:?}"))?;
    Ok(support::ids(&session, "SELECT id FROM t ORDER BY id"))
}

/// A read session opened on one thread while another thread of this process opens the store for
/// writing, recovering it after its last writer was killed, waits until that open has returned
/// and is then served the rows the writer opened on: it never reads the store while the writer
/// recovers it. That holds for a thread of the writer's own process as for another process.
#[cfg(target_os = "linux")]
#[test]
fn a_read_session_waits_for_another_threads_writer_to_finish_its_open_and_is_served_its_rows() {
    const TEST: &str =
        "a_read_session_waits_for_another_threads_writer_to_finish_its_open_and_is_served_its_rows";
    if let Some(role) = support::role() {
        return holder(role);
    }
    let folder = support::folder("session-beside-an-opening-writer");
    killed_after(TEST, &folder, 3);
    let (door, stopped, go) = stopping_at_first_read();
    let (waited, opened, read) = std::thread::scope(|scope| {
        let opening = scope.spawn(|| {
            let mut options = DatabaseOpenOptions::default();
            options.storage = Some(door);
            support::open_with(&folder, options)
        });
        stopped.wait();
        let reading = scope.spawn(|| served(&folder, support::reader_options(None)));
        let waited = held_back(&folder, &["writer", "lock", "data", "readers"], &reading);
        go.wait();
        (waited, opening.join().unwrap(), reading.join().unwrap())
    });
    let db = opened.expect("the writer opens");
    support::assert_rows_are(&db, 1..=3);
    assert!(
        waited,
        "a read session opened while another thread's writer recovered the store went on without \
         waiting for that open, and was given {read:?}"
    );
    assert_eq!(
        read,
        Ok(vec![1, 2, 3]),
        "the session is served the rows of every commit the killed writer returned, as the \
         writer is"
    );
    support::close(db);
}

/// A read session opened from inside this process's own writer open, on its opening thread (here
/// from the host's storage wrapper), is refused at once as this process's, as a second writer
/// open there is: it is neither served beside a store whose open has not returned nor kept
/// waiting on the open it runs inside.
#[test]
fn a_read_session_opened_inside_this_threads_writer_open_is_refused_as_this_process() {
    let folder = support::folder("session-inside-a-writer-open");
    let db = support::open(&folder);
    support::declare(&db);
    support::close(db);
    let said = Arc::new(Mutex::new(Vec::new()));
    let plain = support::storage(|_| {});
    let door: WrapStorage = Arc::new({
        let (said, folder) = (said.clone(), folder.clone());
        move |file| {
            let answer = served(&folder, support::reader_options(None));
            lock(&said).push(answer);
            plain(file)
        }
    });
    let mut options = DatabaseOpenOptions::default();
    options.storage = Some(door);
    support::close(support::open_with(&folder, options).expect("the writer opens"));
    let here = Error::DatabaseOpenInThisProcess { path: folder };
    assert_eq!(
        *lock(&said),
        [Err(format!("{here:?}"))],
        "a read session from inside this thread's own writer open"
    );
}

/// A writer started while a read session is inside its open of a store stopped uncleanly, with
/// no writer since, waits for that open to return and then opens: the session never has it
/// refused. Each is given the rows of every commit the killed writer returned.
#[cfg(target_os = "linux")]
#[test]
fn a_writer_started_while_a_read_session_opens_alone_waits_for_it_and_opens() {
    const TEST: &str = "a_writer_started_while_a_read_session_opens_alone_waits_for_it_and_opens";
    if let Some(role) = support::role() {
        return holder(role);
    }
    let folder = support::folder("writer-behind-an-opening-session");
    killed_after(TEST, &folder, 3);
    let (door, stopped, go) = stopping_at_first_read();
    let (waited, read, opened) = std::thread::scope(|scope| {
        let reading = scope.spawn(|| {
            let mut options = support::reader_options(None);
            options.storage = Some(door);
            served(&folder, options)
        });
        stopped.wait();
        let opening = scope.spawn(|| support::open_with(&folder, DatabaseOpenOptions::default()));
        let waited = held_back(&folder, &["lock", "writer", "readers", "data"], &opening);
        go.wait();
        (waited, reading.join().unwrap(), opening.join().unwrap())
    });
    let db = match opened {
        Ok(db) => db,
        Err(error) => panic!("the writer behind a read session's open was refused: {error:?}"),
    };
    assert!(
        waited,
        "a writer started while a read session opened alone went on without waiting for it"
    );
    assert_eq!(
        read,
        Ok(vec![1, 2, 3]),
        "the session alone is served every commit the killed writer returned"
    );
    support::assert_rows_are(&db, 1..=3);
    support::insert(&db, 4..=4);
    support::close(db);
}

/// A writer's clock that, the first time it is read while the writer holds its admission mark,
/// starts a read session in another process and returns once that session, its data file
/// already open, waits for the mark.
#[cfg(target_os = "linux")]
struct Starting {
    test: &'static str,
    folder: std::path::PathBuf,
    session: Mutex<Option<Child>>,
}

#[cfg(target_os = "linux")]
impl Clock for Starting {
    fn monotonic(&self) -> std::time::Duration {
        crate::support::elapsed(self)
    }

    fn now(&self) -> SystemTime {
        let mut session = lock(&self.session);
        let mark = std::fs::File::open(self.folder.join("writer")).unwrap();
        let held = match mark.try_lock() {
            Ok(()) => {
                mark.unlock().unwrap();
                false
            }
            Err(std::fs::TryLockError::WouldBlock) => true,
            Err(std::fs::TryLockError::Error(e)) => panic!("the writer's mark: {e}"),
        };
        if session.is_none() && held {
            let mut child = Child::start(self.test, "session", &self.folder);
            child.blocked_on(&self.folder.join("writer"));
            *session = Some(child);
        }
        second(0)
    }
}

/// A read session that opens while a writer makes a fresh store over an old one ends: it is
/// served the new store, or told there is no store, and never goes round for ever. It never
/// reads the old store's file, which the fresh store has taken the place of: its rows are gone
/// for every later open. It is let into its open while the writer holds the store and before
/// the old file is replaced; how long the test waits for its answer bounds only a failure.
#[cfg(target_os = "linux")]
#[test]
fn a_read_session_opening_while_a_writer_makes_a_fresh_store_reads_it_or_is_told_it_is_missing() {
    const TEST: &str = "a_read_session_opening_while_a_writer_makes_a_fresh_store_reads_it_or_is_told_it_is_missing";
    if let Some(role) = support::role() {
        let said = match ReadSession::open_with_options(&role.folder, support::reader_options(None))
        {
            // The fresh store has no table; the old one has `t` with rows 1 to 3.
            Ok(session) => match session.execute("SELECT id FROM t", &contextdb::params! {}) {
                Err(Error::TableNotFound { .. }) => "served the fresh store".to_owned(),
                Ok(rows) => format!("served rows {:?} of t", rows.rows()),
                Err(e) => format!("served, and its read refused: {e:?}"),
            },
            Err(Error::StoreMissing { .. }) => "missing".to_owned(),
            Err(e) => format!("{e:?}"),
        };
        support::say(said);
        return;
    }
    let folder = support::folder("session-beside-a-fresh-store");
    let db = support::open(&folder);
    support::declare(&db);
    support::insert(&db, 1..=3);
    support::close(db);
    let clock = Arc::new(Starting {
        test: TEST,
        folder: folder.clone(),
        session: Mutex::new(None),
    });
    let mut options = support::clock_options(clock.clone());
    options.create = Create::Fresh;
    let db = support::open_with(&folder, options).expect("the fresh store opens");
    let mut session = lock(&clock.session)
        .take()
        .expect("the writer read its clock while it held its admission mark");
    let said = session.line();
    assert!(
        matches!(said.as_deref(), Some("served the fresh store" | "missing")),
        "a read session opening while a writer makes a fresh store answered {said:?}: it is \
         served the new store or told it is missing, never the old file the new one replaced"
    );
    session.end();
    support::close(db);
}

/// A writer whose deadline or cancel ends its wait while a read session is opening returns by
/// it, and is not kept waiting until the session's open is done. No writer holds the store, so a
/// deadline's refusal says readers hold it, and a cancel's says cancelled. The session is held
/// by its storage door inside its open, after its look at the writer's lock; or at that look,
/// for which the test holds what the session holds then: the writer's mark alone and the lock
/// shared. The refused writer leaves nothing held: the session is served, and once it has
/// opened, a writer whose deadline is already due opens and so does another session.
#[cfg(target_os = "linux")]
#[test]
fn a_writer_waiting_on_an_opening_read_session_ends_by_its_deadline_or_cancel() {
    let folder = support::folder("writer-ends-beside-an-opening-session");
    let db = support::open(&folder);
    support::declare(&db);
    support::insert(&db, 1..=3);
    support::close(db);
    let (p, files) = (|| folder.clone(), ["writer", "lock", "data", "readers"]);
    let readers = format!("{:?}", Error::HeldByReaders { path: p() });
    let stopped = format!("{:?}", Error::OpenCancelled { path: p() });
    for (case, at_look, cancelled, wanted) in [
        (
            "a deadline passes while a session opens",
            false,
            false,
            &readers,
        ),
        ("a cancel while a session opens", false, true, &stopped),
        (
            "a deadline passes at a session's look",
            true,
            false,
            &readers,
        ),
        ("a cancel at a session's look", true, true, &stopped),
    ] {
        let (door, at_read, go) = stopping_at_first_read();
        let cancel = Arc::new(AtomicBool::new(false));
        let set = cancel.clone();
        let then: Then = Box::new(move || set.store(cancelled, Ordering::SeqCst));
        let deadline = second(if cancelled { 1_000_000 } else { 5 });
        let (waited, outcome, read) = std::thread::scope(|scope| {
            let session = (!at_look).then(|| {
                let mut options = support::reader_options(None);
                options.storage = Some(door);
                let session = scope.spawn(|| served(&folder, options));
                at_read.wait();
                session
            });
            let look = at_look.then(|| {
                let (mark, lock) = (folder.join("writer"), folder.join("lock"));
                let (mark, lock) = (std::fs::File::open(mark), std::fs::File::open(lock));
                let (mark, lock) = (mark.unwrap(), lock.unwrap());
                mark.lock().unwrap();
                lock.lock_shared().unwrap();
                (mark, lock)
            });
            let opening = scope.spawn(|| {
                let (outcome, _) = open_waiting(&folder, Some(deadline), Some(cancel), then);
                outcome.map(support::close).map_err(|e| format!("{e:?}"))
            });
            let waited = held_back(&folder, &files, &opening);
            drop(look);
            if session.is_some() {
                go.wait();
            }
            let outcome = opening.join().unwrap();
            (waited, outcome, session.map(|s| s.join().unwrap()))
        });
        assert!(
            !waited,
            "{case}: the writer waited for a lock until the session went on, past its deadline \
             or cancel, and then answered {outcome:?}"
        );
        assert_eq!(
            outcome,
            Err(wanted.clone()),
            "{case}: no writer holds the store"
        );
        if !at_look {
            assert_eq!(
                read,
                Some(Ok(vec![1, 2, 3])),
                "{case}: the session is served"
            );
        }
        let (next, _) = open_waiting(&folder, Some(second(0)), None, Box::new(|| {}));
        let next = next.unwrap_or_else(|e| panic!("{case}: the refused writer left {e:?}"));
        support::assert_rows_are(&next, 1..=3);
        support::close(next);
        let read = served(&folder, support::reader_options(None));
        assert_eq!(read, Ok(vec![1, 2, 3]), "{case}: a session after it");
    }
}
