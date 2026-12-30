//! Measures loading many rows: how fast, in how much memory, and the size of the store after it.
//!
//! - `import million <folder>` loads a million small rows under a 64 MiB limit in commits of
//!   10,000, scans them, and prints the most memory the process had allocated beside the most
//!   the operating system saw it hold.
//! - `import files <corpus folder> <list file> <count> <folder>` loads every line that is
//!   not empty of the first `count` files the list names, 500 rows to a commit, and prints the
//!   files' bytes, the bytes put in (each line's and 8 for its number) and the store's size.
//!   It prints nothing of a file but those counts.
//! - `import passages <dump folder> <count> <folder>`: the first `count` passages of the dump
//!   in Context Graph's table under `SET MEMORY_LIMIT 1536M` (a quarter of a 6 GiB machine),
//!   500 to a commit with a maintenance cycle after each, then cycles until nothing remains.
//!   Lines `import_<count>_...`: wall time, the most `memory_used` showed (sampled every
//!   millisecond), the most the operating system saw the process hold, and the statements
//!   refused for memory.
//!   With `find` after the folder, another thread searches the store as the import goes, all
//!   of its pairs under AUTO, and the same searches are timed again once it is idle.
//!   Then the closed store's size beside the bytes held.
//!   `import append ...` is the same import followed by the same passages again, with new
//!   ids, in the same store closed and reopened; its lines are `append_<count>_...`. Every
//!   pass also prints `rows_per_s`, `charged_memory_used`, `charged_durable_vector_bytes`,
//!   `charged_durable_index_bytes` and the cgroup's `cgroup_memory_peak` (`-` where absent).
//!
//! `speed/support/passages.rs` says what a dump folder holds.

#[path = "support/passages.rs"]
pub mod passages;
#[path = "../support/mod.rs"]
pub mod support;

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;

use contextdb::{CloseError, Database, DatabaseOpenOptions, Result, Value, params};
use passages::{Dump, PER_COMMIT, create, load_salted, read_dump, statement};
use support::{
    AUTO, Fallible, READER_LIMIT, bytes_on_disk, line, mebibytes, milliseconds,
    peak_resident_bytes, ratio, seconds, session, spread, timed,
};

#[global_allocator]
static ALLOCATOR: support::Counting = support::Counting;

/// A million small rows loaded and scanned under a 64 MiB limit.
fn million(folder: &Path) -> Result<()> {
    const ROWS: i64 = 1_000_000;
    const PER_COMMIT: i64 = 10_000;
    let mut options = DatabaseOpenOptions::default();
    options.memory_limit = contextdb::MemoryLimit::from_mib(64);
    let db = Database::open_with_options(folder, options)?;
    db.execute(
        "CREATE TABLE small (id INTEGER PRIMARY KEY, n INTEGER, word TEXT)",
        &params! {},
    )?;
    let (loaded, load) = timed(|| -> Result<()> {
        for first in (1..=ROWS).step_by(PER_COMMIT as usize) {
            let tx = db.transaction()?;
            for id in first..first + PER_COMMIT {
                tx.execute(
                    "INSERT INTO small (id, n, word) VALUES ($id, $n, $word)",
                    &params! { "id" => id, "n" => id % 1000, "word" => format!("w{id:07}") },
                )?;
            }
            tx.commit()?;
        }
        Ok(())
    });
    loaded?;
    let (sum, scan) = timed(|| db.execute("SELECT SUM(n) FROM small", &params! {}));
    let sum = sum?;
    line("million_rows_load", seconds(load), "s");
    line("million_rows_scan", milliseconds(scan), "ms");
    line(
        "million_rows_scan_rows_examined",
        sum.rows_examined(),
        "rows",
    );
    line(
        "million_rows_peak_allocated",
        mebibytes(support::take_peak_allocated()),
        "MiB",
    );
    if let Some(bytes) = peak_resident_bytes() {
        line("million_rows_peak_resident", mebibytes(bytes), "MiB");
    }
    db.close().map_err(CloseError::into_error)
}

/// Stops the program with a sentence that holds nothing of a session file.
fn stop(sentence: &str, position: usize) -> ! {
    eprintln!("file {position} of the list {sentence}");
    std::process::exit(1);
}

/// The lines of the first `count` files the list names, one row each.
fn sessions(corpus: &Path, list: &Path, count: usize, folder: &Path) -> Result<()> {
    const PER_COMMIT: u32 = 500;
    let names = std::fs::read_to_string(list).expect("the list file can be read");
    let names = names.lines().filter(|name| !name.is_empty()).take(count);
    let db = Database::open(folder)?;
    db.execute(
        "CREATE TABLE session_lines (id INTEGER PRIMARY KEY, body TEXT NOT NULL)",
        &params! {},
    )?;
    let (mut files, mut source, mut put_in, mut id) = (0usize, 0u64, 0u64, 0i64);
    let (loaded, load) = timed(|| -> Result<()> {
        let mut tx = db.transaction()?;
        let mut in_commit = 0;
        for name in names {
            files += 1;
            let Ok(file) = File::open(corpus.join(name)) else {
                stop("cannot be opened", files);
            };
            let mut file = BufReader::new(file);
            loop {
                let mut bytes = Vec::new();
                match file.read_until(b'\n', &mut bytes) {
                    Ok(0) => break,
                    Ok(read) => source += read as u64,
                    Err(_) => stop("cannot be read", files),
                }
                if bytes.last() == Some(&b'\n') {
                    bytes.pop();
                }
                if bytes.is_empty() {
                    continue;
                }
                let Ok(body) = String::from_utf8(bytes) else {
                    stop("has a line that is not UTF-8", files);
                };
                id += 1;
                put_in += body.len() as u64 + 8;
                tx.execute(
                    "INSERT INTO session_lines (id, body) VALUES ($id, $body)",
                    &params! { "id" => id, "body" => body },
                )?;
                in_commit += 1;
                if in_commit == PER_COMMIT {
                    std::mem::replace(&mut tx, db.transaction()?).commit()?;
                    in_commit = 0;
                }
            }
        }
        tx.commit()
    });
    loaded?;
    db.close().map_err(CloseError::into_error)?;
    let on_disk = bytes_on_disk(folder).expect("the store's folder can be listed");
    let name = |what: &str| format!("sessions_{files}_{what}");
    line(&name("source_size"), mebibytes(source), "MiB");
    line(&name("rows"), id, "rows");
    line(&name("load"), seconds(load), "s");
    line(&name("put_in_size"), mebibytes(put_in), "MiB");
    line(&name("store_size"), mebibytes(on_disk), "MiB");
    line(&name("size_over_source"), ratio(on_disk, source), "x");
    line(&name("size_over_put_in"), ratio(on_disk, put_in), "x");
    Ok(())
}

/// The import of the first `count` passages: 500 to a commit and a cycle after each, then
/// the cycles that remain, under a memory limit of 1,536 MiB. A statement refused for memory
/// stops the program after printing its count. With `append`, the same passages are then
/// written again as new rows into the closed and reopened store, and the lines are printed
/// again as `append_<count>_...`.
fn import(dump: &Dump, count: usize, folder: &Path, find: bool, append: bool) -> Fallible<()> {
    std::fs::create_dir_all(folder)?;
    let store = folder.join("import");
    let db = create(&store, "", "")?;
    let places: Vec<usize> = (0..count.min(dump.passages.len())).collect();
    let held = imported(dump, db, &store, &places, ("import", 0, 0), find)?;
    if append {
        let mut options = DatabaseOpenOptions::default();
        options.hold_background_work();
        let db = Database::open_with_options(&store, options)?;
        imported(dump, db, &store, &places, ("append", 1 << 64, held), find)?;
    }
    Ok(())
}

/// One pass of [`import`] into `db`, which it closes: `what` names its lines and the second
/// of the pair is the salt of the ids. Beside the wall time and the memory peaks it prints
/// `rows_per_s`, what was charged when the work ended (`memory_used` and the column's
/// durable vector and index bytes) and the cgroup's `memory.peak`, `-` where there is none.
fn imported(
    dump: &Dump,
    db: Database,
    store: &Path,
    places: &[usize],
    (what, salt, before): (&str, u128, u64),
    find: bool,
) -> Fallible<u64> {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::mpsc::{RecvTimeoutError, channel};
    db.execute("SET MEMORY_LIMIT 1536M", &params! {})?;
    let name = |what2: &str| format!("{what}_{}_{what2}", places.len());
    let pairs = dump.active(&(0..dump.contexts.len()).collect::<Vec<_>>());
    let questions = dump.questions.iter().filter(|_| find);
    let searches: Vec<_> = questions.map(|q| statement(&pairs, &[], AUTO, q)).collect();
    let (stop, stopped) = channel::<()>();
    let peak = AtomicU64::new(0);
    let (database, peaked) = (&db, &peak);
    let (finished, wall) = std::thread::scope(|scope| {
        scope.spawn(move || {
            loop {
                if let Ok(used) = database.memory_used() {
                    peaked.fetch_max(used, Ordering::Relaxed);
                }
                let wait = std::time::Duration::from_millis(1);
                if stopped.recv_timeout(wait) != Err(RecvTimeoutError::Timeout) {
                    break;
                }
            }
        });
        let result = timed(|| {
            support::during(store, &searches, || -> Fallible<u64> {
                let mut held = 0;
                for chunk in places.chunks(PER_COMMIT) {
                    held += load_salted(&db, dump, chunk, salt)?;
                    db.step_background_work()?;
                }
                support::maintenance(&db)?;
                Ok(held)
            })
        });
        drop(stop);
        result
    });
    let (finished, searched) = finished?;
    let refused = u64::from(matches!(
        finished
            .as_ref()
            .err()
            .and_then(|e| e.downcast_ref::<contextdb::Error>()),
        Some(contextdb::Error::MemoryLimitExceeded { .. })
    ));
    line(&name("refused"), refused, "statements");
    line(&name("wall"), seconds(wall), "s");
    line(
        &name("memory_used_peak"),
        mebibytes(peak.load(Ordering::Relaxed)),
        "MiB",
    );
    if let Some(bytes) = peak_resident_bytes() {
        line(&name("resident_peak"), mebibytes(bytes), "MiB");
    }
    let held = finished?;
    line(
        &name("rows_per_s"),
        format!("{:.0}", places.len() as f64 / wall.as_secs_f64()),
        "rows/s",
    );
    line(
        &name("charged_memory_used"),
        mebibytes(db.memory_used()?),
        "MiB",
    );
    let shown = db.execute("SHOW VECTOR_INDEXES", &params! {})?;
    for column in ["durable_vector_bytes", "durable_index_bytes"] {
        let at = shown.columns().iter().position(|c| c == column);
        let bytes: i64 = at.map_or(0, |at| {
            let int = |row: &Vec<Value>| match row[at] {
                Value::Int64(n) => n,
                _ => 0,
            };
            shown.rows().iter().map(int).sum()
        });
        line(
            &name(&format!("charged_{column}")),
            mebibytes(bytes as u64),
            "MiB",
        );
    }
    match cgroup_memory_peak() {
        Some(bytes) => line(&name("cgroup_memory_peak"), mebibytes(bytes), "MiB"),
        None => line(&name("cgroup_memory_peak"), "-", "-"),
    }
    if find {
        spread(&name("find_during"), &searched);
        let reader = session(store, READER_LIMIT)?;
        let mut idle = Vec::new();
        for (sql, values) in &searches {
            let (found, time) = timed(|| reader.execute(sql, values));
            found?;
            idle.push(time);
        }
        spread(&name("find_idle"), &idle);
    }
    db.close()?;
    let bytes = support::bytes_on_disk(store)?;
    line(&name("store_size"), mebibytes(bytes), "MiB");
    // What the store holds: an append's rows and the rows written before it.
    line(&name("size_over_held"), ratio(bytes, before + held), "x");
    Ok(held)
}

/// The most memory the cgroup this process runs in has held, where the system says so.
fn cgroup_memory_peak() -> Option<u64> {
    let own = std::fs::read_to_string("/proc/self/cgroup").ok()?;
    let path = own.lines().find_map(|line| line.strip_prefix("0::"))?;
    let peak = format!("/sys/fs/cgroup{path}/memory.peak");
    std::fs::read_to_string(peak).ok()?.trim().parse().ok()
}

fn main() -> Fallible<()> {
    let arguments = support::arguments();
    let arguments: Vec<&str> = arguments.iter().map(String::as_str).collect();
    let (arguments, find) = match arguments.as_slice() {
        [rest @ .., "find"] => (rest, true),
        whole => (whole, false),
    };
    let Some(folder) = arguments.last().map(Path::new) else {
        support::usage(USAGE);
    };
    support::must_be_empty(folder);
    match arguments {
        ["million", _] => Ok(million(folder)?),
        ["files", corpus, list, count, _] => {
            let (corpus, list) = (Path::new(corpus), Path::new(list));
            Ok(sessions(corpus, list, count.parse()?, folder)?)
        }
        [which @ ("passages" | "append"), dump, count, _] => {
            let dump = read_dump(Path::new(dump))?;
            import(&dump, count.parse()?, folder, find, *which == "append")
        }
        _ => support::usage(USAGE),
    }
}

const USAGE: &str = "import million <folder> | files <corpus folder> <list file> <count> <folder>
       import passages|append <dump folder> <count> <folder> [find]";
