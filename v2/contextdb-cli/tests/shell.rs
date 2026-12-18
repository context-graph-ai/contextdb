//! Runs the built `contextdb` program the way a script does: statements piped to its standard
//! input, and its output, its error stream and its exit status read back.
//!
//! Each test has its own folder under the build's temporary folder, left behind for inspection.

#[path = "../../contextdb/tests/support/damage.rs"]
pub mod damage;
#[path = "../../contextdb/tests/support/opening.rs"]
pub mod opening;

use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::os::unix::fs::PermissionsExt as Mode;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use contextdb::{Database, params};
use serde_json::{Value as Json, json};

/// What one run of the program gave back.
struct Run {
    stdout: String,
    stderr: String,
    code: Option<i32>,
}

impl Run {
    /// This run, asserted to have exited 0, with its error stream as the reason when it did not.
    fn ok(self) -> Self {
        assert_eq!(self.code, Some(0), "{}", self.stderr);
        self
    }

    /// The documents of the error stream that report a refused statement.
    fn refusals(&self) -> Vec<Json> {
        let documents = documents(&self.stderr).into_iter();
        documents
            .filter(|document| document.get("error").is_some())
            .collect()
    }

    /// The lines of the error stream that report a refused statement to a person.
    fn errors(&self) -> Vec<&str> {
        self.stderr
            .lines()
            .filter(|line| line.starts_with("Error:"))
            .collect()
    }
}

/// An empty folder of this test's own.
fn folder(test: &str) -> PathBuf {
    let folder = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("shell-{test}"));
    if folder.exists() {
        std::fs::remove_dir_all(&folder).unwrap();
    }
    std::fs::create_dir_all(&folder).unwrap();
    folder
}

/// An empty folder of this test's own, and the path of a store in it.
fn folder_with_store(test: &str) -> (PathBuf, PathBuf) {
    let dir = folder(test);
    let store = dir.join("store");
    (dir, store)
}

/// Runs `contextdb` in `dir` with these arguments and this text piped to its standard input.
///
/// The input is written before anything is read back. Every input here is far smaller than a
/// pipe holds, so the write cannot wait on the program.
fn shell(dir: &Path, args: &[&str], input: impl AsRef<[u8]>) -> Run {
    shell_to(dir, args, input, false)
}

/// [`shell`], with the program's output closed before it writes when `closed` is set.
fn shell_to(dir: &Path, args: &[&str], input: impl AsRef<[u8]>, closed: bool) -> Run {
    let mut child = piped(dir, args);
    if closed {
        drop(child.stdout.take());
    }
    // A program that refuses its command line exits without reading its input.
    match child.stdin.take().unwrap().write_all(input.as_ref()) {
        Err(error) if error.kind() != ErrorKind::BrokenPipe => panic!("{error}"),
        _ => {}
    }
    let output = child.wait_with_output().unwrap();
    let run = Run {
        stdout: String::from_utf8(output.stdout).unwrap(),
        stderr: String::from_utf8(output.stderr).unwrap(),
        code: output.status.code(),
    };
    assert!(
        !run.stderr.contains("panicked at"),
        "the program panicked:\n{}",
        run.stderr
    );
    run
}

/// Starts `contextdb` in `dir` with these arguments, its three streams piped to this test.
fn piped(dir: &Path, args: &[&str]) -> std::process::Child {
    let mut command = Command::new(env!("CARGO_BIN_EXE_contextdb"));
    let command = command.args(args).current_dir(dir).stdin(Stdio::piped());
    command
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap()
}

/// Sends `child` the signal Ctrl-C sends, through the shell's own kill, which every Unix has; a
/// slim container has no kill program. Whether the signal was sent.
fn interrupt(child: &std::process::Child) -> bool {
    let kill = format!("kill -INT {}", child.id());
    Command::new("sh")
        .args(["-c", &kill])
        .status()
        .unwrap()
        .success()
}

/// A path as a command-line argument.
fn arg(path: &Path) -> &str {
    path.to_str().unwrap()
}

/// Runs one statement on `db`, which must succeed.
fn run_sql(db: &Database, sql: &str) {
    db.execute(sql, &params! {}).unwrap();
}

/// A read shell over `store`.
fn run_read(dir: &Path, store: &Path, input: impl AsRef<[u8]>) -> Run {
    shell(dir, &[arg(store)], input)
}

/// A read-write shell over `store`.
fn run_write(dir: &Path, store: &Path, input: impl AsRef<[u8]>) -> Run {
    shell(dir, &[arg(store), "--write"], input)
}

/// A read shell over `store` that prints JSON documents.
fn run_json(dir: &Path, store: &Path, input: impl AsRef<[u8]>) -> Run {
    shell(dir, &[arg(store), "--json"], input)
}

/// Every line of a stream as a JSON document.
fn documents(stream: &str) -> Vec<Json> {
    stream
        .lines()
        .map(|line| {
            serde_json::from_str(line).unwrap_or_else(|_| panic!("not a JSON document: {line}"))
        })
        .collect()
}

/// The names in a folder, sorted.
fn listing(folder: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(folder)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// The tables a run printed for a person, in order: each is its header and then its rows, cell
/// by cell. A result with no rows prints no table and is an empty list here.
fn tables(stdout: &str) -> Vec<Vec<Vec<String>>> {
    let mut tables = Vec::new();
    let mut table = Vec::new();
    for line in stdout.lines() {
        let cells = line
            .strip_prefix('|')
            .and_then(|rest| rest.strip_suffix('|'));
        if let Some(cells) = cells {
            let cells = cells.split('|').map(|cell| cell.trim().to_owned());
            table.push(cells.collect());
        } else if line.starts_with('(') {
            tables.push(std::mem::take(&mut table));
        }
    }
    tables
}

/// The rows of a printed search whose columns are `id` and `distance`: each row's key and its
/// distance as a number, however the program writes a whole REAL.
fn nearest(table: &[Vec<String>]) -> Vec<(i64, f64)> {
    assert_eq!(table[0], ["id", "distance"], "{table:?}");
    table[1..]
        .iter()
        .map(|row| (row[0].parse().unwrap(), row[1].parse().unwrap()))
        .collect()
}

/// A vector in a JSON document: an array of numbers.
fn numbers(vector: &Json) -> Vec<f32> {
    vector
        .as_array()
        .unwrap_or_else(|| panic!("not a JSON array: {vector}"))
        .iter()
        .map(|number| {
            number
                .as_f64()
                .unwrap_or_else(|| panic!("not a number: {number}")) as f32
        })
        .collect()
}

const CREATE_NOTES: &str = "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT);\n";
const SELECT_NOTES: &str = "SELECT id, body FROM notes ORDER BY id;\n";

const ONE_NOTE: &str = "\
+----+-------+
| id | body  |
+----+-------+
| 1  | first |
+----+-------+
(1 row)
";

const TWO_NOTES: &str = "\
+----+--------+
| id | body   |
+----+--------+
| 1  | first  |
| 2  | second |
+----+--------+
(2 rows)
";

#[test]
fn reading_a_missing_store_is_refused_and_creates_nothing() {
    let (dir, store) = folder_with_store("reading-a-missing-store");

    let run = run_read(&dir, &store, SELECT_NOTES);
    assert_eq!(run.code, Some(1), "{}", run.stderr);
    assert_eq!(run.stdout, "");
    assert!(
        run.stderr.contains("there is no store at this path")
            && run.stderr.contains("--write creates it"),
        "{}",
        run.stderr
    );
    assert_eq!(
        listing(&dir),
        Vec::<String>::new(),
        "a refused read creates nothing"
    );

    // The same refusal for a program that reads it: one document on the error stream, class io.
    // A path whose `data` is a folder cannot be read as a store either: kind store_io.
    let broken = dir.join("broken");
    std::fs::create_dir_all(broken.join("data")).unwrap();
    for (path, kind) in [(&store, "store_not_found"), (&broken, "store_io")] {
        let run = run_json(&dir, path, SELECT_NOTES);
        assert_eq!(run.code, Some(1), "{}", run.stderr);
        assert_eq!(run.stdout, "");
        let refusals = documents(&run.stderr);
        assert_eq!(refusals.len(), 1, "{}", run.stderr);
        assert_eq!(
            refusals[0]["error"]["detail"]["kind"], kind,
            "{}",
            run.stderr
        );
        assert_eq!(
            refusals[0]["error"]["class"], "io",
            "a store that cannot be read is a failure of the storage, not of the statement: {}",
            run.stderr
        );
    }
    assert_eq!(listing(&dir), ["broken"], "a refused read creates nothing");
    let key = r#"inspect key store --table notes --key-json {"column":"id","value":{"Int64":1}}"#;
    for (args, code) in [
        ("diagnose store", 1),
        ("snapshot export store copy", 1),
        (key, 1),
        ("purge store --table notes --force", 1),
        ("reset store --force", 1),
        ("purge store --table notes", 2),
        ("reset store", 2),
        ("store --write --read-result-rows 0", 2),
        ("store --write --read-result-bytes 0", 2),
        ("store --write --read-work 0", 2),
        ("store --write --read-active-ms 0", 2),
        ("store --write --read-memory 0", 2),
        ("store --write --read-cursor-page-rows 0", 2),
        (
            "store --write --read-result-rows 150 --read-cursor-page-rows 200",
            2,
        ),
        ("store --write --read-cursor-page-bytes 0", 2),
        ("store --write --read-cursor-idle-ms 0", 2),
        ("store --write --read-cursor-lifetime-ms 0", 2),
        ("store --disk-limit 1G", 2),
        ("store --maintenance caller", 2),
        ("store --maintenance-poll-ms 1", 2),
    ] {
        let args: Vec<_> = args.split_whitespace().collect();
        assert_eq!(shell(&dir, &args, "").code, Some(code));
        assert_eq!(listing(&dir), ["broken"]);
    }
}

/// A store whose newest saved commit is damaged on disk, as a kill leaves it: its folder, the
/// store's path, the commit it opens on and the notice the shell prints for it. Row 1 is in the
/// commit before, row 2 only in the dropped one.
fn damaged_store(test: &str) -> (PathBuf, PathBuf, u64, String) {
    let (dir, store) = folder_with_store(test);
    let live = dir.join("live");
    let mut options = contextdb::DatabaseOpenOptions::default();
    options.maintenance = contextdb::Maintenance::Caller;
    let db = Database::open_with_options(&live, options).unwrap();
    run_sql(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
    );
    run_sql(&db, "INSERT INTO notes (id, body) VALUES (1, 'first')");
    let before = db.committed_watermark().unwrap().get();
    run_sql(&db, "INSERT INTO notes (id, body) VALUES (2, 'second')");
    damage::left_damaged(&live, &store);
    db.close().unwrap();
    let said = format!(
        "the newest saved commit was damaged on disk and dropped; the store opened on commit {before}"
    );
    (dir, store, before, said)
}

/// A store whose newest saved commit is damaged on disk opens on the commit before it: the shell
/// says so once on its error stream when it opens, `.maintenance status` carries the commit it
/// stands on, and the rows before the dropped commit are there.
#[test]
fn a_store_opened_past_a_damaged_commit_says_so_once_and_in_the_status() {
    let (dir, store, before, said) = damaged_store("opened-past-a-damaged-commit");

    let input = format!(".maintenance status\n{SELECT_NOTES}");
    let run = shell(&dir, &[arg(&store), "--write", "--json"], input).ok();
    assert_eq!(
        run.stderr.matches(&said).count(),
        1,
        "the notice is printed once, at open: {}",
        run.stderr
    );
    let status = documents(&run.stdout)
        .into_iter()
        .find_map(|document| document.get("maintenance").cloned())
        .expect("the status document");
    assert_eq!(
        status["opened_past_damage"],
        json!(before),
        "the status names the commit the store opened on: {status}"
    );
    assert!(
        run.stdout.contains("first") && !run.stdout.contains("second"),
        "the dropped commit's row is gone and the earlier one is there: {}",
        run.stdout
    );
}

/// Every place the shell opens a store tells the user when it opened past a damaged commit, once
/// per open: a `purge` does, and writes the step back so no later open repeats it; a read-only
/// `inspect` on an ordinary folder does not ask (it fails nothing), and on a folder marked
/// read-only, where it holds the store's shared lock alone, it does.
#[test]
fn every_open_of_the_shell_says_so_once_when_it_opened_past_a_damaged_commit() {
    let (dir, store, _, said) = damaged_store("every-open-says-so");
    let notices = |run: &Run| run.stderr.matches(&said).count();
    let inspect = [
        "inspect",
        "key",
        arg(&store),
        "--table",
        "notes",
        "--key-json",
        r#"{"column":"id","value":{"Int64":1}}"#,
    ];
    // The copy of a live store's data file has no readers folder or lock: a killed store does.
    std::fs::create_dir(store.join("readers")).unwrap();
    std::fs::write(store.join("lock"), "").unwrap();
    let run = shell(&dir, &inspect, "").ok();
    assert_eq!(
        notices(&run),
        0,
        "a read session on an ordinary folder: {}",
        run.stderr
    );
    let readers = store.join("readers");
    let mark = |mode| std::fs::set_permissions(&readers, Mode::from_mode(mode)).unwrap();
    mark(0o555);
    let run = shell(&dir, &inspect, "").ok();
    mark(0o755);
    assert_eq!(
        notices(&run),
        1,
        "a read session alone on a read-only folder: {}",
        run.stderr
    );

    let purge = ["purge", arg(&store), "--table", "notes", "--force"];
    let run = shell(&dir, &purge, "").ok();
    assert_eq!(notices(&run), 1, "the purge's open says so: {}", run.stderr);
    assert!(run.stdout.contains("rows_affected=1"), "{}", run.stdout);
    let run = shell(&dir, &purge, "").ok();
    assert_eq!(
        notices(&run),
        0,
        "the step back was written: {}",
        run.stderr
    );
    let run = shell(
        &dir,
        &[arg(&store), "--write", "--json"],
        ".maintenance status\n",
    )
    .ok();
    assert_eq!(notices(&run), 0, "a later --write open: {}", run.stderr);
    let status = documents(&run.stdout)
        .into_iter()
        .find_map(|document| document.get("maintenance").cloned())
        .expect("the status document");
    assert_eq!(status["opened_past_damage"], Json::Null, "{status}");
}

#[test]
fn write_creates_a_missing_store() {
    let (dir, store) = folder_with_store("write-creates-a-missing-store");

    let insert = "INSERT INTO notes (id, body) VALUES (1, 'first');\n";
    let run = run_write(&dir, &store, format!("{CREATE_NOTES}{insert}"));
    assert_eq!(run.stderr.matches("created a new store at").count(), 1);
    assert_eq!(run.code, Some(0), "{}", run.stderr);
    assert_eq!(run.errors(), Vec::<&str>::new());
    assert!(
        store.is_dir(),
        "the store is one folder at the path that was given"
    );
    assert_eq!(
        listing(&dir),
        ["store"],
        "nothing is written beside the store's folder"
    );

    // It was a whole read-write session: the next shell reads what it wrote.
    let run = run_read(&dir, &store, SELECT_NOTES).ok();
    assert_eq!(run.stdout, ONE_NOTE);

    // On a store that is there, --write opens it and keeps what it holds.
    let insert = "INSERT INTO notes (id, body) VALUES (2, 'second');\n";
    let run = run_write(&dir, &store, format!("{insert}{SELECT_NOTES}"));
    assert!(!run.stderr.contains("created a new store at"));
    assert_eq!(run.code, Some(0), "{}", run.stderr);
    assert!(run.stdout.contains(TWO_NOTES), "{}", run.stdout);
    let events = "CREATE EVENT TYPE changed WHEN UPDATE ON notes;\nCREATE SINK audit TYPE callback;\nCREATE ROUTE r EVENT changed TO audit;\nUPDATE notes SET body = 'changed' WHERE id = 2;\nUPDATE notes SET body = 'second' WHERE id = 2;\n";
    run_write(&dir, &store, events).ok();
    let mut writer = Some(Database::open(&store).unwrap());
    let inspect = r#"inspect key store --table notes --key-json {"column":"id","value":{"Int64":1}} --column body --json"#;
    let read = "store --json";
    let write = "store --write --json --maintenance caller";
    let engine = "store --write --json --maintenance engine";
    let fetch = "DECLARE c CURSOR FOR SELECT id FROM notes ORDER BY id;\nFETCH 2 FROM c;\nCLOSE c extra;\nFETCH IN c;\nCLOSE c;\n";
    let close = "DECLARE c CURSOR FOR SELECT id FROM notes;\nCLOSE c;\n";
    let text = "store";
    let open = "DECLARE c CURSOR FOR SELECT id, body FROM notes ORDER BY id;\n";
    let pages = format!("{open}FETCH c;\nFETCH c;\nFETCH c;\n");
    let trace = ".trace on\nSELECT 1;\n.trace off\n";
    let cycle = ".maintenance run\n.maintenance status\n";
    let callback = "\"callback_registered\":null";
    let count = "SELECT COUNT(*) AS n FROM notes;\n";
    let row_limit = "store --json --read-result-rows 1";
    let statement = "\"statement\":\"SELECT id, body FROM notes ORDER BY id\"";
    let remedy =
        "\"remedy_command\":\"DECLARE c CURSOR FOR SELECT id, body FROM notes ORDER BY id\"";
    let limited = "store --json --read-result-rows 2";
    let on = "DECLARE c CURSOR FOR SELECT id FROM notes ORDER BY id;\nFETCH c;\nFETCH 3 FROM c;\nFETCH 2 FROM c;\n";
    let memory = "store --json --memory-limit 64M --read-memory 16M";
    let alter = |c: &str| format!("ALTER TABLE d ALTER COLUMN v SET {c};\n");
    let make = format!(
        "CREATE TABLE d (id INTEGER PRIMARY KEY, v VECTOR(2));\n{}",
        alter("IVF (LISTS = 1)")
    );
    let probed =
        alter("PROBES 2") + "EXPLAIN SELECT id FROM d ORDER BY v <=> [1.0, 0.0] LIMIT 1;\n";
    let purged = "rows_affected=2";
    let bytes = "store --json --read-result-bytes 1 --read-cursor-page-bytes 1";
    let shown = "SHOW READ_CACHE_SHARE;";
    let [share0, share50] = [0, 50].map(|n| format!("store --json --read-cache-share {n}"));
    for (args, input, fragment, code) in [
        ("diagnose store", "", "notes", 0),
        (inspect, "", "\"body\":\"first\"", 0),
        ("snapshot export store copy", "", "snapshot", 0),
        ("copy --json", SELECT_NOTES, "\"body\":\"second\"", 0),
        (read, ".events status\n", callback, 0),
        (read, ".events status\n", "\"queued\":2", 0),
        (read, ".verify\n", "notes", 0),
        (read, ".help vector\n.help propagate\n", "VECTOR(<n>)", 0),
        (read, "SELECT 1\n.tables\n;\n", "error", 1),
        (read, "\\trace on\n\\sync status\n", "error", 1),
        (read, "\\? \n\\dt\n\\d notes\n\\q\n", "notes", 0),
        (write, "\\? \n\\dt\n\\d notes\n\\q\n", "notes", 0),
        (read, "SELEC 1;\n", "error", 1),
        (read, ".nope\n.tables;\n", "error", 1),
        (
            read,
            ".nope\n",
            "\"class\":\"usage\",\"detail\":{\"kind\":\"unknown_command\"",
            1,
        ),
        (read, "INSERT INTO notes (id) VALUES (9);\n", "error", 1),
        ("missing --json", "", "error", 1),
        ("store --nope", "", "--nope", 2),
        (read, trace, "rows_examined", 0),
        ("store", trace, "Trace is on.", 0),
        ("store", trace, "Trace is off.", 0),
        (read, fetch, "\"id\":2", 1),
        (read, close, "\"command\":\"CLOSE CURSOR\"", 0),
        (text, pages.as_str(), "has_more: true", 0),
        (text, pages.as_str(), "has_more: false", 0),
        (text, open, "DECLARE CURSOR", 0),
        (row_limit, SELECT_NOTES, "--read-result-rows", 1),
        (row_limit, SELECT_NOTES, "\"class\":\"io\"", 1),
        (row_limit, SELECT_NOTES, "\"line\":1", 1),
        (
            row_limit,
            "FETCH c;\n",
            "\"class\":\"io\",\"detail\":{\"kind\":\"cursor_not_found\"",
            1,
        ),
        (
            row_limit,
            SELECT_NOTES,
            "\"kind\":\"read_limit_exceeded\"",
            1,
        ),
        (row_limit, SELECT_NOTES, statement, 1),
        (row_limit, SELECT_NOTES, remedy, 1),
        (limited, on, "\"remedy_command\":\"FETCH 2 FROM c\"", 1),
        (limited, on, "\"has_more\":false", 1),
        ("store --json --read-work 1", SELECT_NOTES, "--read-work", 1),
        (bytes, ".tables\n", "\"required_bytes\":", 1),
        (bytes, ".events status\n", "\"required_bytes\":", 1),
        (memory, "SHOW MEMORY_LIMIT;\n", "16777216", 0),
        (&share0, shown, "\"effective_bytes\":0", 0),
        (&share50, shown, "\"effective_percent\":50", 0),
        ("store --read-cache-share 101", "", "100", 2),
        ("store", "SET READ_CACHE_SHARE 10;", "READ_CACHE_SHARE", 1),
        (write, ".maintenance status\n", "caller", 0),
        (write, cycle, "work_remaining", 0),
        (write, cycle, "versions_removed", 0),
        (write, make.as_str(), "write PROBES n", 1),
        (
            write,
            alter("SEARCH (TARGET_ACCURACY = 95)").as_str(),
            "write PROBES n",
            1,
        ),
        (
            write,
            alter("PROBES 0").as_str(),
            "PROBES takes a whole number of 1 or more, or DEFAULT",
            1,
        ),
        (write, probed.as_str(), "(declared)", 0),
        (write, ".maintenance compact\n", "compaction_free_ratio", 0),
        (
            write,
            ".maintenance compact 1\n",
            "compaction_free_ratio",
            0,
        ),
        (write, ".maintenance run\n", "\"page_slack_ratio\":null", 0),
        (write, ".maintenance run\n", "versions_removed", 0),
        (
            "store --write --maintenance caller",
            ".maintenance run\n",
            "unknown",
            0,
        ),
        (
            write,
            "SET STORAGE_COMPACTION MAX_SWEEPS 1;\n",
            "MAX_SWEEPS",
            1,
        ),
        (engine, ".maintenance status\n", "engine", 0),
        ("purge store --table notes --force", "", purged, 0),
        (read, count, "\"n\":0", 0),
        ("reset store --force", "", "reset", 0),
        ("store", ".tables\n", "", 0),
    ] {
        if args == write
            && let Some(writer) = writer.take()
        {
            writer.close().unwrap();
        }
        let args: Vec<_> = args.split_whitespace().collect();
        let run = shell(&dir, &args, input);
        assert_eq!(run.code, Some(code), "{}", run.stderr);
        // A refusal is a sentence for a person, never a debug dump.
        for dump in [
            "Some(",
            "ParseError",
            "ReadOnlySession",
            "StoreMissing",
            "::",
        ] {
            assert!(!run.stderr.contains(dump), "{dump}: {}", run.stderr);
        }
        let printed = format!("{}{}", run.stdout, run.stderr);
        assert!(printed.contains(fragment), "{printed}");
        assert!(!fragment.is_empty() || run.stdout.is_empty());
    }
    let named = Command::new(env!("CARGO_BIN_EXE_contextdb"))
        .env("CONTEXTDB_DB_PATH", "store")
        .current_dir(&dir)
        .output()
        .unwrap();
    assert_eq!(named.status.code(), Some(0), "the variable names the store");
}

#[test]
fn purge_table_names_one_table_and_nothing_else() {
    let (dir, store) = folder_with_store("purge-table-names-one-table");
    let setup = "CREATE TABLE other (id INTEGER PRIMARY KEY);\nINSERT INTO other (id) VALUES (1);\nINSERT INTO notes (id, body) VALUES (1, 'a'), (2, 'b');\n";
    run_write(&dir, &store, format!("{CREATE_NOTES}{setup}"));
    // --table is one table's name: a list or a WHERE is refused and purges nothing.
    for table in ["notes, other", "notes WHERE id = 1"] {
        let run = shell(
            &dir,
            &["purge", arg(&store), "--table", table, "--force"],
            "",
        );
        assert_ne!(
            run.code,
            Some(0),
            "--table {table:?} is not one table name: {}",
            run.stdout
        );
        let count =
            "SELECT (SELECT COUNT(*) FROM notes) AS n, (SELECT COUNT(*) FROM other) AS o;\n";
        let run = run_read(&dir, &store, count);
        assert!(
            run.stdout.contains('2') && run.stdout.contains('1'),
            "a refused purge removes no row: {}",
            run.stdout
        );
    }
    // The CLI is a caller of PURGE: the statement erases the selected rows and says how many.
    let run = run_write(
        &dir,
        &store,
        "PURGE FROM notes WHERE id = 1;\nSELECT id FROM notes;\n",
    );
    assert_eq!(run.code, Some(0), "{}", run.stderr);
    assert!(
        run.stdout.contains("rows_affected=1"),
        "one row purged: {}",
        run.stdout
    );
    let after = tables(&run.stdout);
    assert_eq!(after.len(), 1, "{}", run.stdout);
    assert_eq!(after[0][1..], [["2"]], "only row 2 is left: {}", run.stdout);
}

#[test]
fn a_removed_option_is_refused_by_name_with_exit_2_before_the_store_opens() {
    let (dir, store) = folder_with_store("a-removed-option-is-refused");
    let removed = [
        ["--read-owner-connect-ms", "1000"],
        ["--read-owner-routing-retry-ms", "1000"],
        ["--read-owner-response-ms", "11000"],
        ["--owner-read-concurrency", "4"],
        ["--owner-read-request-ms", "10000"],
        ["--owner-read-result-rows", "500"],
    ];
    for [option, value] in removed {
        // With --write a store would be created here if the program got as far as opening one.
        for extra in [&[][..], &["--json"][..]] {
            let mut args = vec![arg(&store), "--write", option, value];
            args.extend_from_slice(extra);
            let run = shell(&dir, &args, CREATE_NOTES);
            assert_eq!(run.code, Some(2), "{option}: {}", run.stderr);
            assert!(
                run.stderr.contains(option),
                "{option} is not named in: {}",
                run.stderr
            );
            assert_eq!(run.stdout, "", "{option}");
            // The command line is refused in the argument parser's own words, with or
            // without --json.
            assert!(
                !run.stderr.trim_start().starts_with('{'),
                "{option}: {}",
                run.stderr
            );
            assert_eq!(
                listing(&dir),
                Vec::<String>::new(),
                "{option}: the store was opened"
            );
        }
    }

    // An option the program never had, and a command line with no store on it, are refused the
    // same way: exit 2 in the argument parser's words, with nothing opened or created.
    let unknown = shell(
        &dir,
        &[arg(&store), "--write", "--frobnicate"],
        CREATE_NOTES,
    );
    assert_eq!(unknown.code, Some(2), "{}", unknown.stderr);
    assert!(
        unknown.stderr.contains("--frobnicate"),
        "{}",
        unknown.stderr
    );
    assert_eq!(unknown.stdout, "");
    for no_path in [&[][..], &["--write"][..], &["--write", "--json"][..]] {
        let run = shell(&dir, no_path, CREATE_NOTES);
        assert_eq!(run.code, Some(2), "{no_path:?}: {}", run.stderr);
        assert_eq!(run.stdout, "", "{no_path:?}");
        assert!(
            !run.stderr.trim_start().starts_with('{'),
            "{no_path:?}: {}",
            run.stderr
        );
    }
    assert_eq!(
        listing(&dir),
        Vec::<String>::new(),
        "a refused command line created something"
    );
}

#[test]
fn a_folder_named_like_a_command_opens_when_written_as_a_path() {
    let dir = folder("a-folder-named-like-a-command");
    shell(
        &dir,
        &["./server", "--write"],
        "CREATE TABLE notes (id INTEGER PRIMARY KEY);\nINSERT INTO notes (id) VALUES (7);\n",
    )
    .ok();
    assert!(dir.join("server").is_dir());

    // Written as a path, the folder is the store.
    let as_path = shell(&dir, &["./server"], "SELECT id FROM notes;\n").ok();
    assert_eq!(
        as_path.stdout,
        "+----+\n| id |\n+----+\n| 7  |\n+----+\n(1 row)\n"
    );

    // Written bare, the word is the command, which this version refuses by name; the store
    // beside it is not opened as a shell.
    let as_command = shell(&dir, &["server"], "SELECT id FROM notes;\n");
    assert_ne!(as_command.code, Some(0));
    assert!(
        as_command.stderr.contains("server"),
        "{}",
        as_command.stderr
    );
    assert!(!as_command.stdout.contains("| 7"), "{}", as_command.stdout);
}

#[test]
fn piped_statements_all_run_and_a_refused_one_fails_the_run() {
    let (dir, store) = folder_with_store("piped-statements-all-run");
    let input = "\
CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT);
.tables
INSERT INTO notes (id, body) VALUES (1, 'first');
INSERT INTO notes (id, body) VALUES (1, 'again');
SELECT id,
       body
  FROM notes
 ORDER BY id;
SELECT nope FROM notes;
INSERT INTO notes (id, body) VALUES (2, 'second');
SELECT COUNT(*) AS n FROM notes;
";
    let run = run_write(&dir, &store, input);

    // A statement may span lines, a command is one line, and every result is on the output.
    let first = run
        .stdout
        .find(ONE_NOTE)
        .expect("the statement written over four lines ran");
    assert!(
        run.stdout.lines().any(|line| line == "notes"),
        "{}",
        run.stdout
    );

    // Each refused statement is reported on the error stream, never as a result and never as
    // a success: three statements changed something and three say so.
    assert_eq!(run.errors().len(), 2, "{}", run.stderr);
    assert!(!run.stdout.contains("Error"), "{}", run.stdout);
    let ok: Vec<&str> = run
        .stdout
        .lines()
        .filter(|line| line.starts_with("ok ("))
        .collect();
    assert_eq!(
        ok,
        [
            "ok (rows_affected=0)",
            "ok (rows_affected=1)",
            "ok (rows_affected=1)"
        ]
    );

    // The statements after a refused one still ran.
    let count = "+---+\n| n |\n+---+\n| 2 |\n+---+\n(1 row)\n";
    let last = run
        .stdout
        .find(count)
        .expect("the statements after a refused one ran");
    assert!(first < last);

    // No prompt and no banner on either stream, and the run failed because a statement did.
    for stream in [&run.stdout, &run.stderr] {
        assert!(
            !stream.contains("contextdb>") && !stream.contains("contextdb(ro)>"),
            "{stream}"
        );
        assert!(!stream.contains("session"), "{stream}");
    }
    assert_eq!(run.code, Some(1));
    let args = [arg(&store), "--write", "--stop-at-first-refusal"];
    let stopped = shell(&dir, &args, input);
    assert_eq!(stopped.code, Some(1));
    assert!(stopped.stdout.is_empty());
    assert!(stopped.stderr.contains("line 1"));

    // A run in which every statement succeeded exits 0 and prints its results and nothing else.
    let run = run_read(&dir, &store, SELECT_NOTES).ok();
    assert_eq!(run.stdout, TWO_NOTES);
    // At the end of piped input a last statement with no `;` is run, as psql runs it.
    let run = run_read(&dir, &store, SELECT_NOTES.trim_end().trim_end_matches(';'));
    assert_eq!(run.stdout, TWO_NOTES);

    // Output that nobody reads any more ends the session quietly: no crash report, and the
    // exit status 0, as no statement was refused.
    let run = shell_to(
        &dir,
        &[arg(&store)],
        "SELECT id FROM notes ORDER BY id;\nSELECT id FROM notes ORDER BY id;\n",
        true,
    );
    assert_eq!(
        run.code,
        Some(0),
        "a closed output must end the run quietly with status 0: {}",
        run.stderr
    );

    // A line that is not valid text ENDS the run there: the refusal names the line, the status
    // is 1, and no statement after it runs, inside a transaction or not; one left open by the
    // end is not committed.
    for (script, line, kept) in [
        (
            "INSERT INTO notes (id, body) VALUES (10, 'before');\n",
            2,
            3,
        ),
        (
            "BEGIN;\nINSERT INTO notes (id, body) VALUES (12, 'inside');\n",
            3,
            3,
        ),
    ] {
        let mut input = script.as_bytes().to_vec();
        input.extend_from_slice(b"\xff\xfe\n");
        input.extend_from_slice(b"INSERT INTO notes (id, body) VALUES (11, 'after');\nCOMMIT;\n");
        let run = run_write(&dir, &store, input);
        assert_eq!(
            run.code,
            Some(1),
            "an undecodable line must fail the run: {}",
            run.stderr
        );
        assert!(
            run.errors()
                .iter()
                .any(|error| error.contains(&format!("line {line} of the input is not text"))),
            "the refusal must name the line that cannot be decoded, line {line}: {}",
            run.stderr
        );
        let run = run_read(&dir, &store, "SELECT COUNT(*) AS n FROM notes;\n");
        assert!(
            run.stdout.contains(&format!("| {kept} |")),
            "only the statements before the undecodable line stand ({kept} notes): {}",
            run.stdout
        );
    }
}

#[test]
fn json_prints_one_document_per_statement_with_columns_in_declared_order() {
    let (dir, store) = folder_with_store("json-prints-one-document-per-statement");
    let input = "\
CREATE TABLE notes (id INTEGER PRIMARY KEY, zeta TEXT, alpha TEXT);
INSERT INTO notes (id, zeta, alpha) VALUES (1, 'z1', 'a1'), (2, 'z2', NULL);
SELECT zeta, id, alpha FROM notes ORDER BY id;
SELECT * FROM notes WHERE id = 404;
SELECT nope FROM notes;
.tables
CREATE TABLE jobs (id INTEGER PRIMARY KEY, st TEXT NOT NULL) STATE MACHINE (st: active -> [done]);
INSERT INTO jobs (id, st) VALUES (1, 'active');
UPDATE jobs SET st = 'draft' WHERE id = 1;
";
    let run = shell(&dir, &[arg(&store), "--write", "--json"], input);

    // One document per statement that gave a result, in the order they were given. `columns`
    // is the order the statement or the table declared, which the keys of a row cannot carry.
    let results = documents(&run.stdout);
    assert_eq!(results.len(), 7, "{}", run.stdout);
    assert_eq!(results[0], json!({"rows_affected": 0}));
    assert_eq!(results[1], json!({"rows_affected": 2}));
    assert_eq!(
        results[2],
        json!({"result": {
            "columns": ["zeta", "id", "alpha"],
            "rows": [
                {"zeta": "z1", "id": 1, "alpha": "a1"},
                {"zeta": "z2", "id": 2, "alpha": null},
            ],
        }})
    );
    assert_eq!(
        results[3],
        json!({"result": {"columns": ["id", "zeta", "alpha"], "rows": []}})
    );
    assert_eq!(results[4]["tables"]["items"], json!(["notes"]));

    // The keys of a row come in the order of `columns` too, so a consumer that reads the row
    // as written sees zeta, id, alpha and not the alphabet.
    let line = run.stdout.lines().nth(2).unwrap();
    let rows = &line[line.find("\"rows\"").expect("the document has rows")..];
    let at = |key: &str| {
        rows.find(&format!("\"{key}\""))
            .expect("the row has the key")
    };
    assert!(at("zeta") < at("id") && at("id") < at("alpha"), "{rows}");

    // The refused statement is a document too, on the error stream.
    let refusals = run.refusals();
    assert_eq!(refusals.len(), 2, "{}", run.stderr);
    assert_eq!(refusals[0]["error"]["class"], "sql");
    assert_eq!(refusals[1]["error"]["class"], "sql");
    let said = refusals[1]["error"]["message"].as_str().unwrap();
    assert!(said.ends_with(": active -> draft"), "{said}");
    assert!(refusals[0]["error"]["message"].is_string());
    assert_eq!(run.code, Some(1));
}

#[test]
fn a_read_shell_refuses_a_write_by_name() {
    let (dir, store) = folder_with_store("a-read-shell-refuses-a-write");
    let insert = "INSERT INTO notes (id, body) VALUES (1, 'first');\n";
    run_write(&dir, &store, format!("{CREATE_NOTES}{insert}")).ok();

    let writes = "\
INSERT INTO notes (id, body) VALUES (2, 'second');
UPDATE notes SET body = 'changed';
DELETE FROM notes;
CREATE TABLE other (id INTEGER PRIMARY KEY);
BEGIN;
";
    // Each of the five is refused, telling the person what to add, and the read after them
    // answers with the row as it was.
    let run = run_read(&dir, &store, format!("{writes}{SELECT_NOTES}"));
    assert_eq!(run.code, Some(1));
    assert_eq!(run.errors().len(), 5, "{}", run.stderr);
    assert!(
        run.errors().iter().all(|line| line.contains("--write")),
        "{}",
        run.stderr
    );
    assert!(run.stdout.contains(ONE_NOTE), "{}", run.stdout);
    assert!(!run.stdout.contains("ok ("), "{}", run.stdout);

    // A program reads the refusal's kind.
    let run = run_json(&dir, &store, writes);
    assert_eq!(run.code, Some(1));
    let refusals = run.refusals();
    assert_eq!(refusals.len(), 5, "{}", run.stderr);
    for refusal in &refusals {
        assert_eq!(
            refusal["error"]["detail"]["kind"], "write_requires_flag",
            "{refusal}"
        );
    }

    // Nothing was written: one row, one table.
    let run = run_json(&dir, &store, format!("{SELECT_NOTES}.tables\n")).ok();
    let results = documents(&run.stdout);
    assert_eq!(
        results[0]["result"]["rows"],
        json!([{"id": 1, "body": "first"}])
    );
    assert_eq!(results[1]["tables"]["items"], json!(["notes"]));

    // A writing shell has no trigger code: a write to a table with a trigger is refused by the
    // trigger's name, and another table's write lands.
    let mut options = contextdb::DatabaseOpenOptions::default();
    options.trigger("audit", |_, _| Ok(()));
    let db = Database::open_with_options(&store, options).unwrap();
    run_sql(&db, "CREATE TRIGGER audit ON notes WHEN INSERT");
    db.close().unwrap();
    let writes = "INSERT INTO notes (id, body) VALUES (2, 'second');\n\
                  CREATE TABLE other (id INTEGER PRIMARY KEY);\nINSERT INTO other (id) VALUES (1);\n";
    let run = run_write(&dir, &store, writes);
    assert_eq!(run.code, Some(1), "{}", run.stderr);
    assert_eq!(run.errors().len(), 1, "{}", run.stderr);
    assert!(
        run.errors()[0].contains("`audit` has no code"),
        "{}",
        run.stderr
    );
}

#[test]
fn a_read_shell_answers_while_a_writer_holds_the_store() {
    let (dir, store) = folder_with_store("a-read-shell-answers-while-a-writer-holds");

    // This test is the writer, and holds the store until the end.
    let writer = Database::open(&store).unwrap();
    run_sql(
        &writer,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
    );
    run_sql(&writer, "INSERT INTO notes (id, body) VALUES (1, 'first')");

    // The same for a similarity search: from [1, 0, 0] row 1 is at distance 1 and row 2 at 2.
    for sql in [
        "CREATE TABLE passages (id INTEGER PRIMARY KEY, embedding VECTOR(3))",
        "INSERT INTO passages (id, embedding) VALUES (1, [0.0, 1.0, 0.0]), (2, [-1.0, 0.0, 0.0])",
    ] {
        run_sql(&writer, sql);
    }
    let search = "SELECT id, embedding <=> [1.0, 0.0, 0.0] AS distance FROM passages \
                  ORDER BY distance LIMIT 2;\n";

    // A read shell needs nothing from the writer and answers.
    let run = run_read(&dir, &store, SELECT_NOTES).ok();
    assert_eq!(run.stdout, ONE_NOTE);
    let run = run_read(&dir, &store, search).ok();
    assert_eq!(nearest(&tables(&run.stdout)[0]), [(1, 1.0), (2, 2.0)]);

    // The writer was not held up by it, and the next read shell reads its next commit, in which
    // row 3 is the nearest.
    run_sql(
        &writer,
        "INSERT INTO passages (id, embedding) VALUES (3, [1.0, 0.0, 0.0])",
    );
    run_sql(&writer, "INSERT INTO notes (id, body) VALUES (2, 'second')");
    let run = run_read(&dir, &store, SELECT_NOTES).ok();
    assert_eq!(run.stdout, TWO_NOTES);
    let run = run_read(&dir, &store, search);
    assert_eq!(
        nearest(&tables(&run.stdout)[0]),
        [(3, 0.0), (1, 1.0)],
        "{}",
        run.stdout
    );

    // A write shell started beside this writer says what it waits for, then waits: when this
    // writer lets go, its write goes in and it exits cleanly.
    let mut waiting = piped(&dir, &[arg(&store), "--write", "--json"]);
    let insert = b"INSERT INTO notes (id, body) VALUES (3, 'third');\n";
    waiting.stdin.take().unwrap().write_all(insert).unwrap();
    let mut stderr = BufReader::new(waiting.stderr.take().unwrap());
    let mut said = String::new();
    stderr.read_line(&mut said).unwrap();
    let notice: Json = serde_json::from_str(&said).unwrap_or_default();
    let waits = format!("waiting for the writer that holds {}", store.display());
    assert_eq!(notice["notice"]["class"], "io", "a notice has a class");
    assert_eq!(
        notice["notice"]["message"], waits,
        "under --json the waiting line is a notice document"
    );
    writer.close().unwrap();
    let output = waiting.wait_with_output().unwrap();
    stderr.read_to_string(&mut said).unwrap();
    assert!(output.status.success(), "{said}");
    let run = run_json(&dir, &store, "SELECT id FROM notes ORDER BY id;\n");
    assert_eq!(
        documents(&run.stdout)[0]["result"]["rows"],
        json!([{"id": 1}, {"id": 2}, {"id": 3}]),
        "the waiting shell's write went in once the writer let go"
    );
    let mut reader = piped(&dir, &[arg(&store), "--json"]);
    let mut input = reader.stdin.take().unwrap();
    let mut output = BufReader::new(reader.stdout.take().unwrap());
    let mut owner = Some(Database::open(&store).unwrap());
    for online in [true, false, true] {
        if !online {
            owner.take().unwrap().close().unwrap();
        }
        if online && owner.is_none() {
            owner = Some(Database::open(&store).unwrap());
        }
        input
            .write_all(b"SELECT COUNT(*) AS n FROM notes;\n")
            .unwrap();
        let mut line = String::new();
        assert!(output.read_line(&mut line).unwrap() > 0);
        assert_eq!(documents(&line)[0]["result"]["rows"], json!([{"n":3}]));
    }
    assert!(interrupt(&reader), "the signal is sent");
    let done = reader.wait_with_output().unwrap();
    assert_eq!(done.status.code(), Some(130));
    let notices = String::from_utf8(done.stderr).unwrap();
    assert_eq!(
        notices
            .lines()
            .filter(|line| line.contains("writer"))
            .count(),
        2
    );
    assert!(notices.contains("commit"));
    let run = run_json(&dir, &store, "SELECT COUNT(*) AS n FROM notes;\n");
    let results = documents(&run.stdout);
    assert_eq!(results[0]["result"]["rows"], json!([{"n":3}]));
}

#[test]
fn begin_commit_and_rollback_run_a_transaction() {
    let (dir, store) = folder_with_store("begin-commit-and-rollback");
    let input = "\
CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT);
BEGIN;
INSERT INTO notes (id, body) VALUES (1, 'first');
INSERT INTO notes (id, body) VALUES (2, 'second');
COMMIT;
BEGIN;
INSERT INTO notes (id, body) VALUES (3, 'third');
DELETE FROM notes WHERE id = 1;
SELECT id FROM notes ORDER BY id;
WITH n AS (SELECT id FROM notes) SELECT id FROM n ORDER BY id;
ROLLBACK;
SELECT id, body FROM notes ORDER BY id;
";
    let run = run_write(&dir, &store, input).ok();
    assert_eq!(run.errors(), Vec::<&str>::new());

    // Inside the second transaction its own changes are read, by a WITH as by a SELECT (M6);
    // after ROLLBACK they are gone and what the first one committed is there.
    let inside = "+----+\n| id |\n+----+\n| 2  |\n| 3  |\n+----+\n(2 rows)\n";
    assert_eq!(run.stdout.matches(inside).count(), 2, "{}", run.stdout);
    let seen_inside = run
        .stdout
        .rfind(inside)
        .expect("a transaction reads its own changes");
    let seen_after = run
        .stdout
        .find(TWO_NOTES)
        .expect("ROLLBACK left what COMMIT stored");
    assert!(seen_inside < seen_after);

    // The committed transaction reached the store, and the rolled-back one never did.
    let run = run_read(&dir, &store, SELECT_NOTES).ok();
    assert_eq!(run.stdout, TWO_NOTES);

    // As in Postgres, BEGIN inside a transaction and COMMIT or ROLLBACK outside one each warn on
    // the error stream and the run still ends well, so a script that lost its BEGIN is told.
    let run = run_write(
        &dir,
        &store,
        "BEGIN;\nBEGIN;\nCOMMIT;\nCOMMIT;\nROLLBACK;\n",
    )
    .ok();
    let warnings: Vec<&str> = run
        .stderr
        .lines()
        .filter(|line| line.starts_with("warning:"))
        .collect();
    assert_eq!(
        warnings,
        [
            "warning: there is already a transaction in progress",
            "warning: there is no transaction in progress",
            "warning: there is no transaction in progress",
        ],
        "{}",
        run.stderr
    );
}

#[test]
fn tables_and_schema_print_what_was_declared() {
    let (dir, store) = folder_with_store("tables-and-schema");
    // What `.schema notes` prints: the declaration as SQL. A column with no rule prints its name
    // and type alone, and nothing the author did not write is printed: no index behind the key
    // or the unique rules, no table option.
    let notes = "\
CREATE TABLE notes (
  id INTEGER PRIMARY KEY,
  title TEXT NOT NULL,
  body TEXT,
  stars INTEGER DEFAULT 3,
  slug TEXT UNIQUE,
  UNIQUE (title, stars)
);
";
    let authors = "CREATE TABLE authors (id UUID PRIMARY KEY, name TEXT);\n";
    run_write(&dir, &store, format!("{notes}{authors}")).ok();

    // `.tables` lists the names in order, one a line.
    let tables = run_read(&dir, &store, ".tables\n").ok();
    let names: Vec<&str> = tables
        .stdout
        .lines()
        .filter(|line| ["authors", "notes"].contains(line))
        .collect();
    assert_eq!(names, ["authors", "notes"], "{}", tables.stdout);

    let schema = run_read(&dir, &store, ".schema notes\n").ok();
    assert_eq!(schema.stdout, notes);

    // Each command has a short spelling that prints the same.
    assert_eq!(run_read(&dir, &store, "\\dt\n").stdout, tables.stdout);
    assert_eq!(run_read(&dir, &store, "\\d notes\n").stdout, schema.stdout);

    // What `.schema` printed declares the same table again in another store.
    let copy = dir.join("copy");
    run_write(&dir, &copy, &schema.stdout).ok();
    assert_eq!(run_read(&dir, &copy, ".schema notes\n").stdout, notes);

    // A command used wrongly prints how it is used, never that it is unknown.
    for (input, command) in [(".schema\n", ".schema"), (".tables extra\n", ".tables")] {
        let run = run_read(&dir, &store, input);
        let usage = run.stderr.lines().find(|line| line.starts_with("Usage:"));
        assert!(
            usage.is_some_and(|line| line.contains(command)),
            "{command} used wrongly must print a Usage: line that names it:\n{}",
            run.stderr
        );
        assert!(
            !run.stderr.contains("Unknown command"),
            "{command} is a command; its wrong use was called unknown:\n{}",
            run.stderr
        );
    }
    // A program reads the declared contract as fields, beside the ddl.
    let json = documents(&run_json(&dir, &store, ".schema notes\n").stdout);
    let (schema, columns) = (&json[0]["schema"], &json[0]["schema"]["columns"]);
    let all = "table columns primary_key indexes immutable dag_edge_types propagate ddl";
    let no = "state_machine retain history sync_direction conflict_policy";
    let cols = "name type nullable primary_key unique default immutable expires";
    let has = |v: &Json, ks: &str| ks.split(' ').filter(|k| v.get(k).is_some()).count();
    let seen = (has(schema, all), has(schema, no), has(&columns[0], cols));
    assert_eq!(seen, (8, 0, 8), "{schema}");
    assert_eq!(columns[0]["primary_key"], true, "{schema}");
    assert_eq!(columns[1]["nullable"], false, "{schema}");
    assert_eq!(columns[4]["unique"], true, "{schema}");
    // A table that follows its parent's PURGE prints it back.
    let ddl = "CREATE TABLE kids (id INTEGER PRIMARY KEY, n INTEGER REFERENCES notes(id) FOLLOWS PARENT PURGE);\n";
    run_write(&dir, &store, ddl);
    let kids = run_read(&dir, &store, ".schema kids\n").stdout;
    assert!(kids.contains("FOLLOWS PARENT PURGE"), "{kids}");
    let s = arg(&store);
    let at = |n: u64, flags: &str, input: &str| {
        let args = format!("{s} --read-result-bytes {n} --read-cursor-page-bytes 1 {flags}");
        shell(&dir, &args.split_whitespace().collect::<Vec<_>>(), input)
    };
    for (flags, input) in [
        ("", ".schema notes\n"),
        ("--json", ".schema notes\n"),
        ("--json --write", ".maintenance status\n"),
        ("", ".tables\n"),
    ] {
        let whole = at(u64::MAX, flags, input).stdout;
        let n = whole.len() as u64;
        assert_eq!(at(n, flags, input).stdout, whole, "{input}: whole");
        let short = at(n - 1, flags, input);
        let io = flags.is_empty() || short.stderr.contains("\"class\":\"io\"");
        let named = short.stderr.contains(&format!("result_bytes >= {n}"));
        assert!(io && named && short.stdout.is_empty(), "{}", short.stderr);
        if flags == "--json" {
            let setting = format!("effective result_bytes >= {n}");
            let detail = json!({"kind": "read_limit_exceeded", "limit": "result_bytes",
                "value": n - 1, "required_bytes": n, "required_setting": setting});
            let error = documents(&short.stderr).remove(0);
            assert_eq!(error["error"]["detail"], detail, "cli.md:281-284");
        }
    }
    let tail = "SELEC 1;\n.tables\nINSERT INTO notes (id, title) VALUES (9, 'x');\n";
    let run = at(1, "--write", tail);
    let error = run_write(&dir, &store, "SELEC 1;\n").stderr;
    let ack = run.stdout == "ok (rows_affected=1)\n";
    assert!(ack && run.stderr.starts_with(&error), "{}", run.stderr);
}

#[test]
fn the_memory_limit_option_is_the_sessions_ceiling() {
    let (dir, store) = folder_with_store("the-memory-limit-option");

    // The option is the ceiling the session reports, in bytes, with K, M and G as powers of
    // 1024; without it a writer is under the default, a quarter of the machine's memory.
    let limit = |args: &[&str]| {
        let run = shell(&dir, args, "SHOW MEMORY_LIMIT;\n").ok();
        documents(&run.stdout)[0]["result"]["rows"][0]["limit"].clone()
    };
    let default = limit(&[arg(&store), "--write", "--json"]);
    assert!(
        default.is_u64(),
        "a writer with no limit declared shows the default, not {default}"
    );
    // M4: a writer with no limit keeps the 8 MiB cache of an open without one, so it can take
    // any limit at once; a read shell with no limit counts the reader's charge (M1).
    for (args, writer) in [
        (&[arg(&store), "--write", "--json"][..], true),
        (&[arg(&store), "--json"], false),
    ] {
        let run = shell(&dir, args, "SHOW MEMORY_LIMIT;\n").ok();
        let expected = if writer {
            opening::opening_charge(&store, None)
        } else {
            opening::reader_charge(&store, None)
        };
        assert_eq!(
            documents(&run.stdout)[0]["result"]["rows"][0]["used"],
            json!(expected),
            "used with no limit"
        );
    }
    for (size, bytes) in [
        ("65536K", 67_108_864_u64),
        ("64M", 67_108_864),
        ("1G", 1_073_741_824),
        ("2G", 2_147_483_648),
    ] {
        let args = [arg(&store), "--write", "--json", "--memory-limit", size];
        assert_eq!(limit(&args), json!(bytes), "--memory-limit {size}");
    }
    // The flags take what SET MEMORY_LIMIT takes: a size, unlimited or default, in any case.
    shell(&dir, &[arg(&store), "--write"], "SET MEMORY_LIMIT 1G;\n").ok();
    let none = limit(&[arg(&store), "--write", "--json"]);
    for (flags, shown) in [
        (
            &["--write", "--memory-limit", "UNLIMITED"][..],
            json!("unlimited"),
        ),
        (&["--write", "--memory-limit", "default"], none),
        (
            &["--read-memory", "default", "--memory-limit", "64M"],
            json!(67_108_864_u64),
        ),
    ] {
        let args = [&[arg(&store), "--json"][..], flags].concat();
        assert_eq!(limit(&args), shown, "{flags:?} over a remembered 1G");
    }
    let max = u64::MAX.to_string();
    let max = [arg(&store), "--write", "--memory-limit", &max];
    assert_eq!(shell(&dir, &max, "").code, Some(2), "u64::MAX is no size");
    shell(
        &dir,
        &[arg(&store), "--write"],
        "SET MEMORY_LIMIT DEFAULT;\n",
    )
    .ok();

    // A read shell answers the same statement without --write, with all three columns and with
    // the limit of its own session.
    let columns = ["limit", "used", "available"];
    let run = run_json(&dir, &store, "SHOW MEMORY_LIMIT;\n").ok();
    assert_eq!(
        documents(&run.stdout)[0]["result"]["columns"],
        json!(columns)
    );
    let args = [arg(&store), "--json", "--memory-limit", "64M"];
    assert_eq!(
        limit(&args),
        json!(67_108_864_u64),
        "a read shell's --memory-limit"
    );

    // A size that cannot be read is a mistake in the command line: exit 2, nothing opened.
    let unread = dir.join("unread");
    let run = shell(
        &dir,
        &[arg(&unread), "--write", "--memory-limit", "12Q"],
        CREATE_NOTES,
    );
    assert_eq!(run.code, Some(2), "{}", run.stderr);
    assert!(!unread.exists());

    // 64 rows of one mebibyte each, written with no ceiling.
    let big = dir.join("big");
    let writer = Database::open(&big).unwrap();
    run_sql(
        &writer,
        "CREATE TABLE blobs (id INTEGER PRIMARY KEY, body TEXT)",
    );
    for id in 1..=64_i64 {
        let body = format!("{id:08}").repeat(131_072);
        writer
            .execute(
                "INSERT INTO blobs (id, body) VALUES ($id, $body)",
                &params! { "id" => id, "body" => body },
            )
            .unwrap();
    }
    writer.close().unwrap();

    // Under a 16 MiB ceiling, reading or writing, the statement that would bring all 64 MiB
    // into memory is refused by name with the numbers of the refusal, and gives no result; the
    // session goes on, and a statement that fits is answered.
    let statements = "SELECT id, body FROM blobs ORDER BY id;\nSELECT COUNT(*) AS n FROM blobs;\n";
    for mode in [&[][..], &["--write"][..]] {
        let mut args = vec![arg(&big), "--json", "--memory-limit", "16M"];
        args.extend(["--read-result-bytes", "1073741824"]);
        args.extend_from_slice(mode);
        let run = shell(&dir, &args, statements);
        assert_eq!(run.code, Some(1), "{mode:?}: {}", run.stderr);
        let refusals = run.refusals();
        assert_eq!(refusals.len(), 1, "{mode:?}: {}", run.stderr);
        let error = &refusals[0]["error"];
        assert_eq!(error["class"], "io", "{mode:?}: {error}");
        assert_eq!(
            error["detail"]["kind"], "memory_limit_exceeded",
            "{mode:?}: {error}"
        );
        let said = error["message"].as_str().unwrap();
        assert!(
            said.ends_with("; raise it with --memory-limit"),
            "{mode:?}: {said}"
        );
        for number in ["requested_bytes", "available_bytes", "limit_bytes"] {
            assert!(
                error["detail"][number].is_u64(),
                "{mode:?}: no {number} in {error}"
            );
        }
        assert_eq!(
            documents(&run.stdout),
            [json!({"result": {"columns": ["n"], "rows": [{"n": 64}]}})],
            "{mode:?}"
        );
    }
    // A limit lowered below the session's ceiling is raised again by SET MEMORY_LIMIT in the
    // same script: the retried statement is answered, and the earlier refusal still fails the run.
    let refused = "SELECT id, body FROM blobs WHERE id <= 20 ORDER BY id;\n";
    let script = format!("SET MEMORY_LIMIT '16M';\n{refused}SET MEMORY_LIMIT '1G';\n{refused}");
    let args = [arg(&big), "--json", "--write", "--memory-limit", "1G"];
    let args = [&args[..], &["--read-result-bytes", "1073741824"]].concat();
    let run = shell(&dir, &args, script);
    assert_eq!(
        run.code,
        Some(1),
        "a recovered run keeps the earlier error: {}",
        run.stderr
    );
    assert_eq!(
        run.refusals().len(),
        1,
        "only the first read is refused: {}",
        run.stderr
    );
    let answers = documents(&run.stdout);
    assert_eq!(answers.len(), 3, "both SETs and the retried read answer");
    assert_eq!(
        answers[2]["result"]["rows"].as_array().map(Vec::len),
        Some(20)
    );
    let args = [
        arg(&big),
        "--json",
        "--read-memory",
        "16M",
        "--read-result-bytes",
        "1073741824",
    ];
    let said = shell(&dir, &args, statements).stderr;
    assert!(said.contains("; raise it with --read-memory"), "{said}");
    let run = shell(&dir, &[arg(&big), "--json", "--write"], statements);
    assert!(
        run.code == Some(1)
            && run.stderr.contains("memory_limit_exceeded")
            && run.stderr.contains("16777216"),
        "a write shell has the default limits: stdout {} stderr {}",
        run.stdout,
        run.stderr
    );
}

#[test]
fn a_similarity_search_runs_through_the_program() {
    let (dir, store) = folder_with_store("a-similarity-search-runs");
    // From [1, 0, 0] row 1 is at distance 0, row 5 between 0 and 1, row 2 at 1 and row 3 at 2.
    // Row 4 has no vector.
    let declare = "\
CREATE TABLE t (
  id INTEGER PRIMARY KEY,
  kind TEXT NOT NULL,
  v VECTOR(3) PARTITION_KEY (kind) SEARCH_MODE EXACT
);
INSERT INTO t (id, kind, v)
VALUES (1, 'a', [1.0, 0.0, 0.0]), (2, 'a', [0.0, 1.0, 0.0]), (3, 'b', [-1.0, 0.0, 0.0]),
       (4, 'b', NULL), (5, 'b', [0.1, 0.2, 0.3]);
";
    let search =
        "SELECT id, v <=> [1.0, 0.0, 0.0] AS distance FROM t ORDER BY distance LIMIT 10;\n";
    let rows = "SELECT id, v FROM t ORDER BY id;\n";

    // Declared, written and searched in one piped write session.
    let run = run_write(&dir, &store, format!("{declare}{search}{rows}")).ok();
    assert_eq!(run.errors(), Vec::<&str>::new());
    let printed = tables(&run.stdout);
    assert_eq!(printed.len(), 2, "{}", run.stdout);

    // The rows that have a vector, nearest first, each with its distance under the name the
    // statement gave it.
    let found = nearest(&printed[0]);
    let ids: Vec<i64> = found.iter().map(|(id, _)| *id).collect();
    assert_eq!(ids, [1, 5, 2, 3], "{}", run.stdout);
    assert_eq!(
        (found[0].1, found[2].1, found[3].1),
        (0.0, 1.0, 2.0),
        "{}",
        run.stdout
    );
    assert!(0.0 < found[1].1 && found[1].1 < 1.0, "{}", run.stdout);

    // A vector prints as its numbers in brackets, and no vector as NULL.
    assert_eq!(printed[1][0], ["id", "v"], "{}", run.stdout);
    assert_eq!(printed[1][1], ["1", "[1.0, 0.0, 0.0]"], "{}", run.stdout);
    assert_eq!(printed[1][4], ["4", "NULL"], "{}", run.stdout);
    assert_eq!(printed[1][5], ["5", "[0.1, 0.2, 0.3]"], "{}", run.stdout);

    // For a program the distance is a number, a vector an array of numbers and no vector null.
    let run = run_json(&dir, &store, format!("{search}{rows}")).ok();
    let results = documents(&run.stdout);
    assert_eq!(results.len(), 2, "{}", run.stdout);
    assert_eq!(results[0]["result"]["columns"], json!(["id", "distance"]));
    let found = results[0]["result"]["rows"].as_array().unwrap();
    let ids: Vec<i64> = found
        .iter()
        .map(|row| row["id"].as_i64().unwrap())
        .collect();
    assert_eq!(ids, [1, 5, 2, 3], "{}", run.stdout);
    for row in found {
        assert!(row["distance"].is_number(), "{row}");
    }
    let distance = |row: usize| found[row]["distance"].as_f64().unwrap();
    assert_eq!(
        (distance(0), distance(2), distance(3)),
        (0.0, 1.0, 2.0),
        "{}",
        run.stdout
    );
    assert!(0.0 < distance(1) && distance(1) < 1.0, "{}", run.stdout);
    assert_eq!(results[1]["result"]["columns"], json!(["id", "v"]));
    let stored = results[1]["result"]["rows"].as_array().unwrap();
    assert_eq!(stored.len(), 5, "{}", run.stdout);
    assert_eq!(numbers(&stored[0]["v"]), [1.0, 0.0, 0.0]);
    assert!(stored[3]["v"].is_null(), "{}", stored[3]);
    assert_eq!(numbers(&stored[4]["v"]), [0.1, 0.2, 0.3]);

    // `.schema` prints the VECTOR column with its clauses in the order they are declared in,
    // and with the limit of 256 partitions that a key declared without one has.
    let schema = run_read(&dir, &store, ".schema t\n").ok();
    let words = schema
        .stdout
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    assert!(
        words.contains("v VECTOR(3) PARTITION_KEY (kind) MAX_PARTITIONS 256 SEARCH_MODE EXACT"),
        "{}",
        schema.stdout
    );

    // What it printed declares the same table again in another store.
    let copy = dir.join("copy");
    run_write(&dir, &copy, &schema.stdout).ok();
    assert_eq!(run_read(&dir, &copy, ".schema t\n").stdout, schema.stdout);
}

#[test]
fn an_indexed_search_runs_through_the_program() {
    let (dir, store) = folder_with_store("an-indexed-search-runs");
    run_write(
        &dir,
        &store,
        "CREATE TABLE passages (id INTEGER PRIMARY KEY, embedding VECTOR(3));\n\
         INSERT INTO passages (id, embedding) VALUES (1, [0.0, 1.0, 0.0]), (2, [1.0, 0.0, 0.0]);\n",
    )
    .ok();

    // The same search asked for INDEXED and then for EXACT: no maintenance cycle has grouped
    // these rows, so INDEXED searches every one of them and both give the same table.
    let search = |mode: &str| {
        format!(
            "SELECT id FROM passages ORDER BY embedding <=> [1.0, 0.0, 0.0] USE VECTOR {mode} \
             LIMIT 2;\n"
        )
    };
    let input = format!("{}{}", search("INDEXED"), search("EXACT"));
    let table = "+----+\n| id |\n+----+\n| 2  |\n| 1  |\n+----+\n(2 rows)\n";
    let document = json!({"result": {"columns": ["id"], "rows": [{"id": 2}, {"id": 1}]}});

    // Reading or writing, for a person and for a program.
    for mode in [&[][..], &["--write"][..]] {
        let mut args = vec![arg(&store)];
        args.extend_from_slice(mode);
        let run = shell(&dir, &args, &input);
        assert_eq!(run.code, Some(0), "{mode:?}: {}", run.stderr);
        assert_eq!(run.errors(), Vec::<&str>::new(), "{mode:?}");
        assert_eq!(run.stdout, format!("{table}{table}"), "{mode:?}");

        args.push("--json");
        let run = shell(&dir, &args, &input);
        assert_eq!(run.code, Some(0), "{mode:?}: {}", run.stderr);
        assert_eq!(
            documents(&run.stdout),
            [document.clone(), document.clone()],
            "{mode:?}"
        );
    }

    // Two vectors outside any IVF under INDEXING_THRESHOLD 1: the index is behind its writes,
    // and INDEXED is refused by name rather than answered as an exact scan.
    let behind = dir.join("behind");
    run_write(
        &dir,
        &behind,
        "CREATE TABLE behind (id INTEGER PRIMARY KEY, v VECTOR(3) INDEXING_THRESHOLD 1);\n\
         INSERT INTO behind (id, v) VALUES (1, [1.0, 0.0, 0.0]), (2, [0.0, 1.0, 0.0]);\n",
    )
    .ok();
    let run = run_json(
        &dir,
        &behind,
        search("INDEXED")
            .replace("passages", "behind")
            .replace("embedding", "v"),
    );
    assert_eq!(run.code, Some(1), "{}", run.stderr);
    let refusals = documents(&run.stderr);
    assert_eq!(refusals.len(), 1, "{}", run.stderr);
    assert_eq!(
        refusals[0]["error"]["detail"]["kind"], "vector_indexed_route_unavailable",
        "{}",
        run.stderr
    );
}

/// What the two tests below search and inspect: a column with a partition for each `kind`, two
/// vectors in each, and no maintenance cycle run.
const KINDS: &str = "\
CREATE TABLE notes (id INTEGER PRIMARY KEY, kind TEXT NOT NULL, v VECTOR(3) PARTITION_KEY (kind));
INSERT INTO notes (id, kind, v)
VALUES (1, 'a', [1.0, 0.0, 0.0]), (2, 'a', [0.0, 1.0, 0.0]), (3, 'b', [-1.0, 0.0, 0.0]),
       (4, 'b', NULL), (5, 'b', [0.1, 0.2, 0.3]);
";

/// The fields of `SHOW VECTOR_INDEXES`, in the order they are printed.
const INDEX_FIELDS: &str = "\
table column dimension quantization vector_count bytes partition_key_columns \
max_partitions live_partitions search_mode declared_indexing_threshold \
effective_indexing_threshold declared_probes declared_compaction_mode \
declared_compaction_change_percent declared_compaction_tombstone_percent \
effective_compaction_mode effective_compaction_change_percent \
effective_compaction_tombstone_percent pending_tuples tombstones \
durable_vector_bytes durable_index_bytes indexed_available maintenance_state \
maintenance_vectors_total maintenance_vectors_done maintenance_vectors_remaining \
unavailable_partitions stalled_partitions broad_route recovery_action";

/// The fields of `SHOW VECTOR_PARTITIONS`, in the order they are printed.
const PARTITION_FIELDS: &str = "\
table column partition_key live_rows pending_tuples tombstones durable_vector_bytes \
durable_index_bytes indexed_available availability_reason maintenance_state \
maintenance_reason maintenance_vectors_total maintenance_vectors_done \
maintenance_vectors_remaining lists probes recovery_action";

#[test]
fn vector_inspection_prints_one_field_to_a_line() {
    let (dir, store) = folder_with_store("vector-inspection-prints");
    let more = "CREATE TABLE other (id INTEGER PRIMARY KEY, w VECTOR(2));\n";
    run_write(&dir, &store, format!("{KINDS}{more}")).ok();

    // Each statement with the fields it prints and, for each row, the values of three of them.
    let indexes = [["notes", "v", "3"], ["other", "w", "2"]];
    let partitions = [
        ["notes", "v", r#"{"kind":"a"}"#],
        ["notes", "v", r#"{"kind":"b"}"#],
        ["other", "w", "{}"],
    ];
    let cases = [
        ("SHOW VECTOR_INDEXES;\n", INDEX_FIELDS, &indexes[..]),
        (
            "SHOW VECTOR_PARTITIONS;\n",
            PARTITION_FIELDS,
            &partitions[..],
        ),
    ];
    for (statement, fields, rows) in cases {
        let fields: Vec<&str> = fields.split(' ').collect();
        // For a person: rows with an empty line between them, each `name: value` lines in the
        // statement's order, and no line too long for a terminal.
        let run = run_read(&dir, &store, statement).ok();
        assert!(
            run.stdout.lines().all(|line| line.chars().count() <= 120),
            "{}",
            run.stdout
        );
        let printed: Vec<Vec<(&str, &str)>> = run
            .stdout
            .split("\n\n")
            .map(|row| {
                row.lines()
                    .filter(|line| !line.starts_with('('))
                    .map(|line| {
                        line.split_once(": ")
                            .unwrap_or_else(|| panic!("not `name: value`: {line:?}"))
                    })
                    .collect::<Vec<_>>()
            })
            .filter(|row| !row.is_empty())
            .collect();
        assert_eq!(printed.len(), rows.len(), "{}", run.stdout);
        for (row, first) in printed.iter().zip(rows) {
            let names: Vec<&str> = row.iter().map(|(name, _)| *name).collect();
            assert_eq!(names, fields, "{}", run.stdout);
            let values: Vec<&str> = row[..3].iter().map(|(_, value)| *value).collect();
            assert_eq!(values, first, "{}", run.stdout);
        }

        // For a program: the usual result document, its columns the same names.
        let run = run_json(&dir, &store, statement).ok();
        let results = documents(&run.stdout);
        assert_eq!(results.len(), 1, "{}", run.stdout);
        assert_eq!(results[0]["result"]["columns"], json!(fields));
        let found = results[0]["result"]["rows"].as_array().unwrap();
        assert_eq!(found.len(), rows.len(), "{}", run.stdout);
        assert_eq!(found[0]["table"], "notes", "{}", run.stdout);
    }
}

#[test]
fn explain_prints_how_each_partition_is_searched() {
    let (dir, store) = folder_with_store("explain-prints");
    run_write(&dir, &store, KINDS).ok();

    // Four vectors in two partitions, far below the 100,000 from which AUTO uses an IVF,
    // so the search asked for under AUTO is the exact one, and none grouped. A line ending in
    // `*` is checked by its name alone: with no IVF the partition has no count of groups
    // to print.
    let lines = [
        "requested_mode: AUTO",
        "resolved_mode: EXACT",
        "effective_indexing_threshold: 100000",
        "aggregate_allowed_vectors: 4",
        r#"partition_key_columns: ["kind"]"#,
        "partitions: 2",
        r#"partition: {"kind":"a"}"#,
        "  route: exact",
        "  lists: *",
        "  probes: *",
        "  live_rows: 2",
        "  unindexed_rows: 2",
        r#"partition: {"kind":"b"}"#,
        "  route: exact",
        "  lists: *",
        "  probes: *",
        "  live_rows: 2",
        "  unindexed_rows: 2",
        "refusal: none",
    ];
    let same = |printed: &[&str]| {
        printed.len() == lines.len()
            && lines.iter().zip(printed).all(|(expected, line)| {
                expected
                    .strip_suffix('*')
                    .map_or(expected == line, |name| line.starts_with(name))
            })
    };
    let search = ".explain SELECT id FROM notes ORDER BY v <=> '[1,0,0]' LIMIT 3\n";

    // The lines and nothing else: the search is not run, so no table of rows is printed.
    let run = run_read(&dir, &store, search).ok();
    assert!(
        same(&run.stdout.lines().collect::<Vec<_>>()),
        "{}",
        run.stdout
    );

    // A statement that reads no stored table is refused in one line; the session goes on.
    let other = ".explain SELECT 1\n";
    let next = "SELECT id FROM notes WHERE id = 5;\n";
    let run = run_read(&dir, &store, format!("{other}{next}"));
    assert_eq!(run.code, Some(1), "{}", run.stderr);
    let refusals: Vec<&str> = run.stderr.lines().collect();
    assert_eq!(refusals.len(), 1, "{}", run.stderr);
    assert!(
        refusals[0].starts_with("Error: ")
            && refusals[0].contains(
                "explaining this statement is not supported in this version of the library"
            ),
        "{}",
        run.stderr
    );
    assert_eq!(tables(&run.stdout), [[["id"], ["5"]]], "{}", run.stdout);

    // For a program: one document that holds the same lines.
    let run = run_json(&dir, &store, search).ok();
    let results = documents(&run.stdout);
    assert_eq!(results.len(), 1, "{}", run.stdout);
    let printed: Vec<&str> = results[0]["explain"]["lines"]
        .as_array()
        .unwrap_or_else(|| panic!("no explain.lines: {}", results[0]))
        .iter()
        .map(|line| line.as_str().unwrap())
        .collect();
    assert!(same(&printed), "{}", run.stdout);
}

#[test]
fn explain_prints_the_path_of_a_statement_and_runs_nothing() {
    let (dir, store) = folder_with_store("explain-prints-the-path");
    let declare = "\
CREATE TABLE notes (id INTEGER PRIMARY KEY, tag TEXT);
CREATE INDEX notes_tag ON notes (tag);
INSERT INTO notes (id, tag) VALUES (1, 'a'), (2, 'b');
";
    run_write(&dir, &store, declare).ok();

    // The path of a read, in the words the library documents.
    let read = run_read(
        &dir,
        &store,
        ".explain SELECT id FROM notes WHERE tag = 'a'\n",
    )
    .ok();
    assert_eq!(read.errors(), Vec::<&str>::new());
    for words in ["IndexScan { index: notes_tag }", "predicates_pushed: [tag]"] {
        assert!(
            read.stdout.contains(words),
            "no `{words}` in:\n{}",
            read.stdout
        );
    }

    // The path of a write is printed and the write is not made, in a session that may write.
    let asked = run_write(
        &dir,
        &store,
        ".explain DELETE FROM notes WHERE id = 1\nSELECT COUNT(*) AS n FROM notes;\n",
    )
    .ok();
    assert_eq!(asked.errors(), Vec::<&str>::new());
    assert!(
        asked.stdout.contains("IndexScan { index: __pk_id }"),
        "{}",
        asked.stdout
    );
    let counted = tables(&asked.stdout);
    let count = counted.last().expect("the count is printed");
    assert_eq!(count.last().unwrap(), &["2"], "{}", asked.stdout);

    // The command is listed in the help.
    let help = run_read(&dir, &store, ".help\n");
    assert!(
        help.stdout.lines().any(|line| line.starts_with(".explain")),
        "{}",
        help.stdout
    );
}

#[test]
fn a_cell_70000_characters_wide_is_printed_without_a_panic() {
    let (dir, store) = folder_with_store("a-cell-70000-characters-wide");

    // This test is the writer, and holds the store until the end; the shell reads beside it.
    let writer = Database::open(&store).unwrap();
    run_sql(
        &writer,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
    );
    writer
        .execute(
            "INSERT INTO notes (id, body) VALUES ($id, $body)",
            &params! { "id" => 4_242_421_i64, "body" => "x".repeat(70_000) },
        )
        .unwrap();

    // `shell` itself fails the test on a panic; a panic also ends the program with 101.
    let run = run_read(&dir, &store, SELECT_NOTES).ok();
    assert_eq!(run.errors(), Vec::<&str>::new());
    // The row is printed: its other cell is there, however the wide one is shown.
    assert!(
        run.stdout.contains("4242421"),
        "the row's id is not in the {} bytes printed",
        run.stdout.len()
    );
    assert!(
        run.stdout.contains("(1 row)"),
        "no count of rows is printed"
    );
}

/// A closed store of `rows` notes at `dir/name`.
fn notes_store(dir: &Path, name: &str, rows: u32) -> PathBuf {
    let store = dir.join(name);
    let mut sql = format!("{CREATE_NOTES}BEGIN;\n");
    for id in 1..=rows {
        sql += &format!("INSERT INTO notes (id, body) VALUES ({id}, 'row {id}');\n");
    }
    run_write(dir, &store, sql + "COMMIT;\n").ok();
    store
}

/// Every file of a store folder with its bytes.
fn files(store: &Path) -> Vec<(String, Vec<u8>)> {
    let read = |name: String| (std::fs::read(store.join(&name)).unwrap_or_default(), name);
    listing(store)
        .into_iter()
        .map(read)
        .map(|(b, n)| (n, b))
        .collect()
}

#[test]
fn diagnose_changes_nothing_and_a_reset_is_advised_only_for_a_damaged_store() {
    let dir = folder("diagnose-and-damage");
    let store = notes_store(&dir, "store", 300);
    let kept = files(&store);
    let key = r#"{"column":"id","value":{"Int64":1}}"#;
    let healthy = [
        vec!["diagnose", "store"],
        vec![
            "inspect",
            "key",
            "store",
            "--table",
            "nope",
            "--key-json",
            key,
        ],
        vec!["store"],
    ];
    for args in healthy {
        let run = shell(&dir, &args, "SELECT * FROM nope;\n");
        let said = run.stdout + &run.stderr;
        assert!(
            !said.contains("reset"),
            "{args:?} told a healthy store to reset: {said}"
        );
    }
    assert!(files(&store) == kept, "diagnose and reads change no byte");

    // One byte of one stored row is damaged: the problem is named, with the way on.
    let mut data = std::fs::read(store.join("data")).unwrap();
    let row = data.windows(7).position(|w| w == b"row 150").unwrap();
    data[row] ^= 0xFF;
    std::fs::write(store.join("data"), &data).unwrap();
    let kept = files(&store);
    for args in [vec!["diagnose", arg(&store)], vec![arg(&store)]] {
        let run = shell(&dir, &args, SELECT_NOTES);
        let said = run.stderr;
        assert_eq!(run.code, Some(1), "{args:?}: {said}");
        assert!(
            said.contains("corrupt") && !said.contains("reads cleanly"),
            "{said}"
        );
        let diagnose = said.find("contextdb diagnose");
        assert!(
            diagnose.is_some() && diagnose < said.find("contextdb reset"),
            "damage names diagnose, then reset: {said}"
        );
    }
    assert!(
        files(&store) == kept,
        "a read of a damaged store changes no byte"
    );
}

/// Damaged vector data is reported as damaged by diagnose, which changes no byte; a memory
/// refusal is told as neither clean nor corrupt.
#[test]
fn diagnose_reports_damaged_vector_data_and_a_memory_refusal_as_neither() {
    let (dir, store) = folder_with_store("diagnose-vectors");
    let rows: Vec<String> = (0..40)
        .map(|n| {
            let v: Vec<String> = (0..8).map(|i| format!("{}.5", 1000 + n * 8 + i)).collect();
            format!("({n}, [{}])", v.join(", "))
        })
        .collect();
    let make = "CREATE TABLE t (id INTEGER PRIMARY KEY, v VECTOR(8));\n";
    run_write(
        &dir,
        &store,
        format!("{make}INSERT INTO t (id, v) VALUES {};\n", rows.join(", ")),
    )
    .ok();
    let clean = shell(&dir, &["diagnose", arg(&store)], "");
    assert_eq!(
        clean.code,
        Some(0),
        "a store with vectors reads clean: {}",
        clean.stderr
    );
    // A memory refusal is neither clean nor corrupt.
    let ready = opening::reader_ready_limit(&store, 0).to_string();
    let tight = shell(
        &dir,
        &["diagnose", arg(&store), "--read-memory", &ready],
        "",
    );
    let said = tight.stderr;
    assert_ne!(tight.code, Some(0), "{said}");
    assert!(
        said.contains("memory_limit") || said.contains("memory"),
        "{said}"
    );
    assert!(
        !said.contains("corrupt") && !said.contains("reads cleanly"),
        "{said}"
    );

    // One byte of one stored vector is damaged.
    let mut data = std::fs::read(store.join("data")).unwrap();
    let at: Vec<u8> = 1123.5_f32.to_le_bytes().to_vec();
    let at = data
        .windows(4)
        .position(|w| w == at)
        .expect("a vector is stored as its floats");
    data[at] ^= 0xFF;
    std::fs::write(store.join("data"), &data).unwrap();
    let kept = files(&store);
    let run = shell(&dir, &["diagnose", arg(&store)], "");
    let said = run.stderr;
    assert_ne!(
        run.code,
        Some(0),
        "damaged vector data is not clean: {said}"
    );
    assert!(
        said.contains("corrupt") && !said.contains("reads cleanly"),
        "{said}"
    );
    assert!(
        files(&store) == kept,
        "diagnose of damaged vector data changes no byte"
    );
}

/// Diagnose of a sound store says it reads cleanly and names the store's format: the number
/// and the release that marked it, as a reader of the store is told them.
#[test]
fn diagnose_of_a_sound_store_says_it_reads_cleanly_and_names_its_format() {
    let dir = folder("diagnose-format");
    let store = notes_store(&dir, "store", 3);
    let read = contextdb::ReadSession::open(&store, Default::default()).unwrap();
    let format = read.store_format().unwrap();
    drop(read);
    let made = "a store this build makes carries format 1 and the release that made it";
    assert!(
        format.number == 1 && !format.release.is_empty(),
        "{made}: {format:?}"
    );
    let run = shell(&dir, &["diagnose", arg(&store)], "");
    let said = run.stderr;
    assert_eq!(
        run.code,
        Some(0),
        "a sound store is diagnosed clean: {said}"
    );
    let named = [
        arg(&store),
        "reads cleanly",
        &format!("format {}", format.number),
        &format!("contextdb {}", format.release),
    ];
    for part in named {
        assert!(said.contains(part), "diagnose names {part:?}: {said}");
    }
}

#[test]
fn every_command_help_lists_its_arguments_and_matches_the_usage_a_wrong_call_prints() {
    let dir = folder("help-matches-usage");
    let (path, force) = ("<PATH>", "--force");
    for (command, listed) in [
        (vec!["purge"], vec![path, "--table", force]),
        (vec!["reset"], vec![path, force]),
        (vec!["diagnose"], vec![path]),
        (vec!["snapshot", "export"], vec![path, "<ARTIFACT>"]),
        (
            vec!["inspect", "key"],
            vec![path, "--table", "--key-json", "--column"],
        ),
        (vec!["inspect", "blob"], vec![path, "--hash"]),
        (vec!["inspect", "sync-apply-state"], vec![path]),
    ] {
        let help = shell(&dir, &[&command[..], &["--help"]].concat(), "").stdout;
        assert!(
            listed
                .iter()
                .all(|w| help.lines().any(|l| l.trim().starts_with(w))),
            "{command:?} describes {listed:?} (a usage line is not that):\n{help}"
        );
        let usage = help.lines().find(|l| l.starts_with("Usage:")).unwrap();
        let usage = usage.replace(" [OPTIONS]", "");
        let wrong = shell(&dir, &command, "");
        assert!(
            wrong.code == Some(2) && wrong.stderr.contains(&usage),
            "{usage}:\n{}",
            wrong.stderr
        );
    }
    let top = shell(&dir, &["--help"], "").stdout;
    for word in [
        "purge",
        "snapshot",
        "inspect",
        "diagnose",
        "reset",
        "--write",
        "--read-work",
    ] {
        assert!(
            top.contains(word),
            "the program's --help lists {word}:\n{top}"
        );
    }
    assert!(
        !top.contains("repair"),
        "repair is gone from the command tree:\n{top}"
    );
}

#[test]
fn compact_runs_to_the_end_and_stops_for_a_reader() {
    let (dir, store) = folder_with_store("compact-to-the-end");
    let row = |i| format!("INSERT INTO notes VALUES ({i}, '{}');\n", "x".repeat(6000));
    // Half of 2,000 large rows deleted from the low end: once leaves a delete empties join, the
    // pass still has pages to move past its first step, where the next compact meets the reader.
    let sql = (1..=2000).map(row).collect::<String>();
    let free = format!("{CREATE_NOTES}BEGIN;\n{sql}COMMIT;\nDELETE FROM notes WHERE id < 1001;\n");
    run_write(&dir, &store, free);
    let cycle = |input: &str| {
        let run = shell(&dir, &[arg(&store), "--write", "--json"], input);
        documents(&run.stdout).pop().unwrap()["maintenance_cycle"].clone()
    };
    let one = cycle(".maintenance compact 1\n");
    let stepped = one["compacted_pages"].as_u64() <= Some(256) && one["work_remaining"] == true;
    assert!(stepped, "compact report {one}");
    let held = cycle("DECLARE c CURSOR FOR SELECT id FROM notes;\n.maintenance compact\n");
    assert_eq!(
        held["compaction_waiting_on"], "Readers",
        "an open cursor keeps its view: stop"
    );
    assert_eq!(
        held["work_remaining"], true,
        "a stop for a reader leaves work owed"
    );
    // With the reader gone the next compact moves the pages that were left and reaches the end;
    // how many depends on where pages were placed. No disk limit is set, so nothing was refused.
    let rest = cycle(".maintenance compact\n");
    assert!(
        rest["compacted_pages"].as_u64() >= Some(1) && rest["work_remaining"] == false,
        "the pages left move, then the pass ends: {rest}"
    );
    assert_ne!(
        rest["compaction_disk_refused"], true,
        "no room was refused: {rest}"
    );
    // A later compact has nothing left, and a session that moves nothing, or does nothing,
    // leaves the file as it was.
    let length = || std::fs::metadata(store.join("data")).unwrap().len();
    let ended = length();
    let all = cycle(".maintenance compact\n");
    assert!(
        all["compacted_pages"].as_u64() == Some(0) && all["work_remaining"] == false,
        "compact report {all}"
    );
    assert_eq!(
        length(),
        ended,
        "a compact that moved nothing grew the file"
    );
    run_write(&dir, &store, "");
    assert_eq!(length(), ended, "an empty writing session changed the file");
}

#[test]
fn inspect_key_values_may_come_in_any_order_and_the_versions_say_if_more_exist() {
    let (dir, store) = folder_with_store("inspect-key-order");
    let make = "CREATE TABLE p (a INT, b INT, body TEXT, PRIMARY KEY (a, b));\n";
    run_write(
        &dir,
        &store,
        format!(
            "{make}INSERT INTO p VALUES (1, 2, 'first');\nUPDATE p SET body = 'second' WHERE a = 1;\n"
        ),
    );
    let key = |(c, v): (&str, i32), (r, w): (&str, i32)| {
        let json = format!(
            r#"{{"column":"{c}","value":{{"Int64":{v}}},"rest":[["{r}",{{"Int64":{w}}}]]}}"#
        );
        shell(
            &dir,
            &[
                "inspect",
                "key",
                arg(&store),
                "--table",
                "p",
                "--key-json",
                &json,
            ],
            "",
        )
        .stdout
    };
    let (in_order, swapped) = (key(("a", 1), ("b", 2)), key(("b", 2), ("a", 1)));
    assert_eq!(
        in_order, swapped,
        "values named out of key order read the same row"
    );
    let upper = key(("A", 1), ("B", 2));
    assert_eq!(
        in_order, upper,
        "a key named in upper case reads the row and its versions"
    );
    for want in ["replaced_by_commit", "first", "second", "has_more: false"] {
        assert!(
            in_order.contains(want),
            "the row and its versions are printed with {want}: {in_order}"
        );
    }

    // --column is repeatable and --json prints both columns; a key that is not
    // {column, value, rest} (a bare uuid, an {"id": ...} map, a pair list) is refused.
    let inspect = |extra: &[&str], json: &str| {
        let mut args = vec![
            "inspect",
            "key",
            arg(&store),
            "--table",
            "p",
            "--key-json",
            json,
        ];
        args.extend_from_slice(extra);
        shell(&dir, &args, "")
    };
    let first = r#"{"column":"a","value":{"Int64":1},"rest":[["b",{"Int64":2}]]}"#;
    let run = inspect(&["--column", "a", "--column", "body", "--json"], first).ok();
    let printed = documents(&run.stdout);
    let columns = &printed[0]["result"]["columns"];
    assert_eq!(
        columns,
        &json!(["a", "body"]),
        "both --column flags select: {}",
        run.stdout
    );
    for wrong in [
        r#""550e8400-e29b-41d4-a716-446655440000""#,
        r#"{"id":{"Int64":1}}"#,
        r#"[["a",{"Int64":1}],["b",{"Int64":2}]]"#,
    ] {
        let run = inspect(&[], wrong);
        assert_ne!(
            run.code,
            Some(0),
            "{wrong} is not a key and is refused: {}",
            run.stdout
        );
        assert!(
            run.stdout.is_empty(),
            "a refused key prints no row: {}",
            run.stdout
        );
        assert!(!run.stderr.is_empty(), "the refusal is said: {wrong}");
    }
}

#[test]
fn inspect_key_reads_one_row_whatever_the_stores_size() {
    let dir = folder("inspect-reads-one-row");
    let key = r#"{"column":"id","value":{"Int64":5}}"#;
    for rows in [10, 2000] {
        let store = notes_store(&dir, &format!("rows-{rows}"), rows);
        // One row read is all the work the session may do; reading the table would exceed it.
        let read = ["--read-work", "1", "inspect", "key", arg(&store)];
        let inspect = &[&read[..], &["--table", "notes", "--key-json", key]].concat();
        let mode = |m| std::fs::set_permissions(store.join("readers"), Mode::from_mode(m)).unwrap();
        mode(0o555);
        let run = shell(&dir, inspect, "");
        assert!(
            run.code == Some(0) && run.stdout.contains("row 5"),
            "a store folder that cannot be written is read: {rows}: {}",
            run.stderr
        );
        mode(0o755);
        let _writer = Database::open(&store).unwrap();
        mode(0o555);
        let held = format!("a writer holds the store at {}", store.display());
        let refused = shell(&dir, inspect, "").stderr;
        assert!(refused.contains(&held), "{refused}");
        mode(0o755);
        let scan = shell(
            &dir,
            &["--read-work", "1", arg(&store)],
            "SELECT * FROM notes;\n",
        );
        assert_eq!(
            scan.code,
            Some(1),
            "reading the table exceeds the limit: {}",
            scan.stderr
        );
    }
}

#[test]
fn a_cursor_session_prints_and_refuses_by_its_documented_contract() {
    let dir = folder("a-cursor-session");
    let store = notes_store(&dir, "store", 2);
    let declare = "DECLARE c CURSOR FOR SELECT id FROM notes ORDER BY id;\n";
    let after = "FETCH c;\nFETCH 5 IN c;\nFETCH NEXT FROM c;\nCLOSE c;\nFETCH c;\nDECLARE w CURSOR FOR INSERT INTO notes VALUES (3, 'x');\nDECLARE e CURSOR FOR EXPLAIN SELECT 1;\n";
    let run = shell(
        &dir,
        &[arg(&store), "--json"],
        format!("{declare}{declare}{after}"),
    );
    // FETCH with no count gives one row; a finished cursor keeps its name and gives empty
    // pages until CLOSE.
    let pages: Vec<Json> = documents(&run.stdout)
        .iter()
        .filter_map(|document| Some(document.get("cursor")?["rows"].clone()))
        .collect();
    assert_eq!(
        pages,
        [json!([{"id": 1}]), json!([{"id": 2}]), json!([])],
        "a second DECLARE is refused, so the cursor keeps its place: {}",
        run.stdout
    );
    let kinds = "cursor_already_open cursor_not_found write_requires_flag cursor_invalid_statement";
    for kind in kinds.split_whitespace() {
        let said = run.stderr.contains(&format!("\"kind\":\"{kind}\""));
        assert!(said, "{kind} is the kind of a refusal: {}", run.stderr);
    }
    let usage = "\"class\":\"usage\",\"detail\":{\"kind\":\"cursor_invalid_statement\"";
    assert!(
        run.stderr.contains(usage),
        "a statement no cursor reads is misuse: {}",
        run.stderr
    );
    // Cursor statements are read as PostgreSQL reads them: comments, nested ones too, are
    // skipped, a bare name is folded to lower case and a quoted one is kept exactly.
    let read = "/* application */ DECLARE c CURSOR FOR SELECT id FROM notes ORDER BY id;\n\
                FETCH /* next */ FROM c;\nCLOSE -- done\n/* a /* nested */ comment */ c;\n\
                DECLARE \"my cursor\" CURSOR FOR SELECT id FROM notes ORDER BY id;\n\
                FETCH 2 FROM \"my cursor\";\nCLOSE \"my cursor\";\n\
                DECLARE Big CURSOR FOR SELECT id FROM notes ORDER BY id;\nFETCH \"big\";\n";
    let run = shell(&dir, &[arg(&store), "--json"], read);
    assert_eq!(run.code, Some(0), "{}", run.stderr);
    let pages: Vec<Json> = documents(&run.stdout)
        .iter()
        .filter_map(|document| Some(document.get("cursor")?["rows"].clone()))
        .collect();
    let (one, two) = (json!([{"id": 1}]), json!([{"id": 1}, {"id": 2}]));
    assert_eq!(pages, [one.clone(), two, one.clone()], "{}", run.stdout);
    // Block comments nest when statements are split too: one page and nothing else.
    let nested = "FETCH /* outer /* inner */ ; SELECT id FROM notes; */ FROM c;\n";
    let run = shell(&dir, &[arg(&store), "--json"], format!("{declare}{nested}"));
    let printed = documents(&run.stdout);
    assert_eq!(printed.len(), 2, "{}{}", run.stdout, run.stderr);
    assert_eq!(printed[1]["cursor"]["rows"], one, "{}", run.stdout);
    let write = [arg(&store), "--write"];
    let missing = r#"cursor "nope" does not exist"#;
    for (args, input, said) in [
        (
            &write[..],
            format!("BEGIN;\n{declare}"),
            &["a cursor reads committed data only; COMMIT or ROLLBACK first"][..],
        ),
        (
            &write,
            format!("{declare}BEGIN;\n"),
            &["a cursor is open and reads committed data only; CLOSE it first"],
        ),
        (
            &write[..1],
            "DECLARE s SCROLL CURSOR FOR SELECT id FROM notes;\n".into(),
            &["SCROLL cursors are not supported"],
        ),
        (
            &write[..1],
            "DECLARE h CURSOR WITH HOLD FOR SELECT id FROM notes;\n".into(),
            &["WITH HOLD is not supported: a cursor cannot be open while a transaction is"],
        ),
        (&write[..1], "FETCH nope;\n".into(), &[missing]),
        (
            &write[..1],
            "DECLARE \"Big\" CURSOR FOR SELECT id FROM notes;\nFETCH big;\n".into(),
            &[r#"cursor "big" does not exist"#],
        ),
        (
            &write[..1],
            "DECLARE \"a\"\"b\" CURSOR FOR SELECT id FROM notes;\nCLOSE \"a\"\"b\";\nFETCH \"a\"\"b\";\n"
                .into(),
            &["CLOSE CURSOR", r#"cursor "a"b" does not exist"#],
        ),
        // A malformed word refuses the whole statement before it changes anything.
        (
            &write[..1],
            format!("{declare}CLOSE ALL \"\" trailing;\nFETCH c;\n"),
            &["zero-length delimited identifier", "has_more: true"],
        ),
        // The input's unended last statement is read too.
        (
            &write[..1],
            format!("{declare}FETCH \"c"),
            &["unterminated quoted identifier"],
        ),
        (
            &write[..1],
            format!("{declare}FETCH c /* open"),
            &["unterminated /* comment"],
        ),
        // CLOSE ALL leaves a transaction as it was, and CLOSE of an unknown name changes nothing.
        (
            &write,
            "BEGIN;\nINSERT INTO notes (id, body) VALUES (3, 'kept');\nCLOSE ALL;\nCLOSE nope;\nCOMMIT;\nSELECT body FROM notes WHERE id = 3;\n".into(),
            &["CLOSE CURSOR", missing, "kept"],
        ),
        (
            &write[..1],
            "CLOSE ALL;\nCLOSE nope;\nSELECT body FROM notes WHERE id = 1;\n".into(),
            &["CLOSE CURSOR", missing, "row 1"],
        ),
    ] {
        let run = shell(&dir, args, input);
        assert_eq!(run.code, Some(1), "one statement is refused: {}", run.stderr);
        assert_eq!(run.errors().len(), 1, "{}", run.stderr);
        let printed = format!("{}{}", run.stdout, run.stderr);
        for said in said {
            assert!(printed.contains(said), "{said}: {printed}");
        }
        assert!(!printed.contains("warning:"), "{printed}");
    }
}

/// A piped writing shell idle on its input closes the store on Ctrl-C and exits 130 (section 7).
/// What tells a closed store from one left open: the next run's first write lands at once, where
/// after an exit with the store open it is refused while free space is being found.
#[test]
fn an_interrupt_while_a_piped_writing_shell_waits_closes_the_store() {
    let (dir, store) = folder_with_store("interrupt-idle-writer");
    run_write(&dir, &store, CREATE_NOTES).ok();
    let mut writer = piped(&dir, &[arg(&store), "--write", "--json"]);
    let (mut input, mut line) = (writer.stdin.take().unwrap(), String::new());
    let mut output = BufReader::new(writer.stdout.take().unwrap());
    input
        .write_all(b"INSERT INTO notes (id, body) VALUES (1, 'a');\n")
        .unwrap();
    let answered = output.read_line(&mut line).unwrap() > 0;
    let exit = (answered, interrupt(&writer), writer.wait().unwrap().code());
    let said = "the shell answered, waited on its input, and exits 130 on the interrupt";
    assert_eq!(exit, (true, true, Some(130)), "{said}");
    let args = [arg(&store), "--write", "--disk-limit", "32M"];
    let next = shell(
        &dir,
        &args,
        "INSERT INTO notes (id, body) VALUES (2, 'b');\n",
    );
    let said = "the store was closed: the next run's first write lands at once";
    assert_eq!(next.code, Some(0), "{said}: {}", next.stderr);
}

/// M6: with no transaction open a writing shell sends SELECT, WITH and a SHOW that is not a
/// setting to its read session and everything else to the writer, before either charges it.
/// Its reads have no row ceiling.
#[test]
fn a_writing_shell_sends_each_statement_to_the_session_that_answers_it() {
    let (dir, store) = folder_with_store("which-session");
    let rows: Vec<String> = (1000..=1500).map(|n| format!("({n}, 'n')")).collect();
    let input = format!(
        "{CREATE_NOTES}SET MEMORY_LIMIT 64M;\nSHOW MEMORY_LIMIT;\n\
         WITH n AS (SELECT id FROM notes) SELECT id FROM n;\nSHOW MEMORY_LIMIT;\n\
         INSERT INTO notes (id, body) VALUES (1, '{}');\n\
         INSERT INTO notes (id, body) VALUES {};\n\
         SELECT id FROM notes WHERE id >= 1000;\n",
        "x".repeat(6 << 20),
        rows.join(", ")
    );
    let run = shell(&dir, &[arg(&store), "--write", "--json"], input);
    assert!(run.code == Some(0), "6 MiB is the writer's: {}", run.stderr);
    let results: Vec<Json> = documents(&run.stdout)
        .iter()
        .filter_map(|document| Some(document.get("result")?["rows"].clone()))
        .collect();
    assert_eq!(
        results[0][0]["limit"],
        json!(64 << 20),
        "SHOW reads what SET set"
    );
    // The read session shares the writer's statement record, whose lines the writer pays for.
    let line = 144 + "WITH n AS (SELECT id FROM notes) SELECT id FROM n".len() as u64;
    let used = |at: usize| {
        results[at][0]["used"]
            .as_u64()
            .expect("SHOW gives used bytes")
    };
    assert_eq!(
        used(2),
        used(0) + line,
        "a WITH leaves only its statement line charged to the writer"
    );
    // The WITH is the read session's: under a one-row read limit its two rows are refused,
    // where the writer would give both.
    let (dir, store) = folder_with_store("which-session-rows");
    let input = format!(
        "{CREATE_NOTES}INSERT INTO notes (id, body) VALUES (1, 'a'), (2, 'b');\n\
         WITH n AS (SELECT id FROM notes) SELECT id FROM n;\n"
    );
    let args = [arg(&store), "--write", "--json", "--read-result-rows", "1"];
    let run = shell(&dir, &args, input);
    let refusal = documents(&run.stderr)
        .into_iter()
        .find_map(|document| document.get("error").cloned())
        .unwrap_or_else(|| panic!("the WITH was not refused: {}", run.stdout));
    let with = "WITH n AS (SELECT id FROM notes) SELECT id FROM n";
    assert_eq!(
        (&refusal["detail"]["kind"], &refusal["detail"]["statement"]),
        (&json!("read_limit_exceeded"), &json!(with)),
        "the WITH ran on the read session: {}",
        run.stderr
    );
    assert_eq!(
        results[3].as_array().map(Vec::len),
        Some(501),
        "all 501 rows print"
    );
}

/// Ctrl-C in an open transaction exits 130 after the rollback: the row was never committed.
#[test]
fn an_interrupt_inside_a_transaction_exits_130_and_the_row_is_not_kept() {
    let (dir, store) = folder_with_store("interrupt-open-transaction");
    run_write(&dir, &store, CREATE_NOTES).ok();
    let mut writer = piped(&dir, &[arg(&store), "--write", "--json"]);
    let (mut input, mut line) = (writer.stdin.take().unwrap(), String::new());
    let mut output = BufReader::new(writer.stdout.take().unwrap());
    let both = b"BEGIN;\nINSERT INTO notes (id, body) VALUES (1, 'a');\n";
    input.write_all(both).unwrap();
    // The answers are read, so the insert has run before the signal is sent.
    let mut answered = 0;
    while answered < 2 && output.read_line(&mut line).unwrap() > 0 {
        answered += 1;
    }
    let exit = (answered, interrupt(&writer), writer.wait().unwrap().code());
    assert_eq!(exit, (2, true, Some(130)), "{line}");
    let run = run_read(&dir, &store, SELECT_NOTES).ok();
    assert!(
        tables(&run.stdout).iter().all(|t| t.len() <= 1),
        "an interrupted transaction was rolled back: {}",
        run.stdout
    );
}

/// --maintenance-poll-ms takes milliseconds, is kept with the store, and omitting it keeps it.
#[test]
fn the_maintenance_poll_interval_is_set_in_milliseconds_and_kept_when_omitted() {
    let (dir, store) = folder_with_store("maintenance-poll-persists");
    let args = [arg(&store), "--write", "--maintenance-poll-ms", "2500"];
    shell(&dir, &args, CREATE_NOTES).ok();
    let show = "SHOW MAINTENANCE_POLL_INTERVAL;\n";
    for args in [
        vec![arg(&store), "--json"],
        vec![arg(&store), "--write", "--json"],
    ] {
        let run = shell(&dir, &args, show).ok();
        let rows = &documents(&run.stdout)[0]["result"]["rows"];
        assert_eq!(
            rows[0]["milliseconds"],
            json!(2500),
            "{args:?}: {}",
            run.stdout
        );
    }
}

/// The shell binds no parameters: a statement naming one is refused, and values are literals.
#[test]
fn a_statement_with_a_parameter_is_refused_and_a_literal_is_required() {
    let (dir, store) = folder_with_store("no-parameter-binding");
    let input =
        format!("{CREATE_NOTES}INSERT INTO notes (id, body) VALUES ($id, 'x');\n{SELECT_NOTES}");
    let run = run_write(&dir, &store, input);
    assert_eq!(run.code, Some(1), "{}", run.stderr);
    assert_eq!(run.errors().len(), 1, "{}", run.stderr);
    assert!(
        !run.stdout.contains("| 1"),
        "no row was written: {}",
        run.stdout
    );
}

/// Limits: SET is a write and SHOW a read; a disk limit given at open is the store's and is
/// remembered, and a limit below the file's size is told as one the file is over; SET
/// MEMORY_LIMIT recovers a session after a memory refusal without erasing the earlier error.
#[test]
fn the_limits_are_set_by_a_writer_shown_by_a_reader_and_recover_a_refused_session() {
    let (dir, store) = folder_with_store("limit-statements");
    run_write(&dir, &store, CREATE_NOTES).ok();
    let run = run_read(
        &dir,
        &store,
        "SET DISK_LIMIT '1G';\nSET MEMORY_LIMIT '512M';\nSHOW DISK_LIMIT;\n",
    );
    assert_eq!(run.code, Some(1), "{}", run.stderr);
    let errors = run.errors();
    assert!(
        errors.len() == 2 && errors.iter().all(|e| e.contains("--write")),
        "both SETs need --write: {}",
        run.stderr
    );
    assert!(
        run.stdout.contains("limit"),
        "SHOW DISK_LIMIT reads: {}",
        run.stdout
    );
    let shown = |flags: &[&str]| {
        let args = [&[arg(&store), "--write", "--json"], flags].concat();
        let run = shell(&dir, &args, "SHOW DISK_LIMIT;\n").ok();
        documents(&run.stdout)[0]["result"]["rows"][0]["limit"].clone()
    };
    for (flag, limit) in [
        ("1G", json!(1_073_741_824_u64)),
        ("unlimited", json!("unlimited")),
    ] {
        assert_eq!(
            shown(&["--disk-limit", flag]),
            limit,
            "--disk-limit sets the store's"
        );
        assert_eq!(shown(&[]), limit, "the store remembers --disk-limit {flag}");
    }
    for set in [
        "SET DISK_LIMIT '1K';\n",
        "SHOW /* the limit */ DISK_LIMIT;\n",
    ] {
        let run = run_write(&dir, &store, set).ok();
        assert!(
            run.stderr.contains("the file is already over this limit"),
            "{set}: {}",
            run.stderr
        );
    }
    // A SELECT whose columns are named as a limit's row is no limit: nothing is noted after it.
    let run = run_read(
        &dir,
        &store,
        "SELECT 1 AS limit, 2 AS used, 0 AS available;\n",
    )
    .ok();
    assert!(!run.stderr.contains("limit"), "{}", run.stderr);
}

/// A last statement without `;` still runs; an unclosed `/*` fails loudly rather than being dropped.
#[test]
fn input_ending_without_a_semicolon_runs_and_an_unclosed_comment_fails_loudly() {
    let (dir, store) = folder_with_store("input-end");
    let seed = "INSERT INTO notes (id, body) VALUES (1, 'first'), (2, 'second');\n";
    run_write(&dir, &store, format!("{CREATE_NOTES}{seed}")).ok();
    let run = run_read(&dir, &store, "SELECT id, body FROM notes ORDER BY id");
    assert_eq!(run.code, Some(0), "{}", run.stderr);
    assert_eq!(
        run.stdout, TWO_NOTES,
        "the open statement runs at end of input"
    );
    let run = run_read(&dir, &store, "SELECT id FROM notes /* never closed");
    assert_eq!(run.code, Some(1), "{}", run.stderr);
    assert_eq!(run.errors().len(), 1, "one error says it: {}", run.stderr);
    assert!(
        run.stdout.is_empty(),
        "nothing is silently run: {}",
        run.stdout
    );
}

#[test]
fn definition_files_run_the_camera_walkthrough_with_no_rust() {
    let dir = folder("definition-walkthrough");
    let files = [
        ("base.sql", "CREATE TABLE camera_checks (id INTEGER PRIMARY KEY, missed_checks INTEGER NOT NULL, notes TEXT);\n"),
        ("camera.sql", "CREATE FUNCTION fill_camera_note AS 'UPDATE camera_checks SET notes = ''Check camera connection'' WHERE id = $camera_checks.id AND missed_checks >= 3 AND notes IS NULL';
CREATE TRIGGER note_on_insert AFTER INSERT ON camera_checks FOR EACH ROW EXECUTE FUNCTION fill_camera_note();
CREATE EVENT TYPE check_added WHEN INSERT ON camera_checks;
CREATE SINK audit_log;
CREATE SINK alert_desk;
CREATE ROUTE to_audit EVENT check_added TO audit_log;
CREATE ROUTE to_alerts EVENT check_added TO alert_desk;
"),
        ("site.sql", "CREATE OR REPLACE FUNCTION fill_camera_note AS 'UPDATE camera_checks SET notes = ''Inspect camera cable'' WHERE id = $camera_checks.id AND missed_checks >= 3 AND notes IS NULL';\n"),
    ];
    for (name, text) in files {
        std::fs::write(dir.join(name), text).unwrap();
    }
    let with = |store: &str, names: &[&str], input: &str| {
        let mut args = vec![store, "--write"];
        names
            .iter()
            .for_each(|name| args.extend(["--definition", name]));
        shell(&dir, &args, input)
    };
    let insert = |id: u32, missed: u32| {
        format!("INSERT INTO camera_checks (id, missed_checks) VALUES ({id}, {missed});\n")
    };
    let notes = "SELECT id, notes FROM camera_checks ORDER BY id;\n";
    let events = "SHOW EVENTS WHERE type = 'row.insert';\n";
    // The table alone keeps the row as written and saves no row event.
    let run = with(
        "plain",
        &["base.sql"],
        &format!("{}{notes}{events}", insert(7, 4)),
    )
    .ok();
    assert_eq!(tables(&run.stdout)[0], [["id", "notes"], ["7", "NULL"]]);
    assert!(!run.stdout.contains("row.insert"), "{}", run.stdout);
    // With the camera's definitions the note comes with the row, in the same commit.
    let camera = ["base.sql", "camera.sql"];
    let run = with(
        "store",
        &camera,
        &format!("{}{notes}{events}", insert(7, 4)),
    )
    .ok();
    let printed = tables(&run.stdout);
    assert_eq!(
        printed[0],
        [["id", "notes"], ["7", "Check camera connection"]]
    );
    assert!(
        run.stdout.contains("row.insert"),
        "a row event: {}",
        run.stdout
    );
    // The site's text replaces the camera's; row 7 keeps its note.
    let site = ["base.sql", "camera.sql", "site.sql"];
    let run = with("store", &site, &format!("{}{notes}", insert(8, 3))).ok();
    let rows = [
        ["id", "notes"],
        ["7", "Check camera connection"],
        ["8", "Inspect camera cable"],
    ];
    assert_eq!(tables(&run.stdout), [rows]);
    // Without site.sql the camera's text is back for row 9; rows 7 and 8 keep their notes.
    let run = with("store", &camera, &format!("{}{notes}", insert(9, 6))).ok();
    let printed = tables(&run.stdout);
    assert_eq!(
        printed[0][2..],
        [
            ["8", "Inspect camera cable"],
            ["9", "Check camera connection"]
        ]
    );
    // A definition needs --write, and a file that cannot be read ends the run with status 2
    // before the store is opened.
    for args in [
        &["store", "--definition", "base.sql"][..],
        &["store", "--write", "--definition", "missing.sql"],
    ] {
        let run = shell(&dir, args, "");
        assert_eq!(run.code, Some(2), "{args:?}: {}", run.stderr);
    }
    // So do two files of one name.
    let run = with("store", &["base.sql", "./base.sql"], "");
    assert_eq!(run.code, Some(2), "{}", run.stderr);
    assert!(
        run.stderr
            .contains("two definition files are named 'base.sql'"),
        "{}",
        run.stderr
    );
    // A refused definition refuses the open and names its file and line.
    std::fs::write(
        dir.join("broken.sql"),
        "CREATE SINK extra;\nCREATE ROUTE r EVENT nothing TO extra;\n",
    )
    .unwrap();
    let run = with("store", &["base.sql", "broken.sql"], "");
    assert_eq!(run.code, Some(1), "{}", run.stderr);
    assert!(
        run.stderr
            .contains("broken.sql, line 2: event type 'nothing' does not exist"),
        "{}",
        run.stderr
    );
}
