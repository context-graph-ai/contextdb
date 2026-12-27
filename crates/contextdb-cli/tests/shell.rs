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
    finish_shell(child, input)
}

/// Each concurrent job charges its stack to the writer. Let opening work finish before
/// measuring memory, then run the statements on that same writer.
fn after_maintenance(dir: &Path, store: &Path, input: impl AsRef<[u8]>) -> Run {
    let mut child = piped(dir, &[arg(store), "--write", "--json"]);
    let mut output = BufReader::new(child.stdout.as_mut().unwrap());
    loop {
        writeln!(child.stdin.as_mut().unwrap(), "SHOW MAINTENANCE_JOBS;").unwrap();
        let mut line = String::new();
        output.read_line(&mut line).unwrap();
        let report: Json = serde_json::from_str(&line).unwrap();
        let jobs = report["result"]["rows"]
            .as_array()
            .expect("maintenance jobs");
        if jobs.iter().all(|job| job["state"] != "more_to_do") {
            break;
        }
    }
    finish_shell(child, input)
}

/// Sends the remaining input, closes the pipe and collects the answers.
fn finish_shell(mut child: std::process::Child, input: impl AsRef<[u8]>) -> Run {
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

include!("shell/open_and_run.rs");

include!("shell/flags_and_scripts.rs");

include!("shell/vectors_and_explain.rs");

include!("shell/commands_and_sessions.rs");

#[test]
fn definition_files_run_the_camera_walkthrough_with_no_rust() {
    let dir = folder("definition-walkthrough");
    #[path = "../../contextdb/tests/support/camera.rs"]
    mod camera;
    for (name, text) in camera::CAMERA_FILES {
        std::fs::write(dir.join(name), text).unwrap();
    }
    let with = |store: &str, names: &[&str], input: &str| {
        let mut args = vec![store, "--write"];
        names
            .iter()
            .for_each(|name| args.extend(["--definition", name]));
        shell(&dir, &args, input)
    };
    let insert = |id, missed| format!("{};\n", camera::camera_insert(id, missed));
    let notes = "SELECT id, notes FROM camera_checks ORDER BY id;\n";
    let events = "SHOW EVENTS WHERE type = 'row.insert';\n";
    // The table alone keeps the row as written and saves no row event.
    let first = format!("{}{notes}{events}", insert(7, 4));
    let run = with("plain", &["base.sql"], &first).ok();
    assert_eq!(tables(&run.stdout)[0], [["id", "notes"], ["7", "NULL"]]);
    assert!(!run.stdout.contains("row.insert"), "{}", run.stdout);
    // With the camera's definitions the note comes with the row, in the same commit.
    let camera = ["base.sql", "camera.sql"];
    let run = with("store", &camera, &first).ok();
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
    // So do two files of one name, and the refusal says to rename one.
    let run = with("store", &["base.sql", "./base.sql"], "");
    assert_eq!(run.code, Some(2), "{}", run.stderr);
    assert!(
        run.stderr.contains(
            "two definition files are named 'base.sql'\nhelp:  rename one, or give the file once: the folder does not count"
        ),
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
include!("shell/diagnostics.rs");
