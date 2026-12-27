use contextdb::{Database, DatabaseOpenOptions, Error, ReadLimits, Value, params};
use contextdb::{StorageBackend, WrapStorage};
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, Mutex, mpsc};

use crate::input::{Scan, Scanner};
use crate::output::Output;
use crate::shell::{Shell, Store};

mod report {
    use super::*;
    pub enum Call {
        Read,
        Sync,
        Other,
    }
    struct Watched {
        file: std::fs::File,
        watch: Arc<dyn Fn(Call) -> std::io::Result<()> + Send + Sync>,
    }
    impl std::fmt::Debug for Watched {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "watched {:?}", self.file)
        }
    }
    impl StorageBackend for Watched {
        fn len(&self) -> std::io::Result<u64> {
            Ok(self.file.metadata()?.len())
        }
        fn read(&self, offset: u64, out: &mut [u8]) -> std::io::Result<()> {
            self.file.read_exact_at(out, offset)?;
            (self.watch)(Call::Read)
        }
        fn set_len(&self, len: u64) -> std::io::Result<()> {
            (self.watch)(Call::Other)?;
            self.file.set_len(len)
        }
        fn sync_data(&self) -> std::io::Result<()> {
            (self.watch)(Call::Sync)?;
            self.file.sync_data()
        }
        fn write(&self, offset: u64, data: &[u8]) -> std::io::Result<()> {
            (self.watch)(Call::Other)?;
            self.file.write_all_at(data, offset)
        }
        fn close(&self) -> std::io::Result<()> {
            (self.watch)(Call::Other)
        }
    }
    pub fn storage(watch: impl Fn(Call) + Send + Sync + 'static) -> WrapStorage {
        failing_storage(move |call| {
            watch(call);
            Ok(())
        })
    }
    pub fn failing_storage(
        watch: impl Fn(Call) -> std::io::Result<()> + Send + Sync + 'static,
    ) -> WrapStorage {
        let watch: Arc<dyn Fn(Call) -> std::io::Result<()> + Send + Sync> = Arc::new(watch);
        Arc::new(move |file| {
            Ok(Box::new(Watched {
                file,
                watch: watch.clone(),
            }) as Box<dyn StorageBackend>)
        })
    }
}
const OUTPUT: Output = Output {
    json: false,
    raise_read: "--memory-limit",
    result_bytes: u64::MAX,
};

#[test]
fn a_statement_ends_at_the_first_semicolon_outside_quotes_and_comments() {
    let scan = |text| Scanner::default().scan(text);
    assert_eq!(scan("SELECT 1; SELECT 2;"), Scan::Ends(9));
    assert_eq!(scan("SELECT ';' -- ;\n, \"a;b\" /* ; */ ;"), Scan::Ends(33));
    assert_eq!(scan("SELECT 'it''s; here'"), Scan::Open);
    assert_eq!(scan("SELECT 1\n"), Scan::Open);
    assert_eq!(scan("/* not closed ;"), Scan::Open);
    assert_eq!(scan("  -- done\n/* and */\n"), Scan::Blank);
    assert_eq!(scan(""), Scan::Blank);
}

#[test]
fn a_statement_may_end_on_a_later_line_than_its_quotes_and_comments_began() {
    for text in [
        "SELECT 'a\n;\n' ;",
        "SELECT \"a\n;\n\" ;",
        "/* a\n; /* b\n*/ ;\n*/ ;",
    ] {
        let mut scanner = Scanner::default();
        let ends = text.match_indices('\n').map(|(at, _)| at + 1);
        for end in ends {
            assert_eq!(scanner.scan(&text[..end]), Scan::Open, "{text}");
        }
        assert_eq!(scanner.scan(text), Scan::Ends(text.len()), "{text}");
    }
}

/// So that a statement of many lines takes no longer than its length. A `;` put where the scanner
/// has been is not met.
#[test]
fn the_lines_of_a_statement_are_read_once() {
    for (line, same_line) in [
        ("SELECT 1,\n", "SELECT 1;\n"),
        ("SELECT 'a,\n", "SELECT ';;\n"),
        ("/* a */ SELECT\n", "; a */ SELECT\n"),
    ] {
        let mut scanner = Scanner::default();
        assert_eq!(scanner.scan(line), Scan::Open);
        let more = format!("{same_line}2\n");
        assert_eq!(scanner.scan(&more), Scan::Open, "{line}");
    }
}

#[test]
fn a_table_is_as_wide_as_its_widest_cell() {
    let table = |columns: &[String], rows: &[Vec<Value>]| {
        let mut out = Vec::new();
        crate::output::table(columns, rows, &mut out).unwrap();
        String::from_utf8(out).unwrap()
    };
    let columns = ["id".to_owned(), "body".to_owned()];
    let rows = [
        vec![Value::Int64(1), Value::Text("première".to_owned())],
        vec![Value::Int64(20), Value::Null],
    ];
    assert_eq!(
        table(&columns, &rows),
        "\
+----+----------+
| id | body     |
+----+----------+
| 1  | première |
| 20 | NULL     |
+----+----------+
(2 rows)
"
    );
    assert_eq!(table(&columns, &[]), "(0 rows)\n");
}

#[test]
fn the_read_options_default_to_the_documented_values() {
    use clap::Parser;
    let args = crate::Args::parse_from(["contextdb", "store"]);
    let mut lifted = ReadLimits::default();
    (lifted.result_rows, lifted.result_bytes) = (None, None);
    lifted.caller_checks_metadata = true;
    let (shell, lifted) = (
        format!("{:?}", args.limits_for_reading()),
        format!("{lifted:?}"),
    );
    assert_eq!(shell, lifted, "M6 lifts only the row and byte ceilings");
    assert_eq!(args.read_hydration_notice_ms, 1000, "notice threshold");
}

#[test]
fn a_terminal_session_says_what_it_is_and_exits_zero_after_a_refusal() {
    use crate::shell::{banner, prompt, succeeded};
    let said = |w: bool| {
        format!(
            "{:?}",
            [
                banner(w).to_string().as_str(),
                prompt(w, false),
                prompt(w, true)
            ]
        )
    };
    let rw = r#"["this session can write", "contextdb> ", "      ...> "]"#;
    let ro = r#"["this session only reads; --write opens the store for writing", "contextdb(ro)> ", "      ...> "]"#;
    assert_eq!(said(true), rw, "the write session's texts");
    assert_eq!(said(false), ro, "the read session's texts");
    // (terminal, refused, failed): only a pipe fails after a refusal.
    let rows = [(1, 1, 0), (1, 0, 1), (0, 1, 0), (0, 0, 1), (0, 0, 0)];
    for ((t, r, f), ok) in rows.into_iter().zip([true, false, false, false, true]) {
        assert_eq!(succeeded(t > 0, r > 0, f > 0), ok, "{t}{r}{f}");
    }
}

#[test]
fn a_refusal_is_put_in_the_class_of_what_the_caller_can_do() {
    use contextdb::Error;
    // The owner channel's refusals are io, as the store's are.
    for (error, wanted) in [
        (Error::OwnerNotRunning, "io"),
        (Error::OwnerNotServing, "io"),
        (
            Error::OwnerRefused {
                reason: contextdb::Diagnostic {
                    message: "busy".into(),
                    ..Default::default()
                },
            },
            "io",
        ),
        (
            Error::OwnerLimitExceeded {
                part: "namespace",
                bytes: 65536,
                most: 65535,
            },
            "io",
        ),
        (
            Error::OpenedPastDamage {
                path: "tmp".into(),
                error: Box::new(Error::DatabaseLocked { path: "tmp".into() }),
            },
            "io",
        ),
        (
            Error::OpenedPastDamage {
                path: "tmp".into(),
                error: Box::new(Error::Raised {
                    message: "no".into(),
                }),
            },
            "io",
        ),
        (Error::OwnerDisconnected, "io"),
    ] {
        assert_eq!(error.class(), wanted, "{error:?}");
    }
}

/// A writing store of more than one page of rows, reopened cold on `door`.
fn store(name: &str, door: WrapStorage) -> Store {
    let path = std::env::temp_dir().join(format!("contextdb-cli-{name}-{}", std::process::id()));
    let db = Database::open(&path).unwrap();
    let rows: Vec<String> = (0..300)
        .map(|id| format!("({id}, '{:x<100}')", ""))
        .collect();
    let insert = format!("INSERT INTO t (id, v) VALUES {}", rows.join(", "));
    for sql in ["CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)", &insert] {
        db.execute(sql, &params! {}).unwrap();
    }
    db.close().unwrap();
    let mut options = DatabaseOpenOptions::default();
    options.hold_background_work().storage = Some(door);
    let writer = Database::open_with_options(&path, options).unwrap();
    let reader = Arc::new(writer.read_session(ReadLimits::default()).unwrap());
    Store {
        reader,
        writer: Some(writer),
    }
}

fn sql(store: &Store, sql: &str) -> contextdb::QueryResult {
    store
        .writer
        .as_ref()
        .unwrap()
        .execute(sql, &params! {})
        .unwrap()
}

#[test]
fn a_final_sync_the_drive_refuses_is_the_runs_failure() {
    let armed = Arc::new(AtomicBool::new(false));
    let refusing = armed.clone();
    let door = report::failing_storage(move |call| match (refusing.load(SeqCst), call) {
        (true, report::Call::Sync) => Err(std::io::Error::other("refused the final sync")),
        _ => Ok(()),
    });
    let store = store("final-sync", door);
    sql(&store, "INSERT INTO t (id, v) VALUES (300, 'y')");
    armed.store(true, SeqCst);
    let finished = store
        .writer
        .unwrap()
        .close()
        .map_err(contextdb::CloseError::into_error);
    assert!(
        matches!(&finished, Err(Error::StoreIo { reason, .. }) if reason.contains("final sync")),
        "finish returns the refused final sync, on which main exits 1: {finished:?}"
    );
}

/// Runs `before`, then `held` with its first read held until the interrupt has been fired, then
/// `after`, through one shell. Gives whether the held line ended the run, whether the run is
/// marked interrupted, and the rows that hold 'y' after.
fn interrupted(name: &str, terminal: bool, lines: [&[&str]; 3]) -> (bool, bool, Value) {
    let armed = Arc::new(AtomicBool::new(false));
    let (reached, at) = mpsc::channel::<bool>();
    let (go, gate) = mpsc::channel(); // lets the held read go once the interrupt was fired
    let (hold, gate, ended) = (armed.clone(), Mutex::new(gate), reached.clone());
    let door = report::storage(move |call| {
        if matches!(call, report::Call::Read) && hold.swap(false, SeqCst) {
            reached.send(true).unwrap();
            gate.lock().unwrap().recv().unwrap();
        }
    });
    let store = store(name, door);
    let mut shell = Shell::new(&store, OUTPUT, false, terminal);
    let [before, [held], after] = lines else {
        unreachable!()
    };
    let goes_on =
        |shell: &mut Shell, line: &&str| assert!(shell.accept_line(line).is_continue(), "{line}");
    before.iter().for_each(|line| goes_on(&mut shell, line));
    armed.store(true, SeqCst);
    let (flow, fired) = std::thread::scope(|scope| {
        let firing = scope.spawn(move || {
            at.recv().unwrap() && {
                crate::interrupt::fire();
                go.send(()).is_ok()
            }
        });
        let flow = shell.accept_line(held);
        let _ = ended.send(false); // nothing waits on it once the read was held
        (flow, firing.join().unwrap())
    });
    assert!(
        fired,
        "{name}: the statement read the table, and was held there"
    );
    after.iter().for_each(|line| goes_on(&mut shell, line));
    let marked = shell.interrupted;
    drop(shell);
    (
        flow.is_break(),
        marked,
        sql(&store, "SELECT COUNT(*) FROM t WHERE v = 'y'").rows()[0][0].clone(),
    )
}

#[test]
fn an_interrupt_cancels_the_running_statement_and_a_pipe_ends_the_run() {
    let select = "SELECT COUNT(*) FROM t WHERE v <> 'y';";
    let (insert, update) = (
        "INSERT INTO t (id, v) VALUES (300, 'y');",
        "UPDATE t SET v = 'y';",
    );
    let answers = [
        interrupted(
            "prompt",
            true,
            [&["BEGIN;"], &[select], &[insert, "COMMIT;"]],
        ),
        interrupted("piped-select", false, [&["BEGIN;"], &[select], &[]]),
        interrupted("piped-update", false, [&[], &[update], &[]]),
    ];
    // (ended the run, marked interrupted, rows with 'y'): at a prompt the shell goes on and the
    // transaction's COMMIT keeps its row; piped, the run ends marked; the cancelled UPDATE changes
    // no row.
    let (one, none) = (Value::Int64(1), Value::Int64(0));
    let wanted = [
        (false, false, one),
        (true, true, none.clone()),
        (true, true, none),
    ];
    assert_eq!(
        answers, wanted,
        "(ended, marked, rows with 'y') for prompt, piped SELECT, UPDATE"
    );
}

#[test]
fn no_line_of_a_script_runs_after_an_interrupt() {
    let store = store("line-after-interrupt", report::storage(|_| {}));
    let mut shell = Shell::new(&store, OUTPUT, false, false);
    crate::interrupt::fire();
    let line = "INSERT INTO t (id, v) VALUES (300, 'y');";
    assert!(shell.accept_line(line).is_break());
    drop(shell);
    let saved = sql(&store, "SELECT COUNT(*) FROM t WHERE v = 'y'");
    assert_eq!(saved.rows()[0][0], Value::Int64(0));
}

#[test]
fn a_progress_notice_is_throttled_by_the_hydration_notice_threshold() {
    use crate::progress::Printer;
    use contextdb::{ReadPhase, ReadProgress, ReadProgressObserver};
    let output = Output {
        json: false,
        raise_read: "--memory-limit",
        result_bytes: 0,
    };
    let at = |ms| ReadProgress {
        phase: ReadPhase::Executing,
        rows: 0,
        bytes: 0,
        work: 0,
        active: std::time::Duration::from_millis(ms),
    };
    let progress = Printer {
        output,
        interval_ms: 3,
        next: std::sync::atomic::AtomicU64::new(3),
    };
    let next = || progress.next.load(SeqCst);
    progress.progress(at(2));
    assert_eq!(next(), 3, "below the threshold no notice is sent");
    progress.progress(at(5));
    assert_eq!(
        next(),
        8,
        "at or after the threshold a notice is sent, the next a threshold on"
    );
    progress.progress(at(6));
    assert_eq!(
        next(),
        8,
        "no second notice before another threshold has passed"
    );
    progress.progress(at(8));
    assert_eq!(
        next(),
        11,
        "a notice again once another threshold has passed"
    );
    progress.completed(at(9));
    assert_eq!(
        next(),
        3,
        "a finished statement re-arms the first threshold"
    );
}

#[test]
fn every_flag_has_an_entry_and_every_entry_a_flag() {
    use crate::user_texts::{Flag, ProgramCommand};
    use clap::CommandFactory;
    use std::collections::BTreeSet;
    let mut root = crate::Args::command();
    root.build();
    let mut todo = vec![(&root, "contextdb".to_owned())];
    let mut commands = BTreeSet::new();
    let mut flags = BTreeSet::new();
    while let Some((cmd, name)) = todo.pop() {
        let children: Vec<_> = cmd
            .get_subcommands()
            .filter(|c| c.get_name() != "help")
            .collect();
        if name == "contextdb" || children.is_empty() {
            assert!(commands.insert(name.clone()));
        }
        for child in children {
            todo.push((child, format!("{name} {}", child.get_name())));
        }
        for arg in cmd.get_arguments().filter(|a| !a.is_positional()) {
            let long = arg.get_long().expect("a flag needs a long name");
            for word in std::iter::once(long).chain(arg.get_all_aliases().unwrap_or_default()) {
                let flag = format!("--{word}");
                let entry = Flag::help_entries()
                    .find(|e| e.name == flag)
                    .unwrap_or_else(|| panic!("no entry in user_texts.rs for {flag}"));
                let tail = entry.usage.strip_prefix(&flag).unwrap().trim();
                assert_eq!(
                    arg.get_action().takes_values(),
                    !tail.is_empty() && !tail.starts_with('|'),
                    "{flag}"
                );
                if let Some(short) = arg.get_short() {
                    assert!(tail.contains(&format!("-{short}")), "{flag}");
                }
                assert!(!entry.does.trim().is_empty(), "{flag}");
                let own = !arg.is_global_set() && !matches!(word, "help" | "version");
                if name != "contextdb" && own {
                    let command = ProgramCommand::help_entries()
                        .find(|e| e.name == name)
                        .unwrap();
                    assert!(
                        command
                            .usage
                            .split_whitespace()
                            .any(|w| w.trim_start_matches('[') == flag),
                        "{name} {flag}"
                    );
                }
                flags.insert(flag);
            }
        }
    }
    assert_eq!(
        commands,
        ProgramCommand::help_entries()
            .map(|e| e.name.to_owned())
            .collect()
    );
    assert_eq!(
        flags,
        Flag::help_entries().map(|e| e.name.to_owned()).collect()
    );
    assert_eq!(flags.len(), Flag::ALL.len());
}

#[test]
fn every_spelling_of_a_command_is_read() {
    use crate::user_texts::ShellCommand;
    for &command in ShellCommand::ALL {
        let entry = command.help_entry();
        if entry.name.starts_with('.') {
            let aliases = entry
                .usage
                .split_whitespace()
                .skip(1)
                .filter(|word| word.starts_with(['.', '\\']));
            for word in std::iter::once(entry.name).chain(aliases) {
                let input = format!("{word} rest");
                let (read, rest) = ShellCommand::read(&input).unwrap();
                assert_eq!(read, command, "{word}");
                assert_eq!(rest.trim(), "rest");
                assert!(ShellCommand::read(&format!("{word}x")).is_none(), "{word}");
            }
        } else {
            assert_eq!(
                ShellCommand::named(&entry.name.to_lowercase()),
                Some(command)
            );
        }
    }
}

#[test]
fn every_open_option_has_a_flag_the_shell_takes() {
    use crate::user_texts::Flag;
    use contextdb::OpenOption;
    for option in OpenOption::ALL {
        let flags: Vec<_> = option
            .flag()
            .split_whitespace()
            .filter(|word| word.starts_with("--"))
            .map(|word| word.trim_end_matches(','))
            .collect();
        assert!(!flags.is_empty(), "{option:?}");
        for flag in flags {
            assert!(
                Flag::help_entries().any(|entry| entry.name == flag),
                "{flag}"
            );
        }
    }
}

#[test]
fn a_json_terminal_reports_the_session_and_unfinished_input_as_notices() {
    use std::io::Write;
    use std::process::{Command, Stdio};
    // Feed terminal input through a pipe, so the editor reads the same two lines everywhere.
    const MODE: &str = "CONTEXTDB_TEST_TERMINAL_NOTICES";
    if let Some(mode) = std::env::var_os(MODE) {
        let mut opened = store("terminal-notices", report::storage(|_| {}));
        if mode == "read" {
            opened.writer = None;
        }
        let output = Output {
            json: true,
            ..OUTPUT
        };
        crate::shell::run(&opened, output, false, true);
        return;
    }
    for (mode, banner) in [
        ("write", "this session can write"),
        (
            "read",
            "this session only reads; --write opens the store for writing",
        ),
    ] {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::a_json_terminal_reports_the_session_and_unfinished_input_as_notices",
                "--nocapture",
            ])
            .env(MODE, mode)
            .env("TERM", "dumb")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(b"SELECT\n42\n")
            .unwrap();
        let output = child.wait_with_output().unwrap();
        let stream = String::from_utf8(output.stderr).unwrap();
        assert!(output.status.success(), "{stream}");
        let docs: Vec<serde_json::Value> = stream
            .lines()
            .map(|line| serde_json::from_str(line).unwrap_or_else(|_| panic!("not JSON: {line}")))
            .collect();
        assert_eq!(docs.len(), 2, "{stream}");
        for (document, kind, message) in [
            (&docs[0], "session", banner),
            (
                &docs[1],
                "statement_not_ended",
                "the last statement has no `;` and was not run",
            ),
        ] {
            let notice = &document["notice"];
            assert_eq!(notice["detail"]["kind"], kind, "{stream}");
            assert_eq!(notice["message"], message, "{stream}");
        }
    }
}

#[test]
fn a_copy_that_starts_over_prints_a_line_each_time() {
    use clap::Parser;
    use std::process::Command;
    const FOLDER: &str = "CONTEXTDB_TEST_COPY_STARTS_OVER";
    if let Some(around) = std::env::var_os(FOLDER) {
        let around = std::path::PathBuf::from(around);
        let folder = around.join("store");
        let db = Arc::new(Database::open(&folder).unwrap());
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)", &params! {})
            .unwrap();
        db.execute("INSERT INTO t VALUES (1), (2)", &params! {})
            .unwrap();
        let args = crate::Args::parse_from(["contextdb", "store"]);
        let mut options = args.options_for_reading();
        options.limits.cache_share = Some(0);
        options.observer = Some(args.printer(OUTPUT));
        let purged = AtomicBool::new(false);
        let (purging, beside) = (db.clone(), around.clone());
        // Row 1 is purged inside the first read made while the folder of the copy is filled.
        options.storage = Some(report::storage(move |call| {
            let filled = || {
                std::fs::read_dir(&beside).unwrap().any(|entry| {
                    let name = entry.unwrap().file_name();
                    name.to_string_lossy().starts_with(".contextdb-export-")
                })
            };
            if matches!(call, report::Call::Read) && filled() && !purged.swap(true, SeqCst) {
                purging
                    .execute("PURGE FROM t WHERE id = 1", &params! {})
                    .unwrap();
            }
        }));
        let session = contextdb::ReadSession::open_with_options(&folder, options).unwrap();
        session.export_snapshot(around.join("copy")).unwrap();
        return;
    }
    let name = format!("contextdb-cli-copy-starts-over-{}", std::process::id());
    let around = std::env::temp_dir().join(name);
    std::fs::create_dir(&around).unwrap();
    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "tests::a_copy_that_starts_over_prints_a_line_each_time",
            "--nocapture",
        ])
        .env(FOLDER, &around)
        .output()
        .unwrap();
    let printed = String::from_utf8(output.stderr).unwrap();
    assert!(output.status.success(), "{printed}");
    assert_eq!(
        printed, "the copy starts over: a PURGE erased rows it was copying (times so far: 1)\n",
        "one PURGE, one line, so that a copy that takes long says why"
    );
}

#[test]
fn every_rust_option_names_the_call_or_field_that_sets_it() {
    use contextdb::OpenOption::*;
    macro_rules! field {
        ($kind:ident, $field:ident) => {{
            let _ = $kind::default().$field;
            concat!(stringify!($kind), "::", stringify!($field))
        }};
    }
    for &option in contextdb::OpenOption::ALL {
        let expected = match option {
            Write => "Database::open",
            Create => "Create::IfMissing",
            MemoryLimit => field!(DatabaseOpenOptions, memory_limit),
            DiskLimit => field!(DatabaseOpenOptions, disk_limit),
            CacheShare => field!(ReadLimits, cache_share),
            ResultRows => field!(ReadLimits, result_rows),
            ResultBytes => field!(ReadLimits, result_bytes),
            Work => field!(ReadLimits, work),
            StatementTimeout => field!(ReadLimits, statement_timeout),
            Memory => field!(ReadLimits, memory),
            CursorPageRows => field!(ReadLimits, cursor_page_rows),
            CursorPageBytes => field!(ReadLimits, cursor_page_bytes),
            CursorIdle => field!(ReadLimits, cursor_idle),
            CursorLifetime => field!(ReadLimits, cursor_lifetime),
        };
        assert_eq!(option.rust_name(), expected);
    }
}

#[test]
fn a_shell_refusal_and_a_library_error_never_share_a_kind() {
    // The macro writes each variant's name as its kind. Check the two lists together.
    let source = include_str!("../../contextdb/src/user_texts.rs");
    let mut seen = std::collections::BTreeSet::new();
    for list in ["Error", "Refusal"] {
        let start = format!("pub enum {list} {{");
        let body = source
            .split_once(&start)
            .unwrap()
            .1
            .split_once("    } }")
            .unwrap()
            .0;
        let mut errors = 0;
        let mut variants = 0;
        for line in body.lines().filter_map(|line| line.strip_prefix("    ")) {
            errors += usize::from(line.starts_with("#[error("));
            if line.starts_with(|c: char| c.is_ascii_uppercase()) {
                let name = line.split([' ', ',']).next().unwrap();
                assert!(seen.insert(name.to_lowercase()), "{list}::{name}");
                variants += 1;
            }
        }
        assert!(variants > 0, "no variants of {list}");
        assert_eq!(variants, errors, "{list}");
    }
}
