#[test]
fn offline_event_status_keeps_saved_sink_metrics() {
    let (dir, store) = folder_with_store("offline-event-status");
    let mut options = contextdb::DatabaseOpenOptions::default();
    options.hold_background_work();
    let writer = Database::open_with_options(&store, options).unwrap();
    for sql in [
        "CREATE TABLE jobs (id INT PRIMARY KEY, label TEXT)",
        "CREATE TABLE runs (id INT PRIMARY KEY, label TEXT NOT NULL)",
        "CREATE FUNCTION copy_job AS 'INSERT INTO runs VALUES ($jobs.id, $jobs.label)'",
        "CREATE EVENT TYPE made WHEN INSERT ON jobs",
        "CREATE SINK runner FUNCTION copy_job MAX_WAITING_BYTES 512 OVERFLOW_POLICY 'drop-oldest'",
        "CREATE ROUTE job_route EVENT made TO runner",
    ] {
        run_sql(&writer, sql);
    }
    // Overflow drops the oldest deliveries. A remaining job fails its delivery's NOT NULL check.
    for id in 0..16 {
        run_sql(&writer, &format!("INSERT INTO jobs VALUES ({id}, NULL)"));
    }
    writer.finish_background_work().unwrap();
    let saved = writer.sink_metrics("runner").unwrap();
    assert!(saved.waiting > 0, "{saved:?}");
    assert!(saved.waiting_bytes > 0, "{saved:?}");
    assert!(saved.missed_deliveries > 0, "{saved:?}");
    assert!(saved.missed_before.is_some(), "{saved:?}");
    assert!(saved.blocked_on_event.is_some(), "{saved:?}");
    assert!(saved.entries_examined > Some(0), "{saved:?}");
    writer.close().unwrap();

    let run = run_json(&dir, &store, ".events status\n").ok();
    let printed = documents(&run.stdout);
    let event_status = &printed[0]["events"];
    assert_eq!(event_status["live"], false, "{event_status}");
    let refused = event_status.get("access_denials_dropped");
    assert_eq!(refused, Some(&Json::Null), "{event_status}");
    let sinks = event_status["sinks"].as_array().unwrap();
    assert_eq!(sinks.len(), 1, "{event_status}");
    let sink = &sinks[0];
    assert_eq!(sink["name"], "runner");
    assert_eq!(sink.get("connected"), Some(&Json::Null));
    let metrics = &sink["metrics"];
    assert!(metrics.get("permanent_failures").is_none());
    let expected = json!(saved);
    for key in [
        "waiting",
        "waiting_bytes",
        "missed_deliveries",
        "missed_before",
        "blocked_on_event",
        "uncertain",
    ] {
        assert_eq!(metrics.get(key), expected.get(key), "{key}: {metrics}");
    }
    for key in [
        "delivered",
        "retried",
        "entries_examined",
        "memory_refusals",
        "memory_refused",
    ] {
        assert_eq!(metrics.get(key), Some(&Json::Null), "{key}: {metrics}");
    }
}

#[test]
fn reading_a_missing_store_is_refused_and_creates_nothing() {
    let (dir, store) = folder_with_store("reading-a-missing-store");

    let run = run_read(&dir, &store, SELECT_NOTES);
    assert_eq!(run.code, Some(1), "{}", run.stderr);
    assert_eq!(run.stdout, "");
    assert!(
        run.stderr.contains("there is no store at")
            && run.stderr.contains("open it for writing, with --write"),
        "{}",
        run.stderr
    );
    assert_eq!(
        listing(&dir),
        Vec::<String>::new(),
        "a refused read creates nothing"
    );

    // The same refusal for a program that reads it: one document on the error stream, class io.
    // A path whose `data` is a folder cannot be read as a store either: kind data_is_not_a_file.
    let broken = dir.join("broken");
    std::fs::create_dir_all(broken.join("data")).unwrap();
    for (path, kind) in [(&store, "store_missing"), (&broken, "data_is_not_a_file")] {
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
        ("doctor store", 1),
        ("snapshot export store copy", 1),
        (key, 1),
        ("purge store --table notes --force", 1),
        ("reset store --force", 1),
        ("purge store --table notes", 2),
        ("reset store", 2),
        ("store --write --read-result-rows 0", 2),
        ("store --write --read-result-bytes 0", 2),
        ("store --write --read-work 0", 2),
        ("store --write --read-statement-timeout-ms 0", 2),
        ("store --write --read-memory 0", 2),
        ("store --write --read-cursor-page-rows 0", 2),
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
    options.hold_background_work();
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
/// names that commit once on its error stream and returns the earlier rows.
#[test]
fn a_store_opened_past_a_damaged_commit_names_the_commit_once() {
    let (dir, store, _, said) = damaged_store("opened-past-a-damaged-commit");

    let input = format!("SHOW MAINTENANCE_JOBS;\n{SELECT_NOTES}");
    let run = shell(&dir, &[arg(&store), "--write", "--json"], input).ok();
    assert_eq!(
        run.stderr.matches(&said).count(),
        1,
        "the notice is printed once, at open: {}",
        run.stderr
    );
    assert!(run.stdout.contains("last_failure"));
    assert!(
        run.stdout.contains("first") && !run.stdout.contains("second"),
        "the dropped commit's row is gone and the earlier one is there: {}",
        run.stdout
    );
}

/// The first open has passed the readers gate when it locks data. Hold the gate
/// across recovery so that this open must give way to the reader at its last check.
#[cfg(target_os = "linux")]
fn open_past_damage_with_a_reader(name: &str, args: &[&str], input: &str) -> Run {
    let (dir, store, _, _) = damaged_store(name);
    let path = store.join("data");
    let data = std::fs::File::open(&path).unwrap();
    data.lock_shared().unwrap();
    let mut child = piped(&dir, args);
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .unwrap();
    while !opening::blocked_on(child.id(), &path) {
        assert!(
            child.try_wait().unwrap().is_none(),
            "the open ended before recovery"
        );
        std::thread::yield_now();
    }
    let gate = std::fs::File::open(store.join("readers")).unwrap();
    gate.lock_shared().unwrap();
    drop(data);
    first_diagnostic(child, gate)
}

/// Hold the reader until the command says whether it waits or refuses the open.
fn first_diagnostic(mut child: std::process::Child, reader: std::fs::File) -> Run {
    let mut stderr = BufReader::new(child.stderr.take().unwrap());
    let mut said = String::new();
    stderr.read_line(&mut said).unwrap();
    drop(reader);
    let output = child.wait_with_output().unwrap();
    stderr.read_to_string(&mut said).unwrap();
    Run {
        code: output.status.code(),
        stdout: String::from_utf8(output.stdout).unwrap(),
        stderr: said,
    }
}

#[cfg(target_os = "linux")]
#[test]
fn purge_reports_a_dropped_commit_as_an_io_error_when_a_reader_prevents_opening() {
    let run = open_past_damage_with_a_reader(
        "purge-damage-reader",
        &["purge", "./store", "--table", "notes", "--force", "--json"],
        "",
    );
    assert_eq!(run.code, Some(1), "{}", run.stderr);
    assert_eq!(run.stdout, "");
    let errors = documents(&run.stderr);
    assert_eq!(errors.len(), 1, "{}", run.stderr);
    let error = &errors[0]["error"];
    assert_eq!(error["detail"]["kind"], "opened_past_damage", "{error}");
    assert_eq!(error["class"], "io", "{error}");
}

#[cfg(target_os = "linux")]
#[test]
fn write_reports_a_dropped_commit_even_when_it_has_to_open_again_for_readers() {
    let run = open_past_damage_with_a_reader(
        "damaged-before-reader-wait",
        &["./store", "--write", "--json"],
        SELECT_NOTES,
    )
    .ok();
    let said = run.stderr;
    assert_eq!(
        said.matches("waiting for the programs that read ./store")
            .count(),
        1,
        "{said}"
    );
    assert_eq!(
        said.matches("damaged on disk and dropped").count(),
        1,
        "{said}"
    );
    let rows = documents(&run.stdout);
    assert_eq!(
        rows[0]["result"]["rows"],
        json!([{"id":1,"body":"first"}]),
        "{said}"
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
        "SHOW MAINTENANCE_JOBS;\n",
    )
    .ok();
    assert_eq!(notices(&run), 0, "a later --write open: {}", run.stderr);
    assert!(run.stdout.contains("last_failure"));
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
    let write = "store --write --json";
    let fetch = "DECLARE c CURSOR FOR SELECT id FROM notes ORDER BY id;\nFETCH 2 FROM c;\nCLOSE c extra;\nFETCH IN c;\nCLOSE c;\n";
    let close = "DECLARE c CURSOR FOR SELECT id FROM notes;\nCLOSE c;\n";
    let text = "store";
    let open = "DECLARE c CURSOR FOR SELECT id, body FROM notes ORDER BY id;\n";
    let pages = format!("{open}FETCH c;\nFETCH c;\nFETCH c;\n");
    let trace = ".trace on\nSELECT 1;\n.trace off\n";
    let jobs = "SHOW MAINTENANCE_JOBS;\n";
    let callback = "\"connected\":null";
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
        ("doctor store", "", "notes", 0),
        (inspect, "", "\"body\":\"first\"", 0),
        ("snapshot export store copy", "", "snapshot", 0),
        ("copy --json", SELECT_NOTES, "\"body\":\"second\"", 0),
        (read, ".events status\n", callback, 0),
        (read, ".events status\n", "\"waiting\":2", 0),
        (read, ".verify\n", "notes", 0),
        (read, ".help vector\n.help propagate\n", "VECTOR(n)", 0),
        (read, "SELECT 1\n.tables\n;\n", "error", 1),
        (read, "\\trace on\n\\sync status\n", "error", 1),
        (read, "\\? \n\\dt\n\\d notes\n\\q\n", "notes", 0),
        (write, "\\? \n\\dt\n\\d notes\n\\q\n", "notes", 0),
        (read, "SELEC 1;\n", "error", 1),
        (read, ".nope\n.tables;\n", "error", 1),
        (
            read,
            ".nope\n",
            "\"class\":\"command\",\"detail\":{\"kind\":\"unknown_command\"",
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
        (write, jobs, "finished", 0),
        (write, jobs, "waits_for", 0),
        (write, jobs, "last_failure", 0),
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
            "invalid value for PROBES of d.v: '0'",
            1,
        ),
        (write, probed.as_str(), "(declared)", 0),
        (write, "VACUUM;\n", "given_back_bytes", 0),
        (write, "VACUUM;\n", "waits_for", 0),
        (write, ".maintenance run\n", "maintenance", 1),
        (write, ".maintenance compact\n", "maintenance", 1),
        (write, ".maintenance status\n", "maintenance", 1),
        ("store --write --maintenance caller", "", "--maintenance", 2),
        (
            write,
            "SET STORAGE_COMPACTION MAX_SWEEPS 1;\n",
            "MAX_SWEEPS",
            1,
        ),
        ("store --write --maintenance engine", "", "--maintenance", 2),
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
            if extra.is_empty() {
                assert!(
                    !run.stderr.trim_start().starts_with('{'),
                    "{option}: {}",
                    run.stderr
                );
            } else {
                assert_eq!(one_refusal(run, 2)["detail"]["kind"], "command_line");
            }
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
        if no_path.contains(&"--json") {
            assert_eq!(one_refusal(run, 2)["detail"]["kind"], "no_store_named");
        } else {
            assert!(
                !run.stderr.trim_start().starts_with('{'),
                "{no_path:?}: {}",
                run.stderr
            );
        }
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
        run.stderr
            .matches("help:  open the store for writing, with --write")
            .count()
            == 5,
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
            refusal["error"]["detail"]["kind"], "read_only_session",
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
        run.errors()[0].contains("`audit` has no code")
            && run.stderr.lines().any(|line| line.starts_with("help:")
                && line.contains("run it in a program that names this code in its open options")),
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
    let waits = format!("waiting for the program that writes {}", store.display());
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
        let usage = run.stderr.lines().find(|line| line.starts_with("usage:"));
        assert!(
            usage.is_some_and(|line| line.contains(command)),
            "{command} used wrongly must print a usage: line that names it:\n{}",
            run.stderr
        );
        assert!(
            run.stderr.contains("wrong use of a command"),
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
        ("--json --write", ".schema notes\n"),
        ("", ".tables\n"),
    ] {
        let whole = at(u64::MAX - 2, flags, input).stdout;
        let n = whole.len() as u64;
        assert_eq!(at(n, flags, input).stdout, whole, "{input}: whole");
        let short = at(n - 1, flags, input);
        let io = flags.is_empty() || short.stderr.contains("\"class\":\"io\"");
        let named = short.stderr.contains("--read-result-bytes")
            && short.stderr.contains(&format!("the answer has {n} bytes"));
        assert!(io && named && short.stdout.is_empty(), "{}", short.stderr);
        if flags == "--json" {
            let detail = json!({"kind": "read_limit_exceeded", "limit": "result_bytes",
                "value": n - 1, "required_bytes": n});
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

/// So a program knows which searches the table answers.
#[test]
fn schema_as_json_says_of_each_index_what_it_keeps() {
    let (dir, store) = folder_with_store("schema-index-types");
    let ddl = "CREATE TABLE posts (id INTEGER PRIMARY KEY, title TEXT, body TEXT, extra JSON);
CREATE INDEX by_title ON posts (title);
CREATE INDEX by_shop ON posts ((extra -> 'shop' -> 'city'));
CREATE INDEX in_title ON posts USING words (title);
CREATE INDEX in_body ON posts USING words (body) WITH (language = 'english');\n";
    run_write(&dir, &store, ddl).ok();
    let posts = documents(&run_json(&dir, &store, ".schema posts\n").stdout);
    let indexes = json!([
        {"name":"by_title","columns":["title"],"type":"values"},
        {"name":"by_shop","columns":["extra"],"type":"json_path","path":["shop","city"]},
        {"name":"in_title","columns":["title"],"type":"words","language":null},
        {"name":"in_body","columns":["body"],"type":"words","language":"english"},
    ]);
    let told = posts[0]["schema"]["indexes"].as_array().unwrap();
    let declared = |index: &&Json| index["name"].as_str().is_some_and(|name| ddl.contains(name));
    assert_eq!(json!(told.iter().filter(declared).collect::<Vec<_>>()), indexes);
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
    for writer in [true, false] {
        let input = "SHOW MEMORY_LIMIT;\n";
        let run = if writer {
            after_maintenance(&dir, &store, input)
        } else {
            run_json(&dir, &store, input)
        }
        .ok();
        let expected = if writer {
            opening::opening_charge(&store, None)
        } else {
            opening::reader_charge(&store, None)
        };
        assert_eq!(
            documents(&run.stdout).last().unwrap()["result"]["rows"][0]["used"],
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
            !said.contains("--memory-limit") && error["help"] == json!(["raise --memory-limit"]),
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
    assert_eq!(
        documents(&said)[0]["error"]["help"],
        json!(["raise --read-memory"]),
        "{said}"
    );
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

/// Hold the shared lock a read session keeps when it cannot write a reader file.
fn reader_lock(store: &Path) -> std::fs::File {
    let file = std::fs::File::open(store.join("lock")).unwrap();
    file.lock_shared().unwrap();
    file
}

#[test]
fn purge_and_reset_refuse_a_store_held_by_readers_without_waiting() {
    let dir = folder("commands-beside-readers");
    let store = notes_store(&dir, "store", 1);
    for args in [
        &["purge", "./store", "--table", "notes", "--force"][..],
        &["reset", "./store", "--force"],
    ] {
        let reader = reader_lock(&store);
        let run = first_diagnostic(piped(&dir, args), reader);
        assert_eq!(run.code, Some(1), "{args:?}: {}", run.stderr);
        assert_eq!(
            run.stderr.trim_end(),
            "Error: readers hold the store at ./store\nhelp:  retry in a moment, or once the readers have closed"
        );
    }
    let run = run_json(&dir, &store, "SELECT id FROM notes;\n").ok();
    assert_eq!(
        documents(&run.stdout)[0]["result"]["rows"],
        json!([{"id":1}])
    );
}

/// Reset makes a fresh store beside the old file without reading its commits.
#[test]
fn reset_refused_by_a_reader_leaves_the_damaged_file_untouched() {
    let (dir, store, _, _) = damaged_store("reset-damage-reader");
    let file = store.join("data");
    let before = std::fs::read(&file).unwrap();
    std::fs::write(store.join("lock"), "").unwrap();
    let reader = reader_lock(&store);
    let child = piped(&dir, &["reset", "./store", "--force", "--json"]);
    let run = first_diagnostic(child, reader);
    assert_eq!(run.code, Some(1), "{}", run.stderr);
    let errors = documents(&run.stderr);
    assert_eq!(errors.len(), 1, "{}", run.stderr);
    let error = &errors[0]["error"];
    assert_eq!(error["detail"]["kind"], "held_by_readers", "{error}");
    assert_eq!(error["class"], "io", "{error}");
    assert!(std::fs::read(file).unwrap() == before);
}

#[test]
fn write_waits_for_the_programs_that_read_the_store() {
    let (dir, store) = folder_with_store("write-waits-for-readers");
    run_write(&dir, &store, "CREATE TABLE t (id INT PRIMARY KEY);\n").ok();
    let reader = reader_lock(&store);
    let mut child = piped(&dir, &["./store", "--write", "--json"]);
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"INSERT INTO t VALUES (1);\n")
        .unwrap();
    let mut stderr = BufReader::new(child.stderr.take().unwrap());
    let mut said = String::new();
    stderr.read_line(&mut said).unwrap();
    let notice: Json = serde_json::from_str(&said).unwrap_or_default();
    let waiting = child.try_wait().unwrap();
    drop(reader);
    let result = child.wait_with_output().unwrap();
    assert_eq!(
        notice["notice"]["message"], "waiting for the programs that read ./store",
        "{said}"
    );
    assert_eq!(notice["notice"]["class"], "io");
    assert!(waiting.is_none());
    assert!(result.status.success(), "{said}");
    let run = run_json(&dir, &store, "SELECT id FROM t;\n").ok();
    assert_eq!(
        documents(&run.stdout)[0]["result"]["rows"],
        json!([{"id":1}])
    );
}

#[test]
fn write_help_explains_which_readers_can_delay_the_open() {
    let dir = folder("write-wait-help");
    let help = shell(&dir, &["--help"], "").ok().stdout;
    let text = help.split_whitespace().collect::<Vec<_>>().join(" ");
    assert!(text.contains("a reader keeps it from opening"), "{help}");
}

enum Writer {
    Running,
    WithoutCode,
    Suspended,
    Closed,
}

fn reports(label: &str, mode: Writer) -> Vec<Json> {
    let (dir, store) = folder_with_store(label);
    let mut options = contextdb::DatabaseOpenOptions::default();
    options.hold_background_work();
    options.schedule("advance", |_| Ok(()));
    let writer = Database::open_with_options(&store, options).unwrap();
    run_sql(
        &writer,
        "CREATE SCHEDULE beat EVERY '1 hour' EXECUTE CALLBACK advance",
    );
    run_sql(&writer, "CREATE SINK audit TYPE callback");
    run_sql(&writer, "CREATE TABLE scratch (id INT PRIMARY KEY)");
    run_sql(&writer, "INSERT INTO scratch VALUES (1)");
    let writer = match mode {
        Writer::Running => {
            writer
                .connect_sink("audit", None, |_, _, reply| reply.success())
                .unwrap();
            Some(writer)
        }
        Writer::Suspended => {
            run_sql(
                &writer,
                "CREATE OR REPLACE SINK audit SUSPEND_AFTER_FAILURES 1",
            );
            run_sql(&writer, "CREATE EVENT TYPE added WHEN INSERT ON scratch");
            run_sql(&writer, "CREATE ROUTE send EVENT added TO audit");
            writer
                .connect_sink("audit", None, |_, _, reply| {
                    reply.failure(contextdb::SinkError::Transient("down".into()))
                })
                .unwrap();
            run_sql(&writer, "INSERT INTO scratch VALUES (2)");
            Some(writer)
        }
        Writer::Closed => {
            writer.close().unwrap();
            None
        }
        Writer::WithoutCode => {
            writer.close().unwrap();
            let mut options = contextdb::DatabaseOpenOptions::default();
            options.hold_background_work().without_code();
            let writer = Database::open_with_options(&store, options).unwrap();
            Some(writer)
        }
    };
    if let Some(writer) = &writer {
        writer.finish_background_work().unwrap();
    }
    let run = run_json(
        &dir,
        &store,
        "SHOW SCHEDULES;\nSHOW SINKS;\n.events status\n",
    )
    .ok();
    documents(&run.stdout)
}

#[test]
fn events_status_says_what_show_schedules_says() {
    for (mode, state) in [
        (Writer::Running, "running"),
        (Writer::WithoutCode, "waiting_for_code"),
    ] {
        let printed = reports(state, mode);
        assert_eq!(
            printed[0]["result"]["rows"][0]["state"], state,
            "{printed:?}"
        );
        assert_eq!(printed[2]["events"]["schedules"][0]["state"], state);
    }
}

#[test]
fn another_program_sees_null_for_connected_in_both_reports() {
    let printed = reports("live-connected", Writer::Running);
    for sink in [
        &printed[1]["result"]["rows"][0],
        &printed[2]["events"]["sinks"][0],
    ] {
        assert_eq!(sink.get("connected"), Some(&Json::Null), "{sink}");
    }
}

#[test]
fn without_a_writer_the_schedule_state_is_unknown() {
    let printed = reports("unknown-schedule", Writer::Closed);
    assert_eq!(printed[0]["result"]["rows"][0]["state"], "unknown");
    assert_eq!(printed[2]["events"]["schedules"][0]["state"], "unknown");
}

#[test]
fn without_a_writer_the_sink_state_is_unknown() {
    let printed = reports("unknown-sink", Writer::Closed);
    assert_eq!(printed[1]["result"]["rows"][0]["state"], "unknown");
}

#[test]
fn another_program_sees_a_running_sink() {
    let printed = reports("running-sink", Writer::Running);
    assert_eq!(printed[1]["result"]["rows"][0]["state"], "running");
}

#[test]
fn another_program_sees_a_sink_waiting_for_code() {
    let printed = reports("waiting-sink", Writer::WithoutCode);
    assert_eq!(printed[1]["result"]["rows"][0]["state"], "waiting_for_code");
}

#[test]
fn another_program_sees_a_suspended_sink() {
    let printed = reports("suspended-sink", Writer::Suspended);
    assert_eq!(printed[1]["result"]["rows"][0]["state"], "suspended");
}

fn check_disconnect(outstanding: bool) {
    let (dir, store) = folder_with_store(&format!("disconnect-{outstanding}"));
    let mut options = contextdb::DatabaseOpenOptions::default();
    options.hold_background_work();
    let writer = Database::open_with_options(&store, options).unwrap();
    for sql in [
        "CREATE TABLE jobs (id INT PRIMARY KEY)",
        "CREATE EVENT TYPE added WHEN INSERT ON jobs",
        "CREATE SINK audit TYPE callback",
        "CREATE ROUTE send EVENT added TO audit",
    ] {
        run_sql(&writer, sql);
    }
    let (send, receive) = std::sync::mpsc::channel();
    let connection = writer
        .connect_sink("audit", None, move |_, _, reply| {
            send.send(reply).unwrap();
        })
        .unwrap();
    if outstanding {
        run_sql(&writer, "INSERT INTO jobs VALUES (1)");
    }
    writer.finish_background_work().unwrap();
    let _reply = outstanding.then(|| receive.try_recv().unwrap());
    let job_state = || {
        writer
            .maintenance_jobs()
            .unwrap()
            .iter()
            .find(|job| matches!(&job.job, contextdb::JobName::Sink { sink } if sink == "audit"))
            .unwrap()
            .state
            .clone()
    };
    if !outstanding {
        assert!(matches!(job_state(), contextdb::JobState::Done));
    }
    connection.disconnect();
    writer.finish_background_work().unwrap();
    if !outstanding {
        assert!(
            matches!(job_state(), contextdb::JobState::Waits(on) if on == [contextdb::WaitsFor::Code])
        );
    }
    let run = run_json(&dir, &store, "SHOW SINKS;\n").ok();
    let printed = documents(&run.stdout);
    assert_eq!(
        printed[0]["result"]["rows"][0]["state"], "waiting_for_code",
        "outstanding={outstanding}"
    );
}

#[test]
fn another_program_sees_a_sink_disconnect() {
    check_disconnect(false);
}

#[test]
fn another_program_sees_a_disconnect_with_a_response_outstanding() {
    check_disconnect(true);
}

fn inspect_key(dir: &Path, store: &Path, table: &str, key: Json) -> Run {
    shell(
        dir,
        &[
            "inspect",
            "key",
            arg(store),
            "--table",
            table,
            "--key-json",
            &key.to_string(),
        ],
        "",
    )
}

fn purge_table(dir: &Path, store: &Path, table: &str) -> Run {
    shell(dir, &["purge", arg(store), "--table", table, "--force"], "")
}

fn schema_name(dir: &Path, store: &Path, command: &str, typed: &str) -> Json {
    let run = run_json(dir, store, format!("{command} {typed}\n")).ok();
    let output = documents(&run.stdout);
    assert_eq!(output.len(), 1, "{}", run.stdout);
    output[0]["schema"]["table"].clone()
}

#[test]
fn a_typed_table_name_means_the_table_sql_reads() {
    let (dir, store) = folder_with_store("sql-table-names");
    let key = json!({"column":"id", "value":{"Int64":1}});
    for (typed, stored) in [
        ("Notes", "notes"),
        (r#""My Table""#, "My Table"),
        (r#""A""B""#, "A\"B"),
    ] {
        let sql = format!(
            "CREATE TABLE {typed} (id INT PRIMARY KEY, body TEXT);\n\
                           INSERT INTO {typed} VALUES (1, 'found');\n"
        );
        run_write(&dir, &store, sql).ok();
        for command in [".schema", "\\d"] {
            assert_eq!(schema_name(&dir, &store, command, typed), stored);
        }
        let row = inspect_key(&dir, &store, typed, key.clone()).ok();
        assert!(row.stdout.contains("found"), "{}", row.stdout);
        let purge = purge_table(&dir, &store, typed).ok();
        assert!(purge.stdout.contains("rows_affected=1"), "{}", purge.stdout);
    }
}

#[test]
fn an_ambiguous_table_name_does_nothing_and_shows_both_spellings() {
    let (dir, store) = folder_with_store("ambiguous-table");
    let sql = "CREATE TABLE orders (id INT PRIMARY KEY, body TEXT);
               CREATE TABLE \"Orders\" (id INT PRIMARY KEY, body TEXT);
               INSERT INTO orders VALUES (1, 'lower');
               INSERT INTO \"Orders\" VALUES (1, 'mixed');\n";
    run_write(&dir, &store, sql).ok();
    let inspect = |table| {
        inspect_key(
            &dir,
            &store,
            table,
            json!({"column":"id", "value":{"Int64":1}}),
        )
    };
    for run in [purge_table(&dir, &store, "Orders"), inspect("Orders")] {
        assert_eq!(run.code, Some(1), "{}{}", run.stdout, run.stderr);
        assert!(run.stdout.is_empty(), "{}", run.stdout);
        for advice in [
            "can mean two tables",
            r#"--table '"Orders"'"#,
            "--table orders",
        ] {
            assert!(
                run.stderr.contains(advice),
                "missing {advice}: {}",
                run.stderr
            );
        }
    }
    for (table, body) in [(r#""Orders""#, "mixed"), ("orders", "lower")] {
        let row = inspect(table).ok();
        assert!(row.stdout.contains(body), "{}", row.stdout);
        let purge = purge_table(&dir, &store, table).ok();
        assert!(purge.stdout.contains("rows_affected=1"), "{}", purge.stdout);
    }
}

#[test]
fn a_schema_name_with_spaces_needs_double_quotes() {
    let (dir, store) = folder_with_store("schema-spaces");
    run_write(&dir, &store, "CREATE TABLE \"My Table\" (id INT);\n").ok();
    for command in [".schema", "\\d"] {
        assert_eq!(
            schema_name(&dir, &store, command, r#""My Table""#),
            "My Table"
        );
        let run = run_read(&dir, &store, format!("{command} My Table\n"));
        assert!(run.stdout.is_empty());
        assert!(run.stderr.lines().any(|line| line == "usage: .schema table | \\d table"), "{}", run.stderr);
    }
}

#[test]
fn key_json_reads_quoted_column_names_as_sql_does() {
    let (dir, store) = folder_with_store("quoted-key");
    let sql = "CREATE TABLE p (\"A\" INT, \"B\" INT, body TEXT, PRIMARY KEY (\"A\", \"B\"));
               INSERT INTO p VALUES (1, 2, 'old');
               UPDATE p SET body = 'new' WHERE \"A\" = 1;\n";
    run_write(&dir, &store, sql).ok();
    let key = json!({"column":"\"A\"", "value":{"Int64":1}, "rest":[["\"B\"", {"Int64":2}]]});
    let row = inspect_key(&dir, &store, "p", key).ok();
    for body in ["old", "new"] {
        assert!(row.stdout.contains(body), "{}", row.stdout);
    }
}

#[test]
fn the_shell_reads_the_first_63_bytes_of_a_name_like_sql() {
    let (dir, store) = folder_with_store("identifier-length");
    let table = "t".repeat(63);
    let column = "c".repeat(62);
    let sql = format!(
        "CREATE TABLE {table} ({column} INT PRIMARY KEY, body TEXT);\n\
                       INSERT INTO {table}long VALUES (1, 'kept');\n"
    );
    run_write(&dir, &store, sql).ok();
    let long = format!("{table}more");
    for command in [".schema", "\\d"] {
        assert_eq!(schema_name(&dir, &store, command, &long), table);
    }
    let key = json!({"column":format!(r#""{column}é""#), "value":{"Int64":1}});
    let row = inspect_key(&dir, &store, &long, key).ok();
    assert!(row.stdout.contains("kept"), "{}", row.stdout);
    let purge = purge_table(&dir, &store, &long).ok();
    assert!(purge.stdout.contains("rows_affected=1"), "{}", purge.stdout);
}

#[test]
fn an_unquoted_name_never_falls_back_to_a_mixed_case_table() {
    let (dir, store) = folder_with_store("mixed-alone");
    let sql = "CREATE TABLE \"Orders\" (id INT PRIMARY KEY);
               INSERT INTO \"Orders\" VALUES (1);\n";
    run_write(&dir, &store, sql).ok();
    let key = json!({"column":"id", "value":{"Int64":1}});
    for run in [
        purge_table(&dir, &store, "Orders"),
        inspect_key(&dir, &store, "Orders", key),
        run_read(&dir, &store, ".schema Orders\n"),
        run_read(&dir, &store, "\\d Orders\n"),
    ] {
        assert!(run.stdout.is_empty(), "{}", run.stdout);
        assert!(
            run.stderr.contains("table not found: orders"),
            "{}",
            run.stderr
        );
    }
    let run = run_json(&dir, &store, "SELECT id FROM \"Orders\";\n").ok();
    assert_eq!(
        documents(&run.stdout)[0]["result"]["rows"],
        json!([{"id":1}])
    );
}

#[test]
fn a_long_name_is_checked_for_ambiguity_after_truncation() {
    let (dir, store) = folder_with_store("long-ambiguous");
    let upper = "X".repeat(63);
    let lower = upper.to_lowercase();
    let sql = format!(
        "CREATE TABLE {lower} (id INT PRIMARY KEY);
                       CREATE TABLE \"{upper}\" (id INT PRIMARY KEY);
                       INSERT INTO {lower} VALUES (1);
                       INSERT INTO \"{upper}\" VALUES (2);\n"
    );
    run_write(&dir, &store, sql).ok();
    let run = purge_table(&dir, &store, &format!("{upper}more"));
    assert!(run.stderr.contains("can mean two tables"), "{}", run.stderr);
    let read =
        format!("SELECT id FROM {lower} UNION ALL SELECT id FROM \"{upper}\" ORDER BY id;\n");
    let saved = run_json(&dir, &store, read).ok();
    assert_eq!(
        documents(&saved.stdout)[0]["result"]["rows"],
        json!([{"id":1},{"id":2}])
    );
}
