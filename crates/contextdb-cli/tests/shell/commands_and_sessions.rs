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
fn doctor_changes_nothing_and_a_reset_is_advised_only_for_a_damaged_store() {
    let dir = folder("doctor-and-damage");
    let store = notes_store(&dir, "store", 300);
    let kept = files(&store);
    let key = r#"{"column":"id","value":{"Int64":1}}"#;
    let healthy = [
        vec!["doctor", "store"],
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
    assert!(
        files(&store) == kept,
        "doctor and reads leave the store unchanged"
    );

    // Damage one stored row and check the recovery instructions.
    let mut data = std::fs::read(store.join("data")).unwrap();
    let row = data.windows(7).position(|w| w == b"row 150").unwrap();
    data[row] ^= 0xFF;
    std::fs::write(store.join("data"), &data).unwrap();
    let kept = files(&store);
    for args in [vec!["doctor", arg(&store)], vec![arg(&store)]] {
        let run = shell(&dir, &args, SELECT_NOTES);
        let said = run.stderr;
        assert_eq!(run.code, Some(1), "{args:?}: {said}");
        assert!(
            said.contains("corrupt") && !said.contains("reads cleanly"),
            "{said}"
        );
        let doctor = said.find("contextdb doctor");
        assert!(
            doctor.is_some() && doctor < said.find("contextdb reset"),
            "expected doctor before reset in the recovery instructions: {said}"
        );
    }
    assert!(
        files(&store) == kept,
        "a read of a damaged store changes no byte"
    );
}

/// Doctor reports damaged vector data without changing the store and reports a memory refusal separately.
#[test]
fn doctor_reports_damaged_vector_data_and_a_memory_refusal_as_neither() {
    let (dir, store) = folder_with_store("doctor-vectors");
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
    let clean = shell(&dir, &["doctor", arg(&store)], "");
    assert_eq!(
        clean.code,
        Some(0),
        "a store with vectors reads clean: {}",
        clean.stderr
    );
    // A memory refusal is neither clean nor corrupt.
    let ready = opening::reader_ready_limit(&store, 0).to_string();
    let tight = shell(&dir, &["doctor", arg(&store), "--read-memory", &ready], "");
    let said = tight.stderr;
    assert_eq!(tight.code, Some(1), "{said}");
    assert!(said.contains("memory limit reached"), "{said}");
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
    let run = shell(&dir, &["doctor", arg(&store)], "");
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
        "doctor leaves damaged vector data unchanged"
    );
}

/// Doctor reports a clean read and identifies the store format and the release that wrote it.
#[test]
fn doctor_of_a_sound_store_says_it_reads_cleanly_and_names_its_format() {
    let dir = folder("doctor-format");
    let store = notes_store(&dir, "store", 3);
    let read = contextdb::ReadSession::open(&store, Default::default()).unwrap();
    let format = read.store_format().unwrap();
    drop(read);
    let made = "a store this build makes carries format 1 and the release that made it";
    assert!(
        format.number == 1 && !format.release.is_empty(),
        "{made}: {format:?}"
    );
    let run = shell(&dir, &["doctor", arg(&store)], "").ok();
    let said = run.stderr;
    assert!(
        said.contains("doctor:"),
        "expected the doctor label: {said}"
    );
    let json = shell(&dir, &["doctor", arg(&store), "--json"], "").ok();
    let notices = documents(&json.stderr);
    assert_eq!(
        notices[0]["notice"]["detail"]["kind"].as_str(),
        Some("doctor"),
        "{}",
        json.stderr
    );
    let named = [
        arg(&store),
        "reads cleanly",
        &format!("format {}", format.number),
        &format!("contextdb {}", format.release),
    ];
    for part in named {
        assert!(said.contains(part), "doctor names {part:?}: {said}");
    }
}

#[test]
fn every_command_help_lists_its_arguments_and_matches_the_usage_a_wrong_call_prints() {
    let dir = folder("help-matches-usage");
    for (command, usage) in [
        (
            "purge",
            "store --table table --force [--memory-limit size] [--write --disk-limit size]",
        ),
        (
            "reset",
            "store --force [--memory-limit size] [--write --disk-limit size]",
        ),
        (
            "doctor",
            "store [--memory-limit size] [--read-memory size] [--read-cache-share percent] \
             [--read-work n] [--read-statement-timeout-ms n] [--read-result-bytes n] \
             [--read-hydration-notice-ms n]",
        ),
        (
            "snapshot export",
            "store copy [--memory-limit size] [--read-memory size] [--read-cache-share percent]",
        ),
        (
            "inspect key",
            "store --table table --key-json json [--column column ...] [--memory-limit size] \
             [--read-memory size] [--read-cache-share percent] [--read-work n] \
             [--read-statement-timeout-ms n] [--read-result-rows n] [--read-result-bytes n] \
             [--read-hydration-notice-ms n]",
        ),
        ("inspect blob", "store --hash hash"),
        ("inspect sync-apply-state", "store"),
    ] {
        let args: Vec<_> = command.split_whitespace().collect();
        let help = shell(&dir, &[&args[..], &["--help"]].concat(), "")
            .ok()
            .stdout;
        let syntax = format!("contextdb {command} {usage}");
        assert!(help.lines().any(|line| line == syntax), "{help}");
        for flag in usage
            .split_whitespace()
            .map(|w| w.trim_start_matches('['))
            .filter(|w| w.starts_with("--"))
        {
            let mut lines = help.lines();
            assert!(lines.any(|l| l.trim_start().starts_with(flag)), "{help}");
            assert!(
                lines
                    .next()
                    .is_some_and(|l| l.starts_with(' ') && !l.trim().is_empty()),
                "{help}"
            );
        }
        let wrong = shell(&dir, &args, "");
        assert_eq!(wrong.code, Some(2));
        assert!(
            wrong
                .stderr
                .lines()
                .any(|l| l.strip_prefix("usage:").is_some_and(|s| s.trim() == syntax)),
            "{}",
            wrong.stderr
        );
    }
    let top = shell(&dir, &["--help"], "").stdout;
    for word in [
        "purge",
        "snapshot",
        "inspect",
        "doctor",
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

/// A command called without its arguments names the missing ones by what they are: the store, and
/// for an export the copy. The value of a flag, as in `--table <TABLE>`, is not looked at.
#[test]
fn a_command_without_its_arguments_asks_for_a_store_and_an_export_also_for_a_copy() {
    let dir = folder("missing-arguments-named");
    for (command, wanted) in [
        ("snapshot export", &["<STORE>", "<COPY>"][..]),
        ("purge", &["<STORE>"]),
        ("reset", &["<STORE>"]),
        ("doctor", &["<STORE>"]),
        ("inspect key", &["<STORE>"]),
        ("inspect blob", &["<STORE>"]),
        ("inspect sync-apply-state", &["<STORE>"]),
    ] {
        let args: Vec<_> = command.split_whitespace().collect();
        let run = shell(&dir, &args, "");
        assert_eq!(run.code, Some(2), "contextdb {command}: {}", run.stderr);
        let mut named = Vec::new();
        let mut before = "";
        for word in run.stderr.split_whitespace() {
            let value = before.trim_start_matches('-').to_uppercase();
            let value_of_a_flag = word == format!("<{}>", value.replace('-', "_"));
            if word.starts_with('<') && !value_of_a_flag {
                named.push(word);
            }
            before = word;
        }
        assert_eq!(
            named, wanted,
            "contextdb {command} tells the user which arguments are missing, by the names of \
             what they are: {}",
            run.stderr
        );
    }
}

#[test]
fn compact_runs_to_the_end_and_stops_for_a_reader() {
    let (dir, store) = folder_with_store("compact-to-the-end");
    let row = |i| format!("INSERT INTO notes VALUES ({i}, '{}');\n", "x".repeat(6000));
    // Half of 2,000 large rows deleted from the low end: once leaves a delete empties join, the
    // pass still has pages to move past its first step, where the next compact meets the reader.
    let sql = (1..=2000).map(row).collect::<String>();
    let create = CREATE_NOTES.replace(");", ") HISTORY CURRENT ONLY SYNC OFF;");
    let free = format!("{create}BEGIN;\n{sql}COMMIT;\nDELETE FROM notes WHERE id < 1001;\n");
    run_write(&dir, &store, free).ok();
    let vacuum = |input: &str| {
        let run = shell(&dir, &[arg(&store), "--write", "--json"], input).ok();
        documents(&run.stdout).pop().unwrap()["result"]["rows"][0].clone()
    };
    let length = || std::fs::metadata(store.join("data")).unwrap().len();
    let held = vacuum("DECLARE c CURSOR FOR SELECT id FROM notes;\nVACUUM;\n");
    assert_eq!(
        held["waits_for"], "readers",
        "an open cursor keeps its view: {held}"
    );
    let before = length();
    let rest = vacuum("VACUUM;\n");
    let ended = length();
    assert_eq!(rest["waits_for"], Json::Null);
    assert!(ended < before, "{rest}");
    let given = rest["given_back_bytes"].as_u64().unwrap();
    // Opening the store goes on with the pass that was under way, so any part of the room, and
    // all of it, can be back before `VACUUM` is asked.
    assert!(
        given <= before - ended,
        "it claims no more than the file lost: {rest}"
    );
    let all = vacuum("VACUUM;\n");
    assert_eq!(all["given_back_bytes"], json!(0));
    assert_eq!(all["waits_for"], Json::Null);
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
    let after = "FETCH c;\nFETCH 5 IN c;\nFETCH NEXT FROM c;\nDECLARE d CURSOR FOR SELECT id FROM notes ORDER BY id;\nFETCH d;\nCLOSE d;\nFETCH c;\nDECLARE w CURSOR FOR INSERT INTO notes VALUES (3, 'x');\nDECLARE e CURSOR FOR EXPLAIN SELECT 1;\n";
    let run = shell(
        &dir,
        &[arg(&store), "--json"],
        format!("{declare}{declare}{after}"),
    );
    // FETCH with no count gives one row; a finished cursor keeps its name and gives empty
    // pages until CLOSE or until the next DECLARE takes its place, which then reads from the
    // start and leaves no cursor named c.
    let pages: Json = documents(&run.stdout)
        .iter()
        .filter_map(|document| Some(document.get("cursor")?["rows"].clone()))
        .collect();
    assert_eq!(
        pages,
        json!([[{"id": 1}], [{"id": 2}], [], [{"id": 1}]]),
        "a DECLARE beside a cursor with rows left is refused, so it keeps its place: {}",
        run.stdout
    );
    let kinds = "cursor_already_open cursor_not_found read_only_session cursor_invalid_statement";
    for kind in kinds.split_whitespace() {
        let said = run.stderr.contains(&format!("\"kind\":\"{kind}\""));
        assert!(said, "{kind} is the kind of a refusal: {}", run.stderr);
    }
    let usage = "\"class\":\"command\",\"detail\":{\"kind\":\"cursor_invalid_statement\"";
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
            &["a cursor reads committed data only\nhelp:  COMMIT or ROLLBACK first"][..],
        ),
        (
            &write,
            format!("{declare}BEGIN;\n"),
            &["a cursor is open and reads committed data only\nhelp:  CLOSE it first"],
        ),
        (
            &write[..1],
            "DECLARE s SCROLL CURSOR FOR SELECT id FROM notes;\n".into(),
            &["SCROLL cursors are not supported"],
        ),
        (
            &write[..1],
            "DECLARE h CURSOR WITH HOLD FOR SELECT id FROM notes;\n".into(),
            &["WITH HOLD is not supported: no transaction runs while a cursor is open"],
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
    run_write(&dir, &store, format!("{CREATE_NOTES}SET MEMORY_LIMIT 64M;\n")).ok();
    let rows: Vec<String> = (1000..=1500).map(|n| format!("({n}, 'n')")).collect();
    let input = format!(
        "SHOW MEMORY_LIMIT;\n\
         WITH n AS (SELECT id FROM notes) SELECT id FROM n;\nSHOW MEMORY_LIMIT;\n\
         INSERT INTO notes (id, body) VALUES (1, '{}');\n\
         INSERT INTO notes (id, body) VALUES {};\n\
         SELECT id FROM notes WHERE id >= 1000;\n",
        "x".repeat(6 << 20),
        rows.join(", ")
    );
    let run = after_maintenance(&dir, &store, input);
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
    let line = 136 + "WITH n AS (SELECT id FROM notes) SELECT id FROM n".len() as u64;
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
        errors.len() == 2
            && run
                .stderr
                .matches("help:  open the store for writing, with --write")
                .count()
                == 2,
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
            run.stderr
                .contains("the store already holds more than this limit"),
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
fn a_transaction_begins_and_ends_however_it_is_written() {
    let (dir, store) = folder_with_store("transaction-spelling");
    run_write(&dir, &store, CREATE_NOTES).ok();
    for (id, suffix) in [(1, "tRaNsAcTiOn"), (2, "WoRk"), (3, "")] {
        let sql = format!(
            "/* start */ bEgIn/* here */{suffix} -- at the end
            ;
            INSERT INTO notes VALUES ({id}, 'kept');
            cOmMiT /* here */ {suffix} /* end */;
            BeGiN {suffix};
            DELETE FROM notes;
            -- forget this delete
            rOlLbAcK/* here */{suffix};\n"
        );
        let run = run_write(&dir, &store, sql).ok();
        assert!(!run.stderr.contains("warning:"), "{}", run.stderr);
        let saved = run_json(&dir, &store, "SELECT COUNT(*) AS n FROM notes;\n").ok();
        assert_eq!(
            documents(&saved.stdout)[0]["result"]["rows"],
            json!([{"n":id}])
        );
    }
}

#[test]
fn a_wrong_transaction_command_leaves_the_transaction_as_it_was() {
    let (dir, store) = folder_with_store("transaction-usage");
    run_write(&dir, &store, CREATE_NOTES).ok();
    for command in ["BEGIN", "COMMIT", "ROLLBACK"] {
        let sql = match command {
            "BEGIN" => {
                "BEGIN tidy;
                        INSERT INTO notes VALUES (1, 'outside');"
            }
            "COMMIT" => {
                "BEGIN;
                         INSERT INTO notes VALUES (2, 'undone');
                         COMMIT WORK tidy;
                         ROLLBACK;"
            }
            _ => {
                "BEGIN;
                  INSERT INTO notes VALUES (3, 'kept');
                  ROLLBACK tidy;
                  COMMIT;"
            }
        };
        let run = shell(
            &dir,
            &[arg(&store), "--write", "--json"],
            format!("{sql}\n"),
        );
        let errors = run.refusals();
        assert_eq!(errors.len(), 1, "{}", run.stderr);
        let error = &errors[0]["error"];
        assert_eq!(error["detail"]["kind"], "wrong_command", "{error}");
        let usage = format!("{command} [TRANSACTION | WORK]");
        assert!(error["usage"] == usage, "{error}");
    }
    let saved = run_json(&dir, &store, "SELECT id FROM notes ORDER BY id;\n").ok();
    assert_eq!(
        documents(&saved.stdout)[0]["result"]["rows"],
        json!([{"id":1},{"id":3}])
    );
}

#[test]
fn the_shell_and_sql_end_a_nested_comment_at_the_same_place() {
    let (dir, store) = folder_with_store("nested-comment");
    run_write(&dir, &store, CREATE_NOTES).ok();
    let input = "SELECT /* outer /* inner */ ; SELECT 2; /* again */ */ 1 AS n;\n";
    let run = run_json(&dir, &store, input).ok();
    let answers = documents(&run.stdout);
    assert_eq!(answers.len(), 1);
    assert_eq!(answers[0]["result"]["rows"], json!([{"n":1}]));
    let open = run_json(&dir, &store, "/* /* */ SELECT 1;\n");
    assert_eq!(open.code, Some(1), "{}", open.stderr);
    assert!(open.stdout.is_empty());
    let errors = open.refusals();
    assert_eq!(errors.len(), 1, "{}", open.stderr);
    assert_eq!(errors[0]["error"]["detail"]["kind"], "syntax_error");
}

#[test]
fn a_table_argument_must_be_one_name_before_it_is_cut_to_63_bytes() {
    let (dir, store) = folder_with_store("one-name-before-cut");
    let table = "t".repeat(63);
    let sql = format!(
        "CREATE TABLE {table} (id INTEGER PRIMARY KEY);\n\
         INSERT INTO {table} VALUES (1), (2);\n"
    );
    run_write(&dir, &store, sql).ok();
    let key = r#"{"column":"id","value":{"Int64":1}}"#;
    for typed in [
        format!("{table} WHERE id = 1"),
        format!("{table},other"),
        format!("1{table}"),
        format!("/*hidden*/{table}"),
        format!("\"{table}"),
        format!("{table}$"),
        format!("{table}/*note*/"),
        format!("{table}\""),
        format!("\"{table}\"extra"),
    ] {
        let refused = |run: Run| {
            assert_eq!(run.code, Some(1), "{typed}: {}{}", run.stdout, run.stderr);
            assert!(run.stdout.is_empty(), "{typed}: {}", run.stdout);
            let errors = run.refusals();
            assert_eq!(errors.len(), 1, "{typed}: {}", run.stderr);
            assert_eq!(
                errors[0]["error"]["class"], "command",
                "{typed}: {}",
                run.stderr
            );
        };
        let path = arg(&store);
        refused(shell(
            &dir,
            &["--json", "purge", path, "--table", &typed, "--force"],
            "",
        ));
        refused(shell(
            &dir,
            &[
                "--json",
                "inspect",
                "key",
                path,
                "--table",
                &typed,
                "--key-json",
                key,
            ],
            "",
        ));
        for command in [".schema", "\\d"] {
            refused(run_json(&dir, &store, format!("{command} {typed}\n")));
        }
    }
    let read = format!("SELECT id FROM {table} ORDER BY id;\n");
    let saved = run_json(&dir, &store, read).ok();
    assert_eq!(
        documents(&saved.stdout)[0]["result"]["rows"],
        json!([{"id":1},{"id":2}])
    );
}

fn too_deep_comment() -> String {
    format!("{} text {}", "/*".repeat(65), "*/".repeat(65))
}

fn refused_by_comment_depth(run: &Run, count: usize) {
    let errors = run.refusals();
    assert_eq!(errors.len(), count, "{}{}", run.stdout, run.stderr);
    for document in errors {
        let error = &document["error"];
        assert_eq!(error["detail"]["kind"], "nesting_too_deep", "{error}");
        assert!(
            error["message"]
                .as_str()
                .unwrap()
                .contains("nesting of 65 is deeper than the limit of 64"),
            "{error}"
        );
    }
}

#[test]
fn a_comment_past_the_depth_limit_cannot_begin_or_end_a_transaction() {
    let (dir, store) = folder_with_store("deep-commit");
    run_write(&dir, &store, CREATE_NOTES).ok();
    let nested = too_deep_comment();
    let sql = format!(
        "BEGIN {nested};
        INSERT INTO notes VALUES (1, 'outside');
        BEGIN;
        INSERT INTO notes VALUES (2, 'undone');
        COMMIT {nested};
        ROLLBACK;
        BEGIN;
        INSERT INTO notes VALUES (3, 'kept');
        ROLLBACK {nested};
        COMMIT;\n"
    );
    let run = shell(&dir, &[arg(&store), "--write", "--json"], sql);
    refused_by_comment_depth(&run, 3);
    let saved = run_json(&dir, &store, "SELECT id FROM notes ORDER BY id;\n").ok();
    assert_eq!(
        documents(&saved.stdout)[0]["result"]["rows"],
        json!([{"id":1},{"id":3}])
    );
}

#[test]
fn a_comment_past_the_depth_limit_leaves_a_cursor_in_place() {
    let dir = folder("deep-cursor");
    let store = notes_store(&dir, "store", 2);
    let nested = too_deep_comment();
    let sql = format!(
        "DECLARE {nested} other CURSOR FOR SELECT id FROM notes;
        DECLARE c CURSOR FOR SELECT id FROM notes ORDER BY id;
        FETCH {nested} c;
        CLOSE {nested} c;
        FETCH c;\n"
    );
    let run = run_json(&dir, &store, sql);
    refused_by_comment_depth(&run, 3);
    let answers = documents(&run.stdout);
    assert_eq!(answers.len(), 2, "{}", run.stdout);
    assert_eq!(answers[1]["cursor"]["rows"], json!([{"id":1}]));
}

#[test]
fn a_comment_alone_past_the_depth_limit_stops_a_script_at_first_refusal() {
    let (dir, store) = folder_with_store("deep-comment-alone");
    run_write(&dir, &store, CREATE_NOTES).ok();
    let input = format!("{}\nSELECT 1 AS n;\n", too_deep_comment());
    let stopped = shell(
        &dir,
        &[arg(&store), "--json", "--stop-at-first-refusal"],
        &input,
    );
    refused_by_comment_depth(&stopped, 1);
    assert_eq!(stopped.code, Some(1));
    assert!(stopped.stdout.is_empty(), "{}", stopped.stdout);

    let continued = run_json(&dir, &store, input);
    refused_by_comment_depth(&continued, 1);
    assert_eq!(continued.code, Some(1));
    let answers = documents(&continued.stdout);
    assert_eq!(answers.len(), 1);
    assert_eq!(answers[0]["result"]["rows"], json!([{"n":1}]));
}

#[test]
fn a_key_column_must_be_one_name_before_it_is_cut_to_63_bytes() {
    let (dir, store) = folder_with_store("one-key-name-before-cut");
    let column = "c".repeat(63);
    let sql =
        format!("CREATE TABLE t ({column} INTEGER PRIMARY KEY);\nINSERT INTO t VALUES (1);\n");
    run_write(&dir, &store, sql).ok();
    let key = json!({"column":format!("{column},other"), "value":{"Int64":1}}).to_string();
    let run = shell(
        &dir,
        &[
            "--json",
            "inspect",
            "key",
            arg(&store),
            "--table",
            "t",
            "--key-json",
            &key,
        ],
        "",
    );
    assert_eq!(run.code, Some(1), "{}", run.stderr);
    assert!(run.stdout.is_empty(), "{}", run.stdout);
    let errors = run.refusals();
    assert_eq!(errors.len(), 1, "{}", run.stderr);
    assert_eq!(
        errors[0]["error"]["detail"]["kind"], "not_a_column_name",
        "{}",
        run.stderr
    );
}

#[test]
fn schema_uses_sql_case_even_when_both_tables_exist() {
    let (dir, store) = folder_with_store("schema-both");
    let sql =
        "CREATE TABLE orders (lower_id INTEGER);\nCREATE TABLE \"Orders\" (mixed_id INTEGER);\n";
    run_write(&dir, &store, sql).ok();
    for command in [".schema", "\\d"] {
        let input = format!("{command} Orders\n{command} \"Orders\"\n");
        let run = run_json(&dir, &store, input).ok();
        let answers = documents(&run.stdout);
        assert_eq!(answers.len(), 2);
        for (answer, table, column) in [
            (&answers[0], "orders", "lower_id"),
            (&answers[1], "Orders", "mixed_id"),
        ] {
            assert_eq!(answer["schema"]["table"], table);
            assert_eq!(answer["schema"]["columns"][0]["name"], column);
        }
    }
}
