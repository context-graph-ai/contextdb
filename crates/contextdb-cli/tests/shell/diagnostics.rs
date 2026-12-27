fn help_entries(run: Run) -> Vec<Json> {
    let run = run.ok();
    let docs = documents(&run.stdout);
    assert_eq!(docs.len(), 1, "{}", run.stdout);
    let entries = docs[0]["help"].as_array().unwrap();
    assert!(!entries.is_empty());
    for entry in entries {
        assert!(
            entry
                .get("note")
                .is_some_and(|note| note.is_null() || note.is_string()),
            "{entry}"
        );
        for key in ["name", "usage", "does"] {
            assert!(
                entry[key].as_str().is_some_and(|s| !s.trim().is_empty()),
                "{entry}"
            );
        }
    }
    entries.clone()
}

fn one_refusal(run: Run, code: i32) -> Json {
    assert_eq!(run.code, Some(code), "{}", run.stderr);
    let errors = run.refusals();
    assert_eq!(errors.len(), 1, "{}", run.stderr);
    errors[0]["error"].clone()
}

#[test]
fn a_long_syntax_is_whole_in_json_and_named_in_plain_text() {
    let dir = folder("long-syntax");
    let sql = "CREATE TABLE t ( ;\n";
    let run = run_write(&dir, Path::new("store"), sql);
    assert_eq!(run.code, Some(1));
    assert!(
        run.stderr
            .lines()
            .any(|line| line == "usage: .help create table shows it"),
        "{}",
        run.stderr
    );
    assert!(!run.stderr.contains("PRIMARY KEY"));
    let args = ["store", "--write", "--json"];
    let entries = help_entries(shell(&dir, &args, ".help CrEaTe TaBlE\n"));
    assert_eq!(entries.len(), 1);
    let usage = entries[0]["usage"].as_str().unwrap();
    assert!(usage.lines().count() > 4 && usage.contains("PRIMARY KEY"));
    let error = one_refusal(shell(&dir, &args, sql), 1);
    assert_eq!(error["class"], "sql");
    assert_eq!(error["usage"], usage);
}

#[test]
fn a_mistyped_statement_name_gets_no_usage() {
    let dir = folder("wrong-name");
    let error = one_refusal(
        shell(
            &dir,
            &["store", "--write", "--json"],
            "CREATE SCHEDUL tidy EVERY 1 SECONDS;\n",
        ),
        1,
    );
    assert_eq!(error["detail"]["kind"], "unexpected_word");
    assert!(
        error["message"].as_str().unwrap().contains("'SCHEDUL'"),
        "{error}"
    );
    assert!(error["usage"].is_null(), "{error}");
}

#[test]
fn help_finds_a_prefix_before_a_word_in_the_syntax() {
    let dir = folder("prefix");
    run_write(&dir, Path::new("store"), "").ok();
    let ask = |words| {
        help_entries(shell(
            &dir,
            &["store", "--json"],
            format!(".help {words}\n"),
        ))
    };
    let entries = ask("creATE");
    let expected: Vec<_> = ask("")
        .into_iter()
        .filter(|e| e["name"].as_str().unwrap().starts_with("CREATE "))
        .collect();
    assert!(expected.len() >= 8);
    assert_eq!(entries, expected);
    let vector = ask("vector");
    let select = vector.iter().find(|e| e["name"] == "SELECT").unwrap()["usage"]
        .as_str()
        .unwrap();
    let (_, rest) = select.split_once("USE VECTOR").unwrap();
    assert!(rest.contains("LIMIT"), "{select}");
    assert!(!json!(vector).to_string().to_lowercase().contains("sq4"));
}

#[test]
fn an_unknown_help_topic_fails_a_pipe() {
    let dir = folder("fish");
    let run = run_write(&dir, Path::new("store"), ".help fish\n");
    assert_eq!(run.code, Some(1));
    assert!(run.stderr.contains("no help for 'fish'"), "{}", run.stderr);
}

#[test]
fn help_leaves_a_transaction_open() {
    let dir = folder("help-transaction");
    let store = Path::new("store");
    run_write(&dir, store, "CREATE TABLE t (id INTEGER PRIMARY KEY);\n").ok();
    for (id, end) in [(42, "COMMIT"), (43, "ROLLBACK")] {
        let sql = format!("BEGIN;\nINSERT INTO t VALUES ({id});\n.help create sink\n{end};\n");
        let run = run_write(&dir, store, sql).ok();
        assert!(!run.stderr.contains("no transaction"), "{}", run.stderr);
        let run = run_read(&dir, store, "SELECT id FROM t ORDER BY id;\n").ok();
        assert_eq!(tables(&run.stdout), [[["id"], ["42"]]]);
    }
}

#[test]
fn help_for_a_program_command_opens_no_store() {
    let dir = folder("help-no-store");
    let entries = help_entries(shell(&dir, &["--json", "purge", "--help"], ""));
    assert_eq!(
        entries,
        help_entries(shell(&dir, &["--json", "help", "purge"], ""))
    );
    let names: Vec<_> = entries.iter().map(|e| e["name"].as_str().unwrap()).collect();
    let flags = [
        "--table",
        "--force",
        "--json",
        "--write",
        "--memory-limit",
        "--disk-limit",
    ];
    assert_eq!(names[0], "contextdb purge");
    assert_eq!(names.len(), 1 + flags.len(), "{names:?}");
    assert!(flags.iter().all(|flag| names.contains(flag)), "{names:?}");
    assert!(listing(&dir).is_empty());
}

#[test]
fn a_refused_flag_has_its_own_usage_in_json() {
    let dir = folder("bad-flag");
    let entries = help_entries(shell(&dir, &["--json", "--help"], ""));
    let flag = entries
        .iter()
        .find(|e| e["name"] == "--read-memory")
        .unwrap();
    let error = one_refusal(
        shell(&dir, &["store", "--read-memory", "0", "--json"], ""),
        2,
    );
    assert_eq!(error["class"], "command");
    assert_eq!(error["usage"], flag["usage"]);
    assert!(error["message"].as_str().unwrap().contains("--read-memory"));
    assert!(error["help"][0].as_str().unwrap().contains("64M"));
}

#[test]
fn the_result_byte_limit_alone_starts_a_session() {
    let dir = folder("only-byte-limit");
    run_write(&dir, Path::new("store"), "CREATE TABLE t (id INTEGER);\n").ok();
    let args = ["store", "--json", "--read-result-bytes", "1"];
    shell(&dir, &args, "").ok();
    let error = one_refusal(shell(&dir, &args, ".tables\n"), 1);
    assert_eq!(error["class"], "io");
    let detail = &error["detail"];
    assert_eq!(detail["kind"], "read_limit_exceeded");
    assert_eq!(detail["value"], 1);
    assert!(detail["required_bytes"].as_u64().unwrap() > 1);
    assert!(detail.get("required_setting").is_none());
    assert_eq!(error["help"], json!(["raise --read-result-bytes"]));
}

#[test]
fn a_wrong_command_shows_only_its_own_usage() {
    let dir = folder("command-usage");
    let args = ["store", "--write", "--json"];
    for command in [".exit now", ".schema"] {
        let error = one_refusal(shell(&dir, &args, format!("{command}\n")), 1);
        assert_eq!(error["class"], "command");
        assert_eq!(error["detail"]["kind"], "wrong_command");
        let name = command.split_whitespace().next().unwrap();
        let entries = help_entries(shell(&dir, &args, format!(".help {name}\n")));
        assert_eq!(error["usage"], entries[0]["usage"]);
        assert!(error["usage"].as_str().unwrap().contains(name));
        assert!(!error["usage"].as_str().unwrap().contains(".tables"));
    }
}

#[test]
fn a_refused_fetch_keeps_the_whole_quoted_cursor_name() {
    let dir = folder("quoted-remedy");
    run_write(
        &dir,
        Path::new("store"),
        "CREATE TABLE t (id INTEGER); INSERT INTO t VALUES (1),(2),(3);\n",
    )
    .ok();
    let args = ["store", "--json", "--read-result-rows", "2"];
    let declare = "DECLARE \"my cursor\" CURSOR FOR SELECT id FROM t;";
    let error = one_refusal(
        shell(
            &dir,
            &args,
            format!("{declare}\nFETCH 3 FROM \"my cursor\";\n"),
        ),
        1,
    );
    let remedy = error["detail"]["remedy_command"].as_str().unwrap();
    assert_eq!(remedy, "FETCH 2 FROM \"my cursor\"");
    shell(&dir, &args, format!("{declare}\n{remedy};\n")).ok();
}

#[test]
fn help_leaves_the_cursor_at_the_next_row() {
    let dir = folder("help-cursor");
    let store = Path::new("store");
    run_write(
        &dir,
        store,
        "CREATE TABLE t (id INTEGER); INSERT INTO t VALUES (1),(2);\n",
    )
    .ok();
    let run = run_read(&dir,store,"DECLARE c CURSOR FOR SELECT id FROM t ORDER BY id;\nFETCH 1 FROM c;\n.help\nFETCH 1 FROM c;\n").ok();
    let rows = tables(&run.stdout);
    assert_eq!(rows[0][1], ["1"]);
    assert_eq!(rows[1][1], ["2"]);
}

#[test]
fn a_bad_size_says_which_sizes_work() {
    let dir = folder("bad-size");
    let args = ["store", "--write", "--json"];
    let error = one_refusal(shell(&dir, &args, "SET MEMORY_LIMIT 512x;\n"), 1);
    assert_eq!(error["message"], "invalid value for MEMORY_LIMIT: '512x'");
    assert_eq!(
        error["help"],
        json!(["give a size such as 64M or UNLIMITED or DEFAULT"])
    );
    shell(
        &dir,
        &args,
        "SET MEMORY_LIMIT 64M; SET MEMORY_LIMIT UNLIMITED; SET MEMORY_LIMIT DEFAULT;\n",
    )
    .ok();
}

#[test]
fn raise_keeps_the_users_own_words() {
    let dir = folder("raise-words");
    let words = "open a read session and ReadLimits::statement_timeout";
    let error = one_refusal(
        shell(
            &dir,
            &["store", "--write", "--json"],
            format!("SELECT RAISE('{words}');\n"),
        ),
        1,
    );
    assert!(
        error["message"].as_str().unwrap().contains(words),
        "{error}"
    );
}

#[test]
fn a_wrong_schedule_shows_its_own_syntax() {
    let dir = folder("wrong-schedule");
    let args = ["store", "--write", "--json"];
    let entries = help_entries(shell(&dir, &args, ".help create schedule\n"));
    assert_eq!(entries.len(), 1);
    let error = one_refusal(
        shell(&dir, &args, "CREATE SCHEDULE tidy EVRY '10 minutes';\n"),
        1,
    );
    assert_eq!(error["detail"]["kind"], "unexpected_word");
    assert_eq!(
        error["message"],
        "syntax error at line 1, column 17, at or near 'tidy'"
    );
    assert_eq!(error["usage"], entries[0]["usage"]);
}

/// A script names the place where a user finds the mistake: the line of his script and the
/// column in that line, once. The mistake is the one `)` of each script.
#[test]
fn a_syntax_error_in_a_script_names_its_line_and_column_once() {
    let (dir, store) = folder_with_store("script-place");
    run_write(&dir, &store, "CREATE TABLE notes (id INTEGER PRIMARY KEY);\n").ok();
    // A statement is open at the end of each line, and one ends on each.
    let open = format!("SELECT\n{}* FROM );\n", "1; SELECT\n".repeat(300));
    for script in [
        open.as_str(),
        "SELECT * FROM );\n",
        "SELECT 1;\n\n-- the notes\nSELECT 'é'; SELECT * FROM );\n",
        "SELECT 1; SELECT id\n  FROM\n    );\n",
        "SELECT 1;\n  SELECT 2;   SELECT 3; SELECT * FROM );\n",
        "SELECT 1;\n.explain SELECT * FROM )\n",
        "SELECT 1;\nDECLARE c CURSOR FOR SELECT * FROM );\n",
        "SELECT 1; DECLARE c CURSOR FOR\n SELECT * FROM );\n",
        // Before the statement: indentation, wide spaces of several bytes, and other `;`.
        "    SELECT * FROM );\n",
        "SELECT 1;\n\t SELECT * FROM );\n",
        "\u{2003}SELECT * FROM );\n",
        "SELECT 1;\u{3000}\u{3000}SELECT 2; SELECT * FROM );\n",
        "    ;SELECT * FROM );\n",
        "SELECT 1;  ;; ; SELECT * FROM );\n",
        "\u{2003};\u{2003}SELECT * FROM );\n",
        // Letters of several bytes in the statement, before the mistake.
        "  SELECT 'é', '日本' FROM );\n",
        "/* é */ SELECT 1; SELECT * FROM );\n",
        // A statement of several lines, and one that begins where such a one ends.
        "\u{2003}SELECT id,\n   'é' FROM );\n",
        "  SELECT 1,\n   'é';  SELECT * FROM );\n",
        "\n  \n\u{2003}\n  SELECT id\n  FROM\n);\n",
        // The shell's own command.
        "  .explain SELECT * FROM )\n",
        "\u{2003}.explain   SELECT 'é' FROM );\n",
        "SELECT 1;\n\t.explain\u{2003}SELECT * FROM )\n",
        "  DECLARE c CURSOR FOR   SELECT * FROM );\n",
    ] {
        let before = &script[..script.find(')').unwrap()];
        let line = before.matches('\n').count() + 1;
        let column = before.rsplit('\n').next().unwrap().chars().count() + 1;
        let place = format!("syntax error at line {line}, column {column}, at or near ')'");
        let run = run_read(&dir, &store, script);
        assert_eq!(run.code, Some(1), "{script}{}", run.stderr);
        assert_eq!(
            run.errors(),
            [format!("Error: {place}")],
            "one place, as the script has it:\n{script}"
        );
        let error = one_refusal(run_json(&dir, &store, script), 1);
        assert_eq!(error["message"], place, "{script}");
    }
}

#[test]
fn the_lower_limit_counts_when_a_cursor_and_a_statement_disagree() {
    let dir = folder("paired-limits");
    run_write(&dir, Path::new("store"), "").ok();
    for flags in [
        "--read-cursor-lifetime-ms 1000",
        "--read-result-rows 150 --read-cursor-page-rows 200",
        "--read-result-bytes 200 --read-cursor-page-bytes 300",
        "--read-cursor-idle-ms 2000 --read-cursor-lifetime-ms 1000",
    ] {
        let args: Vec<_> = std::iter::once("store")
            .chain(flags.split_whitespace())
            .collect();
        shell(&dir, &args, "").ok();
    }
}

#[test]
fn zero_memory_names_the_flag_that_refused_it() {
    let dir = folder("memory-zero");
    for flag in ["--read-memory", "--memory-limit"] {
        let start = |value| shell(&dir, &["store", "--write", flag, value], "");
        let refused = start("0");
        assert_eq!(refused.code, Some(2));
        assert!(
            refused.stderr.contains(flag) && refused.stderr.contains("64M"),
            "{}",
            refused.stderr
        );
        for value in ["64M", "UNLIMITED", "DEFAULT"] {
            start(value).ok();
        }
    }
}

#[test]
fn a_memory_limit_too_low_keeps_its_numbers_and_advice() {
    let dir = folder("memory-advice");
    let error = one_refusal(
        shell(
            &dir,
            &["store", "--write", "--json"],
            "SET MEMORY_LIMIT 1M;\n",
        ),
        1,
    );
    assert_eq!(error["class"], "io");
    let detail = &error["detail"];
    assert_eq!(detail["limit_bytes"], 1 << 20);
    assert!(
        detail["requested_bytes"].as_u64().unwrap() > detail["available_bytes"].as_u64().unwrap()
    );
    assert!(
        error["help"]
            .as_array()
            .unwrap()
            .iter()
            .any(|line| line.as_str().unwrap().contains("smallest limit")),
        "{error}"
    );
    assert!(!error.to_string().contains("DatabaseOpenOptions"));
}

#[test]
fn the_advice_for_a_full_sink_allows_an_unlimited_sink() {
    let dir = folder("sink-advice");
    let args = ["store", "--write", "--json"];
    let setup = "CREATE TABLE t (id INTEGER PRIMARY KEY);
CREATE EVENT TYPE added WHEN INSERT ON t;
CREATE SINK sink1 MAX_WAITING_BYTES 1 OVERFLOW_POLICY 'refuse-writes';
CREATE ROUTE send EVENT added TO sink1;
";
    shell(&dir, &args, setup).ok();
    let error = one_refusal(shell(&dir, &args, "INSERT INTO t VALUES (1);\n"), 1);
    assert_eq!(error["detail"]["kind"], "sink_backlog_full");
    let actions = error["help"].as_array().unwrap();
    assert_eq!(actions.len(), 5);
    assert_eq!(
        actions[4],
        "for no limit write it without both clauses, MAX_WAITING_BYTES and OVERFLOW_POLICY"
    );
    shell(
        &dir,
        &args,
        "CREATE OR REPLACE SINK sink1;\nINSERT INTO t VALUES (1);\n",
    )
    .ok();
}

#[test]
fn the_advice_for_probes_in_create_table_leaves_out_the_clause() {
    let dir = folder("probes-advice");
    let args = ["store", "--write", "--json"];
    let create = |clause| {
        shell(
            &dir,
            &args,
            format!("CREATE TABLE p (id INTEGER PRIMARY KEY, v VECTOR(2) {clause});\n"),
        )
    };
    let error = one_refusal(create("PROBES 0"), 1);
    assert_eq!(
        error["help"],
        json!(["give a whole number from 1 to 4294967295 or leave the clause out for the default"])
    );
    create("").ok();
    shell(
        &dir,
        &args,
        "ALTER TABLE p ALTER COLUMN v SET PROBES DEFAULT;\n",
    )
    .ok();
}

#[test]
fn a_reader_that_cannot_register_is_told_when_to_come_back() {
    let (dir, store) = folder_with_store("no-reader-access");
    let writer = Database::open(&store).unwrap();
    let readers = store.join("readers");
    let original = std::fs::metadata(&readers).unwrap().permissions();
    std::fs::set_permissions(&readers, Mode::from_mode(0o555)).unwrap();
    let run = run_json(&dir, &store, "SELECT 1;\n");
    std::fs::set_permissions(&readers, original).unwrap();
    let error = one_refusal(run, 1);
    assert_eq!(error["detail"]["kind"], "database_locked");
    let help = error["help"][0].as_str().unwrap();
    assert!(
        help.contains("wait for it to close") && help.contains("may write"),
        "{error}"
    );
    writer.close().unwrap();
    run_read(&dir, &store, "SELECT 1;\n").ok();
}

#[test]
fn each_part_of_a_json_refusal_stays_under_its_key() {
    let dir = folder("json-refusals");
    run_write(&dir, Path::new("store"), "CREATE TABLE parent (id INTEGER PRIMARY KEY);\nCREATE TABLE child (id INTEGER PRIMARY KEY, p INTEGER REFERENCES parent(id));\nINSERT INTO parent VALUES (1), (2);\n").ok();
    std::fs::write(dir.join("once.sql"), "").unwrap();
    for (args, sql, code, advice) in [
        (
            "store --read-result-rows 1",
            "SELECT id FROM parent;\n",
            1,
            "raise --read-result-rows",
        ),
        (
            "store --write",
            "DROP TABLE parent;\n",
            1,
            "drop table 'child' first",
        ),
        ("store", ".nope\n", 1, "type .help"),
        (
            "store",
            "DECLARE a CURSOR FOR SELECT id FROM parent;\nDECLARE a CURSOR FOR SELECT id FROM parent;\n",
            1,
            "CLOSE it first",
        ),
        ("", "", 2, "give the path"),
        ("--nope", "", 2, "--help"),
        (
            "store --write --definition once.sql --definition once.sql",
            "",
            2,
            "rename one",
        ),
    ] {
        let flags: Vec<_> = std::iter::once("--json")
            .chain(args.split_whitespace())
            .collect();
        let run = shell(&dir, &flags, sql);
        documents(&run.stdout);
        let error = one_refusal(run, code);
        let message = error["message"].as_str().unwrap();
        assert!(!message.contains(advice), "{args}: {error}");
        assert!(error["detail"]["kind"].is_string(), "{args}: {error}");
        assert!(
            error
                .get("note")
                .is_some_and(|n| n.is_string() || n.is_null()),
            "{args}: {error}"
        );
        assert!(
            error["help"]
                .as_array()
                .unwrap()
                .iter()
                .any(|a| a.as_str().unwrap().contains(advice)),
            "{args}: {error}"
        );
    }
}

#[test]
fn every_line_of_a_json_script_is_json() {
    let dir = folder("json-lines");
    for flags in [
        &["store", "--write", "--json"][..],
        &["store", "--json"][..],
    ] {
        let script = ".help create sink\nSELECT 1;\n.bad\nSELECT 2;\n";
        let run = shell(&dir, flags, script);
        assert_eq!(run.code, Some(1), "{}", run.stderr);
        let answers = documents(&run.stdout);
        assert_eq!(answers.len(), 3, "{}", run.stdout);
        assert!(answers[0]["help"].is_array());
        let notices = documents(&run.stderr);
        assert!(
            notices.iter().any(|line| line.get("error").is_some()),
            "{}",
            run.stderr
        );
    }
}

#[test]
fn a_flag_outside_its_range_has_the_range_in_a_note() {
    let dir = folder("flag-range");
    let error = one_refusal(
        shell(&dir, &["store", "--read-result-bytes", "0", "--json"], ""),
        2,
    );
    assert_eq!(error["detail"]["kind"], "flag_value");
    assert_eq!(error["usage"], "--read-result-bytes n");
    assert!(error["note"].as_str().unwrap().contains("1.."));
    assert!(!error["message"].as_str().unwrap().contains("1.."));
}

#[test]
fn a_disk_limit_refusal_reports_the_bytes_and_limit_in_json() {
    let dir = folder("disk-limit-details");
    let args = ["store", "--write", "--json"];
    shell(
        &dir,
        &args,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);\nSET DISK_LIMIT 1K;\n",
    )
    .ok();
    // Repeated text compresses and fits in pages the store already holds.
    let mut state = 17_u32;
    let value: String = (0..(2 << 20))
        .map(|_| {
            state = state.wrapping_mul(1664525).wrapping_add(1013904223);
            char::from(b'a' + ((state >> 24) % 26) as u8)
        })
        .collect();
    let sql = format!("INSERT INTO t VALUES (1,'{value}');\n");
    let error = one_refusal(shell(&dir, &args, sql), 1);
    assert_eq!(error["class"], "io", "{error}");
    assert_eq!(error["detail"]["kind"], "disk_limit_exceeded", "{error}");
    assert_eq!(error["detail"]["limit_bytes"], 1024);
    assert!(error["detail"]["current_bytes"].as_u64().unwrap() > 1024);
}
