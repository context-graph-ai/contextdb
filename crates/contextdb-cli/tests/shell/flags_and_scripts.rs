// Which flags a command goes by, what a long script costs, and what a run says when it cannot
// answer.

/// The ids of the notes in a store, by a run of its own.
fn note_ids(dir: &Path, store: &Path) -> Vec<i64> {
    let run = run_json(dir, store, SELECT_NOTES).ok();
    let rows = documents(&run.stdout)[0]["result"]["rows"].clone();
    let ids = rows.as_array().unwrap().iter();
    ids.map(|row| row["id"].as_i64().unwrap()).collect()
}

/// The one refusal of a run that reached no store.
fn refused_flags(dir: &Path, args: &str) -> Json {
    let args: Vec<_> = args.split_whitespace().chain(["--json"]).collect();
    one_refusal(shell(dir, &args, ""), 2)
}

#[test]
fn a_limit_counts_in_front_of_a_command_and_behind_it() {
    let dir = folder("limit-around-a-command");
    notes_store(&dir, "store", 1);
    let key = r#"{"column":"id","value":{"Int64":1}}"#;
    for command in [
        &["purge", "store", "--table", "notes", "--force"][..],
        &["reset", "store", "--force"],
        &["doctor", "store"],
        &["snapshot", "export", "store", "copy"],
        &["inspect", "key", "store", "--table", "notes", "--key-json", key],
    ] {
        let limit = ["--memory-limit", "1M", "--json"];
        for args in [[&limit[..], command].concat(), [command, &limit].concat()] {
            let error = one_refusal(shell(&dir, &args, ""), 1);
            assert_eq!(error["detail"]["limit_bytes"], 1 << 20, "{args:?}: {error}");
        }
    }
}

#[test]
fn write_and_the_disk_limit_may_stand_on_either_side_of_a_command() {
    let dir = folder("write-around-a-command");
    notes_store(&dir, "store", 1);
    for args in [
        "--write purge store --table notes --force --disk-limit 1G",
        "--disk-limit 1G purge store --table notes --force --write",
    ] {
        let args: Vec<_> = args.split_whitespace().collect();
        shell(&dir, &args, "").ok();
    }
}

#[test]
fn a_flag_that_a_command_would_not_apply_is_refused_by_name() {
    let dir = folder("flag-not-applied");
    notes_store(&dir, "store", 1);
    for (args, flag) in [
        ("--stop-at-first-refusal doctor store", "--stop-at-first-refusal"),
        ("--write doctor store", "--write"),
        ("doctor store --read-work 5", "--read-work"),
        ("snapshot export store copy --read-work 1", "--read-work"),
        ("purge store --table notes --force --read-memory 64M", "--read-memory"),
        ("--write --maintenance-poll-ms 5 reset store --force", "--maintenance-poll-ms"),
        ("inspect sync-apply-state store --memory-limit 64M", "--memory-limit"),
    ] {
        let error = refused_flags(&dir, args);
        assert_eq!(error["detail"]["kind"], "flags_not_applied", "{args}: {error}");
        assert_eq!(error["help"], json!([format!("leave {flag} out")]), "{args}");
    }
}

#[test]
fn a_command_refused_for_a_flag_leaves_the_store_as_it_was() {
    let dir = folder("flag-refused-first");
    let store = notes_store(&dir, "store", 2);
    let kept = files(&store);
    refused_flags(&dir, "--stop-at-first-refusal reset store --force");
    refused_flags(&dir, "purge store --table notes --force --read-work 1");
    assert!(files(&store) == kept);
}

#[test]
fn a_definition_beside_a_command_is_refused_before_its_file_is_read() {
    let dir = folder("definition-beside-a-command");
    for command in ["reset store --force", "inspect blob store --hash x"] {
        let args = format!("--write --definition missing.sql {command}");
        let error = refused_flags(&dir, &args);
        assert_eq!(error["detail"]["kind"], "definition_not_applied", "{error}");
    }
}

#[test]
fn a_definition_beside_a_command_is_told_to_come_after_it() {
    let dir = folder("definition-after-a-command");
    let error = refused_flags(&dir, "--write --definition a.sql reset store --force");
    let help = "run contextdb reset first, then open the store with --definition";
    assert_eq!(error["help"], json!([help]));
}

#[test]
fn the_flag_for_the_poll_interval_goes_before_a_definition() {
    let (dir, store) = folder_with_store("poll-flag-before-definition");
    let file = dir.join("poll.sql");
    std::fs::write(&file, "SET MAINTENANCE_POLL_INTERVAL '7 seconds';").unwrap();
    let args = [
        arg(&store),
        "--write",
        "--maintenance-poll-ms",
        "2500",
        "--definition",
        arg(&file),
    ];
    let run = shell(&dir, &args, "SHOW MAINTENANCE_POLL_INTERVAL;\n").ok();
    assert_eq!(tables(&run.stdout)[0][1], ["2500"]);
}

/// The most memory `child` has held so far, in bytes.
#[cfg(target_os = "linux")]
fn peak_memory(child: &std::process::Child) -> u64 {
    let status = std::fs::read_to_string(format!("/proc/{}/status", child.id())).unwrap();
    let peak = status.lines().find_map(|line| line.strip_prefix("VmHWM:"));
    let kib = peak.unwrap().trim().strip_suffix(" kB").unwrap();
    kib.parse::<u64>().unwrap() * 1024
}

/// The most memory that a read of `store` holds while it runs `script`, whose last answer ends
/// with `last`.
#[cfg(target_os = "linux")]
fn peak_of_script(dir: &Path, store: &Path, script: impl Iterator<Item = Vec<u8>>, last: &str) -> u64 {
    let mut child = piped(dir, &[arg(store)]);
    let mut output = BufReader::new(child.stdout.take().unwrap());
    let mut input = child.stdin.take().unwrap();
    script.for_each(|part| input.write_all(&part).unwrap());
    let mut line = String::new();
    while line.trim_end() != last {
        line.clear();
        assert!(output.read_line(&mut line).unwrap() > 0, "no answer ends with {last}");
    }
    let peak = peak_memory(&child);
    drop(input);
    assert!(child.wait().unwrap().success());
    peak
}

#[cfg(target_os = "linux")]
#[test]
fn a_script_of_200_mb_runs_in_less_than_100() {
    let dir = folder("long-script");
    let store = notes_store(&dir, "store", 1);
    let comments = format!("-- {}\n", "x".repeat(996)).repeat(1000);
    let script = std::iter::repeat_n(comments.into_bytes(), 200);
    let script = script.chain([SELECT_NOTES.into()]);
    assert!(peak_of_script(&dir, &store, script, "(1 row)") < 100 << 20);
}

#[cfg(target_os = "linux")]
#[test]
fn one_wide_cell_does_not_make_every_row_of_a_table_take_its_width() {
    let (dir, store) = folder_with_store("wide-cell");
    let rows: Vec<String> = (0..3000).map(|id| format!("({id}, 'x')")).collect();
    let wide = "y".repeat(50_000);
    let rows = rows.join(", ");
    run_write(&dir, &store, CREATE_NOTES).ok();
    run_write(&dir, &store, format!("INSERT INTO notes VALUES {rows};\n")).ok();
    run_write(&dir, &store, format!("INSERT INTO notes VALUES (3000, '{wide}');\n")).ok();
    let script = std::iter::once(SELECT_NOTES.into());
    assert!(peak_of_script(&dir, &store, script, "(3001 rows)") < 100 << 20);
}

/// [`shell`], with its output going to a drive that is full.
#[cfg(target_os = "linux")]
fn shell_on_a_full_drive(dir: &Path, args: &[&str], input: &str) -> Run {
    let full = std::fs::OpenOptions::new().write(true).open("/dev/full");
    let mut command = Command::new(env!("CARGO_BIN_EXE_contextdb"));
    let command = command.args(args).current_dir(dir).stdin(Stdio::piped());
    let child = command
        .stdout(full.unwrap())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    finish_shell(child, input)
}

#[cfg(target_os = "linux")]
#[test]
fn an_answer_that_cannot_be_written_says_why() {
    let dir = folder("answer-on-a-full-drive");
    notes_store(&dir, "store", 1);
    let run = shell_on_a_full_drive(&dir, &["store", "--json"], SELECT_NOTES);
    let error = one_refusal(run, 1);
    assert_eq!(error["class"], "io", "{error}");
    assert_eq!(error["detail"]["kind"], "output_failed", "{error}");
    let message = error["message"].as_str().unwrap();
    assert!(message.starts_with("the answer was not written: No space left"), "{message}");
}

#[cfg(target_os = "linux")]
#[test]
fn a_command_that_did_its_work_succeeds_though_its_answer_was_not_written() {
    let dir = folder("done-on-a-full-drive");
    let store = notes_store(&dir, "store", 1);
    for args in [
        &["doctor", "store"][..],
        &["snapshot", "export", "store", "copy"],
        &["purge", "store", "--table", "notes", "--force"],
    ] {
        let run = shell_on_a_full_drive(&dir, args, "").ok();
        assert!(run.stderr.contains("the answer was not written"), "{}", run.stderr);
    }
    assert!(note_ids(&dir, &store).is_empty());
}

#[cfg(target_os = "linux")]
#[test]
fn a_run_whose_whole_work_is_its_answer_fails_when_it_was_not_written() {
    let dir = folder("answer-is-the-work");
    notes_store(&dir, "store", 1);
    let key = r#"{"column":"id","value":{"Int64":1}}"#;
    for args in [
        &["--help"][..],
        &["--version"],
        &["inspect", "key", "store", "--table", "notes", "--key-json", key],
    ] {
        let run = shell_on_a_full_drive(&dir, args, "");
        assert_eq!(run.code, Some(1), "{args:?}: {}", run.stderr);
    }
}

#[test]
fn a_trace_stands_behind_the_answer_it_tells_of() {
    let dir = folder("trace-behind");
    let store = notes_store(&dir, "store", 1);
    let script = format!(
        ".trace on\n{SELECT_NOTES}DECLARE c CURSOR FOR SELECT id FROM notes;\nFETCH 1 FROM c;\n"
    );
    // Both streams go to one file, as a person reads them.
    let both = std::fs::File::create(dir.join("both")).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_contextdb"));
    let command = command.args([arg(&store), "--json"]).stdin(Stdio::piped());
    let command = command.stdout(both.try_clone().unwrap()).stderr(both);
    finish_shell(command.spawn().unwrap(), script);
    let printed = documents(&std::fs::read_to_string(dir.join("both")).unwrap());
    let keys = printed.iter().map(|line| line.as_object().unwrap().keys().next().unwrap());
    let keys: Vec<_> = keys.collect();
    assert_eq!(keys, ["trace", "result", "trace", "command", "cursor", "trace"]);
}

/// The help of the one refusal of `statement` in a run with these flags, over a store with a note
/// of 8 MB.
fn told_to_raise(test: &str, flags: &[&str], statement: &str) -> Json {
    let (dir, store) = folder_with_store(test);
    let note = "z".repeat(8 << 20);
    run_write(&dir, &store, CREATE_NOTES).ok();
    let mut options = contextdb::DatabaseOpenOptions::default();
    options.hold_background_work();
    let db = Database::open_with_options(&store, options).unwrap();
    let values = params! { "note" => note };
    db.execute("INSERT INTO notes VALUES (1, $note)", &values).unwrap();
    db.close().unwrap();
    let args = [&[arg(&store), "--json"], flags].concat();
    let error = one_refusal(shell(&dir, &args, statement), 1);
    assert_eq!(error["detail"]["kind"], "memory_limit_exceeded", "{error}");
    error["help"].clone()
}

#[test]
fn a_read_over_the_memory_limit_names_that_flag() {
    let help = told_to_raise("raise-memory", &["--memory-limit", "12M"], SELECT_NOTES);
    assert_eq!(help, json!(["raise --memory-limit"]));
}

#[test]
fn a_read_over_its_own_limit_names_the_flag_for_reads() {
    let help = told_to_raise("raise-read", &["--read-memory", "12M"], SELECT_NOTES);
    assert_eq!(help, json!(["raise --read-memory"]));
}

#[test]
fn a_read_with_room_of_its_own_names_the_lower_memory_limit() {
    let flags = ["--memory-limit", "12M", "--read-memory", "64M"];
    let help = told_to_raise("raise-lower", &flags, SELECT_NOTES);
    assert_eq!(help, json!(["raise --memory-limit"]));
}

#[test]
fn a_read_over_two_equal_limits_names_both_flags() {
    let flags = ["--write", "--memory-limit", "16M", "--read-memory", "16M"];
    let help = told_to_raise("raise-both", &flags, SELECT_NOTES);
    assert_eq!(help, json!(["raise --memory-limit and --read-memory"]));
}

#[test]
fn a_write_over_the_memory_limit_never_names_the_flag_for_reads() {
    let flags = ["--write", "--memory-limit", "16M", "--read-memory", "16M"];
    let note = "z".repeat(9 << 20);
    let insert = format!("INSERT INTO notes VALUES (2, '{note}');\n");
    let help = told_to_raise("raise-write", &flags, &insert);
    assert_eq!(help, json!(["raise --memory-limit"]));
}

#[test]
fn an_open_past_damage_that_lacks_memory_gives_the_numbers_of_that_refusal() {
    let (dir, store, ..) = damaged_store("damage-and-memory");
    // Room to begin an open, and none for what it reads.
    let least = opening::open_floor().to_string();
    let args = [arg(&store), "--write", "--json", "--memory-limit", &least];
    let error = one_refusal(shell(&dir, &args, ""), 1);
    assert_eq!(error["detail"]["kind"], "opened_past_damage", "{error}");
    assert!(error["detail"]["requested_bytes"].is_u64(), "{error}");
    assert_eq!(error["help"], json!(["raise --memory-limit"]), "{error}");
}

/// The notes left by a script that inserts note 2 behind `begin`, ends that with `end` and then
/// inserts note 3, over a store with note 1.
fn notes_behind(test: &str, begin: &str, end: &str) -> Vec<i64> {
    let dir = folder(test);
    let store = notes_store(&dir, "store", 1);
    let insert = |id| format!("INSERT INTO notes VALUES ({id}, 'n');\n");
    run_write(&dir, &store, format!("{begin};\n{}{end};\n{}", insert(2), insert(3)));
    note_ids(&dir, &store)
}

#[test]
fn nothing_typed_for_a_transaction_that_did_not_begin_is_saved() {
    for (name, begin) in [
        ("word", "BEGIN tidy"),
        ("comment", &format!("BEGIN {}", too_deep_comment())),
        ("cursor", "DECLARE c CURSOR FOR SELECT id FROM notes; BEGIN"),
    ] {
        let test = format!("begin-refused-{name}");
        assert_eq!(notes_behind(&test, begin, "ROLLBACK"), [1, 3], "{begin}");
    }
}

#[test]
fn a_commit_ends_a_transaction_that_did_not_begin() {
    assert_eq!(notes_behind("begin-refused-commit", "BEGIN tidy", "COMMIT"), [1, 3]);
}

#[test]
fn a_cursor_read_to_its_end_does_not_stop_a_transaction() {
    let begin = "DECLARE c CURSOR FOR SELECT id FROM notes; FETCH 10 FROM c; BEGIN";
    assert_eq!(notes_behind("begin-behind-a-cursor", begin, "COMMIT"), [1, 2, 3]);
}
