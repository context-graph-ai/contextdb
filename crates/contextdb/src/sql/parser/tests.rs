use crate::memory::{Lease, Owned, Quota};
use crate::sql::ast::{BinOp, ColumnRef, Expr, Select, Statement};
use crate::sql::plan;
use crate::types::{Ceiling, Error, Result, Value};

fn parse(sql: &str) -> Result<(Statement, Lease)> {
    crate::sql::parse(
        sql,
        &Quota::new(Ceiling::Unlimited).expect("a parser fixture quota"),
    )
    .map(|(statement, held, _)| (statement, held))
}

fn refusal(sql: &str) -> String {
    match parse(sql).map(|(statement, held)| Owned::charged(statement, held)) {
        Err(error @ (Error::UnexpectedWord { .. } | Error::StatementEndsTooSoon { .. })) => {
            error.message()
        }
        other => panic!("{sql}\nwas not refused as a parse error: {other:?}"),
    }
}

fn planned(sql: &str) -> Owned<Statement> {
    let (statement, held) =
        parse(sql).unwrap_or_else(|error| panic!("{sql}\nwas refused: {error:?}"));
    let statement =
        plan(statement).unwrap_or_else(|error| panic!("{sql}\nwas not planned: {error:?}"));
    Owned::charged(statement, held)
}

#[test]
fn a_refusal_names_the_word_the_grammar_stopped_at() {
    assert_eq!(
        refusal("SELECT id FRUM t"),
        "syntax error at line 1, column 11, at or near 'FRUM'"
    );
    assert!(refusal("SELEKT id FROM t").contains("'SELEKT'"));
    assert!(refusal("SELECT id\nFROM").contains("line 2, column 5: the statement ends too soon"));
}

#[test]
fn what_a_later_version_reads_is_refused_by_its_name() {
    for (sql, name) in [("BEGIN", "BEGIN")] {
        match parse(sql).map(|(statement, held)| Owned::charged(statement, held)) {
            Err(error @ Error::NotSupported { .. }) => assert_eq!(
                error.message(),
                format!("{name} is not supported in this version of the library"),
                "{sql}"
            ),
            other => panic!("{sql}\nwas not refused by name: {other:?}"),
        }
    }
    // A column may still carry one of those names.
    planned("CREATE TABLE t (id INT PRIMARY KEY, state TEXT, immutable BOOL, history TEXT)");
    planned("SELECT state, history FROM t WHERE immutable ORDER BY state");
    // What is neither read nor named is a syntax error.
    assert!(refusal("SELECT a FROM t x y").contains("at or near 'y'"));
    // A row value is read wherever an expression is. In a select list it is refused by name
    // when the statement is planned.
    let (read, held) = parse("SELECT (a, b) FROM t")
        .unwrap_or_else(|error| panic!("a row value in a select list was not read: {error:?}"));
    match plan(read).map(|statement| Owned::charged(statement, held)) {
        Err(error @ Error::RowValueMisplaced) => {
            assert!(error.message().contains("row value"), "{error}");
        }
        other => panic!("a row value in a select list was planned as {other:?}"),
    }
}

fn select(sql: &str) -> Owned<Select> {
    let (statement, held) =
        parse(sql).unwrap_or_else(|error| panic!("{sql}\nwas refused: {error:?}"));
    match statement {
        Statement::Select(select) => Owned::charged(select, held),
        other => panic!("{sql}\nwas not read as a SELECT: {other:?}"),
    }
}

/// True for `<column> <=> $<parameter>`.
fn is_distance(expr: &Expr, column: &str, parameter: &str) -> bool {
    let Expr::Distance { left, right } = expr else {
        return false;
    };
    let of_column = matches!(
        &**left,
        Expr::Column(ColumnRef { table: None, column: name }) if name == column
    );
    of_column && matches!(&**right, Expr::Parameter(name) if name == parameter)
}

#[test]
fn a_distance_binds_tighter_than_a_comparison_and_looser_than_a_sum() {
    let item = |sql: &str| {
        let read = select(&format!("SELECT {sql} FROM t"));
        format!("{:?}", read.columns[0].expr)
    };
    assert_eq!(item("v <=> $q < 0.5"), item("(v <=> $q) < 0.5"));
    assert_eq!(item("0.5 >= v <=> $q"), item("0.5 >= (v <=> $q)"));
    assert_eq!(item("v <=> $q + $r"), item("v <=> ($q + $r)"));
    assert_eq!(item("a + b <=> $q - $r"), item("(a + b) <=> ($q - $r)"));
    assert_eq!(item("1 - v <=> $q"), item("(1 - v) <=> $q"));
    assert_eq!(
        item("v <=> $q < w <=> $q AND NOT v <=> $q = 1"),
        item("((v <=> $q) < (w <=> $q)) AND (NOT ((v <=> $q) = 1))")
    );
    // The first of them is a comparison of a distance, and the third a distance to a sum.
    let read = select("SELECT v <=> $q < 0.5, v <=> $q + $r FROM t");
    assert!(matches!(
        &read.columns[0].expr,
        Expr::BinaryOp { left, op: BinOp::Lt, .. } if is_distance(left, "v", "q")
    ));
    assert!(matches!(
        &read.columns[1].expr,
        Expr::Distance { right, .. }
            if matches!(&**right, Expr::FunctionCall { name, .. } if name == "__add")
    ));
}

#[test]
fn ten_thousand_operands_of_and_and_or_are_read_in_the_order_written() {
    /// The numbers the comparisons of a tree of ANDs and ORs hold, from left to right.
    fn numbers(expr: &Expr, found: &mut Vec<i64>) {
        match expr {
            Expr::BinaryOp {
                left,
                op: BinOp::And | BinOp::Or,
                right,
            } => {
                numbers(left, found);
                numbers(right, found);
            }
            Expr::BinaryOp { right, .. } => match &**right {
                Expr::Literal(Value::Int64(number)) => found.push(*number),
                other => panic!("a comparison with {other:?}"),
            },
            other => panic!("an operand that is no comparison: {other:?}"),
        }
    }
    fn depth(expr: &Expr) -> usize {
        match expr {
            Expr::BinaryOp {
                left,
                op: BinOp::And | BinOp::Or,
                right,
            } => 1 + depth(left).max(depth(right)),
            _ => 1,
        }
    }
    for operator in ["AND", "OR"] {
        let operands: Vec<String> = (0..10_000).map(|n| format!("a = {n}")).collect();
        let sql = format!(
            "SELECT id FROM t WHERE {}",
            operands.join(&format!(" {operator} "))
        );
        let read = select(&sql);
        let filter = read.filter.as_ref().expect("a WHERE");
        let mut found = Vec::new();
        numbers(filter, &mut found);
        assert!(found.iter().copied().eq(0..10_000), "{operator}");
        assert!(depth(filter) <= 16, "{operator} is a balanced tree");
    }
}

#[test]
fn a_vector_component_with_an_exponent_is_charged_as_a_number_and_half_a_number_is_refused() {
    let vector = |number: &str| format!("SELECT [{}1]", format!("{number}, ").repeat(767));
    let charge = |number| super::charge(&vector(number));
    assert_eq!(charge("1e-05"), charge("0.001"), "one number per component");
    for part in ["1e", "1e+", ".", "1,,2"] {
        let text = refusal(&format!("SELECT [{part}]"));
        assert!(text.contains("syntax error"), "[{part}]: {text}");
    }
}

struct Counting;
thread_local! { static PARSED: std::cell::Cell<(isize, isize)> = const { std::cell::Cell::new((0, 0)) }; }
fn count(delta: isize) {
    let _ = PARSED.try_with(|v| v.set((v.get().0 + delta, v.get().1.max(v.get().0 + delta))));
}
#[global_allocator]
static COUNTING: Counting = Counting;
// SAFETY: each allocation and layout is forwarded unchanged to the system allocator.
unsafe impl std::alloc::GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: std::alloc::Layout) -> *mut u8 {
        count(layout.size() as isize);
        unsafe { std::alloc::System.alloc(layout) }
    }
    unsafe fn dealloc(&self, p: *mut u8, layout: std::alloc::Layout) {
        count(-(layout.size() as isize));
        unsafe { std::alloc::System.dealloc(p, layout) }
    }
    unsafe fn realloc(&self, p: *mut u8, layout: std::alloc::Layout, size: usize) -> *mut u8 {
        count(size as isize - layout.size() as isize);
        unsafe { std::alloc::System.realloc(p, layout, size) }
    }
}

// M5: a statement is charged what parsing it holds, never less than the most its parse has
// allocated at once and never more than twice that.
#[test]
fn a_statement_is_charged_at_least_what_parsing_it_allocates_and_at_most_twice() {
    let vector = format!("[{}]", ["0.5"; 768].join(", "));
    let rows: Vec<String> = (0..1000).map(|n| format!("({n}, 'row {n}')")).collect();
    for sql in [
        format!("SELECT id FROM t ORDER BY v <=> {vector} LIMIT 10"),
        format!("INSERT INTO t (id, body) VALUES {}", rows.join(", ")),
        format!(
            "INSERT INTO t (id, body) VALUES (1, '{}')",
            "x".repeat(2_000_000)
        ),
    ] {
        let quota = Quota::new(Ceiling::Unlimited).expect("a quota with no ceiling");
        let start = PARSED.with(|v| v.get().0);
        PARSED.with(|v| v.set((start, start)));
        let parsed = crate::sql::parse(&sql, &quota).expect("the statement parses");
        let peak = PARSED.with(|v| v.get().1 - start) as u64;
        let charged = parsed.1.bytes();
        let what = &sql[..40];
        assert!(
            peak <= charged,
            "{what}: charged {charged}, below the {peak} bytes it took"
        );
        assert!(
            charged <= 2 * peak,
            "{what}: charged {charged} for {peak} bytes"
        );
    }
}

// Pest exposes its rules but not the alternatives of the silent stmt rule.
const GRAMMAR: &str = include_str!("../grammar.pest");

fn rule_body<'a>(grammar: &'a str, name: &str) -> &'a str {
    let prefix = format!("\n{name} = ");
    let mut starts = grammar.match_indices(&prefix).map(|(at, _)| at);
    let start = starts.next().unwrap_or_else(|| panic!("no rule {name}"));
    assert!(starts.next().is_none(), "duplicate rule {name}");
    grammar[start..]
        .split_once('{')
        .unwrap()
        .1
        .split_once('}')
        .unwrap()
        .0
}

#[test]
fn every_statement_has_an_entry_and_every_entry_a_statement() {
    use crate::{SqlStatement, settings, sql::ast::Report};
    use std::collections::BTreeSet;
    let grammar = GRAMMAR
        .lines()
        .map(|line| line.split("//").next().unwrap())
        .collect::<Vec<_>>()
        .join("\n");
    let mut rules: BTreeSet<_> = rule_body(&grammar, "stmt")
        .split('|')
        .map(str::trim)
        .collect();
    for special in [
        "stored_procedure",
        "!with_word ~ later",
        "set_setting",
        "show_setting",
    ] {
        assert!(rules.remove(special), "{special}");
    }
    let mut expected = BTreeSet::new();
    for rule in rules {
        let body = rule_body(&grammar, rule);
        let body = if rule == "select_stmt" {
            assert!(body.trim_start().starts_with("with_clause? ~ select_core"));
            rule_body(&grammar, "select_core")
        } else {
            body
        };
        let name = body
            .split('~')
            .map(str::trim)
            .filter(|part| *part != "or_replace?")
            .map_while(|part| part.strip_prefix("^\"")?.strip_suffix('"'))
            .collect::<Vec<_>>()
            .join(" ");
        assert!(!name.is_empty(), "unrecognized prefix of {rule}");
        if ["skip_event_stmt", "seek_sink"].contains(&rule) {
            assert_eq!(name, "ALTER SINK");
        } else {
            assert!(expected.insert(name), "{rule} duplicates a statement");
        }
    }
    for (slot, (name, _, _)) in settings::SETTINGS.iter().enumerate() {
        let suffix = name.strip_prefix("SET ").unwrap();
        for verb in ["SET", "SHOW"] {
            assert_eq!(settings::named(verb, suffix).unwrap() as usize, slot);
        }
        assert!(expected.insert(name.to_string()));
        let entry = SqlStatement::help_entries()
            .find(|entry| entry.name == *name)
            .unwrap_or_else(|| panic!("no entry for {name}"));
        assert!(
            entry
                .usage
                .replace(['[', ']'], "")
                .contains(&format!("SHOW {suffix}")),
            "{name}"
        );
    }
    for report in Report::ALL {
        let name = report.entry().statement;
        assert!(expected.insert(name.to_string()), "{name}");
        assert!(
            matches!(parse(name), Ok((Statement::ShowReport(show),_)) if show.report == report),
            "{name}"
        );
    }
    let mut listed = BTreeSet::new();
    for entry in SqlStatement::help_entries() {
        assert!(
            listed.insert(entry.name.to_owned()),
            "duplicate {}",
            entry.name
        );
        assert!(
            !entry.usage.is_empty() && !entry.does.trim().is_empty(),
            "{}",
            entry.name
        );
    }
    assert_eq!(expected, listed);
}

#[test]
fn every_word_of_a_statement_stands_in_an_entry() {
    use std::collections::BTreeSet;
    let mut read = BTreeSet::new();
    for line in GRAMMAR.lines() {
        for literal in line.split("//").next().unwrap().split("^\"").skip(1) {
            let word = literal.split('"').next().unwrap();
            if word.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
                read.insert(word.to_uppercase());
            }
        }
    }
    // Expression words, types and alternative spellings, units and forms read only to refuse them.
    for word in [
        "AND BETWEEN CAST COALESCE FALSE IS LIKE TRUE",
        "BOOL BOOLEAN FLOAT INT INTEGER JSON REAL STATE_MACHINE TEXT TXID UUID",
        "E G K M DAY HOUR MINUTE SECOND",
        "BEGIN COMMIT DECLARE EXCEPT FULL ILIKE INTERSECT IVF LATERAL PARTITION PROCEDURE RECURSIVE RIGHT ROLLBACK SEARCH TENANT",
    ].into_iter().flat_map(str::split_whitespace) {
        read.remove(word);
    }
    // Names and values read after the grammar has accepted an identifier or a string.
    for name in crate::settings::SETTINGS
        .iter()
        .map(|row| row.0)
        .chain(crate::sql::ast::Report::ALL.map(|r| r.entry().statement))
    {
        read.extend(name.split_whitespace().map(str::to_owned));
    }
    read.extend(["F32", "SQ8", "UNLIMITED"].map(String::from));
    let mut shown = BTreeSet::new();
    for entry in crate::SqlStatement::help_entries() {
        for word in entry
            .usage
            .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        {
            if word == "quantization"
                || (word.len() > 1 && !word.contains(|c: char| c.is_ascii_lowercase()))
                    && word.starts_with(|c: char| c.is_ascii_uppercase())
            {
                shown.insert(word.to_uppercase());
            }
        }
    }
    let missing: Vec<_> = read.difference(&shown).collect();
    let extra: Vec<_> = shown.difference(&read).collect();
    assert!(
        missing.is_empty() && extra.is_empty(),
        "no entry in user_texts.rs says how to write {missing:?}; it shows {extra:?}, which no statement reads"
    );
}

#[test]
fn a_statement_is_recognized_past_comments_and_explain() {
    use crate::SqlStatement::*;
    for (text, want) in [
        ("create /*hi*/table(", Some(CreateTable)),
        ("-- a\n EXPLAIN select", Some(Select)),
        ("WITH x AS (", Some(Select)),
        ("create schedul", None),
        ("CREATE", None),
        ("SELEC", None),
    ] {
        assert_eq!(super::recognize(text), want, "{text}");
    }
    let deep = "EXPLAIN ".repeat(200_000) + "SELECT";
    assert_eq!(super::recognize(&deep), Some(Select));
}

#[test]
fn a_wrong_word_in_any_statement_shows_how_it_is_written() {
    for &statement in crate::SqlStatement::ALL {
        let entry = statement.help_entry();
        let sql = format!("{} @", entry.name);
        if let Some(setting) = entry.name.strip_prefix("SET ") {
            // The grammar leaves the setting's value to its own reader.
            assert_eq!(super::recognize(&sql), Some(statement), "{sql}");
            let show = format!("SHOW {setting} @");
            assert_eq!(super::recognize(&show), Some(statement), "{show}");
        } else {
            let Err(error) = parse(&sql) else {
                panic!("accepted {sql}")
            };
            assert_eq!(
                error.usage().as_deref(),
                Some(entry.usage.as_ref()),
                "{sql}: {error}"
            );
        }
    }
}
