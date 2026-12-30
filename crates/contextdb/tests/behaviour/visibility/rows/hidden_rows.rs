// ---- one table under each rule that hides rows ----

/// `ledger`'s rows: id, slug, a, b, whether the handle of [`Gate::handle`] may see the row,
/// payload. `slug` is UNIQUE and so is `(a, b)`.
const LEDGER: [(i64, &str, i64, i64, bool, &str); 4] = [
    (1, "open-one", 1, 1, true, "seen-one"),
    (2, "shut-two", 1, 2, false, "secret-two"),
    (3, "open-three", 2, 1, true, "seen-three"),
    (4, "shut-four", 2, 2, false, "secret-four"),
];

const LEDGER_ROWS: &str = "SELECT id, payload FROM ledger ORDER BY id";

/// One rule that hides rows, with the table `ledger` declared under it. Rows 1 and 3 are
/// within the reach of the rule's handle; rows 2 and 4 are hidden from it by this rule and by
/// no other.
#[derive(Clone, Copy, Debug)]
enum Gate {
    Context,
    Label,
    Grant,
}

impl Gate {
    const ALL: [Gate; 3] = [Gate::Context, Gate::Label, Gate::Grant];

    /// The column `reach` as this rule declares it.
    fn column(self) -> &'static str {
        match self {
            Gate::Context => "reach UUID CONTEXT_ID",
            Gate::Label => {
                "reach TEXT SCOPE_LABEL_READ ('public', 'internal') WRITE ('public', 'internal')"
            }
            Gate::Grant => "reach UUID ACL REFERENCES acl_grants(acl_id)",
        }
    }

    /// What `reach` holds in a row the handle may see, and in one it may not.
    fn reach(self, seen: bool) -> Value {
        match (self, seen) {
            (Gate::Context, true) => Value::Uuid(context(1)),
            (Gate::Context, false) => Value::Uuid(context(2)),
            (Gate::Label, true) => support::text("public"),
            (Gate::Label, false) => support::text("internal"),
            (Gate::Grant, true) => Value::Uuid(acl(1)),
            (Gate::Grant, false) => Value::Uuid(acl(2)),
        }
    }

    fn handle(self, db: &Database) -> ScopedDatabase {
        match self {
            Gate::Context => in_contexts(db, &[1]),
            Gate::Label => with_labels(db, &["public"]),
            Gate::Grant => named(db, agent("report-reader")),
        }
    }

    /// The refusal of this rule.
    fn rule(self) -> Rule {
        match self {
            Gate::Context => Rule::Context,
            Gate::Label => Rule::Label,
            Gate::Grant => Rule::Grant,
        }
    }

    /// A store with `ledger` under this rule and its four rows.
    fn store(self, name: &str) -> Database {
        let db = support::open(&support::folder(&format!("{name}-{self:?}")));
        if let Gate::Grant = self {
            support::run(&db, GRANTS);
            grant(&db, 1, "agent", "report-reader", acl(1));
            grant(&db, 2, "human", "someone-else", acl(2));
        }
        support::run(
            &db,
            &format!(
                "CREATE TABLE ledger (id INTEGER PRIMARY KEY, slug TEXT UNIQUE, a INTEGER, \
                 b INTEGER, {}, payload TEXT, UNIQUE (a, b))",
                self.column()
            ),
        );
        for (id, slug, a, b, seen, payload) in LEDGER {
            db.execute(
                "INSERT INTO ledger (id, slug, a, b, reach, payload) \
                 VALUES ($id, $slug, $a, $b, $reach, $payload)",
                &params! {
                    "id" => id, "slug" => slug, "a" => a, "b" => b, "reach" => self.reach(seen),
                    "payload" => payload,
                },
            )
            .unwrap_or_else(|error| panic!("{self:?}: ledger row {id} was refused: {error:?}"));
        }
        db
    }
}

/// The `(id, payload)` rows of `ledger` with these ids, as they were first written.
fn ledger_rows(of: &[i64]) -> Vec<Vec<Value>> {
    LEDGER
        .iter()
        .filter(|row| of.contains(&row.0))
        .map(|row| vec![Value::Int64(row.0), support::text(row.5)])
        .collect()
}

/// Asserts that a statement which names a hidden row is answered as for a key no row has: with
/// no error and no row. That its counts are the same too is
/// `a_store_with_hidden_rows_tells_a_reader_what_one_without_them_tells`.
fn assert_nothing_there(on: &impl Run, sql: &str, values: &HashMap<String, Value>) {
    match on.run(sql, values) {
        Ok(answer) => assert!(answer.rows().is_empty(), "{sql}\ngave a hidden row: {answer:?}"),
        Err(refusal) => panic!("{sql}\nis refused, which tells of the row: {refusal:?}"),
    }
}

/// A hidden row is not there for the handle however a read names it: whole (by its key, by its
/// one UNIQUE column, by every column of the composite UNIQUE rule) or in a list.
fn a_hidden_row_is_not_there_however_a_read_names_it(gate: Gate) {
    let db = gate.store("visibility-anchor");
    // An index that fixes more columns than the UNIQUE rule does not hide what the rule names.
    support::run(&db, "CREATE INDEX ledger_sp ON ledger (slug, payload)");
    let handle = gate.handle(&db);

    for sql in [
        "SELECT payload FROM ledger WHERE id = 2",
        "SELECT payload FROM ledger WHERE slug = 'shut-two'",
        "SELECT payload FROM ledger WHERE a = 1 AND b = 2",
        "SELECT payload FROM ledger WHERE b = 2 AND a = 2",
        "SELECT payload FROM ledger WHERE id = (SELECT 2)",
        "SELECT id FROM ledger WHERE slug = 'shut-four'",
        // Each names the one hidden row whatever the form it is written in: a sum, a row value,
        // the same key twice, a key beside alternatives one of which holds for it.
        "SELECT payload FROM ledger WHERE id = 1 + 1",
        "SELECT payload FROM ledger WHERE (a, b) = (1, 2)",
        "SELECT payload FROM ledger WHERE id = 2 OR id = 2",
        "SELECT payload FROM ledger WHERE id = 2 AND (payload = 'a' OR slug = 'shut-two')",
        // RAISE keeps the filter whole for evaluation, and is asked of no hidden row.
        "SELECT payload FROM ledger WHERE id = 2 AND COALESCE(TRUE, RAISE('unused'))",
        "SELECT payload FROM ledger WHERE COALESCE(TRUE, RAISE('unused')) AND slug = 'shut-two'",
        "SELECT payload FROM ledger WHERE (a, b) = (1, 2) AND COALESCE(TRUE, RAISE('unused'))",
        "SELECT payload FROM ledger WHERE (id = 2 AND payload = 'a' OR id = 2 AND slug = 'shut-two') AND COALESCE(TRUE, RAISE('unused'))",
        "SELECT payload FROM ledger WHERE id = 2 AND (payload = 'secret-two' OR RAISE('unused'))",
        // Named beside a list of keys, or by a UNIQUE rule an index of more columns also
        // serves, the rest of the filter true for it.
        "SELECT payload FROM ledger WHERE slug = 'shut-two' AND id IN (2, 3)",
        "SELECT payload FROM ledger WHERE slug = 'shut-two' AND payload = 'secret-two'",
        "SELECT payload FROM ledger WHERE slug = 'shut-two' AND payload > 'a'",
        // A `(SELECT ...)` in a join is a SELECT of its own, whose hidden row makes it NULL.
        "SELECT y.payload FROM ledger x JOIN ledger y ON y.id = x.id          WHERE y.id = (SELECT id FROM ledger WHERE slug = 'shut-two')",
    ] {
        assert_nothing_there(&handle, sql, &params! {});
    }
    // The same when the key is a bound value.
    let bound: [(&str, HashMap<String, Value>); 3] = [
        (
            "SELECT payload FROM ledger WHERE id = $id",
            params! { "id" => 2_i64 },
        ),
        (
            "SELECT payload FROM ledger WHERE slug = $slug",
            params! { "slug" => "shut-four" },
        ),
        (
            "SELECT payload FROM ledger WHERE a = $a AND b = $b",
            params! { "a" => 2_i64, "b" => 2_i64 },
        ),
    ];
    for (sql, values) in &bound {
        assert_nothing_there(&handle, sql, values);
        let guarded = format!("{sql} AND COALESCE(TRUE, RAISE('unused'))");
        assert_nothing_there(&handle, &guarded, values);
    }

    // The same shapes over a row within reach answer with it, and over no row with nothing.
    for (sql, wanted) in [
        ("SELECT payload FROM ledger WHERE id = 1", "seen-one"),
        (
            "SELECT payload FROM ledger WHERE slug = 'open-three'",
            "seen-three",
        ),
        (
            "SELECT payload FROM ledger WHERE a = 2 AND b = 1",
            "seen-three",
        ),
    ] {
        assert_eq!(texts(&handle, sql), [wanted], "{gate:?}: {sql}");
    }
    for sql in [
        "SELECT payload FROM ledger WHERE id = 99",
        "SELECT payload FROM ledger WHERE slug = 'no-such'",
        "SELECT payload FROM ledger WHERE a = 9 AND b = 9",
        // No condition is worked out on a hidden row, one that fails or raises on it included; a
        // row in reach keeps the error.
        "SELECT payload FROM ledger WHERE id = 2 AND (payload = 'a' OR slug = 'b')",
        "SELECT payload FROM ledger WHERE id = 2 AND 1 / (b - 2) = 0",
        "SELECT payload FROM ledger WHERE id = 2 AND RAISE('hidden')",
        "SELECT payload FROM ledger WHERE id = 2 AND (payload = 'a' OR RAISE('hidden'))",
        "SELECT payload FROM ledger WHERE id = 2 AND COALESCE(FALSE, RAISE('unused'))",
        "SELECT payload FROM ledger WHERE id IN (2) AND COALESCE(TRUE, RAISE('unused'))",
        "SELECT payload FROM ledger WHERE (id = 2 OR id = 4) AND COALESCE(TRUE, RAISE('unused'))",
        "SELECT payload FROM ledger WHERE a = 1 AND b IN (2) AND COALESCE(TRUE, RAISE('unused'))",
        "SELECT payload FROM ledger WHERE slug = 'shut-two' AND payload = 'seen-one'",
        "SELECT payload FROM ledger WHERE id = 2 AND slug = 'open-one'",
        "SELECT payload FROM ledger WHERE id = 1 AND slug = 'shut-two'",
        // A join reads each table as a list, whatever its filter names.
        "SELECT y.payload FROM ledger x JOIN ledger y ON y.id = x.id WHERE y.slug = 'shut-two'",
        "SELECT x.payload FROM ledger x JOIN ledger y ON y.id = x.id WHERE x.id = 2",
    ] {
        assert!(texts(&handle, sql).is_empty(), "{gate:?}: {sql}");
    }
    let sql = "SELECT payload FROM ledger WHERE id = 1 AND 1 / (b - 1) = 0";
    let found = handle.execute(sql, &params! {});
    let by_zero = matches!(&found, Err(Error::DivisionByZero));
    assert!(by_zero, "{gate:?}: {sql}: {found:?}");
    // The visible row at id 1 must still reach RAISE before the later key can exclude it.
    for sql in [
        "SELECT payload FROM ledger WHERE RAISE('first') AND id = 2",
        "SELECT payload FROM ledger WHERE (id = 2 OR RAISE('first')) AND id = 2",
        "SELECT payload FROM ledger WHERE RAISE('first') AND slug = 'open-three'",
    ] {
        let found = handle.execute(sql, &params! {});
        assert!(
            matches!(&found, Err(Error::Raised { message }) if message.as_ref() == "first"),
            "{gate:?}: {sql}: {found:?}"
        );
    }

    // Every other shape is a list, a key in a list and a key in a range among them.
    let lists: [(&str, &[i64]); 13] = [
        ("ORDER BY id", &[1, 3]),
        ("WHERE a = 1 ORDER BY id", &[1]),
        ("WHERE b = 2 ORDER BY id", &[]),
        ("WHERE id IN (2)", &[]),
        ("WHERE id = 2 AND id = 3", &[]),
        ("WHERE id IN (1, 2, 4) ORDER BY id", &[1]),
        ("WHERE id >= 2 AND id <= 2", &[]),
        ("WHERE id > 1 ORDER BY id", &[3]),
        ("WHERE payload = 'secret-two'", &[]),
        ("WHERE slug IN ('shut-two', 'open-one') ORDER BY id", &[1]),
        ("ORDER BY id DESC LIMIT 1", &[3]),
        ("ORDER BY slug DESC LIMIT 1", &[3]),
        ("ORDER BY slug LIMIT 4", &[1, 3]),
    ];
    for (sql, wanted) in lists {
        assert_eq!(seen(&handle, "ledger", sql), wanted, "{gate:?}: {sql}");
    }

    // The handle that declares nothing reads all four, however it names them.
    assert_eq!(ids(&db, "SELECT id FROM ledger ORDER BY id"), [1, 2, 3, 4]);
    assert_eq!(
        texts(&db, "SELECT payload FROM ledger WHERE id = 2"),
        ["secret-two"]
    );
    assert_eq!(
        texts(&db, "SELECT payload FROM ledger WHERE a = 2 AND b = 2"),
        ["secret-four"]
    );

    // A window read by partition leaves the hidden row out, one its filter names whole too.
    let numbered = |filter: &str| {
        format!(
            "WITH n AS (SELECT id, b, ROW_NUMBER() OVER (PARTITION BY b ORDER BY id) AS rn \
             FROM ledger WHERE {filter}) SELECT id FROM n WHERE b = 2 AND rn <= 1"
        )
    };
    assert!(ids(&handle, &numbered("a = 1")).is_empty(), "{gate:?}");
    assert_nothing_there(&handle, &numbered("a = 1 AND b = 2"), &params! {});
    assert_eq!(ids(&db, &numbered("a = 1 AND b = 2")), [2], "{gate:?}");
    // A value longer than an index entry keeps names the row that holds it whole; one that
    // differs in its last byte is an ordinary miss.
    let long = |n: i64| format!("{}-{n}", "x".repeat(300));
    for id in [1, 2] {
        let sql = "UPDATE ledger SET slug = $slug WHERE id = $id";
        let row = params! { "slug" => long(id), "id" => id };
        db.execute(sql, &row).unwrap();
    }
    let by = |n| format!("SELECT payload FROM ledger WHERE slug = '{}'", long(n));
    assert_eq!(texts(&handle, &by(1)), ["seen-one"], "{gate:?}");
    assert_nothing_there(&handle, &by(2), &params! {});
    let guarded = format!("{} AND COALESCE(TRUE, RAISE('unused'))", by(2));
    assert_nothing_there(&handle, &guarded, &params! {});
    assert_eq!(texts(&db, &guarded), ["secret-two"], "{gate:?}");
    assert!(texts(&handle, &by(3)).is_empty(), "{gate:?}");
}

#[test]
fn a_row_of_another_context_is_not_there_however_a_read_names_it() {
    a_hidden_row_is_not_there_however_a_read_names_it(Gate::Context);
}

#[test]
fn a_row_under_another_label_is_not_there_however_a_read_names_it() {
    a_hidden_row_is_not_there_however_a_read_names_it(Gate::Label);
}

#[test]
fn a_row_with_no_grant_is_not_there_however_a_read_names_it() {
    a_hidden_row_is_not_there_however_a_read_names_it(Gate::Grant);
}

#[test]
fn an_update_or_a_delete_changes_no_row_the_handle_may_not_see() {
    for gate in Gate::ALL {
        let db = gate.store("visibility-hidden-writes");
        let handle = gate.handle(&db);
        let ledger_is = |wanted: &[Vec<Value>], what: &str| {
            let now = support::rows(&db, LEDGER_ROWS);
            support::assert_same_rows(&now, wanted, &format!("{gate:?}: the ledger {what}"));
        };

        // By its key, by a whole UNIQUE rule, by a filter that only hidden rows pass: no row
        // is changed, and the statement is not refused.
        for sql in [
            "UPDATE ledger SET payload = 'changed' WHERE id = 2",
            "UPDATE ledger SET payload = 'changed' WHERE id = 2 AND COALESCE(TRUE, RAISE('unused'))",
            "UPDATE ledger SET payload = 'changed' WHERE slug = 'shut-four'",
            "UPDATE ledger SET payload = 'changed' WHERE a = 1 AND b = 2",
            "UPDATE ledger SET payload = 'changed' WHERE b = 2",
            "UPDATE ledger SET payload = 'changed' WHERE payload = 'secret-two'",
            "UPDATE ledger SET payload = 'changed' WHERE id IN (2, 4)",
            "DELETE FROM ledger WHERE id = 2",
            "DELETE FROM ledger WHERE slug = 'shut-four'",
            "DELETE FROM ledger WHERE a = 2 AND b = 2",
            "DELETE FROM ledger WHERE b = 2",
            "DELETE FROM ledger WHERE payload = 'secret-four'",
            "DELETE FROM ledger WHERE id >= 2 AND id <= 2",
        ] {
            assert_eq!(changed(&handle, sql), 0, "{gate:?}: {sql}");
            ledger_is(&ledger_rows(&[1, 2, 3, 4]), &format!("after {sql}"));
        }

        // A filter that hidden rows and seen rows pass changes the seen ones only.
        assert_eq!(
            changed(&handle, "UPDATE ledger SET payload = 'mine' WHERE a = 1"),
            1,
            "{gate:?}"
        );
        assert_eq!(
            changed(&handle, "UPDATE ledger SET payload = 'mine'"),
            2,
            "{gate:?}"
        );
        let mine = |id: i64| vec![Value::Int64(id), support::text("mine")];
        let hidden = ledger_rows(&[2, 4]);
        ledger_is(
            &[mine(1), hidden[0].clone(), mine(3), hidden[1].clone()],
            "after the handle updated every row it sees",
        );
        assert_eq!(
            changed(&handle, "DELETE FROM ledger WHERE a = 2"),
            1,
            "{gate:?}"
        );
        assert_eq!(changed(&handle, "DELETE FROM ledger"), 1, "{gate:?}");
        ledger_is(&hidden, "after the handle deleted every row it sees");
        assert_eq!(
            support::int(&db, "SELECT COUNT(*) FROM ledger"),
            2,
            "{gate:?}"
        );

        support::run(
            &db,
            &format!(
                "CREATE TABLE claims (id INTEGER PRIMARY KEY, slug TEXT UNIQUE, label TEXT UNIQUE, {})",
                gate.column()
            ),
        );
        let insert = "INSERT INTO claims VALUES ($id, $slug, $label, $reach)";
        for (id, shown) in [(1_i64, true), (2, false)] {
            let slug = || format!("claim-{id}");
            let label = || format!("{}{id}", "x".repeat(300));
            db.execute(
                insert,
                &params! { "id" => id, "slug" => slug(), "label" => label(), "reach" => gate.reach(shown) },
            )
            .unwrap();
            for (column, key, slug, label) in [
                ("id", id, Value::Null, Value::Null),
                ("slug", 3, Value::Text(slug()), Value::Null),
                ("label", 3, Value::Null, Value::Text(label())),
            ] {
                let params = params! { "id" => key, "slug" => slug, "label" => label, "reach" => gate.reach(true) };
                for clause in [
                    String::new(),
                    format!(" ON CONFLICT ({column}) DO UPDATE SET reach = $reach"),
                    " ON CONFLICT DO NOTHING".to_owned(),
                    format!(" ON CONFLICT ({column}) DO NOTHING"),
                ] {
                    if shown && !clause.ends_with("DO NOTHING") {
                        continue;
                    }
                    let result = handle.execute(&format!("{insert}{clause}"), &params);
                    if shown {
                        let skipped = result.unwrap();
                        assert_eq!(skipped.rows_affected(), 0, "{gate:?}: {column}{clause}");
                        assert_eq!(skipped.rows_examined(), 0, "{gate:?}: {column}{clause}");
                    } else {
                        assert!(
                            matches!(&result, Err(Error::UniqueViolation { table, column: found, .. }) if table == "claims" && found == column),
                            "{gate:?}: {column}{clause}: {result:?}"
                        );
                    }
                }
            }
        }

        if matches!(gate, Gate::Context) {
            // There is room for the row being inserted, but checking the stored text needs more.
            const MIB: usize = 1 << 20;
            let label = Value::Text("x".repeat(MIB));
            db.execute(
                insert,
                &params! { "id" => 3_i64, "slug" => Value::Null, "label" => label.clone(), "reach" => gate.reach(true) },
            )
            .unwrap();
            db.set_memory_limit(
                (support::used(&db) + support::limit_work_bytes() + MIB + MIB / 2) as u64,
            )
            .unwrap();
            let sql = format!("{insert} ON CONFLICT (label) DO NOTHING");
            let params = params! { "id" => 4_i64, "slug" => Value::Null, "label" => label, "reach" => gate.reach(false) };
            assert!(matches!(
                db.execute(&sql, &params),
                Err(Error::MemoryLimitExceeded { .. })
            ));
            refused_with(&handle, &sql, &params, gate.rule(), "claims");
        }
    }
}

/// Context 2 holds the edge A->B, and a handle of Context 1 inserts B->A.
#[test]
fn a_cycle_closed_through_an_edge_the_handle_may_not_see_is_refused() {
    let db = support::open(&support::folder("cycle-through-a-hidden-edge"));
    support::run(
        &db,
        "CREATE TABLE edges (id INTEGER PRIMARY KEY, c UUID CONTEXT_ID, source_id UUID NOT NULL, \
         target_id UUID NOT NULL, edge_type TEXT NOT NULL) DAG('DEPENDS_ON')",
    );
    let [a, b] = [0xa, 0xb].map(|node| Value::Uuid(Uuid::from_u128(node)));
    let insert = "INSERT INTO edges VALUES ($id, $c, $from, $to, 'DEPENDS_ON')";
    let edge = |id: i64, of, from: &Value, to: &Value| params! { "id" => id, "c" => context(of), "from" => from.clone(), "to" => to.clone() };
    db.execute(insert, &edge(1, 2, &a, &b)).unwrap();

    let handle = in_contexts(&db, &[1]);
    let answer = handle.execute(insert, &edge(2, 1, &b, &a));
    assert!(
        matches!(&answer, Err(Error::CycleDetected { table, edge_type }) if table == "edges" && edge_type == "DEPENDS_ON"),
        "a DAG never closes a cycle, whoever may see its edges: {answer:?}"
    );
    assert_eq!(
        support::rows(&db, "SELECT id FROM edges"),
        [[Value::Int64(1)]],
        "the refused edge is not stored"
    );
}

#[test]
fn a_row_guard_answers_false_for_a_row_the_handle_may_not_see() {
    for gate in Gate::ALL {
        let db = gate.store("visibility-guard");
        let handle = gate.handle(&db);
        let holds = |payload: &str| vec![("payload".to_owned(), support::text(payload))];

        // Row 2 is there and holds this value: the handle that declares nothing is told so.
        let tx = db.transaction().expect("begin");
        let asked = tx.guard_row_conditions("ledger", "id", &Value::Int64(2), &holds("secret-two"));
        assert!(
            asked.expect("a guard through the handle that declares nothing"),
            "{gate:?}: row 2 does not hold what it was written with"
        );
        tx.rollback();

        let tx = handle.transaction().expect("begin");
        let guard = |key_column: &str, key: Value, predicates: &[(String, Value)]| match tx
            .guard_row_conditions("ledger", key_column, &key, predicates)
        {
            Ok(answer) => answer,
            Err(error) => {
                panic!("{gate:?}: a guard on {key_column} = {key:?} was refused: {error:?}")
            }
        };
        // A row within reach: the guard answers by what the row holds.
        assert!(guard("id", Value::Int64(1), &holds("seen-one")), "{gate:?}");
        assert!(guard("id", Value::Int64(1), &[]), "{gate:?}");
        assert!(!guard("id", Value::Int64(1), &holds("other")), "{gate:?}");
        // A hidden row is to the handle a row that is not there: false whatever is asked of
        // it, by its key or by another column that names it.
        assert!(
            !guard("id", Value::Int64(2), &holds("secret-two")),
            "{gate:?}"
        );
        assert!(!guard("id", Value::Int64(2), &[]), "{gate:?}");
        assert!(
            !guard("slug", support::text("shut-four"), &holds("secret-four")),
            "{gate:?}"
        );
        assert!(!guard("slug", support::text("shut-four"), &[]), "{gate:?}");
        assert!(!guard("id", Value::Int64(99), &[]), "{gate:?}");
        tx.rollback();
        let now = support::rows(&db, LEDGER_ROWS);
        support::assert_same_rows(
            &now,
            &ledger_rows(&[1, 2, 3, 4]),
            "the ledger after the guards",
        );
    }
}

/// What a session of `on` is told of the work of `sql`: the rows and the numbers of the whole
/// answer, those of each page of a cursor, what its observer is told last, and the least work
/// limit that lets it answer.
fn told_of_work(on: &ScopedDatabase, sql: &str) -> String {
    let observer = support::Observer::new(Default::default(), 0, false);
    let session = |work: Option<u64>| {
        let mut limits = support::reader_options(None).limits;
        (limits.work, limits.cursor_page_rows) = (work, 1);
        on.read_session_with_progress(limits, observer.clone())
            .unwrap()
    };
    let numbers = |r: &contextdb::QueryResult| {
        let numbers = (r.rows_examined(), r.distance_evaluations());
        (
            format!("{:?}", r.rows()),
            numbers,
            support::pages(r.pages()),
        )
    };
    let free = session(None);
    let whole = numbers(&support::run(&free, sql));
    let [rows, bytes, told, _] = *observer.samples.lock().unwrap().last().unwrap();
    let work = whole.1.0 + whole.1.1;
    assert_eq!(
        told, work,
        "{sql}: an observer is told the work the answer tells"
    );
    let mut cursor = free.open_cursor(sql, &params! {}).unwrap();
    let mut pages = Vec::new();
    while cursor.has_more() {
        pages.push(numbers(&cursor.fetch(None).unwrap()));
    }
    let answers = |work| match session(Some(work)).execute(sql, &params! {}) {
        Ok(_) => true,
        Err(Error::ReadLimitExceeded { .. }) => false,
        Err(other) => panic!("{sql} under a work limit of {work}: {other:?}"),
    };
    let least = (0..).find(|&work| answers(work)).unwrap();
    assert_eq!(
        least, work,
        "{sql}: a work limit holds the work the answer tells"
    );
    let progress = (rows, bytes, told);
    format!("{whole:?}\n    cursor {pages:?}\n    progress {progress:?}, least work limit {least}")
}

/// Hidden rows lie before and after the session's own in every table, as near to the search as
/// the nearest of its own, and other agents' grants lie before and after its own.
#[test]
fn a_narrowed_sessions_numbers_do_not_move_with_rows_and_grants_it_may_not_see() {
    let mut moved = Vec::new();
    for gate in Gate::ALL {
        let db = support::open(&support::folder(&format!("narrowed-numbers-{gate:?}")));
        support::run(&db, GRANTS);
        grant(&db, 1_000, "agent", "report-reader", acl(1));
        let reach = gate.column();
        db.run_all(&[
            &format!("CREATE TABLE notes (id INTEGER PRIMARY KEY, {reach}, v VECTOR(2))"),
            &format!("CREATE TABLE cites (id INTEGER PRIMARY KEY, {reach}, note_id INTEGER)"),
            &format!(
                "CREATE TABLE edges (id INTEGER PRIMARY KEY, {reach}, source_id UUID NOT NULL, \
                 target_id UUID NOT NULL, edge_type TEXT NOT NULL)"
            ),
        ]);
        // One row in each table: every vector is at the same distance, and the edge leads on
        // from node `at` to the next.
        let node = |at: i64| Uuid::from_u128(0x0070_0000 + at as u128);
        let put = |id: i64, seen: bool, at: i64| {
            let values = params! {
                "id" => id, "reach" => gate.reach(seen), "at" => at, "a" => node(at),
                "b" => node(at + 1),
            };
            for sql in [
                "INSERT INTO notes VALUES ($id, $reach, [1.0, 0.0])",
                "INSERT INTO cites VALUES ($id, $reach, $at)",
                "INSERT INTO edges VALUES ($id, $reach, $a, $b, 'NEXT')",
            ] {
                db.execute(sql, &values).unwrap();
            }
        };
        (1..=4).for_each(|id| put(id, true, id));
        let walk = format!(
            "SELECT b_id FROM GRAPH_TABLE(edges MATCH (a)-[:NEXT]->{{1,3}}(b) \
             WHERE a.id = '{}' COLUMNS (b.id AS b_id))",
            node(1)
        );
        let on = gate.handle(&db);
        let told = || {
            [
                "SELECT id FROM notes",
                "SELECT n.id, c.id FROM notes n JOIN cites c ON c.note_id = n.id",
                &walk,
                "SELECT id FROM notes ORDER BY v <=> [1.0, 0.0] LIMIT 2",
            ]
            .map(|sql| (sql.to_owned(), told_of_work(&on, sql)))
        };
        let before = told();
        for step in ["hidden rows", "hidden grants"] {
            for n in 1..=40 {
                match step {
                    "hidden rows" => [-n, 100 + n].map(|id| put(id, false, 1 + n % 4)),
                    _ => [n, 2_000 + n].map(|id| {
                        grant(&db, id as u128, "agent", "someone-else", acl(1 + n as u128 % 2))
                    }),
                };
            }
            for ((sql, was), (_, now)) in before.iter().zip(told()) {
                if *was != now {
                    moved.push(format!(
                        "{gate:?}, after {step}: {sql}\n  was {was}\n  now {now}"
                    ));
                }
            }
        }
        // Withheld from the same callers as the peak of memory: all but the owner.
        let sees_all = db.scoped_with_constraints(None, None, None);
        for on in [&on, &sees_all] {
            let session = on.read_session(Default::default()).unwrap();
            let answer = support::run(&session, "SHOW MEMORY_LIMIT");
            let told = (answer.peak_bytes(), support::pages(answer.pages()));
            if told != (None, None) {
                moved.push(format!(
                    "{gate:?}: a caller who is not the owner is told of memory and pages: {told:?}"
                ));
            }
        }
        let owner = db.read_session(Default::default()).unwrap();
        let pages = support::pages(support::run(&owner, "SELECT id FROM notes").pages());
        assert!(
            pages.is_some_and(|(cached, read)| cached + read > 0),
            "the owner is told how many pages his statement took: {pages:?}"
        );
    }
    assert!(
        moved.is_empty(),
        "a number that moves with what is hidden tells of it:\n{}",
        moved.join("\n")
    );
}
