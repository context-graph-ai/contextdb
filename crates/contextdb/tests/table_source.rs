//! The table source: the one place a statement's rows come from. A narrowed reader that names a
//! hidden row whole is answered as for a key no row has, a list of keys and an `IS NULL` over an index
//! read only the rows they return, and a large value no statement asked for is never loaded.

mod support;

use contextdb::{Database, Error, Uuid, Value, params};

use support::{Run, acl, context, context_set, in_contexts, label_set};

#[test]
fn a_narrowed_reader_naming_a_hidden_row_by_its_key_gets_no_row_and_no_error() {
    let folder = support::folder("table-source-hidden-row-by-key");
    let db = support::open(&folder);

    // Row 1 of each table is in the reader's view and row 2 is hidden by the table's rule.
    support::run(
        &db,
        "CREATE TABLE placed (id INTEGER PRIMARY KEY, context_id UUID CONTEXT_ID, payload TEXT)",
    );
    support::run(
        &db,
        "CREATE TABLE labelled (id INTEGER PRIMARY KEY, reach TEXT SCOPE_LABEL_READ ('public', \
         'internal') WRITE ('public', 'internal'), payload TEXT)",
    );
    support::run(
        &db,
        "CREATE TABLE acl_grants (id INTEGER PRIMARY KEY, issuer TEXT, \
         subject TEXT, acl_id UUID)",
    );
    support::run(
        &db,
        "CREATE TABLE guarded (id INTEGER PRIMARY KEY, \
         acl_id UUID ACL REFERENCES acl_grants(acl_id), payload TEXT)",
    );
    for (id, label) in [(1_i64, "public"), (2, "internal")] {
        let n = u128::try_from(id).expect("a small id");
        db.execute(
            "INSERT INTO placed (id, context_id, payload) VALUES ($id, $context, 'kept')",
            &params! { "id" => id, "context" => context(n) },
        )
        .expect("insert a placed row");
        db.execute(
            "INSERT INTO labelled (id, reach, payload) VALUES ($id, $reach, 'kept')",
            &params! { "id" => id, "reach" => label },
        )
        .expect("insert a labelled row");
        db.execute(
            "INSERT INTO guarded (id, acl_id, payload) VALUES ($id, $acl, 'kept')",
            &params! { "id" => id, "acl" => acl(n) },
        )
        .expect("insert a guarded row");
    }
    db.execute(
        "INSERT INTO acl_grants (id, issuer, subject, acl_id) \
         VALUES (1, 'agent', 'a', $acl)",
        &params! { "acl" => acl(1) },
    )
    .expect("grant access id 1");

    let (contexts, labels) = (context_set(&[1]), label_set(&["public"]));
    let agent = support::agent("a");
    let in_one = db.scoped_with_constraints(Some(contexts), None, None);
    let public = db.scoped_with_constraints(None, Some(labels), None);
    let granted = db.scoped_with_constraints(None, None, Some(agent));

    let kept = vec![vec![Value::Text("kept".to_owned())]];
    for (reader, table) in [
        (&in_one, "placed"),
        (&public, "labelled"),
        (&granted, "guarded"),
    ] {
        // The row in view is returned, and a key no row has is an empty answer, not a refusal.
        let shown = format!("SELECT payload FROM {table} WHERE id = 1");
        assert_eq!(support::rows(reader, &shown), kept, "{shown}");
        let by_key = |id: i64| format!("SELECT payload FROM {table} WHERE id = {id}");
        let absent = support::run(reader, &by_key(99));
        assert!(absent.rows().is_empty(), "{table}: {absent:?}");

        let hidden = by_key(2);
        assert_eq!(
            format!("{:?}", support::run(reader, &hidden)),
            format!("{absent:?}"),
            "{hidden}: a hidden row is answered as the key no row has, its counts too"
        );
        // To a reader not narrowed the row is there.
        assert_eq!(support::rows(&db, &hidden), kept, "{hidden}, not narrowed");
    }
}

#[test]
fn a_list_of_keys_and_an_is_null_over_an_index_read_only_the_rows_they_return() {
    let folder = support::folder("table-source-in-and-is-null");
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE n (id INTEGER PRIMARY KEY, c INTEGER)");
    support::run(&db, "CREATE INDEX n_c ON n (c)");
    // Of a thousand rows, the ten whose id is a multiple of 100 have no `c`.
    let tx = db.transaction().expect("begin");
    for id in 1..=1000_i64 {
        let c = if id % 100 == 0 {
            Value::Null
        } else {
            Value::Int64(id % 7)
        };
        tx.execute(
            "INSERT INTO n (id, c) VALUES ($id, $c)",
            &params! { "id" => id, "c" => c },
        )
        .expect("insert a row");
    }
    tx.commit().expect("commit");

    let listed = support::run(
        &db,
        "SELECT id FROM n WHERE id IN (3, 500, 997) ORDER BY id",
    );
    let wanted = [3_i64, 500, 997].map(|id| vec![Value::Int64(id)]);
    assert_eq!(listed.rows(), wanted, "the rows of the three keys");
    assert_eq!(listed.rows_examined(), 3, "rows read for three keys");

    // A key in the list that no row has is not a row read.
    let listed = support::run(&db, "SELECT id FROM n WHERE id IN (3, 5000) ORDER BY id");
    assert_eq!(
        listed.rows(),
        [[Value::Int64(3)]],
        "the one key that is there"
    );
    assert_eq!(
        listed.rows_examined(),
        1,
        "rows read for one key that is there"
    );

    let nulls = support::run(&db, "SELECT id FROM n WHERE c IS NULL ORDER BY id");
    let wanted: Vec<Vec<Value>> = (1..=10).map(|n| vec![Value::Int64(n * 100)]).collect();
    assert_eq!(nulls.rows(), wanted, "the rows with no `c`");
    assert_eq!(
        nulls.rows_examined(),
        10,
        "rows read for ten rows with no `c`"
    );
}

#[test]
fn a_large_value_no_statement_selects_is_not_loaded() {
    const TEXT: usize = 2 << 20;
    let folder = support::folder("table-source-unselected-large-value");
    let db = support::open(&folder);
    support::run(
        &db,
        "CREATE TABLE big (id INTEGER PRIMARY KEY, title TEXT, body TEXT)",
    );
    let body = support::letters(7, TEXT);
    db.execute(
        "INSERT INTO big (id, title, body) VALUES (1, 'first', $body)",
        &params! { "body" => body.clone() },
    )
    .expect("insert the row with the large text");
    support::close(db);

    // The limit is what the open store has in use after the same small read, and half the
    // text's size more: room for the row's small values and none for its text.
    let db = support::open(&folder);
    let title = "SELECT id, title FROM big WHERE id = 1";
    let small = vec![vec![Value::Int64(1), Value::Text("first".to_owned())]];
    assert_eq!(support::rows(&db, title), small, "before the limit");
    db.set_memory_limit((support::used(&db) + TEXT / 2) as u64)
        .expect("set a limit above what is in use");

    assert_eq!(
        support::rows(&db, title),
        small,
        "the row read without its text, under the limit"
    );
    match support::refusal(&db, "SELECT body FROM big WHERE id = 1") {
        Error::MemoryLimitExceeded { .. } => {}
        other => panic!("selecting the text under the limit was refused with {other:?}"),
    }
    assert_eq!(
        support::rows(&db, title),
        small,
        "the row read without its text, after the refusal"
    );

    // With the limit lifted the text is there, whole.
    db.set_memory_limit(256 << 20).expect("lift the limit");
    let found = support::rows(&db, "SELECT body FROM big WHERE id = 1");
    support::assert_text_is(&found[0][0], &body, "the text, with no limit");
}

/// `cases` with 1,000 rows, whose key is a UUID made from their number `no`.
fn declare_cases(db: &contextdb::Database) {
    support::run(db, "CREATE TABLE cases (id UUID PRIMARY KEY, no INTEGER)");
    let tx = db.transaction().expect("begin");
    for no in 1..=1000_i64 {
        tx.execute(
            "INSERT INTO cases (id, no) VALUES ($id, $no)",
            &params! { "id" => case_id(no), "no" => no },
        )
        .expect("insert a case");
    }
    tx.commit().expect("commit the cases");
}

fn case_id(no: i64) -> Uuid {
    Uuid::from_u128(0xCA5E_0000 + u128::try_from(no).expect("a small number"))
}

#[test]
fn a_cast_of_a_value_is_looked_up_by_key() {
    let db = support::open(&support::folder("table-source-cast-by-key"));
    declare_cases(&db);
    let text = case_id(700).to_string();
    for sql in [
        "SELECT no FROM cases WHERE id = $text::uuid".to_owned(),
        "SELECT no FROM cases WHERE CAST($text AS UUID) = id".to_owned(),
        format!("SELECT no FROM cases WHERE id = '{text}'::uuid"),
    ] {
        let found = db
            .execute(&sql, &params! { "text" => text.clone() })
            .unwrap_or_else(|error| panic!("{sql}\nwas refused: {error:?}"));
        assert_eq!(found.rows(), [[Value::Int64(700)]], "{sql}");
        assert_eq!(
            found.rows_examined(),
            1,
            "a cast of one value is one key, so one row of the 1,000 is read: {sql}"
        );
    }
}

#[test]
fn a_join_by_a_cast_reads_the_other_table_by_its_key() {
    let db = support::open(&support::folder("table-source-join-by-cast"));
    declare_cases(&db);
    support::run(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, case_txt TEXT, doc JSON)",
    );
    // Note n is about case 3n, in its text and in its document.
    let tx = db.transaction().expect("begin");
    for id in 1..=300_i64 {
        let case = case_id(3 * id).to_string();
        tx.execute(
            "INSERT INTO notes (id, case_txt, doc) VALUES ($id, $case, $doc)",
            &params! {
                "id" => id,
                "doc" => contextdb::serde_json::json!({ "case": case.as_str() }),
                "case" => case,
            },
        )
        .expect("insert a note");
    }
    tx.commit().expect("commit the notes");
    // What comparing each note with each case gives.
    let pairs: Vec<Vec<Value>> = (1..=300)
        .map(|id| vec![Value::Int64(id), Value::Int64(3 * id)])
        .collect();
    for on in [
        "n.case_txt::uuid = c.id",
        "CAST(n.doc->>'case' AS UUID) = c.id",
    ] {
        let sql = format!("SELECT n.id, c.no FROM notes n JOIN cases c ON {on} ORDER BY n.id");
        let joined = support::run(&db, &sql);
        assert_eq!(joined.rows(), pairs, "{sql}");
        assert_eq!(
            joined.rows_examined(),
            600,
            "each of the 300 notes looks up its one case by key and reads no other: {sql}"
        );
    }
}

#[test]
fn a_join_by_key_casts_nothing_of_a_left_row_that_an_earlier_condition_excludes() {
    let folder = support::folder("table-source-join-cast-excluded");
    let db = support::open(&folder);
    support::run(&db, "CREATE TABLE l (k INTEGER PRIMARY KEY, doc JSON)");
    support::run(&db, "CREATE TABLE r (u UUID PRIMARY KEY)");
    let case = case_id(1);
    let doc = contextdb::serde_json::json!({
        "case": [case.to_string(), "x".repeat(1_200_000)],
    });
    db.execute(
        "INSERT INTO l (k, doc) VALUES (1, $doc)",
        &params! { "doc" => doc },
    )
    .expect("insert a large document");
    db.execute("INSERT INTO r (u) VALUES ($u)", &params! { "u" => case })
        .expect("insert its case");
    // Room for the row, and not for the text of the large field its cast reads.
    let limits = contextdb::ReadLimits {
        memory: contextdb::MemoryLimit::Bytes(24 << 20),
        ..Default::default()
    };
    let session = support::read_session(&db, &folder, false, limits).expect("a read session");
    let join = |on: &str| {
        let sql = format!("SELECT l.k FROM l JOIN r ON {on}(l.doc->>'case')::uuid = r.u");
        session.execute(&sql, &params! {})
    };
    let cast = join("").expect_err("the cast of this document does not fit the limit");
    assert!(
        matches!(cast, Error::MemoryLimitExceeded { .. }),
        "the row is large enough to tell whether its cast is worked out: {cast:?}"
    );
    let excluded = join("l.k = 2 AND ")
        .expect("a left row that the condition before the cast excludes is not cast");
    assert!(excluded.rows().is_empty(), "row 1 is not row 2");
}

/// What is asked of two tables of the same rows, one with and one without a word index.
const ASKED: &str = "\
body @@ 'refund'
body @@ $words
body @@ phraseto_tsquery('printer jams')
body @@ 'refund' OR body @@ 'opened'
NOT body @@ 'refund'
body @@ 'printer' AND NOT body @@ 'refund'
ticket < 30 AND body @@ 'refund printer'
body @@ 'nowhere'
id IN (SELECT id FROM {t} WHERE body @@ 'printer') AND body @@ 'refund'
id IN (SELECT a.id FROM {t} a JOIN {t} b ON b.ticket = a.id WHERE a.body @@ 'refund' AND b.body @@ 'printer')";

type Ask<'a> = &'a dyn Fn(&str) -> Vec<Vec<Value>>;

/// Asks both tables the same and gives back what the one without a word index answers.
fn same_answer(ask: Ask<'_>, who: &str, sql: &str) -> Vec<Vec<Value>> {
    let [found, wanted] = ["indexed", "plain"].map(|table| ask(&sql.replace("{t}", table)));
    let at = found.iter().zip(&wanted).position(|(a, b)| a != b);
    assert!(
        found == wanted,
        "{who}: {sql}\nanswers the same with a word index as without: {} rows and {}, first apart at {at:?}: {:?}",
        found.len(),
        wanted.len(),
        at.map(|at| (&found[at], &wanted[at]))
    );
    wanted
}

/// Changes both tables alike.
fn on_both(on: &dyn Run, sql: &str) -> u64 {
    let [found, wanted] = ["indexed", "plain"]
        .map(|table| support::run(&on, &sql.replace("{t}", table)).rows_affected());
    assert_eq!(found, wanted, "{sql}\nchanges as many rows");
    wanted
}

/// What a cursor gives in all its pages of so many rows.
fn by_pages(db: &Database, rows: u64, sql: &str) -> Vec<Vec<Value>> {
    let mut limits = support::reader_options(None).limits;
    limits.cursor_page_rows = rows;
    let session = db.read_session(limits).unwrap();
    let words = params! { "words" => "refund" };
    let (mut cursor, mut rows) = (session.open_cursor(sql, &words).expect(sql), vec![]);
    while cursor.has_more() {
        rows.extend(cursor.fetch(None).expect(sql).rows().to_vec());
    }
    rows
}

fn assert_an_index_changes_no_answer(ask: Ask<'_>, who: &str) {
    let both = |sql: &str| same_answer(ask, who, sql);
    both("SELECT * FROM {t} ORDER BY id");
    let partners = "LEFT JOIN {t} b ON b.ticket = a.id AND b.body @@ 'jams'";
    both(&format!(
        "SELECT a.id, b.id FROM {{t}} a {partners} ORDER BY a.id, b.id"
    ));
    for asked in ASKED.lines() {
        let rows = both(&format!("SELECT id FROM {{t}} WHERE {asked} ORDER BY id")).len();
        let count = both(&format!("SELECT COUNT(*) FROM {{t}} WHERE {asked}"));
        assert_eq!(count, [[Value::Int64(rows as i64)]], "{who}: {asked}");
        let none = asked.contains("nowhere");
        assert_eq!(rows == 0, none, "{who}: {asked} is put to the test");
    }
    for order in ["id DESC", "ticket, id", "ticket DESC, id DESC"] {
        let page = "SELECT id FROM {t} WHERE body @@ 'refund'";
        both(&format!("{page} ORDER BY {order} LIMIT 20"));
    }
}

/// A word index is a faster way to the same rows: whoever asks, for rows in blocks and rows saved
/// since, in a transaction and page by page, and for what an UPDATE, a DELETE and a PURGE change.
#[test]
fn a_word_index_changes_no_row_and_no_count_of_any_statement() {
    let db = support::open(&support::folder("table-source-by-words"));
    let columns = "id INTEGER PRIMARY KEY, ticket INTEGER, body TEXT, at UUID CONTEXT_ID";
    on_both(&db, &format!("CREATE TABLE {{t}} ({columns})"));
    on_both(&db, "CREATE INDEX {t}_ticket ON {t} (ticket)");
    let insert = |numbers: std::ops::RangeInclusive<usize>| {
        let bodies = "refund of the printer|the printer jams, refund asked|jams in the printer|gate closed|refund sent";
        let bodies: Vec<_> = bodies.split('|').collect();
        let at = |n| context(1 + n as u128 % 3);
        let row = |n| format!("({n}, {}, '{}', '{}')", n % 50, bodies[n % 5], at(n));
        let rows: Vec<_> = numbers.map(row).collect();
        on_both(&db, &format!("INSERT INTO {{t}} VALUES {}", rows.join(",")));
    };
    // The index holds the 300 rows it is made over in blocks. 30 more are too few for a block.
    insert(1..=300);
    support::run(&db, "CREATE INDEX by_words ON indexed USING words (body)");
    insert(301..=330);

    let words = params! { "words" => "refund" };
    let ask_all = |on: &dyn Run, who: &str| {
        let ask = |sql: &str| on.run(sql, &words).expect(sql).rows().to_vec();
        assert_an_index_changes_no_answer(&ask, who);
    };
    let reader = in_contexts(&db, &[1]);
    let everyone = |when: &str| {
        ask_all(&db, &format!("the administrator, {when}"));
        ask_all(&reader, &format!("a reader of one Context, {when}"));
        let ask = |sql: &str| by_pages(&db, 7, sql);
        assert_an_index_changes_no_answer(&ask, &format!("page by page, {when}"));
    };
    everyone("before any change");
    let tx = db.transaction().unwrap();
    for change in [
        "INSERT INTO {t} VALUES (331, 7, 'the printer jams, refund asked', '00000000-0000-0000-0000-000000c00001')",
        "UPDATE {t} SET body = 'gate opened' WHERE body @@ phraseto_tsquery('printer jams') AND id < 140",
        "UPDATE {t} SET body = 'refund refused' WHERE body @@ 'gate' AND id > 20",
        "DELETE FROM {t} WHERE body @@ 'sent' AND id > 200",
    ] {
        assert!(on_both(&tx, change) > 0, "{change}\nis put to the test");
        ask_all(&tx, &format!("in the transaction, after {change}"));
    }
    tx.commit().unwrap();
    let by_reader = "DELETE FROM {t} WHERE body @@ 'jams' AND id > 180";
    assert!(on_both(&reader, by_reader) > 0);
    assert!(on_both(&db, "PURGE FROM {t} WHERE body @@ 'refused' AND id < 150") > 0);
    everyone("after the changes");
}

/// Of 300 tickets each third has a note about a refund, and each third has none. A word in WHERE
/// asks for the notes, a word in ON only says which note stands beside its ticket.
#[test]
fn a_left_join_keeps_each_row_without_a_partner_that_has_the_word_only_where_on_asks_for_it() {
    let db = support::open(&support::folder("table-source-left-join-words"));
    db.run_all(&[
        "CREATE TABLE tickets (id INTEGER PRIMARY KEY)",
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, ticket INTEGER, body TEXT)",
        "CREATE INDEX notes_ticket ON notes (ticket)",
        "CREATE INDEX notes_words ON notes USING words (body)",
    ]);
    let tickets = Vec::from_iter((0..300).map(|id| format!("({id})"))).join(", ");
    support::run(&db, &format!("INSERT INTO tickets VALUES {tickets}"));
    let note = |id: i64| match id % 3 {
        0 => Some(format!("({id}, {id}, 'refund')")),
        1 => Some(format!("({id}, {id}, 'gate')")),
        _ => None,
    };
    let notes = Vec::from_iter((0..300).filter_map(note)).join(", ");
    support::run(&db, &format!("INSERT INTO notes VALUES {notes}"));
    let pair = |id: i64, note: bool| {
        let note = if note { Value::Int64(id) } else { Value::Null };
        vec![Value::Int64(id), note]
    };
    let refunds = Vec::from_iter((0..300).step_by(3).map(|id| pair(id, true)));
    let every = Vec::from_iter((0..300).map(|id| pair(id, id % 3 == 0)));
    let without = (0..300).filter(|id| id % 3 != 1);
    let without = Vec::from_iter(without.map(|id| pair(id, id % 3 == 0)));
    for (rest, wanted) in [
        ("WHERE n.body @@ 'refund'", refunds),
        ("AND n.body @@ 'refund'", every),
        ("WHERE n.body @@ 'refund' OR n.id IS NULL", without),
    ] {
        let join = "SELECT t.id, n.id FROM tickets t LEFT JOIN notes n ON n.ticket = t.id";
        let sql = format!("{join} {rest} ORDER BY t.id");
        assert_eq!(support::rows(&db, &sql), wanted, "{sql}");
    }
}

/// The first counts the rows with the word. The last four are asked page by page alone.
const ASKED_OF_MANY: &str = "\
SELECT COUNT(*) FROM t WHERE body @@ 'refund'
SELECT id FROM t WHERE body @@ 'refund' ORDER BY id DESC LIMIT 100
SELECT id FROM t WHERE body @@ 'refund' ORDER BY ticket LIMIT 2000
SELECT id FROM t WHERE body @@ 'refund' ORDER BY ticket DESC LIMIT 2000
SELECT id FROM t WHERE body @@ 'refund' AND body @@ 'sent' AND ticket > 600 AND id > 90000
SELECT id FROM t WHERE ticket < 30 AND body @@ 'refund'
SELECT id FROM t WHERE body @@ phraseto_tsquery('refund sent') AND id > 90000
SELECT id FROM t WHERE body @@ 'refund' AND id > 90000 ORDER BY body, id DESC LIMIT 20
SELECT id FROM t WHERE body @@ 'refund'";

/// Asks for the words, and for the same letters with LIKE, which reads every text. No text here has
/// the letters without the word.
fn same_by_letters(ask: Ask<'_>, who: &str, sql: &str) -> Vec<Vec<Value>> {
    let letters = sql
        .replace("@@ phraseto_tsquery('refund sent')", "LIKE '%refund sent%'")
        .replace("@@ 'refund'", "LIKE '%refund%'")
        .replace("@@ 'sent'", "LIKE '%sent%'");
    assert!(!letters.contains("@@"), "{letters}");
    let [found, wanted] = [sql, &letters].map(ask);
    let at = found.iter().zip(&wanted).position(|(a, b)| a != b);
    assert!(
        found == wanted,
        "{who}: {sql}\nanswers the same as with LIKE: {} rows and {}, first apart at {at:?}: {:?}",
        found.len(),
        wanted.len(),
        at.map(|at| (&found[at], &wanted[at]))
    );
    wanted
}

/// Past 50,000 rows with a word they are found in another way, which nobody can tell from the
/// answers: not page by page, and not one who sees some Contexts, in a transaction after changes.
#[test]
fn a_word_that_more_than_50_000_rows_have_changes_no_row_no_order_and_no_change() {
    let db = support::open(&support::folder("frequent-word"));
    let columns = "id INTEGER PRIMARY KEY, ticket INTEGER, body TEXT, at UUID CONTEXT_ID";
    support::run(&db, &format!("CREATE TABLE t ({columns})"));
    // 51 of the 51,220 rows do not have the word, and one of 100 is in a Context of its own.
    let insert = |numbers: std::ops::RangeInclusive<i64>, id: &dyn Fn(i64) -> i64| {
        let tx = db.transaction().unwrap();
        for n in numbers {
            let body = match n {
                _ if n % 1000 == 777 => "gate closed",
                1029 => "refund sent late",
                _ if n % 5 == 0 => "sent a refund",
                _ => "refund sent",
            };
            let at = context(if n % 100 == 3 { 3 } else { 1 + n as u128 % 2 });
            let row = params! {
                "id" => id(n), "ticket" => n % 1000, "body" => body, "at" => at
            };
            let sql = "INSERT INTO t VALUES ($id, $ticket, $body, $at)";
            tx.execute(sql, &row).unwrap();
        }
        tx.commit().unwrap();
    };
    insert(1..=50_900, &|n| 2 * n);
    support::run(&db, "CREATE INDEX t_ticket ON t (ticket)");
    support::run(&db, "CREATE INDEX by_words ON t USING words (body)");
    // 260 rows go into a block of their own with the next commit, whose 60 wait outside the blocks.
    // Their keys lie among those of the first blocks.
    insert(1..=260, &|n| 200 * n + 1);
    insert(970..=1029, &|n| 200 * (n - 900) + 101);
    let ask_all = |ask: Ask<'_>, who: &str, most: usize| {
        for (at, sql) in ASKED_OF_MANY.lines().take(most).enumerate() {
            let rows = same_by_letters(ask, who, sql);
            let many = matches!(rows[0][0], Value::Int64(count) if count > 50_000);
            assert!(at > 0 || many, "{who}: more than 50,000 have the word");
        }
    };
    ask_all(&|sql| by_pages(&db, 9_000, sql), "page by page", 9);
    let late = "WHERE body LIKE '%late' ORDER BY best_match(body <@> 'refund') LIMIT 2";
    let late = support::ids(&db, &format!("SELECT id FROM t {late}"));
    let why =
        "one in a block and one that waits: 50,000 others fit better, and WHERE leaves them out";
    assert_eq!(late, [2_058, 25_901], "{why}");

    let reader = in_contexts(&db, &[1, 2]);
    let tx = reader.transaction().unwrap();
    let change = |sql: &str| support::run(&tx, sql).rows_affected();
    for sql in [
        "INSERT INTO t VALUES (90101, 7, 'refund sent', '00000000-0000-0000-0000-000000c00001')",
        "UPDATE t SET body = 'gate opened' WHERE id > 60000 AND id < 60020",
        "UPDATE t SET body = 'refund sent' WHERE body @@ 'closed' AND id > 20000",
        "DELETE FROM t WHERE id > 89900 AND id < 90100",
    ] {
        assert!(change(sql) > 0, "{sql}\nis put to the test");
    }
    let ask = |sql: &str| support::rows(&tx, sql);
    ask_all(&ask, "one who sees 99 of 100 rows, after changes", 5);
    // Each goes through all rows, as no index is on the difference, and changes each it means once.
    let ids = |rest: &str| ask(&format!("SELECT id FROM t WHERE {rest}"));
    let [first, second] = ["ticket - 950 > 0", "ticket - 900 > 0"];
    let paid = ids(&format!("body LIKE '%refund%' AND {first}"));
    let others = ids(&format!("NOT (body LIKE '%refund%' AND {second})"));
    let update = format!("UPDATE t SET body = 'paid' WHERE body @@ 'refund' AND {first}");
    assert_eq!(change(&update) as usize, paid.len(), "{update}");
    change(&format!(
        "DELETE FROM t WHERE body @@ 'refund' AND {second}"
    ));
    assert!(
        paid.len() > 2_000 && ids("body = 'paid'") == paid,
        "{update}"
    );
    assert!(
        ids("body <> 'paid'") == others,
        "the DELETE takes the rows with the word alone"
    );
    tx.commit().unwrap();
    let hidden = "SELECT COUNT(*) FROM t WHERE at = '00000000-0000-0000-0000-000000c00003'";
    let hidden = support::rows(&db, hidden);
    assert_eq!(
        hidden,
        [[Value::Int64(513)]],
        "no row the reader may not see goes"
    );
}
