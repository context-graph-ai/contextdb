//! Graph patterns through the library: the work a pattern does and the memory it may take, the
//! rule that keeps a DAG's edges free of cycles, and what a narrowed handle is shown. A node is
//! hidden from a handle when a table with a Context column, labels or an access-control column
//! has a row whose `id` is the node's id and that row is hidden from the handle; a node no row
//! carries is hidden from nobody. Whatever is hidden is taken out before the pattern is matched.

mod support;

use contextdb::{Database, Error, Principal, ScopedDatabase, Uuid, Value, params};

use support::{Run, context, in_contexts, label_set};

/// An edge table whose rows are each under a Context.
const EDGES: &str = "CREATE TABLE edges (id INTEGER PRIMARY KEY, source_id UUID NOT NULL, \
                     target_id UUID NOT NULL, edge_type TEXT NOT NULL, context_id UUID CONTEXT_ID)";

/// A table of nodes, each under a Context.
const THINGS: &str = "CREATE TABLE things (id UUID PRIMARY KEY, context_id UUID CONTEXT_ID)";

const GRANTS: &str = "CREATE TABLE acl_grants (id UUID PRIMARY KEY, issuer TEXT, \
                      subject TEXT, acl_id UUID)";
const FILES: &str =
    "CREATE TABLE files (id UUID PRIMARY KEY, acl_id UUID ACL REFERENCES acl_grants(acl_id))";

fn node(n: u128) -> Uuid {
    Uuid::from_u128(n)
}

/// A fresh store with these tables.
fn store(name: &str, tables: &[&str]) -> Database {
    let db = support::open(&support::folder(name));
    for table in tables {
        support::run(&db, table);
    }
    db
}

/// Writes edge `id`, of type `E`, from one node to another, under Context `of`.
fn edge(on: &impl Run, id: i64, from: u128, to: u128, of: u128) {
    typed_edge(on, id, from, to, "E", of);
}

fn typed_edge(on: &impl Run, id: i64, from: u128, to: u128, edge_type: &str, of: u128) {
    let values = params! {
        "id" => id, "from" => node(from), "to" => node(to), "type" => edge_type,
        "context" => context(of),
    };
    let sql = "INSERT INTO edges (id, source_id, target_id, edge_type, context_id) \
               VALUES ($id, $from, $to, $type, $context)";
    if let Err(error) = on.run(sql, &values) {
        panic!("edge {id} from {from} to {to} was refused: {error:?}");
    }
}

/// A pattern over `edges` that names its far node `b`, with the id and the depth of each node
/// reached, nearest first.
fn pattern(pattern: &str, filter: &str) -> String {
    format!(
        "SELECT b_id, depth FROM GRAPH_TABLE(edges MATCH {pattern} {filter} \
         COLUMNS (b.id AS b_id, depth AS depth)) ORDER BY depth, b_id"
    )
}

/// The same pattern, started at one node.
fn from(start: u128, pattern_text: &str) -> String {
    pattern(pattern_text, &format!("WHERE a.id = '{}'", node(start)))
}

/// The rows a pattern must return: each node's number and its depth.
fn reached(wanted: &[(u128, i64)]) -> Vec<Vec<Value>> {
    wanted
        .iter()
        .map(|(n, depth)| vec![Value::Uuid(node(*n)), Value::Int64(*depth)])
        .collect()
}

/// A store whose nodes 1, 3, 4, 5 and 7 are under Context 1 and whose node 2 is under Context
/// 2; node 6 has no row. Every edge row is under Context 1 except the edge from 1 to 7.
///
/// ```text
/// 1 -> 2 -> 3        1 -> 6
///      2 -> 5        1 -> 7   (the edge row is under Context 2)
/// 1 -> 4 -> 5        4 -> 1
/// 1 -> 4 again, of type F
/// ```
fn partly_hidden(name: &str) -> Database {
    let db = store(name, &[EDGES, THINGS]);
    for (n, of) in [(1, 1), (2, 2), (3, 1), (4, 1), (5, 1), (7, 1)] {
        db.execute(
            "INSERT INTO things (id, context_id) VALUES ($id, $context)",
            &params! { "id" => node(n), "context" => context(of) },
        )
        .expect("insert a node");
    }
    let edges = [
        (1, 1, 2, 1),
        (2, 2, 3, 1),
        (3, 1, 4, 1),
        (4, 4, 5, 1),
        (5, 2, 5, 1),
        (6, 1, 6, 1),
        (7, 1, 7, 2),
        (8, 4, 1, 1),
    ];
    for (id, from, to, of) in edges {
        edge(&db, id, from, to, of);
    }
    typed_edge(&db, 9, 1, 4, "F", 1);
    db
}

// ---- the work and the memory of a pattern ----

#[test]
fn a_pinned_single_hop_reads_the_nodes_degree_in_rows() {
    let db = store("graph-pinned-degree", &[EDGES]);
    let tx = db.transaction().expect("begin");
    for n in 0..200 {
        edge(&tx, n, 1_000 + n as u128, 2_000 + n as u128, 1);
    }
    // Node 1 has three edges out and two in.
    for (id, from, to) in [
        (500, 1, 2),
        (501, 1, 3),
        (502, 1, 4),
        (503, 5, 1),
        (504, 6, 1),
    ] {
        edge(&tx, id, from, to, 1);
    }
    tx.commit().expect("commit the edges");

    let out = support::run(&db, &from(1, "(a)-[:E]->(b)"));
    assert_eq!(out.rows(), reached(&[(2, 1), (3, 1), (4, 1)]));
    assert_eq!(out.rows_examined(), 3, "rows read for three edges out");
    let into = support::run(&db, &from(1, "(a)<-[:E]-(b)"));
    assert_eq!(into.rows(), reached(&[(5, 1), (6, 1)]));
    assert_eq!(into.rows_examined(), 2, "rows read for two edges in");
    // A cycle after a delete leaves the degree the live edges and the store sound.
    support::run(&db, "DELETE FROM edges WHERE id = 500");
    support::cycle(&db);
    let out = support::run(&db, &from(1, "(a)-[:E]->(b)"));
    assert_eq!(out.rows(), reached(&[(3, 1), (4, 1)]));
    db.verify().expect("no edge counted that is gone");
}

#[test]
fn a_walk_whose_visited_set_is_over_the_memory_limit_is_answered_from_disk() {
    // Node 1 has 24,000 edges out, and one of the nodes they reach has an edge to node 2. Node 3
    // has three edges out, and one of the nodes they reach has an edge to node 4. A walk of
    // exactly two steps returns one row from either start, and remembers every node it met.
    const WIDE: u128 = 24_000;
    let db = store("graph-walk-memory", &[EDGES]);
    let tx = db.transaction().expect("begin");
    for n in 0..WIDE {
        edge(&tx, n as i64, 1, 100_000 + n, 1);
    }
    edge(&tx, 200_000, 100_000, 2, 1);
    for n in 0..3 {
        edge(&tx, 300_000 + n as i64, 3, 400_000 + n, 1);
    }
    edge(&tx, 500_000, 400_000, 4, 1);
    tx.commit().expect("commit the edges");

    // 64 KiB of room: the 24,001 nodes of the wide walk take more than a mebibyte to remember,
    // and there is no room to open a store on disk.
    let (wide, every) = (
        from(1, "(a)-[:E]->{2,2}(b)"),
        pattern("(a)-[:E]->{2,2}(b)", ""),
    );
    let room = support::used(&db) + support::statement_text_bytes(&wide);
    support::close(db);
    let folder = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("graph-walk-memory");
    let db = support::open_limited(&folder, room + (64 << 10));
    match db.execute(&wide, &params! {}) {
        Err(Error::MemoryLimitExceeded { .. }) => {}
        other => panic!("a walk over 24,001 nodes in 64 KiB got {other:?}"),
    }
    assert_eq!(
        support::rows(&db, &from(3, "(a)-[:E]->{2,2}(b)")),
        reached(&[(4, 2)]),
        "a walk over five nodes under the same limit"
    );
    let db = support::reopen(db, &folder); // the open's own limit is gone
    let (near, all) = (support::rows(&db, &wide), support::rows(&db, &every));
    assert_eq!(near, reached(&[(2, 2)]));
    // Three MiB of room: the nodes met go to a store in `spill/`, which a disk limit at the
    // data file's size refuses, and the walks answer as they do with room to spare.
    support::close(db);
    let db = support::open_limited(&folder, room + (3 << 20));
    db.set_disk_limit(support::data_file(&folder)).unwrap();
    match db.execute(&wide, &params! {}) {
        Err(Error::DiskLimitExceeded {
            operation: "graph", ..
        }) => {}
        other => panic!("a walk over 24,001 nodes with no room on disk got {other:?}"),
    }
    db.set_disk_limit(u64::MAX).unwrap();
    assert_eq!(support::rows(&db, &wide), near);
    assert_eq!(support::rows(&db, &every), all);
}

#[test]
fn a_transaction_walks_the_edges_it_staged_and_not_the_ones_it_deleted() {
    let db = store("graph-staged-edges", &[EDGES]);
    let tx = db.transaction().expect("begin");
    edge(&tx, 1, 1, 2, 1);
    edge(&tx, 2, 2, 3, 1);
    let hop = from(1, "(a)-[:E]->(b)");
    let walk = from(1, "(a)-[:E]->{1,2}(b)");
    let every = pattern("(a)-[:E]->(b)", "");
    assert_eq!(support::rows(&tx, &hop), reached(&[(2, 1)]));
    assert_eq!(support::rows(&tx, &walk), reached(&[(2, 1), (3, 2)]));
    assert_eq!(support::rows(&tx, &every), reached(&[(2, 1), (3, 1)]));
    assert_eq!(
        support::rows(&db, &walk),
        reached(&[]),
        "outside the transaction"
    );

    support::run(&tx, "DELETE FROM edges WHERE id = 2");
    assert_eq!(support::rows(&tx, &walk), reached(&[(2, 1)]));
    assert_eq!(support::rows(&tx, &every), reached(&[(2, 1)]));
    support::run(&tx, "DELETE FROM edges WHERE id = 1");
    assert_eq!(support::rows(&tx, &hop), reached(&[]));
}

// ---- a DAG's edges ----

fn dag(name: &str) -> Database {
    let table = format!("{EDGES} DAG('E')");
    store(name, &[table.as_str()])
}

/// An INSERT of one edge of type `E`, written out.
fn insert_edge(id: i64, from: u128, to: u128) -> String {
    format!(
        "INSERT INTO edges (id, source_id, target_id, edge_type, context_id) \
         VALUES ({id}, '{}', '{}', 'E', '{}')",
        node(from),
        node(to),
        context(1)
    )
}

#[test]
fn an_edge_that_closes_a_cycle_with_another_commits_edge_is_refused_at_commit() {
    let db = dag("graph-dag-commit");
    let first = db.transaction().expect("begin");
    let second = db.transaction().expect("begin");
    // Neither transaction sees the other's edge, so each statement is taken.
    support::run(&first, &insert_edge(1, 1, 2));
    support::run(&second, &insert_edge(2, 2, 1));
    first
        .commit()
        .expect("the first of two transactions commits");
    // The commit of the other half of a cycle is refused.
    let refused = second.commit().map(drop);
    assert!(
        matches!(&refused, Err(Error::CycleDetected { table, edge_type }) if (table.as_str(), edge_type.as_str()) == ("edges", "E")),
        "{refused:?}"
    );
    assert_eq!(
        support::rows(&db, "SELECT id FROM edges"),
        [[Value::Int64(1)]]
    );
}

// ---- what a narrowed handle is shown ----

#[test]
fn a_handle_allowed_to_see_everything_gets_the_rows_an_unconstrained_handle_gets() {
    let db = partly_hidden("graph-same-rows");
    let all = in_contexts(&db, &[1, 2]);
    let asked = [
        pattern("(a)-[]->(b)", ""),
        pattern("(a)-[:E]-(b)", ""),
        from(1, "(a)-[]->(b)"),
        from(1, "(a)-[:E]->{1,3}(b)"),
        from(5, "(a)<-[:E]-(b)"),
        pattern("(a)-[:E]->{1,2}(b)", ""),
    ];
    for sql in &asked {
        let wanted = support::rows(&db, sql);
        assert!(!wanted.is_empty(), "{sql}\nreturns no row to compare");
        assert_eq!(support::rows(&all, sql), wanted, "{sql}");
    }
    // What both are held to: one row for each edge, and the start again when a cycle returns.
    assert_eq!(
        support::rows(&all, &from(1, "(a)-[]->(b)")),
        reached(&[(2, 1), (4, 1), (4, 1), (6, 1), (7, 1)])
    );
    assert_eq!(
        support::rows(&all, &from(1, "(a)-[:E]->{1,3}(b)")),
        reached(&[(2, 1), (4, 1), (6, 1), (7, 1), (1, 2), (3, 2), (5, 2)])
    );
}

#[test]
fn a_handle_narrowed_to_a_context_is_shown_the_graph_without_what_it_may_not_see() {
    // One store, four rules of what a narrowed handle may follow, each over the same graph.
    let db = partly_hidden("graph-hidden-nodes");
    let narrowed = in_contexts(&db, &[1]);
    a_hidden_edge_row_is_not_followed(&db, &narrowed);
    an_edge_whose_row_is_visible_and_whose_target_is_hidden_is_not_reported(&narrowed);
    a_walk_does_not_pass_through_a_hidden_node_to_a_visible_one_behind_it(&db, &narrowed);
    a_hidden_node_reached_on_the_way_is_left_out_with_no_error(&db, &narrowed);
    // What is left matches as it would in a store that holds only the Context 1 nodes and edges.
    let clean = store("graph-context-one-only", &[EDGES, THINGS]);
    let nodes = [1, 3, 4, 5, 7].map(|n| format!("('{}', '{}')", node(n), context(1)));
    support::run(
        &clean,
        &format!("INSERT INTO things VALUES {}", nodes.join(",")),
    );
    for (id, source, target) in [(3, 1, 4), (4, 4, 5), (6, 1, 6), (8, 4, 1)] {
        edge(&clean, id, source, target, 1);
    }
    let walks = [from(1, "(a)-[:E]->(b)"), from(1, "(a)-[:E]->{1,3}(b)")];
    for sql in walks
        .into_iter()
        .chain([from(5, "(a)<-[:E]-{1,2}(b)"), pattern("(a)-[:E]->(b)", "")])
    {
        assert_eq!(
            support::rows(&narrowed, &sql),
            support::rows(&clean, &sql),
            "{sql}"
        );
    }
}

/// Over [`partly_hidden`], read through a handle narrowed to Context 1.
fn a_hidden_edge_row_is_not_followed(db: &Database, narrowed: &ScopedDatabase) {
    // Node 7 is the handle's to see, and the only edge to it is not.
    assert_eq!(
        support::rows(
            narrowed,
            &format!("SELECT id FROM things WHERE id = '{}'", node(7))
        ),
        [[Value::Uuid(node(7))]]
    );
    let seven = [Value::Uuid(node(7)), Value::Int64(1)];
    for sql in [from(1, "(a)-[:E]->(b)"), from(1, "(a)-[:E]->{1,3}(b)")] {
        assert!(support::rows(db, &sql).contains(&seven.to_vec()), "{sql}");
        assert!(
            !support::rows(narrowed, &sql).contains(&seven.to_vec()),
            "{sql}"
        );
    }
    assert_eq!(
        support::rows(narrowed, &from(7, "(a)<-[:E]-(b)")),
        reached(&[]),
        "against the hidden edge"
    );
}

/// Over [`partly_hidden`], read through a handle narrowed to Context 1.
fn an_edge_whose_row_is_visible_and_whose_target_is_hidden_is_not_reported(
    narrowed: &ScopedDatabase,
) {
    // The handle reads the row of the edge from node 1 to node 2, and may not see node 2.
    assert_eq!(
        support::int(narrowed, "SELECT id FROM edges WHERE id = 1"),
        1
    );
    assert_eq!(
        support::rows(narrowed, &from(1, "(a)-[:E]->(b)")),
        reached(&[(4, 1), (6, 1)])
    );
    // Nor is an edge reported whose hidden node is the one it leaves.
    assert_eq!(
        support::rows(narrowed, &from(3, "(a)<-[:E]-(b)")),
        reached(&[])
    );
    assert_eq!(
        support::rows(narrowed, &pattern("(a)-[:E]->(b)", "")),
        reached(&[(1, 1), (4, 1), (5, 1), (6, 1)])
    );
}

/// Over [`partly_hidden`], read through a handle narrowed to Context 1.
fn a_walk_does_not_pass_through_a_hidden_node_to_a_visible_one_behind_it(
    db: &Database,
    narrowed: &ScopedDatabase,
) {
    let walk = from(1, "(a)-[:E]->{1,3}(b)");
    // Node 3 is reached only through node 2; node 5 through node 2 and through node 4.
    let (three, five) = (reached(&[(3, 2)]), reached(&[(5, 2)]));
    let unconstrained = support::rows(db, &walk);
    assert!(unconstrained.contains(&three[0]) && unconstrained.contains(&five[0]));
    assert_eq!(
        support::rows(narrowed, &walk),
        reached(&[(4, 1), (6, 1), (1, 2), (5, 2)])
    );
    // Written out step by step it is the same: no row goes through node 2.
    let steps = format!(
        "SELECT b_id, c_id FROM GRAPH_TABLE(edges MATCH (a)-[:E]->(b)-[:E]->(c) \
         WHERE a.id = '{}' COLUMNS (b.id AS b_id, c.id AS c_id)) ORDER BY c_id",
        node(1)
    );
    assert_eq!(
        support::rows(narrowed, &steps),
        [
            [Value::Uuid(node(4)), Value::Uuid(node(1))],
            [Value::Uuid(node(4)), Value::Uuid(node(5))]
        ]
    );
}

/// Over [`partly_hidden`], read through a handle narrowed to Context 1.
fn a_hidden_node_reached_on_the_way_is_left_out_with_no_error(
    db: &Database,
    narrowed: &ScopedDatabase,
) {
    // Back from node 5: nodes 2 and 4 are one step away, node 1 two.
    let back = from(5, "(a)<-[:E]-{1,2}(b)");
    assert_eq!(support::rows(db, &back), reached(&[(2, 1), (4, 1), (1, 2)]));
    match narrowed.execute(&back, &params! {}) {
        Ok(result) => assert_eq!(result.rows(), reached(&[(4, 1), (1, 2)])),
        Err(error) => panic!("a walk that meets a hidden node was refused: {error:?}"),
    }
}

/// A search leaves out a node in a state with EXCLUDE VECTOR. The walk beside it does not: such a
/// node is hidden from nobody.
#[test]
fn a_walk_passes_through_a_node_that_a_search_leaves_out_for_its_state() {
    let notes = "CREATE TABLE notes (id UUID PRIMARY KEY, context_id UUID CONTEXT_ID, \
                 status TEXT NOT NULL, body TEXT) STATE MACHINE (status: active -> [replaced]) \
                 PROPAGATE ON STATE replaced EXCLUDE VECTOR";
    let db = store("graph-excluded-state", &[EDGES, notes]);
    let row = |n| format!("('{}', '{}', 'active', 'login')", node(n), context(1));
    let replaced = format!(
        "UPDATE notes SET status = 'replaced' WHERE id = '{}'",
        node(2)
    );
    let both = format!("INSERT INTO notes VALUES {}, {}", row(2), row(3));
    db.run_all(&[&both, &replaced]);
    edge(&db, 1, 1, 2, 1);
    edge(&db, 2, 2, 3, 1);
    let sql = format!(
        "WITH near AS ({}) SELECT near.b_id, n.id FROM near LEFT JOIN notes n \
         ON n.id = near.b_id AND n.body @@ 'login' ORDER BY near.depth",
        from(1, "(a)-[:E]->{1,2}(b)")
    );
    let [two, three] = [2, 3].map(|n| Value::Uuid(node(n)));
    let wanted = [[two, Value::Null], [three.clone(), three]];
    for handle in [&db as &dyn Run, &in_contexts(&db, &[1])] {
        let found = support::rows(&handle, &sql);
        assert_eq!(found, wanted, "the walk passes 2, no word finds it");
    }
}

/// From node 1 edges lead to notes 2 to 5. Note 4 is in the state that searches leave out.
fn walked_notes(name: &str) -> Database {
    let notes = "CREATE TABLE notes (id UUID PRIMARY KEY, status TEXT NOT NULL, body TEXT, \
                 v VECTOR(2)) STATE MACHINE (status: active -> [replaced]) \
                 PROPAGATE ON STATE replaced EXCLUDE VECTOR";
    let words = "CREATE INDEX notes_words ON notes USING words (body) WITH (language = 'english')";
    let db = store(name, &[EDGES, notes, words]);
    for (n, status, body) in [
        (
            2,
            "active",
            "a printer that stands in the hall of the old house",
        ),
        (3, "active", "printers"),
        (4, "replaced", "the policy"),
        (5, "active", "the policy"),
    ] {
        let row = format!("('{}', '{status}', '{body}', [1, 0])", node(n));
        support::run(&db, &format!("INSERT INTO notes VALUES {row}"));
        edge(&db, n as i64, 1, n, 1);
    }
    db
}

/// The pattern of the walk from node 1.
fn walk_from_1() -> String {
    format!(
        "GRAPH_TABLE(edges MATCH (a)-[:E]->{{1,3}}(b) WHERE a.id = '{}' \
         COLUMNS (b.id AS id, b.body AS body, b.status AS status, b.v AS v))",
        node(1)
    )
}

/// The notes that the walk from node 1 gives, asked with `rest`: their numbers in the order given,
/// or the refusal.
fn walked(db: &Database, rest: &str) -> Result<Vec<u128>, String> {
    let [notes] = numbers(db, &format!("SELECT id FROM {} {rest}", walk_from_1()))?;
    Ok(notes)
}

/// The numbers of the nodes in each of the `N` columns that `sql` gives, or the refusal.
fn numbers<const N: usize>(db: &Database, sql: &str) -> Result<[Vec<u128>; N], String> {
    let found = db.execute(sql, &params! {});
    let found = found.map_err(|error| format!("{}: {error}", error.name()))?;
    let number = |value: &Value| match value {
        Value::Uuid(id) => id.as_u128(),
        other => panic!("{other:?} is no node"),
    };
    let column = |at: usize| found.rows().iter().map(|row| number(&row[at])).collect();
    Ok(std::array::from_fn(column))
}

/// The starts and the ends of the walks from notes 4 and 5, asked with `rest`, which can name
/// the text and the vector of the start. Both notes have the text 'the policy'.
fn walks_from_4_and_5(db: &Database, rest: &str) -> Result<[Vec<u128>; 2], String> {
    let sql = format!(
        "SELECT start_id, end_id FROM GRAPH_TABLE(edges MATCH (a)-[:E]->{{1,2}}(b) \
         WHERE a.id IN ('{}', '{}') \
         COLUMNS (a.id AS start_id, a.body AS body, a.v AS v, b.id AS end_id)) {rest}",
        node(4),
        node(5)
    );
    numbers(db, &sql)
}

#[test]
fn a_word_is_found_in_its_other_forms_in_the_text_that_a_graph_gives() {
    let db = walked_notes("graph-word-language");
    assert_eq!(
        walked(&db, "WHERE body @@ 'printer' ORDER BY id"),
        Ok(vec![2, 3]),
        "in the English of the word index `printer` finds `printers`"
    );
}

#[test]
fn the_text_that_a_graph_gives_can_be_ordered_by_how_well_it_fits() {
    let db = walked_notes("graph-word-fit");
    assert_eq!(
        walked(&db, "ORDER BY body <@> 'printer' LIMIT 5"),
        Ok(vec![3, 2]),
        "the shorter text fits better, and a text without the word is left out"
    );
}

#[test]
fn a_word_in_the_texts_of_two_languages_that_a_graph_gives_is_refused_as_in_a_union() {
    let db = walked_notes("graph-word-two-languages");
    let mails = "CREATE TABLE mails (id UUID PRIMARY KEY, body TEXT)";
    support::run(&db, mails);
    let words = "CREATE INDEX mails_words ON mails USING words (body) WITH (language = 'polish')";
    support::run(&db, words);
    let refused = walked(&db, "WHERE body @@ 'printer'").expect_err("two languages");
    assert!(refused.starts_with("UnionLanguagesDiffer"), "{refused}");
}

#[test]
fn a_search_in_what_a_graph_gives_leaves_out_a_state_it_does_not_name() {
    let db = walked_notes("graph-search-state");
    let mut wrong = Vec::new();
    for (rest, wanted) in [
        ("WHERE body @@ 'policy' ORDER BY id", vec![5]),
        ("ORDER BY v <=> [1, 0], id", vec![2, 3, 5]),
        ("WHERE body @@ 'policy' AND status = 'replaced'", vec![4]),
    ] {
        let found = walked(&db, rest);
        if found != Ok(wanted.clone()) {
            wrong.push(format!("{rest}: {wanted:?} and not {found:?}"));
        }
    }
    assert!(wrong.is_empty(), "note 4 is replaced\n{}", wrong.join("\n"));
}

#[test]
fn a_table_without_a_word_index_is_searched_in_a_graph_in_the_language_of_the_one_that_has_it() {
    let db = walked_notes("graph-word-second-table");
    let mails = "CREATE TABLE mails (id UUID PRIMARY KEY, body TEXT)";
    let mail = format!("INSERT INTO mails VALUES ('{}', 'two printers')", node(6));
    db.run_all(&[mails, &mail]);
    edge(&db, 6, 1, 6, 1);
    // The fewer words a text has, the better it fits.
    for (rest, wanted) in [
        ("WHERE body @@ 'printer' ORDER BY id", vec![2, 3, 6]),
        ("ORDER BY body <@> 'printer' LIMIT 5", vec![3, 6, 2]),
    ] {
        let found = walked(&db, rest);
        assert_eq!(found, Ok(wanted), "{rest}: node 6 is a mail");
    }
}

#[test]
fn a_search_on_the_first_node_of_a_pattern_leaves_out_a_first_node_in_a_state_it_does_not_name() {
    let db = walked_notes("graph-search-first-node");
    edge(&db, 6, 4, 6, 1);
    edge(&db, 7, 5, 7, 1);
    let mut wrong = Vec::new();
    for rest in ["WHERE body @@ 'policy'", "ORDER BY v <=> [1, 0], end_id"] {
        let found = walks_from_4_and_5(&db, rest);
        if found != Ok([vec![5], vec![7]]) {
            wrong.push(format!("{rest}: {found:?}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "note 4 is replaced, so only the walk from 5 to 7 comes:\n{}",
        wrong.join("\n")
    );
}

#[test]
fn a_search_leaves_out_a_state_it_does_not_name_however_many_nodes_the_pattern_names() {
    let db = walked_notes("graph-search-named-nodes");
    edge(&db, 6, 4, 6, 1);
    edge(&db, 7, 5, 7, 1);
    let mut wrong = Vec::new();
    for pattern in ["()-[:E]->(b)", "(a)-[:E]->(b)-[:E]->(c)"] {
        for rest in ["WHERE body @@ 'policy'", "ORDER BY v <=> [1, 0]"] {
            let sql = format!(
                "SELECT id FROM GRAPH_TABLE(edges MATCH {pattern} WHERE b.id IN ('{}', '{}') \
                 COLUMNS (b.id AS id, b.body AS body, b.v AS v)) {rest}",
                node(4),
                node(5)
            );
            let found = numbers(&db, &sql);
            if found != Ok([vec![5]]) {
                wrong.push(format!("{pattern} {rest}: {found:?}"));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "note 4 is replaced, so only note 5 comes:\n{}",
        wrong.join("\n")
    );
}

#[test]
fn a_node_whose_own_columns_are_not_searched_comes_in_every_state() {
    let db = walked_notes("graph-search-beside-a-state");
    edge(&db, 6, 5, 4, 1);
    assert_eq!(
        walks_from_4_and_5(&db, "WHERE body @@ 'policy'"),
        Ok([vec![5], vec![4]]),
        "the text of note 5 is searched, and nothing of note 4, which is replaced"
    );
}

#[test]
fn a_node_that_a_left_out_start_leads_to_still_comes_from_another_start() {
    let db = walked_notes("graph-search-two-starts");
    edge(&db, 6, 4, 6, 1);
    edge(&db, 7, 5, 6, 1);
    assert_eq!(
        walks_from_4_and_5(&db, "WHERE body @@ 'policy'"),
        Ok([vec![5], vec![6]]),
        "a repeated step gives node 6 once, and the walk from the replaced note 4 is not that once"
    );
}

#[test]
fn a_node_comes_from_a_start_that_is_not_left_out_when_the_pattern_names_no_start() {
    let db = walked_notes("graph-search-no-start");
    edge(&db, 6, 4, 6, 1);
    edge(&db, 7, 5, 6, 1);
    let sql = "SELECT start_id, end_id FROM GRAPH_TABLE(edges MATCH (a)-[:E]->{1,2}(b) \
               COLUMNS (a.id AS start_id, a.body AS body, b.id AS end_id)) \
               WHERE body @@ 'policy'";
    assert_eq!(
        numbers(&db, sql),
        Ok([vec![5], vec![6]]),
        "note 4 comes before note 5 and is replaced: node 6 is given with note 5"
    );
}

#[test]
fn a_search_around_a_graph_in_a_with_finds_what_a_search_beside_it_finds() {
    let db = walked_notes("graph-search-with");
    let mut wrong = Vec::new();
    for (rest, wanted) in [
        ("WHERE body @@ 'printer' ORDER BY id", vec![2, 3]),
        ("WHERE body @@ 'policy' ORDER BY id", vec![5]),
        ("ORDER BY v <=> [1, 0], id", vec![2, 3, 5]),
        ("WHERE body @@ 'policy' AND status = 'replaced'", vec![4]),
    ] {
        let walk = walk_from_1();
        let sql = format!("WITH near AS (SELECT * FROM {walk}) SELECT id FROM near {rest}");
        let found = numbers(&db, &sql);
        if found != Ok([wanted.clone()]) {
            wrong.push(format!("{rest}: {wanted:?} and not {found:?}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "English words, and note 4 is replaced:\n{}",
        wrong.join("\n")
    );
}

#[test]
fn a_searched_walk_goes_on_through_a_node_that_it_leaves_out_for_its_state() {
    let db = walked_notes("graph-search-through");
    let row = format!("('{}', 'active', 'the policy', [1, 0])", node(6));
    support::run(&db, &format!("INSERT INTO notes VALUES {row}"));
    edge(&db, 6, 4, 6, 1);
    assert_eq!(
        walked(&db, "WHERE body @@ 'policy' ORDER BY id"),
        Ok(vec![5, 6]),
        "note 6 is reached only through note 4, which is replaced"
    );
}

#[test]
fn a_graph_that_is_not_searched_gives_the_nodes_in_every_state() {
    let db = walked_notes("graph-unsearched-state");
    let by_text = walked(&db, "WHERE body = 'the policy' ORDER BY id");
    assert_eq!(by_text, Ok(vec![4, 5]), "a comparison is no search");
    assert_eq!(walked(&db, "ORDER BY id"), Ok(vec![2, 3, 4, 5]));
}

#[test]
fn a_pattern_pinned_to_a_hidden_node_matches_nothing() {
    // Hidden by its Context.
    let db = partly_hidden("graph-pinned-context");
    let narrowed = in_contexts(&db, &[1]);
    let by_subquery = format!(
        "WHERE a.id = (SELECT id FROM things WHERE id = '{}')",
        node(2)
    );
    for sql in [
        from(2, "(a)-[:E]->(b)"),
        from(2, "(a)-[:E]->{1,3}(b)"),
        pattern("(a)-[:E]->(b)", &by_subquery),
    ] {
        assert!(
            !support::rows(&db, &sql).is_empty(),
            "{sql}: node 2 has edges"
        );
        assert_eq!(support::rows(&narrowed, &sql), reached(&[]), "{sql}");
    }
    // A node no row carries is hidden from nobody: the pattern is answered.
    assert_eq!(
        support::rows(&narrowed, &from(6, "(a)<-[:E]-(b)")),
        reached(&[(1, 1)])
    );
    assert_eq!(
        support::rows(&narrowed, &from(99, "(a)-[:E]->(b)")),
        reached(&[])
    );
    // A list of keys is a list read: the hidden key is left out of it.
    let (one, two) = (node(1), node(2));
    for filter in [
        format!("a.id = '{one}' OR a.id = '{two}'"),
        format!("a.id IN ('{one}', '{two}')"),
    ] {
        let sql = pattern("(a)-[:E]->(b)", &format!("WHERE {filter}"));
        assert_eq!(support::rows(&narrowed, &sql), reached(&[(4, 1), (6, 1)]));
    }

    // A table of nodes under a Context whose key and indexes do not begin with `id` cannot be
    // asked who may see a node, so a handle narrowed to Contexts is refused the pattern.
    let db = store(
        "graph-no-id-key",
        &[
            EDGES,
            "CREATE TABLE nodes (id UUID NOT NULL, context_id UUID CONTEXT_ID, PRIMARY KEY (context_id, id))",
        ],
    );
    let asked = in_contexts(&db, &[1]).execute(&from(1, "(a)-[:E]->(b)"), &params! {});
    assert!(
        matches!(&asked, Err(Error::NodeTableIdNotIndexed { table }) if table == "nodes"),
        "{asked:?}"
    );

    // Hidden by a grant the principal does not hold: node 11 is granted, node 12 is not.
    let db = store("graph-pinned-grant", &[EDGES, GRANTS, FILES]);
    db.execute(
        "INSERT INTO acl_grants (id, issuer, subject, acl_id) \
         VALUES ($id, 'agent', 'ann', $acl)",
        &params! { "id" => node(900), "acl" => node(801) },
    )
    .expect("grant");
    for (n, acl) in [(11, 801), (12, 802)] {
        db.execute(
            "INSERT INTO files (id, acl_id) VALUES ($id, $acl)",
            &params! { "id" => node(n), "acl" => node(acl) },
        )
        .expect("insert a file");
    }
    edge(&db, 1, 11, 12, 1);
    edge(&db, 2, 11, 13, 1);
    edge(&db, 3, 12, 13, 1);
    let ann = db.scoped_with_constraints(None, None, Some(support::agent("ann")));
    assert_eq!(
        support::rows(&ann, &from(12, "(a)-[:E]->(b)")),
        reached(&[]),
        "a pattern pinned to a node with no grant"
    );
    assert_eq!(
        support::rows(&ann, &from(11, "(a)-[:E]->(b)")),
        reached(&[(13, 1)])
    );

    // Hidden by its label: node 21 is read under 'public', node 22 under 'internal'.
    let db = store(
        "graph-pinned-label",
        &[
            EDGES,
            "CREATE TABLE papers (id UUID PRIMARY KEY, label TEXT SCOPE_LABEL_READ ('public', \
             'internal') WRITE ('internal'))",
        ],
    );
    for (n, label) in [(21, "public"), (22, "internal")] {
        db.execute(
            "INSERT INTO papers (id, label) VALUES ($id, $label)",
            &params! { "id" => node(n), "label" => label },
        )
        .expect("insert a paper");
    }
    edge(&db, 1, 21, 22, 1);
    edge(&db, 2, 22, 23, 1);
    let labels = label_set(&["public"]);
    let public = db.scoped_with_constraints(None, Some(labels), None);
    assert_eq!(
        support::rows(&public, &from(22, "(a)-[:E]->(b)")),
        reached(&[]),
        "a pattern pinned to a node under another label"
    );
    assert_eq!(
        support::rows(&public, &from(21, "(a)-[:E]->{1,2}(b)")),
        reached(&[])
    );
}

#[test]
fn no_count_tells_of_a_hidden_node() {
    let db = partly_hidden("graph-tells-nothing");
    let narrowed = in_contexts(&db, &[1]);
    // A count over a walk counts what the handle is shown: nodes 4, 6, 1 and 5 of the seven.
    let count = format!(
        "WITH met AS (SELECT b_id FROM GRAPH_TABLE(edges MATCH (a)-[:E]->{{1,3}}(b) \
         WHERE a.id = '{}' COLUMNS (b.id AS b_id))) SELECT COUNT(*) FROM met",
        node(1)
    );
    assert_eq!(support::int(&db, &count), 7);
    assert_eq!(support::int(&narrowed, &count), 4);
}

#[test]
fn a_node_whose_row_needs_a_grant_is_hidden_from_a_handle_with_no_principal() {
    let db = store(
        "graph-principal-required",
        &[
            EDGES,
            GRANTS,
            FILES,
            "CREATE TABLE docs (id UUID PRIMARY KEY, \
             acl_id UUID ACL REFERENCES acl_grants(acl_id), context_id UUID CONTEXT_ID)",
        ],
    );
    // Node 30 is a file; node 41 is a document of Context 2, nodes 51 and 62 of Context 1. Every
    // edge is under Context 1. The other nodes have no row.
    db.execute(
        "INSERT INTO files (id, acl_id) VALUES ($id, $acl)",
        &params! { "id" => node(30), "acl" => node(801) },
    )
    .expect("a file");
    for (n, of) in [(41, 2), (51, 1), (62, 1)] {
        db.execute(
            "INSERT INTO docs (id, acl_id, context_id) VALUES ($id, $acl, $context)",
            &params! { "id" => node(n), "acl" => node(801), "context" => context(of) },
        )
        .expect("a document");
    }
    let edges = [
        (10, 11),
        (20, 30),
        (30, 31),
        (40, 41),
        (41, 42),
        (50, 51),
        (51, 52),
        (60, 61),
        (61, 62),
    ];
    for (id, (a, b)) in edges.into_iter().enumerate() {
        edge(&db, id as i64 + 1, a, b, 1);
    }
    let narrowed = in_contexts(&db, &[1]);
    let host = db.scoped_with_constraints(None, None, Some(Principal::HOST));
    let step = "(a)-[:E]->(b)";
    let walk = "(a)-[:E]->{1,2}(b)";

    // What each pattern gives a handle that may see everything, and what a narrowed one.
    type Case<'a> = (
        &'a ScopedDatabase,
        u128,
        &'a str,
        &'a [(u128, i64)],
        &'a [(u128, i64)],
        &'a str,
    );
    let cases: [Case<'_>; 9] = [
        (
            &narrowed,
            10,
            step,
            &[(11, 1)],
            &[(11, 1)],
            "no such row is met",
        ),
        (
            &narrowed,
            20,
            walk,
            &[(30, 1), (31, 2)],
            &[],
            "a file, and what lies behind it",
        ),
        (
            &narrowed,
            50,
            walk,
            &[(51, 1), (52, 2)],
            &[],
            "a document of the reader's Context",
        ),
        (
            &narrowed,
            60,
            walk,
            &[(61, 1), (62, 2)],
            &[(61, 1)],
            "a document at depth 2",
        ),
        (
            &narrowed,
            40,
            walk,
            &[(41, 1), (42, 2)],
            &[],
            "a document of another Context",
        ),
        (
            &narrowed,
            30,
            step,
            &[(31, 1)],
            &[],
            "a start that is a file",
        ),
        (
            &narrowed,
            41,
            step,
            &[(42, 1)],
            &[],
            "a start that is a document of another Context",
        ),
        (
            &narrowed,
            51,
            step,
            &[(52, 1)],
            &[],
            "a start that is a document of its own Context",
        ),
        (
            &host,
            20,
            walk,
            &[(30, 1), (31, 2)],
            &[],
            "the host holds no grants",
        ),
    ];
    for (reader, start, pattern_text, all, shown, why) in cases {
        let sql = from(start, pattern_text);
        assert_eq!(
            support::rows(&db, &sql),
            reached(all),
            "{why}: the whole graph"
        );
        assert_eq!(
            support::rows(reader, &sql),
            reached(shown),
            "{why}: a refusal or the node itself would tell that the row is there"
        );
    }
    // The statement that names the table itself is refused, for that is said of the table.
    assert!(matches!(
        support::refusal(&narrowed, "SELECT id FROM files"),
        Error::PrincipalRequired { table } if table == "files"
    ));
}

#[test]
fn a_cursor_on_a_walk_keeps_the_graph_it_opened_on_while_the_writer_changes_it() {
    let db = partly_hidden("graph-cursor");
    let mut options = support::reader_options(None);
    options.contexts = Some(support::context_set(&[1]));
    let folder = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("graph-cursor");
    let reader = contextdb::ReadSession::open_with_options(&folder, options).unwrap();
    let walk = from(1, "(a)-[:E]->{1,3}(b)");
    let page = std::num::NonZeroUsize::new(2);
    let opened = support::rows(&in_contexts(&db, &[1]), &walk);
    let mut cursor = reader.open_cursor(&walk, &params! {}).unwrap();
    let mut seen = cursor.fetch(page).unwrap().rows().to_vec();
    edge(&db, 10, 1, 5, 1);
    support::run(&db, "DELETE FROM edges WHERE id = 3");
    while cursor.has_more() {
        seen.extend(cursor.fetch(page).unwrap().rows().to_vec());
    }
    assert_eq!(seen, opened, "a cursor reads the graph as of its open");
    assert!(
        seen.iter().all(|r| r[0] != Value::Uuid(node(2))),
        "node 2 hidden"
    );
    let mut later = reader.open_cursor(&walk, &params! {}).unwrap();
    assert_ne!(
        later.fetch(None).unwrap().rows(),
        opened,
        "a later cursor differs"
    );
}
