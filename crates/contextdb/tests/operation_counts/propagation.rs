//! The operations counted for the subject of `behaviour/propagation.rs`.

use crate::support;
use crate::support::propagation::*;
use contextdb::{Value, params};
use support::Run;

/// Each project has three tasks. A handle that may not see every row is told of no row that
/// followed; the store's record of statements, which only its owner reads, has them all.
#[test]
fn an_update_counts_the_followers_it_read_and_for_a_narrowed_handle_only_its_own_row() {
    let db = support::open(&support::folder("propagation-counted"));
    db.run_all(&[
        "CREATE TABLE projects (id INTEGER PRIMARY KEY, context_id UUID CONTEXT_ID, \
         status TEXT NOT NULL) STATE MACHINE (status: active -> [archived])",
        "CREATE TABLE tasks (id INTEGER PRIMARY KEY, context_id UUID CONTEXT_ID, \
         status TEXT NOT NULL, \
         project_id INTEGER REFERENCES projects(id) ON STATE archived PROPAGATE SET invalidated) \
         STATE MACHINE (status: active -> [invalidated])",
    ]);
    let mine = support::context(1);
    for id in 1..=3 {
        support::run(
            &db,
            &format!("INSERT INTO projects VALUES ({id}, '{mine}', 'active')"),
        );
    }
    for id in 0..9 {
        let task = format!(
            "INSERT INTO tasks VALUES ({id}, '{mine}', 'active', {})",
            1 + id / 3
        );
        support::run(&db, &task);
    }
    let narrowed = support::in_contexts(&db, &[1]);
    let sees_all = db.scoped_with_constraints(None, None, None);
    let handles: [(&str, &dyn Run, u64); 3] = [
        ("the full handle", &db, 4),
        ("a handle narrowed to a Context", &narrowed, 1),
        ("a handle no rule narrows", &sees_all, 4),
    ];
    let (mut told, mut promised) = (Vec::new(), Vec::new());
    for (project, (handle, on, its_own)) in (1..).zip(handles) {
        support::run(&db, "RESET STATEMENT_STATISTICS");
        let archive = format!("UPDATE projects SET status = 'archived' WHERE id = {project}");
        let answer = on.run(&archive, &params! {}).unwrap();
        let record = support::run(&db, "SHOW STATEMENT_STATISTICS");
        let at = |name: &str| record.columns().iter().position(|c| c == name).unwrap();
        let update = |line: &&Vec<Value>| format!("{:?}", line[at("statement")]).contains("UPDATE");
        let line = record
            .rows()
            .iter()
            .find(update)
            .expect("the UPDATE's line");
        let whole = line[at("rows_examined")].clone();
        told.push((handle, answer.rows_examined(), whole));
        promised.push((handle, its_own, Value::Int64(4)));
    }
    assert_eq!(
        told, promised,
        "the answer counts the rows its handle may know of, the record the project and its three tasks"
    );
    assert_eq!(
        statuses(&db, "tasks"),
        all("invalidated", 9),
        "every task followed"
    );
}
