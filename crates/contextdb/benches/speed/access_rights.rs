//! Measures what access rights add to a read: the same rows read with and without them.
//!
//! `access_rights <folder>`: 100,000 generated rows in ten Contexts, each under one of 20,000 access
//! ids, of which an agent holds every twentieth: a Context's rows are under 2,000 ids, and the
//! agent may see half its rows. The rows of one Context are read through a handle narrowed to
//! that Context and that agent, and through the handle narrowed to nothing, five rounds of
//! twenty reads each.

#[path = "support/consumer.rs"]
pub mod consumer;
#[path = "../support/mod.rs"]
pub mod support;

use std::collections::BTreeSet;
use std::path::Path;

use consumer::{PER_COMMIT, insert, read_lines, reads};
use contextdb::{ContextId, Database, Principal, Uuid, params};
use support::{Fallible, Values, line};

#[global_allocator]
static ALLOCATOR: support::Counting = support::Counting;

fn grants(folder: &Path) -> Fallible<()> {
    let db = Database::open(folder.join("grants"))?;
    for sql in [
        "CREATE TABLE grants (id INTEGER PRIMARY KEY, issuer TEXT, subject TEXT, acl_id UUID)",
        "CREATE INDEX grants_acl ON grants (acl_id)",
        "CREATE TABLE guarded (id INTEGER PRIMARY KEY, context_id UUID CONTEXT_ID, acl_id UUID ACL REFERENCES grants(acl_id), body TEXT)",
        "CREATE INDEX guarded_context ON guarded (context_id)",
    ] {
        db.execute(sql, &params! {})?;
    }
    let mut tx = db.transaction()?;
    for n in 0..100_000_i64 {
        let row = params! { "id" => n, "context_id" => Uuid::from_u128((n % 10) as u128 + 1), "acl_id" => Uuid::from_u128((n % 20_000) as u128 + 1), "body" => "kept" };
        insert(&tx, "guarded", &row)?;
        if n < 20_000 && n % 20 == 0 {
            let grant = params! { "id" => n, "issuer" => "agent", "subject" => "a", "acl_id" => Uuid::from_u128(n as u128 + 1) };
            insert(&tx, "grants", &grant)?;
        }
        if (n + 1) % PER_COMMIT as i64 == 0 {
            std::mem::replace(&mut tx, db.transaction()?).commit()?;
        }
    }
    tx.commit()?;
    let context = Uuid::from_u128(1);
    let narrowed = db.scoped_with_constraints(
        Some(BTreeSet::from([ContextId::new(context)])),
        None,
        Some(Principal::agent("a")?),
    );
    let read = "SELECT id, body FROM guarded WHERE context_id = $c";
    let asked = vec![params! { "c" => context }; 20];
    type Read<'a> = &'a dyn Fn(&Values) -> contextdb::Result<contextdb::QueryResult>;
    let runs: [(&str, Read); 2] = [
        ("grants_read_narrowed", &|values| {
            narrowed.execute(read, values)
        }),
        ("grants_read_whole", &|values| db.execute(read, values)),
    ];
    for (name, run) in runs {
        let asked = reads(run, &asked)?;
        read_lines(name, &asked);
        line(
            &format!("{name}_rows_returned"),
            asked.evaluations[0],
            "rows",
        );
    }
    Ok(())
}

fn main() -> Fallible<()> {
    let arguments = support::arguments();
    let arguments: Vec<&str> = arguments.iter().map(String::as_str).collect();
    match arguments.as_slice() {
        [folder] => grants(support::create(Path::new(folder))?),
        _ => support::usage("access_rights <folder>"),
    }
}
