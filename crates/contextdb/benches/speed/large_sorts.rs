//! Measures sorts and groups that do not fit in a reader's memory and move their rows to `spill/`
//! on disk, beside the same statements with memory enough.
//!
//! `large_sorts <folder>`

#[path = "../support/mod.rs"]
pub mod support;

use std::path::Path;

use contextdb::{CloseError, Database, params};
use support::{Fallible, line, milliseconds, timed};

#[global_allocator]
static ALLOCATOR: support::Counting = support::Counting;

/// Two tables: `items` (512 rows of 64 KiB, 32 MiB — few large rows) and `small` (200,000 rows of
/// 128 B, ~25 MiB raw — many small rows). Each case runs under unlimited memory and under 16 MiB
/// (spilling to `spill/`), timed as the middle of three runs after one warmup.
fn spill(folder: &Path) -> Fallible<()> {
    const LARGE_ROWS: i64 = 512;
    const SMALL_ROWS: i64 = 200_000;
    let db = Database::open(folder)?;
    db.execute(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, body TEXT)",
        &params! {},
    )?;
    db.execute(
        "CREATE TABLE small (id INTEGER PRIMARY KEY, body TEXT)",
        &params! {},
    )?;
    // A xorshift, so that the letters are the same on every run.
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let mut letter = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        char::from(b'a' + (state % 26) as u8)
    };
    let tx = db.transaction()?;
    for id in 1..=LARGE_ROWS {
        let body: String = (0..64 << 10).map(|_| letter()).collect();
        let row = params! { "id" => id, "body" => body };
        tx.execute("INSERT INTO items (id, body) VALUES ($id, $body)", &row)?;
    }
    tx.commit()?;
    for chunk in (0..SMALL_ROWS).step_by(20_000) {
        let tx = db.transaction()?;
        for id in (chunk + 1)..=(chunk + 20_000).min(SMALL_ROWS) {
            let body: String = (0..128).map(|_| letter()).collect();
            let row = params! { "id" => id, "body" => body };
            tx.execute("INSERT INTO small (id, body) VALUES ($id, $body)", &row)?;
        }
        tx.commit()?;
    }
    let spilled = support::session(folder, 16 << 20)?;
    let in_memory = contextdb::ReadSession::open(
        folder,
        contextdb::ReadLimits {
            memory: contextdb::MemoryLimit::Unlimited,
            result_rows: None,
            result_bytes: None,
            statement_timeout: None,
            ..Default::default()
        },
    )?;
    let cases = [
        (
            "spill_sort_32m",
            "SELECT id FROM items ORDER BY body",
            LARGE_ROWS,
        ),
        (
            "spill_group_32m",
            "SELECT COUNT(*), MAX(id) FROM items GROUP BY body ORDER BY MAX(id) DESC LIMIT 2",
            2,
        ),
        (
            "spill_shared_with_group",
            "WITH w AS (SELECT id, body FROM items) SELECT COUNT(*), MAX(id) FROM \
             (SELECT id, body FROM w UNION ALL SELECT id, body FROM w) AS u \
             GROUP BY body ORDER BY MAX(id) DESC LIMIT 2",
            2,
        ),
        (
            "spill_small_sort_200k",
            "SELECT id FROM small ORDER BY body LIMIT 2 OFFSET 199998",
            2,
        ),
        (
            "spill_small_group_200k",
            "SELECT COUNT(*), MAX(id) FROM small GROUP BY body ORDER BY MAX(id) DESC LIMIT 2",
            2,
        ),
    ];
    let measure_one = |session: &contextdb::ReadSession,
                       name: &str,
                       sql: &str,
                       rows: i64|
     -> Fallible<std::time::Duration> {
        let mut times = Vec::new();
        for run in 0..4 {
            let (answer, took) = timed(|| session.execute(sql, &params! {}));
            let got = answer?.rows().len() as i64;
            if got != rows {
                return Err(format!("{name}: {got} rows, not {rows}").into());
            }
            if run > 0 {
                times.push(took);
            }
        }
        times.sort();
        Ok(times[1])
    };
    for (name, sql, rows) in cases {
        let mem = measure_one(&in_memory, name, sql, rows)?;
        let disk = measure_one(&spilled, name, sql, rows)?;
        line(&format!("{name}_mem_ms"), milliseconds(mem), "ms");
        line(&format!("{name}_spill_ms"), milliseconds(disk), "ms");
        line(
            &format!("{name}_ratio"),
            format!("{:.2}", disk.as_secs_f64() / mem.as_secs_f64().max(1e-9)),
            "x",
        );
    }
    drop((spilled, in_memory));
    db.close().map_err(CloseError::into_error)?;
    Ok(())
}

fn main() -> Fallible<()> {
    let arguments = support::arguments();
    let arguments: Vec<&str> = arguments.iter().map(String::as_str).collect();
    match arguments.as_slice() {
        [folder] => {
            let folder = Path::new(folder);
            support::must_be_empty(folder);
            spill(support::create(folder)?)
        }
        _ => support::usage("large_sorts <folder>"),
    }
}
