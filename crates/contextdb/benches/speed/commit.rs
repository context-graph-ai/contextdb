//! Measures saving one row at a time.
//!
//! - `commit synced <count> <folder>` times `count` commits of one row with a vector of 768 numbers, and
//!   then as many synced writes of 4 KiB to a file on the same drive.
//! - `commit notes <folder>` inserts 20,000 notes of 1.6 KB, one commit per row, and prints the
//!   store's size on disk, how long opening it takes and how long `COUNT(*)` takes. The library's
//!   README quotes these.

#[path = "../support/mod.rs"]
pub mod support;

use std::fs::File;
use std::path::Path;

use contextdb::{CloseError, Database, Result, Uuid, params};
use support::{
    Fallible, bytes_on_disk, line, mebibytes, milliseconds, percentile, seconds, timed, vector_of,
};

#[global_allocator]
static ALLOCATOR: support::Counting = support::Counting;

const DIMENSIONS: usize = 768;

/// `count` one-row commits of a vector of 768 numbers, each timed whole; then as many writes of
/// 4 KiB to a file in the same folder, so on the same drive, each followed by the drive's own
/// sync, which alone is timed.
fn commits(count: usize, folder: &Path) -> Fallible<()> {
    let db = Database::open(folder.join("store"))?;
    db.execute(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, embedding VECTOR(768))",
        &params! {},
    )?;
    let mut commits = Vec::with_capacity(count);
    for id in 0..count as i64 {
        let values = params! { "id" => id, "embedding" => vector_of(id as u64, DIMENSIONS) };
        let sql = "INSERT INTO items (id, embedding) VALUES ($id, $embedding)";
        let (done, time) = timed(|| db.execute(sql, &values));
        done?;
        commits.push(time);
    }
    db.close().map_err(CloseError::into_error)?;
    let file = File::create(folder.join("sync"))?;
    let mut syncs = Vec::with_capacity(count);
    for at in 0..count as u64 {
        std::os::unix::fs::FileExt::write_all_at(&file, &[at as u8; 4096], at * 4096)?;
        let (done, time) = timed(|| file.sync_data());
        done?;
        syncs.push(time);
    }
    for (name, times) in [("commit", &commits), ("drive_sync", &syncs)] {
        for (at, share) in [("p50", 0.5), ("p95", 0.95), ("max", 1.0)] {
            let value = milliseconds(percentile(times, share));
            line(&format!("commits_{count}_{name}_{at}"), value, "ms");
        }
    }
    Ok(())
}

/// 20,000 notes of 1.6 KB, one commit per row.
fn readme(folder: &Path) -> Result<()> {
    const ROWS: u128 = 20_000;
    let db = Database::open(folder)?;
    db.execute(
        "CREATE TABLE notes (id UUID PRIMARY KEY, body TEXT)",
        &params! {},
    )?;
    let (inserted, insert) = timed(|| -> Result<()> {
        for n in 1..=ROWS {
            let body = format!("note {n:08} ").repeat(115)[..1600].to_owned();
            db.execute(
                "INSERT INTO notes (id, body) VALUES ($id, $body)",
                &params! { "id" => Uuid::from_u128(n), "body" => body },
            )?;
        }
        Ok(())
    });
    inserted?;
    db.close().map_err(CloseError::into_error)?;
    line("readme_rows", ROWS, "rows");
    line("readme_insert", seconds(insert), "s");
    let on_disk = bytes_on_disk(folder).expect("the store's folder can be listed");
    line("readme_store_size", mebibytes(on_disk), "MiB");

    let (db, open) = timed(|| Database::open(folder));
    let db = db?;
    line("readme_open", milliseconds(open), "ms");
    line(
        "readme_idle_rss_anon",
        mebibytes(support::status_bytes("RssAnon:").unwrap_or(0)),
        "MiB",
    );
    let (count, counting) = timed(|| db.execute("SELECT COUNT(*) FROM notes", &params! {}));
    let count = count?;
    line("readme_count_star", milliseconds(counting), "ms");
    line(
        "readme_count_star_rows_examined",
        count.rows_examined(),
        "rows",
    );
    db.close().map_err(CloseError::into_error)
}

fn main() -> Fallible<()> {
    let arguments = support::arguments();
    let arguments: Vec<&str> = arguments.iter().map(String::as_str).collect();
    match arguments.as_slice() {
        ["notes", folder] => Ok(readme(support::create(Path::new(folder))?)?),
        ["synced", count, folder] => commits(count.parse()?, support::create(Path::new(folder))?),
        _ => support::usage("commit synced <count> <folder> | commit notes <folder>"),
    }
}
