//! Measures how long a large store takes to open when nothing of it is in memory: after a clean
//! close, and after the program that held it was killed. Linux only.
//!
//! `open_store <size> <folder>` first fills a store with vectors until it takes `size`, such
//! as `8G`.

#[path = "../support/mod.rs"]
pub mod support;

use std::ffi::OsStr;
#[cfg(target_os = "linux")]
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;

use contextdb::{CloseError, Database, params};
use support::{Fallible, bytes_on_disk, line, mebibytes, milliseconds, timed, vector_of};

#[global_allocator]
static ALLOCATOR: support::Counting = support::Counting;

const DIMENSIONS: usize = 768;

/// Drops the operating system's cached pages of every file in a store's folder
/// (`posix_fadvise` with `POSIX_FADV_DONTNEED`, which needs no privilege), so that the next open
/// reads from the drive.
fn evict(store: &Path) -> Fallible<()> {
    #[cfg(not(target_os = "linux"))]
    {
        let _ = store;
        Err("unsupported: cache eviction requires Linux posix_fadvise".into())
    }
    #[cfg(target_os = "linux")]
    {
        unsafe extern "C" {
            fn posix_fadvise(descriptor: i32, offset: i64, length: i64, advice: i32) -> i32;
        }
        for entry in std::fs::read_dir(store)? {
            let path = entry?.path();
            if path.is_file() {
                let file = File::open(&path)?;
                file.sync_all()?;
                let descriptor = std::os::fd::AsRawFd::as_raw_fd(&file);
                // SAFETY: the descriptor stays open for the call; 4 is POSIX_FADV_DONTNEED on Linux.
                let failed = unsafe { posix_fadvise(descriptor, 0, 0, 4) };
                if failed != 0 {
                    return Err(format!("posix_fadvise answered {failed}").into());
                }
            }
        }
        Ok(())
    }
}

/// Opens the store from cold pages and reads one row by its key: the time of both together.
fn cold_open(store: &Path) -> Fallible<std::time::Duration> {
    evict(store)?;
    let (opened, time) = timed(|| -> Fallible<Database> {
        let db = Database::open(store)?;
        db.execute("SELECT id FROM items WHERE id = 0", &params! {})?;
        Ok(db)
    });
    opened?.close()?;
    Ok(time)
}

/// A store of vectors filled, 500 to a commit, until its folder holds `size` bytes; then the
/// open from cold pages after a clean close, and again after the process that held the store
/// had committed one row and was killed.
fn opens(size: u64, folder: &Path) -> Fallible<()> {
    let store = folder.join("store");
    let db = Database::open(&store)?;
    let table = "CREATE TABLE items (id INTEGER PRIMARY KEY, embedding VECTOR(768))";
    db.execute(table, &params! {})?;
    let mut id = 0_i64;
    while bytes_on_disk(&store)? < size {
        let tx = db.transaction()?;
        for _ in 0..500 {
            let values = params! { "id" => id, "embedding" => vector_of(id as u64, DIMENSIONS) };
            tx.execute("INSERT INTO items VALUES ($id, $embedding)", &values)?;
            id += 1;
        }
        tx.commit()?;
    }
    db.close().map_err(CloseError::into_error)?;
    let name = |what: &str| format!("opens_{size}_{what}");
    line(
        &name("store_size"),
        mebibytes(bytes_on_disk(&store)?),
        "MiB",
    );
    line(&name("rows"), id, "rows");
    line(&name("clean_open"), milliseconds(cold_open(&store)?), "ms");
    let mut holder = std::process::Command::new(std::env::current_exe()?)
        .args([OsStr::new("held"), store.as_os_str()])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()?;
    let mut said = String::new();
    BufReader::new(holder.stdout.take().ok_or("no output")?).read_line(&mut said)?;
    holder.kill()?;
    holder.wait()?;
    if said.trim() != "ready" {
        return Err("the holding process did not commit its row".into());
    }
    line(&name("killed_open"), milliseconds(cold_open(&store)?), "ms");
    Ok(())
}

/// What the program starts itself as for `opens`: holds the store, commits one row, says so,
/// and waits on its input until it is killed.
fn held(store: &Path) -> Fallible<()> {
    let db = Database::open(store)?;
    let values = params! { "embedding" => vector_of(0, DIMENSIONS) };
    db.execute("INSERT INTO items VALUES (-1, $embedding)", &values)?;
    println!("ready");
    std::io::stdin().read_line(&mut String::new())?;
    Ok(())
}

fn main() -> Fallible<()> {
    let arguments = support::arguments();
    let arguments: Vec<&str> = arguments.iter().map(String::as_str).collect();
    match arguments.as_slice() {
        ["held", store] => held(Path::new(store)),
        [size, folder] => {
            let folder = Path::new(folder);
            support::must_be_empty(folder);
            opens(contextdb::parse_size(size)?, support::create(folder)?)
        }
        _ => support::usage("open_store <size> <folder>"),
    }
}
