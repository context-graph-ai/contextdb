//! Shared by `behaviour/definitions.rs` and `limits/definitions.rs`.

use crate::support;
use contextdb::{Database, DatabaseOpenOptions, DiskLimit};
use support::*;

/// Opens `folder` with these definitions, as named files.
pub fn defined(folder: &std::path::Path, files: &[(&str, &str)]) -> contextdb::Result<Database> {
    let mut options = DatabaseOpenOptions::default();
    for (name, text) in files {
        options.definition(name, text);
    }
    open_with(folder, options)
}

/// The value of a setting whose SHOW has one number.
pub fn setting(db: &Database, name: &str) -> i64 {
    whole(&shown(db, &format!("SHOW {name}"))[0], "limit")
}

/// The store at `folder` opened with one definition file of this text.
pub fn with_file(folder: &std::path::Path, text: &str) -> contextdb::Result<Database> {
    defined(folder, &[("settings.sql", text)])
}

/// The reason why this text is refused as a definition of the store at `folder`.
pub fn refusal_of_file(folder: &std::path::Path, text: &str) -> String {
    with_file(folder, text).err().expect("refused").to_string()
}

pub const TABLE_AND_SETTINGS: &str = "CREATE TABLE t (id INTEGER PRIMARY KEY);\n\
                                  SET CASCADE_DEPTH_LIMIT 5;\nSET DISK_LIMIT 1G;";

/// A closed store with four million bytes of text to index, whose disk limit leaves an index no
/// room, and that limit.
pub fn full_store(name: &str) -> (std::path::PathBuf, u64) {
    let path = folder(name);
    let db = open(&path);
    run(&db, "CREATE TABLE t (id INTEGER PRIMARY KEY, body TEXT)");
    for n in 0..40 {
        let rows = (n * 500..(n + 1) * 500).map(|id| format!("({id}, '{}')", letters(id, 200)));
        let rows: Vec<_> = rows.collect();
        run(&db, &format!("INSERT INTO t VALUES {}", rows.join(", ")));
    }
    let limit = data_file(&path) + (1 << 20);
    db.set_disk_limit(DiskLimit::Bytes(limit)).unwrap();
    close(db);
    (path, limit)
}

pub const INDEX: &str = "CREATE INDEX by_body ON t (body);";
