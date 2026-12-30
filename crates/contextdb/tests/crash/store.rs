//! Kills, failed writes and damaged files for the subject of `behaviour/store.rs`.

use crate::support;
use contextdb::{DatabaseOpenOptions, Error, Value, params};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use support::{Run, int};

/// A store's creation is all or nothing: a power cut anywhere in it leaves the folder as it was
/// before, with no store or with the old one whole. Each folder here is built as such a cut
/// leaves it: the new store's file `data.creating`, empty, written in part, or written whole
/// but not yet named `data`, in a folder a writer had taken; or written whole beside an
/// established store whose replacement was cut. Where there was no store, a read session and a
/// writer that may not create (or that is told to replace a store) are told the store is
/// missing, never that it is damaged and never an I/O error, and a writer that may create makes
/// a new, empty store that works. Where there was one, every open finds the old store's rows
/// whole, and a writer told to make a fresh store makes it. A writer's open leaves no
/// `data.creating` behind.
#[test]
fn a_creation_cut_anywhere_leaves_no_store_or_the_old_one_whole() {
    use contextdb::{Create, ReadSession};
    let around = support::folder("creation-cut");
    // The file of a store with rows 7 to 9: what a creation that got that far wrote.
    let db = support::open(&around.join("other"));
    support::declare(&db);
    support::insert(&db, 7..=9);
    support::close(db);
    let whole = std::fs::read(around.join("other/data")).unwrap();
    let leftovers: [(&str, &[u8], bool); 4] = [
        ("an empty data.creating", &[], false),
        (
            "a data.creating written in part",
            &whole[..whole.len() / 2],
            false,
        ),
        ("a data.creating written whole", &whole, false),
        ("a replacement cut beside the old store", &whole, true),
    ];
    let creates = [
        ("a writer that may not create", Some(Create::Never)),
        ("a writer that may create", Some(Create::IfMissing)),
        ("a writer told to make a fresh store", Some(Create::Fresh)),
        ("a read session", None),
    ];
    for (n, (case, leftover, replace)) in leftovers.into_iter().enumerate() {
        for (m, (who, create)) in creates.into_iter().enumerate() {
            // The folder a writer had taken, holding rows 1 to 3 when the store was there before.
            let folder = around.join(format!("cut-{n}-{m}"));
            let db = support::open(&folder);
            if replace {
                support::declare(&db);
                support::insert(&db, 1..=3);
            }
            support::close(db);
            if !replace {
                std::fs::remove_file(folder.join("data")).unwrap();
            }
            std::fs::write(folder.join("data.creating"), leftover).unwrap();
            let what = format!("{case}, {who}");
            let fresh = create == Some(Create::Fresh) || !replace;
            let Some(create) = create else {
                let session =
                    ReadSession::open_with_options(&folder, support::reader_options(None));
                match (replace, session) {
                    (true, Ok(session)) => support::assert_rows_are(&session, 1..=3),
                    (false, Err(Error::StoreMissing { path })) => assert_eq!(path, folder),
                    (_, other) => panic!(
                        "{what}: a session is served the old store, or told there is none; it got \
                         {:?}",
                        other.err()
                    ),
                }
                continue;
            };
            let mut options = DatabaseOpenOptions::default();
            options.create = create;
            let db = match (support::open_with(&folder, options), create, replace) {
                (Err(Error::StoreMissing { path }), Create::Never | Create::Fresh, false) => {
                    assert_eq!(path, folder, "{what}: the refusal names the store");
                    continue;
                }
                (Ok(_), Create::Never | Create::Fresh, false) => {
                    panic!("{what}: a store opened where its creation never finished");
                }
                (Ok(db), _, _) => db,
                (Err(error), _, _) => panic!("{what}: the open was refused: {error:?}"),
            };
            assert_eq!(db.created().unwrap(), fresh);
            assert!(
                !support::listing(&folder).contains(&"data.creating".to_owned()),
                "{what}: the writer's open removed what the cut creation left"
            );
            if fresh {
                assert!(
                    support::names(&db).is_empty(),
                    "{what}: the new store is empty, nothing of the cut creation in it"
                );
                support::declare(&db);
                support::insert(&db, 1..=3);
            }
            support::assert_rows_are(&db, 1..=3);
            let on_disk = support::rows(&db, "SHOW DISK_LIMIT")[0][3].clone();
            let data = Value::Int64(support::data_file(&folder) as i64);
            assert_eq!(
                on_disk, data,
                "{what}: room counts the data the open ended with"
            );
            support::assert_rows_are(&support::reopen(db, &folder), 1..=3);
        }
    }
}

#[test]
fn a_damaged_index_that_retain_keeps_is_told_with_its_table() {
    let folder = support::folder("retain-index-damaged");
    let db = support::open(&folder);
    db.run_all(&[
        "CREATE TABLE logs (id INTEGER PRIMARY KEY) RETAIN 7 DAYS",
        "INSERT INTO logs VALUES (1), (2)",
    ]);
    support::close(db);
    let mut lost = false;
    support::raw::change_records(&folder, "index", |_| std::mem::replace(&mut lost, true));
    match support::open(&folder).verify() {
        Err(Error::StoreCorrupted { reason, .. }) => assert_eq!(
            reason.to_string(),
            "the index that RETAIN keeps for logs disagrees with its rows"
        ),
        other => panic!("two rows and one entry: {other:?}"),
    }
}

/// Who is told of a failed close: a holder that is not the last closes nothing
/// and succeeds; the last holder's close returns the drive's failure, else success; and the file
/// is closed whatever failed before it.
#[test]
fn the_last_close_returns_the_first_failure_and_closes_the_file() {
    for fails in ["", "sync", "close"] {
        let folder = support::folder(&format!("last-close-{fails}"));
        let armed = Arc::new(AtomicBool::new(false));
        let closed = Arc::new(AtomicBool::new(false));
        let (refusing, seen) = (armed.clone(), closed.clone());
        let refused = format!("the drive refused the {fails}");
        let mut options = DatabaseOpenOptions::default();
        options.storage = Some(support::failing_storage(move |call| {
            let call = match call {
                support::Call::Sync => "sync",
                support::Call::Close => {
                    seen.store(true, SeqCst);
                    "close"
                }
                _ => "",
            };
            match refusing.load(SeqCst) && !call.is_empty() && call == fails {
                true => Err(std::io::Error::other(refused.clone())),
                false => Ok(()),
            }
        }));
        let db = support::open_with(&folder, options).unwrap();
        support::declare(&db);
        support::insert(&db, 1..=3);
        let last = db.scoped_with_constraints(None, None, None);
        armed.store(true, SeqCst);
        let Err(contextdb::CloseError::StillHeld(db)) = db.close() else {
            panic!("a close while another clone is open closes nothing");
        };
        assert_eq!(
            int(&db, "SELECT COUNT(*) FROM t"),
            3,
            "a close refused as still held gives back a handle that answers"
        );
        drop(db);
        assert_eq!(
            int(&last, "SELECT COUNT(*) FROM t"),
            3,
            "the store answers the last holder"
        );
        let result = last.close().map_err(contextdb::CloseError::into_error);
        match fails {
            "" => assert!(result.is_ok(), "a sound close succeeds: {result:?}"),
            _ => assert!(
                matches!(&result, Err(Error::StoreIo { reason, .. }) if reason.contains(fails)),
                "the drive's failure is what the last close returns: {result:?}"
            ),
        }
        assert!(
            closed.load(SeqCst),
            "{fails}: the file is closed in any case"
        );
    }
    // A transaction that is never ended keeps the store open: the close is refused for as long
    // as it is counted, and every refusal gives back a handle that answers.
    let mut db = support::open(&support::folder("last-close-forgotten"));
    support::declare(&db);
    support::insert(&db, 1..=3);
    std::mem::forget(db.transaction().expect("begin"));
    for attempt in 1..=2 {
        let Err(contextdb::CloseError::StillHeld(back)) = db.close() else {
            panic!("close {attempt} tore the store down under a transaction that is still open");
        };
        assert_eq!(
            int(&back, "SELECT COUNT(*) FROM t"),
            3,
            "close {attempt}: the handle a refused close gives back answers"
        );
        db = back;
    }
}

/// An open that dropped a damaged newest commit and then fails (here, for a definition it refuses)
/// still tells the user: its error is `OpenedPastDamage`, naming the store and the cause. Without
/// that the failed open would end the handle and the next open would stay silent.
#[test]
fn an_open_that_fails_after_dropping_a_damaged_commit_says_so_and_names_the_cause() {
    let folder = support::folder("failed-open-past-damage");
    let live = support::open(&folder.join("live"));
    support::declare(&live);
    support::insert(&live, 1..=5);
    let store = folder.join("store");
    support::damage::left_damaged(&folder.join("live"), &store);
    support::close(live);

    let mut options = DatabaseOpenOptions::default();
    options.definition("broken.sql", "CREATE ROUTE lost EVENT nothing TO nowhere;");
    match support::open_with(&store, options) {
        Err(Error::OpenedPastDamage { path, error }) => {
            assert!(
                path.ends_with("store"),
                "the error names the store: {path:?}"
            );
            assert!(
                matches!(&*error, Error::DefinitionLineRefused { definition, line: 1, error }
                    if definition == "broken.sql" && matches!(**error, Error::DeclarationNotFound { .. })),
                "the error carries the cause of the failed open: {error:?}"
            );
        }
        other => panic!("a failed open past a damaged commit got {:?}", other.err()),
    }
}

/// A growth happens whole or leaves nothing. A lengthening that fails part way
/// through writing zeros is cut back to the file's old length, and the store stays usable; when
/// the cut-back fails too, the length is not known and the handle refuses every later call,
/// a full disk included, which is then not told as one to try again.
#[test]
fn a_growth_that_fails_part_way_is_cut_back_or_fails_the_handle() {
    for case in [
        "cut back",
        "cut-back fails",
        "disk full",
        "disk full, cut-back fails",
    ] {
        let cut_back_fails = case.ends_with("cut-back fails");
        let folder = support::folder(&format!("growth-part-way-{}", case.replace(' ', "-")));
        let (armed, file) = (Arc::new(AtomicBool::new(false)), folder.join("data"));
        let growing = armed.clone();
        let mut options = DatabaseOpenOptions::default();
        options.storage = Some(support::failing_storage(move |call| match call {
            support::Call::Resize(len) if growing.load(SeqCst) => {
                let now = std::fs::metadata(&file)?.len();
                if len > now {
                    let zeros = std::fs::OpenOptions::new().write(true).open(&file)?;
                    zeros.set_len(now + (len - now) / 2)?; // the zeros reach half way
                    Err(match case.starts_with("disk full") {
                        true => std::io::ErrorKind::StorageFull.into(),
                        false => std::io::Error::other("the drive gave out writing zeros"),
                    })
                } else if cut_back_fails {
                    Err(std::io::Error::other("the drive refused the cut-back"))
                } else {
                    Ok(())
                }
            }
            _ => Ok(()),
        }));
        let db = support::open_with(&folder, options).unwrap();
        support::declare(&db);
        support::insert(&db, 1..=1);
        let before = support::data_file(&folder);
        let session = db.read_session(contextdb::ReadLimits::default()).unwrap();
        armed.store(true, SeqCst);
        let body = params! {"body" => support::letters(2, 8 << 20)};
        let grown = db.execute("INSERT INTO t VALUES(2,$body,0)", &body);
        armed.store(false, SeqCst);
        assert!(grown.is_err(), "the growth was refused");
        if case == "disk full" {
            let said = "a full disk is told as one";
            assert!(
                matches!(grown, Err(Error::DiskFull { .. })),
                "{said}: {grown:?}"
            );
        }
        if cut_back_fails {
            assert!(!matches!(grown, Err(Error::DiskFull { .. })), "{grown:?}");
            let later = (
                db.execute("SELECT 1", &params! {}).is_err(),
                db.table_names().is_err(),
                session.execute("SELECT 1", &params! {}).is_err(),
            );
            let said = "a failed cut-back fails the handle and a read session opened before it";
            assert_eq!(later, (true, true, true), "{said}");
        } else {
            let after = support::data_file(&folder);
            assert_eq!(after, before, "a refused growth leaves the length");
            support::insert(&db, 3..=3);
            let rows = int(&db, "SELECT COUNT(*) FROM t");
            assert_eq!(rows, 2, "the store stays usable");
        }
        drop(db);
    }
}

/// A format line damaged on disk is damage: a writer and a reader each refuse the store as
/// corrupt, naming the bytes the lines hold, never as a store no release made or one a later
/// release marked, and change nothing. While the other line is sound, that line decides.
#[test]
fn a_damaged_format_line_is_refused_as_damage_unless_the_other_line_is_sound() {
    let around = support::folder("format-damage");
    let sound = support::format_line(1, env!("CARGO_PKG_VERSION"));
    let mut flipped = sound.clone();
    flipped[0] ^= 0xff;
    let rows: [(&str, [&[u8]; 2], bool); 3] = [
        ("flipped", [&flipped[..], &[0; 128]], false),
        ("overwritten", [&[0xa5; 128], &[0x5a; 128]], false),
        ("flipped-beside-sound", [&flipped[..], &sound[..]], true),
    ];
    for (name, [line_0, line_1], opens) in rows {
        let folder = around.join(name);
        let db = support::open(&folder);
        support::declare(&db);
        support::insert(&db, 1..=3);
        support::close(db);
        support::write_format_line(&folder, 0, line_0);
        support::write_format_line(&folder, 1, line_1);
        let data = std::fs::read(folder.join("data")).unwrap();
        if opens {
            let said = format!("{name}: the sound line names this format, so the store opens");
            let db = support::open_with(&folder, DatabaseOpenOptions::default()).expect(&said);
            assert_eq!(int(&db, "SELECT COUNT(*) FROM t"), 3, "{said}");
            support::close(db);
            let reader = contextdb::ReadSession::open(&folder, Default::default()).expect(&said);
            assert_eq!(int(&reader, "SELECT COUNT(*) FROM t"), 3, "{said}");
            continue;
        }
        let writer = support::open_with(&folder, DatabaseOpenOptions::default()).err();
        let reader = contextdb::ReadSession::open(&folder, Default::default()).err();
        for error in [writer, reader] {
            let error = error.unwrap_or_else(|| panic!("{name}: a damaged store is refused"));
            let text = error.to_string();
            assert!(
                matches!(error, Error::StoreCorrupted { .. })
                    && text.contains("bytes 3840 to 4095"),
                "{name}: damage naming the lines' bytes, not a format refusal: {error:?}"
            );
        }
        let after = std::fs::read(folder.join("data")).unwrap();
        assert!(after == data, "{name}: data is left as it was");
    }
}

#[test]
fn an_open_refused_while_saving_the_disk_limit_reports_the_dropped_commit() {
    let folder = support::folder("disk-limit-past-damage");
    let live = support::open(&folder.join("live"));
    support::declare(&live);
    support::insert(&live, 1..=5);
    let store = folder.join("store");
    support::damage::left_damaged(&folder.join("live"), &store);
    support::close(live);
    let options = support::failing_limit_save(contextdb::DiskLimit::from_mib(32));
    let refused = support::open_with(&store, options)
        .err()
        .expect("saving the limit is refused");
    let Error::OpenedPastDamage { path, error } = refused else {
        panic!("lost the report of the dropped commit: {refused:?}");
    };
    assert_eq!(path, store);
    assert!(
        matches!(&*error, Error::StoreIo { reason, .. } if reason.contains("limit refused")),
        "{error:?}"
    );
}
