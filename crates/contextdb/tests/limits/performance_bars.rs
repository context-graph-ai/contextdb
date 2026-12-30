//! Eight seasons of a fixed clock, and a small reader's search, through the consumer's real
//! declarations: the store and the memory stay level.
use crate::support;
use crate::support::performance_bars::*;
use contextdb::params;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering::SeqCst},
};
use support::Run;

#[test]
fn a_season_stays_level() {
    const LIVE: i64 = 1000;
    let folder = support::folder("consumer-season");
    let clock = Arc::new(AtomicU64::new(100));
    let options = support::clock_options(Arc::new(support::At(clock.clone())));
    let db = support::open_with(&folder, options).unwrap();
    consumer(&db);
    // The promise is the size at rest after each turnover, not the interval: MIN_INTERVAL 0 lets
    // a pass start in this short run.
    db.run_all(&[
        "SET STORAGE_COMPACTION MIN_INTERVAL 0 SECONDS",
        "ALTER TABLE event_search_passages SET RETAIN 10 SECONDS",
        "ALTER TABLE event_search_passages ALTER COLUMN vector_text SET INDEXING_THRESHOLD 1000",
        "CREATE TABLE twelve(id INTEGER PRIMARY KEY, host TEXT NOT NULL, path TEXT NOT NULL, kind TEXT NOT NULL, seq INTEGER NOT NULL, at INTEGER NOT NULL, note TEXT NOT NULL) RETAIN 10 SECONDS",
    ]);
    let indexes = "host;path;kind;host,path;host,kind;path,kind;kind,host;host,path,kind;path,host;kind,path;host,kind,path;path,host,kind";
    for (i, columns) in indexes.split(';').enumerate() {
        support::run(
            &db,
            &format!("CREATE INDEX twelve_{i} ON twelve({columns})"),
        );
    }
    let firsts = [
        "SELECT MIN(passage_ordinal) FROM event_search_passages",
        "SELECT MIN(id) FROM twelve",
    ];
    let find = "SELECT id FROM event_search_passages ORDER BY vector_text <=> $q USE VECTOR INDEXED LIMIT 10";
    let q = params! {"q"=>support::vector(17,768)};
    // Each statement form runs once before the first measure, so the capped statement record
    // gains no line later (+960 bytes of peak from the second turnover on, without this).
    let counts = ["event_search_passages", "twelve"].map(|t| format!("SELECT COUNT(*) FROM {t}"));
    for sql in counts.iter().map(String::as_str).chain(firsts) {
        support::run(&db, sql);
    }
    db.execute(find, &q).unwrap();
    let mut states = Vec::new();
    for cycle in 1..=8 {
        clock.store(100 + cycle * 10, SeqCst);
        let tx = db.transaction().unwrap();
        let (mut peak, mut input) = (0, 220_u64); // The three parent rows, including defaults.
        for offset in 0..LIVE {
            let n = (offset * 37) % LIVE;
            let id = cycle as i64 * LIVE + n;
            peak = peak.max(passage(&tx, id).peak_bytes().unwrap());
            let host = format!("host-{}.build.cluster.example.internal.corp", n % 7);
            let path = format!("/srv/data/projects/{}/releases/{}", n % 13, n % 101);
            let kind = ["created", "changed", "removed", "moved", "read"][n as usize % 5];
            input += 3681 + (24 + host.len() + path.len() + kind.len() + 800) as u64;
            let row = tx.execute("INSERT INTO twelve VALUES($id,$host,$path,$kind,$seq,$at,$note)", &params!{"id"=>id,"host"=>host,"path"=>path,"kind"=>kind,"seq"=>n*3,"at"=>1_700_000_000+n*61,"note"=>support::letters(n,800)}).unwrap();
            peak = peak.max(row.peak_bytes().unwrap());
        }
        tx.commit().unwrap();
        support::maintenance(&db);
        for sql in &counts {
            assert_eq!(support::int(&db, sql), LIVE);
        }
        let firsts = firsts.map(|sql| support::int(&db, sql));
        assert_eq!(firsts, [cycle as i64 * LIVE; 2], "old rows remain due");
        let result = db.execute(find, &q).unwrap();
        states.push((
            support::data_file(&folder),
            peak.max(result.peak_bytes().unwrap()),
            result.distance_evaluations(),
            input,
        ));
    }
    println!("churn-size {} bytes", support::data_file(&folder));
    // The eighth turnover against the store as first filled and drained.
    let (old, state) = (states[0], states[7]);
    let growth = state.0.abs_diff(old.0);
    // Size, compaction step, file drift, statement peak and fixed-find drift, in that order.
    let checks = [
        states.iter().all(|s| s.0 <= 2 * s.3),
        growth <= 1 << 20,
        growth * 10 <= old.0,
        state.1 == old.1,
        state.2.abs_diff(old.2) * 10 <= old.2,
    ];
    assert_eq!(
        checks, [true; 5],
        "season (file, statement peak, compared, input): {states:?}"
    );
    support::close(db);
}

#[test]
fn a_reader_under_16_mib_answers_a_find_on_ten_thousand_passages() {
    let folder = support::folder("reader-10000-passages");
    let db = support::open(&folder);
    consumer(&db);
    let tx = db.transaction().unwrap();
    (1..=10_000).for_each(|id| _ = passage(&tx, id));
    tx.commit().unwrap();
    support::close(db);
    let reader = support::open_reader(&folder, Some(16 << 20));
    let near = |n: usize| vec!["0.5"; n].join(",");
    let (c, g) = (support::context(1), support::context(2));
    let find = format!(
        "SELECT id FROM event_search_passages WHERE context_id = '{c}' AND generation_id = '{g}' ORDER BY vector_text <=> '[{}]' LIMIT 5",
        near(768)
    );
    assert_eq!(
        support::rows(&reader, &find).len(),
        5,
        "the find under 16 MiB"
    );
    // The same reader reads the evidence table's other vector column, and nothing refuses it.
    let sight = format!(
        "SELECT id FROM evidence ORDER BY vector_vision <=> '[{}]' LIMIT 5",
        near(512)
    );
    assert!(support::rows(&reader, &sight).is_empty());
}
