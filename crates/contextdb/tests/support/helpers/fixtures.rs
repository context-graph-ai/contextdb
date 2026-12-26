// ---- the table most tests use ----

/// Row `n` of this table is `(n, "row-000000n", n % 10)`: see [`row`].
pub const TABLE: &str =
    "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT NOT NULL, tag INTEGER NOT NULL)";

/// The index that every check of the table also reads through.
pub const INDEX: &str = "CREATE INDEX t_tag ON t (tag)";

/// Every column of the table, in key order.
pub const SCAN: &str = "SELECT id, name, tag FROM t ORDER BY id";

/// Declares the table and its index.
pub fn declare(db: &Database) {
    run(db, TABLE);
    run(db, INDEX);
}

/// [`declare`] keeping no old versions (a table that declares no history keeps them); a synced
/// `CURRENT ONLY` table keeps the latest write.
pub fn declare_current_only(db: &Database) {
    let current_only = format!("{TABLE} HISTORY CURRENT ONLY SYNC CONFLICT KEEP LATEST");
    run(db, &current_only);
    run(db, INDEX);
}

/// The threads of this process, as Linux lists them; 0 on a system that has no such list.
pub fn threads() -> usize {
    std::fs::read_dir("/proc/self/task").map_or(0, |tasks| tasks.count())
}

/// The other threads of this process at rest. Two consecutive snapshots must
/// show the same sleeping tasks with no intervening context switches.
#[cfg(target_os = "linux")]
pub fn all_others_wait() -> BTreeSet<std::ffi::OsString> {
    let me = std::fs::read_link("/proc/thread-self").unwrap();
    let me = me.file_name().unwrap().to_owned();
    let look = || {
        let mut others = Vec::new();
        for task in std::fs::read_dir("/proc/self/task").unwrap() {
            let task = task.unwrap();
            if task.file_name() == me {
                continue;
            }
            // A thread that ended since the folder was listed: look again.
            let status = std::fs::read_to_string(task.path().join("status")).ok()?;
            status.lines().find(|l| l.starts_with("State:\tS"))?;
            let ran = status.lines().filter(|line| line.contains("ctxt_switches"));
            let ran: Vec<_> = ran.map(str::to_owned).collect();
            others.push((task.file_name(), ran));
        }
        Some(others)
    };
    let mut before = None;
    loop {
        let now = look();
        if now == before
            && let Some(tasks) = now
        {
            return tasks.into_iter().map(|(id, _)| id).collect();
        }
        before = now;
        std::thread::yield_now();
    }
}

/// Row number `n`, as it is stored and as it must come back.
pub fn row(n: i64) -> Vec<Value> {
    vec![
        Value::Int64(n),
        Value::Text(format!("row-{n:07}")),
        Value::Int64(n % 10),
    ]
}

/// Inserts the rows with these numbers, one statement each: on a `Database` that is one commit
/// per row, on a `Transaction` they commit together.
pub fn insert(on: &impl Run, numbers: impl IntoIterator<Item = i64>) {
    for n in numbers {
        let [id, name, tag] = <[Value; 3]>::try_from(row(n)).expect("a row has three columns");
        let values = params! { "id" => id, "name" => name, "tag" => tag };
        if let Err(error) = on.run(
            "INSERT INTO t (id, name, tag) VALUES ($id, $name, $tag)",
            &values,
        ) {
            panic!("inserting row {n} was refused: {error:?}");
        }
    }
}

/// Inserts the rows with these numbers in one transaction and commits it.
pub fn insert_together(db: &Database, numbers: impl IntoIterator<Item = i64>) {
    let tx = db.transaction().expect("begin");
    insert(&tx, numbers);
    tx.commit().expect("commit");
}

/// Opens a store with the standard table and its rows loaded in one transaction.
pub fn open_with_rows(folder: &Path, numbers: impl IntoIterator<Item = i64>) -> Database {
    let db = open(folder);
    declare(&db);
    insert_together(&db, numbers);
    db
}

/// Asserts that the table holds exactly the rows with these numbers, each one whole, and that
/// the kept count and the index say the same as the rows.
pub fn assert_rows_are(on: &impl Run, numbers: RangeInclusive<i64>) {
    let wanted: Vec<Vec<Value>> = numbers.clone().map(row).collect();
    assert_same_rows(&rows(on, SCAN), &wanted, "the rows of t");
    assert_eq!(
        int(on, "SELECT COUNT(*) FROM t"),
        wanted.len() as i64,
        "the kept count of t"
    );
    for tag in 0..10 {
        let ids: Vec<Vec<Value>> = numbers
            .clone()
            .filter(|n| n % 10 == tag)
            .map(|n| vec![Value::Int64(n)])
            .collect();
        let found = rows(
            on,
            &format!("SELECT id FROM t WHERE tag = {tag} ORDER BY id"),
        );
        assert_same_rows(
            &found,
            &ids,
            &format!("the rows the index gives for tag {tag}"),
        );
    }
}

/// Asserts that two lists of rows are the same. A failure shows how many rows each has and the
/// first place they differ, not two whole tables.
pub fn assert_same_rows<F, W>(found: &[F], wanted: &[W], what: &str)
where
    F: PartialEq<W> + fmt::Debug,
    W: fmt::Debug,
{
    let shared = found.len().min(wanted.len());
    let differs = found
        .iter()
        .zip(wanted)
        .position(|(found, wanted)| found != wanted)
        .unwrap_or(shared);
    assert!(
        found.len() == wanted.len() && differs == shared,
        "{what}: {} rows found, {} wanted; at position {differs} found {:?}, wanted {:?}",
        found.len(),
        wanted.len(),
        found.get(differs),
        wanted.get(differs)
    );
}

// ---- fixed numbers, vectors and text ----

/// A generator of fixed numbers: a xorshift seeded with one number, usually a row's. The same
/// seed gives the same numbers on every machine and every run, and neighbouring seeds give
/// numbers that have nothing to do with each other.
pub struct Fixed(u64);

impl Fixed {
    pub fn seeded(seed: i64) -> Fixed {
        // Spread the seed over all 64 bits, and never start at zero, where a xorshift stays.
        let spread = (seed as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xD6E8_FEB8_6659_FD93;
        let mut fixed = Fixed(if spread == 0 {
            0x2545_F491_4F6C_DD1D
        } else {
            spread
        });
        for _ in 0..8 {
            fixed.draw();
        }
        fixed
    }

    /// The next 64 bits.
    pub fn draw(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    /// The next number below `bound`.
    pub fn below(&mut self, bound: u64) -> u64 {
        (self.draw() >> 11) % bound
    }

    /// The next number from -1 up to, not including, 1: one of 2^24 evenly spaced values.
    pub fn unit(&mut self) -> f32 {
        (self.draw() >> 40) as f32 / (1_u64 << 23) as f32 - 1.0
    }
}

/// The vector of row `n` in a column of this dimension. It is scattered, not a smooth function
/// of `n`: a few rows lie near any vector a test searches with and most lie far from it.
pub fn vector(n: i64, dimension: usize) -> Vec<f32> {
    let mut fixed = Fixed::seeded(n);
    (0..dimension).map(|_| fixed.unit()).collect()
}

/// `len` lower-case letters, fixed by `seed`.
pub fn letters(seed: i64, len: usize) -> String {
    let mut fixed = Fixed::seeded(seed);
    (0..len)
        .map(|_| char::from(b'a' + fixed.below(26) as u8))
        .collect()
}

// ---- large text and JSON ----

/// What a large text value is made of. The store keeps a text of more than 1,015 bytes beside
/// its row, compressed when that saves an eighth of it; each kind says which way that goes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// One sentence of 60 bytes, repeated: shrinks to a small part of its size.
    Repeating,
    /// Words drawn from a list of 64, a space between: shrinks to about half.
    Words,
    /// Bytes drawn one by one from the 94 printable ASCII characters: does not shrink.
    Scattered,
    /// Scattered for the first fifteen sixteenths, then one letter: shrinks by a sixteenth,
    /// which is less than an eighth.
    MostlyScattered,
    /// Scattered for the first half, then one letter: shrinks by about half.
    HalfScattered,
    /// One sentence of two-, three- and four-byte characters, repeated: shrinks.
    Wide,
}

impl Kind {
    pub const ALL: [Kind; 6] = [
        Kind::Repeating,
        Kind::Words,
        Kind::Scattered,
        Kind::MostlyScattered,
        Kind::HalfScattered,
        Kind::Wide,
    ];

    /// The kind `steps` places further on in [`Kind::ALL`], going round at its end. One step
    /// turns `Words`, which shrinks by an eighth, into `Scattered`, which does not, and
    /// `MostlyScattered`, which does not, into `HalfScattered`, which does.
    pub fn after(self, steps: usize) -> Kind {
        let at = Kind::ALL
            .iter()
            .position(|kind| *kind == self)
            .expect("every kind is in the list");
        Kind::ALL[(at + steps) % Kind::ALL.len()]
    }
}

/// The sentence of [`Kind::Repeating`]: 60 bytes.
const SENTENCE: &str = "A store keeps what it is given and hands it back as it was. ";

/// The sentence of [`Kind::Wide`]: characters of one, two, three and four bytes.
const WIDE_SENTENCE: &str = "Grüße aus Zürich für José: 東京の夜は静かで、川は海へ流れる。 🚀🌊✨ ";

/// The words of [`Kind::Words`].
const WORDS: [&str; 64] = [
    "about", "after", "again", "always", "answer", "before", "between", "block", "bytes", "cache",
    "change", "close", "column", "commit", "count", "data", "every", "file", "first", "folder",
    "found", "given", "holds", "index", "into", "keeps", "large", "later", "length", "limit",
    "memory", "moment", "never", "number", "once", "open", "order", "other", "page", "place",
    "read", "reader", "record", "row", "same", "search", "second", "size", "slice", "small",
    "stays", "store", "table", "takes", "text", "then", "there", "three", "under", "value",
    "vector", "where", "while", "writer",
];

/// One of the 94 printable ASCII characters from `!` to `~`.
fn scattered(fixed: &mut Fixed) -> u8 {
    b'!' + fixed.below(94) as u8
}

/// Exactly `len` bytes of text of this kind, fixed by `id`: the same on every machine and
/// every run, and different for different ids.
pub fn large_text(kind: Kind, id: i64, len: usize) -> String {
    let mut fixed = Fixed::seeded(id);
    let mut text = String::with_capacity(len);
    match kind {
        Kind::Repeating => {
            // The sentence over and over, begun at a place that depends on the id.
            let from = id.rem_euclid(SENTENCE.len() as i64) as usize;
            text.extend(SENTENCE.chars().cycle().skip(from).take(len));
        }
        Kind::Words => {
            while text.len() < len {
                text.push_str(WORDS[fixed.below(64) as usize]);
                text.push(' ');
            }
            // Every word is ASCII, so any byte is a place to cut.
            text.truncate(len);
        }
        Kind::Scattered | Kind::MostlyScattered | Kind::HalfScattered => {
            let drawn = match kind {
                Kind::Scattered => len,
                Kind::MostlyScattered => len - len / 16,
                _ => len / 2,
            };
            text.extend((0..drawn).map(|_| char::from(scattered(&mut fixed))));
            text.extend(std::iter::repeat_n('e', len - drawn));
        }
        Kind::Wide => {
            let from = id.rem_euclid(WIDE_SENTENCE.chars().count() as i64) as usize;
            for character in WIDE_SENTENCE.chars().cycle().skip(from) {
                // Cut at a character: one that would pass the size is left out.
                if text.len() + character.len_utf8() > len {
                    break;
                }
                text.push(character);
            }
            text.extend(std::iter::repeat_n('x', len - text.len()));
        }
    }
    assert_eq!(text.len(), len, "a {kind:?} text for row {id}");
    text
}

/// A JSON value that `serde_json::to_vec` writes in exactly `len` bytes, fixed by `id`; `len`
/// is at least 64. One that `shrinks` is an object holding an array of small objects with the
/// same three keys, and compresses to a small part of its size; one that does not is an
/// object holding one string of scattered text.
pub fn large_json(shrinks: bool, id: i64, len: usize) -> contextdb::serde_json::Value {
    use contextdb::serde_json::{Value as Json, json, to_vec};
    let json = if shrinks {
        // `{"items":[],"pad":""}` is 21 bytes; every item adds its own bytes and, after the
        // first, a comma. Items are added while they fit and `pad` takes up the rest.
        let (mut items, mut size) = (Vec::new(), 21);
        for number in id.. {
            let item = json!({ "id": number, "kind": "note", "ok": true });
            let bytes = to_vec(&item).expect("JSON writes as text").len() + 1;
            let bytes = bytes - usize::from(items.is_empty());
            if size + bytes > len {
                break;
            }
            size += bytes;
            items.push(item);
        }
        json!({ "items": items, "pad": "x".repeat(len - size) })
    } else {
        // `{"text":""}` is 11 bytes. A quote or a backslash is written as two bytes; where
        // only one byte is left, an `x` takes it.
        let mut fixed = Fixed::seeded(id);
        let (mut text, mut size) = (String::new(), 11);
        while size < len {
            let character = char::from(scattered(&mut fixed));
            let bytes = if matches!(character, '"' | '\\') {
                2
            } else {
                1
            };
            if size + bytes > len {
                text.push('x');
                size += 1;
            } else {
                text.push(character);
                size += bytes;
            }
        }
        json!({ "text": Json::String(text) })
    };
    let written = to_vec(&json).expect("JSON writes as text").len();
    assert_eq!(written, len, "the JSON value for row {id}");
    json
}

/// Asserts that the bytes read back are the bytes put in. A failure says what was compared,
/// the two lengths and the first place they differ, and never prints the bytes.
pub fn assert_same_bytes(found: &[u8], wanted: &[u8], what: &str) {
    if found == wanted {
        return;
    }
    let shared = found.len().min(wanted.len());
    let differs = found
        .iter()
        .zip(wanted)
        .position(|(found, wanted)| found != wanted)
        .unwrap_or(shared);
    panic!(
        "{what}: {} bytes found, {} wanted; they first differ at byte {differs}",
        found.len(),
        wanted.len()
    );
}

/// The name of what a value is, for a failure that must not print the value.
fn type_of(value: &Value) -> &'static str {
    match value {
        Value::Null => "NULL",
        Value::Bool(_) => "a BOOLEAN",
        Value::Int64(_) => "an INTEGER",
        Value::Float64(_) => "a REAL",
        Value::Text(_) => "a TEXT",
        Value::Uuid(_) => "a UUID",
        Value::Timestamp(_) => "a TIMESTAMP",
        Value::Json(_) => "a JSON value",
        Value::Vector(_) => "a VECTOR",
        Value::TxId(_) => "a transaction id",
    }
}

/// Asserts that a value read back is a `Value::Text` of exactly these bytes.
pub fn assert_text_is(found: &Value, wanted: &str, what: &str) {
    match found {
        Value::Text(found) => assert_same_bytes(found.as_bytes(), wanted.as_bytes(), what),
        other => panic!("{what}: read back as {}, not as a TEXT", type_of(other)),
    }
}

/// Asserts that a value read back is a `Value::Json` equal to this one, and that it is written
/// in exactly the bytes this one is written in.
pub fn assert_json_is(found: &Value, wanted: &contextdb::serde_json::Value, what: &str) {
    use contextdb::serde_json::to_vec;
    match found {
        Value::Json(found) => {
            let (found_bytes, wanted_bytes) = (to_vec(found), to_vec(wanted));
            assert_same_bytes(
                &found_bytes.expect("JSON writes as text"),
                &wanted_bytes.expect("JSON writes as text"),
                what,
            );
            assert!(found == wanted, "{what}: a JSON value that is not equal");
        }
        other => panic!("{what}: read back as {}, not as JSON", type_of(other)),
    }
}
