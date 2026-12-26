// ---- the answer a similarity search is held to ----

/// The cosine distance between a stored vector and the vector of a search, worked out the one
/// way the engine is to work it out: each number widened to 64 bits, the dot product and the
/// two squared lengths summed in the order of the numbers, `1 - dot / (sqrt(aa) * sqrt(bb))`,
/// and 1 when either vector is all zeros.
pub fn distance(stored: &[f32], query: &[f32]) -> f64 {
    let (mut dot, mut aa, mut bb) = (0.0_f64, 0.0_f64, 0.0_f64);
    for (x, y) in stored.iter().zip(query) {
        let (x, y) = (f64::from(*x), f64::from(*y));
        dot += x * y;
        aa += x * x;
        bb += y * y;
    }
    if aa == 0.0 || bb == 0.0 {
        1.0
    } else {
        1.0 - dot / (aa.sqrt() * bb.sqrt())
    }
}

/// One row of a search's answer: its primary key and its distance. Two are equal when the keys
/// are equal and the distances are the same to the bit.
#[derive(Clone)]
pub struct Near {
    pub key: Value,
    pub distance: f64,
}

impl PartialEq for Near {
    fn eq(&self, other: &Near) -> bool {
        self.key == other.key && self.distance.to_bits() == other.distance.to_bits()
    }
}

impl fmt::Debug for Near {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{:?} at {:e} ({:#018x})",
            self.key,
            self.distance,
            self.distance.to_bits()
        )
    }
}

/// The rows of a table as a plain SELECT returned them: the primary key first, then the
/// columns a test filters by, then the VECTOR column last.
pub struct Stored {
    rows: Vec<Vec<Value>>,
}

/// Reads every row a plain SELECT returns, for the answers of [`Stored::nearest`].
pub fn stored(on: &impl Run, plain: &str) -> Stored {
    Stored {
        rows: rows(on, plain),
    }
}

impl Stored {
    pub fn rows(&self) -> &[Vec<Value>] {
        &self.rows
    }

    /// The reference answer: of the rows `passes` lets through that have a vector, the `k`
    /// least by `(distance, primary key)`, in that order. A search must return exactly these.
    pub fn nearest(&self, passes: impl Fn(&[Value]) -> bool, query: &[f32], k: usize) -> Vec<Near> {
        let mut all = Vec::new();
        for row in self.rows.iter().filter(|row| passes(row)) {
            match row.last() {
                Some(Value::Vector(vector)) => all.push(Near {
                    key: row[0].clone(),
                    distance: distance(vector, query),
                }),
                Some(Value::Null) => {}
                other => panic!("the last column of a stored row is {other:?}, not a vector"),
            }
        }
        all.sort_by(|a, b| {
            a.distance
                .total_cmp(&b.distance)
                .then_with(|| key_order(&a.key, &b.key))
        });
        all.truncate(k);
        all
    }
}

/// The order of two primary keys of one type.
fn key_order(a: &Value, b: &Value) -> std::cmp::Ordering {
    match (a, b) {
        (Value::Int64(a), Value::Int64(b)) => a.cmp(b),
        (Value::Text(a), Value::Text(b)) => a.as_bytes().cmp(b.as_bytes()),
        other => panic!("no order is written here for the keys {other:?}"),
    }
}

/// The search every test writes unless it says otherwise: the key and the distance of the `k`
/// rows of `table` that pass `filter` and lie nearest `$q` in `column`.
pub fn nearest_sql(table: &str, column: &str, filter: Option<&str>, k: usize) -> String {
    let filter = filter.map_or_else(String::new, |filter| format!(" WHERE {filter}"));
    format!(
        "SELECT id, {column} <=> $q AS distance FROM {table}{filter} ORDER BY distance LIMIT {k}"
    )
}

/// Runs a statement with `$q` bound to this vector.
pub fn search(on: &impl Run, sql: &str, query: &[f32]) -> contextdb::Result<QueryResult> {
    on.run(sql, &params! { "q" => query.to_vec() })
}

/// What a search returned, read as an answer: the key is the first column and the distance the
/// last, which must be a `Value::Float64`.
pub fn found(result: &QueryResult, sql: &str) -> Vec<Near> {
    let rows = result.rows().iter();
    rows.map(|row| match (row.first(), row.last()) {
        (Some(key), Some(Value::Float64(distance))) if row.len() >= 2 => Near {
            key: key.clone(),
            distance: *distance,
        },
        _ => panic!("{sql}\nreturned the row {row:?}, not a key and a distance that is a REAL"),
    })
    .collect()
}

/// Asserts that a search with `$q` bound to `query` returns exactly `wanted`: the same keys in
/// the same order, each distance the same to the bit. Returns the result, for its counted work.
pub fn assert_nearest(
    on: &impl Run,
    sql: &str,
    query: &[f32],
    wanted: &[Near],
    what: &str,
) -> QueryResult {
    let result = match search(on, sql, query) {
        Ok(result) => result,
        Err(error) => panic!("{what}: {sql}\nwas refused: {error:?}"),
    };
    assert_same_rows(&found(&result, sql), wanted, &format!("{what}: {sql}"));
    result
}

// ---- the table most vector tests search ----

/// Every column of `docs`, the key first and the vector last: what [`stored`] reads.
pub const DOCS: &str = "SELECT id, ctx, tag, v FROM docs";

/// Declares `docs`, whose row `n` is `(n, <a context>, n % 50, <a vector>)`. `clauses` is what
/// follows `VECTOR(dimension)`: `PARTITION_KEY (ctx)`, `MAX_PARTITIONS 2`, `SEARCH_MODE EXACT`
/// or nothing.
pub fn declare_docs(db: &Database, dimension: usize, clauses: &str) {
    run(
        db,
        &format!(
            "CREATE TABLE docs (id INTEGER PRIMARY KEY, ctx TEXT NOT NULL, tag INTEGER NOT NULL, \
             v VECTOR({dimension}) {clauses})"
        ),
    );
}

/// Inserts row `n` of `docs` under this context with this vector, or with no vector for `None`.
pub fn insert_doc(
    on: &impl Run,
    n: i64,
    ctx: &str,
    vector: Option<Vec<f32>>,
) -> contextdb::Result<QueryResult> {
    on.run(
        "INSERT INTO docs (id, ctx, tag, v) VALUES ($id, $ctx, $tag, $v)",
        &params! {
            "id" => n, "ctx" => ctx, "tag" => n % 50,
            "v" => vector.map_or(Value::Null, Value::Vector),
        },
    )
}

/// Inserts the rows of `docs` with these numbers, one statement each, row `n` under the
/// context `ctx(n)` with the vector [`vector`] gives for `n`. Every one must be taken.
pub fn insert_docs(
    on: &impl Run,
    numbers: impl IntoIterator<Item = i64>,
    dimension: usize,
    ctx: impl Fn(i64) -> String,
) {
    for n in numbers {
        if let Err(error) = insert_doc(on, n, &ctx(n), Some(vector(n, dimension))) {
            panic!("inserting row {n} of docs was refused: {error:?}");
        }
    }
}

/// The words of a declaration in lower case and its quoted texts as they are written: what the
/// declaration says, whatever the order, the spacing and the punctuation it says it in. A type
/// is given the name it is printed under, and a quoted name that needs no quotes loses them.
pub fn words(sql: &str) -> Vec<String> {
    let mut found = Vec::new();
    let mut rest = sql.chars().peekable();
    while let Some(first) = rest.next() {
        if first == '\'' || first == '"' {
            let mut text = String::from(first);
            loop {
                let next = rest.next().expect("a quoted text ends with its quote");
                text.push(next);
                // The quote written twice is one quote of the text.
                if next == first && rest.next_if_eq(&first).is_none() {
                    break;
                }
            }
            let inner = &text[1..text.len() - 1];
            let plain = first == '"'
                && inner.starts_with(|c: char| c.is_ascii_lowercase() || c == '_')
                && inner
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
            found.push(if plain { inner.to_owned() } else { text });
        } else if first.is_ascii_alphanumeric() || first == '_' {
            let mut word = String::from(first.to_ascii_lowercase());
            while let Some(next) =
                rest.next_if(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '.')
            {
                word.push(next.to_ascii_lowercase());
            }
            match word.as_str() {
                "int" => found.push("integer".to_owned()),
                "bool" => found.push("boolean".to_owned()),
                "float" => found.push("real".to_owned()),
                "state_machine" => found.extend(["state".to_owned(), "machine".to_owned()]),
                _ => found.push(word),
            }
        }
    }
    found
}

/// The index of `events` by kind and then newest first.
pub const EVENTS_INDEX: &str = "CREATE INDEX events_kind_seq ON events (kind ASC, seq DESC)";

/// A table of notes, each a key and a body.
pub const NOTES: &str = "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)";

/// A text value, for comparing with a column of a stored row.
pub fn text(value: &str) -> Value {
    Value::Text(value.to_owned())
}

/// Runs maintenance cycles until nothing is left for one to do, and returns how many vectors
/// the cycles sealed and packed between them. Nothing else in the tests seals or groups.
pub fn seal_all(db: &Database) -> u64 {
    index_all(db).1
}

/// Make every pending vector due, then restore the default for later writes.
pub fn index_all(db: &Database) -> (u64, u64) {
    run(db, "SET UNINDEXED_VECTOR_LIMIT 1");
    let result = maintenance(db);
    run(db, "SET UNINDEXED_VECTOR_LIMIT DEFAULT");
    result
}

/// One step per ready job.
pub fn cycle(db: &Database) -> contextdb::VectorCounts {
    match db.step_background_work() {
        Ok(report) => report.vector,
        Err(error) => panic!("a maintenance cycle was refused: {error:?}"),
    }
}

/// Runs maintenance cycles as a host does: while the report says work remains.
/// Returns the cycles through vector completion (the last included) and the vectors
/// reported done; later cycles finish the other work. A store that never rests fails.
pub fn maintenance(db: &Database) -> (u64, u64) {
    let (mut done, mut vector_cycles) = (0, None);
    for ran in 1..=100_000_u64 {
        let report = db.step_background_work().expect("a maintenance cycle");
        let vector = report.vector;
        done += count(vector.maintenance_vectors_done);
        if count(vector.maintenance_vectors_remaining) == 0
            && count(vector.remaining_partitions) <= count(vector.stalled_partitions)
        {
            vector_cycles.get_or_insert(ran);
        }
        if report.work_remaining == Some(false) || report.compaction_waiting_on.is_some() {
            return (vector_cycles.unwrap_or(ran), done);
        }
    }
    panic!("100,000 maintenance cycles left work to do");
}

// ---- the index ----

/// The vector of row `n` in a scatter around eight directions at right angles: direction
/// `n % 8` has its numbers `2d` and `2d + 1` at one, and every number is moved by a twentieth
/// of what [`vector`] gives. Rows of one direction lie close together and far from the rest.
/// The dimension is 16 or more.
pub fn gathered(n: i64, dimension: usize) -> Vec<f32> {
    let direction = n.rem_euclid(8) as usize;
    let moved = vector(n, dimension);
    (0..dimension)
        .map(|at| f32::from(u8::from(at / 2 == direction)) + 0.05 * moved[at])
        .collect()
}

/// The vector of row `n` of `of` spread evenly round one circle that lies across every number
/// of the dimension, each number moved by a hundredth of what [`vector`] gives: no direction
/// gathers rows, and the rows nearest any of them are its neighbours on the circle.
pub fn ringed(n: i64, of: i64, dimension: usize) -> Vec<f32> {
    let turn = std::f64::consts::TAU * n as f64 / of as f64;
    let moved = vector(n, dimension);
    (0..dimension)
        .map(|at| {
            let phase = std::f64::consts::TAU * at as f64 / dimension as f64;
            (turn - phase).cos() as f32 + 0.01 * moved[at]
        })
        .collect()
}

/// Inserts these rows of `docs` under one context in one commit, row `n` with `vector(n)`.
pub fn load_docs(
    db: &Database,
    numbers: RangeInclusive<i64>,
    ctx: &str,
    vector: impl Fn(i64) -> Vec<f32>,
) {
    let tx = db.transaction().expect("begin");
    for n in numbers {
        if let Err(error) = insert_doc(&tx, n, ctx, Some(vector(n))) {
            panic!("inserting row {n} of docs was refused: {error:?}");
        }
    }
    tx.commit().expect("commit the rows of docs");
}

/// A store whose `docs` has these clauses after `VECTOR(dimension)` and rows 1 to `rows` of
/// [`gathered`] under the context `a`, with every maintenance cycle run.
pub fn built(name: &str, dimension: usize, clauses: &str, rows: i64) -> (PathBuf, Database) {
    let folder = folder(name);
    let db = open(&folder);
    declare_docs(&db, dimension, clauses);
    load_docs(&db, 1..=rows, "a", |n| gathered(n, dimension));
    index_all(&db);
    (folder, db)
}

/// A search of `docs` for the `k` rows nearest `$q` under this mode: `EXACT`, `AUTO`,
/// `INDEXED`, or nothing for the column's own.
pub fn by_mode(filter: Option<&str>, mode: &str, k: usize) -> String {
    let filter = filter.map_or_else(String::new, |filter| format!(" WHERE {filter}"));
    let clause = if mode.is_empty() {
        String::new()
    } else {
        format!("USE VECTOR {mode} ")
    };
    format!("SELECT id, v <=> $q AS distance FROM docs{filter} ORDER BY distance {clause}LIMIT {k}")
}

/// A search that must answer.
pub fn answer(on: &impl Run, sql: &str, query: &[f32]) -> QueryResult {
    match search(on, sql, query) {
        Ok(result) => result,
        Err(error) => panic!("{sql}\nwas refused: {error:?}"),
    }
}

/// Asserts that an answer is one a search that may leave rows out can give: `count` rows,
/// nearest first and none twice, each a row `passes` lets through, with the distance of the
/// vector stored for it, to the bit. Returns the answer.
pub fn assert_sound(
    result: &QueryResult,
    stored: &Stored,
    passes: impl Fn(&[Value]) -> bool,
    query: &[f32],
    count: usize,
    what: &str,
) -> Vec<Near> {
    let answer = found(result, what);
    assert_eq!(answer.len(), count, "{what}: rows in the answer");
    let rows: BTreeMap<i64, &Vec<Value>> = stored
        .rows()
        .iter()
        .map(|row| match row[0] {
            Value::Int64(id) => (id, row),
            ref other => panic!("the key {other:?} is no INTEGER"),
        })
        .collect();
    for near in &answer {
        let Value::Int64(id) = near.key else {
            panic!("{what}: the key {:?}", near.key)
        };
        let row = rows
            .get(&id)
            .unwrap_or_else(|| panic!("{what}: row {id} is not stored"));
        assert!(passes(row), "{what}: row {id} does not pass the filter");
        let Some(Value::Vector(vector)) = row.last() else {
            panic!("{what}: row {id} has no vector")
        };
        assert_eq!(
            near.distance.to_bits(),
            distance(vector, query).to_bits(),
            "{what}: the distance of row {id}"
        );
    }
    for pair in answer.windows(2) {
        let order = pair[0].distance.total_cmp(&pair[1].distance);
        assert!(
            order
                .then_with(|| key_order(&pair[0].key, &pair[1].key))
                .is_lt(),
            "{what}: {:?} came before {:?}",
            pair[0],
            pair[1]
        );
    }
    answer
}

/// What a refused INDEXED search says of an index that no build has made yet.
pub const NOT_BUILT: &str = "is not built yet";

/// What it says of an index with more vectors outside it than a search may compare.
pub const BEHIND_WRITES: &str = "is behind its writes";

/// The two sentences that refuse an INDEXED search of this column: what is wrong with its index,
/// which `reason` says, and what helps.
pub fn indexed_refused(column: &str, reason: &str) -> [String; 2] {
    let refusal = "cannot be searched INDEXED for this statement now";
    [
        format!("{column} {refusal}: its index {reason}"),
        "try again when it is built, or use EXACT or AUTO".to_owned(),
    ]
}

/// Asserts that a search of `docs.v` was refused, and that it says `reason` of the index.
pub fn assert_indexed_refused(
    outcome: contextdb::Result<QueryResult>,
    reason: &str,
    what: &str,
) {
    match outcome {
        Err(error @ Error::VectorIndexedRouteUnavailable { .. }) => {
            assert_eq!(
                error.to_string(),
                indexed_refused("docs.v", reason).join("; "),
                "{what}"
            );
        }
        other => panic!("{what}: asked for the index and got {other:?}"),
    }
}

/// The phases of building an index, by the number that the build's record has for each.
pub const PHASES: [&str; 7] = [
    "train",
    "assign",
    "write groups",
    "measure gap",
    "measure width",
    "put in force",
    "remove departed",
];

/// A closed store of 599 vectors of 512 numbers in two blocks, that was building its first index
/// and had come to `phase` when the build's record went, though the partition names the build.
/// Row 8 is deleted, so the build has a stale slot to leave.
pub fn build_without_record(name: &str, phase: u8) -> PathBuf {
    let folder = folder(&format!("{name}-{phase}"));
    let db = open(&folder);
    declare_docs(&db, 512, "INDEXING_THRESHOLD 500");
    run(&db, "SET UNINDEXED_VECTOR_LIMIT 1");
    load_docs(&db, 1..=600, "a", |n| gathered(n, 512));
    run(&db, "DELETE FROM docs WHERE id = 8");
    for step in 0..60 {
        cycle(&db);
        let copy = folder.join(format!("step-{step}"));
        db.export_snapshot(&copy).unwrap();
        let mut records = raw::vector_records(&copy).into_iter();
        let Some((key, build)) = records.find(|(key, _)| key[0] == 5) else {
            continue;
        };
        // Seven numbers of 8 bytes and the flags come before the phase in a build's record.
        if build[7 * 8 + 1] == phase {
            raw::remove_record(&copy, &key);
            return copy;
        }
    }
    panic!("no step left the build at {}", PHASES[usize::from(phase)]);
}
