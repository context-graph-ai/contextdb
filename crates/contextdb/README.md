# contextdb

An embedded SQL database: tables in one folder, inside your own process.

An application that keeps its records in one store and its embeddings in a separate vector
library has to keep the two consistent by hand; here a vector is a column, a row and its vector
commit together, and one `SELECT` filters rows and orders them by distance.

This is the first version of contextdb 2. What it has:

- tables with typed columns, a primary key of one column, of several or of none, `NOT NULL`,
  `UNIQUE`, `DEFAULT`, references between tables, and indexes;
- rules a table declares and every write obeys: rows that are never changed, the states a column
  may move through, edges that may not close a cycle, rows that follow a change of another row;
- who may see and write a row: Contexts, scope labels and principals;
- `ALTER TABLE`, `DROP TABLE` and `DROP INDEX`;
- `INSERT` (also `ON CONFLICT ... DO UPDATE` or `DO NOTHING`), `UPDATE`, `DELETE` and `SELECT`, which joins
  tables, groups, takes `WITH`, `UNION`, subqueries, `ROW_NUMBER()` and a pattern over a table
  of edges (`GRAPH_TABLE`);
- vector search: the rows nearest a vector by cosine distance, each with its distance, over
  vectors that a column may keep in partitions; exact on request, and through an index that
  contextdb builds and updates as the column grows. A
  search can be ranked by a formula the column declares (`USE RANK`);
- word search, and one order out of words, vectors, facts and nearness (`best_match`);
- `EXPLAIN` of any `SELECT`, `INSERT`, `UPDATE` or `DELETE`, which says how it would be answered;
- transactions, whose conflicts are decided when they commit;
- the older versions of a row, kept unless a table declares `HISTORY CURRENT ONLY` and read
  with `row_versions`, and `PURGE`, which erases rows and what they left behind;
- triggers that write inside the firing transaction, through host code or a SQL function;
  functions, one statement kept under a name;
- a saved event log: each commit saves the row changes its routes select, and sinks receive
  them after the commit through host code or a SQL function, each from its own place in the
  log; schedules that run host code or save a tick on a timer;
- definitions: declarations given as SQL text, applied when the store is opened;
- one process writing a store while any number of other processes read it;
- a memory limit that holds.

What it does not have yet: sync between machines, recursive queries, and the SQL named under
Statements as refused; each of those is refused and changes nothing. Some clauses are accepted,
kept and printed back by `.schema`, and nothing acts on them yet beyond a check of the
declaration: `SYNC`, `SYNC CONFLICT`, `DELIVERY MANIFEST` and `EDGE DISCARD`. Declared `RETAIN`
removes due rows during maintenance; see
[Retention and checking a store](#retention-and-checking-a-store), which also says what
`HISTORY` keeps.
<!-- enforced by: each_retained_row_leaves_at_the_second_its_judgement_gives -->
`table_meta` reports `RETAIN`, `HISTORY`, `SYNC` and `SYNC CONFLICT`.
`Database::declared_table(sql)` returns the normalized table name and the same
`TableMeta` projection as a tuple, without opening a store.

It is not on crates.io yet. With Rust 1.90 or newer on Linux or macOS, clone
<https://github.com/context-graph-ai/contextdb>. Create a Rust binary project with
`cargo new notes-demo`, add this dependency to its `Cargo.toml`, replace `src/main.rs` with the
program below, and run `cargo run` from that project. Substitute your checkout path below.
Each standalone program uses a fresh store: its named folder must not exist before running it.

```toml
[dependencies]
contextdb = { path = "<your checkout>/crates/contextdb" }
```

```rust,no_run
use contextdb::{params, Database, Uuid, Value};

fn main() -> contextdb::Result<()> {
    let db = Database::open("./notes")?; // a folder, created if it is missing
    db.execute(
        "CREATE TABLE notes (id UUID PRIMARY KEY, body TEXT NOT NULL, embedding VECTOR(3),
                             made TIMESTAMP DEFAULT NOW())",
        &params! {},
    )?;
    // A real embedding has hundreds of numbers and comes from a model; three show the shape.
    let notes = [("buy milk", vec![0.9, 0.1, 0.0]), ("call the plumber", vec![0.0, 0.2, 0.9])];
    for (body, embedding) in notes {
        db.execute(
            "INSERT INTO notes (id, body, embedding) VALUES ($id, $body, $embedding)",
            &params! { "id" => Uuid::new_v4(), "body" => body, "embedding" => embedding },
        )?;
    }

    let tx = db.transaction()?; // rolls back if dropped
    tx.execute("UPDATE notes SET body = 'buy oat milk' WHERE body = 'buy milk'", &params! {})?;
    tx.commit()?;

    // The notes nearest a vector, nearest first, each with its distance.
    let found = db.execute(
        "SELECT body, embedding <=> $q AS distance FROM notes ORDER BY embedding <=> $q LIMIT 10",
        &params! { "q" => vec![1.0, 0.0, 0.0] },
    )?;
    for row in found.rows() {
        if let (Value::Text(body), Value::Float64(distance)) = (&row[0], &row[1]) {
            println!("{body}: {distance:.3}");
        }
    }
    Ok(())
}
```

It prints `buy oat milk: 0.006` and then `call the plumber: 1.000`. Call `db.close()` when you
are done, as the later programs do: it takes the handle and lets the store go at once. Closing is
optional. Dropping the last handle does the same and ignores the result. Another clone or
a transaction opened on your own handle keeps the store open. In that case, or when called
from code the store runs, `close` gives the handle back in `CloseError::StillHeld`. A failure of the drive
is `CloseError::Failed`.
<!-- enforced by: the_last_close_returns_the_first_failure_and_closes_the_file -->

### Background jobs

While a program has the store open for writing, contextdb builds indexes, delivers events,
runs schedules and frees space. Each sink, schedule and index build has its own job. A job
waiting for memory, disk space or your code leaves other jobs free to run. Read-only sessions
start no jobs. Closing finishes a save under way, including its triggers. It does not wait
for a program sink or a schedule callback. Work left over continues at the next writing open.

Run `SHOW MAINTENANCE_JOBS` in the program or in a shell beside it. In Rust,
`db.maintenance_jobs()?` lists the same jobs as `MaintenanceJob` values.

| Column | Meaning |
|---|---|
| `job` | The work and what it belongs to, such as a sink or a vector partition |
| `state` | `more_to_do` while it has work, `done`, `waits` or `failed` |
| `waits_for` | What would let the job continue, such as a response or room in a sink |
| `overtaken` | Consecutive times a write got in first and the job had to start its step again |
| `last_failure` | The latest failure in this open, including the text your code supplied |
| `finished` | How much this job has finished in this open, for example the number of deliveries |

The `job` column names the work. It can be `free page recovery`, `old events`,
`dropped records`, `expired rows <table>`, `compaction`, `refused write counts`,
`sink <name>`, `schedule <name>`, `due indexes <table>.<column>`,
`waiting vectors <table>.<column>` or `index <table>.<column> <partition>`.

Read `waits_for` to see what the job needs.

| Value | Meaning |
|---|---|
| A number | A time in milliseconds since 1970 |
| `60000 ms`, for example | A delay before the next attempt |
| `response to 812.0`, for example | Your code has yet to answer that event |
| `end of its code` | The schedule's code is running |
| `code` | No code is connected or registered |
| `room in sink embed`, for example | The named sink has reached its limit |
| `memory: n bytes` | The step needs that many more bytes |
| `DISK_LIMIT` | The step needs room under the disk limit |
| `disk full` | The drive needs free space |
| `readers` | Readers still hold pages |
| `recovery` | A job is finding the free pages |
| `referring rows` | Other rows still refer to an expired row |
| `RESUME` | The sink or schedule is suspended |

A job keeps the steps already saved if a later step fails. The worker retries an engine
failure after one poll interval or when new work calls for that job. A free page recovery
that finds the store damaged stops until the store is opened again.
`SET MAINTENANCE_POLL_INTERVAL` saves the interval in milliseconds
(default 60,000). `SHOW MAINTENANCE_POLL_INTERVAL` reads it back. A commit can wake a job
at once, and a schedule wakes when due.

Failure text can contain row values. Protect the store folder, including the file `jobs`
that the shell reads. `PURGE` clears the text both there and in memory, and no report
names a partition whose last row it erased. A clean close removes the file. With no
writer, `SHOW MAINTENANCE_JOBS` returns `JobsUnknown`.
It returns `JobsNotWritten` if the program is running but the shell cannot read its
report. Use `SHOW SINKS` and `SHOW SCHEDULES` for the saved
positions and failure counts: with no report they give the `state` as `unknown`.

From another program `SHOW SINKS`, `SHOW SCHEDULES` and `.events status` read the same report.
Each of the four waits about a second for a missing file, for example when the drive is
full, and is refused with `MemoryLimitExceeded` when the report does not fit the reader's
memory limit.
<!-- enforced by: no_wake_is_lost, a_panic_is_the_state_of_one_job, letting_go_waits_for_saves_and_for_no_code, a_shell_beside_the_program_sees_its_jobs, show_schedules_and_show_sinks_refuse_a_writer_report_over_the_memory_limit, without_a_writer_the_sink_state_is_unknown -->

This page is also the crate's documentation. The documentation tests compile its Rust examples.
Rust 1.90 or newer; Linux and macOS. Licence: Apache-2.0. It is developed in the open at
<https://github.com/context-graph-ai/contextdb> by the context-graph-ai organisation.

## Statements

Syntax reference, the same list as the shell's `.help`: brackets mark optional clauses, `|` stands
between two of which one is written, and names stand for your own identifiers. A statement in the
shell or in a file ends at `;`. A refusal of how a statement is written shows its entry here.
Vector options belong to the type and occur in the order shown, before column constraints:
`embedding VECTOR(3) PARTITION_KEY (context_id) NOT NULL`. Put `RANK_POLICY` on the vector
column searched with `USE RANK`. Either compaction percentage may stand alone, or both may
appear in either order; an omitted percentage uses its default.
<!-- enforced by: every_clause_a_table_may_declare_is_printed_back_and_declares_the_same_table_again, every_script_gives_its_expected_output -->

```text
CREATE TABLE [IF NOT EXISTS] name (
  column type [PRIMARY KEY] [NOT NULL] [UNIQUE] [DEFAULT value] [IMMUTABLE]
         [REFERENCES table (column) [FOLLOWS PARENT PURGE]
            [ON STATE state PROPAGATE SET state [MAX DEPTH n] [ABORT ON FAILURE]]]
         [EXPIRES]                                               -- one TIMESTAMP column, with RETAIN
         [CONTEXT_ID]
         [SCOPE_LABEL ('label', ...) | SCOPE_LABEL_READ ('label', ...) WRITE ('label', ...)]
         [ACL REFERENCES table (column)] [NOT IN EVENTS],
  column VECTOR(n) [WITH (quantization = 'F32' | 'SQ8')]         -- F32 when left out
         [PARTITION_KEY (column, ...) [MAX_PARTITIONS m]]        -- 256
         [SEARCH_MODE AUTO | EXACT | INDEXED]                    -- AUTO
         [INDEXING_THRESHOLD a]                                  -- 100000
         [PROBES p]                                              -- measured by the index
         [COMPACTION NONE | (CHANGE_PERCENT = c, TOMBSTONE_PERCENT = t)]     -- 20 and 10
         [NOT NULL] [DEFAULT value] [IMMUTABLE] [NOT IN EVENTS]
         [RANK_POLICY (JOIN table ON column, FORMULA 'formula', SORT_KEY name)],
  ...,
  [PRIMARY KEY (column, ...)],
  [UNIQUE (column, ...)],
  [FOREIGN KEY (column, ...) REFERENCES table (column, ...) [FOLLOWS PARENT PURGE]]
)
  [IMMUTABLE]
  [STATE MACHINE (column: state -> [state, ...], state -> state, ...)]
  [DAG ('edge_type', ...)]
  [PROPAGATE ON EDGE edge_type INCOMING | OUTGOING | BOTH STATE state SET state
     [MAX DEPTH n] [ABORT ON FAILURE]]
  [PROPAGATE ON STATE state EXCLUDE VECTOR]
  [RETAIN n SECONDS | MINUTES | HOURS | DAYS [SYNC SAFE]]
  [HISTORY ALL | CURRENT ONLY]
  [MAINTAIN COUNT (column, ...) [, (column, ...)] | ALL PREFIXES | NONE]
  [SYNC OFF | PUSH ONLY | PULL ONLY | TWO WAY]                   -- this and the next three are kept
  [SYNC CONFLICT KEEP FIRST | KEEP LATEST]                       -- in the declaration; nothing acts
  [DELIVERY MANIFEST OVER table, ...]                            -- on them in this version
  [EDGE DISCARD NEVER | AFTER OUTCOME | ALWAYS]
ALTER TABLE table ADD [COLUMN] column type ...
ALTER TABLE table DROP [COLUMN] column [RESTRICT | CASCADE]
ALTER TABLE table RENAME COLUMN column TO column
ALTER TABLE table SET RETAIN ... | SET HISTORY ... | SET SYNC ... | SET SYNC CONFLICT ...
  | SET MAINTAIN COUNT ... | SET MAINTAIN COUNT DEFAULT
ALTER TABLE table DROP RETAIN
ALTER TABLE table ALTER COLUMN vector_column SET MAX_PARTITIONS m
  | SET SEARCH_MODE AUTO | EXACT | INDEXED
  | SET INDEXING_THRESHOLD a | DEFAULT
  | SET PROBES p | DEFAULT
  | SET COMPACTION NONE | (CHANGE_PERCENT = c, TOMBSTONE_PERCENT = t) | DEFAULT
DROP TABLE [IF EXISTS] table
CREATE INDEX name ON table (column [ASC | DESC], ...)
CREATE INDEX name ON table ((column -> 'key' [-> 'key' ...]))
CREATE INDEX name ON table USING WORDS (column) [WITH (LANGUAGE = 'english')]
DROP INDEX [IF EXISTS] name [ON table]
SELECT [DISTINCT] expression [AS name], ... | *
  [FROM source [[INNER | LEFT] JOIN source ON condition | CROSS JOIN source] ...]
  [WHERE condition] [GROUP BY expression, ...] [HAVING condition] [UNION [ALL] SELECT ...]
  [ORDER BY expression [ASC | DESC], ...] [LIMIT n] [OFFSET m]
SELECT column, ... | * FROM table [WHERE condition] ORDER BY column <=> [0.1, 0.2, ...]
  [USE VECTOR AUTO | EXACT | INDEXED] [USE RANK name] [LIMIT n] [OFFSET m]    -- USE RANK needs a LIMIT
SELECT column, ... | * FROM table [WHERE column @@ 'words'] ORDER BY column <@> 'words' [LIMIT n]
SELECT column, ... | * FROM table [WHERE condition] ORDER BY best_match(column <@> 'words',
  column <=> [0.1, 0.2, ...], column <-> value, condition, ...) [LIMIT n]
SELECT ... FROM GRAPH_TABLE (edge_table MATCH (a)-[:TYPE]->{1,n}(b) [WHERE condition]
  COLUMNS (a.id AS name, b.id AS name, depth AS name))
WITH name AS (select), ... SELECT ...
INSERT INTO table [(column, ...)] VALUES (value, ...), ...
  [ON CONFLICT (column, ...) DO UPDATE SET column = value, ...
   | ON CONFLICT [(column, ...)] DO NOTHING]
UPDATE table SET column = value, ... [WHERE condition]
DELETE FROM table [WHERE condition]
PURGE FROM table [WHERE condition], ...
EXPLAIN select | insert | update | delete
CREATE [OR REPLACE] FUNCTION name AS 'select | insert | update | delete'
DROP FUNCTION [IF EXISTS] name
CREATE TRIGGER name AFTER INSERT | UPDATE | DELETE ON table
  FOR EACH ROW EXECUTE FUNCTION function()
CREATE TRIGGER name ON table WHEN INSERT | UPDATE | DELETE
  [INCLUDING SYNC]                                               -- kept; nothing acts on it in this version
DROP TRIGGER [IF EXISTS] name [ON table]
CREATE EVENT TYPE name WHEN INSERT | UPDATE | DELETE ON table [INCLUDE (column, ...)]
CREATE EVENT TYPE name WHEN PURGE ON table
CREATE EVENT TYPE name WHEN SCHEDULE schedule [MISSED | SUSPENDED]
CREATE EVENT TYPE name WHEN SINK sink SUSPENDED
DROP EVENT TYPE [IF EXISTS] name
CREATE [OR REPLACE] SINK name [TYPE callback | FUNCTION function]
  [MAX_WAITING_BYTES size] [OVERFLOW_POLICY 'drop-oldest' | 'refuse-writes'] [SUSPEND_AFTER_FAILURES n]
ALTER SINK name SKIP EVENT 'commit.index' [ROUTE route]
ALTER SINK name SEEK 'commit.index' | OLDEST
ALTER SINK name RESUME
DROP SINK [IF EXISTS] name
CREATE ROUTE name EVENT event_type TO sink [WHERE condition]
DROP ROUTE [IF EXISTS] name
CREATE SCHEDULE name EVERY n SECONDS | 'duration'
  [EXECUTE CALLBACK callback
   [MISSED_TICK_POLICY 'skip' | 'catch-up' ALL | 'catch-up' LAST n | 'catch-up' WITHIN n SECONDS
    | 'catch-up' LAST n WITHIN n SECONDS | 'fail-and-audit'] [SUSPEND_AFTER_FAILURES n]]
ALTER SCHEDULE name RESUME
DROP SCHEDULE [IF EXISTS] name
SET MEMORY_LIMIT size | UNLIMITED | DEFAULT
SHOW MEMORY_LIMIT
SET DISK_LIMIT size | UNLIMITED
SHOW DISK_LIMIT
SET STORAGE_COMPACTION START_RATIO share | DEFAULT
SHOW STORAGE_COMPACTION [START_RATIO]
SET STORAGE_COMPACTION STOP_RATIO share | DEFAULT
SHOW STORAGE_COMPACTION [STOP_RATIO]
SET STORAGE_COMPACTION MIN_INTERVAL 'duration' | DEFAULT
SHOW STORAGE_COMPACTION [MIN_INTERVAL]
SET UNINDEXED_VECTOR_LIMIT count | DEFAULT
SHOW UNINDEXED_VECTOR_LIMIT
SET MAINTENANCE_POLL_INTERVAL 'duration' | DEFAULT
SHOW MAINTENANCE_POLL_INTERVAL
SET EVENT_RETENTION_SIZE size | UNLIMITED | DEFAULT
SHOW EVENT_RETENTION_SIZE
SET EVENT_RETENTION_AGE 'duration' | UNLIMITED | DEFAULT
SHOW EVENT_RETENTION_AGE
SET EVENT_INLINE_LIMIT size | UNLIMITED | DEFAULT
SHOW EVENT_INLINE_LIMIT
SET CASCADE_DEPTH_LIMIT count | DEFAULT
SHOW CASCADE_DEPTH_LIMIT
SET STATEMENT_STATISTICS_LIMIT count | DEFAULT
SHOW STATEMENT_STATISTICS_LIMIT
SHOW VECTOR_INDEXES
SHOW VECTOR_PARTITIONS [FOR table.column] [LIMIT n [OFFSET m]]
SHOW EVENTS [WHERE condition] [LIMIT n [OFFSET m]]
SHOW SINKS
SHOW FUNCTIONS
SHOW SCHEDULES
SHOW MAINTENANCE_JOBS
VACUUM
SHOW CONTENT_SIZE
SHOW STATEMENT_STATISTICS [LIMIT n [OFFSET m]]
RESET STATEMENT_STATISTICS
SHOW READ_CACHE_SHARE
SHOW STORE_ID
REGENERATE STORE_ID
```

- The unit behind `RETAIN`, `EVERY n` and `WITHIN n` is taken without its S too: `RETAIN 1 DAY`,
  `EVERY 1 SECOND`.
- A default is a literal or `NOW()`. A table, column or index name written without quotes is
  folded to lower case, as in Postgres; a state or an edge type is a value and is kept as written.
- A condition or a value is built from column names (`table.column` or `alias.column` when
  tables are joined), literals, `$name` values, `=  !=  <>  <  <=  >  >=`, `AND`, `OR`, `NOT`,
  `IS NULL`, `IS NOT NULL`, `+  -  *  /  %`, parentheses, `NOW()`, `UUIDV7()` (a new id at each call),
  `CAST(x AS UUID)`, `COALESCE(a, b, ...)`, `RAISE('message')`, `@@` and `<@>`
  ([Word search](#word-search)), `<=>` ([Vector search](#vector-search)) and `a <-> b`, how far apart
  two numbers are, or two times in seconds, as a `REAL`; no other function is read. Beside a
  time, `<->` reads quoted or bound text as a time, as `>` does. `RAISE` refuses the statement with
  `Raised`, whose display is the message, when it is evaluated: `COALESCE(x, RAISE('x is
  missing'))` raises only for a NULL `x`, and a WHERE stops at the first row that reaches it. `%` is the remainder of two whole numbers, with the sign of the
  dividend, as in Postgres. A comparison with NULL is not true, as in standard SQL.
  `x LIKE 'a%'` and `NOT LIKE` match text (`%` any run, `_` one character, backslash escapes
  either), and `x BETWEEN a AND b` and `NOT BETWEEN` include both ends. A JSON column is read
  with `->` (the field as JSON) and `->>` (the field as text). JSON values compare by value,
  so `5` equals `5.0`, and sort as Postgres `jsonb` sorts them: null, string, number, boolean,
  array, object; an array or an object by its size first; an object's keys shorter first, then
  by their bytes. `<` and `>` between JSON values are refused. A statement nests at most 64
  levels of parentheses, `NOT`, unary minus and subqueries; one deeper is refused with
  `NestingTooDeep`.
  An index over a field, `CREATE INDEX name ON table ((column -> 'key'))`, answers a condition on
  that field and follows the rows it indexes.
- `x IN (a, b, ...)` and `x NOT IN (a, b, ...)` test a value against a list, and
  `(x, y) IN ((a, b), (c, d), ...)` tests several columns at once, both as standard SQL has
  them. `x IN (SELECT ...)` and `(SELECT ...)` as one value take a subquery that does not read
  the outer row; one that does, and `EXISTS`, are refused (`CorrelatedSubqueryNotSupported`,
  `ExistsNotSupported`).
- `SELECT` takes `COUNT(*)`, `COUNT(column)`, `SUM`, `MIN`, `MAX` and `AVG`, with `GROUP BY` and
  `HAVING`, `DISTINCT`, and `AS` to name a column of the result. `ORDER BY` takes any
  expression of the select list or the table; `LIMIT` and `OFFSET` take a number or a `$name`.
- `INNER JOIN`, `LEFT JOIN` and `CROSS JOIN` join tables, each table with an optional alias.
  `RIGHT JOIN`, `FULL JOIN` and a second table after a comma are refused. `FROM` takes a table
  name, a `GRAPH_TABLE`, or a non-correlated derived table (`FROM (SELECT ...) AS x`),
  also with output-column aliases (`AS x(a, b)`). `LATERAL` is refused by name.
  <!-- enforced by: every_script_gives_its_expected_output -->
- `UNION` and `UNION ALL` join the answers of several `SELECT`s, and `ORDER BY`, `LIMIT` and
  `OFFSET` after the last apply to the whole; `UNION` drops repeated rows and `UNION ALL` keeps them. `INTERSECT` and `EXCEPT` are refused.
- `WITH name AS (select)` names an answer for the statement that follows; `WITH RECURSIVE` is
  refused (`RecursiveCteNotSupported`).
- `ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...)` is the one window function; any other is
  refused (`WindowFunctionNotSupported`).
- **Names in a result.** A column is named by its `AS`; without one, a column by its own name,
  a function by its name (`ROW_NUMBER()` is `row_number`, `COUNT(*)` is `count`), and a
  subquery that gives one item by that item (`SELECT *` gives `?column?`). A bare `ORDER BY` name that the select list gives is that output column; one that
  two different items give, as in `SELECT t.id, id FROM t ORDER BY id`, is refused as ambiguous
  (`AmbiguousOrderBy`), where Postgres answers. The same `SELECT` item written twice in `GROUP BY`, `DISTINCT` or `ORDER BY` is one expression.
- **A whole number and a REAL** are compared by exact value, not as two doubles: a stored
  9007199254740992.0 is not equal to 9007199254740993, which Postgres calls equal. The two differ only
  past 2^53, and equality stays transitive across `UNION`, `GROUP BY` and `DISTINCT`.
  Text quoted into a `UUID` or `TIMESTAMP` column is read as one, and any other comparison of unlike
  types is refused when the statement is read, whatever the table holds.
  `DISTINCT`, `GROUP BY` and `ORDER BY` compare by type first, with `INTEGER` and `REAL`
  sharing a numeric type for this comparison. A `UUID` and its text spelling stay distinct
  there even when `=` or `IN` matches them.
- **`GRAPH_TABLE(edge_table MATCH (a)-[:TYPE]->{1,n}(b) ... COLUMNS (...))`** is a pattern over a
  table of edges (`source_id`, `target_id`, `edge_type`). With one step and no range it gives a
  row for each matching edge; with a range `{m,n}` it walks along matching edges and reports
  each node once, at the shallowest `depth` it is reached in, whether the filter names no start
  (every node is then a start), one or several (a start a cycle leads back to is reported too); `<-` and `-` (either way)
  follow an edge against the arrow or from either end. A walk is at most 10 steps
  (`BfsDepthExceeded`); a step with no upper bound is refused (`UnboundedTraversal`), and so is a
  label on a node and a pattern with no `COLUMNS`. A pattern stands alone in `FROM`; to join it
  to a table, name it in a `WITH` first. A text or a vector of a node that `COLUMNS` gives is
  searched with `@@`, `<@>` and `<=>` in the same `SELECT`, in the language of its table's word index;
  the search leaves out a match whose searched node is in an `EXCLUDE VECTOR` state, unless it names the state.
- `ORDER BY ... USE RANK name` orders a search by the formula of the `RANK_POLICY` of the column whose `SORT_KEY` is `name`,
  highest first, before the `LIMIT` and `OFFSET`. It needs a vector order and a `LIMIT`
  (`UseRankRequiresVectorOrder`, `UseRankRequiresLimit`) in a search of one table (`NotAVectorSearch`), and a rank the column does not
  declare is refused (`RankPolicyNotFound`).
- `EXPLAIN` before a `SELECT`, `INSERT`, `UPDATE` or `DELETE` prints how it would be answered
  and does nothing else: an explained write changes no row. It refuses a statement exactly as
  the statement would be refused for what is wrong in the statement itself (an unknown column,
  a number of values that does not match the columns, an `ON CONFLICT` rule the table cannot
  keep), and not what only its rows would be refused for. A statement with two faults is
  refused for either one. A `$name` with no value is refused by name (`no value is bound to
  $name`, as a run refuses it), except a search's vector, which needs no value, and a parameter beside a key
  column, which gives `partitions: every partition ($name is not bound)`. A bound value of the
  wrong type or width, and a table with an access list and no principal (`PrincipalRequired`),
  are refused as a run refuses them.
  What a similarity search prints is described under [Vector search](#vector-search).
- `ORDER BY` puts NULL last ascending and first descending. Only when its first key has a `<=>`,
  `<@>` or `best_match` does it leave out the rows for which that key is NULL, in either direction;
  as a further key each of them keeps those rows, and sorts NULL as any other key does.
- The vector search form, the clauses of a `VECTOR` column and the two `SHOW` statements are
  described under [Vector search](#vector-search).
- A JSON field read with `->` can be compared with a quoted JSON literal, as in
  `doc -> 'kind' = '"note"'`; `->>` compares its text instead.
  <!-- enforced by: every_script_gives_its_expected_output -->
- `--` and `/* */` comments are read past. A `/* */` comment may hold others, as in Postgres, up
  to 64 deep in one another.
- The library has one way to run a transaction, `Database::transaction`; its `execute` refuses
  `BEGIN`, `COMMIT` and `ROLLBACK` by name, which are words of the `contextdb` program.

Not in this version, and refused: `INSERT ... SELECT`, `INTERSECT`, `EXCEPT`, `RIGHT` and `FULL`
`JOIN`, recursive `WITH`, `EXISTS`, a subquery that reads the outer row, a window function other
than `ROW_NUMBER`, `CREATE PROCEDURE`, `CREATE UNIQUE INDEX`
(write `UNIQUE` on the column or in the table); and the vector clauses `IVF (...)`, `SEARCH (...)` and
`WITH (quantization = 'SQ4')`, which no version reads; the refusal of each says what to write instead.
Most are refused by name; this is the sentence the refusal prints:

```text
INSERT ... SELECT is not supported in this version of the library
```

## Column types

| Type | Holds | In Rust |
|---|---|---|
| `INTEGER`, `INT` | a 64-bit signed whole number | `Value::Int64` |
| `REAL`, `FLOAT` | a 64-bit floating-point number | `Value::Float64` |
| `TEXT` | text | `Value::Text` |
| `BOOLEAN`, `BOOL` | `TRUE` or `FALSE` | `Value::Bool` |
| `UUID` | a UUID, written as quoted text | `Value::Uuid` |
| `TIMESTAMP` | milliseconds since the first moment of 1970, UTC; written as ISO 8601 text (`'2026-01-01T00:00:01Z'`) or taken from `NOW()` | `Value::Timestamp` |
| `TXID` | the number of a transaction (see Transactions); written only as a bound `Value::TxId` | `Value::TxId` |
| `JSON` | a JSON value, written as quoted text; the value is kept, not the text's spacing | `Value::Json` |
| `VECTOR(n)` | a vector of exactly `n` finite numbers, with `n` from 1 to 65,536, each kept as an `f32` (a column declared `SQ8` keeps a rounded vector, see the paragraph on quantization under Vector search), written `[0.1, 0.2, 0.3]`; searched with `<=>` | `Value::Vector` |

A value must be of its column's type: text into an `INTEGER` column is refused, and so is NULL
into a `NOT NULL` column, on `INSERT` and on `UPDATE` alike. A whole number is accepted into a
`REAL` column.

## Declaring a table and its rules

A table declares what its rows must obey, and every write is checked against it, whoever makes
the write. The shell prints each statement's answer; these statements declare two tables, one
following the other:

```sql
CREATE TABLE docs (
  id INTEGER PRIMARY KEY,
  title TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'live'
) STATE MACHINE (status: live -> [stale, gone], stale -> [live, gone]);

CREATE TABLE chunks (
  id INTEGER PRIMARY KEY,
  doc_id INTEGER REFERENCES docs(id) ON STATE stale PROPAGATE SET stale,
  status TEXT NOT NULL DEFAULT 'live'
) STATE MACHINE (status: live -> [stale], stale -> [live]);
```

- **Keys.** `PRIMARY KEY` is written on one column or as a table element over several, and
  `UNIQUE` the same. A table may declare no primary key: it keeps its rows under a hidden key,
  made of the number of the transaction that wrote the row and a count within it, which is not a
  column and which no statement can name. The primary key of a row cannot be changed: an `UPDATE`
  or an upsert that would give the row another one is refused (`ImmutablePrimaryKey`), and one that
  sets the value it already has goes through. A key, a `UNIQUE` rule or an index has a limit on the
  columns it may name, and a row key a limit on its length; a declaration or a write past
  either is refused (`IndexTooWide`, `KeyTooLong`). An index entry is never refused for a long
  value: it keeps the first 256 bytes of a long text and a digest of the whole, and a read checks the
  row, so no answer changes.
- **References.** `REFERENCES parent(column)` on a column, or `FOREIGN KEY (a, b) REFERENCES
  parent(x, y)` over several. The parent's columns must be its primary key or a `UNIQUE` rule, in
  that order, and of the child's types. A reference with a NULL in it is not checked.
  There is no `ON DELETE`, `ON UPDATE` or `CHECK`; what a change in a parent does to its children
  is `PROPAGATE`.
- **`IMMUTABLE`** on a table: rows are inserted once and never updated or deleted. On a column:
  it is set when the row is inserted and never changed.
- **`STATE MACHINE (column: from -> [to, ...])`**: an `UPDATE` may move the column only along a
  listed arrow. A state with no list is a state a row cannot leave. A new row may start in any
  state. A state machine over a column that is `IMMUTABLE` or part of the `PRIMARY KEY`, or on a
  table that is `IMMUTABLE`, is refused when the table is declared, since no update could ever
  move the state.
- **`DAG ('edge_type', ...)`** is for a table of edges, one with `source_id UUID`,
  `target_id UUID` and `edge_type TEXT`: an edge of a listed type that would close a cycle is
  refused, by the statement that writes it and again at commit.
- **`PROPAGATE`**: when a row enters a state, the rows that reference it (`ON STATE s PROPAGATE
  SET t` on the reference), or the rows at the other end of its edges (`PROPAGATE ON EDGE`), are
  moved to another state in the same statement, along their own state machines. A table that
  declares `PROPAGATE ON EDGE` also needs `id UUID`. `MAX DEPTH n` bounds how many steps a change is
  followed from the row the statement changed (edges for `PROPAGATE ON EDGE`, references for `ON
  STATE`), 10 when not written; `ABORT ON FAILURE` refuses the whole statement when a row cannot move, where otherwise that row
  stays.
- **`PROPAGATE ON STATE s EXCLUDE VECTOR`** keeps the vector of a row in state `s` out of every
  vector index and every count of `SHOW VECTOR_*`. A `SELECT` that uses `<=>`, `@@`, `<@>` or
  `best_match` on the table leaves out the rows in that state, unless its `WHERE` or `ON` names the
  state with `=` or `IN`, alone or joined by `AND` and `OR`: inside `NOT (..)` or `(..) = FALSE` it
  is not named; `@@` in a write reaches the rows in every state. The clause is refused on a table with no state machine, and
  naming a state the machine does not have.

Run in the shell, the rules answer as they are broken (`chunks` row 12 names a document that is
not there; `docs` row 1 is moved to `stale`, and its chunks follow):

```text
contextdb> INSERT INTO docs (id, title) VALUES (1, 'plan');
ok (rows_affected=1)
contextdb> INSERT INTO chunks (id, doc_id) VALUES (10, 1), (11, 1);
ok (rows_affected=2)
contextdb> INSERT INTO chunks (id, doc_id) VALUES (12, 99);
Error: foreign key violation: chunks (doc_id) = (99) has no row in docs
contextdb> UPDATE docs SET status = 'stale' WHERE id = 1;
ok (rows_affected=1)
contextdb> SELECT id, status FROM chunks ORDER BY id;
+----+--------+
| id | status |
+----+--------+
| 10 | stale  |
| 11 | stale  |
+----+--------+
(2 rows)
contextdb> UPDATE docs SET status = 'gone' WHERE id = 1;
ok (rows_affected=1)
contextdb> UPDATE docs SET status = 'live' WHERE id = 1;
Error: invalid state transition of docs.status: gone -> live
contextdb> DELETE FROM docs WHERE id = 1;
Error: foreign key violation: docs is still referenced by chunks (doc_id) = (1)
```

**If you know Postgres.** A reference is checked when the transaction commits, not when the
statement ends, as if every one were `DEFERRABLE INITIALLY DEFERRED`; in the shell, where a
statement is its own transaction, the two come to the same. Postgres changes a primary key and
contextdb refuses to: `DELETE` the row and `INSERT` it again. A `UNIQUE` rule is judged when the
statement ends, as the SQL standard says: an `UPDATE` that swaps two values or shifts a run of
them succeeds, where Postgres decides by the order it visits the rows unless the rule is
declared `DEFERRABLE`; two rows left with one value are still refused. An index
name that begins `__pk_`,
`__unique_`, `__fk_`, `__graph_` or `__retain_` is the engine's, and is refused for an index of yours
(`ReservedIndexName`).

## Writing rows

`INSERT`, `UPDATE` and `DELETE` check, before they change anything: the type of each value, `NOT
NULL`, the key, every `UNIQUE` rule, and the rules of the table above. A statement that breaks one
is refused, names the table, the column or rule and the value, and changes nothing. In a transaction it
leaves the transaction usable.

For the following refusals, first declare and seed this example table:

```sql
CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE, born INTEGER);
INSERT INTO people VALUES (1, 'ada', 1980);
```

<!-- enforced by: every_script_gives_its_expected_output -->

```text
contextdb> INSERT INTO people (id, name) VALUES (2, 'ada');
Error: unique constraint violation: people (name) = (ada)
contextdb> INSERT INTO people (id, name, born) VALUES (3, 'bob', 'x');
Error: column type mismatch: people.born expected INTEGER, got Text
contextdb> INSERT INTO people (id) VALUES (4);
Error: column people.name is NOT NULL
contextdb> INSERT INTO people (id, name, name) VALUES (5, 'c', 'd');
Error: name is named twice as a column people is written in
```

`INSERT ... ON CONFLICT (columns) DO UPDATE SET ...` requires the columns of the primary key
or a `UNIQUE` rule. It updates the conflicting row under the usual `UPDATE` rules, including
`IMMUTABLE` and any state machine. `ON CONFLICT (columns) DO NOTHING` skips a proposed row if
it conflicts on the named key or rule. If that key is free, the usual insert rules apply.
`ON CONFLICT DO NOTHING` skips a row on any primary-key or `UNIQUE` conflict. Skipped rows leave
existing rows untouched, contribute zero to the affected row count, fire no insert or update
triggers, and save no row events. `EXCLUDED` and `RETURNING` are unsupported.

A refusal that depends only on the declaration (the table is not there, the table is
`IMMUTABLE`) comes before one that depends on the rows. Each refusal is its own kind of
`contextdb::Error`, listed on the type.

**If you know Postgres.** A table with no primary key keeps its rows under the hidden key, so
the same row written twice is two rows, and a refusal about a row cannot name a key.

## Transactions

`db.execute` is a transaction of one statement: when it returns, the change is on disk.
`db.transaction()` begins a longer one. Its statements see what it has written and nobody else
does until `commit` returns; dropping it, or `rollback`, discards it. A statement of it is
refused at once for a type, `NOT NULL`, a key too long, a taken key or `UNIQUE` value,
`IMMUTABLE`, the state machine, a cycle and a partition limit, and the transaction goes on; a
reference, a guarded row and a clash with another commit are refused by `commit`, which
writes nothing and ends the transaction.

A refused growth writes nothing and leaves the store usable; a failed write or sync, or a write to
the file that panicked part way, makes the handle refuse every call that reads or writes the store (the
panic with `CommitNotFinished`), and after
closing and reopening, the store shows the state before or after that commit.

Small writes that come at the same time share one wait for the disk, and each returns once its own
change is on it. For that wait up to 1 MiB of the file is kept free. When no room is found to end
that wait, the writes whose changes are waiting return `CommitNotFinished` and the store stays
usable. Those changes are saved by the next commit that finds room, or when the store is closed if
there is room by then; otherwise they are gone.

Two open transactions that take the same key, the same `UNIQUE` value, or change the same row do
not wait for each other: the first to commit wins, and the other's `commit` is refused. The
refusal is the kind the clash is: `UniqueViolation` for a key or a `UNIQUE` value,
`ConditionalUpdateConflict` for a row changed meanwhile. This program runs the clashes:

```rust,no_run
use contextdb::{params, Database, Value};

fn main() -> contextdb::Result<()> {
    let db = Database::open("./accounts")?;
    db.execute(
        "CREATE TABLE accounts (id INTEGER PRIMARY KEY, owner TEXT NOT NULL UNIQUE)",
        &params! {},
    )?;

    // Two transactions begin together and both take key 1.
    let first = db.transaction()?;
    let second = db.transaction()?;
    first.execute("INSERT INTO accounts VALUES (1, 'ana')", &params! {})?;
    second.execute("INSERT INTO accounts VALUES (1, 'bo')", &params! {})?;
    first.commit()?;
    match second.commit() {
        Ok(_) => println!("second committed"),
        Err(error) => println!("second: {error}"),
    }

    // One that takes a key and gives it up again, while another handle takes it.
    let tx = db.transaction()?;
    tx.execute("INSERT INTO accounts VALUES (2, 'cy')", &params! {})?;
    tx.execute("DELETE FROM accounts WHERE id = 2", &params! {})?;
    db.execute("INSERT INTO accounts VALUES (2, 'cy')", &params! {})?;
    match tx.commit() {
        Ok(_) => println!("third committed"),
        Err(error) => println!("third: {error}"),
    }

    // A transaction that declares a table writes no rows.
    let tx = db.transaction()?;
    tx.execute("CREATE TABLE extra (id INTEGER PRIMARY KEY)", &params! {})?;
    match tx.execute("INSERT INTO accounts VALUES (3, 'di')", &params! {}) {
        Ok(_) => println!("wrote"),
        Err(error) => println!("declaring: {error}"),
    }
    tx.rollback();

    // A guard: this commit stands only while account 1 is still owned by ana.
    db.execute("CREATE TABLE stamped (id INTEGER PRIMARY KEY, at TXID)", &params! {})?;
    let tx = db.transaction()?;
    let held = tx.guard_row_conditions(
        "accounts",
        "id",
        &Value::Int64(1),
        &[("owner".to_owned(), Value::Text("ana".to_owned()))],
    )?;
    // A TXID column takes the transaction's own number.
    tx.execute(
        "INSERT INTO stamped VALUES (1, $at)",
        &params! { "at" => Value::TxId(tx.id()) },
    )?;
    println!("guard holds now: {held}");
    db.execute("UPDATE accounts SET owner = 'ana2' WHERE id = 1", &params! {})?;
    match tx.commit() {
        Ok(_) => println!("fourth committed"),
        Err(error) => println!("fourth: {error}"),
    }

    let found = db.execute("SELECT id, owner FROM accounts ORDER BY id", &params! {})?;
    println!("{} rows", found.rows().len());
    db.close().map_err(contextdb::CloseError::into_error)
}
```

It prints (`./accounts` must not exist):

```text
second: unique constraint violation: accounts (id) = (1)
third: conditional update conflict: 1 staged update(s) no longer matched at commit
declaring: a transaction either declares tables or writes rows: commit this one and run the statement in the next
guard holds now: true
fourth: conditional update conflict: 1 staged update(s) no longer matched at commit
2 rows
```

- A transaction either declares (`CREATE`, `ALTER`, `DROP`) or writes rows, not both: the
  statement that would mix them is refused (`MixedSchemaAndRowWrite`), in either order, and the
  transaction goes on. Its declarations commit together and take hold when it commits.
- `Transaction::id()` is the transaction's number, taken when it begins and above every commit
  there is, and `TxId::get()` gives the number. Only the engine makes a `TxId`; one read back
  from JSON is not proof the store issued it. A `TXID` column holds such a number, bound as
  `Value::TxId`; SQL has no `TXID` literal, and a number above the transaction's own is refused
  (`TxIdOutOfRange`). The commit
  carries the transaction's number, or the next after the newest commit when another commit
  overtook it.
- `Transaction::guard_row_conditions(table, key_column, &key, &[(column, value)])` answers
  whether the row `key_column = key` is visible to the handle and holds every value now, and if
  so makes the commit stand only while it still does. Predicate values are coerced to their
  columns' types, with `ColumnTypeMismatch` for incompatible types. A guard writes nothing.
- `SET MEMORY_LIMIT` is not part of a transaction: run inside one, it takes effect and the store
  remembers it at once, and a rollback does not undo it.

**If you know Postgres.** The second of two transactions that clash does not wait for a lock; it
is refused when it commits, and then it has lost everything it wrote, also when it inserted a key
and deleted it again while another commit took the key. A transaction that declares a table
cannot also write rows.

## Definitions

`DatabaseOpenOptions::definition(name, text)` adds declarations as SQL text, with `;` between
them, applied when the store is opened, in the order they were added; `name` is what a refusal
calls the text, and `contextdb --write --definition <file>` gives a file. A definition holds
`CREATE TABLE`, `CREATE INDEX`, `CREATE FUNCTION`, `CREATE TRIGGER`, `CREATE EVENT TYPE`,
`CREATE SINK`, `CREATE ROUTE` and `CREATE SCHEDULE`. A declaration the store already holds is left
alone. A table or an index that differs from the store refuses the open. Any other declaration
that differs takes the stored one's place; when two definitions declare it, the one added last
counts, and opening again without the later one puts the earlier one's text back. A declaration
that no definition names stays in the store.

Everything new or replaced is saved in one commit; when nothing is, no commit is made. A refused
statement refuses the open with `DefinitionLineRefused`, which holds the name, the line and the
statement's own error, and text that does not read with `DefinitionRefused`. A refusal for memory, for the disk or by a cancel is its
own kind. None of the declarations and none of their events is then saved, and a store this open
would have created is not left behind; with `Create::Fresh`, the store that was there stays. The
definitions are checked in full before the commit lock is taken, so a refused one deletes no
old event to make room at the disk limit. When two declarations disagree, the refusal names the
later one.
<!-- enforced by: the_camera_walkthrough_runs_from_definitions_with_no_code, a_refused_definition_saves_nothing_and_names_its_file_and_line, declarations_that_depend_on_each_other_are_replaced_together, a_refused_definition_deletes_no_old_event_when_the_store_is_short_of_room -->

In the shell, `--definition <FILE>` requires `--write` and may be given more than once. Each file
is a definition named by its file name without its folder, applied when the store is opened in
the order the options are given, as `DatabaseOpenOptions::definition` applies them; a refusal
names the file and the line (`broken.sql, line 2: ...`) and ends the run with status 1. A
`--definition` without `--write`, a file that cannot be read, or two files of one name end the
run with status 2 before the store is opened.
<!-- enforced by: definition_files_run_the_camera_walkthrough_with_no_rust -->

## Event declarations and transactional triggers

Event types, sinks, routes and schedules are persisted declarations.
`Database::declared_events()` lists triggers, event types, sinks and routes after reopen, for a
handle that is not narrowed; a narrowed one gets `AdminRequired`. `CREATE SINK name` with no
`TYPE` is a callback sink. A commit saves one event for each row a route selects, `row.insert`,
`row.update` or `row.delete`, in the commit's own write; it names every route that selected the
row, and a row no route selects saves nothing. Each sink keeps its own place in that one log, so
a row is stored once however many sinks it goes to.

A row event carries its primary-key columns and lists the columns it leaves in the row as
`omitted_columns`. `EVENT_INLINE_LIMIT` defaults to 1 KiB and applies to the encoded size of
each text or JSON value. `UNLIMITED` carries text and JSON of any size. Vectors are left in the
row unless an event type selecting the change names them with `INCLUDE`, which can also carry
text or JSON above the inline limit. `NOT IN EVENTS` always leaves the column in the row and
adds its name to `omitted_columns`. An event type cannot include an excluded column, and primary
keys and access columns cannot declare `NOT IN EVENTS`. A consumer can use the key to read the
current values it needs.
`INCLUDE` applies to insert, update and delete event types.

A callback sink delivers after commit through the code connected with
`connect_sink(name, principal, deliver)`, which replaces any code connected to that sink. It
returns a `SinkConnection`: `disconnect()` takes the code off again, and dropping the connection
leaves it connected. A sink without code waits at its place without reading its backlog.
`SHOW EVENTS` is the administrative view of the saved log. `connect_sink`
delivers events according to the visibility of its handle and principal.

Each `SinkEvent` carries its `event_id`, whose `commit()` is the commit that saved it. The
event also carries the saved time in `committed_at_ms`, the commit's `cause`, the saved
`route` and `event_type`, and the `payload` available to the sink. `SinkPayload::Row` carries
the table, operation, values by column and `omitted_columns`. `SinkPayload::Purge` carries
the table and primary key.
`SinkPayload::ScheduleDue` carries the schedule name. `SinkSuspended`, `ScheduleSuspended`
and `ScheduleMissed` carry the name and count. These events go only to an administrative connection.

For CloudEvents 1.0, use `urn:uuid:<store UUID>` as `source` and the event ID string as `id`.
Use `event_type` as `type`, convert `committed_at_ms` from milliseconds since the Unix epoch
to RFC 3339 for `time`, and put the serialized payload in `data`. The saved `route` lets a
consumer distinguish deliveries of the same event.

A callback sink uses the row visibility rules of its connection. Delivery checks the saved
access columns before reading the body and rechecks access if another write commits before
admission. If an update moves a row out of the reader's view, the sink receives a delete with
its key alone. If an update moves it into view, the sink receives an insert with the carried
values. A revoked grant can hide an event before delivery. A hidden delivery is settled without
a call, failure or missed-delivery count, and restoring access does not revive it.

`CREATE SINK name FUNCTION f` delivers by running the SQL function `f` in its own transaction,
under the commit lock, with no host code, so it also works in `contextdb --write`. The function
reads the saved row as `$table.column` and runs with the engine's full authority, as `system`.
A selecting route carries the text or JSON its function reads, even over the inline limit,
unless the column declares `NOT IN EVENTS`. Only saved values the function reads are decoded.
When the function reads an omitted vector or excluded column, it gets the row's value by key
as it is when the delivery runs, not as it was at the event's commit. If the row is gone by
then the delivery is missed and the function is not called. A delete route
refuses a function that needs values it would have to read by key.
The function runs under the database writer lock, so keep it small and index the columns it
uses to find rows because a slow update stalls concurrent writers.
Its writes and the sink's position commit together: a delivery is done exactly when its effects
are saved, and a crash before that runs it again. That holds while the event is kept:
retention deletes an event still waiting for a sink with no `MAX_WAITING_BYTES` and counts the
delivery as missed, so declare `MAX_WAITING_BYTES` on a sink whose waiting events must outlast
retention. When the function is refused (a broken rule,
a trigger's veto, a saved row that lacks a column it reads), the earlier commit
stands and the function's writes roll back. `SHOW SINKS` reports `function failed` without the
SQL or the row. A failed delivery still waiting holds up later events for that sink until a retry
succeeds or the delivery ends.
<!-- enforced by: excluded_column_is_fetched_for_a_function_and_invalid_declarations_are_refused, a_function_sink_decodes_only_the_values_it_reads, a_function_sink_commits_its_writes_with_its_bookmark_and_saves_a_refusal_without_its_text, sink_limits_account_for_overflow_and_keep_owed_events_past_retention -->

If the first event will not fit in memory, that sink waits at the event. Later events
keep their order. `sink_metrics(name)` counts these refusals in `memory_refusals`.
A long backlog can be delivered one event at a time under a small memory limit.
<!-- enforced by: an_unloadable_head_holds_later_deliveries_in_order, delivery_reads_a_long_backlog_in_batches_from_the_store_under_a_small_limit -->

`ALTER SINK name SKIP EVENT 'commit.index'` ends the deliveries still waiting at that event,
or only the named route with `ROUTE route`, and counts them as missed. It returns
`SinkNotDeclared` for an unknown sink and `SinkNotAtEvent` if the event or route is
not due there. It requires an administrator, runs alone and saves no event.

`SUSPEND_AFTER_FAILURES n` suspends the sink at its event after `n` consecutive failures.
Only a failure of its code counts. A full disk, an engine error or a lack of memory leaves
the delivery waiting. `ALTER SINK name RESUME` clears the failure count and lets it try again.
Only an administrator can run `RESUME`, as a statement of its own.
Without a suspension limit the sink keeps retrying. A new connection, a changed declaration,
a new function, a seek or an operator skip can start it again before the next poll.
A new event alone cannot shorten a failed delivery's wait.

`connect_sink` on a function sink returns `SinkIsSqlFunction`. A function a sink runs
cannot be dropped (`function 'f' is run by sink 's'; drop or replace the sink first`) until
the sink is dropped or runs another function. If a replacement function would read a row
its routes or triggers do not supply, `CREATE OR REPLACE FUNCTION` refuses the change before
deleting any event for room.

A program's answer counts once it is saved. If the event is lost to overflow or retention
while the code runs, the sink waits for the answer and then discards it. If a save needs
room, the engine keeps the answer and tries to save it again. The shell connects no code.

`DROP SINK` runs only as a statement of its own. Like `PURGE`, it returns
`RequiresStandaloneExecution` inside a transaction or a trigger's save and `StatementInSink`
inside a sink's code. It removes the sink's
place and pending deliveries in its own commit, and disconnects its code, so its function may
then be dropped, and a sink declared again under the name starts at the next event saved for it
with no attempts or failure left over. A `seek_sink` that waits behind the drop is then refused
with `SinkNotDeclared`, even when a sink was declared again under the name meanwhile. Code
connected while the drop runs goes with it and is never connected to the sink declared again,
and a place kept for a sink not declared is damage to `verify`.

Delivery is at least once: a receiver recognises a repeat by `SinkEvent::event_id` and
`SinkEvent::route` together, and one event comes twice when two routes lead to the same sink,
in the order of the routes' names.

`PURGE FROM table [WHERE condition], ...` erases the rows it selects in every table it names,
with their kept versions, their vectors and the payloads of their earlier row events. Each table
it names needs a primary key, and like `DROP SINK` it runs only as a statement of its own.
`PURGE` provides logical erasure within the engine. Forensic deletion requires separate measures,
such as encryption at rest with key erasure. Backups held by the operator require separate removal.
`PURGE` and `DROP TABLE` leave a one-byte tombstone for each row event they erase and keep each
commit's own events. A reference declared `FOLLOWS PARENT PURGE`, after a column's
`REFERENCES table (column)` or a table's `FOREIGN KEY`, makes a `PURGE` of a parent row also
purge the child rows that name it, through every generation, rows deleted earlier included.
A `PURGE` tests a row deleted earlier by its last kept version or, with no version left, by each
of its saved row events, and erases only the events that match. A new row under the key of the
deleted one changes nothing in that: what the deleted row left goes, and the new row stays, with
what is its own, when the condition does not select it. A row that was only changed is tested by
what it is now, not by its earlier versions. The numbers of a vector stay in the index after its
row was deleted or changed, until the index is built anew. No query answers with them. Every
`PURGE`, whatever its condition and whichever handle runs it, erases all of them in each table
that it names or that follows one of these; only under a key that a row has now do they stay while
the table keeps versions of that key. Its count does not include them. Of anything else, a `PURGE`
never erases what a row its handle may not see left behind, except under a key whose own row it
erases. If a saved event of a row deleted earlier omits a column the purge condition names (left
out by `EVENT_INLINE_LIMIT`, `NOT IN EVENTS` or a `VECTOR` column), and none of the parts that AND
joins in the condition is untrue by what the event tells, `PURGE` fails closed and erases that
visible historical copy rather than guessing the missing value or leaving a potentially matching
trace behind. What it erases on such a doubt takes no child rows with it.
`CREATE EVENT TYPE name WHEN PURGE ON table` lets a route deliver `row.purge` for each erased
row, including children that follow its erase. The event carries only the key and the table
name. A purge route takes no `WHERE`. For an earlier row of a
key that a new row has now no such event is saved, as it would name the new row.
<!-- enforced by: a_purge_erases_what_rows_deleted_earlier_left_behind_that_it_selects, a_purge_follows_every_generation_and_every_clause, a_purge_follows_each_value_no_row_holds_and_reads_only_the_keys_it_names, a_purge_is_refused_inside_a_sink, purge_and_drop_table_erase_row_event_payloads_and_keep_the_commit_and_schema_events, every_script_gives_its_expected_output -->

`EVENT_RETENTION_SIZE` defaults to 64 MiB and `EVENT_RETENTION_AGE` to 7 days. The log removes
old events when either limit is exceeded, oldest first, and `UNLIMITED` disables the named
limit. A sink with `MAX_WAITING_BYTES` holds the events still waiting for it past retention while
other old events can be deleted. At the disk limit only events waiting for a `'refuse-writes'`
sink are held back. A sink with no declared byte limit holds nothing back. Age is read from
the open's clock, the host's unless `DatabaseOpenOptions::clock` gives another, so a forward
jump of that clock ages every saved event at once; an edge device without a trusted clock can
`SET EVENT_RETENTION_AGE UNLIMITED` and bound the log by `EVENT_RETENTION_SIZE` alone.
<!-- enforced by: sink_limits_account_for_overflow_and_keep_owed_events_past_retention, age_retention_removes_old_unpinned_events_but_keeps_owed_ones, writes_skip_pinned_events_between_expirations_and_unrelated_deliveries, every_script_gives_its_expected_output -->

A write that feeds a sink with `MAX_WAITING_BYTES` enforces that sink's limit even when the log
has room. The default `'drop-oldest'` policy discards the sink's oldest waiting deliveries until
they fit, recording the gap while keeping the events for other sinks. `'refuse-writes'` requires
a byte limit and refuses a write that would exceed it with `SinkBacklogFull`; purge events
can still be saved. `CREATE OR REPLACE SINK` keeps the sink's place and refuses a switch
between a callback and a SQL function while deliveries are waiting. A new waiting limit
takes effect on the next write that feeds the sink. A new suspension limit applies to the
next failure, including an answer to a call already out. `SUSPEND_AFTER_FAILURES` takes
a positive count. Setting changes require an admin and save a `setting.set` event.

`seek_sink(name, Some(event_id))` sends a sink back or forward to hand it its
events from that one on, and `seek_sink(name, None)` from the oldest kept; a place before the
oldest event kept is refused with `HistoryTrimmed`, one past the newest with
`EventNotSaved`, and any place in an empty log with `LogEmpty`.
`SHOW SINKS` prints, for each declared sink, `name`, `type` (`callback` or `function`),
`connected` (false for a function sink, NULL without live connection data),
`next_event`, `waiting` (the deliveries still waiting
for it), `last_delivered_at`, `attempts` (of its oldest pending delivery, zero with none),
`last_failure` (`transient`, `uncertain`, `function failed` or `code panicked`) and
`missed_before`, where a recorded backlog gap ends. `blocked_on_event` is the oldest
failed event still waiting or NULL. `waiting_bytes` counts the bytes still waiting.
`max_waiting_bytes` and `overflow_policy` give the declared limit and policy.
`missed_deliveries` counts deliveries lost to retention, a sink's byte limit,
an operator skip or the loss of a row the function needed.
`suspend_after_failures` gives the declared failure limit. An omitted limit is NULL.
`failures_in_a_row` counts consecutive failures. `skipped` counts the program's skips.
`last_skip_reason` keeps up to the first 64 bytes of the reason, ending at a character
boundary, until a `PURGE`. `state` is `running`,
`waiting_for_code`, `suspended` or `unknown`. An independent reader gets `unknown`
when no live report is available. A suspension is saved and remains visible after close.
Rust `SinkMetrics` reports `waiting_bytes`, `missed_deliveries`, `missed_before` and
`blocked_on_event` with the same meanings. Its in-memory `entries_examined` diagnostic resets
for the sink after a successful `seek_sink` and on reopen. Failed seeks and `ALTER SINK SKIP EVENT`
preserve it.
`CREATE EVENT TYPE` returns `ReservedEventType` for the reserved name `commit` and names beginning
with `setting.`, `schema.`, `row.`, `sink.`, `schedule.` or `access.`.
<!-- enforced by: a_table_no_route_selects_saves_no_row_event_and_a_pass_reads_none, each_sink_keeps_its_own_place_and_seek_sink_sends_it_back_or_refuses_by_name, a_long_backlog_for_a_sink_with_no_code_is_passed_over_while_a_connected_sink_delivers, purge_and_drop_table_erase_row_event_payloads_and_keep_the_commit_and_schema_events, an_event_type_may_not_take_a_name_the_engine_saves_its_own_events_under, a_function_sink_commits_its_writes_with_its_bookmark_and_saves_a_refusal_without_its_text, a_function_sink_decodes_only_the_values_it_reads, sibling_routes_go_in_name_order_and_a_retry_waits_for_a_later_poll, at_a_full_disk_a_refused_declaration_or_missing_code_deletes_no_saved_event, an_answer_is_saved_when_choosing_for_a_later_sink_fails, a_call_whose_event_is_erased_while_it_runs_is_not_counted_delivered, vacuum_inside_a_sink_does_not_wait_for_the_call, a_pending_delivery_after_a_reopen_is_refused_whole_or_delivered_and_counted, code_disconnected_after_a_delivery_is_chosen_is_not_called, code_replaced_after_each_choice_is_never_called_and_the_job_finishes, a_dropped_sink_leaves_nothing_behind_and_its_name_starts_clean, drop_sink_is_refused_inside_a_transaction_or_a_sinks_code, a_seek_begun_during_a_drop_sink_is_refused_and_makes_no_place, a_seek_whose_sink_was_dropped_and_declared_again_before_it_ran_is_refused, code_connected_during_a_drop_sink_goes_with_it, a_drop_sink_whose_code_disconnects_other_code_when_let_go_returns, a_place_kept_for_a_sink_not_declared_or_counting_past_a_count_is_damage, a_dropped_event_type_another_write_routed_since_is_refused_at_commit, a_kill_while_sql_sinks_deliver_runs_each_delivery_and_tick_exactly_once, a_kill_while_a_sql_sink_streams_its_update_saves_each_delivery_whole_or_not_at_all, skip_and_resume_advance_a_suspended_sink -->


`DROP TRIGGER`, `DROP ROUTE`, `DROP SINK`, `DROP EVENT TYPE` and `DROP SCHEDULE` accept
`IF EXISTS`; `DROP TRIGGER ... ON table` checks that the trigger belongs to that table. A sink a
route sends to, or an event type a route sends, is refused with `DeclarationStillUsed` (`sink 's' is
used by route 'r', so it was not dropped; drop route 'r' first`) until the route is dropped, and the refusal deletes
no saved event for room, also when it comes at the commit of a transaction that another write
overtook with a new route. A schedule an event type uses is refused the same way (`schedule 'b'
is used by event type 'e', so it was not dropped; drop event type 'e' first`). Dropping an event type leaves
the events it saved in the log. A schedule declared
again under the same name replaces its declaration and resets its first due time.
<!-- enforced by: declared_events_and_a_create_tables_table_are_read_from_the_store, every_script_gives_its_expected_output -->

Declare `CREATE TRIGGER name ON table WHEN INSERT` (or `UPDATE` or `DELETE`) and name its code
when the store is opened, with `DatabaseOpenOptions::trigger(name, code)`. The code receives
`(&InSave, &TriggerContext)`, whose `operation` is the change and whose `values` are the row by
column: as the statement left it, or as the DELETE found it. A row inserted and deleted in one
transaction fires neither an INSERT nor a DELETE trigger for that row. A later INSERT of the same
key in that transaction fires the INSERT trigger with the surviving row's values. Triggers fire
at `tx.commit()`, not as each statement runs, over the rows every statement of the transaction
staged, so an `AFTER INSERT` trigger on one table sees rows that a later statement of the same
transaction inserted into another table. `PURGE` fires no triggers. The code uses
`InSave::execute` to write inside the firing transaction with the writing handle's permissions. It runs before
final constraint validation, may supply referenced parents, and cascades up to
`CASCADE_DEPTH_LIMIT`, which defaults to 16. An error, panic or deeper trigger firing
refuses the complete commit. This limit applies to triggers. A sink can feed another
sink at any depth, so make sure the chain of changes can end.
A `SinkEvent` saved by a reaction carries a `CommitCause`. Its `event_id()` names the event
the reaction answered, and `depth()` gives the number of reactions from the independent
write. An independent write has no cause. An open of a store with a trigger whose code
it was not given is refused with `CallbackMissing`, and so is a `CREATE TRIGGER` whose code was
not given. Failure kinds are `TriggerCascadeDepthExceeded`, `TriggerCallbackFailed` for a panic,
or the error the code returned. `InSave` permits SQL only, is neither `Send` nor `Sync`, and
lives only for the call; `SET MEMORY_LIMIT` and control calls are refused.
`declared_events()?.triggers` lists the declarations. Trigger code prepares database rows.
External notifications must wait for durable commit.
<!-- enforced by: trigger_writes_and_the_firing_rows_commit_or_roll_back_together, callback_writes_fire_triggers_through_the_cap_and_refuse_the_whole_commit_beyond_it, a_sql_sink_follows_its_own_reactions_past_the_trigger_limit, a_callback_can_write_past_the_trigger_limit_without_leaking_its_cause -->

A trigger may instead run a function: one `SELECT`, `INSERT`, `UPDATE` or `DELETE` kept under a
name, with no Rust code, so it also runs in `contextdb --write`. The function reads the row that
fired the trigger as `$table.column`; it takes no arguments and may not take the name of a
function built into the engine, such as `count` or `now`. Its text is read and checked when it is
declared, and a trigger names a function that exists, on the table whose row it reads.

```sql
CREATE TABLE camera_checks (id INTEGER PRIMARY KEY, missed_checks INTEGER NOT NULL, notes TEXT);
CREATE FUNCTION fill_camera_note AS 'UPDATE camera_checks SET notes = ''Check camera connection''
  WHERE id = $camera_checks.id AND missed_checks >= 3 AND notes IS NULL';
CREATE TRIGGER note_on_insert AFTER INSERT ON camera_checks FOR EACH ROW
  EXECUTE FUNCTION fill_camera_note();
INSERT INTO camera_checks (id, missed_checks) VALUES (7, 4);
SELECT id, notes FROM camera_checks;
-- id  notes
-- 7   Check camera connection
```

The row and what the function wrote commit together. When the function's statement is refused,
the write is refused with `TriggerFunctionFailed`, which names the trigger, the function and the
statement's own refusal, and nothing of the write is saved; a refusal for memory, for the disk or
by a cancel comes back as its own kind. `CREATE OR REPLACE FUNCTION` changes what the trigger does
for rows written afterwards. `AFTER INSERT OR UPDATE` is refused: AFTER takes one change per
trigger. An `AFTER DELETE` trigger reads the removed row. A guard function can refuse a write:
`SELECT RAISE('not allowed') WHERE ...` refuses it with `TriggerFunctionFailed`, whose cause is
`Raised`. A function a trigger runs cannot be dropped until the trigger is. `SHOW FUNCTIONS` lists each function's `name` and `text`, for a
handle that is not narrowed. A row inserted and then updated in one transaction fires the
table's `UPDATE` triggers.
<!-- enforced by: the_camera_walkthrough_runs_from_definitions_with_no_code, an_update_after_an_insert_of_one_key_fires_the_update_trigger, every_script_gives_its_expected_output -->

`CREATE SCHEDULE beat EVERY 60 SECONDS` needs no code. Its interval must be a whole
number of seconds. When one or more runs are due, the schedule saves one `schedule.due`
event and its next due time together, even with no route. The event names the schedule,
has principal `system` and has body `{}`. `CREATE EVENT TYPE beat_due WHEN SCHEDULE beat`
lets routes send it to sinks. A route from a schedule takes no `WHERE`.
<!-- enforced by: an_event_schedule_saves_one_tick_each_due_time_and_its_routes_deliver_it -->

`CREATE SCHEDULE timer EVERY '10 seconds' EXECUTE CALLBACK advance` runs the code
registered at open with `DatabaseOpenOptions::schedule("advance", code)`. The code is
`Fn(&InSave) -> Result<()> + Send + Sync + 'static`. It uses `InSave::execute` in a
transaction of its own while other writers can still commit. Use `guard_row_conditions`
when a write depends on a row you read. If another write wins the race, the schedule
runs again. A successful run saves the rows, their events and the next due time together.

An error or panic discards the writes and leaves the run due. The schedule tries again
after a poll interval or when its next run falls due. `SUSPEND_AFTER_FAILURES n` stops
it after `n` consecutive failures. `ALTER SCHEDULE timer RESUME` clears the count.
Only an administrator can run `RESUME`, as a statement of its own.
`SHOW SCHEDULES` gives `name`, `state`, `due` in milliseconds, `suspend_after_failures`,
`failures_in_a_row` and `last_failure`. The states have the same meanings as for a sink.
`last_failure` is `code failed`, `code panicked` or `runs missed` when a failure
has been recorded. `SHOW MAINTENANCE_JOBS` gives the full text in this open.

When several runs are due, `MISSED_TICK_POLICY` decides what happens.

- `'skip'` (the default) runs the callback once for all of them.
- `'catch-up'` runs it once for each missed run, the oldest first, as far back as you say:
  `ALL` of them, the newest with `LAST n`, those due in the last `n` seconds with
  `WITHIN n SECONDS`, or with `LAST n WITHIN n SECONDS` those inside both. There is no
  default, so `'catch-up'` alone is refused. How far back is judged anew when each run's
  turn comes: with `WITHIN` no run older than that is ever made, and with `LAST n` a
  schedule is never more than `n` runs behind. A run that is left out is not recorded.
- `'fail-and-audit'` skips the runs and records `runs missed` and a `schedule.missed`
  event with their count.

When the clock is set back, a schedule goes on at its interval, one run at a time. When the
clock is again at the newest due time that ran, only later due times are run, whatever the
policy: no due time runs twice, even if the store was reopened in between. Until then,
however long that is, missed runs are not made up, also after a reopen. The same holds for
a clock that stood ahead and was corrected. `DROP SCHEDULE` and `CREATE SCHEDULE` start the
schedule anew.
<!-- enforced by: catch_up_never_repeats_a_run_when_the_clock_returns_to_the_last_due_time, reopening_while_the_clock_is_behind_preserves_the_newest_run, catch_up_keeps_its_interval_while_the_clock_is_behind -->

Use `WHEN SCHEDULE timer MISSED`, `WHEN SCHEDULE timer SUSPENDED` or
`WHEN SINK name SUSPENDED` in an event type to route these reports.
In `SHOW EVENTS`, `schedule.missed` carries `missed_runs`. Both `sink.suspended`
and `schedule.suspended` carry `failures`.

`DatabaseOpenOptions::without_code()` opens for an administrative tool that does not own the
store's code, as `contextdb --write` does. Its callback schedules wait for code with no due
tick run, advanced or marked missed. Event schedules, SQL triggers and function sinks
still run. A write that needs an unregistered Rust trigger returns `CallbackMissing`.
<!-- enforced by: a_schedule_runs_its_callback_on_any_handle -->

`db.subscribe()?` returns `std::sync::mpsc::Receiver<CommitEvent>` with capacity 1,024;
`db.subscribe_with_capacity(n)?` chooses its capacity (zero means one). Each event has `source`
(`CommitSource::User` for a transaction or `AutoCommit` for an implicit commit), `commit` (the
confirmed lean `TxId`), sorted `tables_changed` and `row_count`. Delivery is best-effort: a full
channel or exhausted notification allowance drops the notification and never blocks the commit.
Up to 64 commits can reach the disk in one wait, and their notifications then come at once.
Receivers should use it to wake and re-query, rather than as a durable event log. A queued
event retains its memory charge until dropped; disconnected channels are removed on publication.
A scoped handle can call `subscribe_commit_ids()` for a `Receiver<TxId>` that holds at most one
confirmed commit number. Use it to wake and re-query under that handle's permissions. The
notification carries no row or table information and writes nothing to disk.

`event_bus_status()?` lists declared event types, routes and sinks, whether each sink has
connected code (`connected`, `None` seen from another program), and its counters. Its `live`
is true when the counts are the running writer's: on a writer handle, or on a session opened through a writer that is still open; it is
false when they are read from the store. `sink_metrics(name)?` returns that sink's confirmed
outcome counters for this open and, in `waiting`, the deliveries still waiting for it, read from its
saved place, so they remain visible after reopen. The full handle has these reports and the
subscriptions carrying `CommitEvent`. `event_bus_status()` also reports
`access_denials_dropped`, the number of refusals the engine had no memory to count.
Each event type names its `source`, and each schedule the `state` that `SHOW SCHEDULES`
gives. A reader in another program goes by what the writer has reported of its jobs.
<!-- enforced by: a_refused_commit_leaves_nothing_and_subscribers_hear_only_after_disk_confirms, a_sink_is_delivered_to_once_for_each_event, a_narrowed_reader_is_told_the_same_whatever_is_done_to_rows_it_may_not_see, scoped_commit_wakeups_coalesce_and_report_only_commit_numbers, events_status_says_what_show_schedules_says, another_program_sees_null_for_connected_in_both_reports, another_program_sees_a_suspended_schedule_in_both_reports, another_program_sees_a_sink_disconnect, another_program_sees_a_disconnect_with_a_response_outstanding -->

### Writing a program sink
A program sink is Rust code of yours that contextdb calls with each event saved for it. Say a program keeps an embedding model in memory, and an agent
hands it each finished turn. The turn is saved, and saving is done at once. The saved turn wakes two sinks: `embed` makes its vector, and `understand`
asks a model what the agent wants. Neither waits for the other, and neither holds up a read or a write. The intent that `understand` saves wakes
`suggest`, which searches for what the next turn may need. Which event goes to which sink is SQL, and is changed without touching the Rust code.
```rust
use contextdb::{Database, DatabaseOpenOptions, SinkError, SinkEvent, SinkPayload, Value, params};
use std::{error::Error, sync::mpsc};

const WIRING: &str = "
    CREATE TABLE turns (id TEXT PRIMARY KEY, agent TEXT NOT NULL, text TEXT NOT NULL);
    CREATE TABLE turn_vectors (turn_id TEXT PRIMARY KEY REFERENCES turns(id), v VECTOR(3));
    CREATE TABLE intents (turn_id TEXT PRIMARY KEY REFERENCES turns(id), intent TEXT NOT NULL);
    CREATE EVENT TYPE turn_saved WHEN INSERT ON turns;  CREATE EVENT TYPE intent_saved WHEN INSERT ON intents;
    CREATE SINK embed SUSPEND_AFTER_FAILURES 5;         CREATE SINK understand;         CREATE SINK suggest;
    CREATE ROUTE to_embed EVENT turn_saved TO embed;    CREATE ROUTE to_understand EVENT turn_saved TO understand;
    CREATE ROUTE to_suggest EVENT intent_saved TO suggest;
";

// Stands for a model in this process, or for a call to a server.
fn embed(text: &str) -> Result<Vec<f32>, String> { Ok(vec![text.len() as f32, 1.0, 0.0]) }

enum Embedded { Saved, Skipped(&'static str) }
fn embed_turn(db: &Database, event: &SinkEvent) -> Result<Embedded, Box<dyn Error>> {
    let SinkPayload::Row { values, .. } = &event.payload else { return Ok(Embedded::Skipped("not a row")) };
    let id = &values["id"];
    loop {
        let found = db.execute("SELECT text FROM turns WHERE id = $id", &params! {"id" => id.clone()})?;
        let Some(Value::Text(text)) = found.rows().first().map(|row| &row[0]) else { return Ok(Embedded::Skipped("turn deleted")) };
        if matches!(text.trim(), "" | "OK") { return Ok(Embedded::Skipped("nothing to embed")) }
        let vector = embed(text)?; // slow, and no transaction is open
        let tx = db.transaction()?;
        if !tx.guard_row_conditions("turns", "id", id, &[("text".to_owned(), Value::Text(text.clone()))])? {
            continue; // the turn has changed since it was read: read it again
        }
        let save = "INSERT INTO turn_vectors (turn_id, v) VALUES ($id, $v) ON CONFLICT (turn_id) DO UPDATE SET v = $v";
        tx.execute(save, &params! {"id" => id.clone(), "v" => vector})?;
        match tx.commit() {
            Ok(()) => return Ok(Embedded::Saved),
            Err(contextdb::Error::ConditionalUpdateConflict { .. }) => {} // it changed just before the save: the same
            Err(error) => return Err(error.into()),
        }
    }
}

fn main() -> Result<(), Box<dyn Error>> {
#     let previous = std::env::current_dir()?;
#     let path = std::env::temp_dir().join(contextdb::Uuid::new_v4().to_string());
#     std::fs::create_dir(&path)?;
#     std::env::set_current_dir(&path)?;
    let mut options = DatabaseOpenOptions::default();
    options.definition("wiring.sql", WIRING);
    let db = Database::open_with_options("./agents", options)?;
    let (tell, told) = mpsc::channel();
    db.connect_sink("embed", None, move |db, event, response| {
        match embed_turn(&db, &event) {
            Ok(Embedded::Saved) => response.success(),
            Ok(Embedded::Skipped(why)) => response.skip(why),
            Err(error) => response.failure(SinkError::Transient(error.to_string())),
        }
        tell.send(()).ok();
    })?;
    for (id, text) in [("t-1", "book a table for four"), ("t-2", "OK")] {
        db.execute("INSERT INTO turns (id, agent, text) VALUES ($id, 'scout', $text)", &params! {"id" => id, "text" => text})?;
        told.recv()?; // only so that this example can print what the sink did
    }
    println!("{} vector", db.execute("SELECT turn_id FROM turn_vectors", &params! {})?.rows().len());
#     assert_eq!(db.execute("SELECT turn_id FROM turn_vectors", &params! {})?.rows().len(), 1);
#     drop(db);
#     std::env::set_current_dir(previous)?;
#     std::fs::remove_dir_all(path)?;
    Ok(())
}
```
In a new folder it prints `1 vector`. `understand` and `suggest` are connected in the same way; until then their events are kept for them.

**Save only if what you read is still so.** `guard_row_conditions` names the row and what you read in it. It answers `false` when the row has changed
already, and the commit is refused with `ConditionalUpdateConflict` when it changes just before the save. Nothing has failed then, so do not say
`failure`: read the row again and start over, as `embed_turn` does.

**`db`** is the store, a `Database` like your own. It reads and writes as the principal that the second argument of `connect_sink` names; `None` is that
of the `Database` the sink is connected through. With a principal it is no administrator, and what needs one answers `AdminRequired`. Use `db`, and
not a clone of your own `Database`: a clone inside the code keeps the store open.

**`event`** says what was saved: `event_id`, `route`, `event_type`, `committed_at_ms`, `cause` and `payload`. The payload of a changed row is
`SinkPayload::Row` with its table, its operation and its values; a value too large to be carried is named in `omitted_columns`, and the row has it.

**`response`** says how it ended. One event is out at a time, and the next one comes when you have said one of these:

| | Say it when | Then |
|---|---|---|
| `response.success()` | the work is done | the next event comes |
| `response.skip("why")` | there is nothing to do, or it can never succeed | the next event comes; `SHOW SINKS` counts it and shows the reason |
| `response.failure(SinkError::Transient(..))` | it did not work, and may work later | the same event comes again after about one `MAINTENANCE_POLL_INTERVAL` |
| `response.failure(SinkError::OutcomeUncertain(..))` | something outside may have been done or not | the same. A panic, or a `response` that is dropped, means this |

You can say it later and from any thread. Move `db` and `response` to where the work goes on, and return:
```rust
# use contextdb::{Database, SinkEvent, SinkError};
# fn understand_turn(_: &Database, _: &(), _: &SinkEvent) -> contextdb::Result<()> { Ok(()) }
# fn register(db: &Database, client: std::sync::Arc<()>) -> contextdb::Result<()> {
db.connect_sink("understand", None, move |db, event, response| {
    let client = client.clone();
    std::thread::spawn(move || match understand_turn(&db, &client, &event) { // your function: asks the model, saves the intent
        Ok(()) => response.success(),
        Err(error) => response.failure(SinkError::Transient(error.to_string())),
    });
})?;
# Ok(())
# }
```
- **contextdb sets no time limit.** Put one on your own call, and say `failure` when it has passed.
- **The code uses the database as any program does,** with every statement and call. While it is being called, five are refused on its thread with
  `StatementInSink`: `PURGE`, `DROP SINK`, `ALTER SINK .. SKIP EVENT`, `REGENERATE STORE_ID` and `Database::seek_sink`.
- **Code that never comes back** holds up its own sink alone. `ALTER SINK embed SKIP EVENT '812.0'` passes over the event, and the sink goes on; so do
  `seek_sink`, new code for the sink, and `DROP SINK` with `CREATE SINK`. The old code runs on beside the new, and its response counts for nothing.
- **Do slow work with no transaction open.** Read, ask the model, then begin the transaction that saves, with the guard in it.
- **An event can come twice,** after a crash or a failure, with the same `event_id` and `route`. Save so that twice is the same as once, as `ON
  CONFLICT .. DO UPDATE` does above, and give the two to a service outside as the key of the request.
- **Failures one after another.** After five, `embed` above is suspended and stands still at its event; `ALTER SINK embed RESUME` starts it again.
  `CREATE EVENT TYPE embed_stopped WHEN SINK embed SUSPENDED` makes an event of it that you can route. Without the clause it tries on.
- **There is nothing to close.** The store closes when your last `Database` goes, whatever the code did with its `db`. Work that is still out then gets
  `StoreClosed` from its next statement, and its event comes again at the next start.

## Who may see and write a row

A handle made with `Database::scoped_with_constraints(contexts, scope_labels, principal)` (or
`scoped_with_contexts(contexts)`) shares the open store and sees, and may write, only the rows
those three allow; `None` declares nothing for that rule; labels are built with
`ScopeLabel::new("a")`. A principal is who the handle acts as, such as `Principal::agent("ann")`
or `Principal::human("bob")`, each returning `Err(Error::PrincipalEmpty)` for an empty name; a
handle with no declared principal (`None`) acts as `Principal::HOST`, and each commit's saved
events name the principal that made it. The engine's own commits name `system`, which no handle
may act as: `Principal::try_from` refuses such a saved principal with `Error::PrincipalSystem`. Such a handle is a `ScopedDatabase`, which is never
administrative: only the full handle `Database::open` gives may run `CREATE`, `ALTER`, `DROP`,
`SET MEMORY_LIMIT`, `SHOW EVENTS`, `SHOW SINKS`, `SHOW FUNCTIONS`, `SHOW SCHEDULES`,
`SHOW MAINTENANCE_JOBS`, `VACUUM` and the two `SHOW VECTOR_*` statements. Only it has
`declared_events`, `set_memory_limit` and `maintenance_jobs`. `SHOW EVENTS`
prints the retained events newest first (default `LIMIT 100`). Its columns are `commit`,
`index`, `at`, `type`, `subject`, `principal`, `caused_by`, `cascade_depth` and `body`.
Every event in a commit shares its cause and depth, which are NULL and zero for an
independent commit. A row change carries `{"row":{...}}` with an `omitted_columns` list when
needed, and a purge carries `{"key":{...}}`. A write refused by an access rule is counted in
memory without delaying the refusal. Maintenance saves one admin-only `access.denied` event
per principal, target and rule, with `{"rule":"...", "count":n}` and no row values. The target
is the table, or the statement when admin access was required. The rules are `context`,
`scope label`, `grant`, `principal` and `admin`. A refused read produces no event, and counts
that were still in memory when the process stopped are lost.
<!-- enforced by: refused_scoped_write_is_recorded_without_row_contents, each_commit_names_its_principal_and_unchanged_declarations_save_no_schema_event -->

`scoped_with_constraints(None, None, None)` sees every row and administers nothing. On this page every `ScopedDatabase`, that
one included, is a narrowed handle; the full handle, and a `ReadSession` opened by path that
declares no Contexts, labels or principal, are unnarrowed. A handle made from a
narrowed handle keeps the Contexts and labels both name and the principal the first had, and a
transaction begun on a narrowed handle is narrowed the same way.

A table opts in by declaring a column:

- `CONTEXT_ID` on a `UUID` column: a row belongs to the Context it holds, and a handle narrowed
  to Contexts reads and writes only rows of those.
- `SCOPE_LABEL ('a', 'b')` on a `TEXT` column: a row written must carry one of the listed labels
  and a label the handle holds; it hides no row. `SCOPE_LABEL_READ ('a') WRITE ('a', 'b')` hides
  rows as well: a handle that holds labels reads the rows whose label is on the read list and
  one it holds, and a row with no label is hidden from it; it writes under the write list.
- `ACL REFERENCES grants(acl_id)` on a `UUID` column: a row is shown to a principal that holds a
  grant for its `acl_id`. A grant is a row of the table `grants` whose `acl_id` equals the row's
  access ID and whose `issuer` and `subject` (both TEXT) equal the issuer and name of the
  handle's principal exactly; the grant row has to be visible to the handle too. Any issuer
  works the same way: `Principal::agent("ann")` matches `('agent', 'ann')`,
  `Principal::human("bob")` matches `('human', 'bob')`, and
  `Principal::of(Subject::id("service", "billing")?)` matches `('service', 'billing')`. A
  principal made with `Principal::delegated` is matched by its actor, not by whom it acts for.
  A grant table that is missing or lacks one of those three columns, or has one of the wrong
  type, refuses a handle that needs grants (`GrantTableNotFound`, `GrantColumnNotFound`,
  `GrantColumnType`), for reads and writes alike. A handle that declares no principal (`None`), no Contexts and no labels skips
  grants. A handle that declares Contexts or labels needs a principal with an issuer and a name:
  with `None` it is refused with `PrincipalRequired`. `Some(Principal::HOST)` has neither, so it
  is refused the same way, with or without Contexts or labels.

What a narrowed handle gets:

- A list read (a scan, a range, a count) leaves hidden rows out, and says nothing of them.
- A `SELECT` of one table that names one row whole, by its primary key or every column of a
  `UNIQUE` rule (`=` a value, a `$name` or a `(SELECT ...)`; not `IN`, and not `OR` between
  different rows, though `id = 2 OR id = 2` names one), is refused when that row is hidden and
  the rest of the filter holds for it, by the rule that hid it: `ContextScopeViolation`,
  `ScopeLabelViolation`, `AclDenied`, or `PrincipalRequired` for a table that wants a principal
  and got none. That tells "not yours" from "not there", which is an empty answer; the sentence
  never carries a value or a number of the hidden row. A hidden row your conditions do not
  select is simply not there: `WHERE id = $1 AND context_id = $ctx` over a row of another
  Context answers nothing. The answer is the same whichever index reads the table, and under
  every `USE VECTOR` mode the handle may run, its distance bound included; a vector find left
  none of the handle's Contexts, by its filter or a handle given none, finds nothing. A `JOIN`
  reads each of its tables as a list and leaves a hidden row out, even one its filter names by
  key; a `(SELECT ...)` in it is a `SELECT` of its own.
  A `GRAPH_TABLE` whose filter names one start node by `id` with `=` (a value,
  a `$name` or a `(SELECT ...)`) is refused likewise when the node is hidden; a list of starts
  (`IN`, `OR`) leaves the hidden node out and answers the rest, and NULL names no start.
- An `UPDATE` or `DELETE` changes no row the handle cannot see, and says it changed none; an
  `INSERT` or `UPDATE` that would put a row outside the handle's Contexts, labels or grants is
  refused by the same kinds, and so is a statement whose `PROPAGATE` would move a row the handle
  may not write.
- The statements named above as the full handle's reach every Context at once and are
  refused with `AdminRequired`, naming the statement.
  The answer, the refusals and `explain` of a narrowed handle do not depend on the counts,
  vectors or index state of data it may not see, so the state of the index is neither printed
  nor used to choose an answer on a shared partition. `INDEXED` is served only where the
  declaration and narrowing prove that the selected partitions are wholly visible to the
  handle: its Context column must lead the partition key, and no label or access rule may hide
  rows in them. Otherwise `VectorIndexedNarrowed` refuses the request; use `AUTO` or `EXACT`.
  Its `explain` of a search prints the declaration lines (`search`, `requested_mode`
  as declared), `filter_path`, `by_words` and `recovery`, and no `resolved_mode`, `key`, partition, `route`,
  `filter_route`, `direct_cost` or `walk_cost` line, and a `refusal` line only for the refusal above, which the handle alone decides. The work counters a result carries (`rows_examined`,
  `distance_evaluations`) count only rows the handle may see that the statement read, including reads for writes.
  A narrowed search counts only comparisons of visible stored rows. It receives no
  store-wide work totals or maintenance counts, and `QueryResult::peak_bytes()` is `None`,
  including for `SHOW MEMORY_LIMIT`; that statement still returns its own handle limit.
  <!-- enforced by: a_narrowed_reader_is_told_the_same_whatever_is_done_to_rows_it_may_not_see -->

```rust,no_run
use std::collections::BTreeSet;

use contextdb::{params, ContextId, Database, Principal, Uuid};

fn main() -> contextdb::Result<()> {
    let db = Database::open("./reports")?;
    db.execute(
        "CREATE TABLE grants (id INTEGER PRIMARY KEY, issuer TEXT, subject TEXT, acl_id UUID)",
        &params! {},
    )?;
    db.execute(
        "CREATE TABLE reports (id INTEGER PRIMARY KEY, context_id UUID CONTEXT_ID,
                               acl_id UUID ACL REFERENCES grants(acl_id), body TEXT)",
        &params! {},
    )?;
    let (mine, theirs, key) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
    db.execute(
        "INSERT INTO grants VALUES (1, 'agent', 'reader', $key)",
        &params! { "key" => key },
    )?;
    for (id, context) in [(1_i64, mine), (2, theirs)] {
        db.execute(
            "INSERT INTO reports VALUES ($id, $context, $key, 'text')",
            &params! { "id" => id, "context" => context, "key" => key },
        )?;
    }

    let contexts = BTreeSet::from([ContextId::new(mine)]);
    let agent = db.scoped_with_constraints(
        Some(contexts),
        None,
        Some(Principal::agent("reader")?),
    );
    let list = agent.execute("SELECT id FROM reports", &params! {})?;
    println!("a list read: {} row", list.rows().len());
    for sql in ["SELECT body FROM reports WHERE id = 2", "DELETE FROM reports WHERE id = 2"] {
        match agent.execute(sql, &params! {}) {
            Ok(result) => println!("{} rows changed", result.rows_affected()),
            Err(error) => println!("{error}"),
        }
    }
    if let Err(error) = agent.execute(
        "INSERT INTO reports VALUES (3, $other, $key, 'text')",
        &params! { "other" => theirs, "key" => key },
    ) {
        println!("{error}");
    }
    if let Err(error) = agent.execute("DROP TABLE reports", &params! {}) {
        println!("{error}");
    }
    let nobody = db.scoped_with_contexts(BTreeSet::from([ContextId::new(mine)]));
    if let Err(error) = nobody.execute("SELECT id FROM reports", &params! {}) {
        println!("{error}");
    }
    drop((agent, nobody));
    db.close().map_err(contextdb::CloseError::into_error)
}
```

It prints (`./reports` must not exist):

```text
a list read: 1 row
context scope violation: this row of reports is outside the Contexts this handle was given
0 rows changed
context scope violation: this row of reports is outside the Contexts this handle was given
DROP TABLE reaches every Context, label and principal: run it through the handle that declared no narrowing
table reports is access-controlled: read it through a handle that names a principal
```

**If you know Postgres.** This is not row-level security, which leaves a hidden row out of every
read, a `SELECT` by key included.

## Changing a table

```text
contextdb> ALTER TABLE docs ADD COLUMN owner TEXT DEFAULT 'nobody';
ok (rows_affected=0)
contextdb> SELECT id, owner FROM docs;
+----+--------+
| id | owner  |
+----+--------+
| 1  | nobody |
+----+--------+
(1 row)
contextdb> ALTER TABLE docs RENAME COLUMN title TO heading;
ok (rows_affected=0)
contextdb> ALTER TABLE docs RENAME COLUMN id TO ident;
Error: column 'docs.id' is in the PRIMARY KEY, which stays as the table declared it, so it is neither dropped nor renamed
contextdb> CREATE INDEX docs_by_heading ON docs (heading);
ok (rows_affected=0)
contextdb> ALTER TABLE docs DROP COLUMN heading;
Error: column docs.heading is used by the index docs_by_heading
help:  drop the index first, or write CASCADE
contextdb> ALTER TABLE docs DROP COLUMN heading CASCADE;
+-----------------+
| dropped_indexes |
+-----------------+
| docs_by_heading |
+-----------------+
(1 row)
contextdb> DROP TABLE docs;
Error: table 'docs' is referenced by table 'chunks', so it was not dropped
help:  drop table 'chunks' first
```

- `ADD COLUMN` writes no row again: a row written before it reads the column's `DEFAULT` (NULL
  without one). A `NOT NULL` column added to a table that has rows needs a `DEFAULT`.
- `DROP COLUMN` is `RESTRICT` unless `CASCADE` is written: a column an index names is refused,
  and `CASCADE` drops those indexes and reports them. The column's bytes leave the store at the
  commit.
- A column is neither dropped nor renamed while the table is declared by it: a column of the
  primary key, an `IMMUTABLE` column, a vector column's `PARTITION_KEY`, the three columns of a
  table of edges that has a `DAG`, or a column a rank policy reads. `CASCADE` does not lift that.
- `RENAME COLUMN` carries the column's indexes and its vectors with it.
- `SET RETAIN`, `SET HISTORY`, `SET SYNC`, `SET SYNC CONFLICT` and `SET MAINTAIN COUNT` replace
  that clause; `DROP RETAIN` takes `RETAIN` off. No statement removes a `HISTORY` clause: `SET
  HISTORY ALL` is the way back. A new set of counts is installed whole or not at all.
- `ALTER COLUMN v SET MAX_PARTITIONS m`, `SET SEARCH_MODE mode`, `SET INDEXING_THRESHOLD a` and
  `SET COMPACTION ...` change a `VECTOR` column; `DEFAULT` after `INDEXING_THRESHOLD` or
  `COMPACTION` puts back the default.
- `DROP TABLE` refuses a table another table references, and `DROP INDEX name ON table` names
  the table, because two tables may use one index name. `IF EXISTS` makes a missing table or
  index a no-op.

**If you know Postgres.** A key column can be neither renamed nor dropped, and `DROP COLUMN`
refuses where Postgres drops an index silently.

## Reading a table's rules back

`Database::declaration(table)` returns the declaration as text, the same text `.schema` prints, and
declaring that text again declares the same table. `Database::table_meta(table)` returns it as a
value: `columns` (each with its name, type, `nullable`, `primary_key`, `unique` and default), `unique_constraints`,
`indexes`, `immutable`, `state_machine`, `dag`, `retain`, `history`, `sync`, `conflict` and
`kept_counts`, `edge_discard`, `propagation_rules`, `vectors`, `scope_label`,
`propagate_edges` and `exclude_vector_states`. The type is `#[non_exhaustive]`. Each vector
option gives the column, partition key, partition cap, mode and quantization; indexing thresholds
and compaction clauses, plain references, rank policies, delivery manifests, Context and ACL
rules remain in the text `declaration` returns. `scope_label` is a column name and
`ScopeLabels { read, write }`: when `write` is `None`, the list stored in `read` is the
single-list, write-only rule and hides no rows. With `write: Some(...)`, `read` is the read
allowlist and `write` is the write allowlist. Metadata and audit reads use the reader memory limit
and its bounds, as statement reads do.
<!-- enforced by: table_meta_gives_each_tables_rules -->

```rust,no_run
use contextdb::{params, Database};

fn main() -> contextdb::Result<()> {
    let db = Database::open("./docs")?;
    db.execute(
        "CREATE TABLE docs (a INTEGER, b TEXT, PRIMARY KEY (a, b), note TEXT)
         RETAIN 30 DAYS SYNC OFF",
        &params! {},
    )?;
    let meta = db.table_meta("docs")?;
    for column in &meta.columns {
        println!("{}: nullable {}", column.name, column.nullable);
    }
    println!("retain: {:?}", meta.retain);
    println!("sync: {:?}", meta.sync);
    println!("state machine: {:?}", meta.state_machine);
    println!("{}", db.declaration("docs")?.as_str());
    db.close().map_err(contextdb::CloseError::into_error)
}
```

It prints (`./docs` must not exist):

```text
a: nullable false
b: nullable false
note: nullable true
retain: Some(Retain { count: 30, unit: Days, sync_safe: false })
sync: Some(Off)
state machine: None
CREATE TABLE docs (
  a INTEGER,
  b TEXT,
  note TEXT,
  PRIMARY KEY (a, b)
) RETAIN 30 DAYS SYNC OFF;
```

`table_meta` reports every column of the primary key as not nullable, however the key was
written.

## Word search

[Search](https://github.com/context-graph-ai/contextdb/blob/HEAD/docs/search.md) shows every kind of search and which question it answers, and the
[search skill](https://github.com/context-graph-ai/contextdb/blob/HEAD/skills/search/SKILL.md) has the statement for each kind of question.

- **`body @@ 'words'`** is TRUE for a text that has all the words, whole, in any order and in upper
  or lower case; `plainto_tsquery('words')` behind `@@` is the same, and `phraseto_tsquery('words')`
  asks for them side by side and in this order. Both take only the words (`TakesOnlyWords`): the word
  index has the language. A code, pieces joined by one of `-`, `_`, `.`, `'`, `/` and `:` with a
  digit among them, is found whole and by each piece. NULL on either side gives NULL. `@@` needs no
  index and stands wherever a condition does, in a write too.
- **`body <@> 'words'`** says how well a text fits the words: a `REAL` below 0, less is better, NULL
  for a text with none of them. A word that few texts have counts for more. It needs a word index on
  the column (`NoSingleWordIndex`), and its words are a text in quotes or a `$name`
  (`FitWordsNotFixed`).
- **`best_match(clue, ...)`** makes one order out of `<@>`, `<=>`, conditions and `<->`. A condition
  and a `<->` lift only the rows among the 100 nearest of a vector clue or the 2,000 best of a word
  clue. It is a whole item of the select list or a whole sort key (`FunctionMisplaced`); out of a
  `WITH` it is a number like any other. In a write it is refused, as `<@>` is (`NotSupportedInWrite`).
- **The word index**, `CREATE INDEX name ON table USING WORDS (column)`, is over one `TEXT` column,
  which has one at most (`WordIndexColumnInvalid`). With a `LANGUAGE`, `@@` and `<@>` find a word in
  its other forms: in `english`, `refund` finds `refunded`. Without one, words are found as written.
- **What is read.** For an `@@` that `AND` joins to the rest of a `WHERE`, no row in the index is read
  that lacks one of its words, unless the rest leaves fewer than 100 rows. A `COUNT(*)` by the `@@`
  alone reads only the texts that wait to be put into the index. A page by `<@>` or `best_match`
  reads only the rows that can still come onto it when the `SELECT` begins its `ORDER BY`
  with it, ascending, has a `LIMIT` and reads one table, without `JOIN`, `UNION`, `GROUP BY`,
  `DISTINCT` or `ROW_NUMBER()`, and no condition or sort key can fail; otherwise it reads every row
  that passes `WHERE`. A long page reads them all too: one that ends past row 50,000, or as soon as
  looking for the few would cost more, as where very many rows fit alike. The index serves no reader
  whose rows a label or a grant decides on. `EXPLAIN` says which it is.

## Vector search

A `VECTOR(n)` column is searched by ordering its rows by their distance from a vector and
taking the first `k`:

```sql
CREATE TABLE notes (id INTEGER PRIMARY KEY, embedding VECTOR(3));
INSERT INTO notes (id, embedding) VALUES (1, [1.0, 0.0, 0.0]);
INSERT INTO notes (id, embedding) VALUES (2, [0.0, 1.0, 0.0]);
SELECT id, embedding <=> [1.0, 0.0, 0.0] AS distance
FROM notes ORDER BY distance LIMIT 10;
-- id  distance
-- 1  0.0
-- 2  1.0
```

- `embedding <=> $q` is the cosine distance between the row's vector and `$q`, a `REAL`. Lower
  is closer: 0 for vectors that point the same way, 1 for vectors at a right angle, 2 for
  opposite ones, as Postgres with pgvector reads the operator. Rows come nearest first, and
  rows at the same distance in primary-key order.
- `<=>` is an ordinary SQL expression: in `WHERE` it filters rows as the table is scanned, while
  `ORDER BY column <=> vector LIMIT k` is the nearest-row search, which the column's vector index
  can answer; it can also give the nearest rows to a [`best_match`](#word-search) with a `LIMIT`.
- A search returns the columns the statement wrote and no other. To get a row's distance, write
  the expression in the select list, alone or inside another expression, and name it as you
  like: `1 - (embedding <=> $q) AS similarity` is a similarity. `ORDER BY` takes the expression
  itself or the name the select list gives it.
- The vector on the right is a `$name` bound to a `Vec<f32>`, a literal `[1.0, 0.0, 0.0]`, or
  the same as quoted text, `'[1, 0, 0]'`. It has the column's dimension and finite numbers.
- A number, in a vector or anywhere else, is read as Postgres reads one: `42`, `3.5`, `4.`,
  `.001`, `5e2` and `1.925e-3` are all numbers, so a vector the shell prints with an exponent
  pastes back as it is. Hexadecimal, underscores and a leading `+` are not read.
- `WHERE` is applied first: the answer is the `k` nearest of the rows that pass it. A row whose
  vector is NULL is in no answer of a search. The distance to a vector of all zeros is 1.
- How much of the column a search compares with `$q` is the search's mode: `EXACT` compares
  every stored vector and returns the true nearest rows; `INDEXED` chooses among them through
  the column's index (a narrowed handle needs wholly visible partitions, as described above); `AUTO`, the default, is `EXACT` until a column is large and then uses the
  index (the paragraph on modes below).

Vectors are compared by `<=>`, cosine, alone: pgvector's `<#>` does not read, and `<->`, which
compares numbers and times, refuses two vectors. A distance is a value
of the row, so `<=>` stands wherever an expression may in a `SELECT`: in `WHERE`, in the select
list, farthest first (`DESC`), as one of several sort keys, between two columns, and with no
`LIMIT`, which orders every row that has a vector. A search takes `OFFSET` after its `LIMIT`. `<=>` is
refused in an `UPDATE`, `DELETE` or `PURGE` (`NotSupportedInWrite`), but not in a `(SELECT ...)` inside it.
`USE VECTOR AUTO` and `EXACT` on an `ORDER BY` with no distance and no `best_match` are refused (`UseVectorRequiresVectorOrder`).

`USE VECTOR INDEXED` is answered by the index or refused, never ignored: a `SELECT` that is no search for
the nearest rows of one table is refused before a row is read (`NotAVectorSearch`), and the error names what stops it,
the first of a `JOIN`, a `UNION`, `GROUP BY`, `DISTINCT`, `ROW_NUMBER()`, `best_match`, an `ORDER BY` that does not begin with
`column <=> vector` nearest first, no `LIMIT`, a `FROM` that names no table of the store, such as a `WITH` name,
and a `WHERE` that names a state its table leaves out of searches (`EXCLUDE VECTOR`). Write the search as
a `SELECT` of its own and put it into a `WITH` to do more with its rows, or leave the clause out: then every
row is compared. `USE RANK` is refused the same way; without it the rows come in the order of their distance.

Typed search refusals (`UnknownVectorIndex`, `VectorIndexDimensionMismatch`,
`InvalidVectorValue`) apply to a single-table, nearest-first distance search with `LIMIT`,
without joins, unions, grouping or `DISTINCT`, whose query vector reads no row column, and to a
vector in the `best_match` of a `SELECT` from one table.
Quoted vectors with non-finite components give `VectorNotFinite`, including in nearest-first searches.
Other distance expressions give `DistanceNeedsVectors`, `VectorNotFinite` or `VectorLengthsDiffer`
when the distance is evaluated. An empty result can leave a mismatch undetected.

`ORDER BY column <=> vector USE RANK name LIMIT n` orders the rows by the formula of the
column's `RANK_POLICY` instead of by distance, highest rank first, before `LIMIT` and `OFFSET`
are applied. The policy gives each row the row of the table named after `JOIN` that is found
through the column named after `ON` (the joined table needs an index that leads with it): of
the rows found that the reader may see, the one of lowest key; with none, its columns are NULL.
`FORMULA` is numbers and `{column}` names of either table, and `{vector_score}`, which is one
minus the distance, joined by `+` and `*` or written as `coalesce(<formula>, <number>)`. A row
with no rank comes last, and rows of one rank in key order. No rank or score column is added to
the answer. The policy is named by its `SORT_KEY`: a column `v VECTOR(2) RANK_POLICY (JOIN
results ON task_id, FORMULA '{confidence} + {vector_score} * coalesce({success}, 1.0)', SORT_KEY
effective_confidence)` is searched by `ORDER BY v <=> [1.0, 0.0] USE RANK effective_confidence
LIMIT 6`.

**Maintenance.** Beside every stored vector the engine keeps a one-byte copy of each of its numbers
and packs the copies of many vectors into a block, which a search screens quickly to rule most
rows out without reading them. A vector that was just written is on the unindexed list, the
vectors not yet in a block, which a search compares one by one by reading their rows. Once a
column is large enough (the paragraph on modes below) the engine also groups a partition's vectors:
it finds the centroids of groups of near vectors, files each vector under its nearest centroid, and
keeps a one-bit binary code of every vector, an eighth of the size of its one-byte copy. An IVF
is made once and replaced whole; a vector written after it waits in blocks of its own, each
with its binary codes, until the partition is grouped again.

Each partition's index build advances in bounded steps, each saved separately.
The job trains centroids when needed, assigns each vector to a group, packs the groups
into blocks, measures the index and puts the new IVF in force. A partition is grouped again when the vectors written, removed or changed since reach
`CHANGE_PERCENT` of its IVF (20 when left out) or the removed or changed ones reach
`TOMBSTONE_PERCENT` (10); `COMPACTION NONE` never groups it again. A regroup reuses its
centres and group count until the partition doubles or its changed slots reach a turnover;
then it trains again. Each build renews the partition mean and each centre from its packed
members. `UNINDEXED_VECTOR_LIMIT` is a persisted, per-partition limit on vectors
not yet in blocks, inspected with `SHOW UNINDEXED_VECTOR_LIMIT` and changed with
`SET UNINDEXED_VECTOR_LIMIT`. Its default is one block of the column. A write seals
a block when the next vector will not fit or the count reaches the declared limit.
Lowering the limit can leave vectors already due. A background job seals them.
Vectors below the limit remain searchable however long they wait.
<!-- enforced by: a_partition_is_grouped_again_only_when_its_changes_reach_the_declared_share, every_build_renews_the_mean_and_each_centroid_from_its_members -->

Use `SHOW MAINTENANCE_JOBS` to see which partition is building and what a stalled
job needs. Raising a limit can let the job resume. The expiry job of each retained
table runs independently. A due row stays readable until the batch that removes it
commits. A reference can keep a parent row past its expiry time.
<!-- enforced by: each_retained_row_leaves_at_the_second_its_judgement_gives -->

An index build computes each step outside the commit lock. Other writes can go
through during that work. A search uses the whole IVF in force when the statement
began, even if the build finishes while the search runs. An exact
search returns the same rows with the same distances whether or not vectors are sealed; sealed,
it reads far fewer rows, and the result's `QueryResult::rows_examined` says how many it read.

**Partitions.** `PARTITION_KEY (column, ...)` on a `VECTOR` column lays its vectors out by the
values of the named columns, one partition for each combination that has a row with a vector,
so that a search which filters on the key reads only that part. A partition is not a wall: a
search with no filter on the key reads every partition, and which rows a caller may see is the
`WHERE`'s business. A search whose `WHERE` gives the key columns values with `=` or `IN` reads
only the partitions named, up to 4,096 of them (above that, the stored combinations are checked
against the filter and only those that can match are searched); the whole condition is still applied to every row, so partitions change the work
and never the answer. A key column is `NOT NULL` and a `UUID`, `TEXT`,
`INTEGER`, `BOOLEAN` or `TIMESTAMP`.

`MAX_PARTITIONS m`, written after the key when the table is declared, is the most partitions
the column may have at one time, 256 when it is not written. An `INSERT` or `UPDATE` that would
take the column past it is refused with `Error::VectorPartitionLimitExceeded`, which names the
column and its limit; the statement changes nothing, and inside a transaction the transaction
goes on. A column with no `PARTITION_KEY` is one partition and has no limit.

**Modes.** `SEARCH_MODE` on the column says how its searches run when a statement does not, and
`USE VECTOR`, written after the `ORDER BY` item, says it for one statement. The mode in force is
the statement's, else the column's, else `AUTO`.

- `EXACT` compares the search vector with every stored vector of every partition the statement
  selects: the IVF's blocks, the blocks written since and the unindexed list. It returns the
  true nearest rows, and reads no centroid and no binary code.
- `INDEXED` searches the unindexed vectors of each selected partition and, of the rest, only
  the vectors the index chooses (the paragraph on the index below). A partition with no IVF,
  or with an IVF of one group, has nothing to choose among, and is searched as `EXACT`
  searches it. For the unnarrowed handle `INDEXED` is refused, before anything is read, where
  no index can answer: when a
  selected partition's writes are far ahead of maintenance (for a partition with no IVF or an
  IVF of one group, the vectors outside its IVF number at least twice
  `INDEXING_THRESHOLD`; for one with more groups, at least twice what makes it due to be grouped
  again, which under `COMPACTION NONE` is never), whatever the filter is, even a
  key; and when a filter on rows leaves it nothing to choose among, as the paragraph on filters
  below says.
- `AUTO`, which is the default, adds up the vectors of the partitions the statement selects.
  Below `INDEXING_THRESHOLD` it is `EXACT`. From there on each selected partition that has an
  IVF and is not far behind is searched as `INDEXED` searches it, and every other
  partition as `EXACT` does. `AUTO` is never refused for an IVF.

`INDEXING_THRESHOLD` is 100,000 when not written. Until a column holds that many vectors in all its
partitions together (or declares `SEARCH_MODE INDEXED`), no centroid, binary code or mean is
written, and `durable_index_bytes` is 0 unless removed or changed rows (10% by default) have
given a partition an IVF of one group, which takes 28 bytes. In a column that has reached it, a partition is grouped once it
holds a hundredth of it, 1,000 vectors when nothing is written, so a store of many middling
partitions is indexed too; a partition of a few hundred vectors is not cut into groups. A
declared `INDEXING_THRESHOLD` of any size is served. A column that should never be grouped declares
one it will not reach.

**The index.** An indexed search of a partition that has groups compares the search vector with
the centroids of its groups and takes the groups whose centroid is nearly as near as the nearest
centroid; then it estimates from the binary codes of those groups' vectors, and of the vectors
written since the IVF, which of them can be among the nearest; only those go on to the
one-byte copy and then to the row. So every row in an indexed answer has its true distance,
the answer is in the order of those distances, no row comes twice, and a search is never
answered short: it returns `LIMIT` rows whenever the selected partitions hold that many rows
the statement's filter passes. What a binary code can cost is a row that an exact search would have
put among the nearest.

An indexed search returns rows that an exact search would rank among its nearest, each with
its true distance. How far from the nearest group it scans and how far it trusts a binary code
are measured when the index is built, on questions made from the stored vectors: half are
stored vectors themselves, half lie between two stored vectors, and a binary code counts as kept
only if it would be kept both as a grouped row and as a row written after the build. That is
a measure over those questions, not a promise for any one question: a question unlike both
kinds, rows written after the build that are unlike the rows the build saw, and a `LIMIT`
other than ten are not what the measure was taken on. `USE VECTOR EXACT` or `SEARCH_MODE EXACT`
is exact.

A search with a filter on rows is answered one of two ways, and which is decided by counting.
When the filter reaches rows through an index or a key (`filter_path` in `EXPLAIN`, below; ranges joined by `OR` give no single range and read every row), the
engine first counts the rows that path reaches, from the index entries or the keys alone and
reading no row. Then it compares two costs in each selected partition, a row read counted as one
and a vector compared as a sixteenth. Reading the counted rows and comparing them with the search
vector one by one costs one for each. Searching through the index, or exactly, costs a sixteenth
for each vector that such a search compares, and three rows read for each row asked for (`LIMIT`
plus `OFFSET`, one more for a second sort key), times as many as there are vectors to one the
filter passes. Under `AUTO` and `EXACT` the cheaper way is taken, and the count stops as soon as
the rows read one by one can no longer be it. Read one by one, the answer is exact and no index is
searched. A row the reader may not see still counts. A filter that reads the whole table, or no
index or key, is never counted so. Otherwise the search goes through the index, or exactly, and
the filter is asked of each row it visits; the search
widens until it holds as many allowed rows as were asked for: a filter that passes most rows
costs what the unfiltered search costs, and one that passes few costs more, up to the work of
`EXACT`. For the unnarrowed handle a filter makes `INDEXED` refused by name only when no index or key
gives the rows it passes, because being sure of the answer could then mean asking the filter of
the whole table under the index's name; `AUTO` does that work and returns every row there is. `EXPLAIN` prints
`filter_route: direct` for a partition whose rows are read by the filter and compared one by one, and `walk`
for one whose search asks the filter of each row it visits. Where an index or key serves the filter in the partition,
`direct_cost` is how many of its entries the filter reaches, or `more than` the most that are read directly, and `walk_cost` what
the walk is expected to cost, a row read counted as one and a vector compared as a sixteenth; where none does, both lines are left out and
`recovery:` names the index to create. A filter that names the rows by key is `direct` under `AUTO` and `EXACT` whatever the costs.

**The distance bound.** A `WHERE` part at its top level that compares the distance the search
orders by with a number, `v <=> $q < 0.5` or `<=` (written either way about, several taken at
their tightest), is a bound when the distance is the one sort key and the number is finite
before any row is read; otherwise it stays a condition each row is asked. The search ends once
it holds nothing nearer than the bound, and a row past it is turned away, so a question unlike
everything stored reads no row. `EXPLAIN` names the cut-off as `distance_bound: < 0.5` or
`distance_bound: <= 0.5`, with the bound's value (`1.0` prints `1`), and prints no such line for a search without one. Under AUTO
and INDEXED a search with a distance bound answers as the search does without it, at the
published recall, so a row inside the bound can be absent; USE VECTOR EXACT returns every row
inside the bound. The recall promised is 95 in 100 of the exact scan's rows inside the bound,
over a set of questions. A bound that cuts nothing changes no row: `INDEXED` is refused for it as
it is without the bound.
<!-- enforced by: a_distance_bound_cuts_the_search_and_answers_as_the_exact_scan_does, explain_names_the_distance_bound_a_search_is_cut_off_at, a_bound_finds_what_is_stored_and_nothing_for_a_face_never_stored -->

```text
notes.embedding cannot be searched INDEXED for this statement now: its index is behind its writes; try again when it is built, or use EXACT or AUTO
```

`QueryResult::distance_evaluations` counts the work of a similarity search: the centroids it
compared with the search vector, the binary codes it estimated, the one-byte copies it screened and
the rows whose distance it worked out. It is an exact count, the same on every run over the
same store, and 0 for any other statement. An indexed search usually counts far fewer than an
exact one, and can count more when it leaves few groups out, because it estimates a binary code of
every vector it keeps; each of those counts an eighth of the bytes. `Database::explain`, and
`ReadSession::explain`, return what a statement would do, without running it (the `EXPLAIN`
statement under Statements gives the same lines as the rows of a `QUERY PLAN` column). This
program builds a store of 2,000 vectors and searches it both ways.

```rust,no_run
use contextdb::{params, Database, Error};

// A number from -1 to 1 for each seed, the same on every machine.
fn spread(seed: u64) -> f32 {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    x ^= x >> 29;
    x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x ^= x >> 32;
    (x % 2001) as f32 / 1000.0 - 1.0
}

// Eight numbers for each id: the topic's (fifty topics) and a little of the id's own.
fn vector(id: u64) -> Vec<f32> {
    (0..8u64)
        .map(|j| spread((id % 50) * 8 + j + 1) + 0.15 * spread(id * 8 + j + 100_000))
        .collect()
}

fn main() -> contextdb::Result<()> {
    let db = Database::open("./notes-index")?;
    db.execute("SET UNINDEXED_VECTOR_LIMIT 1", &params! {})?;
    db.execute(
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, embedding VECTOR(8) INDEXING_THRESHOLD 1000)",
        &params! {},
    )?;
    let tx = db.transaction()?;
    for id in 0..2000u64 {
        tx.execute(
            "INSERT INTO notes (id, embedding) VALUES ($id, $embedding)",
            &params! { "id" => id as i64, "embedding" => vector(id) },
        )?;
    }
    tx.commit()?;

    let mut ids = Vec::new();
    for mode in ["EXACT", "INDEXED"] {
        let sql = format!(
            "SELECT id FROM notes ORDER BY embedding <=> $q USE VECTOR {mode} LIMIT 10"
        );
        let query = params! { "q" => vector(5000) };
        let found = loop {
            match db.execute(&sql, &query) {
                Err(Error::VectorIndexedRouteUnavailable { .. }) => std::thread::yield_now(),
                result => break result?,
            }
        };
        println!("{mode}: {} distance evaluations", found.distance_evaluations());
        ids.push(found.rows().to_vec());
    }
    println!("the same ten rows: {}", ids[0] == ids[1]);
    println!("{}", db.explain("SELECT id FROM notes ORDER BY embedding <=> $q LIMIT 10")?);
    db.close().map_err(contextdb::CloseError::into_error)
}
```

This example waits for the index. An application that needs an answer immediately can
use `AUTO`. A run in a fresh folder prints the following output.

```text
EXACT: 2019 distance evaluations
INDEXED: 225 distance evaluations
the same ten rows: true
search: notes.embedding
requested_mode: AUTO
resolved_mode: AUTO
effective_indexing_threshold: 1000
aggregate_allowed_vectors: 2000
partition_key_columns: []
partitions: 1
partition: {}
  route: indexed
  lists: 45
  probes: 8
  live_rows: 2000
  vectors_since_build: 0
refusal: none
```

`search` is the table and the column searched, `lists` the groups of the IVF in force and `probes` the most of them a search scanned
for the questions its build made, `vectors_since_build` the slots in blocks written since (stale ones
included) plus the vectors still unindexed, and `route` is `exact` or `indexed`; `refusal` is `none` or, for INDEXED over a partition that is
behind its writes, or whose filter on rows no index or key serves, what the search would be
refused with, its advice on a line of its own behind `help:`; a narrowed handle is given a
`refusal` line only when it is refused every `INDEXED` search of the column, whatever the index
holds. A statement that names a partition with a `$name` has nothing to select
with, when `Database::explain` is given no value for it: it lists every partition of the column and says so,
`partitions: every partition ($t is not bound)`.

When the search has a filter on rows whose every name has a value, the lines before `refusal`
also say how the filter is read: `filter_path:` with the index or key it goes through, or `none`; the
`predicates_pushed` and `indexes_considered` lines of any other statement; for each
partition `filter_route`, `direct_cost` and `walk_cost` (the paragraph on filters above); and, when no index
serves, `recovery:` with the `CREATE INDEX` statement that would. A similarity search inside another
statement (in `IN (SELECT ...)`, a scalar subquery, a `WITH` or a `UNION`) prints these lines too, each search beginning with its own `search:` line. Of a statement that is not a
similarity search, `explain` says the path each table is read by: `IndexScan { index: name }` with the
columns it pushes into the index and why each other index was passed over, or `Scan`. A range
read from its far end, because the order asked is the reverse of the index's (or of the key's), is
`IndexScan Backward { index: name }`. A filter no row can pass is `NoScan { filter: false }`
and reads nothing. For `body @@ 'words'` a line `by_words:` stands under the path, or under
`filter_path`: the word index that leaves out the rows without the words and may take the path's place, or `none` and why. A `SELECT` with
`best_match` prints `best_match:` and the number of its clues, and it, or an `ORDER BY` that begins
with `<@>`, prints `rows:`, whether only the rows that can still come onto the page are read or
every row that passes `WHERE`, and why, and `may_miss:`, `nothing` or the rows a vector index passed over. `Sort` stands once for each sort the statement makes: of its rows, of its groups, of the rows
`ROW_NUMBER()` numbers, or of a `UNION`. The reasons an index was passed over are `fewer predicate columns matched
than chosen index`, `lower selectivity than chosen index`, `does not supply requested order`,
`tied with chosen index; lost by creation order`, `gives the order asked` when the path read does not give it, and,
for an index whose first column the filter does not fix, why: `first column not in WHERE`, `OR arms reach the table by different paths`,
`LIKE is residual-only`, `arithmetic in predicate`, `function call in predicate` or
`non-literal rhs`. A join
says it for each table; a grouped count says `maintained count: used (...)` when a count the
table keeps serves it and otherwise `maintained count: not declared` with the `ALTER TABLE ... SET
MAINTAIN COUNT` that would, or, when the table keeps counts, `maintained count: not used` and why: `this reader is narrowed` or
`the filter does not give one value to each column`. An `INSERT`, `UPDATE` or `DELETE` is explained as it would run
and changes nothing. What is wrong with the statement itself (an unknown column, a
value count that does not match the columns, a conflict rule the table cannot keep) is refused
as the statement is, before anything is read; what is wrong only with the rows it would meet
(a subquery that gives several rows where one is wanted) is not.

**Quantization.** `WITH (quantization = 'SQ8')` on a column keeps each vector as one scale and
one whole number from -127 to 127 for each of its numbers, so a vector of `n` numbers takes
`n + 13` bytes in place of `4n + 9`. The cost is in the answers. The vector the row keeps is the rounded one, and it is the
one a `SELECT` returns and every search, `EXACT` included, ranks by (`[0.1, 0.2, 0.3]` is
read back as `[0.0992126, 0.2007874, 0.3]`). Rounding can change which rows are nearest.
It is an option a table chooses and never a default: a
column keeps `F32` unless it says otherwise. `SQ4` is refused by name, and the refusal says to write `'SQ8'` or leave the clause out.

**Inspection.** `SHOW VECTOR_INDEXES` returns one row for each `VECTOR` column of the store,
in the order of table name and column, and `SHOW VECTOR_PARTITIONS` one row for each partition
of the column after `FOR`, or of every `VECTOR` column, in the order of table, column and key
tuple; `LIMIT` takes the first rows and `OFFSET`, only after `LIMIT`, skips some. Both read
the vector part's small records and no block, no centroid and no row, change nothing, and work in
a writer, a transaction and a read session alike. The shell prints their rows one field to a
line, with an empty line between rows. For the store above, `contextdb ./notes-index` prints
these (the lines of `SHOW VECTOR_INDEXES` that tell the column's declaration, size and
state, with `…` for the lines left out):

```text
table: notes
column: embedding
dimension: 8
quantization: F32
vector_count: 2000
…
search_mode: AUTO
declared_indexing_threshold: 1000
effective_indexing_threshold: 1000
…
durable_vector_bytes: 32000
durable_index_bytes: 7856
indexed_available: true
maintenance_state: idle
…
recovery_action: none
```

and for `SHOW VECTOR_PARTITIONS`:

```text
table: notes
column: embedding
partition_key: {}
live_rows: 2000
pending_tuples: 0
tombstones: 0
durable_vector_bytes: 32000
durable_index_bytes: 7856
indexed_available: true
availability_reason: none
maintenance_state: idle
maintenance_reason: none
maintenance_vectors_total: 0
maintenance_vectors_done: 0
maintenance_vectors_remaining: 0
lists: 45
probes: 8
recovery_action: none
```

`.explain <sql>` in the shell prints what `Database::explain` returns, the text shown above. A
statement with two faults may be refused for either.

Inspection tells the groups a partition has (`lists`) and the most groups a search scanned
while the index was measured (`probes`); it does not print the measured distance or width. A
column with no `PARTITION_KEY` has one row in `SHOW VECTOR_PARTITIONS`, with `partition_key`
`{}`, and a partitioned column with no vector has none. A partition's `maintenance_state` is `idle`, `pending` (an IVF is due and not begun),
`building` or `stalled`, and its `maintenance_reason` says why maintenance has work: `unindexed`,
`changes`, `tombstones`, `damaged`, `memory_limit`, `disk_limit` or `disk_full`. For `pending`
and `building` the `recovery_action` is `none`. For `stalled` it is
`raise the memory limit`, `raise the disk limit or free space` at the disk limit, or
`free space on this disk` when the disk itself is full.
`maintenance_reason = damaged` can accompany `idle` and `recovery_action = none`.
The writer checks the damaged IVF and queues a rebuild. This repairs a derived IVF
only. For `StoreCorrupted` on another record, see the store damage procedure below.

## Reading in order, paging and what a route decides

A read in an order an index gives only the first keys of is finished in runs: rows tied on the
keys the index gives are held back, put in the order of the keys it does not, and handed on, so
the whole answer is never sorted. Only an index does this; the table's own key gives an order
whole or not at all. A range the order asks for from its far end is walked from that end
(`IndexScan Backward`). A page of a cursor costs the rows it gives and at most one run of tied rows,
never the answer built at the first page, and its charge goes back when the page is dropped.
Rows an `ORDER BY` leaves tied, and the rows of a statement with no `ORDER BY`, come in the order
of the walk: entries by index key and then row key, or the exact reverse from the far end. In a
`SELECT` from one table, without `GROUP BY` or `ROW_NUMBER()`, that begins its `ORDER BY` with `<=>`,
or orders by or shows `best_match`, or orders by `<@>`, tied rows come by their row key, so a page
with `OFFSET` goes on where the page before it ended. The same rows give the same order on every
machine, but a statement that needs one order names it, and a `LIMIT` over tied rows can return any
of them. A key or index that names at most one row, the
table's whole key or a UNIQUE rule every column of which is given one value by `=` or by a joined
row's value, is read before any other, and of several the first in the table's order: the key,
then UNIQUE columns in column order, then UNIQUE rules as declared. Then comes the whole key
given by a list, then the one that fixes the most leading columns. Two the filter narrows alike
go to the table's own key, then to the index declared first (`tied with chosen index; lost by
creation order`): an index over the columns the filter gives together wins by fixing more of
them. A filter no row can pass (`WHERE FALSE`, `a = 1
AND a = 2`, `a > 5 AND a < 3`, a parameter bound to FALSE) answers no rows in every kind of
statement and reads nothing. A row the handle may not see, named whole by its key or a UNIQUE
rule given by `=` and passed by the rest of the filter, is refused by the rule that hid it,
however the filter writes the value (`id = 1 + 1`, `(a, b) = (1, 2)`, `id = 2 OR id = 2`); a list
never names a row, and leaves it out.
A value of another type for an `INTEGER` key (`id = 1.5`) gives no key, and a filter of more than
4,096 cases is left unread; the statement then reads rows and asks each of them, and a row the
handle may not see gives a no-row answer, never the row.
<!-- enforced by: pages_in_an_order_with_ties_cost_their_rows_and_one_run, a_composite_key_a_unique_column_and_an_upsert_read_only_the_rows_they_name, partitioning_never_changes_the_contexts_a_caller_may_read, pages_of_one_indexed_value_read_backward_cost_their_rows, a_long_paged_read_in_an_order_with_ties_does_not_creep_toward_the_memory_limit, a_filter_no_row_can_pass_reads_nothing_by_a_parameter_as_by_its_text, a_row_of_another_context_is_not_there_however_a_read_names_it, a_row_under_another_label_is_not_there_however_a_read_names_it -->

## Binding values

`$name` in a statement is the entry `"name"` of the map passed with it. `params!` writes the
map: `params! { "id" => Uuid::new_v4(), "body" => "buy milk" }`, or `params! {}` for none. It
takes `bool`, `i64`, `f64`, `&str`, `String`, `Uuid`, a `serde_json::Value` and a `Vec<f32>`;
any other value is written as a `Value`, for example `Value::Timestamp(1_767_225_601_000)` or
`Value::Null`. `contextdb::Uuid` and `contextdb::serde_json` are the types the library uses, so
`Uuid::new_v4()` and JSON values need no dependency of your own. A name with a dot,
`$camera_checks.id`, is bound under the key `"camera_checks.id"`; in a function's text it is the
column of the row that fired its trigger.

## Refusals

Every call that can fail returns `contextdb::Result` with one `contextdb::Error`.
The signatures of `Database::memory_limit`, `memory_used`, `table_names` and
`committed_watermark` are
`memory_limit() -> Result<MemoryLimit>`, `memory_used() -> Result<u64>`,
`table_names() -> Result<Owned<Vec<String>>>` and `committed_watermark() -> Result<TxId>`;
use `?` before inspecting the answer. An `Owned` answer keeps its memory charged until it is
dropped and reads as the value it holds. `memory_limit()?` gives `MemoryLimit::Bytes(resolved_limit)`
on an undeclared store and `MemoryLimit::Unlimited` for no limit, including explicit
`UNLIMITED`; it never gives `MemoryLimit::Default`.
Maintenance commits can advance the watermark without
a host write. `memory_used` includes plan-cache, trigger and request-buffer memory.
Database control and inspection calls also return `ControlInCallback` on the firing thread
during dispatch.

`Error` is `#[non_exhaustive]`: include a wildcard arm when matching it. A program
matches on the kind (`Error::UniqueViolation { table, column, key }`, `Error::ColumnNotNullable`,
`Error::TableNotFound`, `Error::DatabaseLocked`, `Error::MemoryLimitExceeded`, and the rest
listed on the `Error` type); a person reads the line it prints:

```text
unique constraint violation: notes (id) = (5b1f0a9e-3c47-4d2a-9e51-8f0c6a2d7b14)
column notes.body is NOT NULL
column not found: notes.nothing
sink not declared: mail; declare it with CREATE SINK
```

`Error::diagnostic()` gives the parts of that line on their own, for a program with a layout of its
own: `message` says what is wrong, `note` is a fact beside it, each `help` is one thing to do, and
`usage` is how the refused statement is written.

## One writer, many readers

One process at a time holds a store for writing. A `Database::open` of the same folder in another
process waits until the first lets go. Supply `DatabaseOpenOptions::deadline` on its clock or `cancel`
(an `Arc<AtomicBool>`) to stop waiting. A passed deadline still opens a free store; otherwise
it returns `DatabaseLocked` while a writer holds the store, or `HeldByReaders` while readers do:
each names the store's path, never a process number. Cancellation returns `OpenCancelled`.
An open of a store this process already writes is refused at once with
`DatabaseOpenInThisProcess` unless you give a deadline or cancel; use `clone()` for a second
handle. To try once without waiting
on contention, use `open_with_options` with `deadline` set to the current time of its clock.
Each writer starts its own background worker.
`contextdb --write` waits as long as another program writes the store, or a reader keeps it from
opening. It says which of the two, with the store's path and no process number. `contextdb purge`
and `contextdb reset` wait for a program that writes in the same way, and are refused at once when
a reader keeps the store from opening.
<!-- enforced by: a_second_writer_waits_once_until_the_first_closes_or_the_callers_deadline_or_cancel, write_waits_for_the_programs_that_read_the_store, purge_and_reset_refuse_a_store_held_by_readers_without_waiting -->

Any number of processes read meanwhile with `ReadSession::open(path, limits)`, which never creates anything.
Each statement of a reader sees the newest commit. A reader holds a running writer up only for
the instant a statement takes to note which commit it reads. A session whose user may not write in
the store's folder keeps every writer from opening the store until the session closes. A reader keeps
answering when the writer stops, is killed or starts again. At reader open there can be a
short admission wait while a writer starts and checks reader holds; the CLI prints no
reader-wait status. A second writer waiting for ownership does not block readers.
The writer-open deadline and cancellation also bound its reader-gate wait.

Read sessions default to 500 result rows, 4 MiB of result bytes, 5,000 active milliseconds and
16 MiB of memory, or a quarter of the program's own limit when that is below 64 MiB, and never less
than 4 MiB. Work (rows read plus distance evaluations) has no limit unless a caller
declares one.
Equality is accepted; exceeding a result or work limit gives `ReadLimitExceeded` with its
name, exceeding memory gives `MemoryLimitExceeded`, running out of time gives
`StatementTimeout`, and cancellation gives `QueryCanceled`. The time limit counts the time that
passed: a machine's clock that is set forward or back neither ends a read nor lets it run on. On
Linux the time in which the machine sleeps does not count. The session remains usable. `ReadSession::cancel()` ends
statements already running through it; later statements can run. The shell lifts the result-row
and result-byte limits, while retaining the time and memory defaults.
<!-- enforced by: each_read_limit_refuses_by_name, progress_reports_the_read_and_time_or_cancel_ends_only_its_statement, the_time_of_a_read_is_not_the_time_of_day, a_read_times_out_even_when_the_time_of_day_stands_still -->

An embedded reader is opened with `db.read_session(limits)`; use
`db.read_session_with_progress(limits, Arc::new(observer))` to receive inline `ReadProgress`
reports and one `completed` total through `ReadProgressObserver`. Observer work counts as part
of the read. Both methods inherit the handle's contexts, labels and principal. For example,
make a handle with `db.scoped_with_contexts(contexts)` and call its `read_session`.
Each session reopens the files and reserves its own caches: a declared memory limit below 10 MiB
is refused unless `cache_share` is 0, which leaves out the page cache. A session that gets less than
16 MiB because the program's limit is small has no page cache either, unless it asks for one. Standalone `ReadSession::open` is unnarrowed; options for `open_with_options`
can declare contexts, scope labels and a principal.

`ReadSessionOptions` has `limits: ReadLimits`, `contexts`, `scope_labels`, `principal`,
`clock` and `storage`; start from its default
and assign fields before `ReadSession::open_with_options(path, options)`. The enforced
`ReadLimits` fields include `result_rows`, `result_bytes`, `work`, `active`, `memory`,
the cursor page sizes, `cursor_idle`, `cursor_lifetime` and `tables`; the times are a
`Duration`, and `None` lifts a limit. A table outside `tables` is refused with `TableNotAllowed`, and
a report on the whole store with `ReportNotAllowed`. `ReadLimitExceeded.option` names the exceeded limit,
including cursor page limits, and `value` is the limit in force, for a cursor time in milliseconds.
Of a page limit and the limit of the whole answer the lower counts: `fetch(None)` with `result_rows`
50 gives at most 50 rows, whatever `cursor_page_rows` is. A finite memory limit sizes a page
cache from a quarter of the limit, so a huge value can fail to open.
<!-- enforced by: progress_reports_the_read_and_time_or_cancel_ends_only_its_statement -->

`QueryResult::rows()` materializes the answer. `open_cursor` pages `SELECT` and supported
`SHOW` answers under the same read limits and declared tables, keeping one committed moment.
`Cursor::fetch(None)` gives up to `cursor_page_rows` rows (100 by default) and
`fetch(Some(n))` up to `n`, within `cursor_page_bytes`. A fetch that reaches the end, a time
limit, a failure or an erasure finishes the cursor, and every later fetch gives an empty page. A cursor has no close: dropping it lets its
moment go, and a finished cursor already holds nothing. Its idle time and its lifetime count the
time that passed, as the time limit of a read does.
<!-- enforced by: a_default_cursor_gives_a_hundred_rows_a_page_and_leaves_nothing, a_cursor_does_not_age_by_the_time_of_day, the_writer_releases_a_cursors_file_by_elapsed_time -->
To page by a
unique scalar key, use a first query ordered by that key with `LIMIT`, then
`WHERE id > $last ORDER BY id LIMIT $page_size`, binding the last key of the preceding page.
The declared index must lead with the key. For composite keys spell out the lexicographic
predicate, such as `a > $a OR (a = $a AND b > $b)`; row-value `<` and `>` are refused.
`OFFSET` rescans skipped rows against `work`, and a sort or vector search can retain
`LIMIT + OFFSET` candidates in memory. Each session call sees a new commit, so concurrent
changes can skip or repeat rows across pages. If stable pages are needed in an embedded
writer host, use one `Database::transaction()` for the reads and drop it when finished;
it keeps its starting view and staged changes until then.

A host may connect `db.serve_requests(namespace, handler)` to receive opaque requests on four
listeners. Another process calls `request_owner(path, namespace, bytes, &limits)` with its own
`ReadLimits`; request and answer buffers obey its memory limit, and `result_bytes` caps the
answer. What the handler refuses with comes back as `OwnerRefused`, with its message, its note and
its advice each apart. Handlers implement `OwnerRequestHandler` and return when `OwnerReadCancellation` fires.
One handler is connected at a time. `serve_requests` returns a `RequestConnection`, whose
`disconnect()`, from any thread, the handler's own included, removes the endpoint at once, so
another handler may connect, then cancels the handler's requests and joins its listeners;
dropping the connection leaves the handler connected. Closing or dropping the last writing handle
cancels handlers and joins listeners before releasing the store. A handler or sink code that keeps
a clone of the handle keeps the store open until it is disconnected, and `close` answers
`CloseError::StillHeld` until then.
`DatabaseOpenOptions::channel_dir` relocates the channel; requesters still use the store path.
Channel startup errors leave ordinary database operations available.

## The memory limit

`db.set_memory_limit(MemoryLimit::from_mib(512))` or `SET MEMORY_LIMIT 512M` declares how much memory the
engine may use for data in the writing process, and the store remembers it: every later open
for writing that names no limit of its own is under it, until it is changed or set to `UNLIMITED`.
A statement that would pass the limit is refused and committed rows stay as they were:

```text
memory limit reached during transaction: 30000210 bytes were needed and 7340032 bytes of the 16777216-byte limit were free. select or write less at once, or raise the limit with SET MEMORY_LIMIT or the memory_limit open option
```

A size is a whole number of bytes, or a number with `K`, `M`, `G` or `T` (powers of 1024). Every
setting, `parse_size` and the shell's flags read it alike: in either letter case, with or without a
`B` at the end, and between quotes with a space before the unit, so `536870912`, `512m`, `512MB`
and `'512 MB'` are the same size. `1.5G` and `64MiB` are refused, and the refusal says what the
setting takes. `UNLIMITED` and `DEFAULT` stand in place of a size, and `=` and single quotes are
optional. `db.set_memory_limit(MemoryLimit::Default)` is `SET MEMORY_LIMIT DEFAULT`.

With nothing declared, a writer takes a quarter of the memory the process may use, never
below the 10 MiB and 768 KiB an open sets aside, or 2 GiB when that cannot be read. The
memory the process may use is the smallest of the machine's physical memory (`MemTotal` from
`/proc/meminfo`, else on Unix, macOS included, the system's physical page count times its page
size) and every cgroup v2 `memory.max` from the process's own group up to the root. Where none of
these can be read (Windows, a sandbox), the default is 2 GiB, and nothing caps a larger
declared limit.
`SET MEMORY_LIMIT UNLIMITED` explicitly declares no limit and survives reopen; it is distinct
from never declaring a limit.
<!-- enforced by: a_declared_limit_survives_reopen_however_it_was_set -->

A limit given when a store is opened, as
`DatabaseOpenOptions::memory_limit` or the shell's `--memory-limit`, is that session's limit and
no more: it holds until the session closes, and the store does not remember it. The options
type is `#[non_exhaustive]`, so start from its default and assign:

```rust,no_run
use contextdb::{Database, DatabaseOpenOptions, MemoryLimit};

fn main() -> contextdb::Result<()> {
    let mut options = DatabaseOpenOptions::default();
    options.memory_limit = MemoryLimit::from_mib(64); // for this session only
    let db = Database::open_with_options("./notes", options)?;
    db.close().map_err(contextdb::CloseError::into_error)
}
```

A reader has its own limits, given through `ReadLimits` when it opens. Its default memory
limit is 16 MiB. A session opened with `db.read_session` in a program whose limit is below 64 MiB
gets a quarter of that limit, at least 4 MiB: 8 MiB of 32 MiB. A session opened on its own never
takes the limit the store remembers.

Every open counts 1 MiB for small fixed things, a page cache and a statement-plan cache as
used from the start. Both caches keep their opening size. The page cache takes a quarter of an
explicit opening or remembered limit, at least 8 MiB; the plan cache takes a thirty-second,
between 1 and 8 MiB. With no declaration both take their minima, even when the writer's
machine default supplies its limit. So 10 MiB is the smallest limit that opens a store,
and a statement needs room above what is set aside. Repeated row-write and SELECT text reuses
an unbound plan within the reserved cache; bound values are supplied on every call.
<!-- enforced by: a_declared_limit_survives_reopen_however_it_was_set, each_read_limit_refuses_by_name -->

A limit declared in an open session has to hold with the cache that session already has: the
smallest one it takes includes the 1 MiB allowance, both caches, what its open transactions
and results hold, and about 350 KB of room to commit one setting, so that the session can
always commit another. In a store opened with neither an opening nor remembered limit, that is
10 MiB plus what is held plus that room, so `SET MEMORY_LIMIT 64M` is accepted. A smaller
limit is refused with `Error::MemoryLimitExceeded`, changes nothing and is not remembered; the
bytes the refusal says were needed are the smallest limit that session takes. Any other limit
holds for what statements take once its commit has succeeded, never before, and a commit that
fails leaves the limit that was in force; the next open sizes its cache from it.

Only a limit below the cache of a session opened under a larger limit needs two steps: open the
store with the smaller limit, which sizes the cache from it, and declare it in that session,
which makes the store remember it:

```text
echo "SET MEMORY_LIMIT 64M;" | contextdb ./notes --write --memory-limit 64M
```

`SHOW MEMORY_LIMIT` returns one row about the session that asks, a writer's or a reader's:
`limit` (its limit in bytes, or `unlimited`), `used` (bytes in use now, the 1 MiB and the page cache
included) and `available` (what is left under the limit). In a session with
no limit it reports `unlimited` as the limit and includes both caches in `used`: at least
10 MiB, plus live allocations. A narrowed handle receives the same columns for its own limit,
with `QueryResult::peak_bytes()` withheld as `None`.
<!-- enforced by: a_declared_limit_survives_reopen_however_it_was_set, a_narrowed_reader_is_told_the_same_whatever_is_done_to_rows_it_may_not_see -->

`QueryResult::peak_bytes()` reports the highest charged memory while a statement ran. Reads
measure the memory their statement holds; writes include the handle's other charges and commit
work. It is `None` on narrowed handles. `rows_examined()` counts the visible rows a statement
read, and, for a `COUNT(*)` answered from the keys or index entries its path reaches with no row
read, each key or entry counted, so that such a count is charged against the statement's work
limit as the rows it names would be; a count the table keeps (`MAINTAIN COUNT`) and the count of
a whole table examine none. `distance_evaluations()` counts the search comparisons. `Database::work_done()` gives running
`rows_read` and `vectors_compared` for the writing open, including hidden reads and maintenance's
row reads and comparisons; it is the full handle's, and a `ScopedDatabase` has no such call.
<!-- enforced by: a_statements_peak_bytes_do_not_grow_with_the_store, a_writes_peak_bytes_cover_its_commit, statement_work_totals_include_hidden_reads_and_vector_distances -->

## Statement statistics

The open store keeps one line for each form of `SELECT`, `INSERT`, `UPDATE` and `DELETE` it has
run. A form is the statement with each literal written as `?`, so `WHERE id = 1` and
`WHERE id = 2` are one form. `SHOW STATEMENT_STATISTICS [LIMIT count [OFFSET start]]` gives
the lines, the form with the most rows examined plus distances compared first (forms with equal work in the order of their text), as `statement`, `calls`, `rows`, `rows_examined`,
`distance_evaluations`, `most_rows`, `most_rows_examined`, `most_distance_evaluations` and
`unused_index`. `rows` is the rows a form gave or changed, added over its calls; `most_...` is
the most in one call; `unused_index` names an index the last call could have used and did not,
with the reason `EXPLAIN` gives, or is NULL. A cursor is one call, and each fetch adds its counts to it; a cursor records counts but never an
`unused_index` line. A statement that ran again after reads gave way to it is one call, with the
counts of its last run.
`RESET STATEMENT_STATISTICS` empties the record. `SET STATEMENT_STATISTICS_LIMIT n` keeps at most
`n` forms (1024 by default; `0` keeps none), dropping the form with the fewest calls when the
record is full, and keeps the first 2,048 bytes of a form's text. The record is held in memory,
charged to the memory limit, and never written to the store, so a reopened store starts empty;
the limit is a setting and persists. A narrowed handle is refused the statements with
`AdminRequired`; a read session made from an open handle shares that handle's record, and its
lines are charged to that handle's memory limit.

```sql
CREATE TABLE statement_demo (id INTEGER PRIMARY KEY, tag TEXT);
INSERT INTO statement_demo (id, tag) VALUES (1, 'a');
INSERT INTO statement_demo (id, tag) VALUES (2, 'b');
INSERT INTO statement_demo (id, tag) VALUES (3, 'c');
RESET STATEMENT_STATISTICS;
SELECT tag FROM statement_demo WHERE id = 1;
SELECT tag FROM statement_demo WHERE id = 2;
SELECT tag FROM statement_demo WHERE id = 3;
SELECT tag FROM statement_demo;
SHOW STATEMENT_STATISTICS;
-- statement  calls  rows  rows_examined  distance_evaluations  most_rows  most_rows_examined  most_distance_evaluations  unused_index
-- SELECT tag FROM statement_demo  1  3  3  0  3  3  0  NULL
-- SELECT tag FROM statement_demo WHERE id = ?  3  3  3  0  1  1  0  NULL
```

The two forms did the same work, three rows examined each, so they come in the order of their text.
<!-- enforced by: the_statement_record_has_one_line_per_form_and_adds_up_its_runs, every_sql_example_of_the_documentation_does_what_its_page_shows -->

## Data from earlier development builds

Use a fresh store for this development engine. Data from an earlier build is recreated
from source; there is no in-place format upgrade or migration command. A store from a
build that wrote no store format number is refused as `NotAStore`, and a schema record
from an incompatible build can be refused as `StoreCorrupted`; neither refusal alone
establishes that the old file suffered physical damage. Preserve any old folder before
creating the new one.
<!-- enforced by: a_store_this_release_did_not_mark_is_refused_by_its_line_and_left_unchanged -->

## The store on disk

```text
notes/
  data       everything committed
  lock       names the process that holds the store for writing, or held it last
  writer     short writer-startup admission marker
  writer.sock  optional request-channel socket on Linux, while registered
  refused_maintenance  what maintenance must remember past a commit the disk limit refused
  jobs       the writer's latest job report for other sessions
  disk_usage  one page: the bytes the store's files hold, and the disk limit in force
  readers/   one small file per reader, while a statement of its runs
  spill/     one folder per statement holding rows larger than memory, while it or its cursor runs
```

A statement that holds more rows than the session's memory limit leaves room for moves them to a
store of its own in `spill/` and removes the store when the last active holder drops (at the latest
when the statement ends, whether it answered or failed). Overlapping parts of the statement share
that one open store, each in its own table — a sort, a `GROUP BY`, a `DISTINCT` or `UNION`, the right side of a join no index
serves, a `WITH` name read more than once, a long `IN (SELECT ...)` list, a graph walk, and the
whole answer of a cursor over a statement that must finish before its first row, kept until the
cursor ends or is dropped; an idle or expired cursor frees its store at its next `FETCH`, at
`CLOSE`, or when dropped. The answer, and the order an `ORDER BY` gives, are those the same
statement gives in memory; a statement that fits makes no file. Nothing there is flushed to disk (fsync): it is
working data, never part of a commit. Its bytes count against the disk limit with `data`, so a
statement the disk limit leaves no room for is refused with `DiskLimitExceeded` naming what
held the rows (`sort`, `group`, `distinct`, `join`, `with`, `in_list`, `graph` or `cursor`) and
changes nothing; raise the limit and it answers. Writes come before these stores: the last tenth
of a disk limit, at most 16 MiB, is kept for `data`, so a statement refused for the disk still
leaves a commit room. A write that still finds no room takes the space of these stores, and the
read that used one is refused with `ReadEndedForWrite`. A process killed in the middle of
such a statement leaves its folder behind; the next writer to open the store removes it, and
`PURGE` cuts the stores of statements and cursors that began before it, whose next read is then
refused with `AuthoritativeErasure`. Leave `disk_usage` and `spill/` alone while the store is open.

A store folder must be on a local filesystem of one machine — a local disk, a pod's own volume,
or `tmpfs` — never on NFS or SMB shared between machines: `disk_usage` is a page of memory every
process that opens the store maps and changes atomically, and the locks on `lock` and in
`readers/` and the socket `writer.sock` work only within one operating system. Machines share a
store's data by sync or snapshots, never by mounting one folder.
<!-- enforced by: rows_that_pass_through_a_statement_are_not_held_by_it, a_cursor_page_reads_its_own_rows, a_killed_reader_leaves_one_file_that_the_next_open_clears -->

`refused_maintenance` is written only by the writer, replaced whole, and read by any process: it holds the
next move the tidy-up still has to make after a refused step, and the vector partitions whose seal or build
step was refused for disk room, which `SHOW VECTOR_PARTITIONS` reports as `stalled` with the
reason `disk_limit`, or `disk_full` when the disk itself had no room. Each entry is believed
only while the committed state it was decided at holds, so a missing or stale file says nothing.
It is not counted against the disk limit, and `export_snapshot` does not copy it.

A file under `readers/` contains the decimal commit id its live view holds. Its lock marks
the reader as alive; it is removed when the view is released. The oldest live commit keeps
its pages from being reused for the whole statement, after the short registration lock is
released. An empty directory does not prove nobody is waiting to be admitted. These files
are coordination records, not a reader-status interface.

The optional request channel can be relocated with `DatabaseOpenOptions::channel_dir`;
requesters still address the store path. On macOS the socket is in the channel directory when
its full path fits the operating system's 103-byte limit; a longer one makes the writer use a
hashed address in the system temporary directory instead. These channel artifacts carry
requests; committed data remains in `data`.
<!-- enforced by: a_request_is_answered_between_two_processes, a_two_hundred_character_store_path_reaches_the_writer -->

Text and JSON values from about 1 KiB up to 1 MiB are stored
compressed when that saves an eighth or more, and read back byte for byte, with nothing to
switch on or off, so a store of long text is usually smaller than the text. While no process has the folder open for writing it is a plain
folder: copy it, move it or delete it with ordinary tools. Do not copy it while a writer is
running; `Database::export_snapshot(dest)` copies one committed moment of every record kind to a
new folder beside a live writer, refusing an existing destination, leaving out `identity.key`
and giving the copy a new store id. Writes do not wait for a copy, and a
`PURGE` waits only while a finished copy is moved to its destination. When a `PURGE`
erases rows during a copy, the copy starts over from the newest commit, so that it holds none of
them; `ExportReport::started_over` counts the times, a read session's observer is told of each
through `ReadProgressObserver::copy_starts_over`, and the shell prints a line. A copy that keeps
old versions of rows a write needs the space of ends with `ReadEndedForWrite`, and nothing is
left at the destination. `Database::export_backup(dest)` uses the same export path
and preserves the source id for restoration. The store id is generated on the first writing
open and lives in `data`. It stays the same when a folder is reopened, moved, restored or
copied by hand. Every handle can read it with `SHOW STORE_ID`, and Rust database handles
return it as a `StoreId` from `store_id()`, including `ReadSession::store_id()` for an
offline or pinned session. `StoreId::as_uuid()` returns the UUID, and `StoreId` displays and
parses its hyphenated UUID string. `EventId` displays and parses a decimal commit number
and index separated by a dot. With serde, both IDs are JSON strings. A subscription's
`CommitEvent` also serializes its commit number as a decimal string. An admin can give a
hand-copied folder its own id with `REGENERATE STORE_ID`, which runs alone and saves no event.
<!-- enforced by: store_identity_survives_reopen_and_backup_but_export_and_regeneration_are_distinct, an_exported_snapshot_opens_and_answers_as_its_source_did -->

Export writes the copy in a hidden folder, `.contextdb-export-<process>-<n>`, in the folder that held
`dest` when the export began, and moves it to `dest` whole, refusing a `dest` made in the
meantime. A failure before that move leaves nothing behind; only a killed export leaves the
hidden folder, which may be deleted. If releasing the source after the move fails, the export
returns that error and the complete copy stays at `dest`.

**When a process is killed.** Nothing committed is lost: a commit that had returned is there,
and one that was in flight is whole or absent. The one exception is a returned commit whose
pages were then damaged on disk: the open drops it and says so (see below). A killed writer leaves its `lock` file and a
reader killed inside a statement leaves its file in `readers/`; the next open for writing clears
both, and nobody cleans anything by hand. Readers open and answer at once. The next open for writing after a kill
reads the pages of the newest commit to prove it whole, not every page of the store. The free-page
recovery a crash leaves unfinished is done in steps by maintenance with the store already open. Under a
disk limit, while that recovery is unfinished, a write that finds the file within the room kept for
recovery below the limit waits for it. Once recovery ends, a store stopped at
its disk limit serves a write that fits in the pages earlier commits freed. The historical figures and their source revisions
belong in the [performance results](https://github.com/context-graph-ai/contextdb/blob/HEAD/docs/performance/README.md).
<!-- enforced by: a_kill_at_any_storage_call_of_a_commit_leaves_all_or_nothing, a_store_killed_with_its_newest_commit_damaged_opens_on_the_one_before_and_says_so, a_whole_writing_open_reads_only_the_last_commit_pages, at_the_disk_limit_a_write_that_fits_is_not_refused, at_the_size_limit_a_write_takes_the_pages_earlier_commits_freed_once_it_releases_them -->

## Retention and checking a store

Declare `RETAIN n SECONDS`, `MINUTES`, `HOURS` or `DAYS` to expire rows during maintenance.
The period starts at the commit that writes the row; existing rows start at the declaration of
retention when that is later. A `TIMESTAMP EXPIRES` column overrides the period when non-NULL:
its timestamp is when the row is due, and `i64::MAX` pins it. NULL uses the period. With no
`RETAIN`, `EXPIRES` removes nothing. Reads never remove rows. Expiry removes a row,
updates its indexes and saves its events without firing a `DELETE` trigger.
A parent protected by references waits until they allow deletion.
`SYNC SAFE` is retained in the declaration; its sync-aware retention fence is not active
in this version. It does not protect unsynced rows from expiry here.
<!-- enforced by: each_retained_row_leaves_at_the_second_its_judgement_gives, every_script_gives_its_expected_output -->

A table keeps the version of a row that an `UPDATE` replaces or a `DELETE` removes. That is
`HISTORY ALL`, and it is what a table that declares no `HISTORY` does. A table that declares
`RETAIN` keeps no version of a deleted row, and one that declares `HISTORY CURRENT ONLY` keeps
none at all. `HISTORY CURRENT ONLY` is refused beside `IMMUTABLE`, and on a table that sends its
rows out (one that declares neither `SYNC OFF` nor `SYNC PULL ONLY`) unless it also declares
`SYNC CONFLICT KEEP LATEST`. `ALTER TABLE ... SET HISTORY CURRENT ONLY` hides the kept versions
from its own commit on. A background job removes them in batches that each leave the store
whole. The `finished` count of `dropped records` in `SHOW MAINTENANCE_JOBS` includes them.
`SET HISTORY ALL` keeps the versions of later changes again. A read session held at one moment
(`into_one_moment`) still reads a row as it stood, until a write needs the disk space of the old
versions it keeps, and `PURGE` removes a purged row's versions. `verify` counts their bytes in each table's
`versions`.

`Database::row_versions(table, key, n)`, and `ReadSession::row_versions` for a read session,
lists one row's kept versions newest first in a `RowVersions`: each the row as it stood before a
commit replaced or removed it, with the column `replaced_by_commit` before the table's columns,
at most `n` of them in `rows`, and `more` true when there are others. `key` is the primary key's
values in key order; a key of another length is refused with `KeyValueCount`, and a version the
reader may not see refuses the call with its row rule's refusal.
<!-- enforced by: a_table_keeps_replaced_versions_until_it_declares_current_only_and_a_cleanup_goes_in_cycles, a_cleanup_goes_in_batches_that_each_leave_the_store_whole, row_versions_refuses_a_wrong_key_and_values_past_the_memory_limit_and_leaves_out_a_hidden_version, a_purge_of_kept_versions_reads_only_what_it_tests_within_the_memory_limit -->

`Database::verify()` checks a committed view without modifying it and returns a `VerifyReport`
with tables in name order. Each `ContentSize` counts key/value bytes for `rows`, `large_values`,
`indexes`, `vectors` and `blocks`; `rows` is bytes, not a row count. These are content bytes,
not physical disk allocation or free space. A damaged record or inconsistent index/count gives
`StoreCorrupted`. It is the full handle's; a `ScopedDatabase` has no such call. The shell's `.verify` runs
`SHOW CONTENT_SIZE`, which reports the same content sizes; it has no physical-size command. `verify` is also a Rust API; `SHOW VECTOR_*` byte fields count
vector payload/index structures, not the whole file or free space.

To measure a stopped store from a shell, use `wc -c < ./notes/data` for file length and
`du -k ./notes/data` for allocated KiB, then compare against your application's own current
data-byte total. Neither is per-table or free-space accounting. Deleted and expired pages
are reused by later writes. The compaction job gives unused space back to the disk
when it stays free for `MIN_INTERVAL` (60 seconds by default) and reaches `START_RATIO`
(0.05 by default). `MIN_INTERVAL 0` makes the interval one commit. Each step moves
up to 256 pages toward the start of the file, or a whole value if it spans more pages.
The job stops at `STOP_RATIO` (0.02 by default). Free pages at the end of `data` are cut off.

Run `VACUUM` to reclaim space even below the automatic threshold. It waits for free page
recovery and compacts in small saves, allowing other writes between them. It returns
`given_back_bytes` and `waits_for`. If a reader still holds pages, `waits_for` says
`readers`. Otherwise it is NULL. Run `VACUUM` as a statement of its own.
<!-- enforced by: a_season_stays_level, a_compaction_pass_ends_with_a_large_block_at_the_end_of_the_file -->

`START_RATIO` must exceed `STOP_RATIO`, including after a reset to `DEFAULT`. A writer
refuses to open a store with equal or reversed ratios (`StoreCorrupted`).
<!-- enforced by: numbers_and_events_past_their_bounds_are_refused_or_damage -->

After a kill, if the newest saved commit is damaged on disk, the store opens on the commit
before it and says so: `Database::opened_past_damage()` returns that commit's number for the
life of the handle and the shell prints a notice at open.
A read session answers the same only on a store opened from a folder
marked read-only; on an ordinary folder it reads the commit before and answers `None`, and the
report is the writer's. If that open then fails, is cancelled or gives way to a reader, its error
is `OpenedPastDamage`, naming the cause; no later open tells of the loss. The dropped commit's rows are gone and earlier rows are intact; restore them from a
backup or the source data if they matter. A cleanly closed store is not checked at open; damage
there is `StoreCorrupted` when read, and a damaged header slot there refuses the open.
<!-- enforced by: a_store_killed_with_its_newest_commit_damaged_opens_on_the_one_before_and_says_so, a_store_opened_past_a_damaged_commit_names_the_commit_once, an_open_that_fails_after_dropping_a_damaged_commit_says_so_and_names_the_cause, an_open_stopped_by_readers_after_dropping_a_damaged_commit_reports_the_loss, a_two_phase_commit_is_not_read_at_open, a_damaged_two_phase_slot_refuses_the_open -->

A store's `data` carries its store format number, written and flushed to disk (fsync) when the
store is created; `ReadSession::store_format()` returns it as a `StoreFormat`, the number and the
contextdb release that wrote it. An open for writing or for reading refuses, and changes no byte:
with `StoreFormatNewer` a store a later release marked with a format this release cannot read, and
with `NotAStore` a file contextdb did not make: one the storage library made on its own, or one too short to hold the
number. Neither refusal is damage. The number is kept in two copies, each with its own check: a
store with one copy damaged opens on the other, and a store with no copy that passes its check is
refused with `StoreCorrupted`, naming bytes 3840 to 4095 of `data`, and is left unchanged. For a
later format the message names the release that marked the store and says `the store is not damaged
and nothing was changed`, and its help is `install that release of contextdb, or a newer one`; for a file contextdb
did not make it says that no contextdb release made it. A read session already open when a later
release raises the number meets the same refusal at its next read. A request on the channel from a
process of another store format is refused with `OwnerRefused`, naming the release and the format
the writer runs; nothing is changed.
<!-- enforced by: every_new_store_carries_its_line_synced_before_redbs_magic, a_damaged_format_line_is_refused_as_damage_unless_the_other_line_is_sound, a_store_this_release_did_not_mark_is_refused_by_its_line_and_left_unchanged, a_store_raised_under_a_running_reader_is_refused_at_its_next_read_never_as_damage, a_writer_refuses_a_request_that_names_another_store_format, each_way_a_request_fails_has_its_kind -->

If the store reports `StoreCorrupted`, stop its writers and preserve the folder before
attempting recovery. Reopening after a kill checks pages and clears abandoned coordination
files; it does not rewrite a damaged row, index or schema record. There is no CLI repair,
reset or salvage command. Restore a known-good stopped-store copy into a separate folder,
or recreate the store from the application's source data. Keep the damaged copy for
diagnosis; never delete coordination files to try to repair content.
<!-- enforced by: every_damaged_record_is_told_as_damage_by_each_path_that_meets_it, every_damaged_vector_record_is_told_as_damage_by_each_path_that_meets_it, every_damaged_schema_record_is_told_as_damage_or_read_as_tables_that_print -->

## The `contextdb` program

The `contextdb-cli` package beside this one builds `contextdb`, a SQL shell for a store.
Install it from the checkout, then open a store with it:

```text
cargo install --path <your checkout>/crates/contextdb-cli --locked
contextdb ./notes --write
```

```text
contextdb ./notes            read the store, also while another process writes it
contextdb ./notes --write    read and write it, creating it if it is missing
```

`--write` opens without the store's code, which the program that owns the store gives: its
callback schedules wait for that program, and a write that needs an unregistered Rust trigger is refused with
`CallbackMissing` naming the trigger.

A statement ends at `;`. `BEGIN;`, `COMMIT;` and `ROLLBACK;`, each also with `TRANSACTION` or
`WORK` behind it, run a transaction, which needs `--write`; a `BEGIN` inside a transaction, and a
`COMMIT` or `ROLLBACK` outside one, change nothing, answer `ok` and print a `warning:` line on the
error stream; `.tables` lists the tables, `.schema <table>` prints a table's declaration,
`.explain <sql>` prints how a statement would be answered without running it. `.help` lists
everything that can be typed, `.help create sink` shows how one thing is written and what it does,
and `.help vector` shows the lines of each statement that have the word.
A table's name behind `.schema`, `\d`, `purge --table` and `inspect key --table` is read as SQL
reads it: lower case without quotes, as written between double quotes, as in `.schema "My Table"`.
A terminal takes one pair of quotes away, so there it is `--table '"My Table"'`. Text that is not
one whole name, as `orders WHERE id = 1`, is refused. When `--table
Orders` can mean two tables, `"Orders"` and `orders`, nothing is done and the refusal shows how
each is written.
`DECLARE <name> [NO SCROLL] CURSOR FOR <query>;`, `FETCH [<n> | NEXT] [FROM | IN] <name>;` and
`CLOSE <name>;` or `CLOSE ALL;` page a read as PostgreSQL's do. `FETCH` gives one row unless
given a count, and a finished cursor gives empty pages until it is closed or a new `DECLARE`
takes its place; a cursor with rows left must be closed first. One cursor is open at
a time and never beside a transaction, since it reads committed data only: `DECLARE` in a
transaction and `BEGIN` with a cursor open are refused, and so are `SCROLL` and `WITH HOLD`. A
name with no cursor is refused with `cursor "<name>" does not exist`; `CLOSE ALL` always
succeeds and leaves a transaction as it was. With
statements piped in there is no prompt, and a refusal does not stop what comes after it. A
refused statement or command is told on the error stream: `Error: ` with what is wrong, then a
line each for what else there is to say, `note:` a fact, `help:` one thing to do, and `usage:`
how it is written, when that is what was wrong. A syntax of more than four lines is not repeated
there; the line says which `.help` shows it. A limit that was reached names the flag that raises
it. The rest still run. A
piped run exits 1 if any statement or command was refused, an unknown command and `.schema` of
a table that is not there included, and 0 otherwise. A piped run that meets a line that is not
text ends there with `Error: line 4 of the input is not text` (the line's
number) and the reason, exit status 1, and a transaction it had open is not committed. An output pipe closed
by the reader is not an error: the program stops and exits 0. However the input arrives, the exit status is 1 when the
store could not be opened or closed, and 2 when the command line itself is refused. `--json`
prints one JSON document per statement or command, and on the error stream one for each refusal
and for whatever the shell says by itself. A refusal is
`{"error":{"message","note","help","usage","class","detail","line"}}`: `detail.kind` is the
error's name, such as `table_not_found`, with its numbers beside it, and `class` says what to look
at, `sql` the statement, `io` the store and who holds it, `command` what was typed to the shell, and
`not_supported` a command that this version does not have. A vector in a result is a JSON array of numbers, each written at the full
precision of the 32-bit value that is stored, so a number may print with more digits than
were typed, where the table a person reads shows `[0.1, ...]`. `contextdb --help` has the
commands, the flags and the exit statuses.

## Numbers

[Performance](https://github.com/context-graph-ai/contextdb/blob/HEAD/docs/performance/README.md) lists each speed or size promise, its counted
guard and the last measured result. Each result names its machine, measurement date and source
commit. A new figure is measured at landing; the earlier results remain dated historical evidence.
`./scripts/numbers.sh` prints descriptive figures when run on a machine with the stated fixtures.

## Questions

**Do a row, its relationships and its vectors commit together?** Yes. A relationship is a row in
a table of edges (`source_id`, `target_id`, `edge_type`) and a vector is a column of a row, so
all three are rows of tables, and one commit writes every row of it, the values kept beside
them, the index entries, the counts, the schema records and the vector part's records in one
storage transaction: after a kill either all of it is there or none. A statement run on its own
is a commit of its own; to write a row, its edges and its vector together, run the statements in
one `Database::transaction` and call `commit`, and a transaction dropped or rolled back writes
none of them.

A store has one disk limit, the most its files may hold together: a size, or no limit. A new store has
none. `SET DISK_LIMIT 512M`, `db.set_disk_limit(DiskLimit::from_mib(512))`, the shell's
`--disk-limit 512M` and `DatabaseOpenOptions::disk_limit` all set it, and the store remembers it
for every later open; `SET DISK_LIMIT UNLIMITED` and `DiskLimit::Unlimited` remove it. A limit
given at open is saved by a commit once the store is open, and nothing is written when it is the
limit the store remembers. Only a session that writes can set it; a read session shows the
store's. A raised limit is in force for the commit that saves it, so a store full at its limit
takes a higher one with nothing deleted, and a commit that fails leaves the old limit in force. A
lowered limit takes effect once the commit that saves it has succeeded, so that commit is held to
the limit before it: on a file with no free page it makes the file a little longer, and a store
full at its limit cannot commit it until something is freed.

`SHOW DISK_LIMIT`, and `SET DISK_LIMIT` in its place of `ok`, answer `limit | used | available`:
the limit, the bytes of the folder (`data` and the stores of statements and cursors in `spill/`), and how much the store can still grow, which is the smaller of the
room under the limit and the free space on the disk the file is on (the disk's free space when
there is no limit). A limit below the file's length is taken: the file is then over its limit,
`used` is above `limit`, `available` is 0, and the file does not grow. The shell says so after the
row, and says when the disk has less free than the limit allows. `db.disk_limit()` returns
`DiskLimit::Bytes(n)` or `DiskLimit::Unlimited`.

A write that would grow the file past its limit is refused with `DiskLimitExceeded`; a write
that fits in free pages inside the file still succeeds. A write that would grow the file when the
disk has no room is refused with `DiskFull`, the file keeps its old length, and the handle stays
usable; free space on the disk and run the statement again. The error names the disk limit and what
the store's files take, when there is a limit, and the bytes the disk has left. It says that nothing
was saved, and whether old events had already been deleted to make room under the limit. Both
refusals leave committed work intact.

Before a write is refused for the disk, reads give way to it, because a read can be run again:

1. The temporary files of sorts, joins and cursors that are open are removed.
2. Read sessions held at one moment, cursors and copies that keep old versions of rows are ended.
   One that is idle is ended at once. One that is at work ends at its next look, at the latest after
   1,024 rows; the write waits for it, one minute unless `DatabaseOpenOptions::callback_wait` is set.
   If it has not ended by then and the write is refused, it still ends at that look.
3. Under a disk limit, the oldest saved events are deleted, but not where a sink is declared to
   refuse writes. When the disk itself is full below the limit, no event is deleted.

A read that was ended is refused with `ReadEndedForWrite`, which says whether its temporary files or
the old versions of rows it kept took the space; run it again. This holds for readers in other
processes too. A `SELECT` or a transaction of the handle that writes is not ended.

Once room was made, the write goes on in the same call, before any other write, and no code of a
trigger runs twice for it. Where reads gave way, an `INSERT` or a transaction is written
again as it is. Everything else runs again from its start, but a statement whose commit ran such
code, and a transaction for which events were deleted, are refused, and the error says to run them
again.
`parse_size` reads a size in bytes as the settings read it.
