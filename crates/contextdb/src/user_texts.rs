//! Every text that a user is told, each once: how a thing is typed and what it does, what went wrong
//! and what to do about it. What fills the texts in and prints them stands here too.
//!
//! The place that finds an error gives its name and its values, and no text. Nobody writes code to
//! print an error. Nothing of the engine is used here: every module may use this one.

use std::{
    borrow::Cow,
    fmt::{self, Display},
    path::PathBuf,
    sync::Arc,
};

/// Writes a list of errors: the enum, and the one function that fills in their templates.
///
/// `#[error]` is what is wrong, `#[note]` a fact beside it, each `#[help]` one thing to do, and
/// `#[usage]` names the entry that says how the thing is written. A gap `{field}` is filled from
/// the field; an argument after the template fills a `{}`. `#[source]` names the field with the
/// error behind this one, whose other parts are told too.
///
/// An error stands in the block of its class, which a program reads to know what to look at: `sql`
/// the statement, `io` the store and who holds it, `command` what was typed to the shell.
#[doc(hidden)]
#[macro_export]
macro_rules! user_texts {
    // How a statement, a command or a flag is written, and what it does.
    ($(#[$about:meta])* pub enum $list:ident { $(
        #[usage($usage:literal)]
        #[does($does:literal)]
        $(#[note($note:literal)])?
        $entry:ident = $name:literal,
    )* }) => {
        $(#[$about])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub enum $list { $(#[doc = $does] $entry,)* }
        impl $list {
            pub const ALL: &[Self] = &[$(Self::$entry),*];
            pub fn help_entries() -> impl Iterator<Item = $crate::HelpEntry> {
                Self::ALL.iter().map(|entry| entry.help_entry())
            }
            pub const fn help_entry(self) -> $crate::HelpEntry {
                match self { $(Self::$entry => $crate::HelpEntry {
                    name: $name,
                    usage: std::borrow::Cow::Borrowed($usage),
                    does: $does,
                    note: [$(Some($note),)? None][0],
                },)* }
            }
        }
        impl $crate::GapValue for $list {
            fn text(&self, _: $crate::OptionName) -> std::borrow::Cow<'_, str> {
                self.help_entry().usage
            }
        }
    };
    // What goes wrong. An error carries values of `types`, such as the id of an event, so its type is
    // made there; its texts stand here.
    (errors) => {
    $crate::user_texts! {
    /// Every refusal and failure of this library. Its name says which error it is.
    #[non_exhaustive]
    pub enum Error {
    sql {
    // The text of a statement.
    /// The text does not read as SQL. `word` stands at the place, or is the one before it.
    #[error("syntax error at line {line}, column {column}, at or near '{word}'")]
    #[usage(statement)]
    UnexpectedWord { line: usize, column: usize, word: String, statement: Option<SqlStatement> },
    #[error("syntax error at line {line}, column {column}: the statement ends too soon")]
    #[usage(statement)]
    StatementEndsTooSoon { line: usize, column: usize, statement: Option<SqlStatement> },
    /// A text that does not read, of which no statement is known.
    #[error("syntax error at line {line}, column {column}")]
    SyntaxError { line: usize, column: usize },
    /// A `CREATE SINK` that does not read. Its text is not repeated, since a clause can hold a
    /// secret.
    #[error("syntax error at line {line}, column {column}: invalid CREATE SINK clause")]
    #[usage(SqlStatement::CreateSink)]
    InvalidCreateSink { line: usize, column: usize },
    #[error("nesting of {depth} is deeper than the limit of {most}")]
    NestingTooDeep { depth: usize, most: usize },
    #[error("the number {number} is out of range")]
    NumberOutOfRange { number: String },
    #[error("duplicate {clause} clause")]
    DuplicateClause { clause: &'static str },
    #[error("{clause} names '{name}' twice")]
    NamedTwice { clause: &'static str, name: String },
    #[error("invalid value for {name}: '{value}'")]
    #[help("give {takes}")]
    InvalidValue { name: String, value: String, takes: Vec<Takes> },
    /// A clause of a VECTOR column was given a value it does not take. Returned by `CREATE TABLE`
    /// and `ALTER TABLE`, which then change nothing.
    #[error("invalid value for {option} of {index}: '{value}'")]
    #[help("give {takes}")]
    InvalidVectorOption {
        index: Box<VectorIndexRef>,
        option: &'static str,
        value: String,
        takes: Vec<Takes>,
    },
    /// `text` is not an event id, `<commit>.<index>`.
    #[error("'{text}' is not an event id")]
    #[help("write commit.index, such as 41.0")]
    EventIdInvalid { text: String },
    /// The supplied text is not a store UUID.
    #[error("'{text}' is not a store id")]
    #[help("give a UUID")]
    StoreIdInvalid { text: String },
    /// The statement writes a `$name` and the call bound no value to it.
    #[error("no value is bound to ${name}")]
    ParameterNotBound { name: String },
    // What this library does not run.
    /// A statement or a clause that a later version of the library reads. `what` is its words.
    #[error("{what} is not supported in this version of the library")]
    NotSupported { what: String },
    /// `WITH RECURSIVE`.
    #[error("WITH RECURSIVE is not supported in this version of the library")]
    #[usage(SqlStatement::Select)]
    RecursiveCteNotSupported,
    #[error("{setting} cannot be SET: it is given when a read session is opened")]
    #[help("open one with {}", OpenOption::CacheShare)]
    SettingGivenAtOpen { setting: String },
    #[error("STORAGE_COMPACTION MAX_SWEEPS is not part of this library")]
    #[note("a background job compacts in small steps and VACUUM compacts at once")]
    MaxSweepsNotSupported,
    #[error("{clause} (...) is not part of this library: the index sizes its own groups and \
             measures how far a search scans")]
    #[help("leave it out")]
    #[help("for the true nearest rows write USE VECTOR EXACT or SEARCH_MODE EXACT")]
    #[help("to move the size from which AUTO uses the index write INDEXING_THRESHOLD")]
    #[help("to bound how far a search scans write PROBES n")]
    IndexOptionsNotSupported { clause: String },
    #[error("WITH (quantization = 'SQ4') is not part of this library")]
    #[help("write 'SQ8' to store one byte a component, or leave the clause out to store each \
            vector as given")]
    Sq4NotSupported,
    #[error("row_vector(...) beside <=> is not part of this library")]
    #[help("a scalar subquery supplies another row's vector")]
    RowVectorNotSupported,
    /// `column MATCH pattern`.
    #[error("MATCH is not supported in this version of the library")]
    #[help("write body @@ 'words'")]
    MatchNotSupported,
    /// `CREATE PROCEDURE`.
    #[error("a stored procedure is not supported in this version of the library")]
    #[usage(SqlStatement::CreateFunction)]
    #[help("write CREATE FUNCTION, which keeps one statement that a trigger runs")]
    StoredProcNotSupported,
    #[error("a function with arguments is not supported in this version of the library")]
    #[usage(SqlStatement::CreateFunction)]
    FunctionArgumentsNotSupported,
    #[error("the function {name} is not supported in this version of the library")]
    #[help("{}", match name.to_lowercase().as_str() {
        "to_tsvector" | "to_tsquery" | "websearch_to_tsquery" | "plainto_tsquery"
        | "phraseto_tsquery" => {
            "write body @@ 'words' for all the words, ORDER BY body <@> 'words' LIMIT 10 for the \
             best with any of them, or body @@ phraseto_tsquery('words') for words side by side"
        }
        "ts_rank" | "ts_rank_cd" => "write ORDER BY body <@> 'words' without DESC: less is better",
        _ => "",
    })]
    FunctionNotSupported { name: String },
    #[error("EXISTS is not supported in this version of the library")]
    #[help("write the SELECT inside IN, or alone as one value, reading no row of the statement \
            around it")]
    ExistsNotSupported,
    /// A subquery reads a row of the statement around it.
    #[error("a subquery that reads a row of the statement around it is not supported in this \
             version of the library")]
    #[help("write it inside IN, or alone as one value, reading no row of the statement around it")]
    CorrelatedSubqueryNotSupported,
    /// A window function other than `ROW_NUMBER() OVER ([PARTITION BY ...] ORDER BY ...)`.
    #[error("this form of {function} OVER is not supported in this version of the library")]
    #[help("write one ROW_NUMBER() OVER ([PARTITION BY ...] ORDER BY ...) of plain columns in a \
            SELECT")]
    WindowFunctionNotSupported { function: String },
    #[error("ROW_NUMBER() OVER beside GROUP BY or an aggregate is not supported in this version of \
             the library")]
    WindowBesideGroupsNotSupported,
    #[error("a column's number in ORDER BY or GROUP BY is not supported in this version of the \
             library")]
    ColumnNumberNotSupported,
    #[error("more than one table in FROM without JOIN is not supported in this version of the \
             library")]
    #[usage(SqlStatement::Select)]
    TableListNotSupported,
    #[error("a FROM that names no table is not supported in this version of the library")]
    #[usage(SqlStatement::Select)]
    FromWithoutTable,
    #[error("a graph pattern with no COLUMNS is not supported in this version of the library")]
    #[usage(SqlStatement::Select)]
    GraphWithoutColumns,
    #[error("a label on a node of a graph pattern is not supported in this version of the library")]
    #[usage(SqlStatement::Select)]
    NodeLabelNotSupported,
    #[error("GRAPH_TABLE beside a JOIN is not supported in this version of the library")]
    #[usage(SqlStatement::Select)]
    GraphBesideJoinNotSupported,
    #[error("< and > between JSON values is not supported in this version of the library")]
    JsonOrderComparisonNotSupported,
    #[error("< and > between row values is not supported in this version of the library")]
    RowValueOrderComparisonNotSupported,
    /// `written`, which is `<=>`, `<@>` or `best_match`, stands in a write.
    #[error("{written} in an UPDATE, DELETE or PURGE is not supported in this version of the \
             library")]
    #[help("put it into a SELECT that gives the keys: WHERE id IN (SELECT id FROM ...)")]
    NotSupportedInWrite { written: &'static str },
    #[error("EXPLAIN of this statement is not supported in this version of the library")]
    #[usage(SqlStatement::Explain)]
    ExplainNotSupported,
    #[error("this statement gives no rows to read")]
    StatementGivesNoRows,
    #[error("a VECTOR column has used up its 4,294,967,296 partition numbers")]
    PartitionNumbersUsedUp,
    #[error("a word index has used up its 4,294,967,296 row numbers")]
    #[help("drop the index and create it again: that numbers only the rows there are")]
    WordRowNumbersUsedUp,
    // A statement that reads as SQL and cannot run as written.
    #[error("{function} stands only in a select list, in ORDER BY or, for an aggregate, in HAVING")]
    #[help("{}", match function.as_ref() {
        "best_match" => "write it alone, beside no GROUP BY, aggregate or ROW_NUMBER(), and put \
                         that SELECT into a WITH to do more with it",
        _ => "",
    })]
    FunctionMisplaced { function: &'static str },
    #[error("a row value, (a, b), stands only on either side of =, <> or IN")]
    RowValueMisplaced,
    #[error("a row value needs as many values as the one it is compared with")]
    RowValueLengthsDiffer,
    #[error("'{text}' is compared with a JSON field, which reads it as JSON, and it is no JSON")]
    #[help("write '{json}' for the string")]
    TextComparedWithJsonField { text: String, json: String },
    #[error("cannot compare TEXT with JSON")]
    #[help("compare a field of the JSON as text, as in data->>'status'")]
    TextComparedWithJson,
    #[error("TEXT beside JSON must contain valid JSON")]
    #[help("write it as JSON, as in '\"paid\"'")]
    TextIsNotJson,
    #[error("-> and ->> take a JSON value, then a field's name or a place in an array")]
    JsonFieldOperandsInvalid,
    #[error("cannot compare {left} with {right}")]
    #[help("{}", match (left.as_ref(), right.as_ref()) {
        ("TEXT", "UUID") | ("UUID", "TEXT") => "cast the text, as in case_txt::uuid",
        _ => "",
    })]
    NotComparable { left: ColumnType, right: ColumnType },
    /// `CAST(value AS type)` or `value::type` of a value whose type is not cast to that one.
    #[error("cannot cast type {from} to {to}")]
    #[help("{}", match from.as_ref() { "JSON" => "take the field as text, with ->>", _ => "" })]
    CannotCast { from: ColumnType, to: ColumnType },
    /// A text that is cast to UUID and spells none.
    #[error("invalid input syntax for type uuid: \"{text}\"")]
    InvalidUuid { text: String },
    #[error("integer out of range")]
    IntegerOutOfRange,
    #[error("division by zero")]
    DivisionByZero,
    #[error("the remainder % takes two whole numbers")]
    RemainderOfReal,
    #[error("arithmetic needs numbers on both sides")]
    #[help("two vectors are compared with <=>, and two times with <->, where a time is a column, \
            NOW(), a $name bound to a TIMESTAMP or, beside one of these, a text such as \
            '2026-01-31T09:00:00Z'")]
    ArithmeticNeedsNumbers,
    #[error("cannot negate a value that is not a number")]
    NegateNeedsNumber,
    #[error("<=> needs a vector on both sides")]
    #[help("write [1.0, 0.0], its text '[1, 0]', or a $name bound to a vector")]
    DistanceNeedsVectors,
    #[error("<=> needs two vectors of one length")]
    VectorLengthsDiffer,
    #[error("<=> needs finite vector components")]
    VectorNotFinite,
    /// `<@>` over a text that is no column with a word index, or over a UNION or a GRAPH_TABLE whose
    /// SELECTs or tables do not read by one and the same index.
    #[error("<@> needs one word index on {}", match column.as_ref() { "" => "a column", _ => &column })]
    #[help("write {}", match create.as_ref() { "" => "<@> behind a column that has such an index", _ => &create })]
    #[help("over a UNION write <@> in each SELECT of the UNION, and over a GRAPH_TABLE join the ids \
            it gives to one table and write <@> there")]
    NoSingleWordIndex { column: String, create: String },
    /// `@@` over a UNION or a GRAPH_TABLE that has no one language to read the words in.
    #[error("the tables of this GRAPH_TABLE or the SELECTs of this UNION read {column} in different \
             languages; write the condition in each SELECT")]
    #[help("over a GRAPH_TABLE join the ids it gives to one table and write the condition there")]
    UnionLanguagesDiffer { column: String },
    /// `body @@ plainto_tsquery('english', 'words')`: the word index of the column has the language.
    #[error("{function} takes only the words")]
    #[help("write body @@ {function}('words'): the language is set once, by CREATE INDEX name ON \
            table USING words (column) WITH (LANGUAGE = 'english')")]
    TakesOnlyWords { function: &'static str },
    /// `body <@> title`: a word is rare or not for a whole statement, never for a row.
    #[error("the words of <@> are a text in quotes or a $name, the same for the whole statement")]
    #[help("write body <@> 'words' or body <@> $words")]
    FitWordsNotFixed,
    #[error("best_match {because}")]
    #[help("write best_match(body <@> 'words', embedding <=> $vector)")]
    BestMatchArgumentsInvalid { because: NotAClue },
    #[error("RAISE takes one text literal")]
    RaiseNeedsText,
    #[error("column reference \"{column}\" is ambiguous")]
    AmbiguousColumn { column: String },
    #[error("ORDER BY \"{column}\" is ambiguous")]
    AmbiguousOrderBy { column: String },
    #[error("the column {column} must be in GROUP BY or inside an aggregate")]
    ColumnNotGrouped { column: String },
    #[error("{function} takes one argument")]
    AggregateArgumentCount { function: String },
    #[error("{function} needs numbers, and the column {column} holds none")]
    AggregateNeedsNumbers { function: String, column: String },
    #[error("function {function}(vector) does not exist")]
    AggregateOfVectors { function: String },
    #[error("for SELECT DISTINCT, ORDER BY expressions must appear in the select list")]
    DistinctOrderByNotSelected,
    #[error("the SELECTs of a UNION give the same number of columns, of types that match")]
    UnionColumnsDiffer,
    #[error("the ORDER BY of a UNION names columns of its result, not expressions")]
    UnionOrderByExpression,
    #[error("{clause} ${name} needs a whole number that is not negative")]
    CountParameterInvalid { clause: &'static str, name: String },
    #[error("table name \"{name}\" specified more than once")]
    TableNamedTwice { name: String },
    #[error("derived table has more column aliases than columns")]
    TooManyColumnAliases,
    #[error("a SELECT inside an expression gives one column")]
    SubqueryColumnCount,
    #[error("more than one row returned by a subquery used as an expression")]
    SubqueryRowCount,
    #[error("a subquery has values only where its statement runs it")]
    SubqueryNotRun,
    #[error("INSERT INTO {table} gives {values} values for {columns} columns")]
    InsertValueCount { table: String, values: usize, columns: usize },
    #[error("{column} is named twice as a column {table} is written in")]
    ColumnWrittenTwice { table: String, column: String },
    #[error("ON CONFLICT ({columns}) names neither the primary key nor a UNIQUE rule of {table}")]
    ConflictTargetNotUnique { table: String, columns: String },
    #[error("{table}'s key takes {values} value(s), in key order")]
    KeyValueCount { table: String, values: usize },
    #[error("a JSON or VECTOR value cannot be part of a key")]
    ValueNotKeyable,
    #[error("this report accepts no {clause}")]
    #[usage(statement)]
    ReportTakesNoClause { clause: &'static str, statement: Option<SqlStatement> },
    #[error("this setting has no report options")]
    #[usage(statement)]
    SettingTakesNoClause { statement: Option<SqlStatement> },
    #[error("the text is not one CREATE TABLE statement")]
    #[usage(SqlStatement::CreateTable)]
    NotCreateTable,
    // A graph pattern.
    #[error("{table} holds no edges: a graph pattern needs a table with source_id UUID, target_id \
             UUID and edge_type TEXT")]
    NotAnEdgeTable { table: String },
    #[error("a step of a graph pattern is followed at least once, and its lower bound is not above \
             its upper bound: {{{min},{max}}} cannot be followed")]
    GraphStepBounds { min: u32, max: u32 },
    #[error("a graph pattern needs a node id key or index")]
    NodeIdNotIndexed,
    #[error("a graph pattern asks {table} which nodes this handle may see, and needs a key or an \
             index that begins with its id")]
    NodeTableIdNotIndexed { table: String },
    #[error("COLUMNS gives id, depth and the id of a node the pattern names, and works nothing out \
             of them")]
    GraphColumnComputed,
    #[error("COLUMNS {column} is read from the node's row, and the tables that carry it give \
             different types: {types}")]
    #[help("name the pattern in a WITH and join each table to it")]
    GraphColumnTypesDiffer { column: String, types: String },
    /// No table that a graph pattern reaches has the column.
    #[error("project column not found: {column}")]
    GraphColumnNotFound { column: String },
    /// A graph pattern's upper bound is above the deepest walk the engine makes.
    #[error("graph traversal depth {depth} is above the limit of {max} hops")]
    #[help("ask for fewer hops")]
    BfsDepthExceeded { depth: u32, max: u32 },
    /// A variable-length graph pattern was written with no upper bound.
    #[error("a variable-length pattern has no upper bound")]
    #[help("give it one, as in ->{{1,3}}")]
    UnboundedTraversal,
    // A search by vector.
    /// A vector written into a VECTOR column, or the vector of a search, holds a number that
    /// is not finite. `position` counts its numbers from zero. Returned by the INSERT or UPDATE
    /// that wrote it, or by a planned nearest-first, limited similarity search. Ordinary
    /// distance expressions outside that search path do not perform this finite check.
    #[error("vector {index} contains a non-finite component at position {position}")]
    InvalidVectorValue { index: VectorIndexRef, position: usize },
    /// The vector of a search has a different length from the dimension its VECTOR column
    /// declares. `expected` is the declared dimension, `actual` the length given.
    /// Applies to planned nearest-first, limited similarity searches. Other distance
    /// expressions return `VectorLengthsDiffer` on a mismatch when a non-NULL row is evaluated.
    #[error("vector index dimension mismatch on {index}: expected {expected}, got {actual}")]
    VectorIndexDimensionMismatch { index: VectorIndexRef, expected: usize, actual: usize },
    /// A planned nearest-first, limited similarity search names a non-VECTOR column
    /// on the left of `<=>`, or `SHOW VECTOR_PARTITIONS FOR` names one. Other distance expressions
    /// take only what holds vectors.
    #[error("unknown vector index {index}")]
    UnknownVectorIndex { index: VectorIndexRef },
    /// A write would have given the column more partitions than its `MAX_PARTITIONS` allows:
    /// a row with a vector arrived under partition key values no row with a vector has yet.
    /// Returned by the INSERT or UPDATE that brought the row, which then changes nothing and
    /// leaves its transaction usable. Returned by a commit only when another transaction made
    /// a partition while this one was open; nothing of that commit is written.
    /// Also returned when ALTER COLUMN SET MAX_PARTITIONS is below the current count.
    #[error("vector partition limit reached on {index}: MAX_PARTITIONS is {max_partitions}")]
    #[help("raise it with ALTER TABLE ... ALTER COLUMN ... SET MAX_PARTITIONS, or use fewer values \
            of the partition key")]
    VectorPartitionLimitExceeded { index: VectorIndexRef, max_partitions: u32 },
    /// A search asked for `INDEXED`, with `USE VECTOR INDEXED` or through the column's
    /// `SEARCH_MODE INDEXED`, and a partition it selects has no index that can answer now, for
    /// this `reason`. Such a search is never answered with an exact scan under the indexed name;
    /// `EXACT` and `AUTO` answer, and a background job builds the index or brings it up to its
    /// writes.
    #[error("{index} cannot be searched INDEXED for this statement now: its index {reason}")]
    #[help("try again when it is built, or use EXACT or AUTO")]
    VectorIndexedRouteUnavailable { index: VectorIndexRef, reason: AvailabilityReason },
    /// A search asked for `INDEXED` with a filter on rows that no index or key serves for some
    /// partition it selects. Only the schema or the statement cures it.
    #[error("{index} cannot be searched INDEXED with this filter: no index or key gives the rows \
             the filter passes")]
    #[help("use EXACT or AUTO, or declare an index that serves the filter")]
    VectorIndexedFilterUnserved { index: VectorIndexRef },
    /// INDEXED cannot screen partitions containing rows hidden from this reader.
    #[error("{index} cannot be searched INDEXED by this narrowed reader")]
    #[help("use EXACT or AUTO")]
    VectorIndexedNarrowed { index: VectorIndexRef },
    /// `USE VECTOR AUTO` or `EXACT` was written in a SELECT that orders by no `<=>` and no `best_match`.
    #[error("USE VECTOR needs ORDER BY column <=> vector, or best_match, in the same SELECT")]
    #[usage(SqlStatement::Select)]
    UseVectorRequiresVectorOrder,
    /// `clause`, which is `USE VECTOR INDEXED` or `USE RANK`, was written in a SELECT that is no
    /// search for the nearest rows of one table.
    #[error("{clause} needs a search for the nearest rows of one table, and this SELECT {because}")]
    #[help("write the search as a SELECT of its own, with FROM one table, ORDER BY column <=> vector, \
            {clause} and LIMIT n, and put it into a WITH to do more with its rows")]
    #[help("leave {clause} out: then {}", match clause.as_ref() {
        "USE RANK" => "the rows come in the order of their distance",
        _ => "every row is compared",
    })]
    NotAVectorSearch { clause: &'static str, because: NotASearch },
    /// `USE RANK` was written in a SELECT whose one sort key is not `column <=> vector`, nearest
    /// first.
    #[error("USE RANK requires ORDER BY column <=> vector as its one sort key, nearest first")]
    #[usage(SqlStatement::Select)]
    UseRankRequiresVectorOrder,
    /// `USE RANK` was written in a SELECT with no `LIMIT`.
    #[error("USE RANK requires LIMIT")]
    #[usage(SqlStatement::Select)]
    UseRankRequiresLimit,
    /// `USE RANK` named a sort key the searched column declares no rank policy for.
    #[error("no rank policy named {sort_key} is declared on {index}")]
    RankPolicyNotFound { index: VectorIndexRef, sort_key: String },
    #[error("{name} is read more than once, and not every reading leaves out the same states of \
             {table} (EXCLUDE VECTOR)")]
    #[help("write one name in the WITH for each reading")]
    StatesExcludedFromSearch { table: String, name: String },
    // Names, and what a write breaks.
    /// The statement names a table that is not declared. Carries the bare table name. Returned
    /// by `execute`, `declaration`, `table_meta`, `explain` and `guard_row_conditions`.
    #[error("table not found: {name}")]
    TableNotFound { name: String },
    /// The statement or a declaration names a column its table does not have. For a name
    /// written with a qualifier that is no table or alias of the statement, `table` is the
    /// qualifier as written. Returned by `execute`, `explain` and `guard_row_conditions`.
    #[error("column not found: {}", qualified(&table, &column))]
    ColumnNotFound { table: String, column: String },
    /// `DROP INDEX` named an index its table does not have, without `IF EXISTS`.
    #[error("index not found: {}", qualified(&table, &index))]
    IndexNotFound { table: String, index: String },
    #[error("{kind} '{name}' does not exist")]
    DeclarationNotFound { kind: &'static str, name: String },
    #[error("{kind} '{name}' for table '{table}' does not exist")]
    DeclarationNotFoundOnTable { kind: &'static str, name: String, table: String },
    /// No stored sink has this name.
    #[error("sink not declared: {sink_name}")]
    #[help("declare it with CREATE SINK")]
    SinkNotDeclared { sink_name: String },
    /// An INSERT or UPDATE wrote a value that is not of its column's type. The only
    /// conversions are quoted text into a UUID, TIMESTAMP, JSON or VECTOR column, a UUID into a
    /// TEXT column and an INTEGER into a REAL column; text that does not read as the column's type, and a vector whose
    /// length is not the declared dimension, are refused. `expected` is the column's SQL type
    /// and `actual` what was given.
    #[error("column type mismatch: {} expected {expected}, got {actual}",
            qualified(&table, &column))]
    ColumnTypeMismatch { table: String, column: String, expected: String, actual: String },
    /// An INSERT or UPDATE left no value in a column declared NOT NULL.
    #[error("column {table}.{column} is NOT NULL")]
    ColumnNotNullable { table: String, column: String },
    /// A row with this primary key, or with these values under a UNIQUE rule, is already
    /// there. `column` names every column of the rule in declared order, joined by a comma and
    /// a space; `key` is the values the refused row has in them, as text.
    ///
    /// Returned by the INSERT or UPDATE when the other row is already visible to it. Returned
    /// by `Transaction::commit` when another commit took the key or the values while the
    /// transaction was open; then nothing of the transaction was committed.
    #[error("unique constraint violation: {table} ({column}) = ({key})")]
    UniqueViolation { table: String, column: String, key: String },
    /// A commit would leave a row of `table` that names a parent row that is not there. `columns`
    /// are the referencing columns and `key` the values they hold, as text.
    #[error("foreign key violation: {table} ({columns}) = ({key}) has no row in {parent}")]
    ParentRowMissing { table: String, columns: String, parent: String, key: String },
    /// A commit would remove a row of `parent`, or change the values it is named by, while a row
    /// of `table` points at it.
    #[error("foreign key violation: {parent} is still referenced by {table} ({columns}) = ({key})")]
    RowStillReferenced { table: String, columns: String, parent: String, key: String },
    /// An UPDATE, a DELETE or an `ON CONFLICT DO UPDATE` named a table declared `IMMUTABLE`.
    #[error("table {table} is IMMUTABLE: an UPDATE may set only its VECTOR columns, and DELETE and ON \
             CONFLICT DO UPDATE are refused")]
    ImmutableTable { table: String },
    /// A statement would change a column declared `IMMUTABLE`: an UPDATE that assigns it, or
    /// an ALTER that drops or renames it.
    #[error("column {table}.{column} is IMMUTABLE: it is set when the row is inserted and never \
             changed")]
    ImmutableColumn { table: String, column: String },
    /// An UPDATE, or the `DO UPDATE` of an INSERT, would give a row another primary key. `key` is
    /// the key the row has, `column` the first of its columns whose value would change and
    /// `new_value` what the statement gives it.
    #[error("the primary key of a row cannot be changed: {table}.{column} of the row ({key}) would \
             become {new_value}")]
    #[help("{help}")]
    #[help("keep a value that changes in a column of its own")]
    ImmutablePrimaryKey {
        table: String,
        column: String,
        key: String,
        new_value: std::sync::Arc<str>,
        help: KeyHelp,
    },
    /// An UPDATE would move a row's state to one its table's `STATE MACHINE` does not list
    /// after the state the row is in.
    #[error("invalid state transition of {table}.{column}: {from} -> {to}")]
    InvalidStateTransition { table: String, column: String, from: String, to: String },
    /// An edge of a type its table lists under `DAG` would close a cycle.
    #[error("cycle detected: this {edge_type} edge of {table} would close a cycle")]
    CycleDetected { table: String, edge_type: String },
    /// A propagation declared `ABORT ON FAILURE` met a row that its table's `STATE MACHINE` may
    /// not move to `state`.
    #[error("propagation aborted on {table}: a row that follows cannot be moved to {state}: its \
             table lists no such move from the state the row is in")]
    PropagationAborted { table: String, state: String },
    /// A write would store a row key, a partition-key tuple or the values of a maintained count
    /// longer than the engine keeps: values that identify a row or a group and are kept whole.
    /// `key` is `primary key`, the VECTOR column's name or the count's list as declared. A
    /// value of any length may be indexed: an index is never the reason for this refusal.
    #[error("key too long: the {key} of {table} takes {bytes} bytes and the limit is {limit}")]
    #[help("use a shorter one: these values identify a row or a group and are kept whole")]
    KeyTooLong { table: String, key: String, bytes: u64, limit: u64 },
    /// A statement wrote a `TXID` value above its own transaction's number.
    #[error("TXID {value} is above this transaction's own number, {max}")]
    TxIdOutOfRange { value: u64, max: u64 },
    /// SQL reached RAISE. A trigger keeps this cause inside TriggerFunctionFailed.
    #[error("{message}")]
    Raised { message: std::sync::Arc<str> },
    // A table's declaration.
    #[error("table '{table}' already exists: CREATE TABLE never redefines a table, so nothing was \
             changed")]
    #[help("CREATE TABLE IF NOT EXISTS leaves an existing table as it is")]
    TableExists { table: String },
    #[error("table '{table}' declares the column '{column}' twice")]
    ColumnDeclaredTwice { table: String, column: String },
    #[error("table '{table}' declares more than one PRIMARY KEY")]
    #[help("write one, over one column or several")]
    PrimaryKeyTwice { table: String },
    #[error("the DEFAULT of '{table}.{column}' must be NULL, TRUE, FALSE, a number, quoted text, \
             NOW() or uuidv7()")]
    DefaultNotConstant { table: String, column: String },
    #[error("{clause} constraint references unknown column '{column}'")]
    ConstraintColumnNotFound { clause: &'static str, column: String },
    #[error("FOREIGN KEY names {own} columns and REFERENCES {parent}")]
    ReferenceColumnCount { own: usize, parent: usize },
    #[error("table '{table}': REFERENCES {parent}({columns}) names columns that no PRIMARY KEY or \
             UNIQUE rule covers in that order")]
    #[help("reference a key, or declare the UNIQUE rule on the parent first")]
    ReferenceNotToKey { table: String, parent: String, columns: String },
    #[error("table '{table}': '{column}' cannot reference {parent}: the two columns need one type, \
             which is not REAL, and each is named once")]
    ReferenceTypesDiffer { table: String, column: String, parent: String },
    #[error("MAINTAIN COUNT DEFAULT takes a declared list away, and a new table has none")]
    NoCountListToDrop,
    #[error("table '{table}': the MAINTAIN COUNT list ({columns}) is written twice")]
    #[help("write it once")]
    CountListTwice { table: String, columns: String },
    #[error("table '{table}': the MAINTAIN COUNT list ({columns}) names a column twice")]
    #[help("name it once")]
    CountColumnTwice { table: String, columns: String },
    #[error("table '{table}': the MAINTAIN COUNT list ({columns}) is led by none of the table's \
             indexes ({indexes}), so nothing could read the count")]
    #[help("declare a UNIQUE rule that begins with these columns, or leave the list out")]
    CountListNotIndexed { table: String, columns: String, indexes: String },
    #[error("table '{table}': the MAINTAIN COUNT list ({columns}) holds every column of a key or a \
             UNIQUE rule, so its count is at most one")]
    #[help("leave the list out")]
    CountListIsUnique { table: String, columns: String },
    #[error("RETAIN names no direction")]
    #[help("write {clause} as a clause of its own")]
    RetainNamesDirection { clause: &'static str },
    #[error("table '{table}' declares IMMUTABLE with HISTORY CURRENT ONLY: an IMMUTABLE table has \
             no older version to drop")]
    #[help("leave one of the two out")]
    ImmutableWithHistory { table: String },
    #[error("table '{table}' declares IMMUTABLE with RETAIN: an IMMUTABLE table has no row to \
             expire")]
    #[help("leave one of the two out")]
    ImmutableWithRetain { table: String },
    #[error("table '{table}' declares a STATE MACHINE over a state that is IMMUTABLE: a state that \
             is never changed has no next state")]
    #[help("leave one of the two out")]
    ImmutableState { table: String },
    #[error("table '{table}' declares a STATE MACHINE over a column of its PRIMARY KEY: a key \
             cannot be changed, so every change of the state would be refused")]
    #[help("keep the state in a column of its own")]
    KeyState { table: String },
    #[error("table '{table}' declares HISTORY CURRENT ONLY on a table that sends its rows out and \
             keeps the first write: another machine would take a newest value as the first")]
    #[help("write SYNC CONFLICT KEEP LATEST or SYNC OFF")]
    CurrentOnlyKeepsFirst { table: String },
    #[error("table '{table}' declares RETAIN ... SYNC SAFE without a PRIMARY KEY")]
    #[help("declare a PRIMARY KEY so delivered rows have an identity")]
    SyncSafeWithoutKey { table: String },
    #[error("table '{table}' declares RETAIN ... SYNC SAFE, which waits for a delivery that SYNC \
             OFF and SYNC PULL ONLY never make")]
    #[help("leave SYNC SAFE out, or choose a direction that delivers")]
    SyncSafeWithoutDelivery { table: String },
    #[error("table '{table}' declares EXCLUDE VECTOR for '{state}', no state of its STATE MACHINE")]
    ExcludedStateUnknown { table: String, state: String },
    #[error("table '{table}' declares PROPAGATE ON EDGE, which finds a row's edges by its id")]
    #[help("declare id UUID")]
    PropagateWithoutId { table: String },
    #[error("table '{table}' declares DAG, which is for a table of edges")]
    #[help("declare source_id UUID, target_id UUID and edge_type TEXT, or leave DAG out")]
    DagWithoutEdges { table: String },
    #[error("table '{table}' declares EXPIRES on two columns")]
    #[help("declare it on one TIMESTAMP column")]
    ExpiresTwice { table: String },
    #[error("table '{table}': {rule} stands on another type than {wanted}")]
    #[help("declare {rule} on a {wanted} column")]
    RuleOnWrongType { table: String, rule: &'static str, wanted: ColumnType },
    #[error("column '{table}.{column}' is a primary key or access column and cannot declare NOT IN \
             EVENTS")]
    KeyColumnNotInEvents { table: String, column: String },
    #[error("column '{table}.{column}' is used by FOLLOWS PARENT PURGE and cannot declare NOT IN \
             EVENTS")]
    PurgeColumnNotInEvents { table: String, column: String },
    /// This and the next five refuse a `PARTITION_KEY` or `MAX_PARTITIONS` clause that cannot
    /// stand. Returned by `CREATE TABLE` and `ALTER TABLE`, which then change nothing.
    #[error("{index}: a PARTITION_KEY column may appear only once")]
    PartitionColumnTwice { index: VectorIndexRef },
    #[error("{index}: PARTITION_KEY may not contain the vector column itself")]
    PartitionByItself { index: VectorIndexRef },
    #[error("{index}: PARTITION_KEY references a column that does not exist in the same table")]
    PartitionColumnNotFound { index: VectorIndexRef },
    #[error("{index}: PARTITION_KEY takes UUID, TEXT, INTEGER, BOOLEAN, TIMESTAMP or TXID columns")]
    PartitionColumnType { index: VectorIndexRef },
    #[error("{index}: every PARTITION_KEY column must be NOT NULL")]
    PartitionColumnNullable { index: VectorIndexRef },
    #[error("{index}: MAX_PARTITIONS requires PARTITION_KEY")]
    #[usage(SqlStatement::CreateTable)]
    MaxPartitionsWithoutKey { index: VectorIndexRef },
    /// A PRIMARY KEY, a UNIQUE rule or an index was declared over a JSON or VECTOR column, or a
    /// PRIMARY KEY or a UNIQUE rule over a REAL column. One path into a JSON column may be
    /// indexed; a path into a column of another type is refused with this too. Returned by
    /// `CREATE TABLE` and `CREATE INDEX`.
    #[error("column not indexable: {table}.{column} has type {column_type}")]
    ColumnNotIndexable { table: String, column: String, column_type: ColumnType },
    /// `CREATE INDEX` gave a name another index of the table already has.
    #[error("duplicate index: {table}.{index}")]
    #[help("drop it first, or choose another name")]
    DuplicateIndex { table: String, index: String },
    /// `CREATE INDEX ... USING words` names more than one column, or a column that has a word
    /// index already.
    #[error("{because}")]
    #[help("write one index for each TEXT column")]
    WordIndexColumnInvalid { because: NotAWordIndex },
    /// `CREATE INDEX` gave a name that begins with `__pk_`, `__unique_`, `__fk_`,
    /// `__graph_` or `__retain_`, which the
    /// engine keeps for the indexes it makes itself. `prefix` is the one the name begins with.
    #[error("reserved index name: {table}.{name} uses reserved prefix `{prefix}`")]
    ReservedIndexName { table: String, name: String, prefix: String },
    #[error("table '{table}': '{index}' names {columns} columns, and a key, a UNIQUE rule or an \
             index names at most 32")]
    #[help("name fewer")]
    IndexTooWide { table: String, index: String, columns: usize },
    #[error("invalid rank policy on {index}: it joins the unknown table '{joined}'")]
    RankPolicyTableNotFound { index: VectorIndexRef, joined: String },
    #[error("invalid rank policy on {index}: '{joined}' has no column '{column}'")]
    RankPolicyColumnNotFound { index: VectorIndexRef, joined: String, column: String },
    #[error("invalid rank policy on {index}: no index of '{joined}' leads with '{column}'")]
    #[help("create one first")]
    RankPolicyNotIndexed { index: VectorIndexRef, joined: String, column: String },
    #[error("invalid rank policy on {index}: the table needs one column to find the row of \
             '{joined}' by, and has {found}: {columns}")]
    RankPolicyJoinUnclear { index: VectorIndexRef, joined: String, found: usize, columns: String },
    #[error("invalid rank policy on {index}: its FORMULA is not a formula: {error}")]
    #[source(error)]
    RankPolicyFormula { index: VectorIndexRef, error: Box<Error> },
    #[error("invalid rank policy on {index}: its FORMULA reads '{column}', which is not a column \
             of exactly one of the table and '{joined}'")]
    RankPolicyColumnUnclear { index: VectorIndexRef, joined: String, column: String },
    #[error("invalid rank policy on {index}: its FORMULA reads '{column}', which is no numeric \
             column")]
    RankPolicyColumnNotNumeric { index: VectorIndexRef, column: String },
    #[error("ACL REFERENCES '{grants}.{access}' on '{table}.{column}': grant table '{grants}' does \
             not exist")]
    GrantTableNotFound { table: String, column: String, grants: String, access: String },
    #[error("ACL grant table '{grants}' is missing column '{column}' (expected {wanted})")]
    GrantColumnNotFound { grants: String, column: String, wanted: ColumnType },
    #[error("ACL grant table '{grants}' column '{column}' must be {wanted}, found {actual}")]
    GrantColumnType { grants: String, column: String, wanted: ColumnType, actual: ColumnType },
    #[error("the store has exhausted its schema numbers")]
    SchemaNumbersUsedUp,
    // A change to a table, or a drop.
    #[error("table '{table}' is referenced by table '{by}', so it was not dropped")]
    #[help("drop table '{by}' first")]
    TableStillReferenced { table: String, by: String },
    #[error("{kind} '{name}' is used by {by_kind} '{by}', so it was not dropped")]
    #[help("drop {by_kind} '{by}' first")]
    DeclarationStillUsed { kind: &'static str, name: String, by_kind: &'static str, by: String },
    #[error("column '{table}.{column}' is not a VECTOR column, and this clause is a VECTOR \
             column's")]
    NotAVectorColumn { table: String, column: String },
    #[error("table '{table}': the added column '{column}' declares PRIMARY KEY")]
    #[help("declare a table's key with the table")]
    AddedPrimaryKey { table: String, column: String },
    #[error("table '{table}': the added column '{column}' declares NOT NULL with no DEFAULT on a \
             table that has rows, which would have nothing to read in it")]
    #[help("give it a DEFAULT")]
    AddedNotNull { table: String, column: String },
    #[error("table '{table}' already has a column '{column}'")]
    #[help("choose another name")]
    ColumnExists { table: String, column: String },
    #[error("column '{table}.{column}' is named by route '{route}', so it was not dropped")]
    #[help("drop the route first")]
    ColumnInRoute { table: String, column: String, route: String },
    #[error("column '{table}.{column}' is named by the table's {rule}, so it was not dropped")]
    ColumnInRule { table: String, column: String, rule: &'static str },
    #[error("column '{table}.{column}' is referenced by another table, so it was not dropped")]
    #[help("drop the column or the table that references it first")]
    ColumnStillReferenced { table: String, column: String },
    /// `DROP COLUMN` without `CASCADE` named a column that `index` is over.
    #[error("column {table}.{column} is used by the index {index}")]
    #[help("drop the index first, or write CASCADE")]
    ColumnInIndex { table: String, column: String, index: String },
    #[error("column '{table}.{column}' is in the PRIMARY KEY, which stays as the table declared \
             it, so it is neither dropped nor renamed")]
    ColumnInKey { table: String, column: String },
    #[error("column '{table}.{column}' is one of the three columns that make this DAG table a \
             table of edges, so it is neither dropped nor renamed")]
    ColumnOfEdges { table: String, column: String },
    #[error("column '{table}.{column}' is named by event type '{event_type}', so it is neither \
             dropped nor renamed")]
    ColumnInEventType { table: String, column: String, event_type: String },
    /// An ALTER would drop or rename a column of a VECTOR column's `PARTITION_KEY`.
    /// `index` is the VECTOR column.
    #[error("column {table}.{column} is in the PARTITION_KEY of {table}.{index}")]
    #[help("to change the key, declare a new table with the key you want and copy the rows")]
    VectorPartitionKeyInUse { table: String, column: String, index: String },
    /// A DROP or an ALTER named a table, a column or an index that the rank policy `policy`
    /// reads.
    #[error("{table}.{column} is read by the rank policy {policy} on {index}")]
    #[help("drop the column or the table that declares the policy")]
    DropBlockedByRankPolicy {
        table: String,
        column: String,
        policy: String,
        index: Box<VectorIndexRef>,
    },
    #[error("index name \"{index}\" is ambiguous: tables {tables}")]
    #[usage(SqlStatement::DropIndex)]
    AmbiguousIndex { index: String, tables: String },
    // Functions, triggers, schedules, event types, sinks and routes.
    #[error("{kind} '{name}' already exists")]
    DeclarationExists { kind: &'static str, name: String },
    #[error("a function's text is one SELECT, INSERT, UPDATE or DELETE statement")]
    #[usage(SqlStatement::CreateFunction)]
    FunctionNotOneStatement,
    #[error("'{name}' is a function built into the engine")]
    FunctionBuiltIn { name: String },
    #[error("`${parameter}` in function '{function}' is not a name of contextdb")]
    #[help("without a dot there are $event_id, $event_at and $event_route; a column of the row is \
            $table.column")]
    FunctionParameter { function: String, parameter: String },
    #[error("function '{function}' reads the rows of two tables, '{first}' and '{second}': a \
             function reads the one row that fired it")]
    FunctionReadsTwoTables { function: String, first: String, second: String },
    #[error("{kind} '{name}' cannot run function '{function}': {error}")]
    #[source(error)]
    FunctionCannotRun { kind: &'static str, name: String, function: String, error: Box<Error> },
    #[error("AFTER takes one change per trigger")]
    #[usage(SqlStatement::CreateTrigger)]
    TriggerOnTwoChanges,
    #[error("trigger '{trigger}' on table '{table}' runs function '{function}', which reads a row \
             of table '{read}'")]
    TriggerFunctionTable { trigger: String, table: String, function: String, read: String },
    #[error("trigger '{trigger}' on table '{table}' cannot run function '{function}': column \
             '{table}.{column}' does not exist")]
    TriggerFunctionColumn { trigger: String, table: String, function: String, column: String },
    #[error("a schedule without a callback runs in whole seconds: {every}")]
    #[usage(SqlStatement::CreateSchedule)]
    ScheduleNotWholeSeconds { every: String },
    #[error("schedule '{schedule}' has no representable next due time")]
    ScheduleDueOutOfRange { schedule: String },
    #[error("schedule '{schedule}' runs a callback and emits no schedule event")]
    ScheduleRunsCode { schedule: String },
    #[error("schedule '{schedule}' has no callback")]
    ScheduleWithoutCallback { schedule: String },
    #[error("event type '{name}' is a name kept for the engine's own events: commit, setting.*, \
             schema.*, row.*, schedule.*, sink.* and access.*")]
    ReservedEventType { name: String },
    #[error("INCLUDE requires an INSERT, UPDATE or DELETE event type")]
    #[usage(SqlStatement::CreateEventType)]
    IncludeWithoutRow,
    #[error("event type '{event_type}' cannot INCLUDE column '{column}', which declares NOT IN \
             EVENTS")]
    IncludeNotInEvents { event_type: String, column: String },
    #[error("sink '{sink}' requires MAX_WAITING_BYTES with OVERFLOW_POLICY 'refuse-writes'")]
    #[usage(SqlStatement::CreateSink)]
    SinkNeedsWaitingBytes { sink: String },
    #[error("sink '{sink}' has waiting deliveries and cannot change delivery kind")]
    SinkKindInUse { sink: String },
    #[error("route '{route}' cannot filter a purge event with WHERE")]
    RouteFiltersPurge { route: String },
    /// `subject` is "a schedule" or "a sink suspension", here and in `RouteFunctionReadsRow`.
    #[error("route '{route}' cannot filter {subject} by a row column")]
    RouteFiltersSchedule { route: String, subject: &'static str },
    #[error("route '{route}' cannot filter on column '{table}.{column}', which declares NOT IN \
             EVENTS")]
    RouteFilterNotInEvents { route: String, table: String, column: String },
    #[error("a route's WHERE cannot take what begins with `{part}`; the route was not declared")]
    #[help("compare a column with a fixed value, as in confidence > 0.45, test it with IS NULL, \
            LIKE or ->>, or name a BOOLEAN column alone")]
    RouteConditionNotTaken { part: String },
    #[error("a route cannot compare all of '{table}.{column}', which is JSON")]
    #[help("to compare a field of it, write {column}->>'field' = 'text'")]
    RouteComparesJson { table: String, column: String },
    #[error("route '{route}' supplies table '{table}' to function '{function}', which reads a row \
             of table '{read}'")]
    RouteFunctionTable { route: String, table: String, function: String, read: String },
    #[error("route '{route}' supplies {subject} to function '{function}', which reads a row of \
             table '{read}'")]
    RouteFunctionReadsRow { route: String, subject: &'static str, function: String, read: String },
    #[error("route '{route}' cannot run function '{function}': table '{table}' has no column \
             '{column}'")]
    RouteColumnNotFound { route: String, function: String, table: String, column: String },
    #[error("route '{route}' cannot run function '{function}' on PURGE: column '{table}.{column}' \
             is outside the primary key")]
    RouteColumnNotInKey { route: String, function: String, table: String, column: String },
    #[error("route '{route}' cannot run function '{function}' on DELETE: column '{table}.{column}' \
             is omitted and the row will be gone")]
    RouteColumnOmitted { route: String, function: String, table: String, column: String },
    // Definitions.
    #[error("a definition holds only CREATE TABLE, CREATE INDEX, CREATE FUNCTION, CREATE TRIGGER, \
             CREATE EVENT TYPE, CREATE SINK, CREATE ROUTE, CREATE SCHEDULE and SET")]
    NotADeclaration,
    #[error("two definitions are named '{name}'")]
    DefinitionNamedTwice { name: String },
    #[error("{definition}: {error}")]
    #[source(error)]
    DefinitionRefused { definition: String, error: Box<Error> },
    #[error("{definition}, line {line}: {error}")]
    #[source(error)]
    DefinitionLineRefused { definition: String, line: u32, error: Box<Error> },
    #[error("'{name}' differs from the store: the store has \"{store}\", the file has \"{file}\"")]
    DefinitionDiffers { name: String, store: String, file: String },
    // Transactions, and code the store runs.
    /// `Transaction::execute` was asked to write a row in a transaction that had declared a
    /// table or an index, or to declare one in a transaction that had written a row.
    /// Declarations and row writes commit in separate transactions.
    #[error("a transaction either declares tables or writes rows")]
    #[help("run it in a transaction of its own, not in a callback")]
    MixedSchemaAndRowWrite,
    #[error("a table or an index was declared while this transaction was open, so nothing of it \
             was committed")]
    #[help("run it again")]
    SchemaChanged,
    /// `Transaction::commit` found that another commit had changed rows this transaction
    /// updated or deleted since the transaction read them, or rows it asked to stay as they
    /// were until it committed. `count` is the number of such rows. Nothing of the transaction
    /// was committed; run the whole transaction again. Only a transaction that was open across
    /// another commit can meet this.
    #[error("{count} row(s) that this transaction had checked were changed by another one before \
             it committed, so nothing was committed")]
    #[help("read the rows again and retry")]
    ConditionalUpdateConflict { count: u64 },
    /// `PURGE`, `VACUUM`, `DROP SINK`, `ALTER SINK .. RESUME`, `ALTER SINK .. SKIP EVENT`,
    /// `ALTER SCHEDULE .. RESUME` and `REGENERATE STORE_ID` must each run as a statement
    /// of its own, outside an explicit transaction or a trigger's save.
    #[error("{statement} cannot run in a transaction with other statements")]
    #[help("run it alone: not in a transaction, nor in a callback")]
    RequiresStandaloneExecution { statement: &'static str },
    #[error("table '{table}' is listed twice")]
    TableListedTwice { table: String },
    #[error("table '{table}' has no declared erasure key")]
    NoErasureKey { table: String },
    /// A Rust trigger or callback schedule needs code absent from this open.
    /// `declaration` identifies the trigger or schedule. `code` is the missing
    /// registration. The write is refused, including when a SQL sink attempted it.
    #[error("`{declaration}` has no code `{code}` in this process")]
    #[help("run it in a program that names this code in its open options")]
    CallbackMissing { declaration: String, code: String },
    /// Callback writes exceeded the carried cascade bound; nothing commits.
    #[error("trigger cascade depth exceeded for {trigger_name}: depth {depth}")]
    TriggerCascadeDepthExceeded { trigger_name: String, depth: u32 },
    /// The statement of `function_name` failed while the trigger `trigger_name` ran it for a
    /// row. The commit was refused and nothing of it was saved. `error` is the statement's
    /// refusal.
    #[error("trigger {trigger_name} ran function {function_name}, whose statement was refused, so \
             the write was refused: {error}")]
    #[source(error)]
    TriggerFunctionFailed { trigger_name: String, function_name: String, error: Box<Error> },
    /// A host callback panicked; nothing of its transaction commits.
    #[error("trigger callback failed for {trigger_name}: panic: {panic}")]
    TriggerCallbackFailed { trigger_name: String, panic: String },
    /// The schedule missed more than one run and recorded the count.
    #[error("schedule '{schedule}' missed {missed_runs} runs and made none of them, as its policy \
             'fail-and-audit' says; it goes on when it is due next")]
    ScheduleMissedRuns { schedule: String, missed_runs: u64 },
    /// A write waited past `callback_wait` behind a trigger's callback.
    #[error("a write waited {waited_ms} ms for the callback of trigger '{callback}' to end, and \
             was refused")]
    CallbackActive { callback: String, waited_ms: u64 },
    /// A trigger's code asked its save for a `SET` or a `DROP TRIGGER`.
    #[error("refused in a callback: {operation}")]
    CallbackReentry { operation: String },
    /// Code that the store runs during a commit called a method of the database itself.
    #[error("refused in a callback: a call that changes or controls the store")]
    ControlInCallback,
    /// A sink's code asked for `PURGE`, `DROP SINK`, `ALTER SINK .. SKIP EVENT`,
    /// `REGENERATE STORE_ID` or `Database::seek_sink`.
    #[error("refused in a sink: {statement}")]
    StatementInSink { statement: String },
    /// A background job panicked. Its completed steps remain committed.
    #[error("maintenance panicked: {panic}")]
    MaintenancePanicked { panic: String },
    /// A thread did not start, or a background job failed while `VACUUM` waited for it. Its
    /// completed steps remain committed.
    #[error("maintenance failed: {reason}")]
    MaintenanceFailed { reason: String },
    // Sinks and the log of events.
    /// This write would take the sink over its declared waiting-byte limit.
    #[error("sink '{sink}' would have more than its MAX_WAITING_BYTES waiting after this write, so \
             the write was refused")]
    #[help("let the sink deliver")]
    #[help("end a failed delivery with ALTER SINK ... SKIP EVENT 'commit.index'")]
    #[help("for a larger limit write CREATE OR REPLACE SINK with all its clauses and a larger \
            MAX_WAITING_BYTES")]
    #[help("to drop its oldest waiting events instead, write it so with OVERFLOW_POLICY 'drop-oldest'")]
    #[help("for no limit write it without both clauses, MAX_WAITING_BYTES and OVERFLOW_POLICY")]
    SinkBacklogFull { sink: String },
    /// The sink stands at another event or has none waiting.
    #[error("sink '{sink}' is not at event {event_id}; {at}")]
    SinkNotAtEvent { sink: String, event_id: EventId, at: Option<EventId> },
    #[error("a commit cause needs a saved event id and a positive depth")]
    CommitCauseIncomplete,
    /// A SQL function already handles this sink's deliveries.
    /// The attempted callback registration changed nothing.
    #[error("sink '{sink}' runs a SQL function and cannot accept a callback")]
    SinkIsSqlFunction { sink: String },
    /// A principal-scoped handle cannot register another principal.
    #[error("principal-scoped handles cannot register sinks for another principal")]
    SinkPrincipalMismatch,
    /// The event asked for was removed from the log. `oldest` is where the log begins now.
    #[error("event {requested} is no longer in the log, which begins at {oldest}; nothing was \
             moved")]
    #[help("seek to {oldest} or a later event, once the log holds one")]
    #[help("ALTER SINK .. SEEK OLDEST, or `seek_sink` with `None`, starts at the oldest event kept, or in \
            an empty log at the next one saved")]
    HistoryTrimmed { requested: EventId, oldest: EventId },
    /// The event asked for is past the newest one kept.
    #[error("event {requested} is not saved, and the newest event is {newest}; nothing was moved")]
    #[help("seek to {newest} or an earlier event")]
    #[help("ALTER SINK .. SEEK OLDEST, or `seek_sink` with `None`, starts at the oldest event kept, or in \
            an empty log at the next one saved")]
    EventNotSaved { requested: EventId, newest: EventId },
    /// An event was asked for, and the log keeps none.
    #[error("event {requested} is not saved, and the log is empty; nothing was moved")]
    #[help("ALTER SINK .. SEEK OLDEST, or `seek_sink` with `None`, starts at the oldest event kept, or in \
            an empty log at the next one saved")]
    LogEmpty { requested: EventId },
    /// One commit numbers its events up to 4,294,967,294.
    #[error("this transaction saves more events than one commit can number")]
    #[help("split the write into smaller transactions")]
    TooManyEvents,
    /// One text or a list in a saved event exceeded the 32-bit length the format can hold.
    #[error("a name, a key or a list in this event is longer than a saved event can hold")]
    #[help("shorten it")]
    EventPartTooLong,
    /// The bytes waiting for a sink would exceed what 64 bits can count.
    #[error("more bytes would wait for sink '{sink}' than can be counted")]
    #[help("split the write into smaller transactions")]
    SinkBytesUncountable { sink: String },
    #[error("this event is saved with its row or its routes, not as a change of its own")]
    EventNeedsItsRow,
    #[error("saved event does not supply table '{table}'")]
    EventWithoutTable { table: String },
    #[error("saved event does not supply column '{table}.{column}'")]
    EventWithoutColumn { table: String, column: String },
    // Who may see and do what.
    /// A principal was asked for with an empty issuer or subject, which names no one. Returned
    /// by [`crate::Subject::id`], [`crate::Principal::agent`] and their kind, before any handle,
    /// reader or sink can be given it.
    #[error("a principal needs an issuer and a subject that are not empty: an empty one names no \
             one")]
    PrincipalEmpty,
    /// A principal read from a saved commit names the engine itself, as its actor or as the
    /// one it acted for, and was asked to be kept as one a handle may act as. Returned by
    /// `Principal::try_from`; no host acts as the engine.
    #[error("the engine's own principal, `system`, cannot be given to a handle, reader or sink")]
    PrincipalSystem,
    /// A handle narrowed to some Contexts wrote a row outside them.
    #[error("context scope violation: this row of {table} is outside the Contexts this handle was \
             given")]
    ContextScopeViolation { table: String },
    /// A handle narrowed by scope labels wrote a row its labels do not allow.
    #[error("scope label violation: this row of {table} is outside the labels this handle was \
             given")]
    ScopeLabelViolation { table: String },
    /// A handle wrote a row that its principal holds no grant for.
    #[error("access denied: this handle's principal holds no grant for this row of {table}")]
    AclDenied { table: String },
    /// A table with an `ACL REFERENCES` column was read through a narrowed handle that names
    /// no principal able to hold grants.
    #[error("table {table} is access-controlled")]
    #[help("name a principal on the handle or the read session")]
    PrincipalRequired { table: String },
    /// A narrowed handle ran a statement only the handle that declared no narrowing may run.
    #[error("{statement} reaches every Context, label and principal")]
    #[help("run it on a handle or session that has no narrowing")]
    AdminRequired { statement: String },
    // Read sessions and their limits.
    /// `ReadSession::execute` was given a statement that is not read-only.
    /// `SELECT`, `SHOW` and `EXPLAIN` are read-only, and `RESET STATEMENT_STATISTICS` runs too, for
    /// it changes nothing in the store. Writes and declarations are refused.
    #[error("this statement writes and this session only reads")]
    #[help("open the store for writing, with {}", OpenOption::Write)]
    ReadOnlySession,
    /// A statement ran past its statement timeout (SQLSTATE 57014).
    #[error("canceling statement due to statement timeout")]
    #[help("raise {}", OpenOption::StatementTimeout)]
    StatementTimeout,
    /// The caller canceled a statement (SQLSTATE 57014).
    #[error("canceling statement due to user request")]
    QueryCanceled,
    /// A purge cut off this held view before it could publish its answer.
    #[error("a PURGE began while this read was open, so the read was stopped")]
    #[help("run it again; reopen a cursor or a one-moment session")]
    AuthoritativeErasure,
    /// A write found no room on the disk while this read held some that it needed. What can be
    /// done again gives way to what would be lost.
    #[error("this read was ended: a write needed the disk space that {held} took")]
    #[help("run it again for fewer rows, with WHERE or LIMIT, or first make room: raise \
            DISK_LIMIT, or free space on this disk")]
    ReadEndedForWrite { held: HeldByRead },
    // Asking the program that writes the store.
    #[error("a request handler is already connected")]
    #[help("disconnect it first")]
    HandlerConnected,
    // The store and its files.
    /// This process already writes the store, and the open gave neither a deadline nor a
    /// cancel to wait with: `Database::clone` gives a second handle.
    #[error("this process already writes the store at {path}")]
    #[help("clone its handle, or wait with a deadline or a cancel, but not inside its own open")]
    DatabaseOpenInThisProcess { path: PathBuf },
    /// The caller cancelled its writer open while a writer or readers hold the store.
    #[error("the open was cancelled while the store at {path} was held, by a writer or by readers")]
    OpenCancelled { path: PathBuf },
    /// The program has let go of the store a sink was using.
    #[error("the store {path} is closed: the program has let go of it")]
    StoreClosed { path: PathBuf },
    /// No program has the store open for writing, so nothing runs its background jobs.
    #[error("the jobs of {path} run only while a program has it open for writing; none has now, and \
             nothing runs")]
    #[help("SHOW SINKS and SHOW SCHEDULES show what is saved")]
    JobsUnknown { path: PathBuf },
    /// The program that writes the store left no readable report of its background jobs.
    #[error("the program that has {path} open could not write how its jobs stand")]
    #[note("the drive may be full")]
    JobsNotWritten { path: PathBuf },
    #[error("SET MEMORY_LIMIT is above the {limit_bytes}-byte limit this session was opened with")]
    #[help("open the store again with this limit as {}, and SET MEMORY_LIMIT there for the store \
            to remember it", OpenOption::MemoryLimit)]
    MemoryLimitAboveOpen { limit_bytes: u64 },
    #[error("START_RATIO {start} has to be above STOP_RATIO {stop}")]
    #[help("give one that keeps to that, or set the other ratio first")]
    CompactionRatios { start: f64, stop: f64 },
}
command {
    // Read sessions and their limits.
    /// Only SELECT statements can be opened as cursors.
    #[error("only a SELECT or a SHOW reads through a cursor")]
    #[help("run this statement without a cursor")]
    CursorInvalidStatement,
}
io {
    // Read sessions and their limits.
    /// A bounded read would exceed this declared limit; the session stays usable. `value` is the
    /// limit in force; for a time it is in milliseconds.
    #[error("read limit {option} exceeded ({value})")]
    #[help("raise {option}")]
    ReadLimitExceeded { option: OpenOption, value: u64 },
    /// The statement names a table that `ReadLimits::tables` does not list.
    #[error("this session reads only the tables in its ReadLimits::tables, not table {table}")]
    #[help("open a read session without that list")]
    TableNotAllowed { table: String },
    /// A report on the whole store, asked of a session with a list in `ReadLimits::tables`.
    #[error("this session reads only the tables in its ReadLimits::tables, not a report on the \
             whole store")]
    #[help("open a read session without that list")]
    ReportNotAllowed,
    // Asking the program that writes the store.
    /// No writer is listening at this store.
    #[error("no writer is listening")]
    #[help("start the writer and ask again")]
    OwnerNotRunning,
    /// The writer is closing.
    #[error("the writer is closing")]
    #[help("ask again when it is back")]
    OwnerNotServing,
    /// The writer, or its handler, refused the request. `reason` has the parts that it was told with.
    #[error("the writer refused: {reason}")]
    #[source(reason)]
    OwnerRefused { reason: Diagnostic },
    #[error("the writer runs contextdb {} (store format {}, process {writer}), and this contextdb \
             {release} uses format {format}; nothing was changed",
            RELEASE, StoreFormat::this().number)]
    #[help("send the request from contextdb {}", RELEASE)]
    OwnerFormatDiffers { writer: u32, release: String, format: u32 },
    #[error("the request names no store format")]
    RequestWithoutFormat,
    #[error("namespace has no handler")]
    NamespaceNotServed,
    /// A part of the request, or the answer, is longer than can be sent or than the asker's
    /// memory limit holds.
    #[error("the {part} has {bytes} bytes and can have {most}")]
    #[help("send or ask for less")]
    OwnerLimitExceeded { part: &'static str, bytes: u64, most: u64 },
    /// The connection ended before the answer was complete.
    #[error("the connection to the writer ended")]
    #[help("ask again")]
    OwnerDisconnected,
    #[error("the path of `writer.sock` is longer than 103 bytes, in the store's folder and in the \
             one for temporary files")]
    #[help("give the store a shorter path, or set TMPDIR to a shorter one")]
    WriterSockPathTooLong,
    #[error("writer.sock in the store's folder is not a socket, so nobody can ask this writer for \
             anything")]
    #[help("remove it")]
    WriterSockNotASocket,
    // The store and its files.
    /// `ReadSession::open` found no store at this path. A read session never creates one;
    /// `Database::open` does.
    #[error("there is no store at {path}, and only an open for writing creates one")]
    #[help("open it for writing, with {}", OpenOption::Create)]
    StoreMissing { path: PathBuf },
    /// A writer open's deadline passed while another writer holds the store.
    #[error("a writer holds the store at {path}")]
    #[help("wait for it to close, or open a read session beside it as a user who may write in the \
            store's folder")]
    DatabaseLocked { path: PathBuf },
    /// A writer open's deadline passed while readers hold the store.
    #[error("readers hold the store at {path}")]
    #[help("retry in a moment, or once the readers have closed")]
    HeldByReaders { path: PathBuf },
    /// The store was not closed, since it is still in use.
    #[error("the store at {path} is still held by another handle, an open transaction or code it \
             is running")]
    #[help("close it once they have let go")]
    StoreStillHeld { path: PathBuf },
    /// Stored data failed its check when it was read. Never returned for anything else. Any
    /// call that reads the store can return it: an open, an `execute`, a commit.
    #[error("corrupt store at {path}: {reason}")]
    #[help("copy the folder {path} before you reset it")]
    #[help("contextdb doctor {path} says what is damaged, contextdb reset {path} --force empties \
            it")]
    StoreCorrupted { path: PathBuf, reason: Damage },
    /// A later release marked the store with a format that this release cannot read. The store
    /// is not damaged and nothing was changed.
    #[error("cannot use {path}: contextdb {release} marked it with store format {number}; this \
             contextdb {} reads formats 1 to {}; the store is not damaged and nothing was changed",
            RELEASE, StoreFormat::this().number)]
    #[help("install that release of contextdb, or a newer one")]
    StoreFormatNewer { path: PathBuf, release: String, number: u32 },
    /// The data file carries no store format line, so no contextdb release made it. Nothing was
    /// changed.
    #[error("cannot open {path}: its file `data` carries no contextdb store format number, so no \
             contextdb release made it; `data` was not changed")]
    #[help("give the path of a store contextdb made")]
    NotAStore { path: PathBuf },
    /// The open found the newest saved commit damaged on disk, dropped it and stood on the commit
    /// before, as [`crate::Database::opened_past_damage`] tells, and then failed with `error`.
    #[error("the newest saved commit at {path} was damaged on disk and dropped; the store opened \
             on the commit before it, then the open failed: {error}")]
    #[source(error)]
    OpenedPastDamage { path: PathBuf, error: Box<Error> },
    /// The store's folder or file could not be created, read or written, and nothing says the
    /// stored data is damaged: for one, a refused permission, or a disk that filled while data
    /// was written or flushed. Any call that touches the store can return it. `operation` is
    /// `"open"`, `"read"`, `"commit"`, `"close"`, `"purge"` or `"export"`; `"recovery"`, `"compaction"`,
    /// `"readers_hold"` or `"release"` for a step that finds or gives back free space; or
    /// `"channel"`, with the folder of the store or of the socket. `reason` is the operating
    /// system's.
    #[error("store I/O failed during {operation} at {path}: {reason}")]
    StoreIo { operation: &'static str, path: PathBuf, reason: String },
    /// A `PURGE` is saved, and what follows it failed: emptying the temporary files that may hold
    /// its rows, or the texts of failures in the report of the background jobs.
    #[error("the rows that this PURGE found are erased, but its last step failed: {error}")]
    #[note("no query, transaction or export answers with them any more; a temporary file may still \
            hold them")]
    #[source(error)]
    #[help("run the PURGE again, to finish that step")]
    #[help("if the store refuses every call, close it and open it again: opening tries to finish \
            that step too")]
    RowsErasedPurgeUnfinished { error: Box<Error> },
    #[error("a commit to the store at {path} did not finish")]
    #[note("the change is not known to be saved; the next commit that finds room may still save it")]
    #[help("where there is no room, free space on the disk, or raise or clear DISK_LIMIT")]
    #[help("if the store refuses every call, close it and open it again")]
    CommitNotFinished { path: PathBuf },
    #[error("staged on an older commit; nothing was written")]
    StagedOnOlderCommit,
    /// The data file grew for a write that then failed, and could not be made as short as it
    /// was. The store has to be opened again.
    #[error("a failed growth could not be cut back")]
    GrowthNotCutBack,
    /// A folder, or something else that is no file, stands where the store keeps its rows.
    #[error("`data` in the store's folder is not a file")]
    DataIsNotAFile,
    #[error("`disk_usage` in the store's folder is not counted: no open for writing has finished \
             counting it")]
    #[help("open the store for writing, with {}", OpenOption::Write)]
    DiskUsageNotCounted,
    /// A folder that holds only `data` is read where nothing may be made.
    #[error("the store at {path} has no folder `readers` yet, and this session may not make it")]
    #[help("open the store for writing once, with {}, as a user who may write in this folder",
           OpenOption::Write)]
    #[help("copy the folder to where you may write, and read it there")]
    ReadersFolderMissing { path: PathBuf },
    /// A file of the store, `data` or a temporary file in `spill/`, would have grown past the
    /// store's disk limit, so the growth was refused before it happened. `current_bytes` is what
    /// the store's files hold together. Nothing grew, committed work is intact and the handle
    /// stays usable.
    #[error("disk limit reached during {operation}: the store holds {current_bytes} bytes and its \
             limit is {limit_bytes} bytes")]
    #[help("{help}")]
    DiskLimitExceeded {
        operation: &'static str,
        current_bytes: u64,
        limit_bytes: u64,
        help: DiskHelp,
    },
    /// The store's disk limit allowed a file of the store, `data` or a temporary file in `spill/`,
    /// to grow, but the disk it is on had no room. The file is back at its old length, committed
    /// work is intact and the handle stays usable. `limit_bytes` is the disk limit, when there is
    /// one, `current_bytes` what the store's files hold together, `free_bytes` what this disk had
    /// left once the growth was refused, and `events` what became of the saved events before it.
    #[error("disk full during {operation}: {}; nothing was saved and {events}",
            full_disk(&limit_bytes, &current_bytes, &free_bytes))]
    #[help("free space on this disk, then run the statement again")]
    DiskFull {
        operation: &'static str,
        current_bytes: u64,
        limit_bytes: Option<u64>,
        free_bytes: u64,
        events: EventsForRoom,
    },
    /// Memory that grows with data would have passed the declared memory limit. Nothing was
    /// taken, committed work is intact, and the handle stays usable. Returned by an open whose
    /// limit is too small to open with, by any `execute` or commit, and by
    /// `Database::set_memory_limit` when the new limit is below what is in use and the room to
    /// commit one setting.
    ///
    /// `operation` says what was being done, `requested_bytes` what it asked for,
    /// `available_bytes` what was free (or the rejected new limit for a `set_limit`
    /// refusal), and `limit_bytes` the limit, all in bytes.
    #[error("memory limit reached during {operation}: {requested_bytes} bytes were needed and \
             {available_bytes} bytes of the {limit_bytes}-byte limit were free")]
    #[help("{help}")]
    MemoryLimitExceeded {
        operation: &'static str,
        requested_bytes: u64,
        available_bytes: u64,
        limit_bytes: u64,
        help: MemoryHelp,
    },
}
    } }
    $crate::user_texts! {
    /// What is wrong with a store whose data failed a check.
    #[non_exhaustive]
    pub enum Damage {
    // Those that own a text stand side by side, and none owns an error: then dropping any other is
    // one comparison, as in `ok_or(Damage::Record)` for each record read.
    Storage { said: String } = "{said}";
    Setting { said: String } = "a stored setting is refused: {said}";
    ScheduleUndeclared { name: String } = "undeclared schedule cursor '{name}'";
    IndexRows { index: String } = "index {index} disagrees with its rows";
    RetainIndexRows { table: String } =
        "the index that RETAIN keeps for {table} disagrees with its rows";
    MaintainedCount { table: String, columns: String } =
        "MAINTAIN COUNT ({columns}) of {table} differs from its rows";
    RowCount { table: String } = "row count of {table} differs from its rows";
    SinkCounts { sink: String } =
        "sink {sink} has an inconsistent count of queued deliveries or bytes";
    SinkUndeclared { sink: String } = "a place is kept for sink {sink}, which is not declared";
    FormatLines = "the store format lines at bytes 3840 to 4095 fail their checks";
    StoreIdentity = "the store identity is nil";
    Record = "a stored record is not one the store wrote";
    TransactionNumbers = "the store has exhausted its transaction numbers";
    SchemaCommit = "the schema commit is newer than the store commit";
    TableRecord = "a schema record does not read as a table";
    NamedRecord = "a schema record does not read as a named declaration";
    FunctionRecord = "a stored function's text does not read";
    StoredLink = "a stored trigger, event type, route or sink names what is not declared";
    ScheduleState = "inconsistent schedule runtime state";
    ScheduleCursor = "an invalid schedule cursor";
    RemovalMark = "no number in what waits to be removed";
    RemovalPastEnd = "what waits to be removed of a large value ends past the last place given out";
    ChangedRow = "a changed row is not where it was";
    RowCells = "a row has undeclared cells";
    VersionCells = "a version has undeclared cells";
    KeyOwner = "a record key lacks its owner";
    Owner = "a record has no declared owner";
    VersionKey = "an invalid version key";
    IndexKey = "an invalid index key";
    IndexRow = "an index entry names no row";
    IndexCut = "an index entry ends inside its cut";
    CountShort = "a stored count of rows is below the rows that it counts";
    RowCountRange = "a row count exceeds the range of INTEGER";
    KeptCountRecord = "a kept count's record does not hold its values";
    LargeValuePlace = "a large value's address or length is outside the store";
    LargeValueSlices = "a large value's slices are not the bytes its row records";
    LargeValueFront = "a large value is shorter than its tag and length";
    LargeValueLength = "a large value gives a length its bytes are not";
    LargeValueCompressed = "a compressed large value does not decode to the length it gives";
    LargeValueType = "a large value is not text, JSON or a vector";
    LargeText = "a large text is not text";
    ReducedVectorLength = "a reduced vector gives a length its bytes are not";
    ReducedVector = "a reduced vector is not a value";
    EventKey = "an invalid event key";
    EventRecord = "an invalid event record";
    RowEvent = "an invalid row event";
    AlterEvent = "an invalid ALTER TABLE event";
    RoutedEvent = "an invalid routed event";
    EventMissing = "a saved event is missing";
    WaitingEventErased = "an event that waits for a sink is erased";
    SummaryMissing = "a saved commit does not end in its summary";
    OldestEvent = "an invalid oldest-event mark";
    EventCounts = "the saved events disagree with their counts";
    PurgedRow = "a purged row is not where it was";
    SinkRecord = "an invalid sink record";
    SinkPosition = "inconsistent sink position";
    PendingDelivery = "an invalid pending delivery";
    PendingWithoutEvent = "a pending delivery names no saved event for its sink";
    RouteWithoutSink = "a selected route has no sink";
    VectorCount = "a count of the vector part is too large";
    VectorCountShort = "a count of the vector part is below what it counts";
    StagedVector = "a staged vector is not a vector record";
    VectorKey = "an invalid vector record key";
    VectorUnderWrongKey = "a vector record is under the wrong key";
    VectorOwner = "a vector record disagrees with its owner";
    VectorColumn = "a VECTOR column or its PARTITION_KEY names no column";
    PendingVector = "a pending record of the vector part is of no row with a vector";
    PendingSlot = "a pending record is not a slot";
    PartitionLength = "a partition record of the vector part is not 113 bytes";
    Partition = "a partition record of the vector part disagrees with itself";
    PartitionTuple = "a vector partition tuple differs from its declared arity";
    PartitionMean = "the mean of a partition is not what its entry says";
    Block = "a block of the vector part does not hold what it counts";
    BlockOwner = "a vector block has no owner, or is outside it";
    BlockSlots = "a vector slot is outside its block, or a block holds more than its slots";
    BlockCodes = "the codes of a block of the vector part are not one for each slot";
    GroupBounds = "a group's bounds exceed its block";
    Ivf = "an IVF of the vector part is not what its partition says";
    Centroids = "the centroids of an IVF are not as many as its groups";
    CentroidNotFinite = "a centroid of an IVF has a number that is not finite";
    Build = "the record of a build of the vector part disagrees with itself";
    BuildGroups = "the groups a build of the vector part gave a block are not one for each slot";
    BuildSlots = "a build of the vector part was given more slots than it counted";
    LeftSlot = "a record of a row that left its slot disagrees with its owner";
    WorkRow { holder: &'static str } = "a row the {holder} held is damaged";
    } }
    /// Where a sink stands, for `SinkNotAtEvent`.
    impl $crate::GapValue for Option<EventId> {
        fn text(&self, _: $crate::OptionName) -> std::borrow::Cow<'_, str> {
            match self {
                Some(id) => format!("it is at {id}").into(),
                None => "it has no event waiting".into(),
            }
        }
    }
    impl Error {
        /// All parts of it as one value, which is what everybody who shows an error prints.
        pub fn diagnostic(&self) -> Diagnostic {
            self.diagnostic_with(OpenOption::rust_name)
        }

        /// What is wrong, in one sentence, without what to do about it.
        pub fn message(&self) -> String {
            self.diagnostic().message
        }

        /// A fact that would make the message too long, where there is one.
        pub fn note(&self) -> Option<String> {
            self.diagnostic().note
        }

        /// What the user can do about it, where the engine knows. Each one is an act of its own.
        pub fn help(&self) -> Vec<String> {
            self.diagnostic().help
        }

        /// How the statement is written, where that is what was refused.
        pub fn usage(&self) -> Option<String> {
            self.diagnostic().usage
        }
    }
    impl std::error::Error for Error {}

    /// The parts of it, each under a key of its own.
    impl serde::Serialize for Error {
        fn serialize<S: serde::Serializer>(&self, to: S) -> std::result::Result<S::Ok, S::Error> {
            self.diagnostic().serialize(to)
        }
    }
    };
    // What only the shell has. The types are made in the shell; their texts stand here too.
    (shell) => {
    $crate::user_texts! {
    /// What the shell itself runs.
    pub enum ShellCommand {
    #[usage(r".tables | \dt")]
    #[does("Lists the tables.")]
    Tables = ".tables",
    #[usage(r".schema table | \d table")]
    #[does("Shows the statement that declares a table.")]
    Schema = ".schema",
    #[usage(".explain statement")]
    #[does("Says how a statement would be answered, and does not run it.")]
    Explain = ".explain",
    #[usage(r".help [words] | \? [words]")]
    #[does("Shows what can be typed, or everything about one thing.")]
    #[note("as in .help create sink, .help memory_limit or .help vector")]
    Help = ".help",
    #[usage(r".quit | .exit | \q")]
    #[does("Leaves the shell.")]
    #[note("a transaction that is still open is not saved")]
    Quit = ".quit",
    #[usage(".verify")]
    #[does("Reads and checks the whole store, as SHOW CONTENT_SIZE does.")]
    Verify = ".verify",
    #[usage(".events status")]
    #[does("Shows the event types, sinks, routes and schedules, and how much waits for each sink.")]
    EventsStatus = ".events status",
    #[usage(".trace on | off")]
    #[does("Prints behind each answer how many rows it read, how many vectors it compared and how much memory it took.")]
    Trace = ".trace",
    #[usage("BEGIN [TRANSACTION | WORK]")]
    #[does("Begins a transaction: what follows is saved together, or not at all.")]
    #[note("needs --write")]
    Begin = "BEGIN",
    #[usage("COMMIT [TRANSACTION | WORK]")]
    #[does("Saves the transaction.")]
    #[note("needs --write")]
    Commit = "COMMIT",
    #[usage("ROLLBACK [TRANSACTION | WORK]")]
    #[does("Ends the transaction and saves nothing of it.")]
    #[note("needs --write")]
    Rollback = "ROLLBACK",
    #[usage("DECLARE name [NO SCROLL] CURSOR FOR query")]
    #[does("Opens a cursor, which gives a long answer part by part.")]
    #[note("one at a time, and none while a transaction is open")]
    Declare = "DECLARE",
    #[usage("FETCH [n | NEXT] [FROM | IN] name")]
    #[does("Gives the next rows of a cursor.")]
    #[note("one row when no number is written")]
    Fetch = "FETCH",
    #[usage("CLOSE name | ALL")]
    #[does("Closes a cursor.")]
    Close = "CLOSE",
    } }
    $crate::user_texts! {
    /// What the program can be started with.
    pub enum ProgramCommand {
    #[usage("contextdb [store] [flags]")]
    #[does("Runs SQL and the commands of .help on a store, typed or from a pipe; a statement ends at `;`.")]
    #[note("without a folder it takes the one in CONTEXTDB_DB_PATH; it ends with 0 when all went well, 1 when something was \
            refused or the store failed, 2 when these words are wrong, 130 when it was interrupted")]
    Shell = "contextdb",
    #[usage("contextdb purge store --table table --force [--memory-limit size] [--write --disk-limit size]")]
    #[does("Erases every row of a table for good, as PURGE FROM does.")]
    Purge = "contextdb purge",
    #[usage("contextdb snapshot export store copy [--memory-limit size] [--read-memory size] [--read-cache-share percent]")]
    #[does("Copies a store into a new folder, also while another program writes it.")]
    #[note("the copy has an id of its own")]
    SnapshotExport = "contextdb snapshot export",
    #[usage("contextdb inspect key store --table table --key-json json [--column column ...] [--memory-limit size] [--read-memory size] [--read-cache-share percent] [--read-work n] [--read-statement-timeout-ms n] [--read-result-rows n] [--read-result-bytes n]")]
    #[does("Shows one row by its key, with its earlier versions.")]
    InspectKey = "contextdb inspect key",
    #[usage("contextdb inspect blob store --hash hash")]
    #[does("Is refused: this version has no blobs.")]
    InspectBlob = "contextdb inspect blob",
    #[usage("contextdb inspect sync-apply-state store")]
    #[does("Is refused: this version has no sync.")]
    InspectSyncApplyState = "contextdb inspect sync-apply-state",
    #[usage("contextdb doctor store [--memory-limit size] [--read-memory size] [--read-cache-share percent] [--read-statement-timeout-ms n] [--read-result-rows n] [--read-result-bytes n]")]
    #[does("Reads and checks the whole store, and changes nothing.")]
    Doctor = "contextdb doctor",
    #[usage("contextdb reset store --force [--memory-limit size] [--write --disk-limit size]")]
    #[does("Puts a new, empty store in the place of this one; everything in it is lost.")]
    Reset = "contextdb reset",
    } }
    $crate::user_texts! {
    /// Every flag of the program.
    pub enum Flag {
    #[usage("--write")]
    #[does("Opens the store for writing, and makes it when it is not there.")]
    #[note("it waits as long as another program writes the store, or a reader keeps it from opening; without --write nothing is made or changed")]
    Write = "--write",
    #[usage("--json")]
    #[does("Prints each answer as one JSON document, and each error as one on the error stream.")]
    Json = "--json",
    #[usage("--memory-limit size | unlimited | default")]
    #[does("Limits the memory of this run and saves nothing; SET MEMORY_LIMIT is what saves it.")]
    #[note("without it the saved MEMORY_LIMIT holds, and for a run without --write 16M")]
    MemoryLimit = "--memory-limit",
    #[usage("--disk-limit size | unlimited")]
    #[does("Limits what all files of the store take together, and saves it as SET DISK_LIMIT does.")]
    #[note("needs --write")]
    DiskLimit = "--disk-limit",
    #[usage("--definition file")]
    #[does("Applies the CREATE and SET statements of a file when the store is opened.")]
    #[note("needs --write; may be given several times. Where two files differ the last one counts, and a flag such as --disk-limit before both, but a table or an index that differs refuses the open")]
    Definition = "--definition",
    #[usage("--maintenance-poll-ms n")]
    #[does("Sets how many milliseconds maintenance waits before it looks for work again, and saves it as \
            SET MAINTENANCE_POLL_INTERVAL does.")]
    #[note("needs --write")]
    MaintenancePollMs = "--maintenance-poll-ms",
    #[usage("--stop-at-first-refusal")]
    #[does("Ends a run from a pipe at the first statement or command that is refused.")]
    #[note("without it the rest is still run, and the run ends with 1")]
    StopAtFirstRefusal = "--stop-at-first-refusal",
    #[usage("--read-result-rows n")]
    #[does("Refuses an answer of more rows than this.")]
    #[note("no limit without it")]
    ReadResultRows = "--read-result-rows",
    #[usage("--read-result-bytes n")]
    #[does("Refuses an answer of more bytes than this.")]
    #[note("no limit without it")]
    ReadResultBytes = "--read-result-bytes",
    #[usage("--read-work n")]
    #[does("Ends a read that has read more rows and compared more vectors than this, both counted together.")]
    #[note("no limit without it")]
    ReadWork = "--read-work",
    #[usage("--read-statement-timeout-ms n")]
    #[does("Ends a read that takes longer than this many milliseconds.")]
    #[note("5000 without it")]
    ReadStatementTimeoutMs = "--read-statement-timeout-ms",
    #[usage("--read-memory size | unlimited | default")]
    #[does("Limits the memory of the reads of this run; what needs more goes to disk or is refused.")]
    #[note("16M without it, or a quarter of a saved MEMORY_LIMIT under 64M; with --write it comes on top of --memory-limit")]
    ReadMemory = "--read-memory",
    #[usage("--read-cache-share percent")]
    #[does("Says how much of the memory of the reads is kept for what was read before, from 0 to 100 percent.")]
    #[note("a quarter without it, and 8M at least")]
    ReadCacheShare = "--read-cache-share",
    #[usage("--read-cursor-page-rows n")]
    #[does("Changes nothing in the shell, where FETCH says how many rows it gives.")]
    #[note("100 without it")]
    ReadCursorPageRows = "--read-cursor-page-rows",
    #[usage("--read-cursor-page-bytes n")]
    #[does("Limits the bytes that one FETCH gives.")]
    #[note("1048576 without it")]
    ReadCursorPageBytes = "--read-cursor-page-bytes",
    #[usage("--read-cursor-idle-ms n")]
    #[does("Ends a cursor that has had no FETCH for this many milliseconds.")]
    #[note("300000 without it, which is 5 minutes")]
    ReadCursorIdleMs = "--read-cursor-idle-ms",
    #[usage("--read-cursor-lifetime-ms n")]
    #[does("Ends a cursor this many milliseconds after its DECLARE.")]
    #[note("1800000 without it, which is 30 minutes; the lower of this and --read-cursor-idle-ms counts")]
    ReadCursorLifetimeMs = "--read-cursor-lifetime-ms",
    #[usage("--read-hydration-notice-ms n")]
    #[does("Tells how far a read is each time it has run this many milliseconds more.")]
    #[note("1000 without it")]
    ReadHydrationNoticeMs = "--read-hydration-notice-ms",
    #[usage("--table table")]
    #[does("Names the table.")]
    Table = "--table",
    #[usage("--force")]
    #[does("Says that you mean it: without it, nothing is destroyed and the command is refused.")]
    Force = "--force",
    #[usage(r#"--key-json '{"column":"id","value":{"Int64":1}}'"#)]
    #[does("Gives the key of the row as JSON.")]
    #[note("\"rest\":[[\"camera\",{\"Text\":\"front\"}]] adds the other columns of a key")]
    KeyJson = "--key-json",
    #[usage("--column column")]
    #[does("Names a column to show; may be given several times.")]
    #[note("every column without it")]
    Column = "--column",
    #[usage("--hash hash")]
    #[does("Names a blob, for inspect blob, which this version refuses.")]
    Hash = "--hash",
    #[usage("--help | -h")]
    #[does("Shows the commands and the flags of the program.")]
    Help = "--help",
    #[usage("--version | -V")]
    #[does("Shows the version of the program.")]
    Version = "--version",
    } }
    $crate::user_texts! {
    /// What the shell says by itself and is no error.
    pub enum Notice {
    CanWrite = "this session can write";
    OnlyReads = "this session only reads; --write opens the store for writing";
    Created { path: PathBuf } = "created a new store at {path}";
    WaitingForWriter { path: PathBuf } = "waiting for the program that writes {path}";
    WaitingForReaders { path: PathBuf } = "waiting for the programs that read {path}";
    OpenedPastDamage { commit: TxId } =
        "the newest saved commit was damaged on disk and dropped; the store opened on commit \
         {commit}";
    /// The open that dropped it was refused, so it did not say on which commit the store stands.
    NewestCommitDropped =
        "the newest saved commit was damaged on disk and dropped; the store opened on the commit \
         before it";
    WriterStopped { commit: TxId } =
        "the program that wrote the store has ended; reading commit {commit}";
    WriterBack { commit: TxId } =
        "a program writes the store again; reading commit {commit}";
    StillReading { ms: u64, rows: u64, bytes: u64, work: u64 } =
        "still reading: {ms} ms, {rows} rows, {bytes} bytes, {work} rows read and vectors compared";
    CopyStartsOver { times: u64 } =
        "the copy starts over: a PURGE erased rows it was copying (times so far: {times})";
    StoreAboveDiskLimit = "the store already holds more than this limit. It will not grow.";
    DiskShorterThanLimit { available: u64 } =
        "only {available} bytes more fit on this disk. The store will run out of disk before it \
         reaches its limit.";
    AlreadyInTransaction = "warning: there is already a transaction in progress";
    NoTransaction = "warning: there is no transaction in progress";
    StatementNotEnded = "the last statement has no `;` and was not run";
    NothingToCorrect { path: PathBuf, format: StoreFormat } =
        "doctor: {path} reads cleanly ({format}); nothing to correct";
    UsageInHelp { words: String } = ".help {words} shows it";
    Trace { state: String } = "Trace is {state}.";
    StoreReset { path: PathBuf } = "reset: a fresh, empty store at {path}";
    } }
    $crate::user_texts! {
    /// What the shell itself refuses.
    pub enum Refusal {
sql {
    #[error("--key-json does not read: {reason}")]
    #[usage(Flag::KeyJson)]
    KeyUnreadable { reason: String },
    #[error("--key-json: '{name}' is not one column name")]
    #[help("a name with other characters than letters, digits and _ stands between double quotes, as in SQL")]
    NotAColumnName { name: String },
    /// A terminal takes the quotes away, so nobody can tell which table was written.
    #[error("'{typed}' can mean two tables, \"{typed}\" and {lower}; nothing was done")]
    #[help("for \"{typed}\", write --table '\"{typed}\"'")]
    #[help("for {lower}, write --table {lower}")]
    TableNameAmbiguous { typed: String, lower: String },
    #[error("FETCH takes a count of 1 or more")]
    #[usage(ShellCommand::Fetch)]
    FetchCount,
    #[error("SCROLL cursors are not supported")]
    #[usage(ShellCommand::Declare)]
    #[help("leave SCROLL out")]
    ScrollNotSupported,
    #[error("WITH HOLD is not supported: no transaction runs while a cursor is open")]
    #[usage(ShellCommand::Declare)]
    #[help("leave WITH HOLD out")]
    WithHoldNotSupported,
    #[error("a cursor reads committed data only")]
    #[help("COMMIT or ROLLBACK first")]
    CursorTransactionActive,
    #[error("a cursor is open and reads committed data only")]
    #[help("CLOSE it first")]
    TransactionCursorOpen,
    #[error("BEGIN was refused, so no transaction is open; this was not run")]
    #[help("BEGIN again, or ROLLBACK to go on without a transaction")]
    NoTransactionBegan,
    #[error("cursor \"{name}\" already exists")]
    #[help("CLOSE it first")]
    CursorAlreadyOpen { name: String },
    #[error("unterminated /* comment")]
    CommentNotClosed,
    #[error("unterminated quoted identifier")]
    IdentifierNotClosed,
    #[error("zero-length delimited identifier")]
    IdentifierEmpty,
}
command {
    #[error("invalid value '{value}' for '{flag}'")]
    #[source(reason)]
    FlagValue { value: String, flag: &'static str, reason: Box<Diagnostic> },
    #[error("{reason}")]
    #[source(reason)]
    #[help("contextdb --help lists every flag")]
    CommandLine { reason: Diagnostic },
    #[error("{command} needs a command behind it")]
    #[help("{command} --help lists them")]
    CommandMissing { command: String },
    #[error("no store is named, and there is no server here")]
    #[help("give the path of a store; a folder called server is ./server")]
    NoStoreNamed,
    #[error("--disk-limit needs --write; nothing was done")]
    #[help("add --write")]
    DiskLimitWithoutWrite,
    #[error("{command} would not apply {flags}; nothing was done")]
    #[help("leave {flags} out")]
    FlagsNotApplied { command: String, flags: String },
    #[error("{command} would not apply --definition; nothing was done")]
    #[help("run {command} first, then open the store with --definition")]
    DefinitionNotApplied { command: String },
    #[error("'{typed}' is not one table name; nothing was done")]
    #[help("a name with a space in it is written --table '\"My Table\"'")]
    NotATableName { typed: String },
    #[error("two definition files are named '{name}'")]
    #[help("rename one, or give the file once: the folder does not count")]
    DefinitionFileTwice { name: String },
    #[error("cannot read {file}: {reason}")]
    FileUnreadable { file: String, reason: String },
    #[error("unknown command: {line}")]
    #[help("type .help for the list")]
    UnknownCommand { line: String },
    #[error("no help for '{words}'")]
    #[help("type .help for the list")]
    HelpNotFound { words: String },
    #[error("wrong use of a command: {line}")]
    #[usage(command)]
    WrongCommand { line: String, command: ShellCommand },
}
not_supported {
    #[error("inspect {what}: not available in this version")]
    InspectNotSupported { what: &'static str },
}
io {
    #[error("{error}")]
    #[source(error)]
    Engine { error: Error },
    #[error("{error}: the answer has {bytes} bytes")]
    #[source(error)]
    AnswerTooLarge { error: Error, bytes: u64 },
    #[error("cursor \"{name}\" does not exist")]
    CursorNotFound { name: String },
    #[error("line {line} of the input is not text: {reason}")]
    InputNotText { line: u64, reason: String },
    #[error("{reason}")]
    TerminalFailed { reason: String },
    #[error("the answer was not written: {reason}")]
    OutputFailed { reason: String },
}
    } } };
    // A text that has one part is one row: its name, its values and its sentence.
    ($(#[$about:meta])* $vis:vis enum $list:ident { $(
        $(#[doc = $doc:literal])*
        $text:ident $({ $($field:ident: $type:ty),* $(,)? })? = $message:literal $(, $said:expr)*;
    )* }) => {
        $(#[$about])*
        #[derive(Clone, Debug, PartialEq)]
        $vis enum $list { $(
            $(#[doc = $doc])*
            #[doc = $message]
            $text $({ $($field: $type),* })?,
        )* }
        impl $crate::GapValue for $list {
            fn text(&self, name: $crate::OptionName) -> std::borrow::Cow<'_, str> {
                let _ = name;
                match self { $(Self::$text $({ $($field),* })? => {
                    $($(let $field = $crate::GapValue::text($field, name); let _ = &$field;)*)?
                    format!($message $(, $crate::GapValue::text(&$said, name))*).into()
                })* }
            }
        }
        impl std::fmt::Display for $list {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(&$crate::GapValue::text(self, $crate::OpenOption::rust_name))
            }
        }
    };
    // The two names of each option that is given at an open.
    ($(#[$about:meta])* OpenOption { $($option:ident = $rust:literal, $flag:literal;)* }) => {
        $(#[$about])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
        pub enum OpenOption { $($option),* }
        impl OpenOption {
            pub const ALL: &[Self] = &[$(Self::$option),*];
            /// What a Rust program calls it.
            pub const fn rust_name(self) -> &'static str {
                match self { $(Self::$option => $rust,)* }
            }
            /// What a user of the shell calls it.
            pub const fn flag(self) -> &'static str {
                match self { $(Self::$option => $flag,)* }
            }
        }
    };
    ($(#[$about:meta])* $vis:vis enum $list:ident { $($class:ident { $(
        $(#[doc = $doc:literal])*
        #[error($message:literal $(, $said:expr)*)]
        $(#[note($note:literal $(, $fact:expr)*)])?
        $(#[source($source:ident)])?
        $(#[usage($usage:path)])?
        $(#[help($help:literal $(, $act:expr)*)])*
        $error:ident $({ $($field:ident: $type:ty),* $(,)? })?,
    )* })* }) => {
        $(#[$about])*
        #[derive(Clone, Debug, PartialEq)]
        $vis enum $list { $($(
            $(#[doc = $doc])*
            #[doc = $message]
            $error $({ $($field: $type),* })?,
        )*)* }
        impl $list {
            #[doc(hidden)]
            pub fn name(&self) -> &'static str {
                match self { $($(Self::$error { .. } => stringify!($error),)*)* }
            }
            /// Its class: the block of the list that it stands in.
            #[doc(hidden)]
            pub fn class(&self) -> &'static str {
                match self { $($(Self::$error { .. } => stringify!($class),)*)* }
            }
            /// All parts of it, with an option called as `name` calls it.
            pub fn diagnostic_with(&self, name: $crate::OptionName) -> $crate::Diagnostic {
                let _ = name;
                match self { $($(Self::$error $({ $($field),* })? => {
                    $(let source = $source.diagnostic_with(name);
                      let $source = &source.message;)?
                    $($(let $field = $crate::GapValue::text($field, name);
                        let _ = &$field;)*)?
                    let told = $crate::Diagnostic {
                        message: format!($message $(, $crate::GapValue::text(&$said, name))*),
                        note: None$(.or_else(|| {
                            Some(format!($note $(, $crate::GapValue::text(&$fact, name))*))
                        }))?,
                        help: [$(format!($help $(, $crate::GapValue::text(&$act, name))*)),*]
                            .into_iter().filter(|help: &String| !help.is_empty()).collect(),
                        usage: [$($crate::GapValue::text(&$usage, name).into_owned())?]
                            .into_iter().find(|usage: &String| !usage.is_empty()),
                    };
                    $(let _ = &$source;
                      let told = told.append_source(source);)?
                    told
                })*)* }
            }
        }
        impl std::fmt::Display for $list {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                self.diagnostic_with($crate::OpenOption::rust_name).fmt(f)
            }
        }
        impl $crate::GapValue for $list {
            fn text(&self, name: $crate::OptionName) -> std::borrow::Cow<'_, str> {
                self.diagnostic_with(name).message.into()
            }
        }
    };
}

/// What the reader of an error calls an option: a Rust program by its field, the shell by its flag.
pub type OptionName = fn(OpenOption) -> &'static str;

user_texts! {
/// An option that is given when a store or a read session is opened, as each reader calls it.
OpenOption {
    Write = "Database::open", "--write";
    Create = "Create::IfMissing", "--write";
    MemoryLimit = "DatabaseOpenOptions::memory_limit", "--memory-limit";
    DiskLimit = "DatabaseOpenOptions::disk_limit", "--disk-limit";
    CacheShare = "ReadLimits::cache_share", "--read-cache-share";
    ResultRows = "ReadLimits::result_rows", "--read-result-rows";
    ResultBytes = "ReadLimits::result_bytes", "--read-result-bytes";
    Work = "ReadLimits::work", "--read-work";
    StatementTimeout = "ReadLimits::statement_timeout", "--read-statement-timeout-ms";
    Memory = "ReadLimits::memory", "--read-memory (and --memory-limit, if you gave it)";
    CursorPageRows = "ReadLimits::cursor_page_rows", "--read-cursor-page-rows";
    CursorPageBytes = "ReadLimits::cursor_page_bytes", "--read-cursor-page-bytes";
    CursorIdle = "ReadLimits::cursor_idle", "--read-cursor-idle-ms";
    CursorLifetime = "ReadLimits::cursor_lifetime", "--read-cursor-lifetime-ms";
}
}

/// One thing that can be typed, as the list has it.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct HelpEntry {
    pub name: &'static str,
    /// How it is written, or the lines of it that somebody asked about.
    pub usage: Cow<'static, str>,
    pub does: &'static str,
    pub note: Option<&'static str>,
}

impl Display for HelpEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "{}\n    {}", self.usage, self.does)?;
        self.note
            .map_or(Ok(()), |note| writeln!(f, "    note: {note}"))
    }
}

/// What a user is told when a statement or a call cannot do what it promises.
///
/// Its `Display` is the whole of it in one line.
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize)]
pub struct Diagnostic {
    /// What is wrong.
    pub message: String,
    /// A fact that would make the message too long, where there is one.
    pub note: Option<String>,
    /// What the user can do about it, when the engine knows: each is an act of its own.
    pub help: Vec<String>,
    /// How the statement, the command or the flag is written, when that is what was refused.
    pub usage: Option<String>,
}

impl fmt::Display for Diagnostic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)?;
        let mut rest = self.note.iter().chain(&self.help);
        rest.try_for_each(|part| write!(f, "; {part}"))?;
        // A line that goes on is moved in; one that is not is another way to write it.
        let usage = |usage: &str| usage.replace("\n ", "").replace('\n', " or ");
        (self.short_usage()).map_or(Ok(()), |text| write!(f, "; usage: {}", usage(text)))
    }
}

impl Diagnostic {
    /// Its own parts: the gaps of what another process told are filled already.
    #[doc(hidden)]
    pub fn diagnostic_with(&self, _: OptionName) -> Diagnostic {
        self.clone()
    }

    /// The usage, unless it has more than four lines: a wrong word is not answered with a page.
    pub fn short_usage(&self) -> Option<&str> {
        self.usage
            .as_deref()
            .filter(|usage| usage.lines().count() < 5)
    }

    /// Adds the note, the helps and the usage of the error behind this one, after its own.
    #[doc(hidden)]
    pub fn append_source(mut self, source: Diagnostic) -> Diagnostic {
        self.note = match (self.note, source.note) {
            (Some(note), Some(more)) => Some(format!("{note}; {more}")),
            (note, more) => note.or(more),
        };
        self.help.extend(source.help);
        self.usage = self.usage.or(source.usage);
        self
    }
}

/// A value that fills a gap of a template.
#[doc(hidden)]
pub trait GapValue {
    fn text(&self, name: OptionName) -> Cow<'_, str>;
}

/// For the types that print as a user reads them.
macro_rules! printed {
    ($($type:ty),*) => {$(impl $crate::GapValue for $type {
        fn text(&self, _: $crate::OptionName) -> std::borrow::Cow<'_, str> {
            self.to_string().into()
        }
    })*};
}
pub(crate) use printed;
printed!(u32, u64, usize, f64);

macro_rules! borrowed {
    ($($type:ty),*) => {$(impl GapValue for $type {
        fn text(&self, _: OptionName) -> Cow<'_, str> { Cow::Borrowed(self) }
    })*};
}
borrowed!(String, &str, Arc<str>, Cow<'_, str>);

impl GapValue for PathBuf {
    fn text(&self, _: OptionName) -> Cow<'_, str> {
        self.to_string_lossy()
    }
}

impl GapValue for OpenOption {
    fn text(&self, name: OptionName) -> Cow<'_, str> {
        name(*self).into()
    }
}

impl<T: GapValue> GapValue for Box<T> {
    fn text(&self, name: OptionName) -> Cow<'_, str> {
        T::text(self, name)
    }
}

/// How the statement is written that a refusal stands in, when that is known.
impl GapValue for Option<SqlStatement> {
    fn text(&self, _: OptionName) -> Cow<'_, str> {
        self.map_or("".into(), |statement| statement.help_entry().usage)
    }
}

/// A number that is not there is told as nothing.
impl GapValue for Option<u64> {
    fn text(&self, _: OptionName) -> Cow<'_, str> {
        self.map_or("".into(), |number| number.to_string().into())
    }
}

/// What a store was promised of its disk, when it was, and what the disk has.
pub(crate) fn full_disk(limit: &str, used: &str, free: &str) -> String {
    let left = format!("the disk has {free} bytes left");
    match limit {
        "" => left,
        limit => {
            format!("DISK_LIMIT gives this store {limit} bytes and it takes {used}, but {left}")
        }
    }
}

/// What a value may be, joined by "or".
impl GapValue for Vec<Takes> {
    fn text(&self, name: OptionName) -> Cow<'_, str> {
        let each: Vec<_> = self.iter().map(|one| one.text(name)).collect();
        each.join(" or ").into()
    }
}

user_texts! {
/// Every statement that the engine runs.
pub enum SqlStatement {
    #[usage("CREATE TABLE [IF NOT EXISTS] name (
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
  [EDGE DISCARD NEVER | AFTER OUTCOME | ALWAYS]")]
    #[does("Makes a table: its columns, and the rules that its rows must obey.")]
    #[note("a type is INTEGER, REAL, TEXT, BOOLEAN, UUID, TIMESTAMP, TXID, JSON or VECTOR(n); a unit of RETAIN is taken \
            without its S too, as in RETAIN 1 DAY")]
    CreateTable = "CREATE TABLE",

    #[usage("ALTER TABLE table ADD [COLUMN] column type ...
ALTER TABLE table DROP [COLUMN] column [RESTRICT | CASCADE]
ALTER TABLE table RENAME COLUMN column TO column
ALTER TABLE table SET RETAIN ... | SET HISTORY ... | SET SYNC ... | SET SYNC CONFLICT ...
  | SET MAINTAIN COUNT ... | SET MAINTAIN COUNT DEFAULT
ALTER TABLE table DROP RETAIN
ALTER TABLE table ALTER COLUMN vector_column SET MAX_PARTITIONS m
  | SET SEARCH_MODE AUTO | EXACT | INDEXED
  | SET INDEXING_THRESHOLD a | DEFAULT
  | SET PROBES p | DEFAULT
  | SET COMPACTION NONE | (CHANGE_PERCENT = c, TOMBSTONE_PERCENT = t) | DEFAULT")]
    #[does("Changes a table: its columns, its clauses, or how a vector column is searched.")]
    #[note("without CASCADE, a column that an index names is not dropped")]
    AlterTable = "ALTER TABLE",

    #[usage("DROP TABLE [IF EXISTS] table")]
    #[does("Deletes a table with its rows and its indexes.")]
    #[note("a table that another one references is not dropped; drop the other one first")]
    DropTable = "DROP TABLE",

    #[usage("CREATE INDEX name ON table (column [ASC | DESC], ...)
CREATE INDEX name ON table ((column -> 'key' [-> 'key' ...]))
CREATE INDEX name ON table USING WORDS (column) [WITH (LANGUAGE = 'english')]")]
    #[does("Makes an index, so that rows are found by its columns, or by the words of a text, without reading the whole table.")]
    #[note("the second form is for one field of a JSON column, the third for the words of a TEXT column")]
    CreateIndex = "CREATE INDEX",

    #[usage("DROP INDEX [IF EXISTS] name [ON table]")]
    #[does("Deletes an index; the rows stay.")]
    #[note("ON table is needed when several tables have an index of this name")]
    DropIndex = "DROP INDEX",

    #[usage("SELECT [DISTINCT] expression [AS name], ... | *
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
WITH name AS (select), ... SELECT ...")]
    #[does("Reads rows, finds them by their words or by the nearest vectors, or follows the edges of a graph.")]
    #[note("a source is a table or a SELECT in parentheses, each with a short name behind it if you like")]
    Select = "SELECT",

    #[usage("INSERT INTO table [(column, ...)] VALUES (value, ...), ...
  [ON CONFLICT (column, ...) DO UPDATE SET column = value, ...
   | ON CONFLICT [(column, ...)] DO NOTHING]")]
    #[does("Adds rows.")]
    #[note("without ON CONFLICT, a row whose key is there already is refused, and so is the whole statement")]
    Insert = "INSERT INTO",

    #[usage("UPDATE table SET column = value, ... [WHERE condition]")]
    #[does("Changes the rows that meet the condition.")]
    #[note("without WHERE it changes every row")]
    Update = "UPDATE",

    #[usage("DELETE FROM table [WHERE condition]")]
    #[does("Deletes the rows that meet the condition.")]
    #[note("without WHERE it deletes every row; PURGE also erases what was kept of them")]
    Delete = "DELETE FROM",

    #[usage("PURGE FROM table [WHERE condition], ...")]
    #[does("Erases rows for good, with their earlier versions, their vectors and what saved events hold of them.")]
    #[note("it runs only as a statement of its own, not inside a transaction")]
    Purge = "PURGE FROM",

    #[usage("EXPLAIN select | insert | update | delete")]
    #[does("Says how a statement would be answered, and does not run it.")]
    Explain = "EXPLAIN",

    #[usage("CREATE [OR REPLACE] FUNCTION name AS 'select | insert | update | delete'")]
    #[does("Keeps one statement under a name, for a trigger or a sink to run.")]
    #[note("it reads the row as $table.column, and for a sink its event as $event_id, $event_at and $event_route")]
    CreateFunction = "CREATE FUNCTION",

    #[usage("DROP FUNCTION [IF EXISTS] name")]
    #[does("Deletes a function.")]
    #[note("one that a trigger or a sink runs is not dropped; drop the trigger or the sink first")]
    DropFunction = "DROP FUNCTION",

    #[usage("CREATE TRIGGER name AFTER INSERT | UPDATE | DELETE ON table
  FOR EACH ROW EXECUTE FUNCTION function()
CREATE TRIGGER name ON table WHEN INSERT | UPDATE | DELETE
  [INCLUDING SYNC]                                               -- kept; nothing acts on it in this version")]
    #[does("Runs a function, or code of your program, for each changed row, inside the transaction that changed it.")]
    #[note("the second form runs the code that your program gives for this trigger when it opens the store")]
    CreateTrigger = "CREATE TRIGGER",

    #[usage("DROP TRIGGER [IF EXISTS] name [ON table]")]
    #[does("Deletes a trigger; the function that it ran stays.")]
    DropTrigger = "DROP TRIGGER",

    #[usage("CREATE EVENT TYPE name WHEN INSERT | UPDATE | DELETE ON table [INCLUDE (column, ...)]
CREATE EVENT TYPE name WHEN PURGE ON table
CREATE EVENT TYPE name WHEN SCHEDULE schedule [MISSED | SUSPENDED]
CREATE EVENT TYPE name WHEN SINK sink SUSPENDED")]
    #[does("Gives a name to one kind of change, to the runs of a schedule, those it missed too, or to the suspension of a \
            sink or a schedule, so that a route can send it to a sink.")]
    #[note("INCLUDE puts a vector, or a text or JSON above EVENT_INLINE_LIMIT, into the event")]
    CreateEventType = "CREATE EVENT TYPE",

    #[usage("DROP EVENT TYPE [IF EXISTS] name")]
    #[does("Deletes an event type; the events saved under it stay.")]
    #[note("one that a route sends is not dropped; drop the route first")]
    DropEventType = "DROP EVENT TYPE",

    #[usage("CREATE [OR REPLACE] SINK name [TYPE callback | FUNCTION function]
  [MAX_WAITING_BYTES size] [OVERFLOW_POLICY 'drop-oldest' | 'refuse-writes'] [SUSPEND_AFTER_FAILURES n]")]
    #[does("Declares who gets events: a callback of your program, which is meant when nothing is written, or a function.")]
    #[note("without MAX_WAITING_BYTES, an event that waits is deleted like any other when it is too old, and 'refuse-writes' is refused")]
    CreateSink = "CREATE SINK",

    #[usage("ALTER SINK name SKIP EVENT 'commit.index' [ROUTE route]
ALTER SINK name SEEK 'commit.index' | OLDEST
ALTER SINK name RESUME")]
    #[does("Passes over the event at which a sink stands, sends the sink back or forward to an event, or lets a \
            suspended sink go on.")]
    #[note("SHOW EVENTS has the commit and the index of each event; the first of commit 12 is '12.0'")]
    AlterSink = "ALTER SINK",

    #[usage("DROP SINK [IF EXISTS] name")]
    #[does("Deletes a sink and what waits for it.")]
    #[note("it runs only as a statement of its own, and one that a route or an event type names is not dropped")]
    DropSink = "DROP SINK",

    #[usage("CREATE ROUTE name EVENT event_type TO sink [WHERE condition]")]
    #[does("Sends the events of one type to a sink: all of them, or those whose row the condition takes.")]
    #[note("a condition compares columns with fixed values, as in confidence > 0.9 AND camera <> 'garage'; it takes \
            IN, BETWEEN, LIKE, IS NULL, a field with ->> and a BOOLEAN column alone, too")]
    CreateRoute = "CREATE ROUTE",

    #[usage("DROP ROUTE [IF EXISTS] name")]
    #[does("Deletes a route.")]
    DropRoute = "DROP ROUTE",

    #[usage("CREATE SCHEDULE name EVERY n SECONDS | 'duration'
  [EXECUTE CALLBACK callback
   [MISSED_TICK_POLICY 'skip' | 'catch-up' ALL | 'catch-up' LAST n | 'catch-up' WITHIN n SECONDS
    | 'catch-up' LAST n WITHIN n SECONDS | 'fail-and-audit'] [SUSPEND_AFTER_FAILURES n]]")]
    #[does("Saves an event each time the interval has passed, or runs a callback of your program.")]
    #[note("of missed runs, 'skip' makes one; 'catch-up' all of them, the newest n, those due in the last n seconds, or \
            those inside both; 'fail-and-audit' none and saves an event with their number; 'skip' when nothing is \
            written. How far back is judged anew before each run, so with WITHIN no run older than that is ever run and \
            with LAST n a schedule is never more than n runs behind; a run that falls out meanwhile is left out and not \
            recorded, as with 'skip'; SECOND is taken as SECONDS is")]
    CreateSchedule = "CREATE SCHEDULE",

    #[usage("ALTER SCHEDULE name RESUME")]
    #[does("Lets a suspended schedule go on.")]
    #[note("SUSPEND_AFTER_FAILURES suspends one; this runs only as a statement of its own")]
    AlterSchedule = "ALTER SCHEDULE",

    #[usage("DROP SCHEDULE [IF EXISTS] name")]
    #[does("Deletes a schedule.")]
    #[note("one that an event type names is not dropped; drop the event type first")]
    DropSchedule = "DROP SCHEDULE",

    #[usage("SET MEMORY_LIMIT size | UNLIMITED | DEFAULT
SHOW MEMORY_LIMIT")]
    #[does("Limits the memory of the program that writes the store; what needs more goes to disk or is refused.")]
    #[note("DEFAULT is a quarter of the memory that the program may use; a size is 512M, 2G or a number of bytes")]
    SetMemoryLimit = "SET MEMORY_LIMIT",

    #[usage("SET DISK_LIMIT size | UNLIMITED
SHOW DISK_LIMIT")]
    #[does("Limits what all files of the store take together.")]
    #[note("a new store has no limit; both answer limit, used and available")]
    SetDiskLimit = "SET DISK_LIMIT",

    #[usage("SET STORAGE_COMPACTION START_RATIO share | DEFAULT
SHOW STORAGE_COMPACTION [START_RATIO]")]
    #[does("Says how much of the file `data` must be empty before maintenance makes it shorter.")]
    #[note("DEFAULT is 0.05; it must be above STOP_RATIO")]
    SetCompactionStart = "SET STORAGE_COMPACTION START_RATIO",

    #[usage("SET STORAGE_COMPACTION STOP_RATIO share | DEFAULT
SHOW STORAGE_COMPACTION [STOP_RATIO]")]
    #[does("Says how much of the file `data` may be empty when maintenance has made it shorter.")]
    #[note("DEFAULT is 0.02; it must be below START_RATIO")]
    SetCompactionStop = "SET STORAGE_COMPACTION STOP_RATIO",

    #[usage("SET STORAGE_COMPACTION MIN_INTERVAL 'duration' | DEFAULT
SHOW STORAGE_COMPACTION [MIN_INTERVAL]")]
    #[does("Says how long space must have been empty before maintenance gives it back.")]
    #[note("DEFAULT is '60 seconds'")]
    SetCompactionInterval = "SET STORAGE_COMPACTION MIN_INTERVAL",

    #[usage("SET UNINDEXED_VECTOR_LIMIT count | DEFAULT
SHOW UNINDEXED_VECTOR_LIMIT")]
    #[does("Says how many vectors of one partition may wait to be indexed.")]
    #[note("with DEFAULT contextdb chooses the number for each vector column")]
    SetUnindexedVectorLimit = "SET UNINDEXED_VECTOR_LIMIT",

    #[usage("SET MAINTENANCE_POLL_INTERVAL 'duration' | DEFAULT
SHOW MAINTENANCE_POLL_INTERVAL")]
    #[does("Says after how long maintenance looks for work again when nothing has woken it.")]
    #[note("DEFAULT is '1 minute'")]
    SetMaintenancePollInterval = "SET MAINTENANCE_POLL_INTERVAL",

    #[usage("SET EVENT_RETENTION_SIZE size | UNLIMITED | DEFAULT
SHOW EVENT_RETENTION_SIZE")]
    #[does("Says how much the saved events may take together before the oldest are deleted.")]
    #[note("DEFAULT is 64M; a sink with MAX_WAITING_BYTES keeps the events that wait for it")]
    SetEventRetentionSize = "SET EVENT_RETENTION_SIZE",

    #[usage("SET EVENT_RETENTION_AGE 'duration' | UNLIMITED | DEFAULT
SHOW EVENT_RETENTION_AGE")]
    #[does("Says how old a saved event may be before it is deleted.")]
    #[note("DEFAULT is '7 days'; a sink with MAX_WAITING_BYTES keeps the events that wait for it")]
    SetEventRetentionAge = "SET EVENT_RETENTION_AGE",

    #[usage("SET EVENT_INLINE_LIMIT size | UNLIMITED | DEFAULT
SHOW EVENT_INLINE_LIMIT")]
    #[does("Says how large a text or a JSON value may be to go into an event.")]
    #[note("DEFAULT is 1K; a larger one stays in its row, and the event names its column")]
    SetEventInlineLimit = "SET EVENT_INLINE_LIMIT",

    #[usage("SET CASCADE_DEPTH_LIMIT count | DEFAULT
SHOW CASCADE_DEPTH_LIMIT")]
    #[does("Says how many steps one write may lead on to, from trigger to trigger.")]
    #[note("DEFAULT is 16; 0 allows no step at all")]
    SetCascadeDepthLimit = "SET CASCADE_DEPTH_LIMIT",

    #[usage("SET STATEMENT_STATISTICS_LIMIT count | DEFAULT
SHOW STATEMENT_STATISTICS_LIMIT")]
    #[does("Says how many lines SHOW STATEMENT_STATISTICS keeps.")]
    #[note("DEFAULT is 1024; 0 keeps none")]
    SetStatementStatisticsLimit = "SET STATEMENT_STATISTICS_LIMIT",

    #[usage("SHOW VECTOR_INDEXES")]
    #[does("Shows each vector column: how it is declared, how many vectors it has and how many wait to be indexed.")]
    ShowVectorIndexes = "SHOW VECTOR_INDEXES",

    #[usage("SHOW VECTOR_PARTITIONS [FOR table.column] [LIMIT n [OFFSET m]]")]
    #[does("Shows each partition of the vector columns: its rows, the vectors that wait to be indexed and what maintenance does there.")]
    ShowVectorPartitions = "SHOW VECTOR_PARTITIONS",

    #[usage("SHOW EVENTS [WHERE condition] [LIMIT n [OFFSET m]]")]
    #[does("Shows the saved events, the newest first.")]
    #[note("100 of them without LIMIT")]
    ShowEvents = "SHOW EVENTS",

    #[usage("SHOW SINKS")]
    #[does("Shows each sink: what waits for it, what it has missed and which event it cannot take.")]
    ShowSinks = "SHOW SINKS",

    #[usage("SHOW FUNCTIONS")]
    #[does("Shows each function with its text.")]
    ShowFunctions = "SHOW FUNCTIONS",

    #[usage("SHOW SCHEDULES")]
    #[does("Shows each schedule, whether it runs and when it is due.")]
    ShowSchedules = "SHOW SCHEDULES",

    #[usage("SHOW MAINTENANCE_JOBS")]
    #[does("Shows each job of the background work: its state, what it waits for, its last failure and how much it has done.")]
    #[note("the jobs run only while a program has the store open for writing")]
    ShowMaintenanceJobs = "SHOW MAINTENANCE_JOBS",

    #[usage("VACUUM")]
    #[does("Gives the free space in the file `data` back to the disk at once, whatever STORAGE_COMPACTION says.")]
    #[note("it runs only as a statement of its own, and says how many bytes it gave back and whether a reader holds more")]
    Vacuum = "VACUUM",

    #[usage("SHOW CONTENT_SIZE")]
    #[does("Reads and checks the whole store, and shows how many bytes each table has.")]
    #[note("a damaged store gives an error")]
    ShowContentSize = "SHOW CONTENT_SIZE",

    #[usage("SHOW STATEMENT_STATISTICS [LIMIT n [OFFSET m]]")]
    #[does("Shows how often each kind of statement ran and how much it read, the most work first.")]
    #[note("it counts from the opening of the store and is not saved")]
    ShowStatementStatistics = "SHOW STATEMENT_STATISTICS",

    #[usage("RESET STATEMENT_STATISTICS")]
    #[does("Begins the counts of SHOW STATEMENT_STATISTICS again.")]
    ResetStatementStatistics = "RESET STATEMENT_STATISTICS",

    #[usage("SHOW READ_CACHE_SHARE")]
    #[does("Shows how much of its memory this read session keeps for what it has read.")]
    #[note("it is given when the session is opened, in the shell with --read-cache-share")]
    ShowReadCacheShare = "SHOW READ_CACHE_SHARE",

    #[usage("SHOW STORE_ID")]
    #[does("Shows the id of this store.")]
    #[note("a copy of the folder made by hand has the same id")]
    ShowStoreId = "SHOW STORE_ID",

    #[usage("REGENERATE STORE_ID")]
    #[does("Gives this store a new id, for a copy of the folder made by hand.")]
    #[note("it runs only as a statement of its own")]
    RegenerateStoreId = "REGENERATE STORE_ID",
}
}

user_texts! {
/// What makes room in a store at its disk limit.
#[derive(Copy)]
#[non_exhaustive]
pub enum DiskHelp {
    RaiseOrMaintain = "raise or clear DISK_LIMIT, or let maintenance free pages";
    EndReader =
        "a reader on an older commit holds the freed space; end that reader or raise the disk \
         limit";
    RaiseOnly =
        "the write needs more room than deleting every saved event makes; raise the disk limit";
    ReadEnded = "a read that held the room it missed was ended; run it again";
    RunAgain = "the oldest saved events were deleted to free the room it missed; run it again";
    AwaitRecovery = "free space is being found; try again when recovery finishes";
    ReopenStore = "open the store again";
    RaiseMemory =
        "maintenance was refused memory and could free no space; raise the memory limit";
    KeptForWrites =
        "the last tenth of the limit, at most 16 MiB, is kept for writes; raise the disk limit, or \
         read less at once";
    RemoveOrRaise = "nothing is left to free; raise the disk limit or remove data";
    RaiseFurther =
        "saving the higher disk limit needs more room than it gives; raise it further or remove \
         data";
}
}

user_texts! {
/// What gives a row another primary key, or leaves it the one it has.
#[derive(Copy)]
#[non_exhaustive]
pub enum KeyHelp {
    DeleteAndInsert =
        "for the other key, DELETE the row and INSERT it again, which makes it another row; if \
         other rows reference it, change those in the same transaction";
    LeaveOutOfSet = "leave the key out of the SET: the row that is there keeps the one it has";
}
}

user_texts! {
/// What a write that a full disk refused had deleted before, to make room under `DISK_LIMIT`.
#[derive(Copy, Eq)]
#[non_exhaustive]
pub enum EventsForRoom {
    Kept = "nothing was deleted";
    OldestDeleted = "the oldest saved events were deleted to make room under DISK_LIMIT";
}
}

user_texts! {
/// What a read held of the disk when a write needed it.
#[derive(Copy, Eq)]
#[non_exhaustive]
pub enum HeldByRead {
    /// The rows it had moved to `spill/`, for a sort, a join or a `GROUP BY`.
    TemporaryFiles = "its temporary files";
    /// Rows changed or deleted since it began.
    OldRows = "the old versions of rows it kept";
}
}

user_texts! {
/// What gives a statement the memory it needs.
#[derive(Copy)]
#[non_exhaustive]
pub enum MemoryHelp {
    RaiseMemoryLimit =
        "select or write less at once, or raise the limit with SET MEMORY_LIMIT or the \
         memory_limit open option";
    RaiseReadMemory = "select less at once, or raise {}", OpenOption::Memory;
    TestAColumnOfItsOwn =
        "put the field in a column of its own and test that, or raise MEMORY_LIMIT";
    RaiseMemoryLimitInWriter = "raise the writer memory limit or reduce the request";
    /// The bytes needed are the smallest limit that an open session can take.
    OpenWithLimit =
        "the bytes needed are the smallest limit this session can take: what it holds and room to \
         commit one setting, as its page cache keeps the size it was opened with; for a lower \
         limit, open the store with the limit as an open option, which sizes the page cache from \
         the limit, and declare the limit in that session for the store to remember it";
}
}

user_texts! {
/// What brings a vector index out of its state: `recovery_action` of `SHOW VECTOR_INDEXES` and
/// `SHOW VECTOR_PARTITIONS`.
#[derive(Copy)]
pub(crate) enum Recovery {
    Nothing = "none";
    RaiseMemoryLimit = "raise the memory limit";
    RaiseDiskLimit = "raise the disk limit or free space";
    FreeDisk = "free space on this disk";
}
}

user_texts! {
/// Why the index of a partition cannot answer a search under `INDEXED` now.
#[derive(Copy, Eq)]
#[non_exhaustive]
pub enum AvailabilityReason {
    /// Its vectors have no index yet, and are too many to compare them all under this name.
    NotBuilt = "is not built yet";
    /// Too many vectors were written since it was built.
    BehindWrites = "is behind its writes";
    /// It cannot be read.
    Damaged = "is damaged";
}
}

user_texts! {
/// What in a SELECT keeps it from being a search for the nearest rows. Of several, the first in
/// this order is told.
#[derive(Copy)]
#[non_exhaustive]
pub enum NotASearch {
    Join = "has a JOIN";
    Union = "has a UNION";
    GroupBy = "has GROUP BY";
    Distinct = "has DISTINCT";
    RowNumber = "has ROW_NUMBER()";
    BestMatch = "has best_match, which goes with USE VECTOR AUTO or EXACT";
    /// The first sort key is not `column <=> vector` nearest first, or the vector reads a column.
    OrderBy = "does not begin its ORDER BY with column <=> vector, nearest first";
    Limit = "has no LIMIT";
    /// `FROM` names no table of the store: a graph pattern, a name a `WITH` gave, a `SELECT` in
    /// parentheses, or nothing.
    From = "names no table of the store in FROM";
    /// The vectors of a row in such a state are in no index.
    ExcludedState = "names a state that its table leaves out of searches (EXCLUDE VECTOR)";
}
}

user_texts! {
/// Why a SELECT cannot be ordered by its `best_match`.
#[derive(Copy)]
#[non_exhaustive]
pub enum NotAClue {
    NoClue = "takes <@>, <=>, <-> or a condition, and an argument is none of them";
    /// It has no `<@>` and no `<=>`, or no argument.
    FindsNoRow = "needs a <@> or a <=>: nothing else says which rows fit";
    VectorFromRow = "compares a VECTOR column with a vector that reads no column";
    Different = "stands twice in this SELECT, with different arguments";
}
}

user_texts! {
/// Why `CREATE INDEX ... USING words` makes no index of the columns it names.
#[non_exhaustive]
pub enum NotAWordIndex {
    NotOneColumn { columns: usize } = "a word index is over one column, not {columns}";
    HasWordIndex { column: String, index: String } = "{column} has a word index already, {index}";
}
}

user_texts! {
/// Why a plan leaves an index, a maintained count or a part of the filter unused.
#[derive(Copy)]
pub(crate) enum WhyUnused {
    TooManyAlternatives = "more than 4096 alternatives";
    NoValue = "no equality, range or list of values";
    FunctionCall = "function call in predicate";
    Arithmetic = "arithmetic in predicate";
    JsonKey = "a JSON field's key is not the field";
    Like = "LIKE is residual-only";
    Null = "compared with NULL";
    ValueNotReady = "value not worked out before the rows";
    ValueType = "value not of the column's type";
    NoJsonIndex = "no index over that JSON path";
    NotLiteral = "non-literal rhs";
    FirstColumn = "first column not in WHERE";
    OnlyOrder = "gives the order asked";
    OrArms = "OR arms reach the table by different paths";
    CreatedLater = "tied with chosen index; lost by creation order";
    FewerColumns = "fewer predicate columns matched than chosen index";
    LowerSelectivity = "lower selectivity than chosen index";
    OtherOrder = "does not supply requested order";
    NarrowedReader = "this reader is narrowed";
    ColumnWithoutValue = "the filter does not give one value to each column";
    Shape { because: NotASearch } = "{because}";
    FirstKey = "does not begin its ORDER BY with best_match or <@>";
    SortKeyCanFail = "a sort key or a condition can fail";
}
}

user_texts! {
/// The sentences among the lines of EXPLAIN.
pub(crate) enum PlanLine {
    CountUsed { columns: String } = "maintained count: used ({columns})";
    CountUnused { why: WhyUnused } = "maintained count: not used \u{2014} {why}";
    CountNotDeclared { table: String, lists: String } =
        "maintained count: not declared \u{2014} ALTER TABLE {table} SET MAINTAIN COUNT {lists} \
         makes this O(1)";
    IndexMissing { index: String, table: String, columns: String } =
        "recovery: CREATE INDEX {index} ON {table} ({columns})";
    VertexNotPinned { table: String } = "  {table}: no pinned vertex";
    ByWords { index: String } =
        "  by_words: index {index}, in place of this path when that costs less";
    NotByWords { why: WhyUnused } = "  by_words: none ({why})";
    NoWordIndex { column: String } = "  by_words: none (no word index on {column})";
    BestMatch { clues: usize } = "best_match: {clues} clues";
    LikelyRows = "rows: only those that can still come onto the page";
    EveryRow { why: WhyUnused } = "rows: every row that passes WHERE ({why})";
    MayMiss { columns: String } =
        "may_miss: a row that the vector index of {columns} passed over; USE VECTOR EXACT \
         compares every vector";
    MissesNothing = "may_miss: nothing";
    EveryPartition { parameter: String } =
        "partitions: every partition (${parameter} is not bound)";
}
}

user_texts! {
/// What a job waits for, in `SHOW MAINTENANCE_JOBS`, where a name of the engine does not say it.
pub(crate) enum Awaited {
    EndOfCode = "end of its code";
    RoomInSink { sink: String } = "room in sink {sink}";
}
}

/// What the engine says of a delivery whose code said nothing.
pub(crate) const RESPONSE_DROPPED: &str = "the response was dropped";
/// Stands in a job's report for the text of a failure from before a `PURGE`.
pub(crate) const FAILURE_CLEARED: &str = "PURGE cleared the text";

user_texts! {
/// One kind of quantity that a user writes.
#[derive(Copy)]
pub enum Quantity {
    Size = "a size such as 64M";
    Time { least: u64 } = "a time such as '10 minutes'";
    Ratio = "a number from 0 to 1";
    Count { least: u64, most: u64 } = "a whole number from {least} to {most}";
}
}

user_texts! {
/// What a setting, an option or a clause takes.
#[derive(Copy)]
#[non_exhaustive]
pub enum Takes {
    Quantity { quantity: Quantity } = "{quantity}";
    Word { word: &'static str } = "{word}";
    FewerBytes = "fewer bytes";
    /// For `MISSED_TICK_POLICY`, whose 'catch-up' says how far back it goes.
    CatchUpForms =
        "'catch-up' ALL or 'catch-up' LAST n or 'catch-up' WITHIN n SECONDS or 'catch-up' LAST n \
         WITHIN n SECONDS";
    /// For PROBES in CREATE TABLE, behind its `Count { least: 1, .. }`: PROBES DEFAULT is read only in ALTER TABLE, where
    /// `Word { word: "DEFAULT" }` stands there (FT-209).
    NoClause = "leave the clause out for the default";
}
}

/// A column with its table, or alone where the statement named no table.
pub(crate) fn qualified(table: &str, column: &str) -> String {
    let dot = if table.is_empty() { "" } else { "." };
    format!("{table}{dot}{column}")
}
