//! The library's refusals.

use super::*;

/// Every refusal and failure of this library, by kind.
///
/// A caller matches on the kind; the sentence a person reads comes from `Display`. A statement
/// that is refused changes nothing, and inside a transaction the statements before it stand.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// SQL syntax was refused. Invalid CREATE SINK clauses report the location
    /// without repeating the rejected text.
    ParseError(String),
    /// The statement reads as SQL and cannot be run as written. Returned by every `execute`:
    /// for a statement or clause that only a later version supports (the text names it and
    /// says so), a `$name` with no bound value, an INSERT whose values and columns differ in
    /// number, arithmetic on a value that is not a number, an integer out of range, or a
    /// division by zero.
    PlanError(String),
    /// No stored sink has this name.
    SinkNotDeclared { sink_name: String },
    /// This write would take the sink over its declared waiting-byte limit.
    SinkBacklogFull { sink: String },
    /// The sink stands at another event or has none waiting.
    SinkNotAtEvent {
        at: Option<crate::types::event::EventId>,
        sink: String,
        event_id: crate::types::event::EventId,
    },
    /// `text` is not an event id, `<commit>.<index>`.
    EventIdInvalid { text: String },
    /// The supplied text is not a store UUID.
    StoreIdInvalid { text: String },
    /// The event asked for was removed from the log. `oldest` is where the log begins now.
    HistoryTrimmed {
        requested: crate::types::event::EventId,
        oldest: crate::types::event::EventId,
    },
    /// The event asked for is past the newest one kept. `newest` is `None` when none is kept.
    EventNotSaved {
        requested: crate::types::event::EventId,
        newest: Option<crate::types::event::EventId>,
    },
    /// A principal-scoped handle cannot register another principal.
    SinkPrincipalMismatch,
    /// A SQL function already handles this sink's deliveries.
    /// The attempted callback registration changed nothing.
    SinkIsSqlFunction {
        /// The declared sink that runs SQL.
        sink: String,
    },
    /// SQL reached RAISE. A trigger keeps this cause inside TriggerFunctionFailed.
    Raised {
        /// The decoded message, displayed without a prefix.
        message: std::sync::Arc<str>,
    },
    /// A principal was asked for with an empty issuer or subject, which names no one. Returned
    /// by [`crate::Subject::id`], [`crate::Principal::agent`] and their kind, before any handle,
    /// reader or sink can be given it.
    PrincipalEmpty,
    /// A principal read from a saved commit names the engine itself, as its actor or as the
    /// one it acted for, and was asked to be kept as one a handle may act as. Returned by
    /// `Principal::try_from`; no host acts as the engine.
    PrincipalSystem,
    /// One text, table list, or event count in a saved event exceeded the 32-bit limit the
    /// binary format can hold.
    EventTooLarge,
    /// A Rust trigger or callback schedule needs code absent from this open.
    /// `declaration` identifies the trigger or schedule. `code` is the missing
    /// registration. The write is refused, including when a SQL sink attempted it.
    CallbackMissing { declaration: String, code: String },
    /// Callback writes exceeded the carried cascade bound; nothing commits.
    TriggerCascadeDepthExceeded { trigger_name: String, depth: u32 },
    /// The statement of `function_name` failed while the trigger `trigger_name` ran it for a
    /// row. The commit was refused and nothing of it was saved. `error` is the statement's
    /// refusal.
    TriggerFunctionFailed {
        trigger_name: String,
        function_name: String,
        error: Box<Error>,
    },
    /// A host callback panicked; nothing of its transaction commits.
    TriggerCallbackFailed {
        trigger_name: String,
        reason: String,
    },
    /// A write waited past `callback_wait` behind a trigger's callback.
    CallbackActive { operation: String },
    /// A trigger or schedule asked for a control operation, `SET` or `DROP TRIGGER`.
    /// A sink asked for `PURGE`, `DROP SINK`, `ALTER SINK .. SKIP EVENT`,
    /// `REGENERATE STORE_ID` or `Database::seek_sink`.
    CallbackReentry { operation: String },
    /// A background job failed. Its completed steps remain committed.
    MaintenanceFailed { reason: String },
    /// The schedule missed more than one run and recorded the count.
    ScheduleMissedRuns { schedule: String, missed_runs: u64 },
    /// The program has let go of the store a sink was using.
    StoreClosed { path: PathBuf },
    /// No writer is running or its report is unavailable. `program_running` tells the two apart.
    JobsUnknown {
        path: PathBuf,
        program_running: bool,
    },
    /// The statement names a table that is not declared. Carries the bare table name. Returned
    /// by `execute`, `declaration`, `table_meta`, `explain` and `guard_row_conditions`.
    TableNotFound(String),
    /// The statement or a declaration names a column its table does not have. For a name
    /// written with a qualifier that is no table or alias of the statement, `table` is the
    /// qualifier as written. Returned by `execute`, `explain` and `guard_row_conditions`.
    ColumnNotFound { table: String, column: String },
    /// An INSERT or UPDATE wrote a value that is not of its column's type. The only
    /// conversions are quoted text into a UUID, TIMESTAMP, JSON or VECTOR column and an INTEGER
    /// into a REAL column; text that does not read as the column's type, and a vector whose
    /// length is not the declared dimension, are refused. `expected` is the column's SQL type
    /// and `actual` what was given.
    ColumnTypeMismatch {
        table: String,
        column: String,
        expected: String,
        actual: String,
    },
    /// An INSERT or UPDATE left no value in a column declared NOT NULL.
    ColumnNotNullable { table: String, column: String },
    /// A row with this primary key, or with these values under a UNIQUE rule, is already
    /// there. `column` names every column of the rule in declared order, joined by a comma and
    /// a space; `key` is the values the refused row has in them, as text.
    ///
    /// Returned by the INSERT or UPDATE when the other row is already visible to it. Returned
    /// by `Transaction::commit` when another commit took the key or the values while the
    /// transaction was open; then nothing of the transaction was committed.
    UniqueViolation {
        table: String,
        column: String,
        key: String,
    },
    /// A declaration that cannot stand. `reason` is a sentence for a person, not a table name:
    /// a `CREATE TABLE` of a name that is taken, a column declared twice, a second PRIMARY KEY,
    /// a DEFAULT that is not a constant or `NOW()`. Returned by the `execute` that declares.
    ///
    /// Also returned by `Transaction::commit` when a table or an index was declared while the
    /// transaction was open: nothing of it was committed, and it can be run again.
    SchemaInvalid { reason: String },
    /// A PRIMARY KEY, a UNIQUE rule or an index was declared over a JSON or VECTOR column, or a
    /// PRIMARY KEY or a UNIQUE rule over a REAL column. Returned by `CREATE TABLE` and
    /// `CREATE INDEX`.
    ColumnNotIndexable {
        table: String,
        column: String,
        column_type: ColumnType,
    },
    /// `CREATE INDEX` gave a name another index of the table already has.
    DuplicateIndex { table: String, index: String },
    /// `CREATE INDEX` gave a name that begins with `__pk_`, `__unique_`, `__fk_`,
    /// `__graph_` or `__retain_`, which the
    /// engine keeps for the indexes it makes itself. `prefix` is the one the name begins with.
    ReservedIndexName {
        table: String,
        name: String,
        prefix: String,
    },
    /// `Transaction::execute` was asked to write a row in a transaction that had declared a
    /// table or an index, or to declare one in a transaction that had written a row.
    /// Declarations and row writes commit in separate transactions.
    MixedSchemaAndRowWrite,
    /// `Transaction::commit` found that another commit had changed rows this transaction
    /// updated or deleted since the transaction read them, or rows it asked to stay as they
    /// were until it committed. `count` is the number of such rows. Nothing of the transaction
    /// was committed; run the whole transaction again. Only a transaction that was open across
    /// another commit can meet this.
    ConditionalUpdateConflict { count: u64 },
    /// No writer is listening at this store.
    OwnerNotRunning,
    /// The writer is closing.
    OwnerNotServing,
    /// The host refused these opaque bytes.
    OwnerRefused { reason: String },
    /// The request or answer exceeds its byte limit.
    OwnerLimitExceeded,
    /// The connection ended before the answer was complete.
    OwnerDisconnected,
    /// `ReadSession::execute` was given a statement that is not read-only.
    /// SELECT, SHOW and EXPLAIN are read-only; writes and declarations are refused.
    ReadOnlySession,
    /// A purge cut off this held view before it could publish its answer.
    AuthoritativeErasure,
    /// `PURGE`, `VACUUM`, `DROP SINK`, `ALTER SINK .. RESUME`, `ALTER SINK .. SKIP EVENT`,
    /// `ALTER SCHEDULE .. RESUME` and `REGENERATE STORE_ID` must each run as a statement
    /// of its own, outside an explicit transaction or a trigger's save.
    RequiresStandaloneExecution { statement: &'static str },
    /// Only SELECT statements can be opened as cursors.
    CursorInvalidStatement,
    /// A bounded read would exceed this declared limit; the session stays usable.
    /// `field` is `"work"`, `"result_rows"` or `"result_bytes"`; `limit` is the value declared
    /// for it.
    ReadLimitExceeded { field: &'static str, limit: u64 },
    /// A statement ended by its timeout or the caller's cancellation (SQLSTATE 57014).
    QueryCanceled { statement_timeout: bool },
    /// `ReadSession::open` found no store at this path. A read session never creates one;
    /// `Database::open` does.
    StoreMissing { path: PathBuf },
    /// A writer open's deadline passed while another writer holds the store.
    DatabaseLocked { path: PathBuf },
    /// This process already writes the store, and the open gave neither a deadline nor a
    /// cancel to wait with: `Database::clone` gives a second handle.
    DatabaseOpenInThisProcess { path: PathBuf },
    /// A writer open's deadline passed while readers hold the store.
    HeldByReaders { path: PathBuf },
    /// The caller cancelled its writer open while a writer or readers hold the store.
    OpenCancelled { path: PathBuf },
    /// Stored data failed its check when it was read. Never returned for anything else. Any
    /// call that reads the store can return it: an open, an `execute`, a commit.
    StoreCorrupted { path: PathBuf, reason: String },
    /// The store's format line refuses it, or a writer refused a request in another format. The
    /// store is not damaged and nothing was changed; the text names the release to use.
    StoreFormat {
        path: PathBuf,
        refusal: FormatRefusal,
    },
    /// The open found the newest saved commit damaged on disk, dropped it and stood on the commit
    /// before, as [`crate::Database::opened_past_damage`] tells, and then failed with `error`.
    OpenedPastDamage { path: PathBuf, error: Box<Error> },
    /// The store's folder or file could not be created, read or written, and nothing says the
    /// stored data is damaged: for one, a refused permission, or a disk that filled while data
    /// was written or flushed. Any call that
    /// touches the store can return it. `operation` is `"open"`, `"read"`, `"commit"` or `"channel"` (with an empty
    /// path for channel startup), and
    /// `reason` is the operating system's.
    StoreIo {
        operation: &'static str,
        path: PathBuf,
        reason: String,
    },
    /// A file of the store, `data` or a temporary file in `work/`, would have grown past the
    /// store's disk limit, so the growth was refused before it happened. `current_bytes` is what
    /// the store's files hold together. Nothing grew, committed work is intact and the handle
    /// stays usable.
    DiskLimitExceeded {
        operation: &'static str,
        current_bytes: u64,
        limit_bytes: u64,
        hint: &'static str,
    },
    /// The store's disk limit allowed a file of the store, `data` or a temporary file in `work/`,
    /// to grow, but the disk it is on had no room. The file is back at its old length, committed
    /// work is intact and the handle stays usable.
    DiskFull {
        operation: &'static str,
        current_bytes: u64,
        hint: &'static str,
    },
    /// Memory that grows with data would have passed the declared memory limit. Nothing was
    /// taken, committed work is intact, and the handle stays usable. Returned by an open whose
    /// limit is too small to open with, by any `execute` or commit, and by
    /// `Database::set_memory_limit` when the new limit is below what is in use and the room to
    /// commit one setting.
    ///
    /// `operation` says what was being done, `requested_bytes` what it asked for,
    /// `available_bytes` what was free (or the rejected new limit for a `set_limit`
    /// refusal), and `limit_bytes` the limit, all in bytes. `subsystem` identifies
    /// the part that asked; `hint` is human-readable recovery advice, not a stable code.
    MemoryLimitExceeded {
        subsystem: &'static str,
        operation: &'static str,
        requested_bytes: u64,
        available_bytes: u64,
        limit_bytes: u64,
        hint: &'static str,
    },
    /// A vector written into a VECTOR column, or the vector of a search, holds a number that
    /// is not finite. `position` counts its numbers from zero. Returned by the INSERT or UPDATE
    /// that wrote it, or by a planned nearest-first, limited similarity search. Ordinary
    /// distance expressions outside that search path do not perform this finite check.
    InvalidVectorValue {
        index: VectorIndexRef,
        position: usize,
    },
    /// The vector of a search has a different length from the dimension its VECTOR column
    /// declares. `expected` is the declared dimension, `actual` the length given.
    /// Applies to planned nearest-first, limited similarity searches. Other distance
    /// expressions return `PlanError` on a mismatch when a non-NULL row is evaluated.
    VectorIndexDimensionMismatch {
        index: VectorIndexRef,
        expected: usize,
        actual: usize,
    },
    /// A planned nearest-first, limited similarity search names a non-VECTOR column
    /// on the left of `<=>`. Other distance-expression paths use `PlanError` instead.
    UnknownVectorIndex { index: VectorIndexRef },
    /// A `PARTITION_KEY` or `MAX_PARTITIONS` clause that cannot stand; `issue` says why.
    /// Returned by `CREATE TABLE`, which then declares nothing.
    InvalidVectorPartitionDeclaration {
        index: VectorIndexRef,
        issue: VectorPartitionDeclarationIssue,
    },
    /// A VECTOR column whose declaration cannot stand; `issue` says why. Returned by
    /// `CREATE TABLE`, which then declares nothing.
    InvalidVectorPolicyDeclaration {
        index: VectorIndexRef,
        issue: VectorPolicyDeclarationIssue,
    },
    /// A write would have given the column more partitions than its `MAX_PARTITIONS` allows:
    /// a row with a vector arrived under partition key values no row with a vector has yet.
    /// Returned by the INSERT or UPDATE that brought the row, which then changes nothing and
    /// leaves its transaction usable. Returned by a commit only when another transaction made
    /// a partition while this one was open; nothing of that commit is written.
    /// Also returned when ALTER COLUMN SET MAX_PARTITIONS is below the current count.
    VectorPartitionLimitExceeded {
        index: VectorIndexRef,
        max_partitions: u32,
    },
    /// A search asked for `INDEXED`, with `USE VECTOR INDEXED` or through the column's
    /// `SEARCH_MODE INDEXED`, and a partition it selects is behind its writes. Such a search is
    /// never answered with an exact scan under the indexed name; `EXACT` and `AUTO` answer,
    /// and a background job brings the index up to its writes.
    VectorIndexedRouteUnavailable { index: VectorIndexRef },
    /// A search asked for `INDEXED` with a filter on rows that no index or key serves for some
    /// partition it selects. Only the schema or the statement cures it.
    VectorIndexedFilterUnindexed { index: VectorIndexRef },
    /// INDEXED cannot screen partitions containing rows hidden from this reader.
    VectorIndexedNarrowed { index: VectorIndexRef },
    /// `USE VECTOR AUTO` or `EXACT` was written in a SELECT that does not order by `<=>`.
    UseVectorRequiresVectorOrder,
    /// `clause`, which is `USE VECTOR INDEXED` or `USE RANK`, was written in a SELECT that is no
    /// search for the nearest rows of one table.
    NotAVectorSearch {
        clause: &'static str,
        because: NotASearch,
    },
    /// An UPDATE, a DELETE or an `ON CONFLICT DO UPDATE` named a table declared `IMMUTABLE`.
    ImmutableTable { table: String },
    /// A statement would change a column declared `IMMUTABLE`: an UPDATE that assigns it, or
    /// an ALTER that drops or renames it.
    ImmutableColumn { table: String, column: String },
    /// An UPDATE would move a row's state to one its table's `STATE MACHINE` does not list
    /// after the state the row is in.
    InvalidStateTransition {
        table: String,
        column: String,
        from: String,
        to: String,
    },
    /// A commit would leave a reference without its parent row. `still_referenced` says the
    /// parent row was removed or re-keyed while a row of `table` points at it; otherwise a
    /// row of `table` names a parent that is not there. `columns` are the referencing columns,
    /// joined by a comma and a space, and `key` the values they hold, as text.
    ForeignKeyViolation {
        table: String,
        columns: String,
        parent: String,
        still_referenced: bool,
        key: String,
    },
    /// An edge of a type its table lists under `DAG` would close a cycle.
    CycleDetected { table: String, edge_type: String },
    /// A propagation declared `ABORT ON FAILURE` met a row it could not move.
    PropagationAborted { table: String, reason: String },
    /// A write would store a row key, a partition-key tuple or the values of a kept count
    /// longer than the engine keeps: values that identify a row or a group and are kept whole.
    /// `key` is `primary key`, the VECTOR column's name or the count's list as declared. A
    /// value of any length may be indexed: an index is never the reason for this refusal.
    KeyTooLong {
        table: String,
        key: String,
        bytes: u64,
        limit: u64,
    },
    /// `DROP INDEX` named an index its table does not have, without `IF EXISTS`.
    IndexNotFound { table: String, index: String },
    /// `DROP COLUMN` without `CASCADE` named a column that `index` is over.
    ColumnInIndex {
        table: String,
        column: String,
        index: String,
    },
    /// An ALTER would drop or rename a column of a VECTOR column's `PARTITION_KEY`.
    /// `index` is the VECTOR column.
    VectorPartitionKeyInUse {
        table: String,
        column: String,
        index: String,
    },
    /// A DROP or an ALTER named a table, a column or an index that the rank policy `policy`
    /// reads.
    DropBlockedByRankPolicy {
        table: String,
        column: String,
        policy: String,
    },
    /// `USE RANK` named a sort key the searched column declares no rank policy for.
    RankPolicyNotFound {
        index: VectorIndexRef,
        sort_key: String,
    },
    /// A `RANK_POLICY` whose declaration cannot stand; `reason` says why.
    RankPolicyInvalid {
        index: VectorIndexRef,
        reason: String,
    },
    /// `USE RANK` was written in a SELECT whose one sort key is not `column <=> vector`, nearest
    /// first.
    UseRankRequiresVectorOrder,
    /// `USE RANK` was written in a SELECT with no `LIMIT`.
    UseRankRequiresLimit,
    /// A handle narrowed to some Contexts named, by its key, a row of another Context, or
    /// wrote a row outside them.
    ContextScopeViolation { table: String },
    /// A handle narrowed by scope labels named, by its key, a row its labels do not allow, or
    /// wrote one.
    ScopeLabelViolation { table: String },
    /// A handle's principal holds no grant for the row it named by its key.
    AclDenied { table: String },
    /// A table with an `ACL REFERENCES` column was read through a narrowed handle that names
    /// no principal able to hold grants.
    PrincipalRequired { table: String },
    /// A narrowed handle ran a statement only the handle that declared no narrowing may run.
    AdminRequired { statement: String },
    /// A graph pattern's upper bound is above the deepest walk the engine makes.
    BfsDepthExceeded { depth: u32, max: u32 },
    /// A variable-length graph pattern was written with no upper bound.
    UnboundedTraversal,
    /// `WITH RECURSIVE`.
    RecursiveCteNotSupported,
    /// A window function other than `ROW_NUMBER() OVER ([PARTITION BY ...] ORDER BY ...)`.
    WindowFunctionNotSupported { form: String },
    /// `EXISTS`, or a subquery that reads a row of the statement around it.
    SubqueryNotSupported,
    /// `CREATE PROCEDURE`.
    StoredProcNotSupported,
    /// `column MATCH pattern`, a full-text search.
    FullTextSearchNotSupported,
    /// A statement wrote a `TXID` value above its own transaction's number.
    TxIdOutOfRange { value: u64, max: u64 },
}

fn column_name(table: &str, column: &str) -> String {
    let dot = if table.is_empty() { "" } else { "." };
    format!("{table}{dot}{column}")
}
/// A store format refusal as its reader is told it: what made the store, and the step to take.
fn refused(
    f: &mut fmt::Formatter<'_>,
    path: &std::path::Path,
    refusal: &FormatRefusal,
) -> fmt::Result {
    let (path, this) = (path.display(), StoreFormat::this());
    match refusal {
        FormatRefusal::Newer(StoreFormat { number, release }) => write!(
            f,
            "cannot use {path}: contextdb {release} marked it with store format {number}; this \
             contextdb {} reads formats 1 to {}. The store is not damaged and nothing was \
             changed. Install contextdb {release} or newer.",
            this.release, this.number
        ),
        FormatRefusal::NoLine => write!(
            f,
            "cannot open {path}: its data file carries no contextdb store format number, so no \
             contextdb release made it. `data` was not changed. Give the path of a store \
             contextdb made."
        ),
    }
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::ScheduleMissedRuns { schedule, missed_runs } => write!(
                f,
                "schedule '{schedule}' missed {missed_runs} runs and made none of them, as its \
                 policy 'fail-and-audit' says; it goes on when it is due next"
            ),
            Error::StoreClosed { path } => write!(
                f,
                "the store {} is closed: the program has let go of it", path.display()
            ),
            Error::JobsUnknown { path, program_running: true } => write!(
                f,
                "the program that has {} open could not write how its jobs stand; the drive \
                 may be full", path.display()
            ),
            Error::JobsUnknown { path, program_running: false } => write!(
                f,
                "the jobs of {} run only while a program has it open for writing. None has now, \
                 and nothing runs. SHOW SINKS and SHOW SCHEDULES show what is saved", path.display()
            ),
            Error::ParseError(detail) => write!(f, "parse error: {detail}"),
            Error::MaintenanceFailed { reason } => write!(f, "maintenance failed: {reason}"),
            Error::SinkNotDeclared { sink_name } => write!(f, "sink not declared: {sink_name}; declare it with CREATE SINK"),
            Error::SinkBacklogFull { sink } => write!(
                f,
                "sink '{sink}' would be owed more than its MAX_WAITING_BYTES after this write, \
                 so the write was refused. Let the sink deliver what it is owed, end a failed \
                 delivery with ALTER SINK ... SKIP EVENT 'commit.index', or declare the sink \
                 again with CREATE OR REPLACE SINK, repeating its clauses and keeping \
                 MAX_WAITING_BYTES: give it a larger size, or add OVERFLOW_POLICY 'drop-oldest' to drop the sink's oldest \
                 owed events instead. Left out, MAX_WAITING_BYTES puts no limit on the sink"
            ),
            Error::SinkNotAtEvent { sink, event_id, at } => {
                write!(f, "sink '{sink}' is not at event {event_id}; ")?;
                match at {
                    Some(at) => write!(f, "it is at {at}"),
                    None => write!(f, "it has no event waiting"),
                }
            }
            Error::EventIdInvalid { text } => {
                write!(f, "'{text}' is not an event id: an id is <commit>.<index>, such as 41.0")
            }
            Error::StoreIdInvalid { text } => write!(f, "'{text}' is not a store id: expected a UUID"),
            Error::HistoryTrimmed { requested, oldest } => write!(
                f,
                "event {requested} was removed from the log, which now begins at {oldest}. Pass \
                 no event id to start at the oldest event kept, or seek to an event from \
                 {oldest} on once the log holds one"
            ),
            Error::EventNotSaved {
                requested,
                newest: Some(newest),
            } => write!(
                f,
                "event {requested} is past the newest event kept, {newest}. Seek to an event \
                 the log still keeps, {newest} or one before it, or pass no event id to start \
                 at the oldest event kept"
            ),
            Error::EventNotSaved {
                requested,
                newest: None,
            } => write!(
                f,
                "event {requested} is not saved: the log keeps no event. Pass no event id to \
                 start at the next event saved"
            ),
            Error::PrincipalEmpty => write!(
                f,
                "a principal needs an issuer and a subject that are not empty: an empty one names \
                 no one"
            ),
            Error::PrincipalSystem => f.write_str(
                "the engine's own principal, `system`, cannot be given to a handle, reader or sink",
            ),
            Error::EventTooLarge => f.write_str(
                "an event cannot be saved: its transaction saves more events than one commit \
                 can number, a name, key or list in it is longer than a saved event can hold, \
                 or a sink would be owed more bytes than can be counted. Split the write into \
                 smaller transactions, or shorten the name, key or list that is too long",
            ),
            Error::SinkIsSqlFunction { sink } => {
                write!(f, "sink '{sink}' runs a SQL function and cannot accept a callback")
            }
            Error::Raised { message } => f.write_str(message),
            Error::SinkPrincipalMismatch => write!(
                f,
                "principal-scoped handles cannot register sinks for another principal"
            ),
            Error::CallbackMissing { declaration, code } => write!(
                f,
                "`{declaration}` has no code `{code}` in this process; its code lives in the \
                 program that owns the store, which names it in its open options"
            ),
            Error::TriggerCascadeDepthExceeded {
                trigger_name,
                depth,
            } => write!(
                f,
                "trigger cascade depth exceeded for {trigger_name}: depth {depth}"
            ),
            Error::TriggerFunctionFailed {
                trigger_name,
                function_name,
                error,
            } => write!(
                f,
                "trigger {trigger_name} ran function {function_name}, whose statement was \
                 refused, so the write was refused: {error}"
            ),
            Error::TriggerCallbackFailed {
                trigger_name,
                reason,
            } => write!(f, "trigger callback failed for {trigger_name}: {reason}"),
            Error::CallbackActive { operation } => write!(
                f,
                "callback handle cannot perform {operation} outside its active transaction thread"
            ),
            Error::CallbackReentry { operation } => write!(f, "refused in a callback: {operation}"),
            Error::PlanError(detail) => write!(f, "plan error: {detail}"),
            Error::TableNotFound(table) => write!(f, "table not found: {table}"),
            Error::ColumnNotFound { table, column } => {
                write!(f, "column not found: {}", column_name(table, column))
            }
            Error::ColumnTypeMismatch {
                table,
                column,
                expected,
                actual,
            } => write!(
                f,
                "column type mismatch: {} expected {expected}, got {actual}",
                column_name(table, column)
            ),
            Error::ColumnNotNullable { table, column } => {
                write!(f, "column {table}.{column} is NOT NULL")
            }
            Error::UniqueViolation { table, column, key } => {
                write!(
                    f,
                    "unique constraint violation: {table} ({column}) = ({key})"
                )
            }
            Error::SchemaInvalid { reason } => write!(f, "schema invalid: {reason}"),
            Error::ColumnNotIndexable {
                table,
                column,
                column_type,
            } => write!(
                f,
                "column not indexable: {table}.{column} has type {column_type:?}"
            ),
            Error::DuplicateIndex { table, index } => {
                write!(f, "duplicate index: {table}.{index}; drop it first or choose another name")
            }
            Error::ReservedIndexName {
                table,
                name,
                prefix,
            } => write!(
                f,
                "reserved index name: {table}.{name} uses reserved prefix `{prefix}`"
            ),
            Error::MixedSchemaAndRowWrite => f.write_str(
                "a transaction either declares tables or writes rows: commit this one and \
                 run the statement in the next",
            ),
            Error::ConditionalUpdateConflict { count } => write!(
                f,
                "conditional update conflict: {count} staged update(s) no longer matched at commit; read the rows again and retry"
            ),
            Error::CursorInvalidStatement => {
                f.write_str("only a SELECT reads through a cursor; run this statement with execute")
            }
            Error::ReadLimitExceeded { field, limit } => {
                // A time limit is told in milliseconds; its field is the `Duration` without `_ms`.
                let named = field.trim_end_matches("_ms");
                write!(f, "read limit {field} exceeded ({limit}); raise ReadLimits::{named}")
            }
            Error::QueryCanceled { statement_timeout } => f.write_str(if *statement_timeout {
                "57014: canceling statement due to statement timeout (statement_timeout); raise ReadLimits::active"
            } else {
                "57014: canceling statement due to user request"
            }),
            Error::OwnerNotRunning => f.write_str("owner_not_running: no writer is listening; start the writer and ask again"),
            Error::OwnerNotServing => f.write_str("owner_not_serving: the writer is closing; ask again when it is back"),
            Error::OwnerRefused { reason } => write!(f, "owner_refused: {reason}"),
            Error::OwnerLimitExceeded => {
                f.write_str("owner_limit_exceeded: request or answer is too large; ask for less or raise ReadLimits::result_bytes")
            }
            Error::OwnerDisconnected => f.write_str("owner_disconnected: the connection ended; ask again"),
            Error::AuthoritativeErasure => {
                f.write_str("authoritative erasure invalidated this read; run it again")
            }
            Error::RequiresStandaloneExecution { statement } => write!(
                f,
                "{statement} must run as a standalone statement: commit or roll back the transaction and run it alone"
            ),
            Error::ReadOnlySession => f.write_str(
                "this statement writes and this session only reads: run it on a store opened for \
                 writing",
            ),
            Error::StoreMissing { path } => write!(
                f,
                "there is no store at this path: {}; opening it for writing creates it",
                path.display()
            ),
            Error::DatabaseLocked { path } => write!(
                f,
                "a writer holds the store at {}; open a read session to read",
                path.display()
            ),
            Error::DatabaseOpenInThisProcess { path } => write!(
                f,
                "this process already writes the store at {}; clone its handle, or give a \
                 deadline or a cancel to wait for it to close",
                path.display()
            ),
            Error::HeldByReaders { path } => write!(
                f,
                "readers hold the store at {}; retry in a moment",
                path.display()
            ),
            Error::OpenCancelled { path } => write!(
                f,
                "the open was cancelled while the store at {} was held, by a writer or by readers",
                path.display()
            ),
            Error::StoreCorrupted { path, reason } => {
write!(f, "corrupt store at {}: {reason}; preserve it before any reset", path.display())
            }
            Error::StoreFormat { path, refusal } => refused(f, path, refusal),
            Error::OpenedPastDamage { path, error } => write!(
                f,
                "the newest saved commit at {} was damaged on disk and dropped; the store opened \
                 on the commit before it, then the open failed: {error}",
                path.display()
            ),
            Error::StoreIo {
                operation,
                path,
                reason,
            } => write!(
                f,
                "store I/O failed during {operation} at {}: {reason}",
                path.display()
            ),
            Error::DiskLimitExceeded {
                operation,
                current_bytes,
                limit_bytes,
                hint,
            } => write!(
                f,
                "disk limit reached during {operation}: the store holds {current_bytes} bytes and its limit is {limit_bytes} bytes. {hint}"
            ),
            Error::DiskFull {
                operation,
                current_bytes,
                hint,
            } => write!(
                f,
                "disk full during {operation}: the store holds {current_bytes} bytes and the disk has no room for it to grow. {hint}"
            ),
            Error::MemoryLimitExceeded {
                operation,
                requested_bytes,
                available_bytes,
                limit_bytes,
                hint,
                ..
            } => write!(
                f,
                "memory limit reached during {operation}: {requested_bytes} bytes were needed and \
                 {available_bytes} bytes of the {limit_bytes}-byte limit were free. {hint}"
            ),
            Error::InvalidVectorValue { index, position } => write!(
                f,
                "vector {index} contains a non-finite component at position {position}"
            ),
            Error::VectorIndexDimensionMismatch {
                index,
                expected,
                actual,
            } => write!(
                f,
                "vector index dimension mismatch on {index}: expected {expected}, got {actual}"
            ),
            Error::UnknownVectorIndex { index } => write!(f, "unknown vector index {index}"),
            Error::InvalidVectorPartitionDeclaration { index, issue } => {
                write!(
                    f,
                    "invalid vector partition declaration on {index}: {issue}"
                )
            }
            Error::InvalidVectorPolicyDeclaration { index, issue } => {
                write!(f, "invalid vector policy declaration on {index}: {issue}")
            }
            Error::VectorPartitionLimitExceeded {
                index,
                max_partitions,
            } => write!(
                f,
                "vector partition limit reached on {index}: MAX_PARTITIONS is {max_partitions}; \
                 use fewer partition-key values, or declare the table with a larger MAX_PARTITIONS"
            ),
            Error::VectorIndexedRouteUnavailable { index } => write!(
                f,
                "{index} cannot be searched INDEXED for this statement now: its index is behind \
                 its writes; try again when it is built, or use EXACT or AUTO"
            ),
            Error::VectorIndexedFilterUnindexed { index } => write!(
                f,
                "{index} cannot be searched INDEXED with this filter: no index or key gives the \
                 rows the filter passes; declare an index that serves the filter, or use EXACT \
                 or AUTO"
            ),
            Error::VectorIndexedNarrowed { index } => write!(
                f,
                "{index} cannot be searched INDEXED by this narrowed reader; use EXACT or AUTO"
            ),
            Error::UseVectorRequiresVectorOrder => {
                f.write_str("USE VECTOR requires ORDER BY embedding <=> $param in the same query")
            }
            Error::NotAVectorSearch { clause, because } => {
                let without = match *clause {
                    "USE RANK" => "the rows come in the order of their distance",
                    _ => "every row is compared",
                };
                write!(
                    f,
                    "{clause} needs a search for the nearest rows of one table, and this SELECT \
                     {because}; write the search as a SELECT of its own, with FROM one table, \
                     ORDER BY column <=> vector, {clause} and LIMIT n, and put it into a WITH to \
                     do more with its rows; or leave {clause} out: then {without}"
                )
            }
            Error::ImmutableTable { table } => write!(
                f,
                "table {table} is IMMUTABLE: its rows are inserted once and never updated or \
                 deleted"
            ),
            Error::ImmutableColumn { table, column } => write!(
                f,
                "column {table}.{column} is IMMUTABLE: it is set when the row is inserted and \
                 never changed"
            ),
            Error::InvalidStateTransition {
                table: t,
                column: c,
                from,
                to,
            } => {
                write!(f, "invalid state transition of {t}.{c}: {from} -> {to}")
            }
            Error::ForeignKeyViolation {
                table,
                columns,
                parent,
                still_referenced,
                key,
            } => match still_referenced {
                true => write!(
                    f,
                    "foreign key violation: {parent} is still referenced by {table} ({columns}) \
                     = ({key})"
                ),
                false => write!(
                    f,
                    "foreign key violation: {table} ({columns}) = ({key}) has no row in {parent}"
                ),
            },
            Error::CycleDetected { table, edge_type } => write!(
                f,
                "cycle detected: this {edge_type} edge of {table} would close a cycle"
            ),
            Error::PropagationAborted { table, reason } => {
                write!(f, "propagation aborted on {table}: {reason}")
            }
            Error::KeyTooLong {
                table,
                key,
                bytes,
                limit,
            } => write!(
                f,
                "key too long: the {key} of {table} takes {bytes} bytes and the limit is \
                 {limit}; these values identify a row or a group and are kept whole, so use a \
                 shorter one"
            ),
            Error::IndexNotFound { table, index } => {
                write!(f, "index not found: {}", column_name(table, index))
            }
            Error::ColumnInIndex {
                table,
                column,
                index,
            } => write!(
                f,
                "column {table}.{column} is used by the index {index}; drop the index first, or \
                 write CASCADE"
            ),
            Error::VectorPartitionKeyInUse {
                table,
                column,
                index,
            } => write!(
                f,
                "column {table}.{column} is in the PARTITION_KEY of {table}.{index}; to change \
                 the key, declare a new table with the key you want and copy the rows"
            ),
            Error::DropBlockedByRankPolicy {
                table,
                column,
                policy,
            } => write!(f, "{table}.{column} is read by the rank policy {policy}; the policy is \
                            dropped with the column or the table that declares it"),
            Error::RankPolicyNotFound { index, sort_key } => {
                write!(f, "no rank policy named {sort_key} is declared on {index}")
            }
            Error::RankPolicyInvalid { index, reason } => {
                write!(f, "invalid rank policy on {index}: {reason}")
            }
            Error::UseRankRequiresVectorOrder => {
                f.write_str("USE RANK requires ORDER BY embedding <=> $param in the same query")
            }
            Error::UseRankRequiresLimit => f.write_str("USE RANK requires LIMIT"),
            Error::ContextScopeViolation { table } => write!(
                f,
                "context scope violation: this row of {table} is outside the Contexts this \
                 handle was given"
            ),
            Error::ScopeLabelViolation { table } => write!(
                f,
                "scope label violation: this row of {table} is outside the labels this handle \
                 was given"
            ),
            Error::AclDenied { table } => write!(
                f,
                "access denied: this handle's principal holds no grant for this row of {table}"
            ),
            Error::PrincipalRequired { table } => write!(
                f,
                "table {table} is access-controlled: read it through a handle that names a \
                 principal"
            ),
            Error::AdminRequired { statement } => write!(
                f,
                "{statement} reaches every Context, label and principal: run it through the \
                 handle that declared no narrowing"
            ),
            Error::BfsDepthExceeded { depth, max } => write!(
                f,
                "graph traversal depth {depth} is above the limit of {max}; ask for at most {max} hops"
            ),
            Error::UnboundedTraversal => {
                f.write_str("a variable-length pattern needs an upper bound, as in ->{1,3}")
            }
            Error::RecursiveCteNotSupported => f.write_str("WITH RECURSIVE is not supported"),
            Error::WindowFunctionNotSupported { form } => write!(
                f,
                "window function not supported: {form}; the supported form is ROW_NUMBER() OVER \
                 ([PARTITION BY ...] ORDER BY ...)"
            ),
            Error::SubqueryNotSupported => f.write_str(
                "this subquery is not supported: a subquery stands inside IN, or alone as one \
                 value, and reads no row of the statement around it",
            ),
            Error::StoredProcNotSupported => f.write_str(
                "stored procedures are not supported; CREATE FUNCTION keeps one statement that a \
                 trigger runs",
            ),
            Error::FullTextSearchNotSupported => f.write_str(
                "full-text search (WHERE column MATCH pattern) is not supported; LIKE matches a \
                 pattern",
            ),
            Error::TxIdOutOfRange { value, max } => write!(
                f,
                "TXID {value} is above this transaction's own number, {max}"
            ),
        }
    }
}

impl Error {
    /// The underlying error of one or more trigger function failures.
    pub(crate) fn cause(&self) -> &Self {
        let mut cause = self;
        while let Error::TriggerFunctionFailed { error, .. } = cause {
            cause = error;
        }
        cause
    }

    /// This error, carried in [`Error::OpenedPastDamage`] when the failed open had `dropped` a
    /// damaged newest commit.
    pub(crate) fn past_damage(self, dropped: bool, path: &std::path::Path) -> Error {
        if dropped {
            let (path, error) = (path.into(), Box::new(self));
            return Error::OpenedPastDamage { path, error };
        }
        self
    }

    /// Whether this is a failure of the engine and not of a statement: a memory or disk limit,
    /// a full disk, a damaged or unreadable store, or a cancel. Such an error says nothing about
    /// the statement that met it, so it is handed on unchanged, never wrapped inside another
    /// error such as `TriggerFunctionFailed` or a definition's file and line.
    pub(crate) fn is_engine_error(&self) -> bool {
        matches!(
            self,
            Error::MemoryLimitExceeded { .. }
                | Error::DiskLimitExceeded { .. }
                | Error::DiskFull { .. }
                | Error::StoreCorrupted { .. }
                | Error::StoreIo { .. }
                | Error::OpenedPastDamage { .. }
                | Error::QueryCanceled { .. }
                | Error::OpenCancelled { .. }
        )
    }
}

impl std::error::Error for Error {}
