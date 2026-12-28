#![doc = include_str!("../README.md")]

mod byte_reader;
mod commit;
mod database;
mod erase;
mod events;
mod maintenance;
mod memory;
mod policy;
mod query;
mod reader;
mod schema;
mod settings;
mod sql;
mod stage;
mod store;
mod system;
mod types;
mod user_texts;
mod vector;
mod words;

pub use database::{
    CloseError, CommitEvent, CommitSource, CorePlugin, Create, Database, DatabaseOpenOptions,
    DatabasePlugin, EventBusStatus, EventTypeStatus, Full, InSave, PluginHealth, QueryOutcome,
    RequestConnection, RouteStatus, ScheduleStatus, Scoped, ScopedDatabase, SinkConnection,
    SinkMetrics, SinkStatus, SubscriptionMetrics, Transaction, WorkDone,
};
maintenance::test_util::counts!();
pub use events::SinkResponse;
pub use maintenance::{
    ContentSize, ExportReport, Failure, JobName, JobState, MaintenanceJob, ReportedFailure,
    VerifyReport, WaitsFor,
};
pub use memory::Owned;
pub use query::QueryResult;
pub use reader::{
    CancellationListener, Cursor, OwnerReadCancellation, OwnerRequestHandler, ReadLimits,
    ReadPhase, ReadProgress, ReadProgressObserver, ReadSession, ReadSessionOptions, RowVersions,
    request_owner,
};
pub use settings::parse_size;
pub use sql::ast::{EdgeDiscard, EdgePropagation, Propagation, Reference, ScopeLabels};
pub use sql::{BlockComment, block_comment, read_identifier, read_session_answers};
pub use store::{ChangeSet, StorageBackend, WrapStorage};
pub use system::Clock;
pub use types::event::{CommitCause, EventId, PrincipalRef};
pub use types::{
    ColumnDef, ColumnDefault, ColumnType, ConflictPolicy, ContextId, Damage, DeclaredEvents,
    DiskLimit, Error, EventTypeDecl, History, IndexDecl, IndexType, IssuedSubject, KeptCounts,
    Language, MemoryLimit, Principal, Quantization, Result, Retain, RetainUnit, RouteDecl,
    ScopeLabel, SinkDecl, SinkError, SinkEvent, SinkOverflowPolicy, SortDirection, StateMachine,
    StoreFormat, StoreId, Subject, SyncDirection, TableMeta, TriggerContext, TriggerDecl, TxId,
    Uuid, Value, VectorIndexRef, VectorOptions, VectorSearchMode,
};
/// Event sources, row operations, host deliveries, trigger/sink types and schedule state.
pub use types::{EventSource, RowOperation, ScheduleState, SinkPayload, SinkType, TriggerType};

pub use user_texts::{
    AvailabilityReason, Diagnostic, DiskHelp, EventsForRoom, HeldByRead, HelpEntry, KeyHelp,
    MemoryHelp, NotAClue, NotASearch, NotAWordIndex, OpenOption, Quantity, SqlStatement, Takes,
};
#[doc(hidden)]
pub use user_texts::{GapValue, OptionName};

/// The JSON package whose `Value` a [`Value::Json`] holds, so a host needs no copy of its own.
pub use serde_json;

/// Writes the map of named values that [`Database::execute`] binds into a statement.
///
/// `params! {}` is the empty map. Each value is anything a [`Value`] can be made from.
#[macro_export]
macro_rules! params {
    () => {
        ::std::collections::HashMap::<::std::string::String, $crate::Value>::new()
    };
    ($($name:expr => $value:expr),+ $(,)?) => {{
        let mut map = ::std::collections::HashMap::<::std::string::String, $crate::Value>::new();
        $(map.insert(::std::string::String::from($name), $crate::Value::from($value));)+
        map
    }};
}
