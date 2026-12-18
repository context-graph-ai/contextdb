#![doc = include_str!("../README.md")]

mod commit;
mod database;
mod erase;
mod events;
mod maintenance;
mod memory;
mod query;
mod reader;
mod schema;
mod settings;
mod sql;
mod stage;
mod store;
mod system;
mod types;
mod vector;

pub use database::{
    CloseError, CommitEvent, CommitSource, CorePlugin, Create, Database, DatabaseOpenOptions,
    DatabasePlugin, EventBusStatus, EventTypeStatus, Full, InSave, PluginHealth, QueryOutcome,
    RequestConnection, RouteStatus, ScheduleStatus, Scoped, ScopedDatabase, SinkConnection,
    SinkMetrics, SinkStatus, SubscriptionMetrics, Transaction, WorkDone,
};
pub use events::{TriggerAuditEntry, TriggerAuditStatus};
pub use maintenance::{
    ContentSize, ExportReport, Maintenance, MaintenanceReport, VectorMaintenanceReport,
    VerifyReport, WaitingOn,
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
pub use sql::read_session_answers;
pub use store::{ChangeSet, StorageBackend, WrapStorage};
pub use system::Clock;
/// The saved event log's records: what each commit saved, and the change each event carries.
pub use types::event;
pub use types::{
    ColumnDef, ColumnDefault, ColumnType, ConflictPolicy, ContextId, DeclaredEvents, DiskLimit,
    Error, EventTypeDecl, FormatRefusal, History, IndexDecl, IssuedSubject, KeptCounts,
    MemoryLimit, Principal, Quantization, Result, Retain, RetainUnit, RouteDecl, RouteWhereIn,
    ScopeLabel, SinkDecl, SinkError, SinkEvent, SortDirection, StateMachine, StoreFormat, Subject,
    SyncDirection, TableMeta, TriggerContext, TriggerDecl, TxId, Uuid, Value, VectorIndexRef,
    VectorOptions, VectorPartitionDeclarationIssue, VectorPolicyDeclarationIssue, VectorSearchMode,
};
/// Event sources, row operations, host deliveries, trigger/sink types and schedule state.
pub use types::{EventSource, RowOperation, ScheduleState, SinkPayload, SinkType, TriggerType};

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
