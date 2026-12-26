//! An event is one thing a commit did, saved in the commit's own write. `SHOW EVENTS` prints
//! the saved events, newest first.
//!
//! An event has two layers. The commit layer says which commit it was, when it happened and
//! who made it. Every event of a commit shares one commit layer, so a commit that changes many
//! things stores who and when once. The change layer says what this one event changed: the
//! commit's rows and tables, a setting, a declaration, or one row a route selected, with the
//! row's table and its values under their column names.
//!
//! An event is identified by its commit's number and its index inside that commit. A commit
//! saves its setting changes first, then its declarations, then its routed rows, then a
//! schedule's tick, and last the commit's own summary.
//!
//! Every stored code is written down in one table beside its type. The order of a Rust enum
//! never decides a stored byte.
//!
//! This file reads in the order of an event: its id, its type, the parts of a change, the
//! commit layer, the change layer, and the event that joins them. Who made a commit is an
//! [`Principal`], from `types/principal.rs`.

use std::fmt;
use std::str::FromStr;

pub use super::principal::{Principal, PrincipalRef, Subject};
use super::{Error, Kind, TxId, Value};

/// Where an event is in the log: its commit's number and its index inside that commit. Ids
/// sort in the order the events were saved. Prints and parses as `<commit>.<index>`, such as
/// `41.0`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EventId {
    commit: TxId,
    index: u32,
}

impl EventId {
    /// The event at `index` inside commit `commit`.
    pub const fn new(commit: TxId, index: u32) -> Self {
        Self { commit, index }
    }

    /// The number of the commit that saved the event.
    pub const fn commit(self) -> TxId {
        self.commit
    }

    /// The event's position inside its commit, counted from zero.
    pub const fn index(self) -> u32 {
        self.index
    }

    pub(crate) fn to_le_bytes(self) -> [u8; 12] {
        let mut bytes = [0; 12];
        bytes[..8].copy_from_slice(&self.commit.get().to_le_bytes());
        bytes[8..].copy_from_slice(&self.index.to_le_bytes());
        bytes
    }

    pub(crate) fn from_le_bytes(bytes: [u8; 12]) -> Self {
        let commit = TxId(u64::from_le_bytes(bytes[..8].try_into().unwrap()));
        let index = u32::from_le_bytes(bytes[8..].try_into().unwrap());
        Self::new(commit, index)
    }

    /// Advances past the reserved index, saturating at the greatest representable id.
    pub(crate) const fn following(self) -> Self {
        if self.index >= u32::MAX - 1 && self.commit.0 < u64::MAX {
            return Self::new(TxId(self.commit.0 + 1), 0);
        }
        Self::new(self.commit, self.index.saturating_add(1))
    }

    /// Moves the reserved end-of-commit index to index 0 of the next commit so a persisted
    /// sink cursor never stores `u32::MAX`.
    pub(crate) const fn normalize_cursor(self) -> Self {
        if self.index == u32::MAX && self.commit.0 < u64::MAX {
            return Self::new(TxId(self.commit.0 + 1), 0);
        }
        self
    }
}

/// Printed as `<commit>.<index>`.
impl fmt::Display for EventId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.commit.get(), self.index)
    }
}

/// Reads `<commit>.<index>`, two numbers in decimal; any other text is
/// [`Error::EventIdInvalid`].
impl FromStr for EventId {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self, Error> {
        fn number<N: FromStr>(part: &str) -> Option<N> {
            part.bytes()
                .all(|b| b.is_ascii_digit())
                .then(|| part.parse().ok())?
        }
        let parsed = text
            .split_once('.')
            .and_then(|(commit, index)| Some(Self::new(TxId(number(commit)?), number(index)?)));
        parsed.ok_or_else(|| Error::EventIdInvalid {
            text: text.to_owned(),
        })
    }
}

impl serde::Serialize for EventId {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> serde::Deserialize<'de> for EventId {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = <String as serde::Deserialize>::deserialize(deserializer)?;
        text.parse().map_err(serde::de::Error::custom)
    }
}

/// What kind of change an event records. `SHOW EVENTS` prints its name in the `type` column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum EventType {
    /// The commit's own summary: how many rows it changed and in which tables.
    Commit,
    /// A setting changed.
    SettingSet,
    /// A declaration made something new: a table, an index, a trigger and so on.
    SchemaCreate,
    /// A declaration changed a table.
    SchemaAlter,
    /// A declaration dropped something.
    SchemaDrop,
    /// A row a route selected was inserted.
    RowInsert,
    /// A row a route selected was updated.
    RowUpdate,
    /// A row a route selected was deleted.
    RowDelete,
    /// A row a route selected was purged.
    RowPurge,
    /// A handle was refused permission to write.
    AccessDenied,
    /// A schedule emitted a durable tick, even if no route selected it.
    ScheduleDue,
    /// A sink reached its failure limit.
    SinkSuspended,
    /// A schedule reached its failure limit.
    ScheduleSuspended,
    /// A schedule made none of its missed runs.
    ScheduleMissed,
}

impl EventType {
    /// The event types that `from_code` decodes from the event log.
    pub(crate) const ALL: [EventType; 14] = [
        Self::Commit,
        Self::SettingSet,
        Self::SchemaCreate,
        Self::SchemaAlter,
        Self::SchemaDrop,
        Self::RowInsert,
        Self::RowUpdate,
        Self::RowDelete,
        Self::RowPurge,
        Self::AccessDenied,
        Self::ScheduleDue,
        Self::SinkSuspended,
        Self::ScheduleSuspended,
        Self::ScheduleMissed,
    ];

    /// Whether `name` is kept for the engine's own event types, in any letter case: `commit`,
    /// and every name under `setting.`, `schema.`, `row.`, `schedule.` and `access.`.
    pub(crate) fn is_reserved(name: &str) -> bool {
        let name = name.to_ascii_lowercase();
        let families = [
            "setting.",
            "schema.",
            "row.",
            "sink.",
            "schedule.",
            "access.",
        ];
        name == "commit" || families.iter().any(|family| name.starts_with(family))
    }

    /// The bytes of the longest name `SHOW EVENTS` prints.
    pub(crate) const LONGEST_NAME: usize = {
        let (mut longest, mut at) = (0, 0);
        while at < Self::ALL.len() {
            let bytes = Self::ALL[at].entry().1.len();
            if bytes > longest {
                longest = bytes;
            }
            at += 1;
        }
        longest
    };

    /// The code the log stores for this type.
    pub(crate) fn code(self) -> u8 {
        self.entry().0
    }

    /// The type a stored code names; `None` for a code no type has.
    pub(crate) fn from_code(code: u8) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.code() == code)
    }

    /// The name `SHOW EVENTS` prints, such as `schema.create`.
    pub fn as_str(self) -> &'static str {
        self.entry().1
    }

    /// The type's stored code and printed name. A code is never reused or renumbered.
    const fn entry(self) -> (u8, &'static str) {
        match self {
            Self::Commit => (1, "commit"),
            Self::SettingSet => (2, "setting.set"),
            Self::SchemaCreate => (3, "schema.create"),
            Self::SchemaAlter => (4, "schema.alter"),
            Self::SchemaDrop => (5, "schema.drop"),
            Self::RowInsert => (10, "row.insert"),
            Self::RowUpdate => (11, "row.update"),
            Self::RowDelete => (12, "row.delete"),
            Self::RowPurge => (13, "row.purge"),
            Self::ScheduleDue => (20, "schedule.due"),
            Self::SinkSuspended => (21, "sink.suspended"),
            Self::ScheduleSuspended => (22, "schedule.suspended"),
            Self::ScheduleMissed => (23, "schedule.missed"),
            Self::AccessDenied => (30, "access.denied"),
        }
    }
}

/// What a declaration did to the thing it names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SchemaOp {
    Create,
    Alter,
    Drop,
}

impl SchemaOp {
    /// The event type that records this operation.
    pub const fn event_type(self) -> EventType {
        match self {
            Self::Create => EventType::SchemaCreate,
            Self::Alter => EventType::SchemaAlter,
            Self::Drop => EventType::SchemaDrop,
        }
    }

    /// The operation an event type records; `None` for a type that is not a declaration.
    pub(crate) const fn of(event_type: EventType) -> Option<Self> {
        match event_type {
            EventType::SchemaCreate => Some(Self::Create),
            EventType::SchemaAlter => Some(Self::Alter),
            EventType::SchemaDrop => Some(Self::Drop),
            _ => None,
        }
    }
}

/// What kind of thing a declaration named.
///
/// Every kind but `Index` is one of the catalog's own kinds of named declaration (`Kind` in
/// `types/mod.rs`) and keeps its stored code. `Index` is added here because an index has no
/// catalog kind: it is declared on its table and kept in that table's record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SchemaObject {
    Table,
    Trigger,
    EventType,
    Sink,
    Route,
    Schedule,
    Index,
    Function,
}

impl SchemaObject {
    /// Every kind, the ones `from_code` reads.
    pub(crate) const ALL: [SchemaObject; 8] = [
        Self::Table,
        Self::Trigger,
        Self::EventType,
        Self::Sink,
        Self::Route,
        Self::Schedule,
        Self::Index,
        Self::Function,
    ];

    /// The code the log stores for this kind: its catalog kind's, and 7 for an index.
    pub(crate) fn code(self) -> u8 {
        self.kind().map_or(7, |kind| kind as u8)
    }

    /// The kind a stored code names; `None` for a code no kind has.
    pub(crate) fn from_code(code: u8) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.code() == code)
    }

    /// The word `SHOW EVENTS` prints, such as `event type`.
    pub fn as_str(self) -> &'static str {
        self.kind().map_or("index", |kind| kind.words().0)
    }

    /// The catalog's kind of this declaration; `None` for an index, which has none.
    fn kind(self) -> Option<Kind> {
        match self {
            Self::Table => Some(Kind::Table),
            Self::Trigger => Some(Kind::Trigger),
            Self::EventType => Some(Kind::EventType),
            Self::Sink => Some(Kind::Sink),
            Self::Route => Some(Kind::Route),
            Self::Schedule => Some(Kind::Schedule),
            Self::Index => None,
            Self::Function => Some(Kind::Function),
        }
    }
}

impl From<Kind> for SchemaObject {
    fn from(kind: Kind) -> Self {
        match kind {
            Kind::Table => Self::Table,
            Kind::Trigger => Self::Trigger,
            Kind::EventType => Self::EventType,
            Kind::Sink => Self::Sink,
            Kind::Route => Self::Route,
            Kind::Schedule => Self::Schedule,
            Kind::Function => Self::Function,
        }
    }
}

/// The value a `setting.set` event records for a database setting, before or after the `SET`.
///
/// The settings include `SET MEMORY_LIMIT`, `SET DISK_LIMIT`,
/// `SET STORAGE_COMPACTION START_RATIO`, `SET STORAGE_COMPACTION STOP_RATIO`,
/// `SET STORAGE_COMPACTION MIN_INTERVAL`, `SET UNINDEXED_VECTOR_LIMIT`,
/// `SET STATEMENT_STATISTICS_LIMIT`, `SET MAINTENANCE_POLL_INTERVAL` and the event
/// retention, cascade and inline settings (`SETTINGS` in
/// `settings.rs`; `events/notes.rs` makes the event).
///
/// This is a record of what was set, not a way to set anything. To change the memory or disk
/// limit, pass a [`crate::MemoryLimit`] or a [`crate::DiskLimit`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SettingValue {
    /// Nothing declared, or `DEFAULT`: the setting's default is in force.
    Default,
    /// `UNLIMITED`: no ceiling.
    Unlimited,
    /// A whole number, such as a byte limit or a count.
    Whole(u64),
    /// A fraction, such as a compaction ratio.
    Ratio(f64),
}

/// A list of table or column names, as a commit holds it or as it is stored.
///
/// While a commit is saved, the names are the commit's own list. When an event is read back,
/// they are the stored bytes, already checked: each name is its length in four little-endian
/// bytes followed by its UTF-8.
#[derive(Debug, Clone, Copy)]
pub(crate) struct NameList<'a>(Names<'a>);

#[derive(Debug, Clone, Copy)]
enum Names<'a> {
    Staged(&'a [String]),
    Stored { count: u32, bytes: &'a [u8] },
}

impl<'a> NameList<'a> {
    pub(crate) const fn staged(names: &'a [String]) -> Self {
        Self(Names::Staged(names))
    }

    /// Takes `count` stored names from the front of `bytes`, which keeps what follows them;
    /// `None` when the bytes do not start with `count` names.
    pub(crate) fn take_stored(count: u32, bytes: &mut &'a [u8]) -> Option<Self> {
        let all = *bytes;
        for _ in 0..count {
            take_text(bytes)?;
        }
        let bytes = &all[..all.len() - bytes.len()];
        Some(Self(Names::Stored { count, bytes }))
    }

    /// How many names the list holds.
    pub(crate) fn len(self) -> usize {
        match self.0 {
            Names::Staged(names) => names.len(),
            Names::Stored { count, .. } => count as usize,
        }
    }

    /// The names, in their order.
    pub(crate) fn iter(mut self) -> impl Iterator<Item = &'a str> {
        std::iter::from_fn(move || match &mut self.0 {
            Names::Staged(names) => names.split_off_first().map(String::as_str),
            Names::Stored { bytes, .. } => take_text(bytes),
        })
    }
}

/// Two lists are equal when they hold the same names, however each is held.
impl PartialEq for NameList<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.iter().eq(other.iter())
    }
}

impl Eq for NameList<'_> {}

/// A row image in column order. It may hold only some columns, or only the key of a purge.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RowImage<'a> {
    names: NameList<'a>,
    values: &'a [Value],
    omitted: NameList<'a>,
}

impl<'a> RowImage<'a> {
    /// The row of the columns `names`, one value for each.
    pub(crate) fn new(
        names: NameList<'a>,
        values: &'a [Value],
        omitted: NameList<'a>,
    ) -> Option<Self> {
        (names.len() == values.len()).then_some(Self {
            names,
            values,
            omitted,
        })
    }

    /// The columns the event does not carry. Read their values from the row by key.
    pub fn omitted_columns(&self) -> impl Iterator<Item = &str> {
        self.omitted.iter()
    }

    /// Each column's name with its value, in column order.
    pub fn iter(self) -> impl Iterator<Item = (&'a str, &'a Value)> {
        self.names.iter().zip(self.values)
    }
}

/// A commit's summary: how many rows it changed, and the tables it changed them in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommitSummary<'a> {
    row_count: u64,
    tables: NameList<'a>,
}

impl<'a> CommitSummary<'a> {
    pub(crate) const fn new(row_count: u64, tables: NameList<'a>) -> Self {
        Self { row_count, tables }
    }

    /// How many rows the commit changed.
    pub const fn row_count(&self) -> u64 {
        self.row_count
    }

    /// The names of the tables the commit changed rows in.
    pub fn tables(&self) -> impl Iterator<Item = &'a str> + use<'a> {
        self.tables.iter()
    }

    /// How many tables the commit changed rows in.
    pub(crate) fn table_count(&self) -> usize {
        self.tables.len()
    }
}

/// Takes one stored name off the front of `bytes`; `None` when the bytes do not hold one.
pub(crate) fn take_text<'a>(bytes: &mut &'a [u8]) -> Option<&'a str> {
    std::str::from_utf8(take_bytes(bytes)?).ok()
}
pub(crate) fn take_bytes<'a>(bytes: &mut &'a [u8]) -> Option<&'a [u8]> {
    let (len, rest) = bytes.split_first_chunk::<4>()?;
    let (taken, rest) = rest.split_at_checked(usize::try_from(u32::from_le_bytes(*len)).ok()?)?;
    *bytes = rest;
    Some(taken)
}

/// The event a commit answered, and how many reactions separate it from an uncaused commit.
/// The engine sets this when it makes the commit. Deserializing a cause describes a past
/// event and cannot assign a cause to a write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct CommitCause {
    event_id: EventId,
    depth: u32,
}

impl CommitCause {
    pub(crate) const fn new(event_id: EventId, depth: u32) -> Self {
        Self { event_id, depth }
    }

    pub(crate) fn checked(event_id: EventId, depth: u32) -> Option<Self> {
        (event_id.index() != u32::MAX && depth != 0).then_some(Self::new(event_id, depth))
    }
    /// The event answered by the commit.
    pub const fn event_id(self) -> EventId {
        self.event_id
    }
    /// The number of reactions from an independent commit.
    pub const fn depth(self) -> u32 {
        self.depth
    }
}

impl<'de> serde::Deserialize<'de> for CommitCause {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        #[derive(serde::Deserialize)]
        #[serde(rename = "CommitCause")]
        struct Fields {
            event_id: EventId,
            depth: u32,
        }
        let fields = Fields::deserialize(deserializer)?;
        Self::checked(fields.event_id, fields.depth).ok_or_else(|| {
            serde::de::Error::custom("a commit cause needs a saved event id and a positive depth")
        })
    }
}

/// The commit layer: what every event of one commit shares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Commit<'a> {
    id: TxId,
    at: i64,
    principal: PrincipalRef<'a>,
    cause: Option<CommitCause>,
}

impl<'a> Commit<'a> {
    pub(crate) const fn new(
        id: TxId,
        at: i64,
        principal: PrincipalRef<'a>,
        cause: Option<CommitCause>,
    ) -> Self {
        Self {
            id,
            at,
            principal,
            cause,
        }
    }

    /// The event this commit answered, if any.
    pub const fn cause(&self) -> Option<CommitCause> {
        self.cause
    }

    /// The commit's number.
    pub const fn id(&self) -> TxId {
        self.id
    }

    /// When the commit happened, in milliseconds since 1970, by the writer's clock.
    /// Wall-clock time can move backwards; order events by [`EventId`] (`(commit, index)`),
    /// not `at`.
    pub const fn at(&self) -> i64 {
        self.at
    }

    /// Who made the commit: [`Principal::HOST`] through a handle that names no one,
    /// [`Subject::System`] for a commit the engine made itself, and otherwise the subject the
    /// handle's principal names.
    pub const fn principal(&self) -> PrincipalRef<'a> {
        self.principal
    }
}

/// The access rule that refused a write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum AccessDenialRule {
    Context = 1,
    ScopeLabel = 2,
    Grant = 3,
    Principal = 4,
    Admin = 5,
}

impl AccessDenialRule {
    pub(crate) const ALL: [Self; 5] = {
        use AccessDenialRule::*;
        [Context, ScopeLabel, Grant, Principal, Admin]
    };

    pub(crate) const fn code(self) -> u8 {
        self as u8
    }

    pub(crate) fn from_code(code: u8) -> Option<Self> {
        Self::ALL.into_iter().find(|rule| rule.code() == code)
    }
}

/// The change layer: what one event changed.
#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub enum Change<'a> {
    /// The commit's own summary, saved last in every commit that saves events.
    CommitSummary(CommitSummary<'a>),
    /// A setting changed, named as `SHOW EVENTS` prints it, such as `disk_limit`.
    Setting {
        name: &'a str,
        from: SettingValue,
        to: SettingValue,
    },
    /// A declaration changed the catalog, with the statement that made it.
    Schema {
        op: SchemaOp,
        object: SchemaObject,
        name: &'a str,
        statement: &'a str,
    },
    /// A row was inserted: the row as the commit left it.
    RowInsert { table: &'a str, row: RowImage<'a> },
    /// An update carries the row image as the commit left it. The before image is not saved.
    RowUpdate { table: &'a str, row: RowImage<'a> },
    /// A row was deleted: the row as it was before the commit removed it.
    RowDelete { table: &'a str, row: RowImage<'a> },
    /// A row was erased. The event carries its primary key.
    RowPurge { table: &'a str, key: RowImage<'a> },
    /// Writes were refused because their handle may not make them. The target is the table, or
    /// the statement for `AdminRequired`. The count is how many since the last saved refusal.
    AccessDenied {
        target: &'a str,
        rule: AccessDenialRule,
        count: u64,
    },
    /// A sink reached its failure limit.
    SinkSuspended { sink: &'a str, failures: u32 },
    /// A schedule reached its failure limit.
    ScheduleSuspended { schedule: &'a str, failures: u32 },
    /// A schedule made none of its missed runs.
    ScheduleMissed { schedule: &'a str, missed_runs: u64 },
    /// A due tick saved with the schedule's next due time.
    ScheduleDue {
        /// The name of the schedule that emitted this tick.
        schedule: &'a str,
    },
}

impl Change<'_> {
    /// The event type that records this change.
    pub const fn event_type(&self) -> EventType {
        match self {
            Self::CommitSummary(_) => EventType::Commit,
            Self::Setting { .. } => EventType::SettingSet,
            Self::Schema { op, .. } => op.event_type(),
            Self::RowInsert { .. } => EventType::RowInsert,
            Self::RowUpdate { .. } => EventType::RowUpdate,
            Self::RowDelete { .. } => EventType::RowDelete,
            Self::RowPurge { .. } => EventType::RowPurge,
            Self::AccessDenied { .. } => EventType::AccessDenied,
            Self::ScheduleDue { .. } => EventType::ScheduleDue,
            Self::SinkSuspended { .. } => EventType::SinkSuspended,
            Self::ScheduleSuspended { .. } => EventType::ScheduleSuspended,
            Self::ScheduleMissed { .. } => EventType::ScheduleMissed,
        }
    }
}

/// One saved event: the commit layer it shares and the change it records. Only the engine
/// makes one, by saving or reading the log.
#[derive(Debug, PartialEq)]
pub struct Event<'a> {
    commit: Commit<'a>,
    index: u32,
    change: Change<'a>,
}

impl<'a> Event<'a> {
    pub(crate) const fn new(commit: Commit<'a>, index: u32, change: Change<'a>) -> Self {
        Self {
            commit,
            index,
            change,
        }
    }

    /// Where the event is in the log.
    pub const fn id(&self) -> EventId {
        EventId::new(self.commit.id, self.index)
    }

    /// The commit layer the event shares with the rest of its commit.
    pub const fn commit(&self) -> Commit<'a> {
        self.commit
    }

    /// What kind of change the event records.
    pub const fn event_type(&self) -> EventType {
        self.change.event_type()
    }

    /// What the event changed.
    pub const fn change(&self) -> &Change<'a> {
        &self.change
    }
}
