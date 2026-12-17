//! An event is one thing a commit did, saved in the commit's own write. `SHOW EVENTS` prints
//! the saved events, newest first.
//!
//! An event has two layers. The commit layer says which commit it was, when it happened and
//! who made it. Every event of a commit shares one commit layer, so a commit that changes many
//! things stores who and when once. The change layer says what this one event changed: the
//! commit's rows and tables, a setting, or a declaration.
//!
//! An event is identified by its commit's number and its index inside that commit. A commit
//! saves its setting changes first, then its declarations, and last the commit's own summary.
//!
//! Every stored code is written down in one table beside its type. The order of a Rust enum
//! never decides a stored byte.
//!
//! This file reads in the order of an event: its id, its type, the parts of a change, the
//! commit layer, the change layer, and the event that joins them. Who made a commit is an
//! [`Principal`], from `types/principal.rs`.

use std::fmt;

pub use super::principal::{Issued, Principal, PrincipalRef, Subject};
use super::{Kind, TxId};

/// Where an event is in the log: its commit's number and its index inside that commit. Ids
/// sort in the order the events were saved.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EventId {
    commit: TxId,
    index: u32,
}

impl EventId {
    pub(crate) const fn new(commit: TxId, index: u32) -> Self {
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
}

/// Printed as `<commit>.<index>`.
impl fmt::Display for EventId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.commit.get(), self.index)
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
}

impl EventType {
    /// Every event type with its stored code and its printed name. A code is never reused or
    /// renumbered. Codes 10 to 15 are kept for `row.*` events and 20 for `schedule.due`.
    pub(crate) const ALL: [(EventType, u8, &'static str); 5] = [
        (Self::Commit, 1, "commit"),
        (Self::SettingSet, 2, "setting.set"),
        (Self::SchemaCreate, 3, "schema.create"),
        (Self::SchemaAlter, 4, "schema.alter"),
        (Self::SchemaDrop, 5, "schema.drop"),
    ];

    /// The code the log stores for this type.
    pub(crate) fn code(self) -> u8 {
        self.entry().1
    }

    /// The type a stored code names; `None` for a code no type has.
    pub(crate) fn from_code(code: u8) -> Option<Self> {
        let entry = Self::ALL.iter().find(|entry| entry.1 == code);
        entry.map(|entry| entry.0)
    }

    /// The name `SHOW EVENTS` prints, such as `schema.create`.
    pub fn as_str(self) -> &'static str {
        self.entry().2
    }

    fn entry(self) -> &'static (EventType, u8, &'static str) {
        let entry = Self::ALL.iter().find(|entry| entry.0 == self);
        entry.expect("every event type is in the table")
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
            EventType::Commit | EventType::SettingSet => None,
        }
    }
}

/// What kind of thing a declaration named.
///
/// The first six kinds are the catalog's own kinds of named declaration (`Kind` in
/// `types/mod.rs`) and keep its stored codes. `Index` is added here because an index has no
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
}

impl SchemaObject {
    /// Every kind with its stored code and its printed word. The first six codes are the ones
    /// the catalog already stores for its kinds of declaration; an index has no catalog kind of
    /// its own and takes the next code.
    pub(crate) const ALL: [(SchemaObject, u8, &'static str); 7] = [
        (Self::Table, 1, "table"),
        (Self::Trigger, 2, "trigger"),
        (Self::EventType, 3, "event type"),
        (Self::Sink, 4, "sink"),
        (Self::Route, 5, "route"),
        (Self::Schedule, 6, "schedule"),
        (Self::Index, 7, "index"),
    ];

    /// The code the log stores for this kind.
    pub(crate) fn code(self) -> u8 {
        self.entry().1
    }

    /// The kind a stored code names; `None` for a code no kind has.
    pub(crate) fn from_code(code: u8) -> Option<Self> {
        let entry = Self::ALL.iter().find(|entry| entry.1 == code);
        entry.map(|entry| entry.0)
    }

    /// The word `SHOW EVENTS` prints, such as `event type`.
    pub fn as_str(self) -> &'static str {
        self.entry().2
    }

    fn entry(self) -> &'static (SchemaObject, u8, &'static str) {
        let entry = Self::ALL.iter().find(|entry| entry.0 == self);
        entry.expect("every schema object is in the table")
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
        }
    }
}

/// The value a `setting.set` event records for a database setting, before or after the `SET`.
///
/// The settings are the eight `SET` statements: `SET MEMORY_LIMIT`, `SET DISK_LIMIT`,
/// `SET STORAGE_COMPACTION START_RATIO`, `SET STORAGE_COMPACTION STOP_RATIO`,
/// `SET STORAGE_COMPACTION MIN_INTERVAL`, `SET UNINDEXED_VECTOR_LIMIT`,
/// `SET STATEMENT_STATISTICS_LIMIT` and `SET MAINTENANCE_POLL_INTERVAL` (`SETTINGS` in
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

/// The names of the tables a commit changed, in name order.
///
/// While a commit is saved, the names are the commit's own list. When an event is read back,
/// they are the stored bytes, already checked: each name is its length in four little-endian
/// bytes followed by its UTF-8.
#[derive(Debug, Clone, Copy)]
pub struct TableNames<'a>(Names<'a>);

#[derive(Debug, Clone, Copy)]
enum Names<'a> {
    Staged(&'a [String]),
    Stored { count: u32, bytes: &'a [u8] },
}

impl<'a> TableNames<'a> {
    pub(crate) const fn staged(names: &'a [String]) -> Self {
        Self(Names::Staged(names))
    }

    /// The names stored as `bytes`, or `None` when the bytes are not exactly `count` names.
    pub(crate) fn stored(count: u32, bytes: &'a [u8]) -> Option<Self> {
        let mut rest = bytes;
        for _ in 0..count {
            next_name(&mut rest)?;
        }
        let names = Self(Names::Stored { count, bytes });
        rest.is_empty().then_some(names)
    }

    /// How many tables the commit changed.
    pub fn len(self) -> usize {
        match self.0 {
            Names::Staged(names) => names.len(),
            Names::Stored { count, .. } => count as usize,
        }
    }

    /// True when the commit changed no table.
    pub fn is_empty(self) -> bool {
        self.len() == 0
    }

    /// The names, in name order.
    pub fn iter(self) -> TableNamesIter<'a> {
        TableNamesIter(match self.0 {
            Names::Staged(names) => NamesIter::Staged(names.iter()),
            Names::Stored { bytes, .. } => NamesIter::Stored(bytes),
        })
    }
}

/// The names of a [`TableNames`], in name order.
#[derive(Debug, Clone)]
pub struct TableNamesIter<'a>(NamesIter<'a>);

/// The names still to give: the rest of the commit's own list, or the rest of the stored bytes.
#[derive(Debug, Clone)]
enum NamesIter<'a> {
    Staged(std::slice::Iter<'a, String>),
    Stored(&'a [u8]),
}

impl<'a> Iterator for TableNamesIter<'a> {
    type Item = &'a str;

    fn next(&mut self) -> Option<&'a str> {
        match &mut self.0 {
            NamesIter::Staged(names) => names.next().map(String::as_str),
            NamesIter::Stored(bytes) => next_name(bytes),
        }
    }
}

/// Two lists are equal when they hold the same names, however each is held.
impl PartialEq for TableNames<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.iter().eq(other.iter())
    }
}

impl Eq for TableNames<'_> {}

/// Takes one stored name off the front of `bytes`; `None` when the bytes do not hold one.
fn next_name<'a>(bytes: &mut &'a [u8]) -> Option<&'a str> {
    let (len, rest) = bytes.split_first_chunk::<4>()?;
    let len = usize::try_from(u32::from_le_bytes(*len)).ok()?;
    let (name, rest) = rest.split_at_checked(len)?;
    *bytes = rest;
    std::str::from_utf8(name).ok()
}

/// The commit layer: what every event of one commit shares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Commit<'a> {
    id: TxId,
    at: i64,
    principal: PrincipalRef<'a>,
}

impl<'a> Commit<'a> {
    pub(crate) const fn new(id: TxId, at: i64, principal: PrincipalRef<'a>) -> Self {
        Self { id, at, principal }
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

/// The change layer: what one event changed.
#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub enum Change<'a> {
    /// The commit's own summary, saved last in every commit.
    CommitSummary {
        row_count: u64,
        tables: TableNames<'a>,
    },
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
}

impl Change<'_> {
    /// The event type that records this change.
    pub const fn event_type(&self) -> EventType {
        match self {
            Self::CommitSummary { .. } => EventType::Commit,
            Self::Setting { .. } => EventType::SettingSet,
            Self::Schema { op, .. } => op.event_type(),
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

    /// The event's position inside its commit.
    pub const fn index(&self) -> u32 {
        self.index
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
