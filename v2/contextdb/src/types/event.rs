//! One thing the database did, as `SHOW EVENTS` prints it.

use super::{TxId, Value};

/// One thing the database did. A commit saves its own event, and one for each setting it
/// changed and each declaration it made, in the commit's write. Every event has these fifteen
/// fields, whatever produced it; its qualified name is `contextdb.<kind>.<action>`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Event {
    /// The event's number in the store, in decimal: numbers rise with every saved event and are
    /// never used twice.
    pub id: String,
    /// When it happened, in milliseconds since 1970, by the clock of the program that did it.
    pub at: i64,
    /// `after_commit` for what a commit saved; `None` for what is not part of a commit.
    pub moment: Option<Moment>,
    pub kind: EventKind,
    /// What was done, one token of lower-case letters, digits and underscores: `commit`, `set`,
    /// `create`, `alter`, `drop`.
    pub action: String,
    /// Which one it was: the table, the setting or the thing created; `None` where there is no
    /// one thing.
    pub name: Option<String>,
    pub actor: Actor,
    /// The source the event came in through; `None` for every handle and session today.
    pub source: Option<String>,
    /// For a change sync applied, the partner machine it came from.
    pub origin: Option<String>,
    /// The commit's number; `None` when the event is not part of a commit.
    pub commit: Option<TxId>,
    /// False when it was refused or failed.
    pub ok: bool,
    /// The error's name when `ok` is false, such as `ForeignKeyViolation`.
    pub error: Option<String>,
    /// The `id` of the event a function had been handed when it did this.
    pub cause: Option<String>,
    /// 0 when `cause` is empty; otherwise one more than its cause's depth.
    pub depth: u32,
    /// What is particular to the kind, in the order it was written.
    pub detail: Vec<(String, Value)>,
}

/// Where an event stands to its commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Moment {
    BeforeCommit,
    AfterCommit,
}

/// What part of the database an event is of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventKind {
    Table,
    Statement,
    Commit,
    Setting,
    Schema,
    Session,
    Maintenance,
    Schedule,
    Function,
}

/// Who acted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Actor {
    User,
    Function,
    Sync,
    Engine,
}

impl Moment {
    pub const ALL: [Moment; 2] = [Moment::BeforeCommit, Moment::AfterCommit];
    /// The word printed and stored for it.
    pub fn as_str(self) -> &'static str {
        ["before_commit", "after_commit"][self as usize]
    }
}

impl EventKind {
    pub const ALL: [EventKind; 9] = [
        EventKind::Table,
        EventKind::Statement,
        EventKind::Commit,
        EventKind::Setting,
        EventKind::Schema,
        EventKind::Session,
        EventKind::Maintenance,
        EventKind::Schedule,
        EventKind::Function,
    ];
    /// The word printed and stored for it.
    pub fn as_str(self) -> &'static str {
        [
            "table",
            "statement",
            "commit",
            "setting",
            "schema",
            "session",
            "maintenance",
            "schedule",
            "function",
        ][self as usize]
    }
}

impl Actor {
    pub const ALL: [Actor; 4] = [Actor::User, Actor::Function, Actor::Sync, Actor::Engine];
    /// The word printed and stored for it.
    pub fn as_str(self) -> &'static str {
        ["user", "function", "sync", "engine"][self as usize]
    }
}

/// Who submitted a commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CommitSource {
    User,
    AutoCommit,
    SyncPull,
}
