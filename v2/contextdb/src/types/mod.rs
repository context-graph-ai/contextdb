//! types: `Value`, the one `Error`, ids, table descriptions.
//!
//! It never holds behaviour: nothing here reads a store, checks a rule or decides an answer.

use std::fmt;
use std::ops::Range;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
pub use uuid::Uuid;

/// What every fallible call of this library returns.
pub type Result<T> = std::result::Result<T, Error>;

/// The position the engine gave a commit. Positions rise with every commit of one store, and a
/// position that reached the disk is never given out again.
///
/// Only the engine makes one. A `TxId` read back from JSON is its bare number and is not proof
/// that the store issued it: the engine checks it where it matters, and a `TXID` value above the
/// writing transaction's own is refused with `TxIdOutOfRange`.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct TxId(pub(crate) u64);
impl TxId {
    /// The position's number.
    pub fn get(self) -> u64 {
        self.0
    }
}

/// The id of a store. A reopened, moved or restored store keeps it. A snapshot export has its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StoreId(pub(crate) Uuid);

impl StoreId {
    /// The UUID identifying this store.
    pub const fn as_uuid(self) -> Uuid {
        self.0
    }
}

impl std::str::FromStr for StoreId {
    type Err = Error;
    fn from_str(text: &str) -> Result<Self> {
        Uuid::parse_str(text)
            .map(Self)
            .map_err(|_| Error::StoreIdInvalid {
                text: text.to_owned(),
            })
    }
}

impl Serialize for StoreId {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}
impl<'de> Deserialize<'de> for StoreId {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        text.parse().map_err(serde::de::Error::custom)
    }
}

impl fmt::Display for StoreId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

/// One stored or bound value.
///
/// `params!` and `Value::from` take these Rust types: `bool`, `i64` (not `i32`), `f64`, `&str`,
/// `String`, [`Uuid`], `Vec<f32>` and `serde_json::Value`. A timestamp is written as
/// `Value::Timestamp(milliseconds)`, and no value at all as `Value::Null`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Value {
    /// No value: SQL NULL. Fits a column of any type that is not declared NOT NULL.
    Null,
    /// A BOOLEAN.
    Bool(bool),
    /// An INTEGER: 64 bits, exact.
    Int64(i64),
    /// A REAL: 64 bits. An INTEGER written into a REAL column is stored as this.
    Float64(f64),
    /// TEXT, in UTF-8.
    Text(String),
    /// A UUID. Quoted text written into a UUID column is read as one, in either case.
    Uuid(Uuid),
    /// Milliseconds since the first moment of 1970, UTC. `NOW()`, `DEFAULT NOW()` and an
    /// ISO 8601 text written into a TIMESTAMP column all give this unit.
    Timestamp(i64),
    /// A JSON value, held as a `serde_json::Value`. Text written into a JSON column is read as
    /// JSON and comes back as this, so spacing and the order of an object's keys are not kept.
    Json(serde_json::Value),
    /// A vector of `f32`. Its length must equal the dimension its `VECTOR(n)` column declares;
    /// any other length is refused with [`Error::ColumnTypeMismatch`].
    Vector(Vec<f32>),
    /// The position of a commit, as [`TxId`]: what a `TXID` column holds.
    TxId(TxId),
}

impl From<bool> for Value {
    fn from(value: bool) -> Self {
        Value::Bool(value)
    }
}

impl From<i64> for Value {
    fn from(value: i64) -> Self {
        Value::Int64(value)
    }
}

impl From<f64> for Value {
    fn from(value: f64) -> Self {
        Value::Float64(value)
    }
}

impl From<&str> for Value {
    fn from(value: &str) -> Self {
        Value::Text(value.to_owned())
    }
}

impl From<String> for Value {
    fn from(value: String) -> Self {
        Value::Text(value)
    }
}

impl From<Uuid> for Value {
    fn from(value: Uuid) -> Self {
        Value::Uuid(value)
    }
}

impl From<serde_json::Value> for Value {
    fn from(value: serde_json::Value) -> Self {
        Value::Json(value)
    }
}

impl From<Vec<f32>> for Value {
    fn from(value: Vec<f32>) -> Self {
        Value::Vector(value)
    }
}

struct Brief(String, usize);

impl fmt::Write for Brief {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        let mut end = text.len().min(64usize.saturating_sub(self.1));
        self.1 = self.1.saturating_add(text.len());
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        self.0.push_str(&text[..end]);
        Ok(())
    }
}

impl Brief {
    fn finish(mut self) -> String {
        if self.1 > self.0.len() {
            let _ = fmt::write(&mut self.0, format_args!("... ({} bytes)", self.1));
        }
        self.0
    }
}

/// Error input: its first 64 bytes on a whole character, then its original byte length.
pub(crate) fn excerpt(value: impl fmt::Display) -> String {
    let mut brief = Brief(String::with_capacity(96), 0);
    let _ = fmt::write(&mut brief, format_args!("{value}"));
    brief.finish()
}

/// Values as one bounded error excerpt, without building their complete rendering.
pub(crate) fn shown(values: &[Value]) -> String {
    let mut brief = Brief(String::with_capacity(96), 0);
    for (at, value) in values.iter().enumerate() {
        if at > 0 {
            let _ = fmt::Write::write_str(&mut brief, ", ");
        }
        let _ = match value {
            Value::Text(text) => fmt::write(&mut brief, format_args!("{text}")),
            Value::Int64(n) | Value::Timestamp(n) => fmt::write(&mut brief, format_args!("{n}")),
            Value::Uuid(uuid) => fmt::write(&mut brief, format_args!("{uuid}")),
            other => fmt::write(&mut brief, format_args!("{other:?}")),
        };
    }
    brief.finish()
}

// A BTree node holds eleven pairs and at most 112 overhead bytes; non-root nodes hold five. An
// IndexMap, the map under `serde_json/preserve_order`, keeps a hash beside each pair with room for
// twice its members, and about 21 bytes of table a member. Each member has two marks to count.
const PAIR: u64 = size_of::<(String, serde_json::Value)>() as u64;
const NODE: u64 = 11 * PAIR + 112;
pub(crate) const JSON_OBJECT: u64 = if NODE > 768 { NODE } else { 768 };
pub(crate) const JSON_MEMBER: u64 = if NODE > 1280 { NODE / 5 } else { 256 };
const _: () = assert!(2 * JSON_MEMBER >= 2 * (PAIR + 8) + 21);
// An array's first item makes room for four cells.
const CELL: u64 = size_of::<serde_json::Value>() as u64;
const JSON_ARRAY: u64 = if 4 * CELL > JSON_MEMBER {
    4 * CELL
} else {
    JSON_MEMBER
};

/// Text read as JSON, as every part reads it; `None` when it is no JSON.
pub(crate) fn parse_json(text: &str) -> Option<serde_json::Value> {
    serde_json::from_str(text).ok()
}

/// The memory a value takes outside its own cell.
pub(crate) fn heap_bytes(value: &Value) -> u64 {
    fn json(value: &serde_json::Value) -> u64 {
        let cell = size_of::<serde_json::Value>();
        match value {
            serde_json::Value::String(text) => text.capacity() as u64,
            serde_json::Value::Array(items) => {
                (items.capacity() * cell) as u64 + items.iter().map(json).sum::<u64>()
            }
            serde_json::Value::Object(members) => {
                JSON_OBJECT
                    + JSON_MEMBER * members.len() as u64
                    + members
                        .iter()
                        .map(|(name, member)| name.capacity() as u64 + json(member))
                        .sum::<u64>()
            }
            _ => 0,
        }
    }
    match value {
        Value::Text(text) => text.capacity() as u64,
        Value::Vector(vector) => (vector.capacity() * size_of::<f32>()) as u64,
        Value::Json(value) => json(value),
        _ => 0,
    }
}

/// The most memory the JSON tree made from this text takes, worked out from the text alone,
/// so that it is counted before the tree is made. Outside strings, an object takes a table
/// node of its own and a share of the nodes its members fill, an array at least the four cells
/// its first item makes room for, and every member and array item takes a cell with the room its
/// array may grow into; every string is its own bytes.
pub(crate) fn json_bytes(text: &[u8]) -> u64 {
    let (mut bytes, mut quoted, mut escaped) = (2 * text.len() as u64, false, false);
    for &byte in text {
        match byte {
            _ if escaped => escaped = false,
            b'\\' if quoted => escaped = true,
            b'"' => quoted = !quoted,
            _ if quoted => {}
            b'{' => bytes += JSON_OBJECT,
            b'[' => bytes += JSON_ARRAY,
            b',' | b':' => bytes += JSON_MEMBER,
            _ => {}
        }
    }
    bytes
}

mod error;
pub use error::Error;
pub(crate) mod event;
mod principal;
pub use principal::{IssuedSubject, Principal, Subject};

/// Who submitted a commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub enum CommitSource {
    User,
    AutoCommit,
    SyncPull,
}

mod format;
pub(crate) use format::RELEASE;
pub use format::{FormatRefusal, StoreFormat};
mod limit;
pub(crate) use limit::{Ceiling, GIB, KIB, MIB};
pub use limit::{DiskLimit, MemoryLimit};

#[cfg(test)]
mod tests;

/// Reads an ISO 8601 moment with its offset (`2026-01-01T02:00:00+02:00`,
/// `1970-01-01T00:00:00.250Z`) as milliseconds since the first moment of 1970, UTC. Digits past
/// the millisecond are dropped. `None` when the text is not such a moment.
pub(crate) fn timestamp_millis(text: &str) -> Option<i64> {
    if let Some(at) = ["-infinity", "infinity"].iter().position(|t| *t == text) {
        return Some([i64::MIN, i64::MAX][at]);
    }
    let (year, month, day) = (
        digits(text, 0..4)?,
        digits(text, 5..7)?,
        digits(text, 8..10)?,
    );
    let (hour, minute, second) = (
        digits(text, 11..13)?,
        digits(text, 14..16)?,
        digits(text, 17..19)?,
    );
    let marks = text.as_bytes();
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let month_days = match month {
        2 => 28 + i64::from(leap),
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    };
    if [marks[4], marks[7], marks[13], marks[16]] != *b"--::"
        || !matches!(marks[10], b'T' | b't')
        || !(1..=12).contains(&month)
        || !(1..=month_days).contains(&day)
        || hour > 23
        || minute > 59
        || second > 59
    {
        return None;
    }

    let mut rest = &text[19..];
    let mut millis = 0;
    if let Some(fraction) = rest.strip_prefix('.') {
        let end = fraction
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(fraction.len());
        if end == 0 {
            return None;
        }
        millis = format!("{:0<3}", &fraction[..end.min(3)]).parse().ok()?;
        rest = &fraction[end..];
    }
    let offset_minutes = match rest.as_bytes() {
        b"Z" | b"z" => 0,
        [sign @ (b'+' | b'-'), _, _, b':', _, _] => {
            let minutes = digits(rest, 1..3)? * 60 + digits(rest, 4..6)?;
            if *sign == b'-' { -minutes } else { minutes }
        }
        _ => return None,
    };

    // Days since 1970 of a date in the Gregorian calendar, counting years from March so that
    // the leap day is the last day of its year.
    let (year, month) = if month > 2 {
        (year, month - 3)
    } else {
        (year - 1, month + 9)
    };
    let leap_days = year.div_euclid(4) - year.div_euclid(100) + year.div_euclid(400);
    let days = year * 365 + leap_days + (153 * month + 2) / 5 + day - 719_469;
    Some(((days * 24 + hour) * 60 + minute - offset_minutes) * 60_000 + second * 1_000 + millis)
}

/// The number written in these positions of the text, when every one of them is a digit.
fn digits(text: &str, positions: Range<usize>) -> Option<i64> {
    let part = text.get(positions)?;
    if part.bytes().all(|byte| byte.is_ascii_digit()) {
        part.parse().ok()
    } else {
        None
    }
}

/// Reads the text spelling of a vector, `[0.1, 0.2, 0.3]`: the one reader of it, for a value
/// written into a VECTOR column and for the vector of a search.
pub(crate) fn vector_from_text(text: &str) -> Option<Vec<f32>> {
    vector_numbers(text)?.collect()
}

/// The one vector-text reader, with no list allocated until its caller collects the numbers.
pub(crate) fn vector_numbers(text: &str) -> Option<impl Iterator<Item = Option<f32>> + Clone + '_> {
    let inside = text.trim().strip_prefix('[')?.strip_suffix(']')?;
    Some(inside.split(',').map(|number| number.trim().parse().ok()))
}

/// Brings a value to its column's type, or refuses it with `ColumnTypeMismatch`.
///
/// NULL fits every type here; whether the column takes it is the NOT NULL rule's business. The
/// only conversions are quoted text into a UUID, TIMESTAMP, JSON or VECTOR column and an INTEGER
/// into a REAL column. A vector of the column's length with a number that is not finite is
/// refused with `InvalidVectorValue`, however it was written: no search could measure it.
pub(crate) fn typed(table: &str, column: &ColumnDef, value: Value) -> Result<Value> {
    let converted = match (column.column_type, &value) {
        (_, Value::Null)
        | (ColumnType::Integer, Value::Int64(_))
        | (ColumnType::Real, Value::Float64(_))
        | (ColumnType::Text, Value::Text(_))
        | (ColumnType::Boolean, Value::Bool(_))
        | (ColumnType::Json, Value::Json(_))
        | (ColumnType::Uuid, Value::Uuid(_))
        | (ColumnType::Timestamp, Value::Timestamp(_))
        | (ColumnType::TxId, Value::TxId(_)) => return Ok(value),
        (ColumnType::Vector(length), Value::Vector(vector)) if vector.len() == length => {
            return finite(table, column, value);
        }
        (ColumnType::Real, Value::Int64(whole)) => Some(Value::Float64(*whole as f64)),
        (ColumnType::Uuid, Value::Text(text)) => Uuid::parse_str(text).ok().map(Value::Uuid),
        (ColumnType::Timestamp, Value::Text(text)) => timestamp_millis(text).map(Value::Timestamp),
        (ColumnType::Json, Value::Text(text)) => parse_json(text).map(Value::Json),
        (ColumnType::Vector(length), Value::Text(text)) => vector_from_text(text)
            .filter(|vector| vector.len() == length)
            .map(Value::Vector),
        _ => None,
    };
    let converted = converted.ok_or_else(|| Error::ColumnTypeMismatch {
        table: table.to_owned(),
        column: column.name.clone(),
        expected: column.column_type.to_string(),
        actual: kind(&value),
    })?;
    finite(table, column, converted)
}

/// The value itself, unless it is a vector that holds a number that is not finite.
fn finite(table: &str, column: &ColumnDef, value: Value) -> Result<Value> {
    if let Value::Vector(vector) = &value
        && let Some(position) = vector.iter().position(|number| !number.is_finite())
    {
        return Err(Error::InvalidVectorValue {
            index: VectorIndexRef {
                table: table.to_owned(),
                column: column.name.clone(),
            },
            position,
        });
    }
    Ok(value)
}

/// What a refusal calls the value it was given. A vector says how long it is, since its length
/// is what a VECTOR column refuses it for.
fn kind(value: &Value) -> String {
    match value {
        Value::Null => "Null",
        Value::Bool(_) => "Bool",
        Value::Int64(_) => "Int64",
        Value::Float64(_) => "Float64",
        Value::Text(_) => "Text",
        Value::Uuid(_) => "Uuid",
        Value::Timestamp(_) => "Timestamp",
        Value::Json(_) => "Json",
        Value::Vector(vector) => return format!("Vector({})", vector.len()),
        Value::TxId(_) => "TxId",
    }
    .to_owned()
}

/// The declared type of a column, with the names SQL gives it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnType {
    /// `INTEGER` or `INT`.
    Integer,
    /// `REAL` or `FLOAT`.
    Real,
    /// `TEXT`.
    Text,
    /// `BOOLEAN` or `BOOL`.
    Boolean,
    /// `JSON`.
    Json,
    /// `UUID`.
    Uuid,
    /// `VECTOR(n)`, with its dimension `n`.
    Vector(usize),
    /// `TIMESTAMP`.
    Timestamp,
    /// `TXID`: the number of a transaction, as [`TxId`].
    TxId,
}

/// The type as SQL names it.
impl fmt::Display for ColumnType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            ColumnType::Integer => "INTEGER",
            ColumnType::Real => "REAL",
            ColumnType::Text => "TEXT",
            ColumnType::Boolean => "BOOLEAN",
            ColumnType::Json => "JSON",
            ColumnType::Uuid => "UUID",
            ColumnType::Vector(size) => return write!(f, "VECTOR({size})"),
            ColumnType::Timestamp => "TIMESTAMP",
            ColumnType::TxId => "TXID",
        })
    }
}

/// A VECTOR column as a refusal names it: its table, then its own name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VectorIndexRef {
    pub table: String,
    pub column: String,
}

impl fmt::Display for VectorIndexRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.table, self.column)
    }
}

/// Why a `PARTITION_KEY` or `MAX_PARTITIONS` clause was refused. None of these carries a value
/// a statement bound, so printing one never echoes data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum VectorPartitionDeclarationIssue {
    /// A column of the key is not a column of the table.
    UnknownPartitionKeyColumn,
    /// A column of the key may hold NULL.
    NullablePartitionKeyColumn,
    /// A column of the key is REAL, JSON or VECTOR.
    UnsupportedPartitionKeyColumnType,
    /// The key names a column twice.
    DuplicatePartitionKeyColumn,
    /// The key names the VECTOR column it belongs to.
    VectorColumnInPartitionKey,
    /// `MAX_PARTITIONS` was written on a column with no `PARTITION_KEY`.
    MaxPartitionsWithoutPartitionKey,
    /// `MAX_PARTITIONS` is zero or negative.
    MaxPartitionsNotPositive,
    /// `MAX_PARTITIONS` is larger than the engine keeps.
    MaxPartitionsOutOfRange,
}

impl fmt::Display for VectorPartitionDeclarationIssue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::UnknownPartitionKeyColumn => {
                "PARTITION_KEY references a column that does not exist in the same table"
            }
            Self::NullablePartitionKeyColumn => "every PARTITION_KEY column must be NOT NULL",
            Self::UnsupportedPartitionKeyColumnType => {
                "PARTITION_KEY columns must use UUID, TEXT, INTEGER, BOOLEAN or TIMESTAMP"
            }
            Self::DuplicatePartitionKeyColumn => "a PARTITION_KEY column may appear only once",
            Self::VectorColumnInPartitionKey => {
                "PARTITION_KEY may not contain the vector column itself"
            }
            Self::MaxPartitionsWithoutPartitionKey => "MAX_PARTITIONS requires PARTITION_KEY",
            Self::MaxPartitionsNotPositive => "MAX_PARTITIONS must be a positive integer",
            Self::MaxPartitionsOutOfRange => {
                "MAX_PARTITIONS is outside the persisted numeric range"
            }
        })
    }
}

/// Why a VECTOR column's declaration was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum VectorPolicyDeclarationIssue {
    /// `VECTOR(0)`.
    DimensionsNotPositive,
    /// `WITH (...)` gives this member a value it does not take.
    InvalidMember { member: &'static str },
    /// `INDEXING_THRESHOLD` is zero or negative.
    IndexingThresholdNotPositive,
    /// `INDEXING_THRESHOLD` is larger than the engine keeps.
    IndexingThresholdOutOfRange,
    /// `PROBES` is not a whole number of 1 or more.
    ProbesNotPositive,
    /// A percentage of `COMPACTION` is not a whole number from 1 to 100.
    CompactionPercentOutOfRange,
}

impl fmt::Display for VectorPolicyDeclarationIssue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DimensionsNotPositive => f.write_str("vector dimensions must be at least 1"),
            Self::InvalidMember { member } => {
                write!(f, "{member} has an invalid vector policy value")
            }
            Self::IndexingThresholdNotPositive => {
                f.write_str("INDEXING_THRESHOLD must be a positive integer")
            }
            Self::IndexingThresholdOutOfRange => {
                f.write_str("INDEXING_THRESHOLD is outside the persisted numeric range")
            }
            Self::ProbesNotPositive => {
                f.write_str("PROBES takes a whole number of 1 or more, or DEFAULT")
            }
            Self::CompactionPercentOutOfRange => {
                f.write_str("vector compaction percentages must be integers from 1 through 100")
            }
        }
    }
}

/// How a similarity search is answered: what `SEARCH_MODE` declares for a column and what
/// `USE VECTOR` asks for in one statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum VectorSearchMode {
    /// The engine chooses: through the index from the column's `INDEXING_THRESHOLD` vectors on,
    /// wherever the index is usable, and exactly otherwise. The answer is never short.
    #[default]
    Auto,
    /// Every allowed vector is compared: the true nearest rows.
    Exact,
    /// Only through the index; refused when the index cannot answer the statement now.
    Indexed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SortDirection {
    #[default]
    Asc,
    Desc,
}

/// What a column takes when a row is written without a value for it.
#[derive(Debug, Clone, PartialEq)]
pub enum ColumnDefault {
    /// A fixed value. `schema` builds it when the table is declared and when it is loaded, and
    /// prints it back; `write` clones it into the row.
    Literal(Value),
    /// `DEFAULT NOW()`: `write` takes the clock's milliseconds when the row is written.
    Now,
}

/// The stored kind byte and SQL vocabulary for each schema namespace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub(crate) enum Kind {
    Table = 1,
    Trigger = 2,
    EventType = 3,
    Sink = 4,
    Route = 5,
    Schedule = 6,
    /// 7 is an index's code in the event log, and an index has no catalog kind.
    Function = 8,
}
impl Kind {
    /// A decoded name can contain any character; a leading kind byte keeps namespaces disjoint.
    pub(crate) fn key(self, name: &str) -> String {
        format!("{}{name}", char::from(self as u8))
    }

    pub(crate) fn words(self) -> (&'static str, &'static str, &'static str) {
        match self {
            Self::Table => ("table", "CREATE TABLE", "DROP TABLE"),
            Self::Trigger => ("trigger", "CREATE TRIGGER", "DROP TRIGGER"),
            Self::EventType => ("event type", "CREATE EVENT TYPE", "DROP EVENT TYPE"),
            Self::Sink => ("sink", "CREATE SINK", "DROP SINK"),
            Self::Route => ("route", "CREATE ROUTE", "DROP ROUTE"),
            Self::Schedule => ("schedule", "CREATE SCHEDULE", "DROP SCHEDULE"),
            Self::Function => ("function", "CREATE FUNCTION", "DROP FUNCTION"),
        }
    }
}

/// Triggers match a statement's operation. Routes match the net change to a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum RowOperation {
    /// A new row appeared.
    Insert,
    /// A row changed.
    Update,
    /// A row was removed.
    Delete,
}
impl RowOperation {
    /// The event type saved for this net change to a row.
    pub(crate) const fn saved_event_type(self) -> event::EventType {
        match self {
            Self::Insert => event::EventType::RowInsert,
            Self::Update => event::EventType::RowUpdate,
            Self::Delete => event::EventType::RowDelete,
        }
    }

    /// The operation recorded by a row event. Other events have no row operation.
    pub(crate) const fn from_event_type(kind: event::EventType) -> Option<Self> {
        match kind {
            event::EventType::RowInsert => Some(Self::Insert),
            event::EventType::RowUpdate => Some(Self::Update),
            event::EventType::RowDelete => Some(Self::Delete),
            _ => None,
        }
    }

    /// The SQL word for this operation, as `SHOW` reports and status JSON spell it.
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Insert => "INSERT",
            Self::Update => "UPDATE",
            Self::Delete => "DELETE",
        }
    }
}

/// The row a Rust trigger receives before final validation. Writes through
/// the supplied InSave share the transaction. Defer external work until commit.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct TriggerContext {
    /// The registration selected for this row.
    pub trigger_name: String,
    /// The table whose statement fired the trigger.
    pub table: String,
    /// The row operation that fired this trigger, even if later undone.
    pub operation: RowOperation,
    /// The transaction attempting this change.
    pub tx: TxId,
    /// One for the original write, one more for each nested firing.
    pub depth: u32,
    /// Values in column-name order. DELETE supplies the row just before removal,
    /// including edits already staged in this transaction.
    pub values: std::collections::BTreeMap<String, Value>,
}

/// Which changes routes can select under an event type's name.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "source", rename_all = "snake_case")]
#[non_exhaustive]
pub enum EventSource {
    /// A committed row change.
    #[non_exhaustive]
    Row {
        /// The table that owns the row.
        table: String,
        /// The change the commit left for that key.
        operation: RowOperation,
    },
    /// A row was permanently erased from the table.
    #[non_exhaustive]
    Purge {
        /// The table that owned the row.
        table: String,
    },
    /// A tick of the named schedule.
    #[non_exhaustive]
    Schedule {
        /// The event schedule whose ticks this declaration selects.
        schedule: String,
    },
}

impl EventSource {
    /// The schedule a tick source names.
    pub(crate) fn schedule(&self) -> Option<&str> {
        match self {
            Self::Schedule { schedule } => Some(schedule),
            Self::Row { .. } | Self::Purge { .. } => None,
        }
    }
}

/// How a sink handles each delivery. A sink is handed saved events after their commit, by a
/// delivery pass, so it has a type of its own, separate from [`TriggerType`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SinkType {
    /// Call the Rust closure the host connected to this sink.
    Callback,
    /// Run the named SQL function in its own transaction.
    Function {
        /// The declared function used for new and waiting deliveries.
        name: String,
    },
}
impl SinkType {
    /// Returns `callback` or `function` for SHOW SINKS and Rust status.
    pub(crate) const fn as_str(&self) -> &'static str {
        match self {
            Self::Callback => "callback",
            Self::Function { .. } => "function",
        }
    }

    /// The SQL function the sink runs; `None` for a callback sink.
    pub(crate) fn function(&self) -> Option<&str> {
        match self {
            Self::Function { name } => Some(name),
            Self::Callback => None,
        }
    }
}

/// What a trigger runs for each row that fires it. A trigger runs inside the commit, before it
/// is saved, so it has a type of its own, separate from [`SinkType`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum TriggerType {
    /// The callback, Rust code, the program gave for this trigger's name when it opened the
    /// store: SQL `TYPE callback`.
    Callback,
    /// The SQL function of this name, declared with `CREATE FUNCTION`.
    Function {
        /// The declared function run for each matching key.
        name: String,
    },
}

impl TriggerType {
    /// The SQL function the trigger runs; `None` for a callback.
    pub(crate) fn function(&self) -> Option<&str> {
        match self {
            Self::Function { name } => Some(name),
            Self::Callback => None,
        }
    }
}

/// A named rule run once for each matching key before commit.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct TriggerDecl {
    /// Identifies the trigger and its Rust registration when it uses host code.
    pub name: String,
    /// The table whose statements can fire this rule.
    pub table: String,
    /// The statement operation this trigger listens for.
    pub operation: RowOperation,
    /// Whether the declaration includes changes from sync.
    pub including_sync: bool,
    /// The Rust code or SQL function to run for each matching key.
    pub trigger_type: TriggerType,
}

/// A name a route can use to select changes.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct EventTypeDecl {
    /// Identifies this event type in routes and in saved deliveries.
    pub name: String,
    /// The changes this name selects.
    pub source: EventSource,
    /// Columns carried even when the default event payload would leave them in the row.
    pub include_columns: Vec<String>,
}

/// A named destination whose place in the log survives a restart.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SinkDecl {
    /// The name used by routes and SHOW SINKS.
    pub name: String,
    /// Whether this sink calls Rust code or runs a SQL function after commit.
    pub sink_type: SinkType,
    /// The most event bytes this sink may be owed. An unset limit holds no events past retention.
    pub max_waiting_bytes: Option<u64>,
    /// What to do when a commit would take the sink past its limit.
    pub overflow_policy: SinkOverflowPolicy,
    /// End a delivery at this many failed attempts. An unset limit allows retries indefinitely.
    pub max_attempts: Option<std::num::NonZeroU32>,
}

impl SinkDecl {
    /// Whether the sink keeps the events it is still owed once the log is past its retention
    /// limits: any sink that declares a backlog limit does.
    #[must_use]
    pub(crate) fn holds_events_past_retention(&self) -> bool {
        self.max_waiting_bytes.is_some()
    }

    /// Whether the sink keeps the events it is still owed when a write at the disk limit needs
    /// room: only a sink with a backlog limit that refuses writes past it does.
    #[must_use]
    pub(crate) fn holds_events_for_room(&self) -> bool {
        self.holds_events_past_retention()
            && self.overflow_policy == SinkOverflowPolicy::RefuseWrites
    }
}

/// What a commit does when a sink would be owed more than its declared byte limit.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SinkOverflowPolicy {
    /// End the oldest deliveries until the sink is within its limit.
    #[default]
    DropOldest,
    /// Refuse writes that would add to the backlog over its limit, except for purge events.
    RefuseWrites,
}

/// A schedule that emits a tick or runs Rust code registered with
/// [`crate::DatabaseOpenOptions::schedule`] under the name inside TX(...).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ScheduleDecl {
    /// Identifies the stored next due time.
    pub(crate) name: String,
    /// Positive milliseconds between ticks, in whole seconds for an event.
    pub(crate) every_ms: u64,
    /// The work due at each tick.
    pub(crate) kind: ScheduleKind,
}

/// What the scheduler does when this schedule is due.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ScheduleKind {
    /// Save one `schedule.due` event and advance past elapsed ticks.
    SaveTick,
    /// Run the registered Rust callback inside the scheduler's transaction.
    Callback {
        /// The registration name in TX(...), independent of the schedule name.
        name: String,
        /// How to handle ticks missed while the callback could not run.
        missed_tick_policy: MissedTickPolicy,
        /// Seconds of catch-up history to include. None includes only the current instant.
        catch_up_within_seconds: Option<u32>,
    },
}

/// Whether a writer can run a schedule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ScheduleState {
    /// The writer can save ticks or run the registered Rust-callback schedule.
    Running,
    /// This writer was opened without code; Rust-callback ticks stay due until a writer opens with code.
    WaitingForCode,
    /// No live writer was available to report this schedule's state.
    Unknown,
}
impl ScheduleState {
    /// The word status JSON uses for this state.
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::WaitingForCode => "waiting_for_code",
            Self::Unknown => "unknown",
        }
    }
}

/// Where status comes from. A live writer supplies its delivery counters
/// and whether it opened without host code.
#[derive(Clone, Copy, Default)]
pub(crate) enum StatusMode {
    /// Only committed information is available.
    #[default]
    Offline,
    /// A running writer supplies connection and delivery counters.
    Live {
        /// The writer opened without code, so TX callbacks wait.
        opened_without_code: bool,
    },
}

impl StatusMode {
    /// Reports whether this source can run the schedule.
    pub(crate) fn schedule_state(self, kind: &ScheduleKind) -> ScheduleState {
        match (self, kind) {
            (Self::Offline, _) => ScheduleState::Unknown,
            (
                Self::Live {
                    opened_without_code: true,
                },
                ScheduleKind::Callback { .. },
            ) => ScheduleState::WaitingForCode,
            (Self::Live { .. }, _) => ScheduleState::Running,
        }
    }
}
/// How a VECTOR column keeps its vectors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Quantization {
    /// Every number as it was written, in 32 bits.
    #[default]
    F32,
    /// One scale and one byte a number: a write keeps the nearest such vector.
    Sq8,
}

/// What a schedule does with ticks missed while it could not run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MissedTickPolicy {
    SkipAndAudit,
    CatchUp,
    FailLoud,
}

/// One definition: SQL text of declarations (tables, indexes, functions, triggers, event
/// types, sinks, routes and schedules) applied when the store is opened for writing, with the
/// name a refusal shows, such as the file's name `camera.sql` that the shell gives. Name and
/// text are shared through `Arc<str>`, so cloning the open options does not copy the text.
#[derive(Debug, Clone)]
pub(crate) struct Definition {
    pub(crate) name: std::sync::Arc<str>,
    pub(crate) text: std::sync::Arc<str>,
}

/// Public descriptions, also used by the schema record codec.
macro_rules! declarations {
    ($($name:ident { $($field:ident: $kind:ty),* })*) => {$(
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub struct $name { $(pub $field: $kind,)* }
    )*};
}
declarations! {
    RouteWhereIn { column: String, values: Vec<String> }
    RouteDecl { name: String, event_type: String, sink: String, where_in: Option<RouteWhereIn> }
    FunctionDecl { name: String, text: String }
    VectorOptions { column: String, partition_key_columns: Vec<String>, max_partitions: Option<u32>, search_mode: Option<VectorSearchMode>, quantization: Quantization }
}
/// The committed event declarations, each list in name order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeclaredEvents {
    pub triggers: Vec<TriggerDecl>,
    pub event_types: Vec<EventTypeDecl>,
    pub sinks: Vec<SinkDecl>,
    pub routes: Vec<RouteDecl>,
}
/// One column of a table as it was declared.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ColumnDef {
    pub name: String,
    pub column_type: ColumnType,
    pub nullable: bool,
    pub primary_key: bool,
    pub unique: bool,
    pub default: Option<ColumnDefault>,
}

/// One declared index: its name and its columns in order.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct IndexDecl {
    pub name: String,
    pub columns: Vec<(String, SortDirection)>,
    /// The keys of `(column -> 'key' -> ...)` when the index is over a path into its one JSON
    /// column; empty for an index over columns.
    pub json_path: Vec<String>,
}

/// A table's columns, indexes and declared options. `Database::declaration` also returns
/// references without propagation, a VECTOR column's INDEXING_THRESHOLD and COMPACTION, rank
/// policies, Context and ACL rules.
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct TableMeta {
    pub columns: Vec<ColumnDef>,
    pub unique_constraints: Vec<Vec<String>>,
    pub indexes: Vec<IndexDecl>,
    /// The table was declared `IMMUTABLE`.
    pub immutable: bool,
    /// Each of these is `None`, or empty, when the table's declaration does not write it.
    pub state_machine: Option<StateMachine>,
    /// The columns declared `IMMUTABLE`.
    pub immutable_columns: Vec<String>,
    /// The columns declared `NOT IN EVENTS`.
    pub event_excluded_columns: Vec<String>,
    /// The column declared `EXPIRES`.
    pub expires_column: Option<String>,
    /// The edge types of `DAG(...)`.
    pub dag: Vec<String>,
    pub retain: Option<Retain>,
    pub history: Option<History>,
    pub sync: Option<SyncDirection>,
    pub conflict: Option<ConflictPolicy>,
    pub kept_counts: Option<KeptCounts>,
    /// Sorted, distinct members named by DELIVERY MANIFEST OVER.
    pub delivery_manifest: Vec<String>,
    pub edge_discard: Option<EdgeDiscard>,
    pub propagation_rules: Vec<(Vec<String>, Reference)>,
    pub vectors: Vec<VectorOptions>,
    pub scope_label: Option<(String, ScopeLabels)>,
    pub propagate_edges: Vec<EdgePropagation>,
    pub exclude_vector_states: Vec<String>,
}

/// `STATE MACHINE (column: state -> [next, ...], ...)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateMachine {
    pub column: String,
    pub transitions: Vec<(String, Vec<String>)>,
}

/// `RETAIN count unit [SYNC SAFE]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Retain {
    pub count: u64,
    pub unit: RetainUnit,
    pub sync_safe: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetainUnit {
    Seconds,
    Minutes,
    Hours,
    Days,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum History {
    All,
    CurrentOnly,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncDirection {
    Off,
    PushOnly,
    PullOnly,
    TwoWay,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConflictPolicy {
    KeepFirst,
    KeepLatest,
}

/// `MAINTAIN COUNT NONE`, `ALL PREFIXES`, or the column lists written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeptCounts {
    None,
    AllPrefixes,
    Lists(Vec<Vec<(String, SortDirection)>>),
}

/// The Context a row belongs to, as its `CONTEXT_ID` column holds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ContextId(pub Uuid);

impl ContextId {
    /// The Context with this id.
    pub fn new(uuid: Uuid) -> ContextId {
        ContextId(uuid)
    }
}

/// One label of a table's `SCOPE_LABEL` column.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ScopeLabel(pub String);

impl ScopeLabel {
    /// The label with this name.
    pub fn new(label: impl Into<String>) -> ScopeLabel {
        ScopeLabel(label.into())
    }
}

/// The saved change selected for a host callback.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[non_exhaustive]
pub enum SinkPayload {
    /// Carried values of a changed row. A visibility change can be delivered as an insert or delete.
    #[non_exhaustive]
    Row {
        /// The table name saved with the event.
        table: String,
        /// The net change as seen by the sink. A delete carries values from before the
        /// transaction. An update that hides the row delivers a delete with only its key.
        operation: RowOperation,
        /// Saved values in column-name order, including explicit NULLs.
        values: std::collections::BTreeMap<String, Value>,
        /// Names of columns omitted from the saved event.
        omitted_columns: Vec<String>,
    },
    /// A notice carrying the identity of an erased row.
    #[non_exhaustive]
    Purge {
        /// The table name saved with the event.
        table: String,
        /// The primary-key values of the erased row.
        key: std::collections::BTreeMap<String, Value>,
    },
    /// A tick that committed before this call.
    #[non_exhaustive]
    ScheduleDue {
        /// The name of the schedule that emitted this tick.
        schedule: String,
    },
}

/// One committed delivery. A retry repeats the same event ID and route for this sink.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[non_exhaustive]
pub struct SinkEvent {
    /// The event shared by all its destinations.
    pub event_id: event::EventId,
    /// The saved commit time in milliseconds since 1970.
    pub committed_at_ms: i64,
    /// The saved commit's triggering event, if any.
    pub cause: Option<event::CommitCause>,
    /// The saved route. Two routes to one sink mean two deliveries.
    pub route: String,
    /// The declared event type that matched when the event was saved.
    pub event_type: String,
    /// The data available to this receiver.
    pub payload: SinkPayload,
}
/// The host's acknowledgement of an external action.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum SinkError {
    Transient(String),
    /// The delivery may have acted; it is tried again under the same `event_id` and `route`.
    OutcomeUncertain(String),
    Permanent(String),
}

/// `REFERENCES table (column, ...)`, with its `ON STATE` rule when one was written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reference {
    pub follows_parent_purge: bool,
    pub table: String,
    pub columns: Vec<String>,
    pub on_state: Option<Propagation>,
}

/// `ON STATE on_state PROPAGATE SET set [MAX DEPTH n] [ABORT ON FAILURE]`, and the same four
/// things of a `PROPAGATE ON EDGE`. A state keeps the letters it was written in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Propagation {
    pub on_state: String,
    pub set: String,
    pub max_depth: Option<u32>,
    pub abort_on_failure: bool,
}

/// `PROPAGATE ON EDGE edge_type direction STATE ... SET ...`. The edge type keeps the letters
/// it was written in; the direction is INCOMING, OUTGOING or BOTH, in capitals.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgePropagation {
    pub edge_type: String,
    pub direction: String,
    pub rule: Propagation,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EdgeDiscard {
    Never,
    AfterOutcome,
    Always,
}

/// `SCOPE_LABEL (...)` stores its single write-only list in `read`, with `write = None`;
/// it hides no rows on reads. `SCOPE_LABEL_READ (...) WRITE (...)` stores separate read
/// and write allowlists in the corresponding fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeLabels {
    pub read: Vec<String>,
    pub write: Option<Vec<String>>,
}

/// The refusal of a statement, a clause or a form that a later version of the library reads,
/// by its name.
pub(crate) fn not_supported(what: &str) -> Error {
    Error::PlanError(format!(
        "{what} is not supported in this version of the library"
    ))
}

/// The refusal of a form of the earlier engine that no version of the library reads, by its
/// name, with what to write in its place.
pub(crate) fn not_carried(what: &str, instead: &str) -> Error {
    Error::PlanError(format!("{what} is not part of this library: {instead}"))
}

/// Who drives a store's maintenance cycles.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Maintenance {
    /// The engine runs one worker for the lifetime of the writing handles.
    /// It polls at persisted `MAINTENANCE_POLL_INTERVAL` (60,000 ms by default)
    /// and wakes for due vector builds. Timer/caller cycles also seal partial tails;
    /// a vector wake does not. Read-only sessions start no worker; close joins it
    /// without requesting a final cycle. Due rows remain readable until expiry runs.
    #[default]
    Engine,
    /// The host calls [`crate::Database::run_maintenance_cycle`].
    Caller,
}

/// Content key/value bytes of one table, excluding physical page overhead.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ContentSize {
    pub table: String,
    pub rows: u64,
    pub large_values: u64,
    pub indexes: u64,
    pub vectors: u64,
    pub blocks: u64,
    pub versions: u64,
}

/// A successful whole-store check, with tables in name order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VerifyReport {
    pub tables: Vec<ContentSize>,
}

/// What one cycle of maintenance did, as [`crate::Database::run_maintenance_cycle`] returns it.
/// A field is `None` when the cycle did not measure it, never a zero or a completion signal.
#[derive(Debug, Clone, PartialEq, Default, serde::Serialize)]
#[non_exhaustive]
pub struct MaintenanceReport {
    /// Whether maintenance work remains, including reader-blocked compaction. `None` is
    /// not measured; yield when `compaction_waiting_on` names a reader. Memory-stalled work waits.
    pub work_remaining: Option<bool>,
    /// What the cycle did for vector search.
    pub vector: VectorMaintenanceReport,
    /// Events delivered in this cycle.
    pub delivered: Option<u64>,
    /// Rows removed by expiry.
    pub expired_rows: Option<u64>,
    /// Versions removed that their table no longer keeps or whose row was removed.
    pub versions_removed: Option<u64>,
    /// Records removed in the cycle's batches: rows with their entries, versions, index entries,
    /// vector records and slices of large values, at most 1,024 a batch beside one row's own.
    pub removed_records: Option<u64>,
    /// Whether an owed range still holds records after the cycle's last batch.
    pub owed: Option<bool>,
    /// Whether a batch moved an owed range on, if only past newer versions to its stored place.
    pub removal_advanced: Option<bool>,
    /// True when the removal loop or the tidy-up was refused memory in this cycle.
    pub memory_refused: Option<bool>,
    /// True when the cycle's tidy-up step was refused room; the pass keeps its last place.
    pub compaction_disk_refused: Option<bool>,
    /// Pages moved by the cycle's tidy-up step: at most the allowance of 256 pages read and
    /// written, except that a step's first movable block moves whatever its size.
    pub compacted_pages: Option<u64>,
    /// Pages the tidy-up step read to find what to move.
    pub compaction_pages_read: Option<u64>,
    /// Pages the tidy-up step wrote: the copies and the pages above them.
    pub compaction_pages_written: Option<u64>,
    /// Bytes the data file lost from the start of the cycle (or `compact_now`) to its end; 0
    /// when it did not shrink.
    pub reclaimed_bytes: Option<u64>,
    /// Whether the tidy-up moved pages or its place, or was refused with a smaller move owed.
    pub compaction_advanced: Option<bool>,
    /// Work deferred to a later cycle.
    pub deferred: Option<u64>,
    /// `Readers` when a reader still holds moved pages.
    pub compaction_waiting_on: Option<WaitingOn>,
    /// Free pages over all pages, measured before a compaction step ran; `None` when none ran.
    pub compaction_free_ratio: Option<f64>,
    /// Bytes of pages in use holding no content, as a share; the shell fills it once per report.
    pub page_slack_ratio: Option<f64>,
    /// Old pages still to classify after a kill; zero when known.
    pub recovery_pages_remaining: Option<u64>,
    /// Whether the rebuild of the free-page record took a step in this cycle.
    pub recovery_advanced: Option<bool>,
    /// Why the cycle ended early, beside the counts of what it committed before; `None` after
    /// a cycle that finished. A failure before any cycle ran leaves every count `None`.
    pub failure: Option<String>,
}

/// Why page reclamation waits; no reason is reported until a cycle observes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub enum WaitingOn {
    /// A reader still holds the pages moved.
    Readers,
}

/// The part of a [`MaintenanceReport`] about vector search.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize)]
#[non_exhaustive]
pub struct VectorMaintenanceReport {
    /// How many vectors this cycle moved from pending lists into blocks, added to how many
    /// it packed into the blocks of an IVF being built.
    pub maintenance_vectors_done: Option<u64>,
    /// How many vectors still wait after this cycle, over every column of the store: those on
    /// a pending list, those a build under way has not packed, and those of partitions whose
    /// IVF is due and not begun. Those of a stalled build are not counted: no further
    /// cycle packs them until it has the memory.
    pub maintenance_vectors_remaining: Option<u64>,
    /// How many partitions have an IVF due or being built after this cycle.
    pub remaining_partitions: Option<u64>,
    /// How many of those had their last step refused for want of memory. A further cycle does
    /// nothing for them until the memory limit is raised or memory is let go, and with no
    /// limit declared there are none. These counts describe vector work only; use
    /// [`MaintenanceReport::work_remaining`] to decide whether to run another cycle.
    /// `None` means not measured, never completed.
    pub stalled_partitions: Option<u64>,
}
