//! schema: table declarations: checking them, storing them, printing them back.
//!
//! It never changes a row.
//!
//! A table's declaration is kept as one schema record under the table's name: its number, its
//! columns and rules as they were declared, its indexes with their numbers, and each VECTOR
//! column's number and clauses.
//!
//! A table's indexes come in one order: the index behind the primary key (`__pk_<column>`),
//! the index behind each UNIQUE column in column order (`__unique_<column>`; the key column has
//! its key's index and no other), the index behind each UNIQUE rule of the table in declared
//! order (`__unique_<column>_<column>...`), the index that serves the child side of each
//! reference no earlier index leads with (`__fk_<column>...`), the two indexes of a table of
//! edges (`__graph_edge_...`), then the indexes of CREATE INDEX in the order they were made.
//!
//! A function is kept with its statement planned once. A function that a trigger runs is always
//! there: a trigger is refused without it, and it cannot be dropped while a trigger runs it.

mod alter;
mod check;
mod define;
mod dependencies;
mod function;
mod record;
pub(crate) mod render;
mod rules;
#[cfg(test)]
mod tests;

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Included};
use std::sync::Arc;

pub(crate) use self::alter::{Declared, named};
pub(crate) use self::define::{
    Precedence, Step, declare, declared_object, precedence, stage_index_metadata, standing, step,
    subject,
};
pub(crate) use self::dependencies::{
    check_declared, check_dependencies, check_statement_dependencies,
};
pub(crate) use self::function::{Function, RowRead, param_name};
pub(crate) use self::rules::{Reference, Rules};
use crate::memory::{self, Lease, Owned, Quota};
use crate::sql::ast::{NamedDeclaration, OnConflict};
use crate::sql::plan::{CreateTablePlan, InsertPlan};
use crate::sql::{self, Expr, Plan};
use crate::store::{
    Cell, ChangeSet, Entry, EntryShape, IndexId, OWED, Read, Record, Row, SCHEDULE, TableId,
    VectorId, View,
};
pub(crate) use crate::types::Quantization;
use crate::types::{
    ColumnType, Damage, Error, IndexDecl, Kind, Result, ScheduleKind, SortDirection, TableMeta,
    Value, VectorIndexRef, VectorSearchMode,
};
use crate::types::{excerpt, listed};

pub(crate) const SCHEMA: u64 = 64;
const _: () = assert!(
    size_of::<Table>() <= 64 * 83
        && size_of::<TableMeta>() <= 64 * 23
        && size_of::<crate::types::ColumnDef>() <= 64 * 13
        && size_of::<IndexDecl>() <= 64 * 12
        && size_of::<Reference>() <= 64 * 17
        && size_of::<rules::Count>() <= 64 * 12
        && size_of::<VectorColumn>() <= 64 * 17
        && size_of::<rules::RankPolicy>() <= 64 * 24
        && size_of::<crate::types::StateMachine>() <= 64 * 8
        && size_of::<crate::types::RouteDecl>() <= 64 * 13
);

/// What the name of an index the engine makes for itself begins with. An index of CREATE INDEX
/// may not take one of these.
const RESERVED_PREFIXES: [&str; 5] = ["__pk_", "__unique_", "__fk_", "__graph_", "__retain_"];

/// What [`Table::insert`] gives.
pub(crate) type Inserted<'p> = (Vec<usize>, Option<OnConflict<usize, &'p Expr>>);

type IndexShape = (EntryShape, Vec<(usize, SortDirection)>);

/// One declared table as the other parts use it. The rules a host reads are in `meta`; what
/// `schema` works out from the declaration beyond them is in `rules`.
#[derive(Clone)]
pub(crate) struct Table {
    pub id: TableId,
    pub(crate) stored: u32,
    pub(crate) heap: u64,
    pub name: String,
    pub meta: TableMeta,
    /// Ordinary index ids in metadata order, followed by the retained table's write-time id.
    pub index_ids: Vec<IndexId>,
    /// One entry per VECTOR column, in column order.
    pub vectors: Vec<VectorColumn>,
    /// The primary key's columns in declared order; empty for a table that declares no key.
    pub key: Vec<usize>,
    /// The key was written as an element of the table, `PRIMARY KEY (...)`, not on its column.
    pub key_is_element: bool,
    /// For each column, what a row with no cell for it reads as.
    pub missing: Vec<Value>,
    pub rules: Rules,
    /// How the entries of each index are made, in the order of `meta.indexes`.
    shapes: Arc<[IndexShape]>,
}

/// How many partitions a VECTOR column with a PARTITION_KEY may have when its declaration
/// names no MAX_PARTITIONS.
const DEFAULT_MAX_PARTITIONS: u32 = 256;

/// What a table keeps about one of its VECTOR columns: its number in the store and the clauses
/// it was declared with. The column's dimension is in its type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct VectorColumn {
    pub id: VectorId,
    /// The column's name.
    pub column: String,
    /// The columns of PARTITION_KEY, in declared order; empty when none was declared.
    pub partition_key: Vec<String>,
    /// MAX_PARTITIONS as declared; `None` when the declaration names none.
    pub max_partitions: Option<u32>,
    /// SEARCH_MODE as declared; `None` when the declaration names none.
    pub search_mode: Option<VectorSearchMode>,
    /// INDEXING_THRESHOLD as declared; `None` when the declaration names none.
    pub indexing_threshold: Option<u64>,
    /// PROBES as declared: how many groups a search scans; `None` lets it measure.
    pub probes: Option<u32>,
    /// COMPACTION as declared; `None` when the declaration names none.
    pub compaction: Option<Compaction>,
    /// How the column keeps a vector: what `WITH (quantization = ...)` declared.
    pub quantization: Quantization,
}

/// What `COMPACTION` declares: when the vectors written since a partition was grouped, and
/// the slots its rows have left behind, call for IVF it again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Compaction {
    /// `COMPACTION NONE`: never for those reasons.
    None,
    /// `COMPACTION (CHANGE_PERCENT = n, TOMBSTONE_PERCENT = n)`; a member that was not
    /// written is `None` and takes its default.
    Percent {
        change: Option<u8>,
        tombstone: Option<u8>,
    },
}

/// INDEXING_THRESHOLD of a column that declares none: a comparison of every vector of this many
/// takes about a hundredth of a second on one core, and past it the IVFs are worth using.
const DEFAULT_INDEXING_THRESHOLD: u64 = 100_000;
/// A partition is given its first IVF when it holds this share of INDEXING_THRESHOLD: one in
/// a hundred, so that the IVFs of a store spread over many partitions are in place before
/// AUTO begins to use them.
const GROUPED_SHARE: u64 = 100;
/// CHANGE_PERCENT and TOMBSTONE_PERCENT of a column that declares none.
const DEFAULT_COMPACTION: (u8, u8) = (20, 10);

impl VectorColumn {
    /// The most partitions the column may have: what was declared, 256 when a PARTITION_KEY
    /// was declared with no MAX_PARTITIONS, and `None` for a column with no PARTITION_KEY,
    /// which has its one partition and no limit to meet.
    pub(crate) fn effective_max_partitions(&self) -> Option<u32> {
        let partitioned = !self.partition_key.is_empty();
        partitioned.then(|| self.max_partitions.unwrap_or(DEFAULT_MAX_PARTITIONS))
    }

    /// The mode a search of the column runs in when its statement has no USE VECTOR.
    pub(crate) fn effective_search_mode(&self) -> VectorSearchMode {
        self.search_mode.unwrap_or_default()
    }

    /// INDEXING_THRESHOLD in force: what was declared, else 100,000. The count of vectors in the
    /// selected partitions together from which AUTO uses their IVFs.
    pub(crate) fn effective_indexing_threshold(&self) -> u64 {
        self.indexing_threshold
            .unwrap_or(DEFAULT_INDEXING_THRESHOLD)
    }

    /// How many slots a partition's ungrouped blocks hold when its first IVF is due: a hundredth
    /// of INDEXING_THRESHOLD in force and one at least, so 1,000 where nothing is declared.
    pub(crate) fn grouped_from(&self) -> u64 {
        (self.effective_indexing_threshold() / GROUPED_SHARE).max(1)
    }

    /// CHANGE_PERCENT and TOMBSTONE_PERCENT in force, 20 and 10 where none was declared;
    /// `None` under `COMPACTION NONE`.
    pub(crate) fn effective_compaction(&self) -> Option<(u8, u8)> {
        let (change, tombstone) = DEFAULT_COMPACTION;
        match self.compaction {
            None => Some((change, tombstone)),
            Some(Compaction::None) => None,
            Some(Compaction::Percent {
                change: c,
                tombstone: t,
            }) => Some((c.unwrap_or(change), t.unwrap_or(tombstone))),
        }
    }
}

impl Table {
    /// Where the column a statement or an index names is in a row of the table.
    pub(crate) fn column(&self, name: &str) -> Result<usize> {
        rules::position(&self.name, &self.meta, name)
    }

    /// Where each column a statement writes is in a row; one named twice is refused.
    pub(crate) fn targets<'n>(&self, of: impl Iterator<Item = &'n String>) -> Result<Vec<usize>> {
        let mut targets = Vec::new();
        for name in of {
            let at = self.column(name)?;
            if targets.contains(&at) {
                return Err(Error::ColumnWrittenTwice {
                    table: excerpt(&self.name),
                    column: excerpt(name),
                });
            }
            targets.push(at);
        }
        Ok(targets)
    }

    /// Where each assigned column is in a row, with its new value.
    pub(crate) fn set<'e>(&self, set: &'e [(String, Expr)]) -> Result<Vec<(usize, &'e Expr)>> {
        let at = self.targets(set.iter().map(|(name, _)| name))?;
        let values = set.iter().map(|(_, value)| value);
        Ok(at.into_iter().zip(values).collect())
    }

    /// Checks an INSERT's columns, its `ON CONFLICT` and the length of each row of VALUES. Gives
    /// where each column is, and the columns of `ON CONFLICT` with where each assignment writes.
    pub(crate) fn insert<'p>(&self, plan: &'p InsertPlan) -> Result<Inserted<'p>> {
        let named = match plan.columns.is_empty() {
            true => (0..self.meta.columns.len()).collect(),
            false => self.targets(plan.columns.iter())?,
        };
        let conflict = match &plan.on_conflict {
            Some(OnConflict::DoNothing(columns)) => Some(OnConflict::DoNothing(
                columns
                    .as_deref()
                    .map(|on| self.conflict_target(on))
                    .transpose()?,
            )),
            Some(OnConflict::DoUpdate {
                columns,
                assignments,
            }) => Some(OnConflict::DoUpdate {
                columns: self.conflict_target(columns)?,
                assignments: self.set(assignments)?,
            }),
            None => None,
        };
        let columns = named.len();
        if let Some(values) = plan.values.iter().map(Vec::len).find(|&n| n != columns) {
            return Err(Error::InsertValueCount {
                table: excerpt(&self.name),
                values,
                columns,
            });
        }
        Ok((named, conflict))
    }

    /// Resolves the whole primary key or UNIQUE rule, returning its columns in declared order.
    fn conflict_target(&self, columns: &[String]) -> Result<Vec<usize>> {
        let mut on: Vec<_> = columns
            .iter()
            .map(|name| self.column(name))
            .collect::<Result<_>>()?;
        on.sort_unstable();
        for index in self
            .meta
            .indexes
            .iter()
            .filter(|index| rules::is_rule(index))
        {
            let at = index.columns.iter().map(|(name, _)| self.column(name));
            let declared = at.collect::<Result<Vec<_>>>()?;
            let mut sorted = declared.clone();
            sorted.sort_unstable();
            if sorted == on {
                return Ok(declared);
            }
        }
        Err(Error::ConflictTargetNotUnique {
            table: excerpt(&self.name),
            columns: listed(columns),
        })
    }

    /// The cell a stored row holds for a column. A row written before the column was added has
    /// none, and reads as the table says such a row does.
    pub(crate) fn cell<'a>(&self, row: &'a Row, column: usize) -> Cow<'a, Cell> {
        match row.cells.get(column) {
            Some(cell) => Cow::Borrowed(cell),
            None => Cow::Owned(Cell::Here(self.missing[column].clone())),
        }
    }

    /// How the entries of the index at this place in `meta.indexes` are made.
    pub(crate) fn entry_shape(&self, index: usize) -> &EntryShape {
        &self.shapes[index].0
    }

    /// Expiry of a stamped row without an explicit expiry timestamp.
    pub(crate) fn expires(&self, stamp: u32) -> i64 {
        use crate::types::RetainUnit::*;
        let retain = self.meta.retain.as_ref().unwrap();
        let scale = match retain.unit {
            Seconds => 1,
            Minutes => 60,
            Hours => 3600,
            Days => 86400,
        };
        let start = stamp.max(self.rules.retain_since.unwrap_or_default());
        u64::from(start)
            .saturating_add(retain.count.saturating_mul(scale))
            .saturating_mul(1000)
            .min(i64::MAX as u64) as i64
    }

    pub(crate) fn retention_entry(&self, row: &Row) -> Option<Entry> {
        let shape = &self.shapes.get(self.meta.indexes.len())?.0;
        let null = |at| *self.cell(row, at) == Cell::Here(Value::Null);
        let s = i64::from(row.written.unwrap_or(0));
        self.rules.expires_column.is_none_or(null).then_some(())?;
        shape.entry(&[Value::Int64(s)]).ok()
    }

    /// The entry, in the index at this place in `meta.indexes`, of a row holding `values` in its
    /// columns. One over a JSON path has none for a row with no [`field_key`] at the path.
    pub(crate) fn entry(&self, index: usize, values: &[Value]) -> Result<Option<Entry>> {
        let path = &self.meta.indexes[index].json_path;
        let field = match (path.is_empty(), values) {
            (true, _) => return self.shapes[index].0.entry(values).map(Some),
            (false, [Value::Json(json)]) => path.iter().try_fold(json, |json, key| json.get(key)),
            (false, _) => None,
        };
        let key = field.and_then(field_key);
        key.map(|key| self.shapes[index].0.entry(&[key]))
            .transpose()
    }

    /// The table with the shape of each of its indexes, made once here: every table of a
    /// catalog has been through this.
    fn shaped(mut self) -> Table {
        let shape = |index: &IndexDecl| {
            let columns = index.columns.iter();
            let directions: Vec<_> = columns.clone().map(|(_, direction)| *direction).collect();
            let of = |name: &String| self.meta.columns.iter().find(|c| c.name == *name);
            let types: Vec<ColumnType> = match index.json_path.is_empty() {
                true => columns
                    .clone()
                    .filter_map(|(name, _)| Some(of(name)?.column_type))
                    .collect(),
                // An index over a JSON path is one TEXT column to its entries.
                false => vec![ColumnType::Text],
            };
            let resolved = columns
                .map(|(name, way)| (self.column(name).expect("a checked index column"), *way))
                .collect();
            (EntryShape::new(&types, &directions), resolved)
        };
        let mut shapes: Vec<_> = self.meta.indexes.iter().map(shape).collect();
        if self.meta.retain.is_some() {
            shapes.push((EntryShape::new(&[ColumnType::Integer], &[]), Vec::new()));
        }
        self.shapes = shapes.into();
        self
    }

    /// Borrows a count's prefix from its index's resolved columns.
    pub(crate) fn count_columns(&self, count: &rules::Count) -> &[(usize, SortDirection)] {
        &self.shapes[count.index].1[..count.prefix]
    }

    fn shape_bytes(&self) -> u64 {
        let columns = self
            .meta
            .indexes
            .iter()
            .map(|i| i.columns.len())
            .sum::<usize>();
        ((self.meta.indexes.len() + usize::from(self.meta.retain.is_some()))
            * size_of::<IndexShape>()
            + 2 * size_of::<usize>()
            + columns * (size_of::<SortDirection>() + size_of::<(usize, SortDirection)>()))
            as u64
    }

    /// What the table keeps about the VECTOR column of this name, `None` when it has no such
    /// column or the column is of another type.
    pub(crate) fn vector(&self, column: &str) -> Option<&VectorColumn> {
        self.vectors.iter().find(|vector| vector.column == column)
    }

    /// How many numbers a vector of this VECTOR column has.
    pub(crate) fn dimension(&self, column: &VectorColumn) -> std::num::NonZeroUsize {
        let mut columns = self.meta.columns.iter();
        let size = columns.find_map(|c| match c.column_type {
            ColumnType::Vector(n) if c.name == column.column => std::num::NonZeroUsize::new(n),
            _ => None,
        });
        size.expect("a VECTOR column has a positive declared dimension")
    }

    /// The column as a refusal names it.
    pub(crate) fn vector_ref(&self, vector: &VectorColumn) -> VectorIndexRef {
        VectorIndexRef {
            table: self.name.clone(),
            column: vector.column.clone(),
        }
    }
}

/// What an index over a JSON path keeps for the field there: its text as JSON writes it, a
/// number as its REAL value (adding zero makes `-0` into `0`), so that fields `=` finds equal
/// keep one text; nothing for an object or an array.
pub(crate) fn field_key(field: &serde_json::Value) -> Option<Value> {
    Some(Value::Text(match field {
        serde_json::Value::Object(_) | serde_json::Value::Array(_) => return None,
        serde_json::Value::Number(number) => (number.as_f64()? + 0.0).to_string(),
        scalar => scalar.to_string(),
    }))
}

const TABLE_NODE: u64 = memory::node::<(String, Arc<Owned<Table>>)>();
const SCHEDULE_NODE: u64 = memory::node::<(String, NextDue)>();

/// One schedule's saved place, independent of the declaration.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub(crate) struct NextDue {
    pub(crate) at_ms: u64,
    /// The next due time from before the clock went back, zero when it never did: every due time
    /// before it has had its turn.
    pub(crate) before_clock_went_back_ms: u64,
    pub(crate) failures_in_a_row: u32,
    pub(crate) suspended: bool,
    pub(crate) last_failure: Option<&'static str>,
}
const WORDS: [Option<&str>; 4] = [
    None,
    Some("code failed"),
    Some("code panicked"),
    Some("runs missed"),
];
impl NextDue {
    /// The next due time under a clock that reads `now`. A clock that went back cannot put the
    /// next run more than one interval away. Once it is where it was, the schedule goes on
    /// where it was too, so that no due time runs twice.
    pub(crate) fn by_clock(mut self, every_ms: u64, now: u64) -> Self {
        let latest = now.saturating_add(every_ms);
        if self.at_ms > latest {
            self.before_clock_went_back_ms = self.before_clock_went_back_ms.max(self.at_ms);
            self.at_ms = latest;
        }
        if self.before_clock_went_back_ms <= latest {
            self.at_ms = self.at_ms.max(self.before_clock_went_back_ms);
        }
        self
    }
    pub(crate) fn after(self, schedule: &crate::types::ScheduleDecl, ticks: u64) -> Result<Self> {
        let at_ms = schedule
            .every_ms
            .checked_mul(ticks)
            .and_then(|n| self.at_ms.checked_add(n))
            .ok_or_else(|| Error::ScheduleDueOutOfRange {
                schedule: excerpt(&schedule.name),
            })?;
        Ok(Self { at_ms, ..self })
    }
    fn record(self) -> [u8; 21] {
        let mut bytes = [0; 21];
        bytes[..8].copy_from_slice(&self.at_ms.to_le_bytes());
        bytes[8..12].copy_from_slice(&self.failures_in_a_row.to_le_bytes());
        bytes[12] = WORDS
            .iter()
            .position(|word| *word == self.last_failure)
            .unwrap() as u8
            | (u8::from(self.suspended) << 7);
        bytes[13..].copy_from_slice(&self.before_clock_went_back_ms.to_le_bytes());
        bytes
    }
    fn read(bytes: &[u8]) -> Option<Self> {
        let bytes: &[u8; 21] = bytes.try_into().ok()?;
        Some(Self {
            at_ms: u64::from_le_bytes(bytes[..8].try_into().ok()?),
            failures_in_a_row: u32::from_le_bytes(bytes[8..12].try_into().ok()?),
            suspended: bytes[12] & 128 != 0,
            before_clock_went_back_ms: u64::from_le_bytes(bytes[13..].try_into().ok()?),
            last_failure: *WORDS.get(usize::from(bytes[12] & 127))?,
        })
    }
}
/// A declaration kept under a name, with what it is charged.
pub(crate) type Named = (NamedDeclaration, u64);

const NAMED_NODE: u64 = memory::node::<((Kind, String), Arc<Owned<Named>>)>();
const FUNCTION_NODE: u64 = memory::node::<(String, Arc<Owned<Function>>)>();

const ID_NODE: u64 = memory::node::<(TableId, Arc<Owned<On>>)>();
const VECTOR_NODE: u64 = memory::node::<(VectorId, TableId)>();

/// What a commit looks up for a table by number: its name, its events' keys, its children.
#[derive(Clone, Default)]
pub(crate) struct On {
    name: String,
    events: Vec<(Kind, String)>,
    children: Vec<String>,
}

/// Every table declared in a store at one moment; each entry is shared, with its own charge.
pub(crate) struct Catalog {
    pub(crate) named: BTreeMap<(Kind, String), Arc<Owned<Named>>>,
    /// Each function of `named`, planned, by name.
    functions: BTreeMap<String, Arc<Owned<Function>>>,
    pub(crate) schedules: BTreeMap<String, NextDue>,
    tables: BTreeMap<String, Arc<Owned<Table>>>,
    ids: BTreeMap<TableId, Arc<Owned<On>>>,
    vectors: BTreeMap<VectorId, TableId>,
    edges: Arc<Owned<Vec<TableId>>>,
    /// One past the highest VECTOR column, index and kept count number given since the open.
    numbers: [u32; 3],
    /// What the entries are charged, together.
    entries: u64,
    held: Lease,
}

/// Puts `item` in its place in a sorted list, or takes it out.
fn toggle<T: Ord>(list: &mut Vec<T>, item: T, put: bool) {
    match (list.binary_search(&item), put) {
        (Err(at), true) => list.insert(at, item),
        (Ok(at), false) => drop(list.remove(at)),
        _ => {}
    }
}

impl Catalog {
    /// Stages runtime progress without changing the declaration or its schema watermark.
    pub(crate) fn advance_schedule(
        &mut self,
        name: &str,
        due: NextDue,
        changes: &mut ChangeSet,
    ) -> Result<()> {
        changes.put_schedule(name, Some(due.record()))?;
        if let Some(current) = self.schedules.get_mut(name) {
            *current = due;
            return Ok(());
        }
        self.schedules.insert(name.to_owned(), due);
        self.fit()
    }

    pub(crate) fn named_values(&self) -> impl Iterator<Item = &Named> {
        self.named.values().map(|e| &***e)
    }

    pub(crate) fn named_entry(&self, key: &(Kind, String)) -> Option<&Named> {
        self.named.get(key).map(|e| &***e)
    }

    /// The declared sink of this name, with its shared entry, whose identity changes when it is
    /// declared again.
    pub(crate) fn sink(&self, name: &str) -> Option<(&Arc<Owned<Named>>, &crate::types::SinkDecl)> {
        let entry = self.named.get(&(Kind::Sink, name.to_owned()))?;
        match &***entry {
            (NamedDeclaration::Sink(sink), _) => Some((entry, sink)),
            _ => None,
        }
    }

    /// Returns the declared sink for delivery, registration or seek.
    /// An unknown name gives SinkNotDeclared.
    pub(crate) fn require_sink(&self, name: &str) -> Result<&crate::types::SinkDecl> {
        let sink = self.sink(name).map(|(_, sink)| sink);
        sink.ok_or_else(|| Error::SinkNotDeclared {
            sink_name: excerpt(name),
        })
    }

    /// The table a statement or a call names. An unknown name gives `TableNotFound`.
    pub(crate) fn require_table(&self, name: &str) -> Result<&Table> {
        self.table(name).ok_or_else(|| Error::TableNotFound {
            name: excerpt(name),
        })
    }

    /// The table with this number.
    pub(crate) fn by_id(&self, id: TableId) -> Option<&Table> {
        self.table(&self.ids.get(&id)?.name)
    }

    /// The declarations of this kind ON the table with this number.
    pub(crate) fn on(&self, id: TableId, kind: Kind) -> impl Iterator<Item = &Named> {
        let keys = self.ids.get(&id).into_iter().flat_map(|on| &on.events);
        keys.filter(move |key| key.0 == kind)
            .filter_map(|key| self.named_entry(key))
    }

    /// Every table with a reference that names `table`, in name order.
    pub(crate) fn children(&self, table: &Table) -> impl Iterator<Item = &Table> {
        let names = self.ids.get(&table.id).map_or(&[][..], |on| &on.children);
        names.iter().filter_map(|name| self.table(name))
    }

    /// Every table of edges.
    pub(crate) fn edges(&self) -> impl Iterator<Item = &Table> {
        self.edges.iter().filter_map(|id| self.by_id(*id))
    }

    fn empty(quota: &Quota) -> Result<Self> {
        let none = || quota.lease(0, "loading declarations");
        Ok(Self {
            tables: BTreeMap::new(),
            named: BTreeMap::new(),
            functions: BTreeMap::new(),
            schedules: BTreeMap::new(),
            ids: BTreeMap::new(),
            vectors: BTreeMap::new(),
            edges: Arc::new(Owned::charged(Vec::new(), none()?)),
            numbers: [0; 3],
            entries: 0,
            held: none()?,
        })
    }

    /// Loads each declaration under a temporary bound; keeps its counted allocation charge.
    pub(crate) fn load(view: &View, quota: &Quota) -> Result<Catalog> {
        let mut catalog = Self::empty(quota)?;
        let mut cover = quota.peak_lease("decoding declaration values")?;
        // Every table comes before every event declaration, and an event type before a route.
        view.each_schema(|bytes| {
            let mut charge = quota.lease(0, "loading declarations")?;
            if bytes.first() != Some(&(Kind::Table as u8)) {
                let (decl, heap) = record::decode_named(bytes, view, &mut charge, &mut cover)?;
                // A schedule runs at a positive interval, and one that saves ticks in whole
                // seconds.
                if let NamedDeclaration::Schedule(d) = &decl
                    && (d.every_ms == 0
                        || (d.kind == ScheduleKind::SaveTick && d.every_ms % 1000 != 0))
                {
                    return Err(view.damaged(Damage::ScheduleState));
                }
                let put = catalog.put_named((decl, heap), charge, quota);
                put.map_err(|error| match error.is_engine_error() {
                    true => error,
                    false => view.damaged(Damage::FunctionRecord),
                })
            } else {
                let (mut table, _) = record::decode(bytes, view, &mut charge, &mut cover)?;
                table.stored = bytes.len() as u32;
                let shapes = table.shape_bytes();
                charge.grow(3 * shapes)?;
                let table = table.shaped();
                charge.shrink(2 * shapes);
                catalog.put(table, charge, quota)
            }
        })?;
        view.runtime_records(
            (Included(&[SCHEDULE][..]), Excluded(&[SCHEDULE + 1][..])),
            &mut |key, value| {
                let Record::Schedule(name, due) = view.runtime_record(key, value)? else {
                    unreachable!()
                };
                let due = NextDue::read(due).ok_or_else(|| view.damaged(Damage::ScheduleCursor))?;
                catalog.schedules.insert(name.to_owned(), due);
                Ok(true)
            },
        )?;
        // A number an owed range names is not given again while it owes.
        for (source, n) in catalog.numbers.iter_mut().enumerate() {
            let range = [source as u8, source as u8 + 1].map(|at| [OWED, at]);
            view.runtime_records(
                (Included(&range[0][..]), Excluded(&range[1][..])),
                &mut |key, _| {
                    let next = key
                        .get(2..6)
                        .and_then(|id| u32::from_be_bytes(id.try_into().ok()?).checked_add(1))
                        .ok_or_else(|| view.damaged(Damage::RemovalMark))?;
                    *n = (*n).max(next);
                    Ok(true)
                },
            )?;
        }
        // Each schedule has exactly one due time, and each due time a schedule.
        let declared = |name: &String| catalog.named.contains_key(&(Kind::Schedule, name.clone()));
        let schedules = catalog.named.keys().filter(|key| key.0 == Kind::Schedule);
        let cursors = |key: &(Kind, String)| catalog.schedules.contains_key(&key.1);
        if !catalog.schedules.keys().all(declared) || !schedules.clone().all(cursors) {
            return Err(view.damaged(Damage::ScheduleState));
        }
        // Stored records load in the order of their kinds, so a trigger loads before the
        // function it runs. Whether every stored link holds is checked only here, once every
        // record is loaded.
        dependencies::check_stored(&catalog).map_err(|error| match error.is_engine_error() {
            true => error,
            false => view.damaged(Damage::StoredLink),
        })?;
        // A reference may name a table loaded after its own.
        let _copy = quota.lease(catalog.pointers(), "loading declarations")?;
        for table in catalog.tables.clone().into_values() {
            catalog.relate(&table, true, quota)?;
        }
        catalog.fit()?;
        Ok(catalog)
    }

    /// A version that shares every entry with this one.
    pub(crate) fn next(&self, quota: &Quota) -> Result<Self> {
        Ok(Self {
            held: quota.lease(self.pointers(), "copying declarations")?,
            tables: self.tables.clone(),
            named: self.named.clone(),
            functions: self.functions.clone(),
            schedules: self.schedules.clone(),
            ids: self.ids.clone(),
            vectors: self.vectors.clone(),
            edges: self.edges.clone(),
            numbers: self.numbers,
            entries: self.entries,
        })
    }

    /// A version's own bytes: its maps' nodes, a map's first leaf as four, and their keys.
    fn pointers(&self) -> u64 {
        let nodes = |len: usize, node: u64| (len + 3 * len.min(1)) as u64 * node;
        let events = self.named.keys().map(|(_, name)| name);
        let keys = self.tables.keys().chain(self.schedules.keys());
        let keys = keys.chain(self.functions.keys());
        keys.chain(events).map(|key| key.len() as u64).sum::<u64>()
            + nodes(self.tables.len(), TABLE_NODE)
            + nodes(self.ids.len(), ID_NODE)
            + nodes(self.named.len(), NAMED_NODE)
            + nodes(self.functions.len(), FUNCTION_NODE)
            + nodes(self.schedules.len(), SCHEDULE_NODE)
            + nodes(self.vectors.len(), VECTOR_NODE)
    }

    /// Totals the entries and holds what [`Self::pointers`] counts, after a change.
    pub(crate) fn fit(&mut self) -> Result<()> {
        let tables = self.tables.values().map(|table| table.bytes());
        let events = self.named.values().map(|event| event.bytes());
        let ons = self.ids.values().map(|on| on.bytes());
        let functions = self.functions.values().map(|function| function.bytes());
        let entries = tables.chain(events).chain(ons).chain(functions);
        self.entries = entries.sum::<u64>() + self.edges.bytes();
        let (held, wanted) = (self.held.bytes(), self.pointers());
        self.held.grow(wanted.saturating_sub(held))?;
        self.held.shrink(held.saturating_sub(wanted));
        Ok(())
    }

    /// Puts a table, charged `held`, in place of the one of its name.
    fn put(&mut self, table: Table, held: Lease, quota: &Quota) -> Result<()> {
        let table = Owned::shared(table, held)?;
        if let Some(old) = self.tables.insert(table.name.clone(), table.clone()) {
            self.relate(&old, false, quota)?;
        }
        if !self.ids.contains_key(&table.id) {
            let name = table.name.clone();
            self.edit(table.id, quota, |on| on.name = name)?;
        }
        self.relate(&table, true, quota)
    }

    /// Takes a table out, with what a commit looks up for it.
    fn take(&mut self, name: &str, quota: &Quota) -> Result<()> {
        let old = self.tables.remove(name).expect("a declared table");
        self.ids.remove(&old.id);
        self.relate(&old, false, quota)
    }

    /// Puts or takes out a table's VECTOR columns, edges and references; numbers count past it.
    fn relate(&mut self, table: &Table, put: bool, quota: &Quota) -> Result<()> {
        for vector in &table.vectors {
            match put {
                true => self.vectors.insert(vector.id, table.id),
                false => self.vectors.remove(&vector.id),
            };
        }
        let mut indexes = table.meta.indexes.iter();
        if indexes.any(|index| index.name.starts_with("__graph_edge_")) {
            let mut edges = Vec::clone(&self.edges);
            toggle(&mut edges, table.id, put);
            let held = quota.lease(size_of_val(&edges[..]) as u64, "a declaration")?;
            self.edges = Arc::new(Owned::charged(edges, held));
        }
        for reference in &table.rules.references {
            if let Some(parent) = self.table(&reference.parent).map(|parent| parent.id) {
                let child = table.name.clone();
                self.edit(parent, quota, |on| toggle(&mut on.children, child, put))?;
            }
        }
        let [vectors, indexes, counts] = &mut self.numbers;
        let past = |n: &mut u32, given: Option<u32>| {
            *n = (*n).max(given.map_or(0, |g| g.saturating_add(1)))
        };
        past(vectors, table.vectors.iter().map(|v| v.id.0).max());
        past(indexes, table.index_ids.iter().map(|i| i.0).max());
        past(counts, table.rules.counts.iter().map(|c| c.id.0).max());
        Ok(())
    }

    /// Puts what a commit looks up for a table, as `change` leaves it, as a new entry.
    fn edit(&mut self, id: TableId, quota: &Quota, change: impl FnOnce(&mut On)) -> Result<()> {
        let on = self.ids.get(&id);
        let mut on = on.map_or_else(On::default, |on| On::clone(on));
        change(&mut on);
        let slot = size_of::<(Kind, String)>() as u64;
        let names = on.events.iter().map(|(_, n)| n).chain(&on.children);
        let bytes = names.chain([&on.name]).map(|n| n.len() as u64 + slot);
        let held = quota.lease(bytes.sum(), "a declaration")?;
        self.ids.insert(id, Owned::shared(on, held)?);
        Ok(())
    }

    /// A table by name, as SQL names it.
    pub(crate) fn table(&self, name: &str) -> Option<&Table> {
        self.tables.get(name).map(|t| &***t)
    }

    /// Starts retention now on each table the `plans` declared that keeps rows for a time.
    pub(crate) fn stamp_retention<'p>(
        &mut self,
        plans: impl Iterator<Item = &'p Plan>,
        changes: &mut ChangeSet,
        now: u32,
        quota: &Quota,
    ) -> Result<()> {
        for name in plans.filter_map(subject) {
            let stamped = |t: &&Table| t.meta.retain.is_some() && t.rules.retain_since.is_none();
            let Some(mut table) = self.table(name).filter(stamped).cloned() else {
                continue;
            };
            table.rules.retain_since = Some(now);
            changes.put_schema(&Kind::Table.key(name), record::encode(&mut table))?;
            let held = quota.lease(table.heap, "a declaration")?;
            self.put(table, held, quota)?;
        }
        self.fit()
    }

    /// Every table, in name order.
    pub(crate) fn tables(&self) -> Vec<&Table> {
        self.tables.values().map(|t| &***t).collect()
    }

    pub(crate) fn table_count(&self) -> usize {
        self.tables.len()
    }

    /// The name of every table, in name order.
    pub(crate) fn table_names(
        &self,
        quota: &Quota,
        allowed: Option<&std::collections::BTreeSet<String>>,
    ) -> Result<Owned<Vec<String>>> {
        let held = self.answering(quota, 1)?;
        let names = self
            .tables
            .keys()
            .filter(|n| allowed.is_none_or(|a| a.contains(*n)))
            .cloned()
            .collect();
        Ok(Owned::charged(names, held))
    }

    /// Holds `copies` of the whole catalog: this version's nodes and keys, and every entry.
    pub(crate) fn answering(&self, quota: &Quota, copies: u64) -> Result<Lease> {
        let whole = self.held.bytes() + self.entries;
        quota.lease(copies * whole, "catalog answer")
    }

    /// A table's declaration as `.schema` prints it, or `TableNotFound`.
    /// The text, run again, declares the same table.
    pub(crate) fn declaration(&self, name: &str, quota: &Quota) -> Result<Owned<String>> {
        let name = crate::sql::identifier(name);
        let table = self.require_table(name)?;
        let mut held = quota.lease(SCHEMA * u64::from(table.stored), "rendering a declaration")?;
        let text = render::declaration(table);
        held.shrink(held.bytes().saturating_sub(text.capacity() as u64));
        Ok(Owned::charged(text, held))
    }

    /// Projects a supplied declaration through the same metadata as stored tables.
    pub(crate) fn declared_table(create: &CreateTablePlan) -> Result<(String, TableMeta)> {
        let quota = Quota::new(crate::types::Ceiling::Unlimited)?;
        let mut catalog = Self::empty(&quota)?;
        let table = check::new_table(create, None, &quota)?;
        catalog.put(table, quota.lease(0, "a declaration")?, &quota)?;
        Ok((create.name.clone(), catalog.table_meta(&create.name)?))
    }

    /// [`Self::table_meta`] as an answer charged to `quota`, which holds twice the table's heap.
    pub(crate) fn meta_answer(&self, name: &str, quota: &Quota) -> Result<Owned<TableMeta>> {
        let name = crate::sql::identifier(name);
        let heap = self.table(name).map_or(0, |t| t.heap);
        let held = quota.lease(2 * heap, "table metadata answer")?;
        Ok(Owned::charged(self.table_meta(name)?, held))
    }

    /// The public typed projection of a stored table declaration.
    pub(crate) fn table_meta(&self, name: &str) -> Result<TableMeta> {
        let table = self.require_table(name)?;
        let mut meta = table.meta.clone();
        meta.delivery_manifest = table.rules.delivery_manifest.clone();
        meta.delivery_manifest.sort();
        meta.delivery_manifest.dedup();
        meta.edge_discard = table.rules.edge_discard;
        let name = |&at: &usize| meta.columns[at].name.clone();
        meta.immutable_columns = table.rules.immutable_columns.iter().map(name).collect();
        meta.event_excluded_columns = table
            .rules
            .event_excluded_columns
            .iter()
            .map(name)
            .collect();
        meta.expires_column = table.rules.expires_column.as_ref().map(name);
        meta.propagation_rules = table
            .rules
            .references
            .iter()
            .filter(|r| r.on_state.is_some() || r.follows_parent_purge)
            .map(|r| {
                let columns = r
                    .columns
                    .iter()
                    .map(|&at| meta.columns[at].name.clone())
                    .collect();
                let rule = sql::ast::Reference {
                    table: r.parent.clone(),
                    columns: r.parent_columns.clone(),
                    on_state: r.on_state.clone(),
                    follows_parent_purge: r.follows_parent_purge,
                };
                (columns, rule)
            })
            .collect();
        meta.propagate_edges = table.rules.propagate_edges.clone();
        meta.exclude_vector_states = table.rules.exclude_vector_states.clone();
        meta.vectors = table
            .vectors
            .iter()
            .map(|v| crate::types::VectorOptions {
                column: v.column.clone(),
                partition_key_columns: v.partition_key.clone(),
                max_partitions: v.max_partitions,
                search_mode: v.search_mode,
                quantization: v.quantization,
            })
            .collect();
        meta.scope_label = table
            .rules
            .scope_labels
            .as_ref()
            .map(|(at, labels)| (meta.columns[*at].name.clone(), labels.clone()));
        let key = meta.columns.iter_mut().filter(|column| column.primary_key);
        key.for_each(|column| column.nullable = false);
        Ok(meta)
    }

    /// The table that has the VECTOR column with this number, and what it keeps about it.
    pub(crate) fn vector(&self, id: VectorId) -> Option<(&Table, &VectorColumn)> {
        let table = self.by_id(*self.vectors.get(&id)?)?;
        Some((table, table.vectors.iter().find(|vector| vector.id == id)?))
    }
}
