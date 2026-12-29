//! stage: applies INSERT, UPDATE and DELETE to a transaction and checks every rule a table can
//! declare: column types, NOT NULL, the primary key and UNIQUE rules, how long a key may be,
//! IMMUTABLE, the state machine, references, a DAG, PROPAGATE, and what the handle's reader
//! may write. It keeps each table's index entries and row count
//! in step with its rows.
//!
//! It never returns a query's result to a caller: it reads only to find the rows an UPDATE or
//! DELETE names and to check a rule.
//!
//! A statement goes row by row: a row is worked out, brought to its columns' types, held against
//! NOT NULL, its key and its unique rules, and staged with its index entries before the next row
//! is looked at, so a later row is checked against the earlier ones through the change set. The
//! caller undoes a refused statement by rewinding the change set.
//!
//! The values that name a row or a group (a primary key, a maintained count's values, a partition
//! key) are kept whole and refused past `KEY_LIMIT`. An index entry is made by `Table::entry`,
//! which cuts a long value, so no row is refused for one.

mod commit;
mod maintained_count;
mod propagate;
mod rules;
#[cfg(test)]
mod tests;
pub(crate) use self::commit::{
    check_rows_against_others, check_rows_unchanged_since, check_rules_again, parent,
    put_expiry_entries, written,
};
pub(crate) use self::maintained_count::fill_maintained_counts;

use std::collections::HashMap;
use std::ops::Bound;

use crate::memory::{Lease, Quota};
use crate::query::{self, FindBy, Found, Gateway, Place, Visible, equal, most_bytes};
use crate::schema::{Quantization, Table};
use crate::sql::ast::OnConflict;
use crate::sql::plan::InsertPlan;
use crate::sql::{Expr, Plan};
pub(crate) use crate::store::split_cells as split;
use crate::store::{
    Beside, Cell, ChangeSet, Compact, Entry, IndexId, KEY_LIMIT, Key, Read, Row, join_cells,
};
use crate::types::{
    self, ColumnDefault, ColumnType, Error, IndexType, Reduced, Result, SortDirection, TxId, Value,
    excerpt, listed, shown, typed,
};
use crate::user_texts::KeyHelp;
use crate::vector::PartitionLimit;
use crate::words;

/// What a statement that writes rows is run with.
pub(crate) struct Given<'a> {
    pub params: &'a HashMap<String, Value>,
    /// Who writes, by which declarations: a row this reader may not see is not matched, and a
    /// new or changed row it may not write is refused.
    pub gateway: Gateway<'a>,
    pub quota: &'a Quota,
    pub kept: &'a query::Kept,
    /// The statement's time in milliseconds: what `DEFAULT NOW()` stores and `NOW()` answers.
    pub now: i64,
    /// The transaction's number: the highest a `TXID` column takes from the statement.
    pub number: TxId,
    /// How a change set written through ends a part; with none, the statement stays in memory.
    pub part: Option<Part<'a>>,
}

impl<'a> Given<'a> {
    /// What the statement's expressions are worked out with, `params` bound.
    fn context(&self, params: &'a HashMap<String, Value>) -> query::EvalContext<'a> {
        query::EvalContext::new(params, self.now, self.kept, self.gateway.breaker())
    }
}

/// Ends a part of a change set written through.
pub(crate) type Part<'a> = &'a dyn Fn(&mut ChangeSet) -> Result<()>;

/// How a declaration ends a part: no row is staged, so it has no pass to run.
fn put(changes: &mut ChangeSet) -> Result<()> {
    changes.put_part(true)
}

impl<'a> Given<'a> {
    /// What this write reads the SELECTs inside its statement with.
    pub(crate) fn writing(&self) -> query::Writing<'a> {
        query::Writing {
            params: self.params,
            gateway: self.gateway,
            quota: self.quota,
            kept: self.kept,
            now: self.now,
        }
    }

    /// What the engine changes for itself.
    pub(crate) fn engine(
        params: &'a HashMap<String, Value>,
        gateway: Gateway<'a>,
        quota: &'a Quota,
        kept: &'a query::Kept,
    ) -> Self {
        Self {
            params,
            gateway,
            quota,
            kept,
            now: 0,
            number: TxId(0),
            part: Some(&put),
        }
    }
}

/// Applies one INSERT, UPDATE or DELETE to the change set and returns the number of rows: those
/// an INSERT stored or, with `ON CONFLICT`, changed, or those the WHERE of an UPDATE or DELETE
/// matched.
///
/// Reads through the change set, so the statement sees what its transaction already wrote.
/// Finds the rows of an UPDATE or DELETE with `query::batch_for_write`, a batch at a time, and
/// stages each batch before it asks for the next; works out values with `query::eval`. Checks
/// every rule that can be checked now and stages each row together with its index entries and
/// count change. A refusal may leave part of the statement staged: the caller takes a mark on
/// the change set before the call and rewinds to it on refusal.
///
/// `partitions` is the transaction's tally of vector partitions. Every row staged in a table
/// that has a VECTOR column with a PARTITION_KEY is noted in it, and the statement's last act
/// is to settle it: a statement that would give a column one partition too many is refused
/// there, like any other refusal of this function.
///
/// # Panics
///
/// When the plan is not an INSERT, UPDATE or DELETE.
pub(crate) fn apply(
    plan: &Plan,
    given: &Given,
    changes: &mut ChangeSet,
    partitions: &mut PartitionLimit,
) -> Result<u64> {
    let (name, ..) = plan.written().expect("an INSERT, UPDATE or DELETE");
    let table = given.gateway.policy().require_table(name)?;
    let mut rules = Rules::of(table, given)?;
    rules.changeable(plan)?;
    rules.from = changes.queued;
    rules.upsert = matches!(plan, Plan::Insert(_));
    // What the reader's filter and the statement's SELECTs hold is given back with it.
    let mut seeing = given.quota.lease(0, "query")?;
    // Written through, the values are read from before the write, as a DELETE's are.
    rules.values = match rules.part(changes) {
        Some(_) => given
            .writing()
            .written(plan, &changes.first().clone(), &mut seeing)?,
        None => given.writing().written(plan, &*changes, &mut seeing)?,
    };
    let mut visible = Visible::new(table, given.gateway, &mut seeing)?;
    let rows = match plan {
        Plan::Insert(plan) => rules.insert(plan, changes, partitions, &mut visible)?,
        Plan::Update(plan) => {
            let (set, filter) = (table.set(&plan.assignments)?, plan.where_clause.as_ref());
            let params = given.params;
            rules.change(&set, filter, params, changes, partitions, &mut visible)?
        }
        Plan::Delete(plan) => {
            let filter = plan.where_clause.as_ref();
            rules
                .delete(filter, None, changes, partitions, &mut visible)?
                .0
        }
        other => unreachable!("{other:?} writes no rows"),
    };
    propagate::run_queued(&rules, changes, partitions)?;
    partitions.finish_statement(given.gateway.policy())?;
    given.gateway.breaker().last_look()?;
    Ok(rows)
}

/// Stages an entry in a new index for every row the table already has, a batch of rows at a
/// time, so that what is held here does not grow with the table. A word index has the rows put
/// into its blocks instead. The primary key's index, which holds no entries, is passed over.
pub(crate) fn fill_index(
    table: &Table,
    index: IndexId,
    gateway: Gateway<'_>,
    changes: &mut ChangeSet,
    quota: &Quota,
) -> Result<()> {
    let params = HashMap::new();
    let kept = query::Kept::new(quota.peak_lease("expression evaluation")?);
    let given = Given::engine(&params, gateway, quota, &kept);
    let rules = Rules::of(table, &given)?;
    let id = index;
    let index = rules.indexes.iter().find(|known| known.id == id);
    if index.is_none() && table.index_ids.get(table.meta.indexes.len()) != Some(&id) {
        return Ok(());
    }
    let mut needed = vec![false; table.meta.columns.len()];
    for &at in index.into_iter().flat_map(|index| &index.columns) {
        needed[at] = true;
    }
    let asked = rules.asked(None, &params, &[], &needed);
    if let Some(over) = words::indexes(table).find(|(_, known)| known.index == id) {
        return fill_word_index(&rules, &asked, over, changes);
    }
    let mut cover = quota.peak_lease("index row")?;
    rules.each(&asked, changes, |changes, key, cells| {
        let row = split(cells).0;
        let entry = match index {
            Some(index) => index.entry(&row)?,
            None => table.retention_entry(&changes.row(table.id, &key, &mut cover)?.unwrap()),
        };
        if let (Some(index), Some(entry)) = (index, &entry)
            && index.unique
            && index.rule(&row)
            && rules.taken(changes, index, entry, &row, &key)?
        {
            return Err(rules.violation(&index.columns, &row));
        }
        entry.map_or(Ok(()), |entry| changes.put_index(id, entry, key))
    })
}

/// Puts the rows of a table into the blocks of a new word index over `column`, many at a time.
fn fill_word_index(
    rules: &Rules,
    asked: &query::Asked,
    (column, index): (usize, types::WordIndex),
    changes: &mut ChangeSet,
) -> Result<()> {
    let given = rules.given;
    let (mut notes, mut held) = (Vec::new(), given.quota.lease(0, "word index")?);
    let passed = |bytes| given.gateway.breaker().passed(0, bytes);
    rules.each(asked, changes, |changes, key, cells| {
        let row = Row {
            cells,
            ..Default::default()
        };
        let note = words::text_and_context(changes, rules.table, column, &row, &mut held.split(0))?;
        if let Some((text, context)) = note
            && words::add_to_batch(&mut notes, (key, context, text), &mut held)?
        {
            words::write_blocks(changes, index, &notes, &passed, &mut held)?;
            notes = Vec::new();
            held.shrink(held.bytes());
        }
        Ok(())
    })?;
    if !notes.is_empty() {
        words::write_blocks(changes, index, &notes, &passed, &mut held)?;
    }
    Ok(())
}

pub(crate) fn delete_expired_rows(
    name: &str,
    keys: &[Key],
    gateway: Gateway<'_>,
    quota: &Quota,
    changes: &mut ChangeSet,
    partitions: &mut PartitionLimit,
) -> Result<(u64, u64)> {
    let params = HashMap::new();
    let table = gateway.policy().table(name).unwrap();
    let kept = query::Kept::new(quota.peak_lease("expression evaluation")?);
    let given = Given::engine(&params, gateway, quota, &kept);
    let rules = Rules::of(table, &given)?;
    let mut seeing = quota.lease(0, "expiry")?;
    let mut visible = Visible::new(table, gateway, &mut seeing)?;
    rules.delete(None, Some((keys, true)), changes, partitions, &mut visible)
}

/// What a write needs to know about its table, worked out once for a statement.
pub(crate) struct Rules<'a> {
    table: &'a Table,
    given: &'a Given<'a>,
    /// The table's indexes that hold entries, in the order the table lists them. The index
    /// behind the primary key (`__pk_...`) is left out: it holds none, a row is kept under its
    /// key.
    indexes: Vec<Index<'a>>,
    /// The vector, its key, and any excluding state column, with the end of the key.
    partitions: Vec<(Vec<usize>, usize)>,
    /// Where the VECTOR columns that keep a vector in one byte a number are in a row.
    reduced: Vec<usize>,
    /// The number of the change set's last queued note when the statement began: the notes
    /// queued after it, its steps and its lifted keys, are the statement's own.
    from: u64,
    /// An UPDATE of a row is the `DO UPDATE` of an INSERT.
    upsert: bool,
    /// The values of the SELECTs inside the statement, read before it changed a row.
    pub(crate) values: query::Values,
}

/// Hands `each` the rows `next` gives as they stand, a batch at a time, ending a `part`
/// between two batches whenever it is full. A propagation reads its followers so.
fn paged(
    next: impl Fn(&mut Option<Place>, &ChangeSet) -> Found,
    changes: &mut ChangeSet,
    part: Option<Part<'_>>,
    mut each: impl FnMut(&mut ChangeSet, Key, Vec<Cell>) -> Result<()>,
) -> Result<()> {
    let mut after = None;
    while let Some((batch, _held)) = next(&mut after, changes)? {
        for (key, cells) in batch {
            each(changes, key, cells)?;
        }
        changes.part_full(part)?;
        if after.is_none() {
            break;
        }
    }
    Ok(())
}

/// The key and whether the transaction inserted a row taken out for a UNIQUE check.
type Lifted<'a> = (&'a Key, bool);

/// One index of a table as a write uses it.
struct Index<'a> {
    id: IndexId,
    /// Where its columns are in a row, in index order. A word index also keeps the Context of a
    /// row, so that column follows its own.
    columns: Vec<usize>,
    /// Its table, and where it is among the table's indexes: how its entries are made.
    table: &'a Table,
    at: usize,
    /// Whether it is the index of a unique rule, which `schema` names `__unique_...`.
    unique: bool,
}

impl<'a> Rules<'a> {
    pub(crate) fn of(table: &'a Table, given: &'a Given<'a>) -> Result<Rules<'a>> {
        let held = table.meta.indexes.iter().enumerate().zip(&table.index_ids);
        let held = held.filter(|((_, index), _)| !index.name.starts_with("__pk_"));
        let indexes = held.map(|((at, index), &id)| {
            let columns = index.columns.iter().map(|(name, _)| table.column(name));
            let mut columns: Vec<usize> = columns.collect::<Result<_>>()?;
            if let IndexType::Words(_) = index.index_type {
                columns.extend(table.rules.context_column);
            }
            Ok(Index {
                id,
                columns,
                table,
                at,
                unique: index.name.starts_with("__unique_"),
            })
        });
        let reduced = table.vectors.iter();
        let reduced = reduced.filter(|vector| vector.quantization == Quantization::Sq8);
        let state = table
            .meta
            .state_machine
            .as_ref()
            .filter(|_| !table.rules.exclude_vector_states.is_empty());
        let partitions = table
            .vectors
            .iter()
            .filter(|v| !v.partition_key.is_empty())
            .map(|v| {
                let names = std::iter::once(&v.column).chain(&v.partition_key);
                let columns = names
                    .chain(state.map(|m| &m.column))
                    .map(|name| table.column(name));
                Ok((columns.collect::<Result<_>>()?, 1 + v.partition_key.len()))
            });
        Ok(Rules {
            table,
            given,
            indexes: indexes.collect::<Result<_>>()?,
            partitions: partitions.collect::<Result<_>>()?,
            reduced: reduced
                .map(|vector| table.column(&vector.column))
                .collect::<Result<_>>()?,
            from: 0,
            upsert: false,
            values: Vec::new(),
        })
    }

    /// What a statement asks of the table source.
    pub(crate) fn asked<'b>(
        &'b self,
        filter: Option<&'b Expr>,
        params: &'b HashMap<String, Value>,
        assigned: &'b [usize],
        needed: &'b [bool],
    ) -> query::Asked<'b> {
        query::Asked {
            table: self.table,
            find_by: FindBy::Filter,
            filter,
            assigned,
            needed,
            gateway: self.given.gateway,
            ctx: self.given.context(params).over(&self.values),
        }
    }

    /// How a change set written through ends a part of this statement.
    fn part(&self, changes: &ChangeSet) -> Option<Part<'a>> {
        self.given.part.filter(|_| changes.streaming())
    }

    /// Hands `each` every row that was asked for, a batch at a time: a batch is staged, and
    /// given back, before the next is asked for after its last key, so that one batch is held
    /// beside the change set and never the matched rows twice. Written through, the rows are
    /// read from the moment the set began at, ending a part whenever it is full.
    pub(crate) fn each(
        &self,
        asked: &query::Asked,
        changes: &mut ChangeSet,
        mut each: impl FnMut(&mut ChangeSet, Key, Vec<Cell>) -> Result<()>,
    ) -> Result<()> {
        let mut held = self.given.quota.lease(0, "query_decode")?;
        // A word index knows only the newest row of a key, and a PURGE takes the earlier ones too.
        let parts = self.part(changes).is_some();
        let path = match asked.find_by {
            FindBy::Filter if !changes.erasing => {
                query::path_by_words(asked, changes, parts, &mut held)?
            }
            _ => None,
        };
        let find_by = path.as_ref().map_or(asked.find_by, FindBy::Path);
        let asked = &query::Asked { find_by, ..*asked };
        if let Some(part) = self.part(changes) {
            let read = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
            let first = changes.first().counting(&read);
            let walked = query::walk_for_write(
                asked,
                None,
                &first,
                &mut held,
                &mut |(key, cells, bytes), held| {
                    let row = Row {
                        cells,
                        ..Default::default()
                    };
                    let row = changes.shaped_first(self.table.id, &key, row);
                    each(changes, key, row.cells)?;
                    changes.part_full(Some(part))?;
                    held.shrink(bytes);
                    Ok(true)
                },
            );
            let fetched = read.load(std::sync::atomic::Ordering::Relaxed);
            changes.rows_read.set(changes.rows_read.get() + fetched);
            return walked;
        }
        let quota = self.given.quota;
        let next = |after: &mut _, read: &ChangeSet| {
            query::batch_for_write(asked, Some(after), read, quota)
        };
        paged(next, changes, None, each)
    }

    fn insert(
        &self,
        plan: &InsertPlan,
        changes: &mut ChangeSet,
        partitions: &mut PartitionLimit,
        visible: &mut Visible,
    ) -> Result<u64> {
        let (table, given) = (self.table, self.given);
        let columns = &table.meta.columns;
        let (named, conflict) = table.insert(plan)?;
        // A column the statement leaves out starts at its default, or at NULL.
        let blank_bytes = table.heap + (columns.len() * size_of::<Value>()) as u64;
        let _blank = given.quota.lease(blank_bytes, "write row")?;
        let mut cover = given.quota.lease(0, "write row")?;
        let mut blank = vec![Value::Null; columns.len()];
        // The columns that each row gets an id of its own in.
        let mut made = Vec::new();
        for (at, column) in columns.iter().enumerate() {
            if named.contains(&at) {
                continue;
            }
            match &column.default {
                Some(ColumnDefault::Literal(value)) => blank[at] = value.clone(),
                Some(ColumnDefault::Now) => blank[at] = Value::Timestamp(given.now),
                Some(ColumnDefault::Uuidv7) => made.push(at),
                None => {}
            }
        }

        let (mut stored, mut updated) = (0, 0_u64);
        let scope = crate::query::scope(table);
        let ctx = given.context(given.params).over(&self.values);
        // A reader that can see a row without any of its values can see every row in the table.
        let hides_rows = matches!(conflict, Some(OnConflict::DoNothing(_)))
            && !visible.sees(changes, |_| None)?;
        for values in &plan.values {
            let most = values.iter().map(|v| most_bytes(v, &scope, &[], &ctx));
            cover.shrink(cover.bytes());
            cover.grow(blank_bytes + most.sum::<u64>())?;
            let mut row = blank.clone();
            for &at in &made {
                row[at] = Value::Uuid(crate::system::new_row_id(given.now));
            }
            for (&at, value) in named.iter().zip(values) {
                row[at] = query::eval(value, &scope, &[], &ctx)?.into_owned();
            }
            let row = row.into_iter().enumerate();
            let row = row.map(|(at, value)| self.settle(at, value, &mut cover));
            let row: Vec<Value> = row.collect::<Result<_>>()?;
            match &conflict {
                Some(OnConflict::DoNothing(on)) => {
                    visible.may_write(&row, changes)?;
                    let visible = hides_rows.then_some(&mut *visible);
                    if self.conflicts(on.as_deref(), &row, changes, visible)? {
                        continue;
                    }
                }
                Some(OnConflict::DoUpdate {
                    columns,
                    assignments,
                }) if columns.iter().all(|&at| row[at] != Value::Null) => {
                    let (filter, bound) = equal(table, columns, &pick(columns, &row));
                    if self.change(
                        assignments,
                        Some(&filter),
                        &bound,
                        changes,
                        partitions,
                        visible,
                    )? > 0
                    {
                        updated += 1;
                        continue;
                    }
                }
                _ => {}
            }
            changes.operation = Some(types::RowOperation::Insert);
            self.put(changes, partitions, visible, (None, None), row, Vec::new())?;
            stored += 1;
        }
        // A statement that stores no row stages no count change, not even one of zero.
        if stored > 0 {
            changes.add_to_row_count(table.id, stored)?;
        }
        Ok(stored as u64 + updated)
    }

    /// Looks for visible conflicting keys before staging any part of the candidate row.
    fn conflicts(
        &self,
        target: Option<&[usize]>,
        row: &[Value],
        read: &dyn Read,
        mut visible: Option<&mut Visible<'_>>,
    ) -> Result<bool> {
        let table = self.table;
        let applies = |columns: &[usize]| target.is_none_or(|on| on == columns);
        if !table.key.is_empty() && applies(&table.key) {
            let values = pick(&table.key, row);
            // A key too long to store cannot match a stored key.
            if crate::store::encoded_len(&values) <= KEY_LIMIT {
                let key = Key::from_values(&values, &[])?;
                let found = match visible.as_deref_mut() {
                    Some(visible) => visible.sees_key(read, &key)?,
                    None => read.contains(table.id, &key)?,
                };
                if found {
                    return Ok(true);
                }
            }
        }
        for index in &self.indexes {
            if applies(&index.columns)
                && index.rule(row)
                && let Some(entry) = index.entry(row)?
                && self.taken_by(read, index, &entry, row, None, visible.as_deref_mut())?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Changes every row that passes `filter`, whose parameters are `params`, by the
    /// assignments of `set`, and returns how many rows passed.
    ///
    /// A large value is read only where the statement reads it: in an assignment, in the
    /// reader's filter, or with an index, a maintained count or a partition key that an assigned
    /// column belongs to. Any other is handed back to the store as the cell it came as.
    fn change(
        &self,
        set: &[(usize, &Expr)],
        filter: Option<&Expr>,
        params: &HashMap<String, Value>,
        changes: &mut ChangeSet,
        partitions: &mut PartitionLimit,
        visible: &mut Visible,
    ) -> Result<u64> {
        changes.operation = Some(types::RowOperation::Update);
        let (table, given) = (self.table, self.given);
        let assigned: Vec<usize> = set.iter().map(|&(at, _)| at).collect();
        let mut needed = vec![false; table.meta.columns.len()];
        for &(_, value) in set {
            query::reads(
                value,
                &crate::query::scope(table),
                given.params,
                &mut needed,
            )?;
        }
        visible.reads(&mut needed);
        let state = self.state(&assigned, &mut needed)?;
        self.needs(&assigned, &mut needed);
        // A row whose unique value is still held by a row this statement has yet to change is
        // taken out and put back last, written whole.
        let mut unique = self.indexes.iter().filter(|index| index.unique);
        if unique.any(|index| index.columns.iter().any(|at| assigned.contains(at))) {
            needed.fill(true);
        }
        let asked = self.asked(filter, params, &assigned, &needed);
        let scope = crate::query::scope(table);
        let mut reserved = given.quota.lease(0, "query")?;
        // The rows taken out, as they are to be: a rule is held to what the statement leaves,
        // so a row that meets one the statement has yet to change is no refusal yet.
        let mut lifted = Vec::new();
        let bytes = |row: &[Value]| {
            let held = row.iter().map(types::heap_bytes).sum::<u64>();
            held + size_of_val(row) as u64
        };
        // New values are worked out from the row as it was.
        let ctx = given.context(given.params).over(&self.values);
        // The row a value is worked out for is held until the next: it is staged or lifted.
        let assign = |old: &[Value], cover: &mut Lease| {
            let most = set.iter().map(|(_, v)| most_bytes(v, &scope, old, &ctx));
            cover.shrink(cover.bytes());
            cover.grow(bytes(old) + most.sum::<u64>())?;
            let mut row = old.to_vec();
            for &(at, value) in set {
                let value = query::eval(value, &scope, old, &ctx)?.into_owned();
                row[at] = self.settle(at, value, cover)?;
            }
            Ok::<_, Error>(row)
        };
        let mut cover = given.quota.lease(0, "write row")?;
        let mut count = 0;
        self.each(&asked, changes, |changes, key, cells| {
            count += 1;
            let (old, mut left) = split(cells);
            // Checked before anything else, so a row this reader may not write is refused even
            // where the statement would leave it as it is.
            visible.may_write(&old, &*changes)?;
            let row = assign(&old, &mut cover)?;
            self.transition(state, &old, &row)?;
            left.retain(|(at, _)| !assigned.contains(at));
            self.queue_propagation(&old, &row, &left, changes)?;
            let (was, mark) = (Some((&key, &*old)), changes.mark());
            match self.put(changes, partitions, visible, (was, None), row, left) {
                Ok(()) => {}
                Err(Error::UniqueViolation { .. }) => {
                    changes.rewind(mark);
                    let streaming = self.part(changes).is_some();
                    let row = (!streaming).then(|| assign(&old, &mut cover));
                    let cells = old.into_iter().map(Cell::Here).collect();
                    let inserted = changes.inserted(table.id, &key);
                    self.remove_entries(changes, Some(partitions), visible, &key, cells)?;
                    changes.lift_row(table.id, &key)?;
                    // Written through, only the key is queued and the row worked out after.
                    let Some(row) = row.transpose()? else {
                        return changes.queue(b'L', table.id, &key);
                    };
                    reserved.grow(bytes(&row) + key.as_bytes().len() as u64)?;
                    reserved.reserve(&mut lifted)?;
                    lifted.push((key, row, inserted));
                }
                Err(other) => return Err(other),
            }
            Ok(())
        })?;
        // Put back, a row is refused only by a row the statement leaves.
        for (key, row, inserted) in lifted {
            reserved.shrink(bytes(&row) + key.as_bytes().len() as u64);
            let at = (None, Some((&key, inserted)));
            self.put(changes, partitions, visible, at, row, Vec::new())?;
        }
        // Only the statement's own lifted keys: a callback's UPDATE finds none after its start.
        let first = changes.first().clone();
        let mut after = [&[b'L'][..], &self.from.to_be_bytes()].concat();
        let mut read = given.quota.peak_lease("lifted row")?;
        while let Some((_, key, _held)) = changes.next_note(b'L', &mut after, given.quota)? {
            let row = first.row(table.id, &key, &mut read)?.expect("a lifted row");
            let width = 0..table.meta.columns.len();
            let (mut old, left) =
                split(width.map(|at| table.cell(&row, at).into_owned()).collect());
            for (at, beside) in left {
                old[at] = first.load(&beside, &mut cover)?;
            }
            // A row from the statement's initial view was already committed.
            let at = (None, Some((&key, false)));
            let row = assign(&old, &mut cover)?;
            self.put(changes, partitions, visible, at, row, Vec::new())?;
            changes.part_full(self.part(changes))?;
        }
        Ok(count)
    }

    /// A write reads the key, each affected index, count and partition key, including the
    /// excluding state. A partition's previous vector is needed here only when the write assigns it.
    fn needs(&self, changed: &[usize], needed: &mut [bool]) {
        let indexes = self.indexes.iter().map(|index| index.columns.as_slice());
        let partitions = self.partitions.iter().map(|(group, _)| {
            let skip_vector = !changed.contains(&group[0]);
            &group[usize::from(skip_vector)..]
        });
        let touched = std::iter::once(self.table.key.as_slice())
            .chain(indexes)
            .chain(partitions)
            .filter(|group| group.iter().any(|at| changed.contains(at)));
        for &at in touched.flatten() {
            needed[at] = true;
        }
        for count in &self.table.rules.counts {
            let columns = self.table.count_columns(count);
            if columns.iter().any(|(at, _)| changed.contains(at)) {
                for &(at, _) in columns {
                    needed[at] = true;
                }
            }
        }
    }

    pub(crate) fn removal_columns(&self) -> Vec<bool> {
        let mut needed = vec![false; self.table.meta.columns.len()];
        let indexes = self.indexes.iter().map(|i| &i.columns);
        for &at in indexes.flatten() {
            needed[at] = true;
        }
        for &(at, _) in self
            .table
            .rules
            .counts
            .iter()
            .flat_map(|c| self.table.count_columns(c))
        {
            needed[at] = true;
        }
        needed
    }

    /// Removes every row that passes `filter` and returns how many did.
    fn delete(
        &self,
        filter: Option<&Expr>,
        keys: Option<(&[Key], bool)>,
        changes: &mut ChangeSet,
        partitions: &mut PartitionLimit,
        visible: &mut Visible,
    ) -> Result<(u64, u64)> {
        // Expiry removes rows by key; only a DELETE statement fires DELETE triggers.
        changes.operation = keys.is_none().then_some(types::RowOperation::Delete);
        let (table, given) = (self.table, self.given);
        // A removed row's values are read only to find its index entries and its counts.
        let needed = self.removal_columns();
        let mut asked = self.asked(filter, given.params, &[], &needed);
        asked.find_by = keys.map_or(asked.find_by, |(keys, _)| FindBy::Keys(keys));
        let parent = keys.is_some_and(|(_, defer)| defer)
            && given.gateway.policy().children(table).next().is_some();
        let (mut count, mut deferred) = (0_i64, 0);
        self.each(&asked, changes, |changes, key, cells| {
            let mark = changes.mark();
            self.remove(changes, Some(partitions), visible, &key, cells)?;
            if parent
                && let Err(err) =
                    check_rows_against_others(changes, given.gateway, given.quota, |each| {
                        each((table.id, &key, None, false))
                    })
            {
                let Error::RowStillReferenced { .. } = err else {
                    return Err(err);
                };
                changes.rewind(mark);
                deferred += 1;
            } else {
                count += 1;
            }
            Ok(())
        })?;
        // A statement that finds no row stages nothing, not even a count change of zero.
        if count > 0 {
            changes.add_to_row_count(table.id, -count)?;
        }
        Ok((count as u64, deferred))
    }

    /// Stages the removal of a row the reader may write, read with the columns of every index
    /// and maintained count, of its entries, and of its place in each count.
    pub(crate) fn remove(
        &self,
        changes: &mut ChangeSet,
        partitions: Option<&mut PartitionLimit>,
        visible: &mut Visible,
        key: &Key,
        cells: Vec<Cell>,
    ) -> Result<()> {
        self.remove_entries(changes, partitions, visible, key, cells)?;
        changes.delete_row(self.table.id, key)
    }

    fn remove_entries(
        &self,
        changes: &mut ChangeSet,
        partitions: Option<&mut PartitionLimit>,
        visible: &mut Visible,
        key: &Key,
        cells: Vec<Cell>,
    ) -> Result<()> {
        let before = Row {
            cells,
            ..Default::default()
        };
        if let Some(partitions) = partitions
            && !self.partitions.is_empty()
        {
            partitions.note(self.table, Some(&before), None, &*changes)?;
        }
        // The values move out of their cells, already counted, into a list of their own.
        let slots = size_of_val(before.cells.as_slice()) as u64;
        let _row = self.given.quota.lease(slots, "deleted row")?;
        let (row, _) = split(before.cells);
        visible.may_write(
            &row,
            match self.part(changes) {
                Some(_) => changes.first(),
                None => &*changes,
            },
        )?;
        self.change_maintained_counts(changes, Some(&row), None)?;
        for index in &self.indexes {
            if let Some(entry) = index.entry(&row)? {
                changes.delete_index(index.id, &entry.key, key)?;
            }
        }
        self.keep(changes)
    }

    /// The key of values that name a row or a group. It is kept whole, so one longer than
    /// `KEY_LIMIT` is refused, under the name `what` gives.
    fn identity(
        &self,
        what: impl FnOnce() -> String,
        values: &[Value],
        ways: &[SortDirection],
    ) -> Result<Key> {
        let bytes = crate::store::encoded_len(values);
        if bytes > KEY_LIMIT {
            return Err(Error::KeyTooLong {
                table: excerpt(&self.table.name),
                key: types::truncate(1024, what()),
                bytes: bytes as u64,
                limit: KEY_LIMIT as u64,
            });
        }
        Key::from_values(values, ways)
    }

    /// Brings a value written into a column to the column's type, and refuses NULL where the
    /// column needs a value, a NOT NULL column and the primary key, and a transaction number
    /// above the transaction's own.
    fn settle(&self, at: usize, value: Value, cover: &mut Lease) -> Result<Value> {
        let column = &self.table.meta.columns[at];
        // A text becomes a JSON tree only once the most the tree can take is counted, and the
        // tree stays counted with its row.
        if let (Value::Text(text), ColumnType::Json) = (&value, column.column_type) {
            cover.grow(types::json_bytes(text.as_bytes()))?;
        }
        let value = typed(&self.table.name, column, value)?;
        if matches!(value, Value::Null) && (!column.nullable || self.table.key.contains(&at)) {
            return Err(Error::ColumnNotNullable {
                table: excerpt(&self.table.name),
                column: excerpt(&column.name),
            });
        }
        let own = self.given.number;
        match value {
            Value::TxId(TxId(value)) if value > own.0 => {
                Err(Error::TxIdOutOfRange { value, max: own.0 })
            }
            value => Ok(value),
        }
    }

    /// Stages a row with its entry in every index, once the reader may write it (`change` has
    /// checked the row it was) and its key and its unique values are found free in what the
    /// change set shows. An UPDATE that would give the row another key is refused.
    ///
    /// `was` is the key and the values the row had, for an UPDATE, with NULL for each large
    /// value that was not read; `left` holds those of them the statement did not assign, which
    /// go back to the store as they came. What the row keeps from before is its own and is
    /// not looked up, and an entry whose values stay is left alone. A row taken out goes back
    /// under its key (`kept`), and a table with no primary key keeps a new row under the next
    /// row number.
    fn put(
        &self,
        changes: &mut ChangeSet,
        partitions: &mut PartitionLimit,
        visible: &mut Visible,
        (was, kept): (Option<(&Key, &[Value])>, Option<Lifted<'_>>),
        mut row: Vec<Value>,
        left: Vec<(usize, Beside)>,
    ) -> Result<()> {
        let table = self.table;
        // A vector in a column that keeps one byte a number is replaced by its reduced form,
        // whose scale and codes go to the store with the row; held until the row is staged.
        let mut compact = Vec::new();
        let mut held = self.given.quota.lease(0, "query")?;
        for &at in &self.reduced {
            let Value::Vector(vector) = &row[at] else {
                continue;
            };
            held.grow(5 * vector.len() as u64)?;
            if let Some(reduced) = Reduced::of(vector) {
                row[at] = Value::Vector(reduced.numbers());
                let (scale, codes) = (reduced.scale, reduced.codes);
                held.reserve(&mut compact)?;
                compact.push(Compact { at, scale, codes });
            }
        }
        visible.may_write(&row, &*changes)?;
        let edge = self.edge(was, &row)?;
        // True when the row is new or has another value in one of these columns.
        let differs = |columns: &[usize]| {
            was.is_none_or(|(_, old)| columns.iter().any(|&at| row[at] != old[at]))
        };
        let key = match (was, kept) {
            (Some((key, old)), _) => {
                self.same_key(old, &row)?;
                key.clone()
            }
            (None, Some((key, _))) => key.clone(),
            // The transaction's own number, which no other is given, and its count of such rows.
            _ if table.key.is_empty() => {
                let made = [self.given.number.0, changes.next_row_number()];
                Key::from_values(&made.map(|number| Value::Int64(number as i64)), &[])?
            }
            // No directions: a row's key is encoded ascending.
            _ => self.identity(|| "primary key".to_owned(), &pick(&table.key, &row), &[])?,
        };
        // A new row: the transaction must find no row at this key.
        let new_key = was.is_none();
        if new_key && changes.contains(table.id, &key)? {
            return Err(self.violation(&table.key, &row));
        }
        self.change_maintained_counts(changes, was.map(|(_, old)| old), Some(&row))?;
        for index in &self.indexes {
            if !differs(&index.columns) {
                continue;
            }
            let entry = index.entry(&row)?;
            if index.rule(&row)
                && let Some(entry) = &entry
                && self.taken(&*changes, index, entry, &row, &key)?
            {
                return Err(self.violation(&index.columns, &row));
            }
            if let Some((_, old)) = was
                && let Some(old) = index.entry(old)?
            {
                changes.delete_index(index.id, &old.key, &key)?;
            }
            if let Some(entry) = entry {
                changes.put_index(index.id, entry, key.clone())?;
            }
        }
        if self.partitions.iter().any(|(group, _)| differs(group)) {
            for (group, end) in &self.partitions {
                let at = group[0];
                let present = row[at] != Value::Null || left.iter().any(|(slot, _)| *slot == at);
                if present && differs(group) {
                    let vector = || table.meta.columns[at].name.clone();
                    self.identity(vector, &pick(&group[1..*end], &row), &[])?;
                }
            }
            // The row as it was read: a statement that reaches here read all of it that the
            // tally looks at.
            let before = was.map(|(_, old)| Row {
                cells: join_cells(old.to_vec(), &left),
                ..Default::default()
            });
            partitions.note(table, before.as_ref(), Some((&row, &left)), &*changes)?;
        }
        let inserted = match was {
            Some(_) => changes.inserted(table.id, &key),
            None => kept.is_none_or(|(_, inserted)| inserted),
        };
        let cells = join_cells(row, &left);
        self.keep(changes)?;
        // A row taken out and put back is no new row.
        let new_key = new_key && kept.is_none();
        changes.put_row(table.id, key, cells, compact, new_key, inserted)?;
        self.acyclic(&*changes, edge)
    }

    fn keep(&self, changes: &mut ChangeSet) -> Result<()> {
        let meta = &self.table.meta;
        if meta.immutable || meta.history == Some(types::History::CurrentOnly) {
            return Ok(());
        }
        changes.keep_versions(self.table.id, meta.retain.is_none())
    }

    /// True when a row other than `own` holds the values `row` has in the index's columns.
    ///
    /// An entry that holds a cut value says only that such a row may be there: the rows are
    /// then read through the table source and compared by their values.
    fn taken(
        &self,
        read: &dyn Read,
        index: &Index,
        entry: &Entry,
        row: &[Value],
        own: &Key,
    ) -> Result<bool> {
        self.taken_by(read, index, entry, row, Some(own), None)
    }

    fn taken_by(
        &self,
        read: &dyn Read,
        index: &Index,
        entry: &Entry,
        row: &[Value],
        own: Option<&Key>,
        mut visible: Option<&mut Visible<'_>>,
    ) -> Result<bool> {
        let mut seen = |key: &Key| match visible.as_deref_mut() {
            Some(visible) => visible.sees_key(read, key),
            None => Ok(true),
        };
        let at = Bound::Included(&entry.key);
        let mut others = read
            .index(index.id, at, at, false)?
            .filter(|found| !matches!(found, Ok(found) if Some(&found.1) == own));
        if entry.cut.is_none() {
            for found in others {
                if seen(&found?.1)? {
                    return Ok(true);
                }
            }
            return Ok(false);
        }
        if others.next().transpose()?.is_none() {
            return Ok(false);
        }
        drop(others);
        let (filter, bound) = equal(self.table, &index.columns, &pick(&index.columns, row));
        let needed = vec![false; row.len()];
        let raw = self.asked(Some(&filter), &bound, &[], &needed).raw();
        let Some((rows, _held)) = raw.rows(None, read, self.given.quota)? else {
            return Ok(false);
        };
        for (key, _) in rows.iter().filter(|(key, _)| Some(key) != own) {
            if seen(key)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Refuses a changed row whose key is no longer the one it had, naming the first column of
    /// the key that differs.
    fn same_key(&self, old: &[Value], row: &[Value]) -> Result<()> {
        let mut key = self.table.key.iter();
        let Some(&at) = key.find(|&&at| !commit::same(&old[at], &row[at])) else {
            return Ok(());
        };
        let each: Vec<_> = pick(&self.table.key, old).chunks(1).map(shown).collect();
        Err(Error::ImmutablePrimaryKey {
            table: excerpt(&self.table.name),
            column: excerpt(&self.table.meta.columns[at].name),
            key: listed(&each),
            new_value: shown(&row[at..=at]).into(),
            help: if self.upsert {
                KeyHelp::LeaveOutOfSet
            } else {
                KeyHelp::DeleteAndInsert
            },
        })
    }

    /// The refusal of a row whose values in `columns`, its key or a unique rule's, another row
    /// holds: the columns are named between commas.
    fn violation(&self, columns: &[usize], row: &[Value]) -> Error {
        let names: Vec<&str> = (columns.iter())
            .map(|&at| &*self.table.meta.columns[at].name)
            .collect();
        Error::UniqueViolation {
            table: excerpt(&self.table.name),
            column: listed(&names),
            key: shown(&pick(columns, row)),
        }
    }
}

impl Index<'_> {
    /// The row's entry in this index, if it has one.
    fn entry(&self, row: &[Value]) -> Result<Option<Entry>> {
        self.table.entry(self.at, &pick(&self.columns, row))
    }

    /// Whether its unique rule holds the row: a NULL in any column of the rule takes it out.
    fn rule(&self, row: &[Value]) -> bool {
        self.unique && !self.columns.iter().any(|&at| row[at] == Value::Null)
    }
}

/// The values a row has in these columns, in this order.
fn pick(columns: &[usize], row: &[Value]) -> Vec<Value> {
    columns.iter().map(|&at| row[at].clone()).collect()
}
