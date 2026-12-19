//! The partitions a transaction's statements have made and emptied so far, so that the INSERT
//! or UPDATE that would give a column one partition too many is refused when it runs.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;

use super::directory;
use crate::memory::{Lease, Quota};
use crate::schema::{Catalog, Table, VectorColumn};
use crate::store::{Cell, Key, Read, Row, StagedValues, VectorId, VectorNumber};
use crate::types::{Error, Result, Value};

/// A transaction's live vector counts by partition key and partition totals by column.
/// Each count starts from the transaction's snapshot and follows its staged rows.
/// [`super::track_unindexed`] counts again at commit against the latest snapshot.
pub(crate) struct Tally {
    /// Live vectors under each key tuple a statement has touched.
    live: BTreeMap<(VectorId, Key), u64>,
    /// Live partitions of each column a statement has touched.
    partitions: BTreeMap<VectorId, u64>,
    /// What the statement that is running has noted, in order, so that it can be undone.
    noted: Vec<Note>,
    notes: Lease,
    reserved: Lease,
}

/// One vector that a statement put under a key tuple or took from it.
struct Note {
    place: (VectorId, Key),
    /// True for a vector put under the tuple, false for one taken from it.
    arrived: bool,
    /// True when the tuple had no vector until this one arrived.
    began: bool,
}

/// Puts one vector under a key tuple, or takes one from it, and keeps the column's number of
/// partitions in step. True when the tuple had none and now has one.
fn shift(live: &mut u64, partitions: &mut u64, arrives: bool) -> Option<bool> {
    let delta = if arrives { 1 } else { -1 };
    let next = live.checked_add_signed(delta)?;
    let boundary = *live == 0 || next == 0;
    *partitions = partitions.checked_add_signed(if boundary { delta } else { 0 })?;
    *live = next;
    Some(arrives && boundary)
}

impl Tally {
    /// The tally of a transaction that has staged nothing.
    pub(crate) fn new(quota: &Quota) -> Result<Tally> {
        Ok(Tally {
            live: BTreeMap::new(),
            partitions: BTreeMap::new(),
            noted: Vec::new(),
            notes: quota.lease(0, "partition notes")?,
            reserved: quota.lease(0, "transaction")?,
        })
    }

    /// Counts the departures and arrivals of a staged row in partitioned VECTOR columns.
    /// An insert has no `before`, a delete has no `after`, and a vector that stays under the
    /// same tuple changes no count. `read` supplies the initial counters and any beside cells.
    pub(crate) fn note(
        &mut self,
        table: &Table,
        before: Option<&Row>,
        after: Option<StagedValues<'_>>,
        read: &dyn Read,
    ) -> Result<()> {
        for column in &table.vectors {
            if column.partition_key.is_empty() {
                continue;
            }
            let (left, entered) = tuples(table, column, before, after, read, &mut self.reserved)?;
            if left == entered {
                continue;
            }
            for (tuple, arrived) in [(left, false), (entered, true)] {
                if let Some(tuple) = tuple {
                    self.count((column, tuple), arrived, read)?;
                }
            }
        }
        Ok(())
    }

    /// Counts one vector more under a key tuple, or one fewer, and notes it. The column's
    /// partitions and the tuple's vectors are read from the committed moment the first time.
    fn count(&mut self, at: (&VectorColumn, Key), arrived: bool, read: &dyn Read) -> Result<()> {
        let (col, place) = (at.0, (at.0.id, at.1));
        let (vector, tuple) = (place.0, &place.1);
        self.notes.room(&mut self.noted, usize::MAX)?;
        self.notes.grow(tuple.as_bytes().len() as u64 + 16)?;
        let node = crate::memory::node::<((VectorId, Key), u64)>();
        self.reserved.grow(
            tuple.as_bytes().len() as u64 + node * if self.live.is_empty() { 4 } else { 1 },
        )?;
        let partitions = match self.partitions.entry(vector) {
            Entry::Occupied(counted) => counted.into_mut(),
            Entry::Vacant(first) => {
                self.reserved
                    .grow(crate::memory::node::<(VectorId, u64)>() * 4)?;
                first.insert(read.vector_number(VectorNumber::Partitions(vector))?)
            }
        };
        let live = match self.live.entry(place.clone()) {
            Entry::Occupied(counted) => {
                self.reserved.shrink(tuple.as_bytes().len() as u64 + node);
                counted.into_mut()
            }
            Entry::Vacant(first) => {
                let partition = directory::partition(read, col, tuple)?;
                first.insert(partition.map_or(0, |partition| partition.live))
            }
        };
        // A vector leaves a tuple that has one, in a column that has a partition.
        if !arrived && (*live == 0 || *partitions == 0) {
            return Err(read.damaged(directory::SHORT));
        }
        let began = shift(live, partitions, arrived)
            .ok_or_else(|| read.damaged("a vector partition count is out of range"))?;
        self.noted.push(Note {
            place,
            arrived,
            began,
        });
        Ok(())
    }

    /// Keeps a statement's tally once its new partitions fit. On refusal the caller rewinds it.
    pub(crate) fn settle(&mut self, catalog: &Catalog) -> Result<()> {
        let began = self.noted.iter().filter(|note| note.began);
        for (table, column) in began.filter_map(|note| catalog.vector(note.place.0)) {
            let partitions = self.partitions.get(&column.id).copied().unwrap_or(0);
            if let Some(limit) = column.limit()
                && partitions > u64::from(limit)
            {
                return Err(Error::VectorPartitionLimitExceeded {
                    index: table.vector_ref(column),
                    max_partitions: limit,
                });
            }
        }
        self.noted = Vec::new();
        self.notes.shrink(self.notes.bytes());
        Ok(())
    }

    /// Rewinds the running statement's partition counts on refusal.
    pub(crate) fn forget(&mut self) {
        while let Some(note) = self.noted.pop() {
            if let Some(live) = self.live.get_mut(&note.place)
                && let Some(partitions) = self.partitions.get_mut(&note.place.0)
            {
                shift(live, partitions, !note.arrived).expect("a recorded change is reversible");
            }
        }
        self.noted = Vec::new();
        self.notes.shrink(self.notes.bytes());
    }
}

/// Where a column that a table's declaration names is in a row of the table.
pub(super) fn position(table: &Table, name: &str, read: &dyn Read) -> Result<usize> {
    table
        .column(name)
        .map_err(|_| read.damaged("a VECTOR column or its PARTITION_KEY names no column"))
}

/// A row's partition before and after staging. An absent row, NULL vector or excluded state
/// has no tuple. The tuple holds the ascending key values, or no values for an unpartitioned
/// column. Beside cells are loaded only for the key and state.
pub(super) fn tuples(
    table: &Table,
    column: &VectorColumn,
    before: Option<&Row>,
    after: Option<StagedValues<'_>>,
    read: &dyn Read,
    held: &mut Lease,
) -> Result<(Option<Key>, Option<Key>)> {
    let at = |name: &str| position(table, name, read);
    let vector = at(&column.column)?;
    let excluded = &table.rules.exclude_vector_states;
    let state = table
        .meta
        .state_machine
        .as_ref()
        .filter(|_| !excluded.is_empty())
        .map(|machine| at(&machine.column))
        .transpose()?;
    let keys = column
        .partition_key
        .iter()
        .map(|name| at(name))
        .collect::<Result<Vec<_>>>()?;
    let mut tuple = |load: &dyn Fn(usize, &mut Lease) -> Result<Value>| {
        let mut held = held.split(0);
        if let Some(at) = state
            && matches!(load(at, &mut held)?, Value::Text(s) if excluded.contains(&s))
        {
            return Ok(None);
        }
        let values = keys
            .iter()
            .map(|&at| load(at, &mut held))
            .collect::<Result<Vec<_>>>()?;
        Key::from_values(&values, &[]).map(Some)
    };
    let mut was = None;
    if let Some(row) = before
        && !matches!(*table.cell(row, vector), Cell::Here(Value::Null))
    {
        was = tuple(&|at, held| match &*table.cell(row, at) {
            Cell::Here(value) => Ok(value.clone()),
            Cell::Beside(beside) => read.load(beside, held),
        })?;
    }
    let mut is = None;
    if let Some((values, left)) = after
        && (values[vector] != Value::Null || left.iter().any(|(at, _)| *at == vector))
    {
        is = tuple(
            &|at, held| match left.iter().find(|(slot, _)| *slot == at) {
                Some((_, beside)) => read.load(beside, held),
                None => Ok(values[at].clone()),
            },
        )?;
    }
    Ok((was, is))
}
