//! The answer that a program gets, and the bytes its rows and columns take.

use std::fmt;

use super::{Gateway, Reader};
use crate::memory::{Lease, Quota};
use crate::store::Read;
use crate::types::{Result, Value};

/// What a statement returned: the column names and rows of a SELECT, or the number of rows a
/// write affected. Its rows stay counted against the memory limit until it is dropped.
pub struct QueryResult {
    pub(super) report: bool,
    pub(super) columns: Vec<String>,
    pub(super) rows: Vec<Vec<Value>>,
    pub(super) rows_affected: u64,
    pub(super) rows_examined: u64,
    pub(super) pages: Option<(u64, u64)>,
    pub(super) distance_evaluations: u64,
    pub(super) peak_bytes: Option<u64>,
    /// Never read: held so that the memory the rows take stays counted against the limit, and
    /// dropping it with the result gives that memory back.
    pub(super) _lease: Option<Lease>,
}

impl fmt::Debug for QueryResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueryResult")
            .field("columns", &self.columns)
            .field("rows", &self.rows)
            .field("rows_affected", &self.rows_affected)
            .field("rows_examined", &self.rows_examined)
            .field("distance_evaluations", &self.distance_evaluations)
            .field("peak_bytes", &self.peak_bytes)
            .finish_non_exhaustive()
    }
}

impl QueryResult {
    /// Whether this report is rendered one field per line.
    pub fn is_report(&self) -> bool {
        self.report
    }
    /// The column names of a SELECT, in order; empty for a write.
    pub fn columns(&self) -> &[String] {
        &self.columns
    }

    /// The rows of a SELECT, each a list of values in column order; empty for a write.
    pub fn rows(&self) -> &[Vec<Value>] {
        &self.rows
    }

    /// How many rows a write changed; zero for a SELECT.
    pub fn rows_affected(&self) -> u64 {
        self.rows_affected
    }

    /// How many stored rows the statement read that you may know of, including reads for
    /// writes. For a narrowed handle those are the rows it asked for and may see; any other
    /// handle is given every row read, those read for the table's rules among them. The same
    /// on every run over the same store: a whole-table `COUNT(*)` reads none, a lookup by key
    /// reads one. Speed is guarded in tests by this number, never by a time.
    pub fn rows_examined(&self) -> u64 {
        self.rows_examined
    }

    /// The pages a read session found in its cache and the pages it read from the file, as
    /// Postgres counts hits and reads; the counts are per statement, not summed over the session.
    /// `None` where no read session counted them, and on a handle [`QueryResult::peak_bytes`] is
    /// withheld from: both move with rows it may not see.
    pub fn pages(&self) -> Option<(u64, u64)> {
        self.pages
    }

    /// How many distance evaluations a similarity search made to produce this result: the
    /// group centroids it compared with the vector searched for, the binary codes it estimated, the
    /// stored vectors it screened through their one-byte copies, and the rows whose distance
    /// it worked out. An exact count, the same on every run over the same store, and zero for
    /// any other statement. A narrowed reader counts only visible rows compared. A search that
    /// used the index usually made fewer than the same search under `USE VECTOR EXACT`, and can
    /// make more: where it leaves few groups out, or
    /// goes over its binary codes again because rows were turned away, the binary codes it estimates
    /// come to more than the stored vectors EXACT screens.
    pub fn distance_evaluations(&self) -> u64 {
        self.distance_evaluations
    }

    /// The highest charged bytes while this statement ran; withheld on a narrowed handle.
    /// Reads measure their statement leases; writes measure the handle's total.
    pub fn peak_bytes(&self) -> Option<u64> {
        self.peak_bytes
    }

    /// This result with the peak of `quota`, which only an administrator is given, as the pages.
    pub(crate) fn measured(mut self, quota: &Quota, reader: &Reader) -> Self {
        let peak = Some(quota.peak_bytes());
        (self.peak_bytes, self.pages) = match reader.is_admin() {
            true => (peak, self.pages),
            false => (None, None),
        };
        self
    }

    pub(crate) fn answer(columns: Vec<String>, rows: Vec<Vec<Value>>, held: Lease) -> Self {
        QueryResult {
            columns,
            rows,
            _lease: Some(held),
            ..Self::affected(0)
        }
    }

    /// The result of a write that changed `rows` rows.
    pub(crate) fn affected(rows: u64) -> QueryResult {
        QueryResult {
            columns: Vec::new(),
            rows: Vec::new(),
            rows_affected: rows,
            rows_examined: 0,
            pages: None,
            distance_evaluations: 0,
            peak_bytes: Some(0),
            report: false,
            _lease: None,
        }
    }
}

/// What a read hands out once all its work is done, unless an erasure cut its view off first.
pub(crate) fn handed<T>(result: Result<T>, view: Option<&crate::store::View>) -> Result<T> {
    view.map_or(Ok(()), Read::valid)?;
    result
}

pub(crate) fn result_row(
    row: &[Value],
    held: Option<&mut Lease>,
    gateway: Option<Gateway<'_>>,
) -> Result<()> {
    let bytes = row_overhead(row.len()) + row.iter().map(crate::types::heap_bytes).sum::<u64>();
    if let Some(held) = held {
        held.grow(bytes)?;
    }
    gateway.map_or(Ok(()), |gateway| gateway.result_row(bytes))
}

pub(super) fn columns_bytes(slots: usize, strings: impl Iterator<Item = usize>) -> u64 {
    (slots * size_of::<String>() + strings.sum::<usize>()) as u64
}

/// The memory a row of this many values takes before any text, JSON or vector in it.
pub(crate) fn row_overhead(values: usize) -> u64 {
    (size_of::<Vec<Value>>() + values * size_of::<Value>()) as u64
}
