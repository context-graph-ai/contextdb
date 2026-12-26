//! A VECTOR column as declared: what each clause may say, and what holds when it says nothing.

use super::Quantization;
use crate::sql::ast::{self, CompactionClause};
use crate::store::VectorId;
use crate::types::{
    ColumnDef, ColumnType, Error, Result, VectorIndexRef, VectorSearchMode, excerpt,
};
use crate::user_texts::{Quantity, Takes};

pub(super) const MAX_VECTOR_DIMENSIONS: usize = 65_536;
/// The largest of the numbers that are kept in four bytes.
const MOST: u64 = u32::MAX as u64;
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

/// What the table keeps about the VECTOR column `declared`, or the refusal of a clause of it
/// that cannot stand. `columns` is every column of the table.
pub(super) fn vector_column(
    table: &str,
    declared: &ast::ColumnDef,
    columns: &[ColumnDef],
) -> Result<VectorColumn> {
    let index = VectorIndexRef {
        table: table.to_owned(),
        column: declared.name.clone(),
    };
    let refused = |option, value: &dyn std::fmt::Display, takes| Error::InvalidVectorOption {
        index: Box::new(index.clone()),
        option,
        value: excerpt(value),
        takes,
    };
    // A number of 1 or more, and what else may stand in its place.
    let number = |option, written: &str, most, instead: Option<Takes>| -> Result<u64> {
        let quantity = Quantity::Count { least: 1, most };
        let number = written.parse().ok().filter(|n| quantity.holds(*n));
        number.ok_or_else(|| {
            let takes = Some(Takes::Quantity { quantity }).into_iter();
            refused(option, &written, takes.chain(instead).collect())
        })
    };
    if let ColumnType::Vector(dimensions) = declared.data_type {
        let most = MAX_VECTOR_DIMENSIONS as u64;
        let quantity = Quantity::Count { least: 1, most };
        if !quantity.holds(dimensions as u64) {
            let takes = vec![Takes::Quantity { quantity }];
            return Err(refused("VECTOR dimensions", &dimensions, takes));
        }
    }
    partition_key(&index, declared, columns)?;
    let max_partitions = match &declared.vector.max_partitions {
        Some(_) if declared.vector.partition_key.is_empty() => {
            return Err(Error::MaxPartitionsWithoutKey { index });
        }
        Some(written) => Some(number("MAX_PARTITIONS", written, MOST, None)? as u32),
        None => None,
    };
    let written = declared.vector.quantization.as_deref();
    let quantization = match written.map(str::to_ascii_uppercase).as_deref() {
        None | Some("F32") => Quantization::F32,
        Some("SQ8") => Quantization::Sq8,
        Some("SQ4") => return Err(Error::Sq4NotSupported),
        Some(_) => {
            let takes = ["'F32'", "'SQ8'"].map(|word| Takes::Word { word });
            let written = written.unwrap_or_default();
            return Err(refused("quantization", &written, takes.to_vec()));
        }
    };
    let default = Some(Takes::NoClause);
    let threshold = declared.vector.indexing_threshold.as_ref();
    let threshold = threshold.map(|n| number("INDEXING_THRESHOLD", n, u64::MAX, default));
    let probes = declared.vector.probes.as_ref();
    let probes = probes.map(|n| number("PROBES", n, MOST, default));
    let percent = |option, written: &Option<String>| {
        let percent = written.as_ref().map(|n| number(option, n, 100, None));
        Ok::<_, Error>(percent.transpose()?.map(|percent| percent as u8))
    };
    let compaction = match &declared.vector.compaction {
        None => None,
        Some(CompactionClause::None) => Some(Compaction::None),
        Some(CompactionClause::Percent { change, tombstone }) => Some(Compaction::Percent {
            change: percent("CHANGE_PERCENT", change)?,
            tombstone: percent("TOMBSTONE_PERCENT", tombstone)?,
        }),
    };
    Ok(VectorColumn {
        id: VectorId(0),
        column: declared.name.clone(),
        partition_key: declared.vector.partition_key.clone(),
        max_partitions,
        search_mode: declared.vector.search_mode,
        indexing_threshold: threshold.transpose()?,
        probes: probes.transpose()?.map(|probes| probes as u32),
        compaction,
        quantization,
    })
}

/// Checks the PARTITION_KEY of the VECTOR column `declared`.
fn partition_key(
    index: &VectorIndexRef,
    declared: &ast::ColumnDef,
    columns: &[ColumnDef],
) -> Result<()> {
    let key = &declared.vector.partition_key;
    for (at, name) in key.iter().enumerate() {
        let column = columns.iter().find(|column| column.name == *name);
        let index = || index.clone();
        return Err(match column {
            _ if key[..at].contains(name) => Error::PartitionColumnTwice { index: index() },
            _ if *name == declared.name => Error::PartitionByItself { index: index() },
            None => Error::PartitionColumnNotFound { index: index() },
            // Two values of a key column are one partition or they are not: a REAL has two
            // zeros and a NaN, and JSON and VECTOR values have no order to be keyed by.
            Some(ColumnDef {
                column_type: ColumnType::Real | ColumnType::Json | ColumnType::Vector(_),
                ..
            }) => Error::PartitionColumnType { index: index() },
            // The primary key column holds no NULL, written NOT NULL or not.
            Some(column) if column.nullable && !column.primary_key => {
                Error::PartitionColumnNullable { index: index() }
            }
            Some(_) => continue,
        });
    }
    Ok(())
}
