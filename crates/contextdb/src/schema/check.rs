//! Checking a declaration: what CREATE TABLE and CREATE INDEX may say, and the table each gives.

use super::{Catalog, Compaction, Quantization, RESERVED_PREFIXES, Table, VectorColumn, rules};
use crate::memory::Quota;
use crate::sql::ast::{self, CompactionClause, Expr};
use crate::sql::not_carried;
use crate::sql::plan::{CreateIndexPlan, CreateTablePlan};
use crate::store::{IndexId, TableId, VectorId};
use crate::types::{
    ColumnDef, ColumnDefault, ColumnType, Error, IndexDecl, Result, SortDirection, TableMeta,
    Value, VectorIndexRef, VectorPartitionDeclarationIssue as PartitionIssue,
    VectorPolicyDeclarationIssue as PolicyIssue,
};

pub(super) const MAX_VECTOR_DIMENSIONS: usize = 65_536;

pub(super) fn allocate_id(next: &mut u32) -> Result<u32> {
    let following = next.checked_add(1).ok_or_else(exhausted)?;
    Ok(std::mem::replace(next, following))
}

fn exhausted() -> Error {
    invalid("the store has exhausted its schema numbers".into())
}

pub(super) fn invalid(reason: String) -> Error {
    Error::SchemaInvalid { reason }
}

/// Checks a table declaration; its identity is assigned when the declaration is staged.
pub(super) fn new_table(
    create: &CreateTablePlan,
    catalog: Option<&Catalog>,
    quota: &Quota,
) -> Result<Table> {
    let table = &create.name;
    let mut columns: Vec<ColumnDef> = Vec::with_capacity(create.columns.len());
    for declared in &create.columns {
        if columns.iter().any(|earlier| earlier.name == declared.name) {
            return Err(invalid(format!(
                "table '{table}' declares the column '{}' twice",
                declared.name
            )));
        }
        columns.push(column(table, declared)?);
    }
    // One key to a table: written with one column, or as an element of the table.
    let key = columns.iter().filter(|column| column.primary_key);
    let mut key: Vec<String> = key.map(|column| column.name.clone()).collect();
    if key.len() + usize::from(!create.primary_key.is_empty()) > 1 {
        return Err(invalid(format!(
            "table '{table}' declares more than one PRIMARY KEY: write one, over one column or \
             several"
        )));
    }
    key.extend(create.primary_key.iter().cloned());
    for column in columns
        .iter_mut()
        .filter(|column| key.contains(&column.name))
    {
        column.primary_key = true;
    }

    let options = &create.options;
    let mut meta = TableMeta {
        columns,
        unique_constraints: create.unique_constraints.clone(),
        indexes: Vec::new(),
        immutable: options.immutable,
        state_machine: options.state_machine.clone(),
        dag: options.dag.clone(),
        retain: options.retain.clone(),
        history: options.history,
        sync: options.sync,
        conflict: options.conflict,
        kept_counts: options.kept_counts.clone(),
        ..Default::default()
    };
    // The index behind the key, then behind each UNIQUE column, then behind each UNIQUE rule.
    // The key's index already keeps the key column unique.
    let unique = create
        .columns
        .iter()
        .filter(|c| c.unique && (key.len() != 1 || !key.contains(&c.name)));
    let rules = create.unique_constraints.iter().cloned();
    let behind = (!key.is_empty())
        .then(|| ("__pk_", key.clone()))
        .into_iter()
        .chain(unique.map(|c| ("__unique_", vec![c.name.clone()])))
        .chain(rules.map(|rule| ("__unique_", rule)));
    for (prefix, rule) in behind {
        let name = format!("{prefix}{}", rule.join("_"));
        engine_index(table, &mut meta, name, rule, true)?;
    }
    let rules = rules::of(create, &mut meta, catalog, quota)?;
    let position = |name: &String| meta.columns.iter().position(|column| column.name == *name);
    let key = key.iter().filter_map(position).collect();
    let vectors = create
        .columns
        .iter()
        .filter(|c| matches!(c.data_type, ColumnType::Vector(_)))
        .map(|c| vector_column(table, c, &meta.columns))
        .collect::<Result<_>>()?;
    Ok(Table {
        id: TableId(0),
        stored: 0,
        heap: 0,
        name: table.clone(),
        index_ids: Vec::new(),
        vectors,
        key,
        key_is_element: !create.primary_key.is_empty(),
        missing: vec![Value::Null; meta.columns.len()],
        meta,
        rules,
        shapes: Vec::new().into(),
    })
}

/// Gives the table an index the engine makes for itself, under `plain` or, when a rule before
/// it spelt the same name (`a_b`, and `a` with `b`), under that name and a number.
pub(super) fn engine_index(
    table: &str,
    meta: &mut TableMeta,
    plain: String,
    columns: Vec<String>,
    rule: bool,
) -> Result<()> {
    let mut name = plain.clone();
    let mut copy = 1;
    while meta.indexes.iter().any(|other| other.name == name) {
        copy += 1;
        name = format!("{plain}_{copy}");
    }
    let columns = columns
        .into_iter()
        .map(|column| (column, SortDirection::Asc));
    let index = IndexDecl {
        name,
        columns: columns.collect(),
        json_path: Vec::new(),
    };
    check_columns(table, meta, &index, rule)?;
    meta.indexes.push(index);
    Ok(())
}

/// What the table keeps about the VECTOR column `declared`, or the refusal of a clause of it
/// that cannot stand. `columns` is every column of the table.
fn vector_column(
    table: &str,
    declared: &ast::ColumnDef,
    columns: &[ColumnDef],
) -> Result<VectorColumn> {
    let index = VectorIndexRef {
        table: table.to_owned(),
        column: declared.name.clone(),
    };
    let policy = |issue| Error::InvalidVectorPolicyDeclaration {
        index: index.clone(),
        issue,
    };
    match declared.data_type {
        ColumnType::Vector(0) => return Err(policy(PolicyIssue::DimensionsNotPositive)),
        ColumnType::Vector(n) if n > MAX_VECTOR_DIMENSIONS => {
            return Err(invalid(format!(
                "column '{table}.{}' exceeds the maximum of {MAX_VECTOR_DIMENSIONS} vector dimensions",
                declared.name
            )));
        }
        _ => {}
    }
    let max_partitions = partitions(declared, columns).map_err(|issue| {
        Error::InvalidVectorPartitionDeclaration {
            index: index.clone(),
            issue,
        }
    })?;
    let written = declared.vector.quantization.as_deref();
    let quantization = match written.map(str::to_ascii_uppercase).as_deref() {
        None | Some("F32") => Quantization::F32,
        Some("SQ8") => Quantization::Sq8,
        Some("SQ4") => {
            let instead = "write 'SQ8' to store one byte a component, or leave the clause out to \
                           store each vector as given";
            return Err(not_carried("WITH (quantization = 'SQ4')", instead));
        }
        Some(_) => {
            let member = "quantization";
            return Err(policy(PolicyIssue::InvalidMember { member }));
        }
    };
    let indexing_threshold = match &declared.vector.indexing_threshold {
        None => None,
        Some(written) => match written.parse::<u64>() {
            Ok(at) if at > 0 => Some(at),
            Err(_) if !written.starts_with('-') => {
                return Err(policy(PolicyIssue::IndexingThresholdOutOfRange));
            }
            _ => return Err(policy(PolicyIssue::IndexingThresholdNotPositive)),
        },
    };
    let probes = match declared.vector.probes.as_deref().map(str::parse::<u32>) {
        Some(Ok(n @ 1..)) => Some(n),
        None => None,
        Some(_) => return Err(policy(PolicyIssue::ProbesNotPositive)),
    };
    let percent = |written: &Option<String>| match written {
        None => Ok(None),
        Some(written) => match written.parse::<u8>() {
            Ok(percent @ 1..=100) => Ok(Some(percent)),
            _ => Err(policy(PolicyIssue::CompactionPercentOutOfRange)),
        },
    };
    let compaction = match &declared.vector.compaction {
        None => None,
        Some(CompactionClause::None) => Some(Compaction::None),
        Some(CompactionClause::Percent { change, tombstone }) => Some(Compaction::Percent {
            change: percent(change)?,
            tombstone: percent(tombstone)?,
        }),
    };
    Ok(VectorColumn {
        id: VectorId(0),
        column: declared.name.clone(),
        partition_key: declared.vector.partition_key.clone(),
        max_partitions,
        search_mode: declared.vector.search_mode,
        indexing_threshold,
        probes,
        compaction,
        quantization,
    })
}

/// Checks the PARTITION_KEY and the MAX_PARTITIONS of a VECTOR column and gives the limit it
/// declares, `None` when it declares none.
fn partitions(
    declared: &ast::ColumnDef,
    columns: &[ColumnDef],
) -> std::result::Result<Option<u32>, PartitionIssue> {
    let key = &declared.vector.partition_key;
    for (at, name) in key.iter().enumerate() {
        let column = columns.iter().find(|column| column.name == *name);
        let issue = match column {
            _ if key[..at].contains(name) => PartitionIssue::DuplicatePartitionKeyColumn,
            _ if *name == declared.name => PartitionIssue::VectorColumnInPartitionKey,
            None => PartitionIssue::UnknownPartitionKeyColumn,
            // Two values of a key column are one partition or they are not: a REAL has two
            // zeros and a NaN, and JSON and VECTOR values have no order to be keyed by.
            Some(ColumnDef {
                column_type: ColumnType::Real | ColumnType::Json | ColumnType::Vector(_),
                ..
            }) => PartitionIssue::UnsupportedPartitionKeyColumnType,
            // The primary key column holds no NULL, written NOT NULL or not.
            Some(column) if column.nullable && !column.primary_key => {
                PartitionIssue::NullablePartitionKeyColumn
            }
            Some(_) => continue,
        };
        return Err(issue);
    }
    let Some(written) = &declared.vector.max_partitions else {
        return Ok(None);
    };
    if key.is_empty() {
        return Err(PartitionIssue::MaxPartitionsWithoutPartitionKey);
    }
    match written.parse::<u32>() {
        Ok(limit) if limit > 0 => Ok(Some(limit)),
        Ok(_) => Err(PartitionIssue::MaxPartitionsNotPositive),
        Err(_) if written.starts_with('-') => Err(PartitionIssue::MaxPartitionsNotPositive),
        Err(_) => Err(PartitionIssue::MaxPartitionsOutOfRange),
    }
}

/// Refuses a CREATE INDEX whose name begins as the names of the engine's own indexes do.
pub(super) fn check_index_name(create: &CreateIndexPlan) -> Result<()> {
    let reserved = RESERVED_PREFIXES
        .into_iter()
        .find(|prefix| create.name.starts_with(*prefix));
    if let Some(prefix) = reserved {
        return Err(Error::ReservedIndexName {
            table: create.table.clone(),
            name: create.name.clone(),
            prefix: prefix.to_owned(),
        });
    }
    Ok(())
}

/// The table a CREATE INDEX names, with the new index as its last.
pub(super) fn with_index(create: &CreateIndexPlan, catalog: &Catalog) -> Result<Table> {
    check_index_name(create)?;
    let mut table = catalog
        .table(&create.table)
        .ok_or_else(|| Error::TableNotFound(create.table.clone()))?
        .clone();
    let index = IndexDecl {
        name: create.name.clone(),
        columns: create.columns.clone(),
        json_path: create.json_path.clone(),
    };
    check_columns(&table.name, &table.meta, &index, false)?;
    if table
        .meta
        .indexes
        .iter()
        .any(|other| other.name == index.name)
    {
        return Err(Error::DuplicateIndex {
            table: table.name,
            index: index.name,
        });
    }
    let mut next = catalog.numbers[1];
    let id = IndexId(allocate_id(&mut next)?);
    table.index_ids.insert(table.meta.indexes.len(), id);
    table.meta.indexes.push(index);
    // A table that keeps a count for every beginning of every index keeps the new index's.
    table.rules.counts = rules::counts(&table.name, &table.meta, &table.rules.counts, catalog)?;
    Ok(table)
}

/// Refuses an index over a column the table does not have or whose type it cannot be over.
/// `rule` says the index is the one behind a key or a UNIQUE rule.
fn check_columns(table: &str, meta: &TableMeta, index: &IndexDecl, rule: bool) -> Result<()> {
    if index.columns.len() > 32 {
        return Err(invalid(format!(
            "table '{table}': '{}' names {} columns, and a key, a UNIQUE rule or an index names \
             at most 32; name fewer",
            index.name,
            index.columns.len()
        )));
    }
    for (name, _) in &index.columns {
        let column = meta.columns.iter().find(|column| column.name == *name);
        let column = column.ok_or_else(|| Error::ColumnNotFound {
            table: table.to_owned(),
            column: name.clone(),
        })?;
        // JSON and VECTOR have no order to keep an index by; a path into a JSON column has,
        // and only a JSON column has a path. A REAL has an order, and is still no identity for
        // a key or a UNIQUE rule: it has two zeros and a NaN.
        let refused = match column.column_type {
            ColumnType::Json => index.json_path.is_empty(),
            ColumnType::Vector(_) => true,
            ColumnType::Real => rule,
            _ => !index.json_path.is_empty(),
        };
        if refused {
            return Err(Error::ColumnNotIndexable {
                table: table.to_owned(),
                column: name.clone(),
                column_type: column.column_type,
            });
        }
    }
    Ok(())
}

/// One column as the catalog keeps it.
fn column(table: &str, declared: &ast::ColumnDef) -> Result<ColumnDef> {
    let default = match &declared.default {
        Some(expr) => Some(default(expr).ok_or_else(|| {
            invalid(format!(
                "the DEFAULT of '{table}.{}' must be NULL, TRUE, FALSE, a number, quoted text \
                 or NOW()",
                declared.name
            ))
        })?),
        None => None,
    };
    let column = ColumnDef {
        name: declared.name.clone(),
        column_type: declared.data_type,
        nullable: declared.nullable,
        primary_key: declared.primary_key,
        unique: declared.unique,
        default,
    };
    // A default that a row could not hold in the column is refused here, not at the first row.
    if let Some(ColumnDefault::Literal(value)) = &column.default {
        crate::types::typed(table, &column, value.clone())?;
    }
    Ok(column)
}

/// A DEFAULT as the catalog keeps it, in the type the author wrote. `None` for anything but
/// NULL, TRUE, FALSE, a number, quoted text or `NOW()`.
pub(super) fn default(expr: &Expr) -> Option<ColumnDefault> {
    let value = match expr {
        Expr::FunctionCall { name, args }
            if name.eq_ignore_ascii_case("NOW") && args.is_empty() =>
        {
            return Some(ColumnDefault::Now);
        }
        Expr::Literal(Value::Null) => Value::Null,
        Expr::Literal(Value::Bool(flag)) => Value::Bool(*flag),
        Expr::Literal(Value::Int64(whole)) => Value::Int64(*whole),
        Expr::Literal(Value::Float64(real)) => Value::Float64(*real),
        Expr::Literal(Value::Text(words)) => Value::Text(words.clone()),
        _ => return None,
    };
    Some(ColumnDefault::Literal(value))
}
