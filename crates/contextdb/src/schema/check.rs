//! Checking a declaration: what CREATE TABLE and CREATE INDEX may say, and the table each gives.

use super::vector_column::vector_column;
use super::{Catalog, RESERVED_PREFIXES, Table, rules};
use crate::memory::Quota;
use crate::sql::ast::{self, Expr};
use crate::sql::plan::{CreateIndexPlan, CreateTablePlan};
use crate::store::{IndexId, TableId};
use crate::types::{
    ColumnDef, ColumnDefault, ColumnType, Error, IndexDecl, IndexType, Result, SortDirection,
    TableMeta, Uuid, Value, excerpt,
};
use crate::user_texts::NotAWordIndex;

pub(super) fn allocate_id(next: &mut u32) -> Result<u32> {
    let following = next.checked_add(1).ok_or(Error::SchemaNumbersUsedUp)?;
    Ok(std::mem::replace(next, following))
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
            return Err(Error::ColumnDeclaredTwice {
                table: excerpt(table),
                column: excerpt(&declared.name),
            });
        }
        columns.push(column(table, declared)?);
    }
    // One key to a table: written with one column, or as an element of the table.
    let key = columns.iter().filter(|column| column.primary_key);
    let mut key: Vec<String> = key.map(|column| column.name.clone()).collect();
    if key.len() + usize::from(!create.primary_key.is_empty()) > 1 {
        return Err(Error::PrimaryKeyTwice {
            table: excerpt(table),
        });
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
        kept_counts: options.maintained_counts.clone(),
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
        index_type: IndexType::Values,
    };
    check_columns(table, meta, &index, rule)?;
    meta.indexes.push(index);
    Ok(())
}

/// Refuses a CREATE INDEX whose name begins as the names of the engine's own indexes do.
pub(super) fn check_index_name(create: &CreateIndexPlan) -> Result<()> {
    let reserved = RESERVED_PREFIXES
        .into_iter()
        .find(|prefix| create.index.name.starts_with(*prefix));
    if let Some(prefix) = reserved {
        return Err(Error::ReservedIndexName {
            table: excerpt(&create.table),
            name: excerpt(&create.index.name),
            prefix: prefix.to_owned(),
        });
    }
    Ok(())
}

/// The table a CREATE INDEX names, with the new index as its last.
pub(super) fn with_index(create: &CreateIndexPlan, catalog: &Catalog) -> Result<Table> {
    check_index_name(create)?;
    let mut table = catalog.require_table(&create.table)?.clone();
    let index = &create.index;
    check_columns(&table.name, &table.meta, index, false)?;
    if table
        .meta
        .indexes
        .iter()
        .any(|other| other.name == index.name)
    {
        return Err(Error::DuplicateIndex {
            table: excerpt(&table.name),
            index: excerpt(&index.name),
        });
    }
    let mut next = catalog.numbers[1];
    let id = IndexId(allocate_id(&mut next)?);
    table.index_ids.insert(table.meta.indexes.len(), id);
    table.meta.indexes.push(index.clone());
    // A table that keeps a count for every beginning of every index keeps the new index's.
    table.rules.counts = rules::counts(&table.name, &table.meta, &table.rules.counts, catalog)?;
    Ok(table)
}

/// Refuses an index over a column the table does not have or whose type it cannot be over, or a
/// second word index over one column. `rule` says the index is the one behind a key or a UNIQUE
/// rule.
fn check_columns(table: &str, meta: &TableMeta, index: &IndexDecl, rule: bool) -> Result<()> {
    if index.columns.len() > 32 {
        return Err(Error::IndexTooWide {
            table: excerpt(table),
            index: excerpt(&index.name),
            columns: index.columns.len(),
        });
    }
    for (name, _) in &index.columns {
        let column = meta.columns.iter().find(|column| column.name == *name);
        let column = column.ok_or_else(|| Error::ColumnNotFound {
            table: excerpt(table),
            column: excerpt(name),
        })?;
        // JSON and VECTOR have no order to keep an index by; a path into a JSON column has,
        // and a column of any other type, REAL too, has no path. A REAL has an order, and is
        // still no identity for a key or a UNIQUE rule: it has two zeros and a NaN. Only a TEXT
        // has words.
        let refused = match (&index.index_type, column.column_type) {
            (IndexType::JsonPath(_), of) => of != ColumnType::Json,
            (IndexType::Words(_), of) => of != ColumnType::Text,
            (IndexType::Values, ColumnType::Json | ColumnType::Vector(_)) => true,
            (IndexType::Values, ColumnType::Real) => rule,
            (IndexType::Values, _) => false,
        };
        if refused {
            return Err(Error::ColumnNotIndexable {
                table: excerpt(table),
                column: excerpt(name),
                column_type: column.column_type,
            });
        }
    }
    if let IndexType::Words(_) = index.index_type {
        let same = |other: &&IndexDecl| {
            matches!(other.index_type, IndexType::Words(_))
                && other.columns == index.columns
                && other.name != index.name
        };
        let because = match (&index.columns[..], meta.indexes.iter().find(same)) {
            ([_], None) => return Ok(()),
            ([(column, _)], Some(other)) => NotAWordIndex::HasWordIndex {
                column: excerpt(column),
                index: excerpt(&other.name),
            },
            (columns, _) => NotAWordIndex::NotOneColumn {
                columns: columns.len(),
            },
        };
        return Err(Error::WordIndexColumnInvalid { because });
    }
    Ok(())
}

/// One column as the catalog keeps it.
fn column(table: &str, declared: &ast::ColumnDef) -> Result<ColumnDef> {
    let default = match &declared.default {
        Some(expr) => Some(default(expr).ok_or_else(|| Error::DefaultNotConstant {
            table: excerpt(table),
            column: excerpt(&declared.name),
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
        word_search: Default::default(),
    };
    // A default that a row could not hold in the column is refused here, not at the first row.
    let sample = column.default.as_ref().map(|default| match default {
        ColumnDefault::Literal(value) => value.clone(),
        ColumnDefault::Now => Value::Timestamp(0),
        ColumnDefault::Uuidv7 => Value::Uuid(Uuid::nil()),
    });
    crate::types::typed(table, &column, sample.unwrap_or(Value::Null))?;
    Ok(column)
}

/// A DEFAULT as the catalog keeps it, in the type the author wrote. `None` for anything but
/// NULL, TRUE, FALSE, a number, quoted text, `NOW()` or `uuidv7()`.
pub(super) fn default(expr: &Expr) -> Option<ColumnDefault> {
    let value = match expr {
        Expr::FunctionCall { name, args }
            if name.eq_ignore_ascii_case("NOW") && args.is_empty() =>
        {
            return Some(ColumnDefault::Now);
        }
        Expr::FunctionCall { name, args }
            if name.eq_ignore_ascii_case("uuidv7") && args.is_empty() =>
        {
            return Some(ColumnDefault::Uuidv7);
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
