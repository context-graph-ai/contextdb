//! Changing and dropping what was declared: ALTER TABLE, DROP TABLE and DROP INDEX.
//!
//! An altered table is declared again from its own printed declaration with the change made
//! to it, so that an ALTER is refused whatever a CREATE TABLE is refused. The table keeps its
//! number, and every index, maintained count and VECTOR column that is still declared keeps its
//! own. What is no longer declared is staged to leave the store in the same commit.

use super::rules::{self, Count, RankPolicy};
use super::{Catalog, Kind, RESERVED_PREFIXES, Table, VectorColumn, check, record, render};
use crate::memory::Quota;
use crate::sql::ast::{AlterAction, DeclaredRoute, NamedDeclaration::*, Statement, VectorClauses};
use crate::sql::plan::CreateTablePlan;
use crate::sql::{self, Plan};
use crate::store::{ChangeSet, CountId, Dropped, IndexId, Read, VectorId, VectorNumber};
use crate::types::excerpt;
use crate::types::{
    ColumnDefault, ColumnType, Error, IndexDecl, IndexType, KeptCounts, Quantization, Reduced,
    Result, Value, VectorIndexRef, listed,
};
use crate::user_texts::Takes;

/// What a declaration leaves: the catalog as it will be once the change set commits, and what
/// `database` still has to do and to answer.
pub(crate) struct Declared {
    pub catalog: Catalog,
    /// The indexes the declaration made on its table, which hold no entry yet.
    pub indexes: Vec<IndexId>,
    /// The maintained counts the declaration made on its table, which hold no record yet.
    pub counts: Vec<CountId>,
    /// The names of the indexes a `DROP COLUMN ... CASCADE` dropped, in the order they were
    /// made.
    pub dropped: Vec<String>,
    /// The vector columns the table no longer declares, whose drop `database` stages.
    pub dropped_vectors: Vec<VectorColumn>,
    /// Whether the declaration took the place of another of its kind and name.
    pub(crate) replaced: bool,
}

impl From<Catalog> for Declared {
    fn from(catalog: Catalog) -> Declared {
        Declared {
            catalog,
            indexes: Vec::new(),
            counts: Vec::new(),
            dropped: Vec::new(),
            dropped_vectors: Vec::new(),
            replaced: false,
        }
    }
}

/// Applies an ALTER TABLE, a DROP TABLE or a DROP INDEX: checks it, stages the table's schema
/// record and the removal of everything the table no longer declares.
pub(super) fn declare(
    plan: &Plan,
    catalog: &Catalog,
    changes: &mut ChangeSet,
    now: i64,
    quota: &Quota,
) -> Result<Declared> {
    let mut declared = Declared::from(catalog.next(quota)?);
    let Some(name) = super::changed_table(plan) else {
        return Ok(declared);
    };
    let if_exists = matches!(plan, Plan::DropTable(d) if d.if_exists)
        || matches!(plan, Plan::DropIndex(d) if d.if_exists);
    let Some(old) = catalog.table(name) else {
        return match if_exists {
            true => Ok(declared),
            false => Err(Error::TableNotFound {
                name: excerpt(name),
            }),
        };
    };
    let _working = quota.lease(64 * u64::from(old.stored), "altering a declaration")?;
    let table = match plan {
        Plan::AlterTable(alter) => Some(altered(
            old,
            alter,
            catalog,
            changes,
            now,
            &mut declared,
            quota,
        )?),
        Plan::DropIndex(drop) => {
            let Some(index) = old.meta.indexes.iter().find(|i| made(i, &drop.name)) else {
                return match drop.if_exists {
                    true => Ok(declared),
                    false => Err(missing(name, &drop.name)),
                };
            };
            ranked(catalog, name, |_, policy| {
                let joins = policy.policy.table == *name && index.finds_by(&policy.policy.column);
                Ok(joins.then(|| policy.policy.column.clone()))
            })?;
            let without = |_: &mut CreateTablePlan, made: &mut Vec<(IndexDecl, IndexId)>| {
                made.retain(|(index, _)| index.name != drop.name);
            };
            Some(again(old, catalog, quota, without)?)
        }
        _ => {
            if let Some(child) = catalog.children(old).find(|child| child.name != *name) {
                return Err(Error::TableStillReferenced {
                    table: excerpt(name),
                    by: excerpt(&child.name),
                });
            }
            ranked(catalog, name, |reader, policy| {
                let joins = reader.name != *name && policy.policy.table == *name;
                Ok(joins.then(|| policy.policy.column.clone()))
            })?;
            None
        }
    };

    // Whatever the table no longer declares leaves the store with this commit.
    let new = table.as_ref();
    for id in &old.index_ids {
        if !new.is_some_and(|table| table.index_ids.contains(id)) {
            changes.stage_drop(Dropped::Index(*id))?;
        }
    }
    let counts = |table: &Table| -> Vec<CountId> {
        table.rules.counts.iter().map(|count| count.id).collect()
    };
    let kept = new.map(counts).unwrap_or_default();
    for id in counts(old) {
        if !kept.contains(&id) {
            changes.stage_drop(Dropped::MaintainedCount(id))?;
        }
    }
    for vector in &old.vectors {
        if !new.is_some_and(|table| table.vectors.iter().any(|kept| kept.id == vector.id)) {
            declared.dropped_vectors.push(vector.clone());
        }
    }
    // Its versions too, from the commit that stops keeping them.
    let current = |table: &Table| table.meta.history == Some(crate::types::History::CurrentOnly);
    if new.is_some_and(current) && !current(old) {
        changes.stage_drop(Dropped::Versions(old.id))?;
    }
    match table {
        Some(mut table) => {
            let made = table.index_ids.iter().copied();
            declared.indexes = made.filter(|id| !old.index_ids.contains(id)).collect();
            let before = counts(old);
            declared.counts = kept;
            declared.counts.retain(|id| !before.contains(id));
            changes.put_schema(&Kind::Table.key(name), record::encode(&mut table))?;
            let held = quota.lease(table.heap, "a declaration")?;
            declared.catalog.put(table.shaped(), held, quota)?;
        }
        None => {
            changes.stage_drop(Dropped::Rows(old.id))?;
            changes.delete_schema(&Kind::Table.key(name))?;
            declared.catalog.take(name, quota)?;
            // Its triggers, its event types and the routes they feed go with it.
            for key in catalog.ids[&old.id].events.iter() {
                changes.delete_schema(&key.0.key(&key.1))?;
                declared.catalog.take_named(key, quota)?;
            }
        }
    }
    Ok(declared)
}

/// The table after one ALTER TABLE action. Stages what the action does beyond the table's own
/// schema record: the cell of a dropped column, and the record of another table whose
/// reference follows a renamed column.
fn altered(
    old: &Table,
    alter: &sql::ast::AlterTable,
    catalog: &Catalog,
    changes: &mut ChangeSet,
    now: i64,
    declared: &mut Declared,
    quota: &Quota,
) -> Result<Table> {
    let name = &old.name;
    let position = |column: &str| rules::position(name, &old.meta, column);
    // A route fed by an event type of the table whose WHERE names the column.
    let uses = |r: &DeclaredRoute, col: &str| {
        let condition = r.condition.as_ref();
        condition.is_some_and(|condition| condition.expr.reads_column(col))
    };
    // The VECTOR column an `ALTER COLUMN ... SET` names.
    let vector = |column: &str| -> Result<&VectorColumn> {
        position(column)?;
        old.vector(column).ok_or_else(|| Error::NotAVectorColumn {
            table: excerpt(name),
            column: excerpt(column),
        })
    };
    // The table declared again with one of its options changed.
    let option =
        |set: &dyn Fn(&mut CreateTablePlan)| again(old, catalog, quota, |create, _| set(create));
    // The table declared again with a clause of one of its VECTOR columns changed.
    let clause = |column: &str, set: &dyn Fn(&mut VectorClauses)| {
        vector(column)?;
        option(&|create| {
            let columns = create.columns.iter_mut().filter(|c| c.name == column);
            columns.for_each(|c| set(&mut c.vector));
        })
        // ALTER COLUMN reads DEFAULT where CREATE TABLE leaves the clause out.
        .map_err(|mut error| {
            if let Error::InvalidVectorOption { takes, .. } = &mut error
                && let Some(last) = takes.iter_mut().find(|t| **t == Takes::NoClause)
            {
                *last = Takes::Word { word: "DEFAULT" };
            }
            error
        })
    };
    match &alter.action {
        AlterAction::AddColumn(column) => {
            let named = || (excerpt(name), excerpt(&column.name));
            if column.primary_key {
                let (table, column) = named();
                return Err(Error::AddedPrimaryKey { table, column });
            }
            if !column.nullable && column.default.is_none() && changes.row_count(old.id)? > 0 {
                let (table, column) = named();
                return Err(Error::AddedNotNull { table, column });
            }
            let add = |create: &mut CreateTablePlan, _: &mut Vec<(IndexDecl, IndexId)>| {
                create.columns.push((**column).clone());
            };
            let mut table = again(old, catalog, quota, add)?;
            // What a row written before the column reads in it, worked out once, here.
            let added = table.meta.columns.last();
            let default = added.and_then(|c| Some((c, c.default.clone()?)));
            let sq8 = (added.and_then(|c| table.vector(&c.name)))
                .is_some_and(|v| v.quantization == Quantization::Sq8);
            if let (Some(missing), Some((added, default))) = (table.missing.last_mut(), default) {
                *missing = match default {
                    ColumnDefault::Literal(value) => crate::types::typed(name, added, value)?,
                    ColumnDefault::Now => Value::Timestamp(now),
                    // Each row has an id of its own, which the commit writes into it.
                    ColumnDefault::Uuidv7 => {
                        let slot = old.missing.len();
                        let mut rules = table.rules.references.iter();
                        // No parent has an id that is made here.
                        if let Some(of) = rules.find(|r| r.columns == [slot])
                            && changes.row_count(old.id)? > 0
                        {
                            let (table, columns) = named();
                            return Err(Error::ParentRowMissing {
                                table,
                                columns,
                                parent: excerpt(&of.parent),
                                key: "uuidv7()".to_owned(),
                            });
                        }
                        changes.stage_drop(Dropped::Added {
                            table: old.id,
                            ids: alter.ids.clone(),
                            at: now,
                            text: added.column_type == ColumnType::Text,
                            missing: old.missing.clone(),
                        })?;
                        Value::Null
                    }
                };
                // As a row that is written keeps it.
                if sq8
                    && let Value::Vector(vector) = missing
                    && let Some(reduced) = Reduced::of(vector)
                {
                    *vector = reduced.numbers();
                }
            }
            Ok(table)
        }
        AlterAction::DropColumn { column, cascade } => {
            let at = position(column)?;
            held(old, column, at, catalog, quota)?;
            let mut routes = catalog.on(old.id, Kind::Route).map(|(e, _)| e);
            if let Some(Route(r)) = routes.find(|e| matches!(e, Route(r) if uses(r, column))) {
                return Err(Error::ColumnInRoute {
                    table: excerpt(name),
                    column: excerpt(column),
                    route: excerpt(&r.name),
                });
            }
            // The column a rule of the table is declared by stays while the rule does.
            let lists = match &old.meta.kept_counts {
                Some(KeptCounts::Lists(lists)) => &lists[..],
                _ => &[],
            };
            let machine = old.meta.state_machine.iter();
            let machine = machine.map(|m| (&m.column, "STATE MACHINE"));
            let counts = lists.iter().flatten().map(|(c, _)| (c, "MAINTAIN COUNT"));
            if let Some((_, rule)) = machine.chain(counts).find(|(c, _)| *c == column) {
                return Err(Error::ColumnInRule {
                    table: excerpt(name),
                    column: excerpt(column),
                    rule,
                });
            }
            let parents = catalog.children(old).flat_map(|t| &t.rules.references);
            let mut parents = parents.filter(|reference| reference.parent == *name);
            if parents.any(|reference| reference.parent_columns.contains(column)) {
                return Err(Error::ColumnStillReferenced {
                    table: excerpt(name),
                    column: excerpt(column),
                });
            }
            // An index over the column stops the drop, unless the engine made it for this
            // column alone or for the three columns of a table of edges: those go with it.
            let names = |index: &IndexDecl| index.columns.iter().any(|(c, _)| c == column);
            let stops = |index: &&IndexDecl| {
                let own = engine(index) && index.columns.len() == 1;
                names(index) && !own && !index.name.starts_with("__graph_")
            };
            let mut stopping = old.meta.indexes.iter().filter(stops);
            if *cascade != Some(true)
                && let Some(index) = stopping.next()
            {
                return Err(Error::ColumnInIndex {
                    table: excerpt(name),
                    column: excerpt(column),
                    index: excerpt(&index.name),
                });
            }
            declared.dropped = stopping.map(|index| index.name.clone()).collect();
            let table = again(old, catalog, quota, |create, made| {
                create.columns.retain(|c| c.name != *column);
                create.unique_constraints.retain(|c| !c.contains(column));
                create.foreign_keys.retain(|(c, _)| !c.contains(column));
                made.retain(|(index, _)| !names(index));
            })?;
            // A row's cells are in the order of the table's columns.
            changes.stage_drop(Dropped::Cell(old.id, at))?;
            Ok(table)
        }
        AlterAction::RenameColumn { from, to } => {
            let at = position(from)?;
            held(old, from, at, catalog, quota)?;
            if old.meta.columns.iter().any(|column| column.name == *to) {
                return Err(Error::ColumnExists {
                    table: excerpt(name),
                    column: excerpt(to),
                });
            }
            let others = catalog.children(old).filter(|t| t.name != *name);
            let routes = catalog.on(old.id, Kind::Route);
            let routes = routes.filter(|(e, _)| matches!(e, Route(r) if uses(r, from)));
            let related = others.map(|t| u64::from(t.stored)).sum::<u64>()
                + routes
                    .map(|(_, heap)| *heap + size_of::<crate::sql::ast::NamedDeclaration>() as u64)
                    .sum::<u64>();
            let _related =
                quota.lease(super::SCHEMA * related, "renaming dependent declarations")?;
            let rename = |c: &mut String| {
                let changed = c == from;
                if changed {
                    *c = to.clone();
                }
                changed
            };
            let mut table = old.clone();
            let meta = &mut table.meta;
            rename(&mut meta.columns[at].name);
            meta.unique_constraints.iter_mut().flatten().for_each(|c| {
                rename(c);
            });
            for (column, _) in meta.indexes.iter_mut().flat_map(|index| &mut index.columns) {
                rename(column);
            }
            if let Some(machine) = &mut meta.state_machine {
                rename(&mut machine.column);
            }
            if let Some(KeptCounts::Lists(lists)) = &mut meta.kept_counts {
                lists.iter_mut().flatten().for_each(|(c, _)| {
                    rename(c);
                });
            }
            table.vectors.iter_mut().for_each(|v| {
                rename(&mut v.column);
            });
            // A reference to the column follows it, from this table and from any other.
            let follow = |child: &mut Table| {
                child
                    .rules
                    .references
                    .iter_mut()
                    .filter(|r| r.parent == *name)
                    .flat_map(|r| &mut r.parent_columns)
                    .fold(false, |any, c| rename(c) | any)
            };
            follow(&mut table);
            for other in catalog.children(old).filter(|t| t.name != *name) {
                let mut other = other.clone();
                if follow(&mut other) {
                    changes
                        .put_schema(&Kind::Table.key(&other.name), record::encode(&mut other))?;
                    let held = quota.lease(other.heap, "a declaration")?;
                    declared.catalog.put(other, held, quota)?;
                }
            }
            for (route, _) in catalog.on(old.id, Kind::Route) {
                let Route(r) = route else { continue };
                if uses(r, from) {
                    let mut r = r.clone();
                    if let Some(condition) = &mut r.condition {
                        let to = render::word(to, false);
                        *condition = sql::renamed_in_condition(&condition.text, from, &to)?;
                    }
                    let route = Route(r);
                    let (record, heap) = record::encode_named(&route);
                    changes.put_schema(&Kind::Route.key(route.identity().1), record)?;
                    let held = quota.lease(heap, "a declaration")?;
                    declared.catalog.put_named((route, heap), held, quota)?;
                }
            }
            again(&table, catalog, quota, |_, _| {})
        }
        AlterAction::SetRetain(retain) => {
            option(&|create| create.options.retain = Some(retain.clone()))
        }
        AlterAction::DropRetain => option(&|create| create.options.retain = None),
        AlterAction::SetHistory(history) => {
            option(&|create| create.options.history = Some(*history))
        }
        AlterAction::SetSync(sync) => option(&|create| create.options.sync = Some(*sync)),
        AlterAction::SetConflict(conflict) => {
            option(&|create| create.options.conflict = Some(*conflict))
        }
        AlterAction::SetMaintainedCounts(kept) => {
            option(&|create| create.options.maintained_counts.clone_from(kept))
        }
        AlterAction::SetMaxPartitions {
            column,
            max_partitions,
        } => {
            let vector = vector(column)?;
            let table = clause(column, &|v| v.max_partitions = Some(max_partitions.clone()))?;
            // The limit is never set below the partitions the column has.
            let has = changes.vector_number(VectorNumber::Partitions(vector.id))?;
            match table
                .vector(column)
                .and_then(VectorColumn::effective_max_partitions)
            {
                Some(limit) if has > u64::from(limit) => Err(Error::VectorPartitionLimitExceeded {
                    index: old.vector_ref(vector),
                    max_partitions: limit,
                }),
                _ => Ok(table),
            }
        }
        AlterAction::SetSearchMode {
            column,
            search_mode,
        } => clause(column, &|v| v.search_mode = Some(*search_mode)),
        AlterAction::SetIndexingThreshold(c, to) => {
            clause(c, &|v| v.indexing_threshold.clone_from(to))
        }
        AlterAction::SetProbes(c, to) => clause(c, &|v| v.probes.clone_from(to)),
        AlterAction::SetCompaction(c, to) => clause(c, &|v| v.compaction.clone_from(to)),
    }
}

/// A DROP INDEX that names no table, resolved once against `catalog`: carried as the drop of the
/// one table's index of that name, and with no table when none has one under IF EXISTS.
pub(crate) fn fill_in_table_of_drop_index(plan: &mut Plan, catalog: &Catalog) -> Result<()> {
    if let Plan::DropIndex(drop @ sql::ast::DropIndex { table: None, .. }) = plan {
        let mut tables = catalog.tables();
        tables.retain(|t| t.meta.indexes.iter().any(|i| made(i, &drop.name)));
        drop.table = match tables[..] {
            [] if drop.if_exists => None,
            [] => return Err(missing("", &drop.name)),
            [table] => Some(table.name.clone()),
            _ => {
                let names: Vec<_> = tables.iter().map(|t| t.name.as_str()).collect();
                return Err(Error::AmbiguousIndex {
                    index: excerpt(&drop.name),
                    tables: listed(&names),
                });
            }
        };
    }
    Ok(())
}

/// Whether `index` is the user's index `name`, not one the engine made.
fn made(index: &IndexDecl, name: &str) -> bool {
    index.name == name && !engine(index)
}

fn missing(table: &str, index: &str) -> Error {
    let (table, index) = (excerpt(table), excerpt(index));
    Error::IndexNotFound { table, index }
}

/// Whether the engine made the index for itself.
pub(super) fn engine(index: &IndexDecl) -> bool {
    engine_kind(index).is_some()
}

fn engine_kind(index: &IndexDecl) -> Option<&'static str> {
    RESERVED_PREFIXES
        .into_iter()
        .find(|prefix| index.name.starts_with(prefix))
}

/// The table `old` declared again after `edit` has changed its CREATE TABLE and the indexes of
/// CREATE INDEX it has, each with its number. Whatever the new table still declares keeps the
/// number it had, and every column still there keeps what an older row reads in it.
fn again(
    old: &Table,
    catalog: &Catalog,
    quota: &Quota,
    edit: impl FnOnce(&mut CreateTablePlan, &mut Vec<(IndexDecl, IndexId)>),
) -> Result<Table> {
    // A maintained count may be led by an index of CREATE INDEX, so the counts are settled after
    // those indexes are back.
    let mut bare = old.clone();
    bare.meta.kept_counts = None;
    let indexes = std::mem::take(&mut bare.meta.indexes);
    let text = render::declaration(&bare);
    let text = text.trim_end().trim_end_matches(';');
    let (statement, ..) = sql::parse(text, quota)?;
    let Statement::CreateTable(mut create) = statement else {
        unreachable!("a table is printed back as a CREATE TABLE");
    };
    let indexes = indexes.into_iter().zip(bare.index_ids);
    let (prior, mut made): (Vec<_>, Vec<_>) = indexes.partition(|(index, _)| engine(index));
    create
        .options
        .maintained_counts
        .clone_from(&old.meta.kept_counts);
    edit(&mut create, &mut made);
    let kept_counts = create.options.maintained_counts.take();

    let mut table = check::new_table(&create, Some(catalog), quota)?;
    table.id = old.id;
    number(&mut table, catalog, Some(old), prior, made)?;
    let meta = &table.meta;
    let was = |column: &str| old.meta.columns.iter().position(|c| c.name == column);
    let missing = meta.columns.iter().map(|column| match was(&column.name) {
        Some(at) => old.missing[at].clone(),
        None => Value::Null,
    });
    table.missing = missing.collect();
    // A count over columns that are all still there is the count it was.
    let had = old.rules.counts.iter().filter_map(|count| {
        let columns = &old.meta.indexes[count.index].columns[..count.prefix];
        let led =
            |i: &IndexDecl| i.index_type == IndexType::Values && i.columns.starts_with(columns);
        let index = table.meta.indexes.iter().position(led)?;
        Some(Count {
            id: count.id,
            index,
            prefix: count.prefix,
        })
    });
    let had: Vec<Count> = had.collect();
    table.meta.kept_counts = kept_counts;
    table.rules.counts = rules::counts(&table.name, &table.meta, &had, catalog)?;
    Ok(table)
}

/// Assigns numbers to a table's indexes and vectors, preserving those already in the catalog.
pub(super) fn number(
    table: &mut Table,
    catalog: &Catalog,
    old: Option<&Table>,
    mut prior: Vec<(IndexDecl, IndexId)>,
    made: Vec<(IndexDecl, IndexId)>,
) -> Result<()> {
    let [mut vector_id, mut index_id, _] = catalog.numbers;
    let mut next_index = || check::allocate_id(&mut index_id).map(IndexId);
    for index in &table.meta.indexes {
        let id = prior.iter().position(|(had, _)| {
            engine_kind(had) == engine_kind(index)
                && had.columns == index.columns
                && had.index_type == index.index_type
        });
        table.index_ids.push(match id {
            Some(at) => prior.remove(at).1,
            None => next_index()?,
        });
    }
    // The blocks of a word index keep the Context of each row, so a table that gains or loses its
    // CONTEXT_ID column has its word indexes filled anew.
    let has_context = |table: &Table| table.rules.context_column.is_some();
    let stays = old.is_none_or(|old| has_context(old) == has_context(table));
    for (index, id) in made {
        let stays = stays || !matches!(index.index_type, IndexType::Words(_));
        table.index_ids.push(if stays { id } else { next_index()? });
        table.meta.indexes.push(index);
    }
    if table.meta.retain.is_some() {
        fn expiry(t: &Table) -> Option<&str> {
            t.rules
                .expires_column
                .map(|at| t.meta.columns[at].name.as_str())
        }
        table.rules.retain_since = old.and_then(|t| t.rules.retain_since);
        let kept = old.filter(|t| t.meta.retain.is_some() && expiry(t) == expiry(table));
        table.index_ids.push(if let Some(old) = kept {
            old.index_ids[old.meta.indexes.len()]
        } else {
            next_index()?
        });
    }
    for vector in &mut table.vectors {
        vector.id = match old.and_then(|t| t.vector(&vector.column)) {
            Some(had) => had.id,
            None => VectorId(check::allocate_id(&mut vector_id)?),
        };
    }
    Ok(())
}

/// Refuses to drop or rename a column that something of its table is declared by: a VECTOR
/// column's PARTITION_KEY, IMMUTABLE, the primary key, the shape of a DAG table, a rank
/// policy or an event type's INCLUDE list.
fn held(old: &Table, column: &str, at: usize, catalog: &Catalog, quota: &Quota) -> Result<()> {
    let named = || (excerpt(&old.name), excerpt(column));
    let lists = |names: &[String]| names.iter().any(|name| name == column);
    let in_key = |vector: &&VectorColumn| lists(&vector.partition_key);
    if let Some(vector) = old.vectors.iter().find(in_key) {
        let ((table, column), index) = (named(), excerpt(&vector.column));
        return Err(Error::VectorPartitionKeyInUse {
            table,
            column,
            index,
        });
    }
    if old.rules.immutable_columns.contains(&at) {
        let (table, column) = named();
        return Err(Error::ImmutableColumn { table, column });
    }
    let edge = ["source_id", "target_id", "edge_type"].contains(&column);
    if old.key.contains(&at) {
        let (table, column) = named();
        return Err(Error::ColumnInKey { table, column });
    }
    if edge && !old.meta.dag.is_empty() {
        let (table, column) = named();
        return Err(Error::ColumnOfEdges { table, column });
    }
    for (declaration, _) in catalog.on(old.id, Kind::EventType) {
        if let EventType(event) = declaration
            && lists(&event.include_columns)
        {
            let (table, column) = named();
            return Err(Error::ColumnInEventType {
                table,
                column,
                event_type: excerpt(&event.name),
            });
        }
    }
    ranked(catalog, &old.name, |reader, policy| {
        let read = lists(&rules::formula_reads(&policy.policy.formula, quota)?);
        let own = reader.id == old.id
            && (read || reader.meta.columns[policy.anchor].name == column)
            && policy.column != at;
        let joined = policy.policy.table == old.name && (read || policy.policy.column == column);
        Ok((own || joined).then(|| column.to_owned()))
    })
}

/// Refuses a drop or an ALTER of something of `table` that a rank policy reads: `reads` says,
/// for each policy of each table, the column of `table` it reads that the statement touches.
fn ranked(
    catalog: &Catalog,
    table: &str,
    reads: impl Fn(&Table, &RankPolicy) -> Result<Option<String>>,
) -> Result<()> {
    for r in catalog.tables() {
        for p in &r.rules.rank_policies {
            let Some(column) = reads(r, p)? else { continue };
            return Err(Error::DropBlockedByRankPolicy {
                table: excerpt(table),
                column: excerpt(column),
                policy: excerpt(&p.policy.sort_key),
                index: Box::new(VectorIndexRef {
                    table: excerpt(&r.name),
                    column: r.meta.columns[p.column].name.clone(),
                }),
            });
        }
    }
    Ok(())
}
