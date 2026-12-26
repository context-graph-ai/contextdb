//! Applies declarations and reconciles definitions with the stored catalog.

use super::{
    Catalog, Declared, Function, Named, SCHEMA, Table, VectorColumn, alter, check,
    check_dependencies, record, render, toggle,
};
use crate::memory::{Lease, Owned, Quota};
use crate::sql::Plan;
use crate::sql::ast::{IfDeclared, NamedDeclaration};
use crate::store::{ChangeSet, VectorId};
use crate::types::{Error, EventSource, EventTypeDecl, IndexDecl, Kind, Result, TableMeta};

impl Table {
    /// Whether this table and `other` declare the same: columns, key, rules, options and
    /// VECTOR clauses. The numbers the engine gave, the sizes and the indexes of CREATE INDEX
    /// are not looked at.
    fn declares_as(&self, other: &Table) -> bool {
        fn indexes(t: &Table) -> impl Iterator<Item = &IndexDecl> {
            t.meta.indexes.iter().filter(|i| alter::engine(i))
        }
        fn vectors(t: &Table) -> impl Iterator<Item = VectorColumn> + '_ {
            let clauses = t.vectors.iter().cloned();
            clauses.map(|v| VectorColumn {
                id: VectorId(0),
                max_partitions: v.limit(),
                ..v
            })
        }
        let meta = |t: &Table| TableMeta {
            indexes: Vec::new(),
            ..t.meta.clone()
        };
        meta(self) == meta(other)
            && self.rules.event_excluded_columns == other.rules.event_excluded_columns
            && indexes(self).eq(indexes(other))
            && vectors(self).eq(vectors(other))
            && (&self.key, self.key_is_element) == (&other.key, other.key_is_element)
    }
}

impl Catalog {
    /// Puts a named declaration, charged `held`, ON its table, and a function planned.
    pub(super) fn put_named(&mut self, decl: Named, held: Lease, quota: &Quota) -> Result<()> {
        if let NamedDeclaration::Function(declared) = &decl.0 {
            let (function, held) = Function::planned(declared, quota)?;
            let function = Owned::shared(function, held)?;
            self.functions.insert(declared.name.clone(), function);
        }
        self.mention(&decl.0, true, quota)?;
        let (kind, name) = decl.0.identity();
        let key = (kind, name.to_owned());
        self.named.insert(key, Owned::shared(decl, held)?);
        Ok(())
    }

    /// Takes a named declaration out.
    pub(super) fn take_named(&mut self, key: &(Kind, String), quota: &Quota) -> Result<()> {
        let old = self.named.remove(key).expect("a declared event");
        if key.0 == Kind::Function {
            self.functions.remove(&key.1);
        }
        self.mention(&old.0, false, quota)
    }

    /// The routes from the event type of this name.
    fn routes_from<'c>(
        &'c self,
        event_type: &'c str,
    ) -> impl Iterator<Item = (&'c crate::types::RouteDecl, u64)> {
        self.named_values()
            .filter_map(move |(declared, charged)| match declared {
                NamedDeclaration::Route(route) if route.event_type == event_type => {
                    Some((route, *charged))
                }
                _ => None,
            })
    }

    /// Names a trigger, an event type or a route ON the table it is of, or no longer.
    fn mention(&mut self, decl: &NamedDeclaration, put: bool, quota: &Quota) -> Result<()> {
        use NamedDeclaration::{EventType, Route, Trigger};
        let table = match decl {
            Trigger(d) => &d.table,
            EventType(d) => match &d.source {
                EventSource::Row { table, .. } | EventSource::Purge { table } => table,
                _ => return Ok(()),
            },
            Route(d) => match self.named_entry(&(Kind::EventType, d.event_type.clone())) {
                Some((
                    EventType(EventTypeDecl {
                        source: EventSource::Row { table, .. } | EventSource::Purge { table },
                        ..
                    }),
                    _,
                )) => table,
                _ => return Ok(()),
            },
            _ => return Ok(()),
        };
        let Some(id) = self.table(table).map(|table| table.id) else {
            return Ok(());
        };
        let (kind, name) = decl.identity();
        let key = (kind, name.to_owned());
        self.edit(id, quota, |on| toggle(&mut on.events, key, put))
    }
}

/// Declares a trigger, an event type, a sink, a route, a schedule or a function in `next`, a
/// copy of `catalog`. A name already declared is refused under `IfDeclared::Refuse` and is
/// replaced under `Replace`; a schedule is replaced under both. A replaced sink keeps its place
/// in the log, which is kept under its name.
fn named_declaration(
    decl: &NamedDeclaration,
    if_declared: IfDeclared,
    catalog: &Catalog,
    mut next: Catalog,
    changes: &mut ChangeSet,
    now: i64,
    quota: &Quota,
) -> Result<Declared> {
    use NamedDeclaration::*;
    let (kind, name) = decl.identity();
    let key = (kind, name.to_owned());
    let replaced = catalog.named.contains_key(&key);
    if replaced && kind != Kind::Schedule && if_declared == IfDeclared::Refuse {
        let noun = kind.words().0;
        return Err(check::invalid(format!("{noun} '{name}' already exists")));
    }
    // A route is ON the table of its event type: a moved event type takes its routes along.
    // Their copies are charged what the catalog charges them before they are made.
    let moving = matches!(decl, EventType(_)) && replaced;
    let moved_bytes = match moving {
        true => (next.routes_from(name).map(|(_, charged)| charged)).sum::<u64>(),
        false => 0,
    };
    let _moved = quota.lease(moved_bytes, "a moved event type's routes")?;
    let routes = match moving {
        true => next
            .routes_from(name)
            .map(|(route, _)| Route(route.clone()))
            .collect(),
        false => Vec::new(),
    };
    for route in &routes {
        next.mention(route, false, quota)?;
    }
    if replaced && kind != Kind::Schedule {
        next.take_named(&key, quota)?;
    }
    let (record, heap) = record::encode_named(decl);
    changes.put_schema(&kind.key(name), record)?;
    let held = quota.lease(heap, "a declaration")?;
    next.put_named((decl.clone(), heap), held, quota)?;
    if let Function(_) = decl {
        next.function(name).expect("put above").check_reads(&next)?;
    }
    for route in &routes {
        next.mention(route, true, quota)?;
    }
    if let Schedule(d) = decl {
        let mut start = next.schedules.get(name).copied().unwrap_or_default();
        start.at_ms = now.max(0) as u64;
        let first = start.after(d, 1)?;
        next.advance_schedule(name, first, changes)?;
    }
    let mut declared = Declared::from(next);
    declared.replaced = replaced;
    Ok(declared)
}

/// What a statement of a definition declares. An index is named with its table, because two
/// tables may each have an index of one name.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeclaredObject<'p> {
    Table(&'p str),
    Index { table: &'p str, name: &'p str },
    Named(Kind, &'p str),
}

/// What `plan` declares. Any statement but CREATE TABLE, CREATE INDEX, CREATE FUNCTION, CREATE
/// TRIGGER, CREATE EVENT TYPE, CREATE SINK, CREATE ROUTE and CREATE SCHEDULE is refused with
/// `SchemaInvalid`, which lists these.
pub(crate) fn declared_object(plan: &Plan) -> Result<DeclaredObject<'_>> {
    Ok(match plan {
        Plan::CreateTable(create) => DeclaredObject::Table(&create.name),
        Plan::CreateIndex(create) => DeclaredObject::Index {
            table: &create.table,
            name: &create.name,
        },
        Plan::DeclareNamed(declared, _) => {
            let (kind, name) = declared.identity();
            DeclaredObject::Named(kind, name)
        }
        _ => {
            return Err(check::invalid(
                "a definition holds only CREATE TABLE, CREATE INDEX, CREATE FUNCTION, CREATE \
                 TRIGGER, CREATE EVENT TYPE, CREATE SINK, CREATE ROUTE and CREATE SCHEDULE"
                    .to_owned(),
            ));
        }
    })
}

/// Whether a statement is the one that counts for what it declares.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Precedence {
    /// It declares a table or an index, or no later statement declares the same thing.
    Counts,
    /// A later statement declares the same function, trigger, event type, sink, route or
    /// schedule.
    Overridden,
}

/// The precedence of each object, for objects in the order their statements were given. A
/// table and an index always count, so every declaration of one is compared with the store.
pub(crate) fn precedence(objects: &[DeclaredObject<'_>]) -> Vec<Precedence> {
    let later = |at: usize| objects[at + 1..].contains(&objects[at]);
    (0..objects.len())
        .map(|at| match objects[at] {
            DeclaredObject::Named(..) if later(at) => Precedence::Overridden,
            _ => Precedence::Counts,
        })
        .collect()
}

/// How a definition's declaration stands against the catalog.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Standing {
    /// The catalog has nothing under this name.
    New,
    /// The catalog holds the same declaration.
    Same,
    /// The catalog holds another function, trigger, event type, sink, route or schedule under
    /// this name.
    Replaces,
}

/// Compares `plan` with the catalog.
///
/// A table is the same when the table its CREATE TABLE makes says what the stored table says:
/// columns, key, rules, options and VECTOR clauses. The numbers the engine gave, the sizes and
/// the indexes that CREATE INDEX made are not compared. An index is the same when its table
/// holds an equal `IndexDecl`: name, columns with their directions, and JSON path. Anything
/// else is the same when the two declarations are equal.
///
/// A table or an index that differs is refused with `SchemaInvalid`, quoting the first line of
/// the two printed declarations that differs, or naming the table alone when they print alike.
/// An index is named with its table, and one with a name of the engine's is refused.
pub(crate) fn standing(plan: &Plan, catalog: &Catalog, quota: &Quota) -> Result<Standing> {
    let (stored, mut file) = match plan {
        Plan::CreateTable(create) => {
            let Some(stored) = catalog.table(&create.name) else {
                return Ok(Standing::New);
            };
            let file = check::new_table(create, Some(catalog), quota)?;
            if stored.declares_as(&file) {
                return Ok(Standing::Same);
            }
            (stored, file)
        }
        Plan::CreateIndex(create) => {
            check::check_index_name(create)?;
            let stored = catalog.table(&create.table);
            let stored = stored.ok_or_else(|| Error::TableNotFound(create.table.clone()))?;
            let index = IndexDecl {
                name: create.name.clone(),
                columns: create.columns.clone(),
                json_path: create.json_path.clone(),
            };
            let indexes = &stored.meta.indexes;
            let Some(at) = indexes.iter().position(|i| i.name == index.name) else {
                return Ok(Standing::New);
            };
            if indexes[at] == index {
                return Ok(Standing::Same);
            }
            let mut file = stored.clone();
            file.meta.indexes[at] = index;
            (stored, file)
        }
        Plan::DeclareNamed(declared, _) => {
            let (kind, name) = declared.identity();
            return Ok(match catalog.named_entry(&(kind, name.to_owned())) {
                None => Standing::New,
                Some((stored, _)) if stored == declared => Standing::Same,
                Some(_) => Standing::Replaces,
            });
        }
        _ => unreachable!("`declared_object` let only declarations through"),
    };
    let mut held = quota.lease(
        2 * SCHEMA * u64::from(stored.stored),
        "comparing a declaration",
    )?;
    let mut bare = stored.clone();
    if let Plan::CreateTable(_) = plan {
        bare.meta.indexes.retain(alter::engine);
        file.meta.indexes.retain(alter::engine);
    }
    let (ours, theirs) = (render::declaration(&bare), render::declaration(&file));
    held.grow((ours.len() + theirs.len()) as u64)?;
    let differs = ours.lines().zip(theirs.lines()).find(|(a, b)| a != b);
    let what = match plan {
        Plan::CreateIndex(create) => format!("index '{}' on table '{}'", create.name, create.table),
        _ => format!("table '{}'", stored.name),
    };
    Err(check::invalid(match differs {
        Some((store, file)) => format!(
            "{what} differs from the store: the store has \"{}\", the file has \"{}\"",
            store.trim(),
            file.trim()
        ),
        None => format!("{what} differs from the store"),
    }))
}

/// What the open does with one statement of the definitions.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Step {
    /// Leave the store's declaration as it is.
    Skip,
    Declare,
    /// Declare it in place of the one the catalog holds.
    Replace,
}

/// Decides what to do with a statement from its precedence (whether a later definition declares
/// the same object) and its standing (how it compares with the catalog). A statement that a
/// later one overrides is still declared when the store has nothing of that name, so that
/// statements after it that depend on it, such as a trigger on a new table, can be declared.
/// The later statement then replaces it in the same commit.
pub(crate) fn step(precedence: Precedence, standing: Standing) -> Step {
    match (precedence, standing) {
        (_, Standing::New) => Step::Declare,
        (_, Standing::Same) | (Precedence::Overridden, Standing::Replaces) => Step::Skip,
        (Precedence::Counts, Standing::Replaces) => Step::Replace,
    }
}

/// Checks a CREATE INDEX and returns a catalog with its metadata staged without filling the
/// index, so later declarations in the same definition rehearsal see it.
pub(crate) fn stage_index_metadata(
    create: &crate::sql::ast::CreateIndex,
    catalog: &Catalog,
    quota: &Quota,
) -> Result<Catalog> {
    let stored = catalog.table(&create.table).map_or(0, |t| t.stored);
    let copying = quota.lease(
        SCHEMA * u64::from(stored),
        "assembling an index declaration",
    )?;
    let mut next = catalog.next(quota)?;
    let mut table = check::with_index(create, catalog)?;
    record::measure(&mut table);
    drop(copying);
    let held = quota.lease(table.heap, "a declaration")?;
    next.put(table.shaped(), held, quota)?;
    Ok(next)
}

/// The table a table or index declaration is of.
pub(crate) fn subject(plan: &Plan) -> Option<&String> {
    match plan {
        Plan::CreateTable(create) => Some(&create.name),
        Plan::CreateIndex(create) => Some(&create.table),
        Plan::AlterTable(alter) => Some(&alter.table),
        Plan::DropTable(drop) => Some(&drop.name),
        Plan::DropIndex(drop) => drop.table.as_ref(),
        _ => None,
    }
}

/// Applies one table, index, event or schedule declaration to a change set.
///
/// Checks the declaration against the catalog, stages its schema record and returns the
/// catalog as it will be once the change set commits. Stages no row and no index entry; after
/// a CREATE INDEX on a table that has rows, `database` asks `write` to fill the index. `now`
/// is the time of the statement, which a row written before an added column reads where the
/// column's default is `NOW()`.
pub(crate) fn declare(
    plan: &Plan,
    catalog: &Catalog,
    changes: &mut ChangeSet,
    now: i64,
    quota: &crate::memory::Quota,
) -> Result<Declared> {
    use NamedDeclaration::*;
    let copied = match plan {
        Plan::CreateIndex(c) => catalog.table(&c.table).map_or(0, |t| t.stored),
        _ => 0,
    };
    let _copying = quota.lease(
        SCHEMA * u64::from(copied),
        "assembling an index declaration",
    )?;
    if matches!(
        plan,
        Plan::AlterTable(_) | Plan::DropTable(_) | Plan::DropIndex(_)
    ) {
        return alter::declare(plan, catalog, changes, now, quota);
    }
    if matches!(plan, Plan::DeclareNamed(..) | Plan::DropNamed { .. }) {
        check_dependencies(plan, catalog)?;
    }
    let mut next = catalog.next(quota)?;
    let mut table = match plan {
        Plan::DeclareNamed(decl, if_declared) => {
            return named_declaration(decl, *if_declared, catalog, next, changes, now, quota);
        }
        Plan::DropNamed {
            kind,
            name,
            if_exists,
            table,
        } => {
            let key = (*kind, name.clone());
            let found = catalog
                .named_entry(&key)
                .is_some_and(|(decl, _)| match (decl, table) {
                    (Trigger(d), Some(table)) => d.table == *table,
                    _ => true,
                });
            if !found {
                if *if_exists {
                    return Ok(next.into());
                }
                let noun = kind.words().0;
                let on = table
                    .as_ref()
                    .map(|t| format!(" for table '{t}'"))
                    .unwrap_or_default();
                return Err(check::invalid(format!(
                    "{noun} '{name}'{on} does not exist"
                )));
            }
            next.take_named(&key, quota)?;
            if *kind == Kind::Schedule {
                next.schedules.remove(name);
                changes.put_schedule(name, None::<&[u8]>)?;
            }
            if *kind == Kind::Sink {
                changes.remove_sink_position(name)?;
            }
            changes.delete_schema(&kind.key(name))?;
            return Ok(next.into());
        }
        Plan::CreateTable(create) if !next.tables.contains_key(&create.name) => {
            let mut table = check::new_table(create, Some(catalog), quota)?;
            alter::number(&mut table, catalog, None, Vec::new(), Vec::new())?;
            table.id = changes.take_table_number()?;
            table
        }
        // A taken name is settled before the rest of the declaration is looked at.
        Plan::CreateTable(create) if create.if_not_exists => {
            return Ok(next.into());
        }
        Plan::CreateTable(create) => {
            return Err(Error::SchemaInvalid {
                reason: format!(
                    "table '{}' already exists: CREATE TABLE never redefines a table, so nothing \
                     was changed; CREATE TABLE IF NOT EXISTS leaves an existing table as it is",
                    create.name
                ),
            });
        }
        Plan::CreateIndex(create) => check::with_index(create, catalog)?,
        _ => unreachable!("a declaration is dispatched above"),
    };
    // The counts a CREATE INDEX made on its table hold no record yet.
    let old = catalog.table(&table.name);
    let before = |id| old.is_some_and(|old| old.rules.counts.iter().any(|count| count.id == id));
    let made = table.rules.counts.iter().map(|count| count.id);
    let counts = made.filter(|id| !before(*id)).collect();
    changes.put_schema(&Kind::Table.key(&table.name), record::encode(&mut table))?;
    let held = quota.lease(table.heap, "a declaration")?;
    next.put(table.shaped(), held, quota)?;
    let mut declared = Declared::from(next);
    declared.counts = counts;
    Ok(declared)
}
