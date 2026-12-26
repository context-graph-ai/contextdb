//! One standalone removal, choosing from its first view and writing bounded parts.
use crate::commit::{Erasure, OpenStore, Work};
use crate::memory::{Lease, Quota};
use crate::query::{self, Gateway, Visible};
use crate::schema::{Catalog, Reference, Table};
use crate::sql::{
    Expr, Plan,
    ast::{BinOp, Delete},
};
use crate::stage::{self, Given, Rules};
use crate::store::{Cell, ChangeSet, Key, Read, Row, TableId, View};
use crate::types::excerpt;
use crate::types::{Damage, Error, Result, TxId, Value};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap};

type Cached<'a> = (Rules<'a>, Option<Result<Visible<'a>>>);
/// The conditions of a statement, and the rules of the tables it reaches.
type Asked<'a> = (&'a [Delete], &'a BTreeMap<TableId, Cached<'a>>);

pub(crate) fn stage(
    open: &OpenStore,
    selections: &[Delete],
    mode: Erasure,
    params: &HashMap<String, Value>,
    staged: Work<'_>,
    now: i64,
    gateway: Gateway<'_>,
) -> Result<u64> {
    let purge = mode == Erasure::Purge;
    let changes = staged.changes;
    changes.erasing = purge;
    let first = changes.first().clone();
    let kept = crate::query::Kept::new(staged.quota.peak_lease("purge expression")?);
    let passes = RefCell::new(staged.passes);
    let part = |changes: &mut ChangeSet| {
        let passes = &mut passes.borrow_mut();
        open.end_part(changes, staged.catalog, staged.quota, passes)
    };
    let given = Given {
        part: Some(&part),
        params,
        gateway,
        quota: staged.quota,
        kept: &kept,
        now,
        number: staged.number,
    };
    // Every table named is checked before anything is selected.
    let mut tables: Vec<&Table> = Vec::new();
    for selection in selections {
        let named = given.gateway.policy().require_table(&selection.table)?;
        let table = || excerpt(&selection.table);
        if tables.iter().any(|t| t.id == named.id) {
            return Err(Error::TableListedTwice { table: table() });
        }
        if purge && named.key.is_empty() {
            return Err(Error::NoErasureKey { table: table() });
        }
        tables.push(named);
    }
    // A PURGE also reaches the children that follow the erase of a table it reaches.
    let mut rows = None;
    if purge {
        rows = Some(given.quota.peak_lease("removal row")?);
        let mut at = 0;
        while let Some(parent) = tables.get(at).copied() {
            for (child, ..) in followers(given.gateway.policy(), parent) {
                if !tables.iter().any(|t| t.id == child.id) {
                    tables.push(child);
                }
            }
            at += 1;
        }
    }
    let mut held = given.quota.lease(0, "removal predicate")?;
    let mut rules = BTreeMap::new();
    held.grow((tables.len() * size_of::<crate::memory::Lease>()) as u64)?;
    let mut seeing = (0..tables.len())
        .map(|_| given.quota.lease(0, "visibility"))
        .collect::<Result<Vec<_>>>()?;
    for (table, seeing) in tables.iter().zip(&mut seeing) {
        let visible = Visible::new(table, given.gateway, seeing);
        rules.insert(table.id, (Rules::of(table, &given)?, Some(visible)));
    }
    let count = std::cell::Cell::new(0);
    // The rows a condition selects; under a PURGE each is taken as any key is.
    let mut walk = |table: &Table,
                    filter: Option<&Expr>,
                    params: &HashMap<String, Value>,
                    changes: &mut ChangeSet,
                    (rules, seen): &mut Cached| {
        let mut visible = seen.take().unwrap()?;
        let needed = rules.removal_columns();
        let asked = rules.asked(filter, params, &[], &needed);
        let mut named = Vec::new();
        let history = if purge {
            named.resize(needed.len(), false);
            followed(given.gateway.policy(), table, &mut named)?
        } else {
            false
        };
        changes.operation = (!purge).then_some(crate::types::RowOperation::Delete);
        rules.each(&asked, changes, |changes, key, cells| {
            let copy = if let Some(rows) = &mut rows {
                if changes.row(table.id, &key, rows)?.is_none() {
                    return Ok(());
                }
                let mut loading = given.quota.lease(0, "removal row")?;
                let row = loaded(&first, &named, |at| cells[at].clone(), &mut loading)?;
                Some((row, loading))
            } else {
                None
            };
            rules.remove(changes, None, &mut visible, &key, cells)?;
            changes.add_to_row_count(table.id, -1)?;
            if let Some((row, _held)) = copy {
                take(changes, &given, table, &key, Some(&row), b'N')?;
                if history {
                    let mut cover = given.quota.peak_lease("purge version")?;
                    let versions = first.versions(table.id, &key, TxId::MAX, &mut cover)?;
                    follow_versions(changes, &given, table, &named, versions)?;
                }
            }
            count.set(count.get() + 1);
            Ok(())
        })?;
        *seen = Some(Ok(visible));
        Ok(())
    };
    for (selection, &table) in selections.iter().zip(&tables) {
        let entry = rules.get_mut(&table.id).unwrap();
        let plan = Plan::Delete(selection.clone());
        entry.0.values = given.writing().written(&plan, &first, &mut held)?;
        if !purge {
            entry.0.changeable(&plan)?;
        }
        let filter = selection.where_clause.as_ref();
        walk(table, filter, params, changes, entry)?;
    }
    *staged.erasing = mode;
    if !purge {
        given.gateway.breaker().last_look()?;
        return Ok(count.get());
    }
    // Rounds until one takes nothing: the live children of each key taken, by an equality walk
    // on the values its reference names, then the keys with no row of each table still to look at.
    let mut to_visit: BTreeSet<usize> = (0..selections.len()).collect();
    let mut after = vec![b'F'];
    loop {
        while let Some((id, named, _held)) = changes.next_note(b'F', &mut after, given.quota)? {
            let position = tables.iter().position(|t| t.id == id);
            let at = position.expect("follower table");
            // The note's first value is the reference's place, as `follower` made it.
            let values = named.values().expect("follower values");
            let Value::Int64(reference) = values[0] else {
                unreachable!("follower")
            };
            let r = &tables[at].rules.references[reference as usize];
            let (filter, bound) = query::equal(tables[at], &r.columns, &values[1..]);
            let entry = rules.get_mut(&id).unwrap();
            walk(tables[at], Some(&filter), &bound, changes, entry)?;
            to_visit.insert(at);
        }
        let Some(at) = to_visit.pop_first() else {
            // The last a row leaves are the slots of its vectors. What they tell of a parent may
            // take more of its children.
            let mut parents = false;
            let statement = (selections, &rules);
            for &table in &tables {
                let taken = left_in_blocks(changes, &given, &first, table, statement)?;
                parents |= taken && followers(given.gateway.policy(), table).next().is_some();
            }
            if parents {
                continue;
            }
            break;
        };
        let filter = selections.get(at).map(|s| s.where_clause.as_ref());
        let (rules, table) = (&rules[&tables[at].id].0, tables[at]);
        let taken = rowless(open, changes, &given, &first, table, rules, filter)?;
        count.set(count.get() + taken);
    }
    given.gateway.breaker().last_look()?;
    Ok(count.get())
}

/// Takes what rows that ended before the first view left behind and that is selected: by `filter`
/// when the statement names the table, or by meeting the values a parent taken left for it. Each
/// such row is tested by its last kept version, also when another row has its key now; a row that
/// was only changed is tested by what it is now. When no row has the key and its newest version is
/// selected, all that the key left goes. A row with no version left is tested by each of its saved
/// events, one at a time. A visible saved copy is selected if it matches or omits a column the
/// condition needs. Selected copies must be writable. Only the columns that visibility, the
/// condition and the references read are loaded. Returns how many rows it took.
fn rowless(
    open: &OpenStore,
    changes: &mut ChangeSet,
    given: &Given,
    first: &View,
    table: &Table,
    rules: &Rules,
    filter: Option<Option<&Expr>>,
) -> Result<u64> {
    let (quota, width) = (given.quota, table.meta.columns.len());
    let asked = rules.asked(filter.flatten(), given.params, &[], &[]);
    let mut seeing = quota.lease(0, "visibility")?;
    let mut visible = Visible::new(table, given.gateway, &mut seeing)?;
    let _masks = quota.lease(3 * width as u64, "purge columns")?;
    let mut condition = vec![false; width];
    if let Some(f) = filter.flatten() {
        query::reads(f, &query::scope(table), given.params, &mut condition)?;
    }
    // A missing condition column selects a visible saved copy for erasure.
    let mut parents = vec![false; width];
    let history =
        followed(given.gateway.policy(), table, &mut parents)?.then_some(parents.as_slice());
    let mut wanted = condition.clone();
    for (used, &parent) in wanted.iter_mut().zip(&parents) {
        *used |= parent;
    }
    visible.reads(&mut wanted);
    let references = table.rules.references.iter();
    let references = references.filter(|r| r.follows_parent_purge);
    for &at in references.flat_map(|r| &r.columns) {
        wanted[at] = true;
    }
    let follows = changes.has_note(b'M', table.id, quota)?;
    let work = given.gateway.breaker();
    let mut passes = |changes: &mut ChangeSet, row: &[Value], undecidable: bool| {
        work.passed(1, row.iter().map(crate::types::heap_bytes).sum())?;
        if visible.hidden(row, first)?.is_some() {
            return Ok(None);
        }
        let sure = !undecidable
            && match filter {
                Some(Some(f)) => {
                    *query::eval(f, &query::scope(table), row, &asked.ctx)? == Value::Bool(true)
                }
                Some(None) => true,
                None => false,
            }
            || parent_taken(changes, table, row, |_| true, quota)?;
        if sure || undecidable {
            visible.may_write(row, first)?;
        }
        Ok((sure || undecidable).then_some(sure))
    };
    let mut held = quota.lease(0, "purge versions")?;
    let named = match filter.flatten() {
        Some(_) if !follows => query::named_keys(&asked, first, &mut held)?,
        _ => None,
    };
    let keys: Box<dyn Iterator<Item = Result<Key>>> = match &named {
        Some(keys) => Box::new(keys.iter().cloned().map(Ok)),
        None => Box::new(first.versioned(table.id)?),
    };
    let (mut cover, mut last, mut taken) = (quota.peak_lease("purge version")?, None, 0);
    for key in keys {
        let key = key?;
        work.passed(1, 0)?;
        // The versions of a key that this statement took go with it.
        if last.as_ref() == Some(&key) || changes.noted(b'N', table.id, &key, quota)? {
            continue;
        }
        let key: &Key = last.insert(key);
        let mut versions = first.versions(table.id, key, TxId::MAX, &mut cover)?;
        let (mut free, mut goes) = (!first.contains(table.id, key)?, false);
        while let Some((commit, row)) = versions.next().transpose()? {
            work.passed(1, 0)?;
            if row.row_ended || goes {
                let mut decoded = quota.lease(row.bytes, "purge version")?;
                let cell = |at| table.cell(&row, at).into_owned();
                let values = loaded(first, &wanted, cell, &mut decoded)?;
                if row.row_ended {
                    goes = passes(changes, &values, false)?.is_some();
                }
                if goes && free {
                    changes.operation = None;
                    take(changes, given, table, key, Some(&values), b'N')?;
                    changes.delete_row(table.id, key)?;
                    if let Some(wanted) = history {
                        follow_versions(changes, given, table, wanted, versions)?;
                    }
                    taken += 1;
                    break;
                }
                let version = key.version_key(commit);
                if goes && !changes.noted(b'E', table.id, &version, quota)? {
                    taken += u64::from(row.row_ended);
                    changes.note(b'E', table.id, &version)?;
                    changes.note(b'V', table.id, key)?;
                    follow(changes, given, table, &values)?;
                }
            }
            // The newest version alone decides for all that a key no row has left.
            free = false;
        }
        changes.part_full(given.part)?;
    }
    let gone = crate::events::erase_gone(
        (given.gateway.policy(), table),
        named.as_deref(),
        (&wanted, &condition),
        quota,
        passes,
        |changes, key, row| {
            taken += u64::from(take(changes, given, table, key, row, b'V')?);
            changes.part_full(given.part)
        },
    )?;
    open.row_events(|saved| {
        crate::events::erase_taken(
            changes,
            saved,
            (table, history),
            quota,
            |bytes| work.passed(1, bytes),
            gone,
            |changes, row| follow(changes, given, table, row),
        )
    })?;
    Ok(taken)
}

/// Takes the vectors that rows deleted or changed earlier left in blocks, by what is told there of
/// the row that left each: its key, its partition key and whose it was. A slot whose row left a
/// version was judged with that version. The rest go when this reader may see and write such a row
/// and it may be meant: by the condition on its table, or with a parent that this statement took or
/// names. So what cannot be told apart goes too, but takes no children with it. One slot of a key
/// taken, or one version, takes all but that of the vector its row has now, also those of rows this
/// reader may not see: nobody loses by it, since no query reads the slot of a row that left, and a
/// kept version has its vector itself. Returns whether it took any.
fn left_in_blocks(
    changes: &mut ChangeSet,
    given: &Given,
    first: &View,
    table: &Table,
    statement: Asked<'_>,
) -> Result<bool> {
    let (quota, width, id) = (given.quota, table.meta.columns.len(), table.id);
    let mut seeing = quota.lease(0, "visibility")?;
    let mut visible = match Visible::new(table, given.gateway, &mut seeing) {
        // A table that no row was reached in may ask for a principal this reader has not.
        Err(Error::PrincipalRequired { .. }) => return Ok(false),
        visible => visible?,
    };
    let (mut held, mut taken) = (quota.lease(0, "purge vectors")?, false);
    let _row = quota.lease((width * (size_of::<Value>() + 1)) as u64, "purge vectors")?;
    crate::vector::for_each_departed_key(
        first,
        table,
        &mut held,
        &mut |column, [tuple, key], slots| {
            given.gateway.breaker().passed(1, 0)?;
            if changes.noted(b'N', id, key, quota)? || changes.noted(b'V', id, key, quota)? {
                return Ok(());
            }
            let partition = column.partition_key.iter().map(|name| table.column(name));
            let partition = partition.collect::<Result<Vec<_>>>()?;
            let damaged = || first.damaged(Damage::LeftSlot);
            let (tuple, own) = (
                tuple.values().ok_or_else(damaged)?,
                key.values().ok_or_else(damaged)?,
            );
            let fixed = partition
                .into_iter()
                .zip(tuple)
                .chain(table.key.iter().copied().zip(own));
            let mut row = vec![(Value::Null, false); width];
            fixed.for_each(|(at, value)| row[at] = (value, true));
            let (mut row, mut told): (Vec<_>, Vec<_>) = row.into_iter().unzip();
            for slot in slots.chunks_exact(4) {
                let Value::Int64(commit) = slot[0] else {
                    return Err(damaged());
                };
                let version = key.version_key(TxId(commit as u64));
                if first.next_version(id, key, TxId(commit as u64))? == Some(version) {
                    continue;
                }
                for (at, value) in table.sight_columns().into_iter().zip(&slot[1..]) {
                    if let Some(at) = at {
                        (row[at], told[at]) = (value.clone(), true);
                    }
                }
                if visible.hidden(&row, first)?.is_some() {
                    continue;
                }
                match visible.may_write(&row, first) {
                    Err(refused) if !refused.is_engine_error() => continue,
                    checked => checked?,
                }
                let meant = condition_holds(given, statement, table, (&row, &told))?;
                let sure = meant == Some(true)
                    || parent_taken(changes, table, &row, |_| true, quota)?
                    || parent_named(given, statement, table, &row)?;
                if sure
                    || meant.is_some()
                    || parent_taken(changes, table, &row, |at| told[at], quota)?
                {
                    take(changes, given, table, key, sure.then_some(&row), b'V')?;
                    taken = true;
                    return Ok(());
                }
            }
            Ok(())
        },
    )?;
    Ok(taken)
}

/// Notes `key` of `table` taken, once (`kind` `N` for a key with a row or a kept version, `V`
/// for one of which only saved row events were taken), and leaves, for each reference by which a
/// child follows its erase, the values this copy of it names, once each whichever copy names
/// them: queued for the live children and noted for the copies of children with no row to meet.
/// A copy taken on doubt gives no `row`: its children are not known to be meant.
/// NULL values follow nothing, nor values a row not taken holds now, in any context. False
/// when the key was taken before.
fn take(
    changes: &mut ChangeSet,
    given: &Given,
    table: &Table,
    key: &Key,
    row: Option<&[Value]>,
    kind: u8,
) -> Result<bool> {
    let quota = given.quota;
    let first = !changes.noted(b'N', table.id, key, quota)?
        && (kind == b'N' || !changes.noted(b'V', table.id, key, quota)?);
    if first {
        changes.note(kind, table.id, key)?;
    }
    if let Some(row) = row {
        follow(changes, given, table, row)?;
    }
    Ok(first)
}

/// The current row or newest version selected the key. Older versions contribute only
/// the tuples by which children followed it, never another selection or affected row.
fn follow_versions(
    changes: &mut ChangeSet,
    given: &Given,
    table: &Table,
    wanted: &[bool],
    versions: impl Iterator<Item = Result<(TxId, Row)>>,
) -> Result<()> {
    for version in versions {
        let (_, row) = version?;
        given.gateway.breaker().passed(1, row.bytes)?;
        let mut held = given.quota.lease(row.bytes, "purge version")?;
        let cell = |at| table.cell(&row, at).into_owned();
        let values = loaded(changes.first(), wanted, cell, &mut held)?;
        follow(changes, given, table, &values)?;
    }
    Ok(())
}

fn follow(changes: &mut ChangeSet, given: &Given, table: &Table, row: &[Value]) -> Result<()> {
    let quota = given.quota;
    for (child, at, r) in followers(given.gateway.policy(), table) {
        let column = |name: &String| Ok(row[table.column(name)?].clone());
        let columns = &r.parent_columns;
        let values = columns.iter().map(column).collect::<Result<Vec<_>>>()?;
        let named = follower(at, &values)?;
        if values.contains(&Value::Null)
            || changes.noted(b'M', child.id, &named, quota)?
            || stage::parent(table, columns, &values, &*changes, given)?
        {
            continue;
        }
        changes.queue(b'F', child.id, &named)?;
        changes.note(b'M', child.id, &named)?;
    }
    Ok(())
}

/// Whether this statement took a parent that `row` follows: the one it names, or any that a
/// reference may name when one of its columns is not `told`.
fn parent_taken(
    changes: &ChangeSet,
    table: &Table,
    row: &[Value],
    told: impl Fn(usize) -> bool,
    quota: &Quota,
) -> Result<bool> {
    let references = table.rules.references.iter().enumerate();
    for (at, r) in references.filter(|(_, r)| r.follows_parent_purge) {
        let mut values: Vec<_> = r.columns.iter().map(|&c| row[c].clone()).collect();
        if !r.columns.iter().all(|&c| told(c)) {
            values.clear();
        }
        let named = follower(at, &values)?;
        let noted = changes.noted_from(b'M', table.id, &named, quota)?;
        if !values.contains(&Value::Null) && noted.is_some_and(|(key, _)| key.starts_with(&named)) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether the statement names the parent that `row` follows: the condition on the parent's table
/// holds for certain by what the reference tells of it.
fn parent_named(given: &Given, statement: Asked<'_>, table: &Table, row: &[Value]) -> Result<bool> {
    let tells = |r: &&Reference| r.columns.iter().all(|&at| row[at] != Value::Null);
    let references = table.rules.references.iter().filter(tells);
    for r in references.filter(|r| r.follows_parent_purge) {
        let parent = given.gateway.policy().require_table(&r.parent)?;
        let width = parent.meta.columns.len();
        let (mut named, mut told) = (vec![Value::Null; width], vec![false; width]);
        for (&at, name) in r.columns.iter().zip(&r.parent_columns) {
            let of = parent.column(name)?;
            (named[of], told[of]) = (row[at].clone(), true);
        }
        if condition_holds(given, statement, parent, (&named, &told))? == Some(true) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether the statement's condition on `table` holds for a row of which only the columns `told`
/// are known: true for certain, false when it may. `None` when the statement does not name the
/// table, or a part of the condition that reads told columns alone is not true.
fn condition_holds(
    given: &Given,
    (selections, rules): Asked<'_>,
    table: &Table,
    (row, told): (&[Value], &[bool]),
) -> Result<Option<bool>> {
    let Some(selection) = selections.iter().find(|s| s.table == table.name) else {
        return Ok(None);
    };
    let mut parts = Vec::new();
    if let Some(condition) = &selection.where_clause {
        query::split_into_terms(condition, BinOp::And, &mut parts);
    }
    let asked = rules[&table.id].0.asked(None, given.params, &[], &[]);
    let (scope, mut sure) = (query::scope(table), true);
    for part in parts {
        let mut reads = vec![false; row.len()];
        query::reads(part, &scope, given.params, &mut reads)?;
        if reads.iter().zip(told).any(|(reads, told)| *reads && !told) {
            sure = false;
        } else if *query::eval(part, &scope, row, &asked.ctx)? != Value::Bool(true) {
            return Ok(None);
        }
    }
    Ok(Some(sure))
}

/// Each reference by which a child of `parent` follows its erase: the child, the reference's
/// place among the child's references, and the reference.
fn followers<'c>(
    catalog: &'c Catalog,
    parent: &'c Table,
) -> impl Iterator<Item = (&'c Table, usize, &'c Reference)> {
    catalog.children(parent).flat_map(move |child| {
        let references = child.rules.references.iter().enumerate();
        references
            .filter(move |(_, r)| r.follows_parent_purge && r.parent == parent.name)
            .map(move |(at, r)| (child, at, r))
    })
}

/// Marks the columns by which children follow this table. Only tuples with a column
/// outside the primary key can differ among the copies of a selected key.
fn followed(catalog: &Catalog, table: &Table, wanted: &mut [bool]) -> Result<bool> {
    let mut history = false;
    for name in catalog.purge_parent_columns(table) {
        let at = table.column(name)?;
        wanted[at] = true;
        history |= !table.key.contains(&at);
    }
    Ok(history)
}

/// The values a reference at `at` among a child's references names, as one key.
fn follower(at: usize, values: &[Value]) -> Result<Key> {
    Key::from_values(&[&[Value::Int64(at as i64)][..], values].concat(), &[])
}

/// The values of the `wanted` columns, each kept beside the row loaded; NULL for the rest.
fn loaded(
    first: &View,
    wanted: &[bool],
    cell: impl Fn(usize) -> Cell,
    held: &mut Lease,
) -> Result<Vec<Value>> {
    held.grow((wanted.len() * size_of::<Value>()) as u64)?;
    let each = wanted.iter().enumerate().map(|(at, &wanted)| match wanted {
        false => Ok(Value::Null),
        true => match cell(at) {
            Cell::Here(value) => Ok(value),
            Cell::Beside(beside) => first.load(&beside, held),
        },
    });
    each.collect()
}
