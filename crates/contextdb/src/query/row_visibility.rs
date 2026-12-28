//! Who is asking, and the one filter that says which rows of a table that reader may see and
//! write.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use super::expression::{EvalContext, reads};
use super::table::Source;
use super::{Breaker, Measurements, Work, check_read_limit};
use crate::memory::{Lease, PeakLease};
use crate::schema::{Catalog, Table};
use crate::sql::Expr;
use crate::store::{self, Key, Read};
use crate::types::excerpt;
use crate::types::{
    ColumnType, ContextId, Error, Principal, Result, ScopeLabel, Subject, Uuid, Value,
};
use crate::user_texts::{OpenOption, WhyUnused};

/// Who is asking. Each rule a reader declares narrows what it is shown; `None` declares
/// nothing for that rule. A reader with no principal acts as [`Principal::HOST`]; one that
/// declares a principal, even the host, is held to that principal's grants. Administrative
/// authority is its own bit, never read from the rules: a narrowed handle that declares none
/// of them still sees every row and is no administrator.
#[derive(Clone)]
pub(crate) struct Reader {
    pub contexts: Option<Arc<BTreeSet<ContextId>>>,
    pub scope_labels: Option<Arc<BTreeSet<ScopeLabel>>>,
    pub principal: Option<Arc<Principal>>,
    pub admin: bool,
}

impl Reader {
    /// The reader that declares nothing, sees everything and administers the store.
    pub(crate) const fn admin() -> Reader {
        Reader {
            contexts: None,
            scope_labels: None,
            principal: None,
            admin: true,
        }
    }

    /// True when some rule can keep a row from this reader.
    pub(super) fn is_narrowed(&self) -> bool {
        self.contexts.is_some() || self.scope_labels.is_some() || self.principal.is_some()
    }

    /// True for the store's administrator.
    pub(crate) fn is_admin(&self) -> bool {
        self.admin
    }
}

/// Refuses `statement`, by its name, to a handle that declared a narrowing.
pub(crate) fn admin(reader: &Reader, statement: Option<&str>) -> Result<()> {
    let statement = statement.filter(|_| !reader.is_admin()).map(str::to_owned);
    statement.map_or(Ok(()), |statement| Err(Error::AdminRequired { statement }))
}

/// What every row is reached through: who asks, the declarations its rules are read from, what
/// stops the read and what it is counted in. It names no view, because a write changes the rows
/// while a filter made from it lives.
#[derive(Clone, Copy)]
pub(crate) struct Gateway<'a> {
    identity: &'a Reader,
    policy: &'a Catalog,
    breaker: &'a Breaker<'a>,
    measurements: &'a Measurements,
}

impl Work<'_> {
    /// The one way a gateway is made: for the reader of this statement, by the rules of `policy`.
    pub(crate) fn gateway<'g>(&'g self, policy: &'g Catalog) -> Gateway<'g> {
        Gateway {
            identity: self.reader,
            policy,
            breaker: &self.breaker,
            measurements: &self.measurements,
        }
    }
}

/// What a table is read for, which says to whose sum its rows go.
#[derive(Clone, Copy)]
pub(super) enum Purpose {
    /// The rows the caller asked for.
    Asked,
    /// A rule a table declares, or the grants that say what a narrowed caller sees.
    Rule,
}

impl<'a> Gateway<'a> {
    pub(crate) fn identity(self) -> &'a Reader {
        self.identity
    }

    pub(crate) fn policy(self) -> &'a Catalog {
        self.policy
    }

    pub(crate) fn breaker(self) -> &'a Breaker<'a> {
        self.breaker
    }

    /// The tables a session may read; `None` for every table.
    pub(super) fn tables(self) -> Option<&'a BTreeSet<String>> {
        self.breaker.limits.tables.as_ref()
    }

    /// Whether a row read for `purpose` is the caller's, by whether he is shown it. One whom no
    /// rule narrows may know of every row a rule reads.
    pub(super) fn is_callers(self, purpose: Purpose, shown: bool) -> bool {
        match purpose {
            Purpose::Asked => shown,
            Purpose::Rule => !self.identity.is_narrowed(),
        }
    }

    /// Counts rows the caller asked for and is shown, before what they hold is looked at.
    pub(super) fn examined(self, rows: u64) -> Result<()> {
        self.count(&self.measurements.examined, rows)
    }

    /// Counts distances worked out for the caller.
    pub(super) fn compared(self, distances: u64) -> Result<()> {
        self.count(&self.measurements.evaluations, distances)
    }

    /// Counts a row that is not the caller's, of `bytes`.
    pub(super) fn beside(self, bytes: u64) -> Result<()> {
        let others = &self.measurements.others;
        others.set(others.get() + 1);
        self.breaker.passed(1, bytes)
    }

    /// Counts an old version of a row, of `bytes`, that a `PURGE` read. Only a caller whom no rule
    /// narrows may learn that it is there.
    pub(crate) fn old_version(self, bytes: u64) -> Result<()> {
        if !self.is_callers(Purpose::Rule, true) {
            return self.beside(bytes);
        }
        self.examined(1)?;
        self.breaker.passed(1, bytes)
    }

    /// Adds `amount` to one of the caller's two counters, and holds them to his limit.
    fn count(self, counter: &Cell<u64>, amount: u64) -> Result<()> {
        let before = self.measurements.work();
        counter.set(counter.get().saturating_add(amount));
        let total = before.saturating_add(amount);
        check_read_limit(OpenOption::Work, total, self.breaker.limits.work)?;
        // A cancel is observed on the next row. Progress is reported every 1024.
        if total / 1024 != before / 1024 {
            self.breaker.report_progress(self.measurements);
            self.breaker.look()?;
        }
        self.breaker.check_not_canceled()
    }

    /// The work the statement may still do; `u64::MAX` under no limit.
    pub(super) fn remaining(self) -> u64 {
        let work = self.breaker.limits.work;
        work.map_or(u64::MAX, |work| {
            work.saturating_sub(self.measurements.work())
        })
    }

    /// Counts one row of the answer, of `bytes`, and holds the answer to its limits.
    pub(super) fn count_result_row(self, bytes: u64) -> Result<()> {
        let (given, limits) = (self.measurements, self.breaker.limits);
        let rows = given.rows.get().saturating_add(1);
        let bytes = given.bytes.get().saturating_add(bytes);
        check_read_limit(OpenOption::ResultRows, rows, limits.result_rows)?;
        check_read_limit(OpenOption::ResultBytes, bytes, limits.result_bytes)?;
        given.rows.set(rows);
        given.bytes.set(bytes);
        if rows.is_multiple_of(1024) {
            self.breaker.report_progress(given);
            self.breaker.check_not_canceled()?;
        }
        Ok(())
    }

    /// Keeps the first index a path left unused, with why; `index` is asked while none is kept.
    pub(super) fn left_unused(
        self,
        index: impl FnOnce() -> Result<Option<(String, WhyUnused)>>,
    ) -> Result<()> {
        let unused = &self.measurements.unused;
        if unused.get().is_none()
            && let Some(index) = index()?
        {
            let _ = unused.set(index);
        }
        Ok(())
    }
}

/// The reader the engine reads its own work through.
pub(super) static ADMIN: Reader = Reader::admin();

/// How many access ids a filter remembers the grants of.
const REMEMBERED: usize = 1024;

/// The bytes a filter is counted for what it remembers, asked for whole before its first row.
const ROOM: u64 = 64 * 1024;

/// The filter of one table for one reader, made for one statement.
pub(crate) struct Visible<'a> {
    pub(super) cover: PeakLease,
    pub(super) table: &'a Table,
    pub(super) gateway: Gateway<'a>,
    /// The table's access column and the grants its rows are asked for; `None` for a reader
    /// that bypasses grants or a table with no access list.
    acl: Option<(usize, Grants<'a>)>,
}

/// The grants of one principal: where they are found, and the ids already looked up.
struct Grants<'a> {
    /// The table of grants, and the position of its access ID column.
    table: &'a Table,
    access: usize,
    /// What a row of it passes when it grants the access ID to the principal's exact issuer
    /// and subject, the values bound in it, and the columns it reads.
    filter: Expr,
    params: HashMap<String, Value>,
    filtered: Vec<bool>,
    /// What a grant kept beside its row is loaded under.
    lease: &'a mut Lease,
    /// Whether the principal holds a grant, for at most the `REMEMBERED` ids looked up last.
    known: BTreeMap<Uuid, bool>,
}

impl<'a> Visible<'a> {
    /// The filter of `table` for the reader of `gateway`. Refuses, before any row, a reader the
    /// table's rules cannot answer.
    pub(crate) fn new(
        table: &'a Table,
        gateway: Gateway<'a>,
        lease: &'a mut Lease,
    ) -> Result<Visible<'a>> {
        let cover = lease.peak_lease();
        let mut acl = None;
        if let Some(GrantTable {
            table: from,
            access_column: access,
            issuer_column,
            subject_column,
            reader_issuer,
            reader_subject,
        }) = grant_table(table, gateway.policy, gateway.identity)?
        {
            let columns = &from.meta.columns;
            let positions = [access, issuer_column, subject_column];
            let named: usize = positions.map(|at| columns[at].name.len()).iter().sum();
            let text = reader_issuer.len() + reader_subject.len();
            lease.grow((4 * (named + text) + 1024 + columns.len()) as u64)?;
            let values = [
                Value::Uuid(Uuid::nil()),
                Value::Text(reader_issuer.to_owned()),
                Value::Text(reader_subject.to_owned()),
            ];
            let (filter, params) = super::table::equal(from, &positions, &values);
            let mut filtered = vec![false; columns.len()];
            reads(&filter, &crate::query::scope(from), &params, &mut filtered)?;
            lease.grow(ROOM)?;
            let grants = Grants {
                table: from,
                access,
                filter,
                params,
                filtered,
                lease,
                known: BTreeMap::new(),
            };
            let column = table.rules.acl.as_ref().map(|(column, ..)| *column);
            acl = column.map(|column| (column, grants));
        }
        Ok(Visible {
            table,
            gateway,
            acl,
            cover,
        })
    }

    /// Whether no label and no grant decides on this reader's rows.
    pub(super) fn contexts_alone(&self) -> bool {
        let labels = &self.table.rules.scope_labels;
        self.acl.is_none() && (labels.is_none() || self.gateway.identity.scope_labels.is_none())
    }

    /// Marks the columns of a row that the filter reads.
    pub(crate) fn reads(&self, read: &mut [bool]) {
        let (rules, reader) = (&self.table.rules, self.gateway.identity);
        let context = rules.context_column.filter(|_| reader.contexts.is_some());
        let label = rules.scope_labels.as_ref().map(|(column, _)| *column);
        let label = label.filter(|_| reader.scope_labels.is_some());
        let access = self.acl.as_ref().map(|(column, _)| *column);
        for column in [context, label, access].into_iter().flatten() {
            read[column] = true;
        }
    }

    /// Refuses a new or changed row the reader may not write.
    pub(crate) fn may_write(&mut self, row: &[Value], read: &dyn Read) -> Result<()> {
        self.refusal(|column| row.get(column), read, true)?
            .map_or(Ok(()), Err)
    }

    /// Whether the reader may see the row with this key. It is not handed on.
    pub(crate) fn sees_key(&mut self, read: &dyn Read, key: &Key) -> Result<bool> {
        let (table, mut cover) = (self.table, self.cover.peak_lease());
        let Some(row) = read.row(table.id, key, &mut cover)? else {
            return Ok(false);
        };
        self.gateway.beside(row.bytes)?;
        let kept = Cell::new(None);
        let value = |at| match row.cells.get(at) {
            Some(store::Cell::Here(value)) => Some(value),
            Some(store::Cell::Beside(beside)) => {
                kept.set(Some((at, beside)));
                None
            }
            None => table.missing.get(at),
        };
        let seen = self.sees(read, value)?;
        // Only a label can be kept beside the row. Load it if the filter asked for it.
        let Some((at, beside)) = kept.get() else {
            return Ok(seen);
        };
        let mut loaded = cover.lease();
        let label = read.load(beside, &mut loaded)?;
        self.sees(read, |column| match column == at {
            true => Some(&label),
            false => value(column),
        })
    }

    /// Whether the reader may see a row whose values are in column order.
    pub(crate) fn sees<'v>(
        &mut self,
        read: &dyn Read,
        value: impl Fn(usize) -> Option<&'v Value>,
    ) -> Result<bool> {
        self.refusal(value, read, false)
            .map(|refusal| refusal.is_none())
    }

    /// The refusal of the first rule that keeps the reader from a row, whose values are in
    /// column order: its Context, then its label, then its grant. It has the table's whole name,
    /// under which refused writes are counted.
    fn refusal<'v>(
        &mut self,
        value: impl Fn(usize) -> Option<&'v Value>,
        read: &dyn Read,
        write: bool,
    ) -> Result<Option<Error>> {
        let (table, reader) = (self.table, self.gateway.identity);
        if let Some(refusal) = outside(table, reader, write, &value) {
            return Ok(Some(refusal));
        }
        if let Some((column, grants)) = &mut self.acl {
            let held = match value(*column) {
                Some(Value::Uuid(id)) => grants.holds(*id, self.gateway, read)?,
                _ => false,
            };
            if !held {
                let table = table.name.clone();
                return Ok(Some(Error::AclDenied { table }));
            }
        }
        Ok(None)
    }
}

/// The grant table a reader's grants are looked up in, and what a grant must hold to match.
struct GrantTable<'a> {
    /// The table that holds the grants.
    table: &'a Table,
    /// The place of the column a grant names the access ID in.
    access_column: usize,
    /// The place of the `issuer` column.
    issuer_column: usize,
    /// The place of the `subject` column.
    subject_column: usize,
    /// The issuer of the reader's principal, which a grant's `issuer` equals.
    reader_issuer: &'a str,
    /// The name of the reader's principal, which a grant's `subject` equals.
    reader_subject: &'a str,
}

/// The grant table a reader looks its grants up in, the positions of its access ID, issuer and
/// subject columns, and the reader's issuer and subject; `None` for a table with no access
/// list, or a reader that declares no Context, label or principal, who bypasses grants but
/// gains no administrative right. Refuses a reader with no issued actor, then a grant table
/// that is missing or whose columns are missing or of another type, before any row.
fn grant_table<'a>(
    table: &Table,
    catalog: &'a Catalog,
    reader: &'a Reader,
) -> Result<Option<GrantTable<'a>>> {
    let Some((column, from, access)) = &table.rules.acl else {
        return Ok(None);
    };
    if !reader.is_narrowed() {
        return Ok(None);
    }
    let Some(Subject::Id(issued)) = reader.principal.as_deref().map(Principal::actor) else {
        return Err(Error::PrincipalRequired {
            table: table.name.clone(),
        });
    };
    let protected = &table.meta.columns[*column].name;
    let grants = catalog
        .table(from)
        .ok_or_else(|| Error::GrantTableNotFound {
            table: excerpt(&table.name),
            column: excerpt(protected),
            grants: excerpt(from),
            access: excerpt(access),
        })?;
    let column = |name: &str, wanted: ColumnType| {
        let found = grants.meta.columns.iter().position(|c| c.name == name);
        let at = found.ok_or_else(|| Error::GrantColumnNotFound {
            grants: excerpt(from),
            column: excerpt(name),
            wanted,
        })?;
        match grants.meta.columns[at].column_type {
            actual if actual == wanted => Ok(at),
            actual => Err(Error::GrantColumnType {
                grants: excerpt(from),
                column: excerpt(name),
                wanted,
                actual,
            }),
        }
    };
    Ok(Some(GrantTable {
        table: grants,
        access_column: column(access, ColumnType::Uuid)?,
        issuer_column: column("issuer", ColumnType::Text)?,
        subject_column: column("subject", ColumnType::Text)?,
        reader_issuer: issued.issuer(),
        reader_subject: issued.name(),
    }))
}

/// Checks the grant columns this reader needs for a standalone write.
/// Reads only the catalog. Row permissions are checked when the statement runs.
pub(crate) fn check_write_grant_table(
    plan: &crate::sql::Plan,
    catalog: &Catalog,
    reader: &Reader,
) -> Result<()> {
    let check = |name: &String| match catalog.table(name) {
        Some(table) => grant_table(table, catalog, reader).map(drop),
        None => Ok(()),
    };
    match plan {
        // Every table it names. One that follows is checked once a row of it is reached.
        crate::sql::Plan::Purge(named) => named.iter().try_for_each(|each| check(&each.table)),
        _ => plan.written_table().map_or(Ok(()), check),
    }
}

/// Whether the reader may see a row of this Context. A row with no Context is in no reader's
/// Contexts.
pub(super) fn sees_context(reader: &Reader, context: Option<ContextId>) -> bool {
    let own = reader.contexts.as_ref();
    own.is_none_or(|own| context.is_some_and(|context| own.contains(&context)))
}

/// The refusal of the Context rule or the label rule of `table`, in that order, when one keeps
/// `reader` from a row whose values `value` gives by column. A row is under a label the table lists,
/// for the reading or the writing that is asked, and the reader holds; a table with one list for
/// both hides no row.
fn outside<'v>(
    table: &Table,
    reader: &Reader,
    write: bool,
    value: impl Fn(usize) -> Option<&'v Value>,
) -> Option<Error> {
    let table_name = || table.name.clone();
    let context = |column| match value(column) {
        Some(Value::Uuid(id)) => Some(ContextId(*id)),
        _ => None,
    };
    if let Some(column) = table.rules.context_column
        && !sees_context(reader, context(column))
    {
        return Some(Error::ContextScopeViolation {
            table: table_name(),
        });
    }
    if let (Some(held), Some((column, labels))) = (&reader.scope_labels, &table.rules.scope_labels)
    {
        let listed = match (&labels.write, write) {
            (Some(written), true) => written,
            (Some(_), false) | (None, true) => &labels.read,
            (None, false) => return None,
        };
        if !matches!(value(*column), Some(Value::Text(label))
            if listed.contains(label) && held.iter().any(|held| held.0 == *label))
        {
            return Some(Error::ScopeLabelViolation {
                table: table_name(),
            });
        }
    }
    None
}

impl Grants<'_> {
    /// Whether the principal holds a grant for this access id.
    fn holds(&mut self, id: Uuid, gateway: Gateway<'_>, read: &dyn Read) -> Result<bool> {
        if let Some(known) = self.known.get(&id) {
            return Ok(*known);
        }
        let found = self.find(id, gateway, read)?;
        if self.known.len() == REMEMBERED {
            self.known.clear();
        }
        self.known.insert(id, found);
        Ok(found)
    }

    /// Looks the id up in the table of grants, as any statement reads that table: through the
    /// index its filter can use, and row by row when there is none. A grant counts when it
    /// names the principal and the reader's Contexts and labels let it see the row of the
    /// grant; the access rule of the table of grants itself is not asked.
    fn find(&mut self, id: Uuid, gateway: Gateway<'_>, read: &dyn Read) -> Result<bool> {
        let access = self.table.meta.columns[self.access].name.clone();
        self.params.insert(access, Value::Uuid(id));
        let seen = Visible {
            cover: self.lease.peak_lease(),
            table: self.table,
            gateway,
            acl: None,
        };
        let kept = super::Kept::new(self.lease.peak_lease());
        let ctx = EvalContext::new(&self.params, 0, &kept, gateway.breaker());
        let source = Source::granting(Some(&self.filter), &ctx, read, seen)
            .reading(self.filtered.clone(), &self.filtered);
        let path = source.choose(&[], &[])?;
        let mut found = false;
        source.walk(&path, self.lease, |_, _, bytes, lease| {
            lease.shrink(bytes);
            found = true;
            Ok(false)
        })?;
        Ok(found)
    }
}
