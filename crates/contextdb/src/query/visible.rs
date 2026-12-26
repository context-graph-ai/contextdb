//! Who is asking, and the one filter that says which rows of a table that reader may see and
//! write.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use super::Work;
use super::expression::{EvalContext, reads};
use super::table::Source;
use crate::memory::{Lease, PeakLease};
use crate::schema::{Catalog, Table};
use crate::sql::Expr;
use crate::store::Read;
use crate::types::excerpt;
use crate::types::{
    ColumnType, ContextId, Error, Principal, Result, ScopeLabel, Subject, Uuid, Value,
};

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

    /// True for the store's administrator.
    pub(crate) fn is_admin(&self) -> bool {
        self.admin
    }
}

/// What every row is reached through: who asks, the declarations its rules are read from, and
/// what the read is counted and stopped by. It names no view, because a write changes the rows
/// while a filter made from it lives.
#[derive(Clone, Copy)]
pub(crate) struct Gateway<'a> {
    identity: &'a Reader,
    policy: &'a Catalog,
    breaker: &'a Work<'a>,
    /// Whether the rows of this read count in the statement's `rows_examined`.
    in_rows_examined: bool,
}

impl<'a> Gateway<'a> {
    pub(crate) fn new(identity: &'a Reader, policy: &'a Catalog, breaker: &'a Work<'a>) -> Self {
        Gateway {
            identity,
            policy,
            breaker,
            in_rows_examined: true,
        }
    }

    /// What the engine reads for itself, with no reader who asks.
    pub(crate) fn engine(policy: &'a Catalog, breaker: &'a Work<'a>) -> Self {
        Gateway::new(&ADMIN, policy, breaker).engine_read()
    }

    /// The engine's own read inside somebody's statement: its rows are not in `rows_examined`.
    pub(crate) fn engine_read(self) -> Self {
        Gateway {
            in_rows_examined: false,
            ..self
        }
    }

    /// The same read with every row shown.
    pub(super) fn as_admin(self) -> Self {
        Gateway {
            identity: &ADMIN,
            ..self
        }
    }

    /// The engine's read of rows the reader may not see. For a narrowed reader it is not in
    /// `rows_examined`, which would say that they are there.
    pub(crate) fn as_engine(self) -> Self {
        match self.identity.is_admin() {
            true => self,
            false => self.engine_read().as_admin(),
        }
    }

    pub(crate) fn identity(self) -> &'a Reader {
        self.identity
    }

    pub(crate) fn policy(self) -> &'a Catalog {
        self.policy
    }

    pub(crate) fn breaker(self) -> &'a Work<'a> {
        self.breaker
    }

    /// The tables a session may read; `None` for every table.
    pub(super) fn tables(self) -> Option<&'a BTreeSet<String>> {
        self.breaker.limits.tables.as_ref()
    }

    pub(super) fn in_rows_examined(self) -> bool {
        self.in_rows_examined
    }

    /// Adds rows read or distances worked out to the statement's counter of them.
    pub(super) fn count(self, counter: &Cell<u64>, amount: u64) -> Result<()> {
        match self.in_rows_examined {
            true => self.breaker.count(counter, amount),
            false => self.breaker.passed(amount, 0),
        }
    }
}

/// The reader the engine reads its own work through.
static ADMIN: Reader = Reader::admin();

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

    /// `None` for a row the reader may see, and otherwise the refusal of the rule that hides
    /// it.
    pub(crate) fn hidden(&mut self, row: &[Value], read: &dyn Read) -> Result<Option<Error>> {
        self.refusal(|column| row.get(column), read, false)
    }

    /// Refuses a new or changed row the reader may not write.
    pub(crate) fn may_write(&mut self, row: &[Value], read: &dyn Read) -> Result<()> {
        self.refusal(|column| row.get(column), read, true)?
            .map_or(Ok(()), Err)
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
    let declares = reader.contexts.is_some() || reader.scope_labels.is_some();
    let Some((column, from, access)) = &table.rules.acl else {
        return Ok(None);
    };
    if !declares && reader.principal.is_none() {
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
    match plan.written_table().and_then(|name| catalog.table(name)) {
        Some(table) => grant_table(table, catalog, reader).map(drop),
        None => Ok(()),
    }
}

/// The refusal of the Context rule or the label rule of `table`, in that order, when one keeps
/// `reader` from a row whose values `value` gives by column. A row with no Context is in no
/// reader's Contexts. A row is under a label the table lists, for the reading or the writing
/// that is asked, and the reader holds; a table with one list for both hides no row.
fn outside<'v>(
    table: &Table,
    reader: &Reader,
    write: bool,
    value: impl Fn(usize) -> Option<&'v Value>,
) -> Option<Error> {
    let table_name = || table.name.clone();
    if let (Some(contexts), Some(column)) = (&reader.contexts, table.rules.context_column)
        && !matches!(value(column), Some(Value::Uuid(id)) if contexts.contains(&ContextId(*id)))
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
            gateway: gateway.engine_read(),
            acl: None,
        };
        let kept = super::Kept::new(self.lease.peak_lease());
        let ctx = EvalContext::new(&self.params, 0, &kept);
        let source = Source::new(Some(&self.filter), &ctx, read, seen)
            .reading(self.filtered.clone(), &self.filtered);
        let mut path = source.choose(&[], &[])?;
        // A grant row the reader may not see is no grant, however the lookup names it.
        path.one = false;
        let mut found = false;
        source.walk(&path, self.lease, |_, _, bytes, lease| {
            lease.shrink(bytes);
            found = true;
            Ok(false)
        })?;
        Ok(found)
    }
}
