//! Who is asking, and the one filter that says which rows of a table that reader may see and
//! write.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use super::expression::{EvalContext, reads};
use super::table::Source;
use crate::memory::{Lease, PeakLease};
use crate::schema::{Catalog, Table};
use crate::sql::Expr;
use crate::store::Read;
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
    pub(crate) fn admin() -> Reader {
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

/// How many access ids a filter remembers the grants of.
const REMEMBERED: usize = 1024;

/// The bytes a filter is counted for what it remembers, asked for whole before its first row.
const ROOM: u64 = 64 * 1024;

/// The filter of one table for one reader, made for one statement.
pub(crate) struct Visible<'a> {
    pub(super) cover: PeakLease,
    table: &'a Table,
    reader: &'a Reader,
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
    /// The filter of `table` for `reader`. Refuses, before any row, a reader the table's rules
    /// cannot answer.
    pub(crate) fn new(
        table: &'a Table,
        catalog: &'a Catalog,
        reader: &'a Reader,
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
        }) = grant_table(table, catalog, reader)?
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
            reader,
            acl,
            cover,
        })
    }

    /// Marks the columns of a row that the filter reads.
    pub(crate) fn reads(&self, read: &mut [bool]) {
        let rules = &self.table.rules;
        let context = rules
            .context_column
            .filter(|_| self.reader.contexts.is_some());
        let label = rules.scope_labels.as_ref().map(|(column, _)| *column);
        let label = label.filter(|_| self.reader.scope_labels.is_some());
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

    /// The refusal of the first rule that keeps the reader from `row`, whose values are in
    /// column order: its Context, then its label, then its grant.
    pub(crate) fn sees<'v>(
        &mut self,
        read: &dyn Read,
        value: impl Fn(usize) -> Option<&'v Value>,
    ) -> Result<bool> {
        self.refusal(value, read, false)
            .map(|refusal| refusal.is_none())
    }

    fn refusal<'v>(
        &mut self,
        value: impl Fn(usize) -> Option<&'v Value>,
        read: &dyn Read,
        write: bool,
    ) -> Result<Option<Error>> {
        let (table, reader) = (self.table, self.reader);
        if let Some(refusal) = outside(table, reader, write, &value) {
            return Ok(Some(refusal));
        }
        if let Some((column, grants)) = &mut self.acl {
            let held = match value(*column) {
                Some(Value::Uuid(id)) => grants.holds(*id, reader, read)?,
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
    let invalid = |reason: String| Error::SchemaInvalid { reason };
    let protected = &table.meta.columns[*column].name;
    let grants = catalog.table(from).ok_or_else(|| {
        invalid(format!(
            "ACL REFERENCES '{from}.{access}' on '{}.{protected}': grant table '{from}' does not exist",
            table.name
        ))
    })?;
    let column = |role: &str, name: &str, wanted: ColumnType| {
        let found = grants.meta.columns.iter().position(|c| c.name == name);
        let at = found.ok_or_else(|| {
            invalid(format!(
                "ACL grant table '{from}' is missing {role} column '{name}' (expected {wanted})"
            ))
        })?;
        match grants.meta.columns[at].column_type {
            actual if actual == wanted => Ok(at),
            actual => Err(invalid(format!(
                "ACL grant table '{from}' {role} column '{name}' must be {wanted}, found {actual}"
            ))),
        }
    };
    Ok(Some(GrantTable {
        table: grants,
        access_column: column("access ID", access, ColumnType::Uuid)?,
        issuer_column: column("issuer", "issuer", ColumnType::Text)?,
        subject_column: column("subject", "subject", ColumnType::Text)?,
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
    use crate::sql::Plan::{Delete, Insert, Update};
    let name = match plan {
        Insert(insert) => &insert.table,
        Update(update) => &update.table,
        Delete(delete) => &delete.table,
        _ => return Ok(()),
    };
    match catalog.table(name) {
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
    fn holds(&mut self, id: Uuid, reader: &Reader, read: &dyn Read) -> Result<bool> {
        if let Some(known) = self.known.get(&id) {
            return Ok(*known);
        }
        let found = self.find(id, reader, read)?;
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
    fn find(&mut self, id: Uuid, reader: &Reader, read: &dyn Read) -> Result<bool> {
        let access = self.table.meta.columns[self.access].name.clone();
        self.params.insert(access, Value::Uuid(id));
        let seen = Visible {
            cover: self.lease.peak_lease(),
            table: self.table,
            reader,
            acl: None,
        };
        let kept = super::Kept::new(self.lease.peak_lease());
        let ctx = EvalContext::new(&self.params, 0, &kept);
        let source = Source::new(self.table, Some(&self.filter), &ctx, read, seen)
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
