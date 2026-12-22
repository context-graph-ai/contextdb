//! Plans stored functions and binds the firing row columns they read.

use std::sync::Arc;

use super::{Catalog, Table};
use crate::memory::{self, Lease, Owned, Quota};
use crate::sql::{self, Plan};
use crate::store::Read;
use crate::types::{Error, FunctionDecl, Result, Value};

/// The values of the firing row that a function's statement reads.
pub(crate) enum RowRead {
    Nothing,
    Columns { table: String, columns: Vec<String> },
}

/// The parameter name a function's statement reads column `column` of the firing row by,
/// `table.column`: `table.len() + 1 + column.len()` bytes, charged before it is made.
pub(crate) fn param_name(table: &str, column: &str) -> String {
    format!("{table}.{column}")
}

impl RowRead {
    /// Bind only requested columns. Rows and events can predate ALTER TABLE.
    pub(crate) fn bind(
        &self,
        table: &Table,
        held: &mut Lease,
        mut read: impl FnMut(usize, &str, &mut Lease) -> Result<Option<Value>>,
    ) -> Result<std::collections::HashMap<String, Value>> {
        let Self::Columns { table: of, columns } = self else {
            return Ok(Default::default());
        };
        let entry = memory::node::<(String, Value)>() + of.len() as u64 + 1;
        held.grow(columns.iter().map(|c| entry + c.len() as u64).sum())?;
        let mut params = std::collections::HashMap::with_capacity(columns.len());
        for column in columns {
            let at = table.column(column)?;
            let value = match read(at, column, held)? {
                Some(value) => value,
                None => table.default_value(at, held)?,
            };
            params.insert(param_name(of, column), value);
        }
        Ok(params)
    }
}

impl Table {
    pub(crate) fn default_value(&self, at: usize, held: &mut Lease) -> Result<Value> {
        let default = &self.missing[at];
        held.grow(crate::types::heap_bytes(default))?;
        Ok(default.clone())
    }
}

/// A function as the catalog keeps it. The plan is made when the function is declared and when
/// the store is opened, and is charged with the entry, so a firing plans nothing.
pub(crate) struct Function {
    pub(crate) declared: FunctionDecl,
    pub(crate) plan: Plan,
    pub(crate) reads: RowRead,
}

impl Function {
    /// Plans the function's text and says which row values it reads, charged to what it holds.
    /// A `$name` not written `$table.column`, and the names of two tables, are refused with
    /// `PlanError`. The tables and columns are not looked up here.
    pub(super) fn planned(declared: &FunctionDecl, quota: &Quota) -> Result<(Function, Lease)> {
        let body = sql::function_body(&declared.text, quota)?;
        let mut reads = RowRead::Nothing;
        for name in body.names {
            let Some((table, column)) = name.split_once('.') else {
                return Err(Error::PlanError(format!(
                    "${name} in function '{}' names no column of the firing row: write \
                     $table.column",
                    declared.name
                )));
            };
            match &mut reads {
                RowRead::Nothing => {
                    let (table, columns) = (table.to_owned(), vec![column.to_owned()]);
                    reads = RowRead::Columns { table, columns };
                }
                RowRead::Columns {
                    table: read,
                    columns,
                } if read == table => {
                    columns.push(column.to_owned());
                }
                RowRead::Columns { table: read, .. } => {
                    return Err(Error::PlanError(format!(
                        "function '{}' reads the rows of two tables, '{read}' and '{table}': a \
                         function reads the one row that fired it",
                        declared.name
                    )));
                }
            }
        }
        let function = Function {
            declared: declared.clone(),
            plan: body.plan,
            reads,
        };
        Ok((function, body.held))
    }

    /// Refuses a table or a column the function reads and `catalog` lacks.
    pub(super) fn check_reads(&self, catalog: &Catalog) -> Result<()> {
        let RowRead::Columns { table, columns } = &self.reads else {
            return Ok(());
        };
        let found = catalog.table(table);
        let found = found.ok_or_else(|| Error::TableNotFound(table.clone()))?;
        columns
            .iter()
            .try_for_each(|column| found.column(column).map(drop))
    }
}

impl Catalog {
    /// The function of this name.
    pub(crate) fn function(&self, name: &str) -> Option<&Function> {
        self.functions.get(name).map(|f| &***f)
    }

    /// The shared entry of the function of this name, whose identity changes when it is
    /// declared again.
    pub(crate) fn function_entry(
        &self,
        name: &str,
        from: &dyn Read,
    ) -> Result<&Arc<Owned<Function>>> {
        self.functions
            .get(name)
            .ok_or_else(|| from.damaged("invalid stored event dependency"))
    }
}
