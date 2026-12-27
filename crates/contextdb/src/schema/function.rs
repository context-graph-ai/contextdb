//! Plans stored functions and binds the values they read: columns of the firing row, and what a
//! sink's function can know of its event.

use std::collections::HashMap;
use std::sync::Arc;

use super::{Catalog, Table};
use crate::memory::{self, Lease, Owned, Quota};
use crate::sql::{self, Plan};
use crate::store::Read;
use crate::types::event::EventId;
use crate::types::{ColumnType, Damage, Error, FunctionDecl, Result, Value, excerpt, heap_bytes};

/// What a sink's function can read of the event it got. These names have no dot, and a column of
/// the firing row always has one, so neither can be taken for the other.
const EVENT_VALUES: [(&str, ColumnType); 3] = [
    ("event_id", ColumnType::Text),
    ("event_at", ColumnType::Timestamp),
    ("event_route", ColumnType::Text),
];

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
    ) -> Result<HashMap<String, Value>> {
        let Self::Columns { table: of, columns } = self else {
            return Ok(Default::default());
        };
        let entry = memory::node::<(String, Value)>() + of.len() as u64 + 1;
        held.grow(columns.iter().map(|c| entry + c.len() as u64).sum())?;
        let mut params = HashMap::with_capacity(columns.len());
        for column in columns {
            let at = table.column(column)?;
            let value = match read(at, column, held)? {
                Some(value) => value,
                None => table.value_for_missing_cell(at, held)?,
            };
            params.insert(param_name(of, column), value);
        }
        Ok(params)
    }
}

impl Table {
    pub(crate) fn value_for_missing_cell(&self, at: usize, held: &mut Lease) -> Result<Value> {
        let default = &self.missing[at];
        held.grow(heap_bytes(default))?;
        Ok(default.clone())
    }
}

/// A function as the catalog keeps it. The plan is made when the function is declared and when
/// the store is opened, and is charged with the entry, so a firing plans nothing.
pub(crate) struct Function {
    pub(crate) declared: FunctionDecl,
    pub(crate) plan: Plan,
    /// What the record of statements keeps a run of it under.
    pub(crate) form: Arc<str>,
    pub(crate) reads: RowRead,
    /// Those of [`EVENT_VALUES`] that it names.
    pub(crate) event_values: Vec<(&'static str, ColumnType)>,
}

impl Function {
    /// Plans the function's text and says which row values it reads, charged to what it holds.
    /// A `$name` that is neither `$table.column` nor a value of the event, and the names of two
    /// tables, are refused. The tables and columns are not looked up here.
    pub(super) fn planned(declared: &FunctionDecl, quota: &Quota) -> Result<(Function, Lease)> {
        let body = sql::function_body(&declared.text, quota)?;
        let (mut reads, mut event_values) = (RowRead::Nothing, Vec::new());
        for name in body.names {
            let Some((table, column)) = name.split_once('.') else {
                let known = EVENT_VALUES.into_iter().find(|(known, _)| *known == name);
                event_values.push(known.ok_or_else(|| Error::FunctionParameter {
                    function: excerpt(&declared.name),
                    parameter: excerpt(name),
                })?);
                continue;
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
                    return Err(Error::FunctionReadsTwoTables {
                        function: excerpt(&declared.name),
                        first: excerpt(read),
                        second: excerpt(table),
                    });
                }
            }
        }
        let function = Function {
            declared: declared.clone(),
            plan: body.plan,
            form: body.form,
            reads,
            event_values,
        };
        Ok((function, body.held))
    }

    /// Puts what the function names of its event, its id, time and route, among its `params`.
    /// `None` is for a trigger's function, which runs before the event is saved: they are NULL.
    pub(crate) fn bind_event_values(
        &self,
        event: Option<(EventId, i64, &str)>,
        params: &mut HashMap<String, Value>,
        held: &mut Lease,
    ) -> Result<()> {
        for &(name, _) in &self.event_values {
            let value = match (event, name) {
                (None, _) => Value::Null,
                (Some((id, ..)), "event_id") => Value::Text(id.to_string()),
                (Some((_, at, _)), "event_at") => Value::Timestamp(at),
                (Some((.., route)), _) => Value::Text(route.to_owned()),
            };
            held.grow(memory::node::<(String, Value)>() + name.len() as u64 + heap_bytes(&value))?;
            params.insert(name.to_owned(), value);
        }
        Ok(())
    }

    /// Refuses a table or a column the function reads and `catalog` lacks.
    pub(super) fn check_reads(&self, catalog: &Catalog) -> Result<()> {
        let RowRead::Columns { table, columns } = &self.reads else {
            return Ok(());
        };
        let found = catalog.require_table(table)?;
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
            .ok_or_else(|| from.damaged(Damage::StoredLink))
    }
}
