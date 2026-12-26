//! A `COUNT(*)` answered with no row read.

use super::expression::{EvalContext, Scope};
use super::filter::{self, Columns, Reading, pins};
use super::row_visibility::Reader;
use crate::schema::{Table, count_index, render};
use crate::sql::Expr;
use crate::store::{Key, Read};
use crate::types::{Result, SortDirection, Value};
use crate::user_texts::{PlanLine, WhyUnused};

/// The number of rows of `table` that pass `filter`, when it is known with no row read: the
/// table's own count with no filter; one kept number when the filter gives one value for each
/// column of a kept count, and says nothing else.
///
/// When the statement is explained the choice is said and no number is read: the number is 0.
///
/// `None` otherwise, said as the count that would answer when the filter gives values alone:
/// the path the statement takes then counts the rows, by their keys or entries when it can.
pub(crate) fn count_without_rows(
    table: &Table,
    scope: &Scope,
    filter: Option<&Expr>,
    reader: &Reader,
    ctx: &EvalContext,
    read: &dyn Read,
) -> Result<Option<u64>> {
    let counted = |line: &dyn Fn() -> String, of: &dyn Fn() -> Result<u64>| {
        ctx.say(line);
        ctx.said.map_or_else(of, |_| Ok(0)).map(Some)
    };
    let columns = Columns {
        scope,
        table: Some(table),
    };
    let reading = filter::read(filter, &columns, ctx)?;
    let pins = match given_values(reader, &reading) {
        Ok(pins) => pins,
        Err(why) => {
            say_unused(table, ctx, why);
            return Ok(None);
        }
    };
    if filter.is_none() {
        return counted(&|| used(table, &[]), &|| read.row_count(table.id));
    }
    // The values given for these columns, when every one of them is given.
    let given = |columns: &mut dyn Iterator<Item = usize>| -> Option<Vec<Value>> {
        let value = |column| {
            pins.iter()
                .find(|pin| pin.0 == column)
                .map(|pin| pin.1.clone())
        };
        columns.map(value).collect()
    };

    for count in &table.rules.counts {
        let columns = table.count_columns(count);
        let values = given(&mut columns.iter().map(|column| column.0));
        if let Some(values) = values.filter(|values| values.len() == pins.len()) {
            let directions: Vec<_> = columns.iter().map(|column| column.1).collect();
            let key = Key::from_values(&values, &directions)?;
            // Every column of the count is given, so the key is one group's whole key.
            return counted(&|| used(table, columns), &|| {
                read.maintained_count(count.id, &key)
            });
        }
    }
    say_undeclared(table, ctx, pins.iter().map(|pin| pin.0));
    Ok(None)
}

/// The one value that the filter gives to each column it names; or why no kept count can answer.
pub(super) fn given_values<'r>(
    reader: &Reader,
    reading: &'r Reading,
) -> std::result::Result<Vec<(usize, &'r Value)>, WhyUnused> {
    if !reader.is_admin() {
        return Err(WhyUnused::NarrowedReader);
    }
    pins(reading).ok_or(WhyUnused::ColumnWithoutValue)
}

/// Says why the counts that the table keeps do not answer.
pub(super) fn say_unused(table: &Table, ctx: &EvalContext, why: WhyUnused) {
    if !table.rules.counts.is_empty() {
        ctx.say(|| PlanLine::CountUnused { why }.to_string());
    }
}

/// The names of `columns` of `table`, between commas.
pub(super) fn names(table: &Table, columns: impl Iterator<Item = usize>) -> String {
    let names: Vec<String> = columns
        .map(|at| render::name(&table.meta.columns[at].name))
        .collect();
    names.join(", ")
}

/// The line of an explanation for a count the kept count over `columns` answers.
pub(super) fn used(table: &Table, columns: &[(usize, SortDirection)]) -> String {
    let columns = names(table, columns.iter().map(|column| column.0));
    PlanLine::CountUsed { columns }.to_string()
}

/// Says, for a count that no kept count answers, the statement that would declare one over the
/// columns `wanted`, beside the lists the table keeps already; nothing where it would be refused.
pub(super) fn say_undeclared(
    table: &Table,
    ctx: &EvalContext,
    wanted: impl Iterator<Item = usize> + Clone,
) {
    if ctx.said.is_none() {
        return;
    }
    let name = |at: usize| (table.meta.columns[at].name.clone(), SortDirection::Asc);
    let list: Vec<_> = wanted.clone().map(name).collect();
    if count_index(&table.name, &table.meta, &list).is_err() {
        return;
    }
    let kept = table.rules.counts.iter().map(|count| {
        let columns = names(
            table,
            table.count_columns(count).iter().map(|column| column.0),
        );
        format!("({columns}), ")
    });
    let line = PlanLine::CountNotDeclared {
        table: render::name(&table.name),
        lists: format!("{}({})", kept.collect::<String>(), names(table, wanted)),
    };
    ctx.say(|| line.to_string());
}
