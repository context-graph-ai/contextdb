//! The rules of a declared table beyond its columns, its key and its UNIQUE rules: what a
//! CREATE TABLE may say of them, the combinations that cannot stand, and what the table keeps.

use super::Catalog;
use super::check::{allocate_id, engine_index};
use super::dependencies::{check_purge_parent, purge_event_exclusion};
use crate::memory::Quota;
use crate::sql::ast;
use crate::sql::plan::CreateTablePlan;
use crate::store::CountId;
use crate::types::{
    ColumnType, ConflictPolicy, Error, History, IndexDecl, IndexType, KeptCounts, Result,
    SortDirection, SyncDirection, TableMeta, VectorIndexRef, excerpt, listed,
};

/// What a table keeps of its declaration beside `TableMeta`. A column is its place in
/// `meta.columns`; a state, an edge type and a label keep the letters they were written in.
#[derive(Debug, Clone, Default)]
pub(crate) struct Rules {
    /// The columns declared IMMUTABLE.
    pub immutable_columns: Vec<usize>,
    /// The columns declared NOT IN EVENTS.
    pub event_excluded_columns: Vec<usize>,
    pub references: Vec<Reference>,
    pub propagate_edges: Vec<ast::EdgePropagation>,
    /// The states of `PROPAGATE ON STATE ... EXCLUDE VECTOR`.
    pub exclude_vector_states: Vec<String>,
    pub delivery_manifest: Vec<String>,
    pub edge_discard: Option<ast::EdgeDiscard>,
    /// The counts the table keeps: the lists of MAINTAIN COUNT, or every beginning of every
    /// index under ALL PREFIXES.
    pub counts: Vec<Count>,
    /// The column declared CONTEXT_ID.
    pub context_column: Option<usize>,
    /// The column that holds a row's labels, and the labels a reader and a writer need.
    pub scope_labels: Option<(usize, ast::ScopeLabels)>,
    /// The column declared ACL, then the table and the column of grants it references.
    pub acl: Option<(usize, String, String)>,
    pub rank_policies: Vec<RankPolicy>,
    pub expires_column: Option<usize>,
    pub retain_since: Option<u32>,
}

impl Rules {
    /// The columns that decide who may see a row: its Context, its label and its grant.
    pub(crate) fn access_columns(&self) -> [Option<usize>; 3] {
        let label = self.scope_labels.as_ref().map(|(at, _)| *at);
        let grant = self.acl.as_ref().map(|(at, ..)| *at);
        [self.context_column, label, grant]
    }
}

/// One reference of a table to a parent's key or UNIQUE rule.
#[derive(Debug, Clone)]
pub(crate) struct Reference {
    pub follows_parent_purge: bool,
    pub columns: Vec<usize>,
    pub parent: String,
    pub parent_columns: Vec<String>,
    pub on_state: Option<ast::Propagation>,
    /// The index of the table that leads with `columns`, by its place in `meta.indexes`.
    pub index: usize,
}

/// One maintained count: its number in the store, and its columns with the direction of each.
#[derive(Debug, Clone)]
pub(crate) struct Count {
    pub id: CountId,
    pub index: usize,
    pub prefix: usize,
}

/// The RANK_POLICY of a VECTOR column.
#[derive(Debug, Clone)]
pub(crate) struct RankPolicy {
    /// The VECTOR column.
    pub column: usize,
    /// The column of this table whose value finds the joined row.
    pub anchor: usize,
    /// The joined table and column, the formula as it was written, and the sort key.
    pub policy: ast::RankPolicy,
}

pub(super) fn position(table: &str, meta: &TableMeta, name: &str) -> Result<usize> {
    let found = meta.columns.iter().position(|column| column.name == name);
    found.ok_or_else(|| Error::ColumnNotFound {
        table: excerpt(table),
        column: excerpt(name),
    })
}

/// Whether the index is one behind a key or a UNIQUE rule.
pub(super) fn is_key_or_unique(index: &IndexDecl) -> bool {
    index.name.starts_with("__pk_") || index.name.starts_with("__unique_")
}

/// Checks every rule a CREATE TABLE declares and gives what the table keeps of them. Adds to
/// `meta` the indexes the rules need: one for the child side of a reference that no earlier
/// index leads with, and the two of a table of edges.
pub(super) fn of(
    create: &CreateTablePlan,
    meta: &mut TableMeta,
    catalog: Option<&Catalog>,
    quota: &Quota,
) -> Result<Rules> {
    let table = &create.name;
    let options = &create.options;
    let delivers = !matches!(
        meta.sync,
        Some(SyncDirection::Off | SyncDirection::PullOnly)
    );
    let current = meta.history == Some(History::CurrentOnly);
    let state = meta.state_machine.as_ref().map(|machine| &machine.column);
    let mut fixed = create.columns.iter().filter(|c| c.immutable);
    let safe = meta.retain.as_ref().is_some_and(|retain| retain.sync_safe);
    let named = || excerpt(table);
    if meta.immutable && current {
        return Err(Error::ImmutableWithHistory { table: named() });
    }
    if meta.immutable && meta.retain.is_some() {
        return Err(Error::ImmutableWithRetain { table: named() });
    }
    if state.is_some() && (meta.immutable || fixed.any(|c| Some(&c.name) == state)) {
        return Err(Error::ImmutableState { table: named() });
    }
    if current && delivers && meta.conflict != Some(ConflictPolicy::KeepLatest) {
        return Err(Error::CurrentOnlyKeepsFirst { table: named() });
    }
    if safe && !meta.columns.iter().any(|column| column.primary_key) {
        return Err(Error::SyncSafeWithoutKey { table: named() });
    }
    if safe && !delivers {
        return Err(Error::SyncSafeWithoutDelivery { table: named() });
    }
    if let Some(machine) = &meta.state_machine {
        let at = position(table, meta, &machine.column)?;
        if meta.columns[at].primary_key {
            return Err(Error::KeyState { table: named() });
        }
    }
    let machine = meta.state_machine.iter().flat_map(|m| &m.transitions);
    let states = machine.flat_map(|(from, to)| std::iter::once(from).chain(to));
    let mut excluded = options.exclude_vector_states.iter();
    if let Some(state) = excluded.find(|s| !states.clone().any(|k| k == *s)) {
        return Err(Error::ExcludedStateUnknown {
            table: named(),
            state: excerpt(state),
        });
    }

    let mut rules = Rules {
        propagate_edges: options.propagate_edges.clone(),
        exclude_vector_states: options.exclude_vector_states.clone(),
        delivery_manifest: options.delivery_manifest.clone(),
        edge_discard: options.edge_discard,
        ..Rules::default()
    };
    let of_columns = create.columns.iter();
    let of_columns =
        of_columns.filter_map(|c| Some((vec![c.name.clone()], c.references.as_ref()?)));
    let of_table = create.foreign_keys.iter();
    for (columns, written) in of_columns.chain(of_table.map(|(columns, to)| (columns.clone(), to)))
    {
        // A self-reference is settled by this declaration; only other tables need a catalog.
        let parent = match catalog {
            _ if written.table == *table => Some(&*meta),
            Some(catalog) => Some(&catalog.require_table(&written.table)?.meta),
            None => None,
        };
        let covers = |index: &IndexDecl| {
            let names = index.columns.iter().map(|(name, _)| name);
            is_key_or_unique(index) && names.eq(&written.columns)
        };
        if parent.is_some_and(|parent| !parent.indexes.iter().any(covers)) {
            return Err(Error::ReferenceNotToKey {
                table: named(),
                parent: excerpt(&written.table),
                columns: listed(&written.columns),
            });
        }
        // A key matches only its own type, and REAL cannot be a key in any parent.
        for (n, (column, to)) in columns.iter().zip(&written.columns).enumerate() {
            let at = position(table, meta, column)?;
            let target =
                parent.and_then(|parent| parent.columns.iter().find(|parent| parent.name == *to));
            if written.columns[..n].contains(to)
                || meta.columns[at].column_type == ColumnType::Real
                || target.is_some_and(|to| to.column_type != meta.columns[at].column_type)
            {
                return Err(Error::ReferenceTypesDiffer {
                    table: named(),
                    column: excerpt(column),
                    parent: excerpt(&written.table),
                });
            }
        }
        if written.follows_parent_purge {
            check_purge_parent(written, create, catalog)?;
        }
        let leads = |index: &IndexDecl| {
            let names = index.columns.iter().map(|(name, _)| name);
            names.take(columns.len()).eq(&columns)
        };
        let index = match meta.indexes.iter().position(leads) {
            Some(index) => index,
            None => {
                let name = format!("__fk_{}", columns.join("_"));
                engine_index(table, meta, name, columns.clone(), false)?;
                meta.indexes.len() - 1
            }
        };
        rules.references.push(Reference {
            follows_parent_purge: written.follows_parent_purge,
            columns: columns
                .iter()
                .map(|c| position(table, meta, c))
                .collect::<Result<_>>()?,
            parent: written.table.clone(),
            parent_columns: written.columns.clone(),
            on_state: written.on_state.clone(),
            index,
        });
    }

    // A table of edges has exactly these three columns, and two indexes the engine makes.
    let has = |name: &str, column_type: ColumnType| {
        let mut columns = meta.columns.iter();
        columns.any(|column| column.name == name && column.column_type == column_type)
    };
    if !rules.propagate_edges.is_empty() && !has("id", ColumnType::Uuid) {
        return Err(Error::PropagateWithoutId { table: named() });
    }
    if has("source_id", ColumnType::Uuid)
        && has("target_id", ColumnType::Uuid)
        && has("edge_type", ColumnType::Text)
    {
        for (name, columns) in [
            (
                "source_target_type",
                ["source_id", "target_id", "edge_type"],
            ),
            (
                "target_source_type",
                ["target_id", "source_id", "edge_type"],
            ),
        ] {
            let columns = columns.map(str::to_owned).to_vec();
            engine_index(
                table,
                meta,
                format!("{}{name}", super::GRAPH_EDGE),
                columns,
                false,
            )?;
        }
    } else if !meta.dag.is_empty() {
        return Err(Error::DagWithoutEdges { table: named() });
    }

    for (at, column) in create.columns.iter().enumerate() {
        let found = meta.columns[at].column_type;
        let typed = |rule, wanted: ColumnType| match found == wanted {
            true => Ok(()),
            false => Err(Error::RuleOnWrongType {
                table: named(),
                rule,
                wanted,
            }),
        };
        if column.expires {
            if rules.expires_column.replace(at).is_some() {
                return Err(Error::ExpiresTwice { table: named() });
            }
            typed("EXPIRES", ColumnType::Timestamp)?;
            if meta.retain.is_some() {
                let name = format!("__retain_{}", column.name);
                engine_index(table, meta, name, vec![column.name.clone()], false)?;
            }
        }
        if column.immutable {
            rules.immutable_columns.push(at);
        }
        if column.not_in_events {
            if rules
                .references
                .iter()
                .any(|r| r.follows_parent_purge && r.columns.contains(&at))
            {
                return Err(purge_event_exclusion(table, &column.name));
            }
            if meta.columns[at].primary_key
                || column.context_id
                || column.scope_labels.is_some()
                || column.acl.is_some()
            {
                return Err(Error::KeyColumnNotInEvents {
                    table: named(),
                    column: excerpt(&column.name),
                });
            }
            rules.event_excluded_columns.push(at);
        }
        if column.context_id {
            typed("CONTEXT_ID", ColumnType::Uuid)?;
            rules.context_column = Some(at);
        }
        if let Some(labels) = &column.scope_labels {
            typed("SCOPE_LABEL", ColumnType::Text)?;
            rules.scope_labels = Some((at, labels.clone()));
        }
        if let Some((grants, grant)) = &column.acl {
            typed("ACL", ColumnType::Uuid)?;
            rules.acl = Some((at, grants.clone(), grant.clone()));
        }
        if let Some(policy) = &column.rank_policy {
            let anchor = rank_policy(table, &column.name, policy, meta, catalog, quota)?;
            rules.rank_policies.push(RankPolicy {
                column: at,
                anchor,
                policy: policy.clone(),
            });
        }
    }
    rules.counts = counts(table, meta, &[], catalog.unwrap_or(&Catalog::empty(quota)?))?;
    Ok(rules)
}

/// The counts a table keeps under its MAINTAIN COUNT, each with its number: the number it has
/// in `kept` when it is kept already, and the next free number of the catalog otherwise.
pub(super) fn counts(
    table: &str,
    meta: &TableMeta,
    kept: &[Count],
    catalog: &Catalog,
) -> Result<Vec<Count>> {
    let lists = match &meta.kept_counts {
        None | Some(KeptCounts::None) => return Ok(Vec::new()),
        Some(KeptCounts::Lists(lists)) => lists.iter().map(Vec::as_slice).collect(),
        Some(KeptCounts::AllPrefixes) => {
            let mut all: Vec<&[(String, SortDirection)]> = Vec::new();
            for index in column_indexes(meta) {
                for length in 1..=index.columns.len() {
                    let list = &index.columns[..length];
                    if !counts_one_row(meta, list) && !all.contains(&list) {
                        all.push(list);
                    }
                }
            }
            all
        }
    };
    let mut next = catalog.numbers[2];
    let mut found = Vec::with_capacity(lists.len());
    for (at, list) in lists.iter().enumerate() {
        list.iter()
            .try_for_each(|(column, _)| position(table, meta, column).map(|_| ()))?;
        if lists[..at].contains(list) {
            return Err(Error::CountListTwice {
                table: excerpt(table),
                columns: listed(&column_names(list)),
            });
        }
        let index = count_index(table, meta, list)?;
        let prefix = list.len();
        let id = match kept.iter().find(|c| c.index == index && c.prefix == prefix) {
            Some(count) => count.id,
            None => CountId(allocate_id(&mut next)?),
        };
        found.push(Count { id, index, prefix });
    }
    Ok(found)
}

/// The index that keeps a count over the columns `list`, by its place, or why the table cannot
/// keep one.
pub(crate) fn count_index(
    table: &str,
    meta: &TableMeta,
    list: &[(String, SortDirection)],
) -> Result<usize> {
    let names = column_names(list);
    let named = || (excerpt(table), listed(&names));
    if (1..names.len()).any(|at| names[..at].contains(&names[at])) {
        let (table, columns) = named();
        return Err(Error::CountColumnTwice { table, columns });
    }
    let led = |i: &IndexDecl| i.index_type == IndexType::Values && i.columns.starts_with(list);
    let Some(index) = meta.indexes.iter().position(led) else {
        let (table, columns) = named();
        let looked: Vec<&str> = column_indexes(meta).map(|i| i.name.as_str()).collect();
        return Err(Error::CountListNotIndexed {
            table,
            columns,
            indexes: listed(&looked),
        });
    };
    if counts_one_row(meta, list) {
        let (table, columns) = named();
        return Err(Error::CountListIsUnique { table, columns });
    }
    Ok(index)
}

/// Whether `list` holds every column of a key or a UNIQUE rule and so counts one row at most.
fn counts_one_row(meta: &TableMeta, list: &[(String, SortDirection)]) -> bool {
    let listed = |(column, _): &(String, SortDirection)| list.iter().any(|(c, _)| c == column);
    column_indexes(meta).any(|index| is_key_or_unique(index) && index.columns.iter().all(listed))
}

fn column_indexes(meta: &TableMeta) -> impl Iterator<Item = &IndexDecl> {
    meta.indexes
        .iter()
        .filter(|index| index.index_type == IndexType::Values)
}

fn column_names(list: &[(String, SortDirection)]) -> Vec<&str> {
    list.iter().map(|(column, _)| column.as_str()).collect()
}

/// Checks the RANK_POLICY of the VECTOR column `vector` and gives the column of the table that
/// finds the joined row. For a join on the other table's key, look for `table_id` and a
/// singular form. Prefer changing a final `ies` to `y` when there is a stem and that column
/// exists. Otherwise drop a final `s`, if present. If both names match different columns, the
/// join is ambiguous. With no match, use the join column's name, then the table's own key.
fn rank_policy(
    table: &str,
    vector: &str,
    policy: &ast::RankPolicy,
    meta: &TableMeta,
    catalog: Option<&Catalog>,
    quota: &Quota,
) -> Result<usize> {
    let index = || VectorIndexRef {
        table: table.to_owned(),
        column: vector.to_owned(),
    };
    let (joined, on) = (&policy.table, &policy.column);
    let other = catalog
        .and_then(|catalog| catalog.table(joined))
        .map(|other| &other.meta);
    if other.is_none() && (catalog.is_some() || joined == table) {
        return Err(Error::RankPolicyTableNotFound {
            index: index(),
            joined: excerpt(joined),
        });
    }
    let column = other.and_then(|other| other.columns.iter().find(|column| column.name == *on));
    if other.is_some() && column.is_none() {
        return Err(Error::RankPolicyColumnNotFound {
            index: index(),
            joined: excerpt(joined),
            column: excerpt(on),
        });
    }
    if other.is_some_and(|other| !other.indexes.iter().any(|index| index.finds_by(on))) {
        return Err(Error::RankPolicyNotIndexed {
            index: index(),
            joined: excerpt(joined),
            column: excerpt(on),
        });
    }
    let own = &meta.columns;
    let has = |name: &String| own.iter().any(|column| column.name == *name);
    let singular_id = joined
        .strip_suffix("ies")
        .filter(|stem| !stem.is_empty())
        .map(|stem| format!("{stem}y_id"))
        .filter(has)
        .unwrap_or_else(|| format!("{}_id", joined.strip_suffix('s').unwrap_or(joined)));
    let names = [singular_id, format!("{joined}_id")];
    let column_is_key = column.is_none_or(|column| column.primary_key);
    let mut found: Vec<_> = names
        .into_iter()
        .filter(|name| column_is_key && has(name))
        .collect();
    found.dedup();
    if found.is_empty() || (column.is_none() && found.len() != 1) {
        found = Some(on.clone()).filter(has).into_iter().collect();
    }
    if found.is_empty() {
        let key = own.iter().filter(|column| column.primary_key);
        found.extend(key.map(|column| column.name.clone()));
    }
    let [anchor] = &found[..] else {
        return Err(Error::RankPolicyJoinUnclear {
            index: index(),
            joined: excerpt(joined),
            found: found.len(),
            columns: listed(&found),
        });
    };

    let read = formula_reads(&policy.formula, quota).map_err(|error| match error {
        Error::MemoryLimitExceeded { .. } => error,
        _ => Error::RankPolicyFormula {
            index: index(),
            error: Box::new(error),
        },
    })?;
    for name in read.iter().filter(|name| *name != "vector_score") {
        let local = own.iter().find(|column| column.name == *name);
        let remote =
            other.and_then(|other| other.columns.iter().find(|column| column.name == *name));
        let ambiguous = local.is_some() && (remote.is_some() || name == on);
        if ambiguous || (local.is_none() && remote.is_none() && other.is_some()) {
            return Err(Error::RankPolicyColumnUnclear {
                index: index(),
                joined: excerpt(joined),
                column: excerpt(name),
            });
        }
        use ColumnType::{Boolean, Integer, Real};
        let kind = local.or(remote).map(|column| column.column_type);
        if !matches!(kind, None | Some(Integer | Real | Boolean)) {
            return Err(Error::RankPolicyColumnNotNumeric {
                index: index(),
                column: excerpt(name),
            });
        }
    }
    position(table, meta, anchor)
}

/// The names a rank formula reads as `{name}`, `vector_score` among them, or the parser's
/// refusal of a text that is not one.
pub(super) fn formula_reads(formula: &str, quota: &Quota) -> Result<Vec<String>> {
    fn reads(expr: &ast::Expr, names: &mut Vec<String>) {
        match expr {
            ast::Expr::Column(column) => names.push(column.column.clone()),
            ast::Expr::FunctionCall { args, .. } => args.iter().for_each(|arg| reads(arg, names)),
            _ => {}
        }
    }
    let mut names = Vec::new();
    let (formula, _held) = crate::sql::formula(formula, quota)?;
    reads(&formula, &mut names);
    Ok(names)
}
