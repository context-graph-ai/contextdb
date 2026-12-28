//! A graph pattern: the rows `GRAPH_TABLE(...)` gives over a table of edges.
//!
//! One step followed once is a single hop: one match for each edge. Anything longer is a walk,
//! breadth first: a node is reached once, at the shallowest depth, from the start that comes
//! first, and a start is reached again when a cycle within the range comes back to it. What the
//! reader may not see is taken out before anything is matched: an edge is followed only when
//! the reader may see its row and the nodes at both its ends. Every edge and every row that
//! carries a node is read through the one table source, with the reader's filter in it.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::LazyLock;

use super::expression::{EvalContext, Kept, Scope, eval, mark, reads};
use super::expression_check::bind;
use super::filter::{Columns, Fact, read};
use super::row_overhead;
use super::row_visibility::Visible;
use super::rows_for_write::Asked;
use super::select::{self, Each, Given};
use super::spill::{Keyed, Rows as Frontier};
use super::subquery::{self, asked_of, states_a_search_leaves_out};
use super::table::{Source, equal};
use super::union;
use crate::memory::Lease;
use crate::schema::Table;
use crate::sql::Expr;
use crate::sql::ast::ColumnRef;
use crate::sql::plan::{EdgeDirection, EdgeStep, GraphTable, NodePattern, SelectPlan};
use crate::types::{
    ColumnDef, ColumnType, Error, Result, TableId, Uuid, Value, WordSearch, excerpt, heap_bytes,
};
use crate::user_texts::PlanLine;

/// The columns that hold the two ends of an edge: where it leaves, then where it arrives.
const ENDS: [&str; 2] = ["source_id", "target_id"];

/// The bytes a walk is counted for each node it remembers: the node's id, and beside it the
/// node's place among the nodes met and among those still to follow.
const NODE: u64 = crate::memory::node::<(Uuid, Uuid, u32)>();

/// What qualifies the columns of a pattern in a refusal: a pattern has no name of its own.
const PATTERN: &str = "GRAPH_TABLE";

/// What every match has: the id of its last node, and how many edges lead to that node from
/// the first. The first of the two is also what each node the pattern names has.
static REACHED: LazyLock<[ColumnDef; 2]> = LazyLock::new(|| {
    let column = |name: &str, column_type| ColumnDef {
        name: name.to_owned(),
        column_type,
        nullable: false,
        primary_key: false,
        unique: false,
        default: None,
        word_search: Default::default(),
    };
    [
        column("id", ColumnType::Uuid),
        column("depth", ColumnType::Integer),
    ]
});

/// What takes the matches of a pattern: the nodes of one match in the order the pattern names
/// them, and how many edges lead from the first to the last. Answers false when it wants no
/// more.
type Match<'e> = dyn FnMut(&[Uuid], u32, &mut Lease) -> Result<bool> + 'e;

/// What takes the nodes one step reaches: the start, the node reached and its depth.
type Reached<'e> = dyn FnMut(Uuid, Uuid, u32, &mut Lease) -> Result<bool> + 'e;

/// What takes the edges at a node: the near end of one, then its far end.
type Ends<'e> = dyn FnMut(Uuid, Uuid, &mut Lease) -> Result<bool> + 'e;

/// A table searched for a node's property: the places of its `id` and of the property.
type Carried<'a> = (&'a Table, usize, usize);

/// What takes the rows of one read.
type Rows<'e> = dyn FnMut(&[Value], &mut Lease) -> Result<bool> + 'e;

/// One pattern over one table of edges, for one reader.
pub(super) struct Graph<'a> {
    given: &'a Given<'a>,
    _held: Lease,
    edges: &'a Table,
    /// Where the columns of `ENDS` are in a row of `edges`, and where its `edge_type` is.
    ends: [usize; 2],
    typed: usize,
    steps: &'a [EdgeStep],
    /// The nodes the pattern's filter names for its first node, in the order it names them.
    /// `None` when it names none: then every node is a start.
    starts: Option<Vec<Uuid>>,
    /// A single hop whose filter names its second node and not its first is matched from the
    /// second: the edges at a node are read from there, the other way round.
    reversed: bool,
    /// The tables that can hide a node from the reader, each with the place of its `id UUID`:
    /// those whose rows the reader's filter is asked about.
    nodes: Vec<(&'a Table, usize)>,
    /// The tables that hide every node they carry: their rows need a grant, and the reader has
    /// no principal that can hold one.
    closed: Vec<(&'a Table, usize)>,
    /// Each node property COLUMNS names, read as `hidden` reads: its node among `named`, tables.
    props: Vec<(usize, Vec<Carried<'a>>)>,
    /// The nodes whose properties are searched, among `named`, each with a table that carries it:
    /// the place of its state column there, and the states in which a match with it is left out.
    left_out: BTreeMap<(usize, TableId), (Carried<'a>, Vec<String>)>,
    /// The columns of a match before COLUMNS: `REACHED`, then the id of each node the
    /// pattern names, which are the nodes at these places in a match.
    scope: Scope<'a>,
    named: Vec<usize>,
    filter: Option<&'a Expr>,
    /// For each item of COLUMNS, the column of `scope` it gives.
    picks: Vec<usize>,
    /// Whether the reader may see each node met so far. Empty when no table can hide one.
    seen: RefCell<BTreeMap<Uuid, bool>>,
    /// The matches the filter has passed: a node is handed on once one through it has.
    passed: Cell<u64>,
}

impl<'a> Graph<'a> {
    /// The pattern as `select` matches it, and the scope of the rows it gives. Refuses,
    /// before any row is read: a table that is not there or holds no edges, a step that cannot
    /// be followed, a reader the edge table cannot answer, a table that carries nodes with no
    /// key or index that begins with `id`, and a WHERE or a COLUMNS that reads anything but
    /// `id`, `depth` and the id of a node the pattern names.
    pub(super) fn new(
        pattern: &'a GraphTable,
        select: &SelectPlan,
        given: &'a Given<'a>,
        output: &mut Lease,
        given_as: &'a mut Vec<ColumnDef>,
    ) -> Result<(Graph<'a>, Scope<'a>)> {
        let (catalog, gateway, quota) = (given.gateway.policy(), given.gateway, given.quota);
        let name = &pattern.edge_table;
        let edges = catalog.require_table(name)?;
        let column = |table: &Table, name: &str, column_type: ColumnType| {
            let mut columns = table.meta.columns.iter();
            columns.position(|column| column.name == name && column.column_type == column_type)
        };
        let (Some(source), Some(target), Some(typed)) = (
            column(edges, ENDS[0], ColumnType::Uuid),
            column(edges, ENDS[1], ColumnType::Uuid),
            column(edges, "edge_type", ColumnType::Text),
        ) else {
            return Err(Error::NotAnEdgeTable {
                table: excerpt(name),
            });
        };
        for step in &pattern.steps {
            if step.min == 0 || step.min > step.max {
                return Err(Error::GraphStepBounds {
                    min: step.min,
                    max: step.max,
                });
            }
        }
        let bytes = catalog.table_count() * (size_of::<&Table>() + size_of::<Visible>());
        let held = quota.lease(bytes as u64, "graph planning")?;
        let mut seeing = quota.lease(0, "query")?;
        Visible::new(edges, gateway, &mut seeing)?;

        let (mut nodes, mut closed, mut searched) = (Vec::new(), Vec::new(), Vec::new());
        for table in catalog.tables() {
            let Some((id, keyed)) = node_id(table) else {
                continue;
            };
            let mut asked = vec![false; table.meta.columns.len()];
            let mut seeing = quota.lease(0, "query")?;
            let needs_principal = match Visible::new(table, gateway, &mut seeing) {
                Ok(visible) => {
                    visible.reads(&mut asked);
                    false
                }
                Err(Error::PrincipalRequired { .. }) => true,
                Err(other) => return Err(other),
            };
            if keyed && !needs_principal && listed(gateway.tables(), &table.name) {
                searched.push((table, id));
            }
            if !needs_principal && !asked.contains(&true) {
                continue;
            }
            if !keyed {
                if !listed(gateway.tables(), &table.name) {
                    return Err(Error::NodeIdNotIndexed);
                }
                return Err(Error::NodeTableIdNotIndexed {
                    table: excerpt(&table.name),
                });
            }
            // What the session may not read says nothing of a node.
            if !listed(gateway.tables(), &table.name) {
                continue;
            }
            if needs_principal {
                closed.push((table, id));
            } else {
                nodes.push((table, id));
            }
        }

        // What a match is: its last node and depth, then each node the pattern names.
        let all = std::iter::once(&pattern.start).chain(pattern.steps.iter().map(|step| &step.to));
        let aliases = all.map(|node| node.alias.as_deref());
        let named: Vec<(usize, &str)> = aliases
            .enumerate()
            .filter_map(|(at, alias)| Some((at, alias?)))
            .collect();
        let mut scope = Scope::of(PATTERN, &REACHED[..]);
        for (_, alias) in &named {
            scope = scope.and(alias, &REACHED[..1]);
        }
        let filter = pattern.filter.as_ref();
        if let Some(filter) = filter {
            bind(filter, &scope, (&given.ctx).into())?;
        }
        let (mut picks, mut props) = (Vec::new(), Vec::new());
        output.grow((pattern.columns.len() * size_of::<ColumnDef>()) as u64)?;
        given_as.reserve_exact(pattern.columns.len());
        for column in &pattern.columns {
            let Expr::Column(wanted) = &column.expr else {
                return Err(Error::GraphColumnComputed);
            };
            let (alias, name) = (wanted.table.as_deref(), &wanted.column);
            let shown = || {
                excerpt(crate::user_texts::qualified(
                    alias.unwrap_or_default(),
                    name,
                ))
            };
            let node = named.iter().position(|(_, a)| Some(*a) == alias);
            let carry: Vec<Carried> = (searched.iter())
                .filter_map(|&(table, id)| Some((table, id, table.column(name).ok()?)))
                .collect();
            let typed = |&(table, _, at): &Carried| table.meta.columns[at].column_type;
            let mut word_search = WordSearch::default();
            let (at, column_type, nullable) = match (scope.find(wanted), node, carry.first()) {
                (Ok((at, column_type)), ..) => (at, column_type, false),
                (_, Some(node), Some(first)) => {
                    let column_type = typed(first);
                    if carry.iter().any(|carries| typed(carries) != column_type) {
                        let them = carry.iter().map(|c| format!("{} {}", c.0.name, typed(c)));
                        let them: Vec<_> = them.collect();
                        return Err(Error::GraphColumnTypesDiffer {
                            column: shown(),
                            types: crate::types::listed(&them),
                        });
                    }
                    let at = REACHED.len() + named.len() + props.len();
                    let words = |&(table, _, at): &Carried| table.meta.columns[at].word_search;
                    let indexed = carry.iter().map(words);
                    let indexed = indexed.filter(|words| matches!(words, WordSearch::Indexed(_)));
                    word_search = indexed.reduce(union::both).unwrap_or_default();
                    props.push((node, carry));
                    (at, column_type, true)
                }
                _ => {
                    return Err(Error::GraphColumnNotFound { column: shown() });
                }
            };
            let name = column.alias.as_ref().unwrap_or(name);
            output.grow(name.len() as u64)?;
            given_as.push(ColumnDef {
                name: name.clone(),
                column_type,
                nullable,
                primary_key: false,
                unique: false,
                default: None,
                word_search,
            });
            picks.push(at);
        }
        let gives = Scope::of(PATTERN, given_as);

        let hop = matches!(pattern.steps.as_slice(), [step] if step.max == 1);
        let names = |node: &NodePattern| match (filter, &node.alias) {
            (Some(filter), Some(alias)) => named_by(filter, alias, &scope, &given.ctx),
            _ => Ok(None),
        };
        let mut starts = names(&pattern.start)?;
        let mut reversed = false;
        if hop && starts.is_none() {
            starts = names(&pattern.steps[0].to)?;
            reversed = starts.is_some();
        }
        // Explained, the first step reads the edges at each start, or every edge, of its type, by
        // the filter its run reads (a start as any node), and an undirected step at each end.
        if let Some(said) = given.ctx.said {
            let way = (pattern.steps[0].direction == EdgeDirection::Incoming) != reversed;
            let both = pattern.steps[0].direction == EdgeDirection::Both && starts.is_some();
            let node = starts.as_ref().map(|_| Uuid::nil());
            let ends = [source, target];
            for near in &ends[usize::from(way && !both)..][..1 + usize::from(both)] {
                let at = at_end(edges, [*near, typed], node, &pattern.steps[0]);
                let mut ctx = given.ctx;
                ctx.params = at.as_ref().map_or(ctx.params, |(_, bound)| bound);
                let visible = Visible::new(edges, gateway, &mut seeing)?;
                let filter = at.as_ref().map(|(filter, _)| filter);
                Source::new(filter, &ctx, given.read, visible, None).say(&[], &[], &[])?;
            }
            let table = edges.name.clone();
            let unpinned = PlanLine::VertexNotPinned { table }.to_string();
            said.borrow_mut()
                .extend(starts.is_none().then_some(unpinned));
        }
        let mut graph = Graph {
            given,
            _held: held,
            edges,
            ends: [source, target],
            typed,
            steps: &pattern.steps,
            starts,
            reversed,
            nodes,
            closed,
            props,
            left_out: BTreeMap::new(),
            scope,
            named: named.into_iter().map(|(at, _)| at).collect(),
            filter,
            picks,
            seen: RefCell::new(BTreeMap::new()),
            passed: Cell::new(0),
        };
        graph.leave_states_out(select, given_as)?;
        Ok((graph, gives))
    }

    /// Fills `left_out`: the nodes whose properties `select` searches in the columns `gives`.
    fn leave_states_out(&mut self, select: &SelectPlan, gives: &[ColumnDef]) -> Result<()> {
        let carry = self.props.iter().flat_map(|(_, carry)| carry);
        let tables = carry.map(|&(table, ..)| table);
        let (twice, asked) = asked_of(tables, (PATTERN, gives), select, self.given)?;
        for (node, carry) in &self.props {
            for &(table, id, _) in carry {
                // What is asked of the column of `table` that the graph gives of this node.
                let own = |(given, asked): &(usize, subquery::Asked)| {
                    let prop = self.picks[*given].checked_sub(REACHED.len() + self.named.len())?;
                    let (_, carry) = Some(&self.props[prop]).filter(|(of, _)| of == node)?;
                    let carried = carry.iter().find(|(of, ..)| of.id == table.id)?;
                    Some((carried.2, asked.clone()))
                };
                let own = asked
                    .iter()
                    .map(|asked| asked.iter().filter_map(own).collect());
                let states = states_a_search_leaves_out(table, (&twice, own))?;
                let states = states.map(|(state, states)| ((table, id, state), states));
                (self.left_out).extend(states.map(|states| ((*node, table.id), states)));
            }
        }
        Ok(())
    }

    /// Matches the steps from the one at `at` on, from `starts` or from every node; `path`
    /// holds the nodes matched before them, `depth` edges from the first. Answers false once
    /// `each` wants no more.
    fn walk(
        &self,
        at: usize,
        starts: Option<&[Uuid]>,
        path: &mut Vec<Uuid>,
        depth: u32,
        lease: &mut Lease,
        each: &mut Match<'_>,
    ) -> Result<bool> {
        let step = &self.steps[at];
        let reached: &mut Reached<'_> = &mut |start, far, deep, lease| {
            path.truncate(at);
            path.extend([start, far]);
            match self.steps.len() - at {
                1 => each(path, depth + deep, lease),
                _ => self.walk(at + 1, Some(&[far]), path, depth + deep, lease, each),
            }
        };
        match starts {
            Some(starts) => {
                let starts = |lease: &mut Lease, start: &mut Ends<'_>| {
                    (starts.iter()).try_for_each(|&near| start(near, near, lease).map(drop))
                };
                self.from(step, starts, lease, reached)
            }
            None => self.every_node(step, lease, reached),
        }
    }

    /// One step from `starts`, breadth first: hands `each` every node some start reaches within
    /// the step's range, once, at the least such depth and with that start, the starts taking
    /// turns in their order. Each start walks on its own, so a node one start reaches too soon
    /// is still reached from another. A start is reached when an edge comes back to it.
    /// Remembers every node met from each start, asked of `lease` before it is remembered, in
    /// memory or, when the session is short, on disk.
    fn from(
        &self,
        step: &EdgeStep,
        starts: impl FnOnce(&mut Lease, &mut Ends<'_>) -> Result<()>,
        lease: &mut Lease,
        each: &mut Reached<'_>,
    ) -> Result<bool> {
        // Every node met from each start at each depth up to the lower bound, and every node handed
        // on. Met at the bound a level after the start met it, a node is not followed again.
        let disk = self.given.ctx.disk;
        let (mut met, mut told) = (
            Keyed::new(lease, disk, (&[], "graph")),
            Keyed::new(lease, disk, (&[], "graph")),
        );
        let mut frontier: Frontier<_> = Frontier::new(lease, disk, (&[], "graph"));
        // A refusal for memory after the nodes met could not go to disk is told as that refusal.
        let walked = (|| {
            starts(lease, &mut |start, _, lease| {
                met.insert_if_absent(lease, (start, start, 0), (), NODE)?;
                frontier.push(lease, (start, start), 0).map(|()| true)
            })?;
            let mut more = true;
            for depth in 1..=step.max {
                let mut next: Frontier<_> = Frontier::new(lease, disk, (&[], "graph"));
                frontier.flush()?;
                frontier.scan(0, lease, &mut |&(node, start), _, lease| {
                    let reached: &mut Ends<'_> = &mut |_, far, lease| {
                        if met
                            .insert_if_absent(lease, (start, far, depth.min(step.min)), (), NODE)?
                            .is_none()
                        {
                            return Ok(true);
                        }
                        if depth != step.min || !met.contains(&(start, far, step.min - 1), lease)? {
                            next.push(lease, (far, start), 0)?;
                        }
                        if depth < step.min || told.contains(&far, lease)? {
                            return Ok(true);
                        }
                        let passed = self.passed.get();
                        let more = each(start, far, depth, lease)?;
                        if self.passed.get() > passed {
                            told.insert_if_absent(lease, far, (), NODE)?;
                        }
                        Ok(more)
                    };
                    more = self.edges(step, Some(node), lease, reached)?;
                    Ok(more)
                })?;
                if !more {
                    break;
                }
                frontier = next;
            }
            Ok(more)
        })();
        met.prefer_disk_refusal(told.prefer_disk_refusal(walked))
    }

    /// One step from every node. Each node with an edge is a start, so whatever the step
    /// reaches is one edge from a start, and of the starts as near the smallest id wins: hands
    /// `each` the far end of every edge once, with the smallest near end. Reads each edge
    /// once and remembers each far end, asked of `lease` before it is remembered. A step
    /// of more than one edge is walked from each node with an edge, in the order of their ids.
    fn every_node(
        &self,
        step: &EdgeStep,
        lease: &mut Lease,
        each: &mut Reached<'_>,
    ) -> Result<bool> {
        // A filter that reads the first node or a depth past one may refuse the nearest start, and
        // so may a search in the first node's columns.
        let mut read = vec![false; REACHED.len() + self.named.len()];
        (self.filter).inspect(|filter| mark(filter, &self.scope, &mut read));
        let left_out = self.left_out.keys().any(|(node, _)| *node == 0);
        let first = self.named.first() == Some(&0) && (read[REACHED.len()] || left_out);
        let disk = self.given.ctx.disk;
        if step.min > 1 || first || read[1] && step.max > 1 {
            let mut starts = Keyed::new(lease, disk, (&[], "graph"));
            self.edges(step, None, lease, &mut |near, _, lease| {
                let bytes = NODE * if starts.len() == 0 { 4 } else { 1 };
                starts
                    .insert_if_absent(lease, near, (near, near), bytes)
                    .map(|_| true)
            })?;
            let starts = |lease: &mut Lease, start: &mut Ends<'_>| {
                starts.drain(Ok(()), lease, &mut |(near, _), bytes, lease| {
                    lease.shrink(bytes);
                    start(near, near, lease)
                })
            };
            return self.from(step, starts, lease, each);
        }
        let mut nearest = Keyed::new(lease, disk, (&[], "graph"));
        self.edges(step, None, lease, &mut |near, far, lease| {
            let fresh =
                |_: &Uuid, lease: &mut Lease| lease.grow(NODE).map(|()| ((far, near), NODE));
            let nearer = |held: &mut (Uuid, Uuid), bytes, _: &mut Lease| {
                held.1 = held.1.min(near);
                Ok(bytes)
            };
            nearest.change(lease, far, fresh, nearer).map(|()| true)
        })?;
        let mut more = true;
        nearest.drain(Ok(()), lease, &mut |(far, near), bytes, lease| {
            lease.shrink(bytes);
            more = more && each(near, far, 1, lease)?;
            Ok(true)
        })?;
        Ok(more)
    }

    /// Hands `each` the two ends of every edge of the step that the reader may follow, the
    /// near end first: the edges at `near`, read through the index that begins with that end,
    /// or with no node every edge of the table. An edge is followed when its row passes the
    /// reader's filter and the reader may see both its ends. An edge from a node to itself is
    /// one edge whichever way it is followed. Answers false once `each` wants no more.
    fn edges(
        &self,
        step: &EdgeStep,
        near: Option<Uuid>,
        lease: &mut Lease,
        each: &mut Ends<'_>,
    ) -> Result<bool> {
        // Which end is the near one: the first of `ENDS`, the second, or each in turn.
        let ways: &[usize] = match (step.direction, self.reversed) {
            (EdgeDirection::Both, _) => &[0, 1],
            (EdgeDirection::Outgoing, false) | (EdgeDirection::Incoming, true) => &[0],
            _ => &[1],
        };
        let mut give = |row: &[Value], way: usize, lease: &mut Lease| -> Result<bool> {
            let ends = (&row[self.ends[way]], &row[self.ends[1 - way]]);
            let (Value::Uuid(near), Value::Uuid(far)) = ends else {
                return Ok(true);
            };
            let seen = self.sees(*near, lease)? && self.sees(*far, lease)?;
            Ok(!seen || each(*near, *far, lease)?)
        };
        let Some(node) = near else {
            let either: &mut Rows<'_> = &mut |row, lease| {
                let own = row[self.ends[0]] == row[self.ends[1]];
                for way in ways.iter().take(if own { 1 } else { 2 }) {
                    if !give(row, *way, lease)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            };
            let every = at_end(self.edges, [self.ends[0], self.typed], None, step);
            let (more, _) = self.read(self.edges, every.as_ref(), &self.ends, lease, either)?;
            return Ok(more);
        };
        for (turn, way) in ways.iter().enumerate() {
            let at = at_end(self.edges, [self.ends[*way], self.typed], Some(node), step);
            // The second way round, an edge from the node to itself has been followed.
            let row: &mut Rows<'_> = &mut |row, lease| {
                let own = row[self.ends[0]] == row[self.ends[1]];
                Ok((turn == 1 && own) || give(row, *way, lease)?)
            };
            let (more, _) = self.read(self.edges, at.as_ref(), &self.ends, lease, row)?;
            if !more {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Whether the reader may see a node, looked up when the node is first met and remembered
    /// from then on, asked of `lease` before it is.
    fn sees(&self, node: Uuid, lease: &mut Lease) -> Result<bool> {
        if self.nodes.is_empty() && self.closed.is_empty() {
            return Ok(true);
        }
        if let Some(seen) = self.seen.borrow().get(&node) {
            return Ok(*seen);
        }
        lease.grow(NODE)?;
        let seen = !self.hidden(node, lease)?;
        self.seen.borrow_mut().insert(node, seen);
        Ok(seen)
    }

    /// Whether some table that can hide a node from the reader has a row with the node's id that
    /// the reader may not see. A node that no row carries is not hidden.
    fn hidden(&self, node: Uuid, lease: &mut Lease) -> Result<bool> {
        let given = self.given;
        for &(table, id) in &self.closed {
            let (filter, bound) = equal(table, &[id], &[Value::Uuid(node)]);
            let kept = Kept::new(given.quota.peak_lease("expression evaluation")?);
            let asked = Asked {
                table,
                filter: Some(&filter),
                keys: None,
                path: None,
                assigned: &[],
                needed: &vec![false; table.meta.columns.len()],
                gateway: given.gateway,
                ctx: EvalContext::new(&bound, 0, &kept, given.gateway.breaker()),
            };
            if asked.raw().rows(None, given.read, given.quota)?.is_some() {
                return Ok(true);
            }
        }
        for &(table, id) in &self.nodes {
            let carries = equal(table, &[id], &[Value::Uuid(node)]);
            let row: &mut Rows<'_> = &mut |_, _| Ok(true);
            let (_, hidden) = self.read(table, Some(&carries), &[], lease, row)?;
            if hidden {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Reads through the table source the rows of `table` that `filter` passes, with its
    /// parameters bound, and hands `each` every one the reader may see, with its `wanted`
    /// columns. Answers whether `each` wants more, and whether a row was left out because the
    /// reader may not see it.
    fn read(
        &self,
        table: &Table,
        filter: Option<&(Expr, HashMap<String, Value>)>,
        wanted: &[usize],
        lease: &mut Lease,
        each: &mut Rows<'_>,
    ) -> Result<(bool, bool)> {
        let none = HashMap::new();
        let (filter, params) =
            filter.map_or((None, &none), |(filter, bound)| (Some(filter), bound));
        let given = self.given;
        // What evaluating its filter keeps is let go once the read is done.
        let kept = Kept::new(given.quota.peak_lease("expression evaluation")?);
        let ctx = EvalContext::new(params, 0, &kept, given.gateway.breaker());
        let width = table.meta.columns.len();
        let (mut filtered, mut taken) = (vec![false; width], vec![false; width]);
        if let Some(filter) = filter {
            reads(filter, &crate::query::scope(table), &ctx, &mut filtered)?;
        }
        for column in wanted {
            taken[*column] = true;
        }
        // What the reader's filter holds for this read is given back with it.
        let mut seeing = given.quota.lease(0, "query")?;
        let visible = Visible::new(table, given.gateway, &mut seeing)?;
        let source = Source::new(filter, &ctx, given.read, visible, None).reading(filtered, &taken);
        let path = source.choose(&[], &[])?;
        let mut more = true;
        source.walk(&path, lease, |_, row, bytes, lease| {
            more = each(&row, lease)?;
            lease.shrink(bytes);
            Ok(more)
        })?;
        Ok((more, source.hid.get()))
    }
}

/// Where `table` keeps a node's `id UUID`, and whether its key or an index begins with it.
pub(super) fn node_id(table: &Table) -> Option<(usize, bool)> {
    let columns = &table.meta.columns;
    let id = (columns.iter()).position(|c| c.name == "id" && c.column_type == ColumnType::Uuid)?;
    let mut indexes = table.meta.indexes.iter();
    let keyed = table.key.first() == Some(&id) || indexes.any(|index| index.finds_by("id"));
    Some((id, keyed))
}

/// The filter a step's edges are read by: `end` is `node`, when given, and the step's type.
fn at_end(
    edges: &Table,
    [end, typed]: [usize; 2],
    node: Option<Uuid>,
    step: &EdgeStep,
) -> Option<(Expr, HashMap<String, Value>)> {
    let of_type = step.edge_type.clone().map(Value::Text);
    let given = [(end, node.map(Value::Uuid)), (typed, of_type)];
    let given = given.into_iter().filter_map(|(at, v)| v.map(|v| (at, v)));
    let (columns, values): (Vec<usize>, Vec<Value>) = given.unzip();
    (!values.is_empty()).then(|| equal(edges, &columns, &values))
}

fn listed(allowed: Option<&BTreeSet<String>>, table: &str) -> bool {
    allowed.is_none_or(|names| names.contains(table))
}

impl select::Source for Graph<'_> {
    /// A row for every match the pattern's filter passes: what COLUMNS names.
    fn rows(&self, lease: &mut Lease, each: &mut Each<'_>) -> Result<()> {
        let starts = self.starts.iter().flatten().count();
        lease.grow(NODE * starts as u64)?;
        let matched: &mut Match<'_> = &mut |path, depth, lease| {
            let mut row = vec![
                Value::Uuid(path[path.len() - 1]),
                Value::Int64(depth.into()),
            ];
            row.extend(self.named.iter().map(|at| Value::Uuid(path[*at])));
            if let Some(filter) = self.filter
                && *eval(filter, &self.scope, &row, &self.given.ctx)? != Value::Bool(true)
            {
                return Ok(true);
            }
            for ((node, _), ((table, id, state), states)) in &self.left_out {
                let carries = equal(table, &[*id], &[Value::Uuid(path[self.named[*node]])]);
                let stays = |of: &Value| !matches!(of, Value::Text(of) if states.contains(of));
                let row: &mut Rows<'_> = &mut |row, _| Ok(stays(&row[*state]));
                if !self.read(table, Some(&carries), &[*state], lease, row)?.0 {
                    return Ok(true);
                }
            }
            self.passed.set(self.passed.get() + 1);
            let mut copied = 0;
            for (node, tables) in &self.props {
                let (node, mut value) = (Value::Uuid(path[self.named[*node]]), Value::Null);
                for &(table, id, at) in tables {
                    let carries = equal(table, &[id], std::slice::from_ref(&node));
                    let found: &mut Rows<'_> = &mut |found, lease| {
                        let bytes = heap_bytes(&found[at]);
                        lease.grow(bytes)?;
                        copied += bytes;
                        value = found[at].clone();
                        Ok(false)
                    };
                    let (more, _) = self.read(table, Some(&carries), &[at], lease, found)?;
                    if !more {
                        break;
                    }
                }
                row.push(value);
            }
            let picks = self.picks.iter().map(|at| &row[*at]);
            let bytes = row_overhead(picks.len()) + picks.clone().map(heap_bytes).sum::<u64>();
            lease.grow(bytes)?;
            row = picks.cloned().collect();
            lease.shrink(copied);
            each(row, bytes, lease)
        };
        match self.steps {
            [hop] if hop.max == 1 => {
                let give: &mut Ends<'_> = &mut |near, far, lease| match self.reversed {
                    true => matched(&[far, near], 1, lease),
                    false => matched(&[near, far], 1, lease),
                };
                match &self.starts {
                    None => {
                        self.edges(hop, None, lease, give)?;
                    }
                    Some(starts) => {
                        for start in starts {
                            if !self.edges(hop, Some(*start), lease, give)? {
                                break;
                            }
                        }
                    }
                }
            }
            _ => {
                let starts = self.starts.as_deref();
                self.walk(0, starts, &mut Vec::new(), 0, lease, matched)?;
            }
        }
        let seen = std::mem::take(&mut *self.seen.borrow_mut());
        lease.shrink(NODE * (seen.len() + starts) as u64);
        Ok(())
    }
}

/// The nodes a filter names for the node of a pattern called `alias`, each once: the values
/// every case of the filter gives `alias.id`. `None` when a case gives it none.
fn named_by(
    filter: &Expr,
    alias: &str,
    scope: &Scope,
    ctx: &EvalContext,
) -> Result<Option<Vec<Uuid>>> {
    let id = ColumnRef {
        table: Some(alias.to_owned()),
        column: "id".to_owned(),
    };
    let at = scope.find(&id)?.0;
    let reading = read(Some(filter), &Columns { scope, table: None }, ctx)?;
    let (mut nodes, mut once) = (Vec::new(), BTreeSet::new());
    for case in &reading.cases {
        let Some((_, Fact::Among { values, .. })) = case.iter().find(|(column, _)| *column == at)
        else {
            return Ok(None);
        };
        let ids = values.iter().filter_map(|value| match value {
            Value::Uuid(node) => Some(*node),
            _ => None,
        });
        nodes.extend(ids.filter(|node| once.insert(*node)));
    }
    Ok(Some(nodes))
}
