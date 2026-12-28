//! A statement as it was written: what `parse` returns and `plan` reads.

pub use crate::types::{
    ColumnType as DataType, ConflictPolicy, EdgeDiscard, EdgePropagation, History, IndexDecl,
    KeptCounts, Propagation, Reference, Retain, RetainUnit, ScopeLabels, SortDirection,
    StateMachine, SyncDirection, VectorSearchMode,
};

#[derive(Debug, Clone)]
pub(crate) enum Statement {
    CreateTable(CreateTable),
    /// A trigger, an event type, a sink, a route, a schedule or a function, declared under its
    /// name. `CREATE OR REPLACE` is read as [`IfDeclared::Replace`].
    DeclareNamed(NamedDeclaration, IfDeclared),
    /// `DROP` of one of those: `table` is the `ON table` of `DROP TRIGGER`.
    DropNamed {
        kind: crate::types::Kind,
        name: String,
        if_exists: bool,
        table: Option<String>,
    },
    CreateIndex(CreateIndex),
    AlterTable(AlterTable),
    DropTable(DropTable),
    DropIndex(DropIndex),
    Insert(Insert),
    Delete(Delete),
    Purge(Vec<Delete>),
    Update(Update),
    Select(Select),
    SetSetting(crate::settings::Setting, crate::settings::Declared),
    ShowSetting(std::ops::Range<usize>),
    /// `EXPLAIN <statement>`: the statement's path, as rows, without running it.
    Explain(Box<Statement>),
    ShowReport(Show),
    /// `RESET STATEMENT_STATISTICS`: empties the record of statements.
    ResetStatements,
    Vacuum,
    ResumeSink(String),
    ResumeSchedule(String),
    /// End the deliveries of an event that still waits for a sink.
    SkipEvent {
        sink: String,
        event: crate::types::event::EventId,
        route: Option<String>,
    },
    /// Send a sink back or forward to an event; `None` is the oldest one kept.
    SeekSink {
        sink: String,
        to: Option<crate::types::event::EventId>,
    },
    /// Give the store a new persistent identity.
    RegenerateStoreId,
}

/// A report `SHOW` names. Its wording, access rule and allowed clauses live in `Report::entry`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Report {
    VectorIndexes,
    VectorPartitions,
    ContentSize,
    StatementStatistics,
    ReadCacheShare,
    Events,
    Sinks,
    Functions,
    /// Reports each schedule's name and ability to run.
    Schedules,
    MaintenanceJobs,
    StoreId,
}

#[derive(Debug, Clone)]
pub(crate) struct Show {
    pub report: Report,
    pub column: Option<(String, String)>,
    /// The condition of `WHERE`, over the report's fields.
    pub filter: Option<Expr>,
    pub limit: Option<u64>,
    pub offset: u64,
}

/// One SELECT as it was written. ORDER BY and what follows it are over the whole statement:
/// over every SELECT of `union` when there is one.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Select {
    /// The SELECTs named by WITH, in written order.
    pub with: Vec<(String, Select)>,
    /// Positional output names of a derived relation.
    pub column_aliases: Vec<String>,
    pub distinct: bool,
    /// `SELECT *` is one column named `*`.
    pub columns: Vec<SelectColumn>,
    /// Empty for a SELECT without FROM.
    pub from: Vec<FromItem>,
    pub joins: Vec<Join>,
    pub filter: Option<Expr>,
    pub group_by: Vec<Expr>,
    pub having: Option<Expr>,
    /// The SELECTs of a UNION, all of them, in written order; false for one that a UNION without
    /// ALL puts after those before it. What a SELECT itself says is empty beside them.
    pub union: Vec<(bool, Select)>,
    /// A bare name the select list gives an item stands here as that item's expression.
    pub order_by: Vec<OrderByItem>,
    /// `USE VECTOR AUTO | EXACT | INDEXED`, when it was written.
    pub use_vector: Option<VectorSearchMode>,
    /// The key after `USE RANK`.
    pub use_rank: Option<String>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
    /// The `$name` written where the count of LIMIT stands, and of OFFSET.
    pub limit_name: Option<String>,
    pub offset_name: Option<String>,
    /// Where its text begins in the statement: what a SELECT inside an expression is found by.
    pub at: Note<usize>,
}

/// What is kept on a statement but is no part of what it says: printed as nothing, so the same
/// expression written twice prints alike.
#[derive(Clone, Default, PartialEq)]
pub(crate) struct Note<T>(pub T);

impl<T> std::fmt::Debug for Note<T> {
    fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum FromItem {
    Table { name: String, alias: Option<String> },
    Graph(GraphTable),
}

/// `GRAPH_TABLE(...)`: the rows a pattern matches over an edge table.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct GraphTable {
    pub edge_table: String,
    pub start: NodePattern,
    pub steps: Vec<EdgeStep>,
    pub filter: Option<Expr>,
    pub columns: Vec<SelectColumn>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct NodePattern {
    pub alias: Option<String>,
}

/// One edge of a pattern and the node it leads to, followed at least `min` and at most `max`
/// times; `max` is never above 10.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct EdgeStep {
    pub direction: EdgeDirection,
    pub edge_type: Option<String>,
    pub min: u32,
    pub max: u32,
    pub to: NodePattern,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EdgeDirection {
    Outgoing,
    Incoming,
    Both,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Join {
    /// LEFT JOIN: a row of the left side with no partner is kept.
    pub left_outer: bool,
    pub item: FromItem,
    /// `None` for CROSS JOIN.
    pub on: Option<Expr>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SelectColumn {
    pub expr: Expr,
    pub alias: Option<String>,
}

impl SelectColumn {
    /// What a result calls the column: its alias; without one a column's own name, a function's
    /// name in lower case, `row_number`, the name a one-column SELECT gives, else `?column?`.
    /// A cast is called what its operand is, and by its type instead of `?column?`.
    pub fn name(&self) -> String {
        let (mut expr, mut unnamed) = (&self.expr, "?column?".to_owned());
        while let Expr::Cast { expr: operand, to } = expr {
            (expr, unnamed) = (operand, to.to_string().to_lowercase());
        }
        match (&self.alias, expr) {
            (Some(alias), _) => alias.clone(),
            (None, Expr::Column(column)) => column.column.clone(),
            // The four operators arrive as calls whose names begin `__`.
            (None, Expr::FunctionCall { name, .. }) if !name.starts_with("__") => {
                name.to_lowercase()
            }
            (None, Expr::RowNumber { .. }) => "row_number".to_owned(),
            (None, Expr::BestMatch(_)) => "best_match".to_owned(),
            (None, Expr::Subquery(query)) => {
                let first = query.union.first().map_or(&**query, |(_, first)| first);
                match first.columns.as_slice() {
                    [item] if !["*", "?column?"].contains(&item.name().as_str()) => item.name(),
                    _ => unnamed,
                }
            }
            _ => unnamed,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct OrderByItem {
    pub expr: Expr,
    pub direction: SortDirection,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Expr {
    Column(ColumnRef),
    Literal(crate::types::Value),
    Parameter(String),
    BinaryOp {
        left: Box<Expr>,
        op: BinOp,
        right: Box<Expr>,
    },
    UnaryOp {
        op: UnaryOp,
        operand: Box<Expr>,
    },
    /// A call by name. `a + b` arrives as the call `__add(a, b)`, and likewise `__sub`, `__mul`,
    /// `__div` and `__mod`; `a <-> b` as `__abs_diff(a, b)`. The `*` of `COUNT(*)` is a column
    /// named `*`.
    FunctionCall {
        name: String,
        args: Vec<Expr>,
    },
    IsNull {
        expr: Box<Expr>,
        negated: bool,
    },
    /// `left <=> right`: the cosine distance between a VECTOR column and a vector, a REAL that
    /// is lower for a closer row. It binds tighter than a comparison and looser than `+` and
    /// `-`, as in Postgres. This version works it out for the rows of a similarity search: the
    /// planner reads it as the one ORDER BY key of a SELECT with LIMIT and, written the same
    /// way, inside that statement's select list; anywhere else it is refused by name.
    Distance {
        left: Box<Expr>,
        right: Box<Expr>,
    },
    /// `text @@ words`: whether the text holds all the words, `side_by_side` as a phrase.
    Contains {
        text: Box<Expr>,
        words: Box<Expr>,
        side_by_side: bool,
    },
    /// `text <@> words`: how well the text fits the words, a REAL that is lower for a better fit.
    /// The planner refuses words that are no text and no `$name`.
    Fit {
        text: Box<Expr>,
        words: Box<Expr>,
    },
    /// `best_match(clue, ..)`: what a row lacks of a full score on every clue, among all rows that
    /// pass WHERE. A whole item of the select list or a whole sort key: the planner refuses any
    /// other place.
    BestMatch(Vec<Expr>),
    /// A row value, `(a, b)`: two or more expressions in parentheses. It is read wherever an
    /// expression is, and has a meaning only on either side of `IN`: the planner refuses it
    /// anywhere else.
    Row(Vec<Expr>),
    /// `expr [NOT] IN (item, ...)`. Beside a row value every item is a row value of the same
    /// length: the planner refuses any other list.
    InList {
        expr: Box<Expr>,
        list: Vec<Expr>,
        negated: bool,
    },
    /// `expr [NOT] IN (SELECT ...)`.
    InSubquery {
        expr: Box<Expr>,
        query: Box<Select>,
        negated: bool,
    },
    /// `(SELECT ...)` standing where a value does.
    Subquery(Box<Select>),
    /// `expr [NOT] LIKE pattern`.
    Like {
        expr: Box<Expr>,
        pattern: Box<Expr>,
        negated: bool,
    },
    /// `expr [NOT] BETWEEN low AND high`.
    Between {
        expr: Box<Expr>,
        low: Box<Expr>,
        high: Box<Expr>,
        negated: bool,
    },
    /// `CAST(expr AS type)`, and `expr::type`, which binds before every other operator.
    Cast {
        expr: Box<Expr>,
        to: DataType,
    },
    /// `json -> key` and, with `as_text`, `json ->> key`. Both bind as `<=>` does.
    Field {
        json: Box<Expr>,
        key: Box<Expr>,
        as_text: bool,
    },
    /// `ROW_NUMBER() OVER ([PARTITION BY ...] ORDER BY ...)`. The parser refuses every other
    /// function before `OVER`, and a window with no ORDER BY.
    RowNumber {
        partition_by: Vec<Expr>,
        order_by: Vec<OrderByItem>,
    },
    /// Stops the statement with this decoded literal if evaluation reaches it.
    Raise {
        /// The caller's message, shared with any resulting error.
        message: std::sync::Arc<str>,
    },
}

impl Expr {
    /// Whether it tests one column, or a text field of one, against fixed values.
    pub(crate) fn tests_a_column(&self) -> bool {
        let compares = |side: &Expr| {
            side.is_of_a_column() && !matches!(side, Expr::Field { as_text: false, .. })
        };
        match self {
            Expr::Column(_) => self.is_of_a_column(),
            Expr::IsNull { expr, .. } => expr.is_of_a_column(),
            Expr::BinaryOp { left, right, .. } => {
                compares(left) && right.is_fixed() || left.is_fixed() && compares(right)
            }
            Expr::InList { expr, list, .. } => compares(expr) && list.iter().all(Expr::is_fixed),
            Expr::Like { expr, pattern, .. } => compares(expr) && pattern.is_fixed(),
            Expr::Between {
                expr, low, high, ..
            } => compares(expr) && low.is_fixed() && high.is_fixed(),
            _ => false,
        }
    }

    fn is_fixed(&self) -> bool {
        matches!(self, Expr::Literal(value) if *value != crate::types::Value::Null)
    }

    /// Whether it is a column, or what fixed keys find in one.
    fn is_of_a_column(&self) -> bool {
        match self {
            Expr::Column(column) => column.table.is_none(),
            Expr::Field { json, key, .. } => json.is_of_a_column() && key.is_fixed(),
            _ => false,
        }
    }

    pub(crate) fn reads_column(&self, name: &str) -> bool {
        matches!(self, Expr::Column(column) if column.column == name)
            || crate::sql::any_inside(self, |inner| inner.reads_column(name))
    }

    /// The expressions of one side of `=` or IN: those of a row value, or the one expression.
    pub(crate) fn sides(&self) -> &[Expr] {
        match self {
            Expr::Row(items) => items,
            one => std::slice::from_ref(one),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ColumnRef {
    pub table: Option<String>,
    pub column: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BinOp {
    Eq,
    Neq,
    Lt,
    Lte,
    Gt,
    Gte,
    And,
    Or,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UnaryOp {
    Not,
    Neg,
}

#[derive(Debug, Clone)]
pub(crate) struct Insert {
    pub table: String,
    /// Empty when the statement names no columns.
    pub columns: Vec<String>,
    pub values: Vec<Vec<Expr>>,
    pub on_conflict: Option<OnConflict>,
}

/// What to do when an INSERT meets a primary key or UNIQUE rule already held.
#[derive(Debug, Clone)]
pub(crate) enum OnConflict<C = String, E = Expr> {
    DoNothing(Option<Vec<C>>),
    DoUpdate {
        columns: Vec<C>,
        assignments: Vec<(C, E)>,
    },
}

impl Insert {
    pub(crate) fn conflict_assignments(&self) -> &[(String, Expr)] {
        match &self.on_conflict {
            Some(OnConflict::DoUpdate { assignments, .. }) => assignments,
            _ => &[],
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Delete {
    pub table: String,
    pub where_clause: Option<Expr>,
}

#[derive(Debug, Clone)]
pub(crate) struct Update {
    pub table: String,
    pub assignments: Vec<(String, Expr)>,
    pub where_clause: Option<Expr>,
}

#[derive(Debug, Clone)]
pub(crate) struct CreateTable {
    pub name: String,
    pub columns: Vec<ColumnDef>,
    /// The columns of each table-level `UNIQUE (...)`, in the order written.
    pub unique_constraints: Vec<Vec<String>>,
    /// The columns of a table-level `PRIMARY KEY (...)`; empty when it was not written.
    pub primary_key: Vec<String>,
    /// Each `FOREIGN KEY (...) REFERENCES ...`: its own columns, then what they refer to.
    pub foreign_keys: Vec<(Vec<String>, Reference)>,
    pub if_not_exists: bool,
    pub options: TableOptions,
}

/// The options written after a table's columns. Each is empty, false or `None` when it was
/// not written.
#[derive(Debug, Clone, Default)]
pub(crate) struct TableOptions {
    pub immutable: bool,
    pub state_machine: Option<StateMachine>,
    /// The edge types of `DAG(...)`.
    pub dag: Vec<String>,
    pub propagate_edges: Vec<EdgePropagation>,
    /// The state of each `PROPAGATE ON STATE s EXCLUDE VECTOR`.
    pub exclude_vector_states: Vec<String>,
    pub retain: Option<Retain>,
    pub history: Option<History>,
    pub sync: Option<SyncDirection>,
    pub conflict: Option<ConflictPolicy>,
    /// The tables of `DELIVERY MANIFEST OVER ...`.
    pub delivery_manifest: Vec<String>,
    pub edge_discard: Option<EdgeDiscard>,
    pub maintained_counts: Option<KeptCounts>,
}

#[derive(Debug, Clone)]
pub(crate) struct ColumnDef {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
    pub primary_key: bool,
    pub unique: bool,
    pub default: Option<Expr>,
    /// The clauses after `VECTOR(n)`. Left as it starts on a column of any other type.
    pub vector: VectorClauses,
    pub references: Option<Reference>,
    pub immutable: bool,
    /// The column is declared `NOT IN EVENTS`.
    pub not_in_events: bool,
    pub context_id: bool,
    pub scope_labels: Option<ScopeLabels>,
    /// The table and column of `ACL REFERENCES table (column)`.
    pub acl: Option<(String, String)>,
    pub rank_policy: Option<RankPolicy>,
    pub expires: bool,
}

/// `RANK_POLICY (JOIN table ON column, FORMULA '...', SORT_KEY key)`.
#[derive(Debug, Clone)]
pub(crate) struct RankPolicy {
    pub table: String,
    pub column: String,
    pub formula: String,
    pub sort_key: String,
}

/// The clauses a VECTOR column may carry, as they were written.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct VectorClauses {
    /// The columns of `PARTITION_KEY (...)`, in the order written; empty when it was not.
    pub partition_key: Vec<String>,
    /// The number after `MAX_PARTITIONS`, kept as written: `schema` judges it, so that zero, a
    /// negative number and one too large are refused by their own kind and not as a syntax
    /// error.
    pub max_partitions: Option<String>,
    /// `SEARCH_MODE AUTO | EXACT | INDEXED`, when it was written.
    pub search_mode: Option<VectorSearchMode>,
    /// The number after `INDEXING_THRESHOLD`, kept as written for `schema` to judge.
    pub indexing_threshold: Option<String>,
    /// The number after `PROBES`, kept as written for `schema` to judge.
    pub probes: Option<String>,
    /// `COMPACTION NONE` or `COMPACTION (...)`, when it was written.
    pub compaction: Option<CompactionClause>,
    /// The text of `WITH (quantization = '...')`, kept as written for `schema` to judge.
    pub quantization: Option<String>,
}

/// `COMPACTION` as it was written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CompactionClause {
    /// `COMPACTION NONE`.
    None,
    /// `COMPACTION (CHANGE_PERCENT = n, TOMBSTONE_PERCENT = n)`: each number as written,
    /// `None` for a member that was not.
    Percent {
        change: Option<String>,
        tombstone: Option<String>,
    },
}

#[derive(Debug, Clone)]
pub(crate) struct CreateIndex {
    pub table: String,
    pub index: IndexDecl,
}

#[derive(Debug, Clone)]
pub(crate) struct AlterTable {
    pub table: String,
    pub action: AlterAction,
    /// What the ids of an added column are made from: this statement's own, also when a commit
    /// runs it again.
    pub ids: crate::system::RowIds,
}

/// The one thing an ALTER TABLE changes, as it was written.
#[derive(Debug, Clone)]
pub(crate) enum AlterAction {
    AddColumn(Box<ColumnDef>),
    DropColumn {
        column: String,
        /// `Some(true)` for CASCADE, `Some(false)` for RESTRICT, `None` when neither was
        /// written, which means RESTRICT.
        cascade: Option<bool>,
    },
    RenameColumn {
        from: String,
        to: String,
    },
    SetRetain(Retain),
    DropRetain,
    SetHistory(History),
    SetSync(SyncDirection),
    SetConflict(ConflictPolicy),
    /// `SET MAINTAIN COUNT ...`; `None` is the word DEFAULT.
    SetMaintainedCounts(Option<KeptCounts>),
    /// `ALTER COLUMN column SET MAX_PARTITIONS n`, the number kept as written.
    SetMaxPartitions {
        column: String,
        max_partitions: String,
    },
    /// `ALTER COLUMN column SET SEARCH_MODE mode`.
    SetSearchMode {
        column: String,
        search_mode: VectorSearchMode,
    },
    /// `ALTER COLUMN column SET INDEXING_THRESHOLD n`, the number kept as written; `None` is DEFAULT.
    SetIndexingThreshold(String, Option<String>),
    /// `ALTER COLUMN column SET PROBES n`; `None` is DEFAULT.
    SetProbes(String, Option<String>),
    /// `ALTER COLUMN column SET COMPACTION ...`; `None` is DEFAULT.
    SetCompaction(String, Option<CompactionClause>),
}

#[derive(Debug, Clone)]
pub(crate) struct DropTable {
    pub name: String,
    pub if_exists: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct DropIndex {
    pub name: String,
    /// `None` when written without ON and, once resolved, when IF EXISTS found it on no table.
    pub table: Option<String>,
    pub if_exists: bool,
}

/// A declaration kept under a kind and a name. The kind's byte also separates its namespace in
/// the schema store.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum NamedDeclaration {
    Trigger(crate::types::TriggerDecl),
    EventType(crate::types::EventTypeDecl),
    Sink(crate::types::SinkDecl),
    Route(DeclaredRoute),
    Schedule(crate::types::ScheduleDecl),
    Function(crate::types::FunctionDecl),
}

/// A route's `WHERE`: its SQL, and the tree of it that the evaluator of a SELECT works out for a
/// changed row.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RouteCondition {
    pub(crate) text: String,
    pub(crate) expr: Expr,
}

/// A route as it is declared now.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct DeclaredRoute {
    pub(crate) name: String,
    pub(crate) event_type: String,
    pub(crate) sink: String,
    pub(crate) condition: Option<RouteCondition>,
}

/// What a declaration does when its name is already declared.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IfDeclared {
    /// It is refused: the name is taken.
    Refuse,
    /// It takes the declared one's place.
    Replace,
}

impl NamedDeclaration {
    pub(crate) fn identity(&self) -> (crate::types::Kind, &str) {
        use crate::types::Kind;
        match self {
            Self::Trigger(d) => (Kind::Trigger, &d.name),
            Self::EventType(d) => (Kind::EventType, &d.name),
            Self::Sink(d) => (Kind::Sink, &d.name),
            Self::Route(d) => (Kind::Route, &d.name),
            Self::Schedule(d) => (Kind::Schedule, &d.name),
            Self::Function(d) => (Kind::Function, &d.name),
        }
    }
}
