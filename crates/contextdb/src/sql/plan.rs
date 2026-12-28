//! The planned statement: what `schema`, `write` and `query` each take.

/// A declaration or a write is planned as it was written: `schema` and `write` judge every
/// clause of it.
pub(crate) use super::ast::{
    CreateIndex as CreateIndexPlan, CreateTable as CreateTablePlan, Insert as InsertPlan,
};
/// A SELECT, a select item, a sort key and a table or graph pattern of FROM are planned as
/// they were written too.
pub(crate) use super::ast::{
    EdgeDirection, EdgeStep, FromItem, GraphTable, NodePattern, OrderByItem as SortKey,
    Select as SelectPlan, SelectColumn as ProjectColumn,
};
use std::sync::{Arc, Mutex};

use super::Plan;
use super::ast::{Expr, Report, Statement};
use crate::memory::{Lease, Quota};
use crate::system::locked;
use crate::types::Result;

/// What one `SHOW` report needs: its SQL wording, whether only an unnarrowed handle may run it,
/// and which clauses it takes.
pub(crate) struct ReportEntry {
    pub(crate) statement: &'static str,
    pub(crate) admin_only: bool,
    /// It takes `FOR table.column`.
    pub(crate) for_column: bool,
    /// It takes `WHERE`.
    pub(crate) filter: bool,
    /// It takes `LIMIT`, with `OFFSET`.
    pub(crate) limit: bool,
}

impl Report {
    /// Every `SHOW` report the parser recognises.
    pub(crate) const ALL: [Self; 11] = [
        Self::VectorIndexes,
        Self::VectorPartitions,
        Self::ContentSize,
        Self::StatementStatistics,
        Self::ReadCacheShare,
        Self::Events,
        Self::Sinks,
        Self::Functions,
        Self::Schedules,
        Self::MaintenanceJobs,
        Self::StoreId,
    ];

    /// The wording, access rule and allowed clauses for this report.
    pub(crate) const fn entry(self) -> ReportEntry {
        let (statement, admin_only, clauses) = match self {
            Self::VectorIndexes => ("SHOW VECTOR_INDEXES", true, [false; 3]),
            Self::VectorPartitions => ("SHOW VECTOR_PARTITIONS", true, [true, false, true]),
            Self::ContentSize => ("SHOW CONTENT_SIZE", true, [false; 3]),
            Self::StatementStatistics => ("SHOW STATEMENT_STATISTICS", true, [false, false, true]),
            Self::ReadCacheShare => ("SHOW READ_CACHE_SHARE", false, [false; 3]),
            Self::Events => ("SHOW EVENTS", true, [false, true, true]),
            Self::Sinks => ("SHOW SINKS", true, [false; 3]),
            Self::Functions => ("SHOW FUNCTIONS", true, [false; 3]),
            Self::MaintenanceJobs => ("SHOW MAINTENANCE_JOBS", true, [false; 3]),
            Self::Schedules => ("SHOW SCHEDULES", true, [false; 3]),
            Self::StoreId => ("SHOW STORE_ID", false, [false; 3]),
        };
        let [for_column, filter, limit] = clauses;
        ReportEntry {
            statement,
            admin_only,
            for_column,
            filter,
            limit,
        }
    }
}
/// The columns of `SHOW EVENTS`, the ones its `WHERE` may name. Their types are `columns` in
/// `query/show_events.rs`, which prints the rows.
pub(crate) const EVENT_FIELDS: [&str; 9] = [
    "commit",
    "index",
    "at",
    "type",
    "subject",
    "principal",
    "caused_by",
    "cascade_depth",
    "body",
];

/// SHOW SINKS lists each sink by name. `type` says callback or function. `connected` reports a
/// live host connection. `attempts` counts tries on the oldest pending delivery. With no pending
/// record it is zero. A failed SQL attempt that leaves the event waiting creates that record on
/// the first try. `last_failure` is a category, never SQL.
pub(crate) const SINK_FIELDS: [&str; 19] = [
    "name",
    "type",
    "connected",
    "next_event",
    "waiting",
    "last_delivered_at",
    "attempts",
    "last_failure",
    "missed_before",
    "blocked_on_event",
    "waiting_bytes",
    "max_waiting_bytes",
    "suspend_after_failures",
    "overflow_policy",
    "missed_deliveries",
    "state",
    "failures_in_a_row",
    "skipped",
    "last_skip_reason",
];

/// The columns of SHOW SCHEDULES, one row per declared schedule.
pub(crate) const SCHEDULE_FIELDS: [&str; 6] = [
    "name",
    "state",
    "due",
    "suspend_after_failures",
    "failures_in_a_row",
    "last_failure",
];

/// The columns of SHOW FUNCTIONS, one row for each function, by name.
pub(crate) const FUNCTION_FIELDS: [&str; 2] = ["name", "text"];

/// What a planned statement does to the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Effect {
    /// Declares, changes or drops a table or an index.
    Declares,
    /// Adds, changes or removes rows.
    WritesRows,
    /// Changes one declared setting in its own commit.
    Sets(crate::settings::Setting, crate::settings::Declared),
    /// Changes bookkeeping without saving an event.
    Bookkeeps,
    /// Changes nothing that is stored.
    Reads,
}

impl Statement {
    /// Which of these this statement is. A new kind of plan is given its answer here, in the
    /// one place every part asks.
    pub(crate) fn effect(&self) -> Effect {
        match self {
            Statement::CreateTable(_)
            | Statement::CreateIndex(_)
            | Statement::AlterTable(_)
            | Statement::DropTable(_)
            | Statement::DropIndex(_)
            | Statement::DeclareNamed(..)
            | Statement::DropNamed { .. } => Effect::Declares,
            Statement::Insert(_)
            | Statement::Delete(_)
            | Statement::Update(_)
            | Statement::Purge(_) => Effect::WritesRows,
            Statement::SetSetting(at, n) => Effect::Sets(*at, *n),
            Statement::Vacuum
            | Statement::ResumeSink(_)
            | Statement::ResumeSchedule(_)
            | Statement::SkipEvent { .. }
            | Statement::SeekSink { .. }
            | Statement::RegenerateStoreId => Effect::Bookkeeps,
            Statement::Select(_)
            | Statement::ShowSetting(_)
            | Statement::Explain(_)
            | Statement::ShowReport(_)
            | Statement::ResetStatements => Effect::Reads,
        }
    }

    /// The name of a statement that must run outside a transaction or a trigger's save.
    pub(crate) fn runs_alone(&self) -> Option<&'static str> {
        match self {
            Statement::Purge(_) => Some("PURGE"),
            Statement::Vacuum => Some("VACUUM"),
            Statement::ResumeSink(_)
            | Statement::ResumeSchedule(_)
            | Statement::SkipEvent { .. }
            | Statement::SeekSink { .. }
            | Statement::RegenerateStoreId
            | Statement::DropNamed {
                kind: crate::types::Kind::Sink,
                ..
            } => self.admin_only(),
            _ => None,
        }
    }

    /// The statement's name when only a handle that declared no narrowing may run it: what it
    /// declares, sets or reads holds for every Context, label and principal at once.
    pub(crate) fn admin_only(&self) -> Option<&'static str> {
        Some(match self {
            Statement::DeclareNamed(declared, _) => declared.identity().0.words().1,
            Statement::DropNamed { kind, .. } => kind.words().2,
            Statement::CreateTable(_) => "CREATE TABLE",
            Statement::CreateIndex(_) => "CREATE INDEX",
            Statement::AlterTable(_) => "ALTER TABLE",
            Statement::DropTable(_) => "DROP TABLE",
            Statement::DropIndex(_) => "DROP INDEX",
            Statement::SetSetting(at, _) => crate::settings::SETTINGS[*at as usize].0,
            Statement::ResetStatements => "RESET STATEMENT_STATISTICS",
            Statement::SkipEvent { .. } | Statement::SeekSink { .. } | Statement::ResumeSink(_) => {
                "ALTER SINK"
            }
            Statement::ResumeSchedule(_) => "ALTER SCHEDULE",
            Statement::Vacuum => "VACUUM",
            Statement::RegenerateStoreId => "REGENERATE STORE_ID",
            Statement::ShowReport(show) => {
                let entry = show.report.entry();
                return entry.admin_only.then_some(entry.statement);
            }
            _ => return None,
        })
    }

    /// The table an INSERT, UPDATE or DELETE writes, `None` for any other statement.
    pub(crate) fn written_table(&self) -> Option<&String> {
        match self {
            Statement::Insert(insert) => Some(&insert.table),
            Statement::Update(update) => Some(&update.table),
            Statement::Delete(delete) => Some(&delete.table),
            _ => None,
        }
    }

    /// The columns that an UPDATE, or an INSERT with `ON CONFLICT DO UPDATE`, sets in rows that
    /// are there, with their new values.
    pub(crate) fn assignments(&self) -> &[(String, Expr)] {
        match self {
            Statement::Insert(insert) => insert.conflict_assignments(),
            Statement::Update(update) => &update.assignments,
            _ => &[],
        }
    }

    /// The table an INSERT, UPDATE or DELETE names and every expression it holds: the VALUES,
    /// then the assignments of `ON CONFLICT`; the SET values, then WHERE; WHERE. `None` for
    /// any other statement.
    pub(crate) fn written(&self) -> Option<(&String, Vec<&Expr>)> {
        let table = self.written_table()?;
        let (values, filter) = match self {
            Statement::Insert(insert) => (&insert.values[..], &None),
            Statement::Update(update) => (&[][..], &update.where_clause),
            Statement::Delete(delete) => (&[][..], &delete.where_clause),
            _ => (&[][..], &None),
        };
        let set = self.assignments().iter().map(|(_, value)| value);
        let expressions = values.iter().flatten().chain(set).chain(filter).collect();
        Some((table, expressions))
    }
}

/// Exact-text, FIFO retention of unbound plans within the room reserved at open.
pub(crate) const HELD_PER_TEXT_BYTE: u64 = 128;
/// One plan kept: the statement's exact text, its plan, and its form when it has one.
type KeptPlan = (Box<str>, Plan, Option<Arc<str>>);
type Kept = (Vec<KeptPlan>, u64);
/// The most plans the cache keeps. Its list is made this long at open, and the room of every
/// slot is counted against the cache's lease whether a slot is filled or not.
const PLANS_KEPT: usize = 1024;
/// The bytes of the cache's list of `PLANS_KEPT` slots.
const SLOTS_BYTES: u64 = (PLANS_KEPT * size_of::<KeptPlan>()) as u64;
/// A statement planned, its parse's charge, and its form when the record of statements keeps it.
pub(crate) type Planned = (Plan, Lease, Option<Arc<str>>);
pub(crate) struct KeptPlans(pub(crate) Mutex<Kept>, Lease);
impl KeptPlans {
    pub(crate) fn new(quota: &Quota, limit: Option<u64>) -> Result<Self> {
        let cap = crate::memory::statement_plan_cache_bytes(limit);
        let held = quota.lease(cap, "statement plan cache")?;
        Ok(Self(Mutex::new((Vec::with_capacity(PLANS_KEPT), 0)), held))
    }

    pub(crate) fn planned(&self, text: &str, quota: &Quota) -> Result<Planned> {
        let mut guard = locked(&self.0);
        let (kept, used) = &mut *guard;
        if let Some((_, plan, form)) = kept.iter().find(|(key, ..)| &**key == text) {
            let held = super::charge(text, quota)?;
            return Ok((plan.clone(), held, form.clone()));
        }
        let (statement, held, form) = super::parse(text, quota)?;
        let plan = super::plan(statement)?;
        // The statements that can read many rows.
        let reads_rows = matches!(
            plan,
            Plan::Select(_)
                | Plan::Insert(_)
                | Plan::Update(_)
                | Plan::Delete(_)
                | Plan::Purge(_)
                | Plan::CreateIndex(_)
        );
        let form = reads_rows.then(|| Arc::from(form));
        let bytes = text.len() as u64 * HELD_PER_TEXT_BYTE;
        if !(plan.effect() == Effect::WritesRows || matches!(plan, Plan::Select(_)))
            || bytes + SLOTS_BYTES > self.1.bytes()
        {
            return Ok((plan, held, form));
        }
        while kept.len() == PLANS_KEPT || *used + bytes + SLOTS_BYTES > self.1.bytes() {
            *used -= kept.remove(0).0.len() as u64 * HELD_PER_TEXT_BYTE;
        }
        *used += bytes;
        kept.push((text.into(), plan.clone(), form.clone()));
        Ok((plan, held, form))
    }
}
