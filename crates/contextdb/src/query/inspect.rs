//! One dispatcher for declared settings and table-driven reports.

use crate::settings::{DiskLimit, MemoryLimit, UnindexedVectorLimit};
use crate::types::excerpt;
use crate::user_texts::{PlanLine, Quantity, Recovery};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeSet, HashMap};

use serde_json::json;

use super::expression::{EvalContext, Kept};
use super::plan::{self, Given};
use super::search::{self, Scope, Search};
use super::{QueryResult, Reader, Visible};
use super::{filter, subquery, table};
use crate::memory::{Lease, Quota};
use crate::schema::{
    Catalog, Compaction, Function, Quantization, RowRead, Table, VectorColumn, render,
};
use crate::sql::ast::{Report, Show};
use crate::sql::{Expr, Plan};
use crate::store::{Key, Read, ReportedJobs, VectorNumber};
use crate::types::{
    ColumnType, Damage, Error, Result, SinkOverflowPolicy, Value, VectorIndexRef, VectorSearchMode,
    run_state,
};
use crate::vector::{self, Inspected, Nearest, Route, State};

const INDEX_FIELDS: [&str; 32] = [
    "table",
    "column",
    "dimension",
    "quantization",
    "vector_count",
    "bytes",
    "partition_key_columns",
    "max_partitions",
    "live_partitions",
    "search_mode",
    "declared_indexing_threshold",
    "effective_indexing_threshold",
    "declared_probes",
    "declared_compaction_mode",
    "declared_compaction_change_percent",
    "declared_compaction_tombstone_percent",
    "effective_compaction_mode",
    "effective_compaction_change_percent",
    "effective_compaction_tombstone_percent",
    "pending_tuples",
    "tombstones",
    "durable_vector_bytes",
    "durable_index_bytes",
    "indexed_available",
    "maintenance_state",
    "maintenance_vectors_total",
    "maintenance_vectors_done",
    "maintenance_vectors_remaining",
    "unavailable_partitions",
    "stalled_partitions",
    "broad_route",
    "recovery_action",
];

const PART_FIELDS: [&str; 18] = [
    "table",
    "column",
    "partition_key",
    "live_rows",
    "pending_tuples",
    "tombstones",
    "durable_vector_bytes",
    "durable_index_bytes",
    "indexed_available",
    "availability_reason",
    "maintenance_state",
    "maintenance_reason",
    "maintenance_vectors_total",
    "maintenance_vectors_done",
    "maintenance_vectors_remaining",
    "lists",
    "probes",
    "recovery_action",
];

pub(crate) const MEMORY_FIELDS: [&str; 3] = ["limit", "used", "available"];

/// The row `SHOW DISK_LIMIT` gives under the disk limit `limit`, with `used` bytes in the folder
/// and `free` on its disk: what the store can still grow is the room under the limit and on the
/// disk, whichever is less.
pub(crate) fn disk_row(limit: Option<u64>, measured: crate::store::DiskMeasurement) -> Vec<Value> {
    let (used, free) = (measured.used_bytes, measured.free_bytes);
    let room = limit.map_or(free, |n| n.saturating_sub(used).min(free));
    let value = |n| crate::settings::value(DiskLimit as usize, n);
    vec![
        limit.map_or(text("unlimited"), value),
        value(used),
        value(room),
    ]
}
const SHARE_FIELDS: [&str; 5] = [
    "declared",
    "default_percent",
    "effective_percent",
    "effective_bytes",
    "limit_bytes",
];
const RUN_FIELDS: [&str; 9] = [
    "statement",
    "calls",
    "rows",
    "rows_examined",
    "distance_evaluations",
    "most_rows",
    "most_rows_examined",
    "most_distance_evaluations",
    "unused_index",
];
const SIZE_FIELDS: [&str; 8] = [
    "table",
    "rows",
    "large_values",
    "indexes",
    "vectors",
    "blocks",
    "versions",
    "total",
];

pub(crate) struct Source<'a> {
    catalog: &'a Catalog,
    statements: Option<&'a super::Statements>,
    /// The statement's work, its reader, its parameters and the time it reads as now.
    work: Option<&'a super::Work<'a>>,
    reader: &'a Reader,
    params: &'a HashMap<String, Value>,
    now: i64,
    read: &'a dyn Read,
    allowed: Option<&'a BTreeSet<String>>,
    quota: &'a Quota,
    held: &'a mut Lease,
    limits: Option<&'a super::ReadLimits>,
    verify: Option<super::Verify>,
    connected: Option<super::Connected<'a>>,
    status_mode: crate::types::StatusMode,
}
pub(crate) type Push<'a> = &'a mut dyn FnMut(Vec<Value>) -> Result<()>;
type ReportRow<'a> = &'a mut dyn FnMut(Vec<Value>, Option<(&mut Lease, u64)>) -> Result<()>;
type Fill = fn(&Show, &mut Source<'_>, ReportRow<'_>) -> Result<()>;
/// The columns and filler function for each `SHOW` report.
const fn report_fill(report: crate::sql::ast::Report) -> (&'static [&'static str], Fill) {
    use crate::sql::ast::Report;
    match report {
        Report::VectorIndexes => (&INDEX_FIELDS, indexes),
        Report::VectorPartitions => (&PART_FIELDS, parts),
        Report::ContentSize => (&SIZE_FIELDS, content),
        Report::StatementStatistics => (&RUN_FIELDS, runs),
        Report::ReadCacheShare => (&SHARE_FIELDS, share),
        Report::Events => (&crate::sql::plan::EVENT_FIELDS, events),
        Report::Sinks => (&crate::sql::plan::SINK_FIELDS, sinks),
        Report::Functions => (&crate::sql::plan::FUNCTION_FIELDS, declarations),
        Report::MaintenanceJobs => (
            &[
                "job",
                "state",
                "waits_for",
                "overtaken",
                "last_failure",
                "finished",
            ],
            jobs,
        ),
        Report::Schedules => (&crate::sql::plan::SCHEDULE_FIELDS, declarations),
        Report::StoreId => (&["store_id"], store_id),
    }
}

pub(super) fn show(
    plan: &Plan,
    catalog: &Catalog,
    read: &dyn Read,
    (quota, work, settings, parsing): (
        &Quota,
        Option<&super::Work<'_>>,
        Option<super::Settings<'_>>,
        u64,
    ),
    allowed: Option<&BTreeSet<String>>,
    (verify, connected, status_mode): (
        Option<super::Verify>,
        Option<super::Connected<'_>>,
        crate::types::StatusMode,
    ),
    (reader, params, now): (&Reader, &HashMap<String, Value>, i64),
) -> Result<Option<QueryResult>> {
    // The partitions read are held until their rows are made.
    let held = &mut quota.lease(0, "query")?;
    let mut assembled = quota.lease(0, "materialize_answer")?;
    let setting = matches!(plan, Plan::ShowSetting(_));
    let mut rows = Vec::new();
    let mut push = |row: Vec<Value>, charge: Option<(&mut Lease, u64)>| -> Result<()> {
        let funded = charge.is_some();
        if let Some((held, bytes)) = charge {
            held.give(&mut assembled, bytes);
        }
        super::result_row(&row, (!setting && !funded).then_some(&mut assembled), work)?;
        if !setting {
            assembled.room(&mut rows, usize::MAX)?;
        }
        rows.push(row);
        Ok(())
    };
    let fields = match plan {
        Plan::ShowSetting(selected) => {
            let current = settings.map(|settings| settings()).transpose()?;
            let (read, figures) = match current.as_ref() {
                Some((view, figures)) => (view as &dyn Read, Some(*figures)),
                None => (read, None),
            };
            use crate::settings::{Declared, SETTINGS};
            let at = selected.start;
            let stored = read.setting(at)?;
            let value = stored.number().unwrap_or(SETTINGS[at].2);
            match SETTINGS[at].1 {
                Quantity::Size if at == MemoryLimit as usize || at == DiskLimit as usize => {
                    let handle = quota.session();
                    let memory = at == MemoryLimit as usize;
                    let row = if memory {
                        let limit = handle.ceiling().bytes();
                        let used = handle.used().saturating_sub(parsing);
                        let value = |n| crate::settings::value(MemoryLimit as usize, n);
                        vec![
                            limit.map_or(text("unlimited"), value),
                            value(used),
                            limit.map_or(text("unlimited"), |n| value(n.saturating_sub(used))),
                        ]
                    } else {
                        // A writer's live disk limit, else the stored setting.
                        let disk = figures.unwrap_or_else(|| crate::settings::disk_ceiling(stored));
                        let committed = read.committed();
                        disk_row(
                            disk.bytes(),
                            crate::store::DiskMeasurement {
                                used_bytes: committed.folder_bytes()?,
                                free_bytes: committed.free_bytes()?,
                            },
                        )
                    };
                    push(row, None)?;
                    &MEMORY_FIELDS
                }
                Quantity::Ratio => {
                    for i in selected.clone() {
                        let n = read.setting(i)?;
                        let value = n.number().unwrap_or(SETTINGS[i].2);
                        let label = SETTINGS[i].0.rsplit(' ').next().unwrap();
                        push(
                            vec![
                                text(&label.to_ascii_lowercase()),
                                crate::settings::value(i, value),
                                text(n.word()),
                            ],
                            None,
                        )?;
                    }
                    &["setting", "value", "source"][..]
                }
                kind => {
                    let value = match (kind, stored) {
                        (_, Declared::Default) if at == UnindexedVectorLimit as usize => {
                            text("block")
                        }
                        (_, Declared::Unlimited) => text(stored.word()),
                        _ => crate::settings::value(at, value),
                    };
                    push(vec![value], None)?;
                    if matches!(kind, Quantity::Time { .. }) {
                        &["milliseconds"][..]
                    } else {
                        &["limit"][..]
                    }
                }
            }
        }

        Plan::ShowReport(show) => {
            let from = &mut Source {
                catalog,
                statements: work.and_then(|work| work.statements),
                work,
                reader,
                params,
                now,
                read,
                allowed,
                quota,
                held,
                limits: work
                    .filter(|work| work.pages.is_some())
                    .map(|work| work.limits),
                verify,
                connected,
                status_mode,
            };
            let (fields, fill) = report_fill(show.report);
            fill(show, from, &mut push)?;
            fields
        }
        _ => return Ok(None),
    };
    let fields = fields.iter().map(|name| (*name).to_owned()).collect();
    let mut result = QueryResult::answer(fields, rows, assembled);
    if let Some(work) = work {
        result.rows_examined = work.examined.get();
        result.distance_evaluations = work.evaluations.get();
    }
    result.report = matches!(plan, Plan::ShowReport(show) if show.report != Report::ContentSize);
    Ok(Some(result))
}

fn jobs(_: &Show, from: &mut Source<'_>, push: ReportRow<'_>) -> Result<()> {
    for crate::store::JobRow {
        name,
        state,
        waits,
        overtaken,
        failure,
        finished,
        can_run: _,
    } in from.read.committed().jobs(from.held)?
    {
        push(
            vec![
                Value::Text(name),
                Value::Text(state),
                waits.map_or(Value::Null, Value::Text),
                whole(overtaken.into()),
                failure.map_or(Value::Null, Value::Text),
                whole(finished),
            ],
            None,
        )?;
    }
    Ok(())
}
/// One row for each declared sink, by name: whether its code is connected, where it is in the
/// saved events, and what it is owed. A function sink reads as not connected.
fn sinks(_: &Show, from: &mut Source<'_>, push: ReportRow<'_>) -> Result<()> {
    let view = from.read.committed();
    let mut held = from.quota.lease(0, "SHOW SINKS")?;
    let reported = ReportedJobs::read(view, from.status_mode, from.held)?;
    for (declared, _) in from.catalog.named_values() {
        let crate::sql::ast::NamedDeclaration::Sink(sink) = declared else {
            continue;
        };
        let position = view.sink_position(&sink.name, &mut held)?;
        let (mut attempts, mut blocked) = (None, None);
        view.pending_deliveries(&sink.name, &mut |id, pending| {
            if pending.state == crate::store::PendingState::Skipped {
                return Ok(true);
            }
            attempts.get_or_insert(pending.attempts);
            if pending.failed() {
                blocked = Some(id.event);
            }
            Ok(blocked.is_none())
        })?;
        let id = |id: crate::types::event::EventId| text(&id.to_string());
        // A function sink has no host connection; it reads false whenever a writer is known.
        let connected = from.connected.map(|connected| connected(sink));
        let state = run_state(
            position.is_some_and(|p| p.suspended),
            (connected.map(|connected| sink.can_run(connected)))
                .or_else(|| reported.can_run("sink", &sink.name)),
        );
        let row = vec![
            text(&sink.name),
            text(sink.sink_type.as_str()),
            connected.map_or(Value::Null, Value::Bool),
            position.map_or(Value::Null, |position| id(position.next())),
            whole(position.map_or(0, |position| position.waiting)),
            (position.and_then(|position| position.last_delivered_at_ms))
                .map_or(Value::Null, Value::Timestamp),
            whole(attempts.unwrap_or(0)),
            (position.and_then(|position| position.last_failure))
                .map_or(Value::Null, |failure| text(failure.as_str())),
            (position.and_then(|position| position.missed_before)).map_or(Value::Null, id),
            blocked.map_or(Value::Null, id),
            whole(position.map_or(0, |position| position.waiting_bytes)),
            sink.max_waiting_bytes.map_or(Value::Null, whole),
            sink.suspend_after_failures
                .map_or(Value::Null, |n| whole(u64::from(n.get()))),
            text(match sink.overflow_policy {
                SinkOverflowPolicy::DropOldest => "drop-oldest",
                SinkOverflowPolicy::RefuseWrites => "refuse-writes",
            }),
            whole(position.map_or(0, |position| position.missed_deliveries)),
            text(state.as_str()),
            whole(position.map_or(0, |p| p.failures_in_a_row.into())),
            whole(position.map_or(0, |p| p.skipped)),
            position
                .as_ref()
                .and_then(|p| p.reason())
                .map_or(Value::Null, text),
        ];
        push(row, None)?;
    }
    Ok(())
}

/// The UUID in the two metadata slots of the report's committed view.
fn store_id(_: &Show, from: &mut Source<'_>, push: ReportRow<'_>) -> Result<()> {
    push(vec![Value::Uuid(from.read.committed().store_id()?.0)], None)
}

/// A schedule's name and state, or a function's name and text, charged before copying either.
fn declarations(show: &Show, from: &mut Source<'_>, push: ReportRow<'_>) -> Result<()> {
    use crate::sql::ast::NamedDeclaration::{Function, Schedule};
    let reported = match show.report {
        Report::Schedules => {
            ReportedJobs::read(from.read.committed(), from.status_mode, from.held)?
        }
        _ => ReportedJobs::default(),
    };
    for (declared, _) in from.catalog.named_values() {
        let (name, detail) = match (show.report, declared) {
            (Report::Schedules, Schedule(s)) => {
                let Some(due) = from.catalog.schedules.get(&s.name) else {
                    continue;
                };
                let state = run_state(
                    due.suspended,
                    (from.status_mode.can_run(&s.kind))
                        .or_else(|| reported.can_run("schedule", &s.name)),
                );
                push(
                    vec![
                        text(&s.name),
                        text(state.as_str()),
                        whole(due.at_ms),
                        s.suspend_after_failures
                            .map_or(Value::Null, |n| whole(n.get().into())),
                        whole(due.failures_in_a_row.into()),
                        due.last_failure.map_or(Value::Null, text),
                    ],
                    None,
                )?;
                continue;
            }
            (Report::Functions, Function(f)) => (&f.name, f.text.as_str()),
            _ => continue,
        };
        let bytes = super::row_overhead(2) + (name.len() + detail.len()) as u64;
        let mut held = from.quota.lease(bytes, "query")?;
        push(vec![text(name), text(detail)], Some((&mut held, bytes)))?;
    }
    Ok(())
}

fn events(show: &Show, from: &mut Source<'_>, push: ReportRow<'_>) -> Result<()> {
    let (kept, evaluated) = (
        Kept::new(from.quota.peak_lease("expression evaluation")?),
        Cell::new(0),
    );
    let room = crate::store::Working::new(from.read.committed());
    let mut ctx = EvalContext::new(from.params, from.now, &kept);
    ctx.disk = Some(&room);
    let given = Given {
        allowed: from.allowed,
        params: from.params,
        catalog: from.catalog,
        read: from.read,
        reader: from.reader,
        quota: from.quota,
        ctx,
        evaluations: from.work.map_or(&evaluated, |work| &work.evaluations),
        examined: from.work.map(|work| (&work.examined, Some(work))),
        named: None,
        bound: None,
    };
    let mut scan = super::events::Scan::of(show).expect("SHOW EVENTS");
    let each = &mut |row, charge, held: &mut Lease| {
        push(row, Some((held, charge)))?;
        Ok(true)
    };
    scan.rows(
        show.filter.as_ref(),
        &given,
        &mut from.quota.lease(0, "SHOW EVENTS")?,
        each,
    )
}
fn indexes(_: &Show, from: &mut Source<'_>, push: ReportRow<'_>) -> Result<()> {
    let (read, held) = (from.read, &mut *from.held);
    for (table, column) in columns(from.catalog, None, from.allowed)? {
        let parts = vector::partitions(read, column, table.dimension(column).get(), 0, None, held)?;
        let row = index_row(table, column, &parts);
        let row = row.ok_or_else(|| read.damaged(Damage::VectorCount))?;
        push(row, None)?;
    }
    Ok(())
}
fn parts(show: &Show, from: &mut Source<'_>, push: ReportRow<'_>) -> Result<()> {
    let (read, held) = (from.read, &mut *from.held);
    let (mut skip, mut left) = (show.offset, show.limit);
    for (table, column) in columns(from.catalog, show.column.as_ref(), from.allowed)? {
        let dimension = table.dimension(column).get();
        let parts = vector::partitions(read, column, dimension, skip, left, held)?;
        let has = read.vector_number(VectorNumber::Partitions(column.id))?;
        skip = skip.saturating_sub(has.max(u64::from(column.partition_key.is_empty())));
        left = left.map(|left| left - parts.len() as u64);
        for part in &parts {
            push(partition_row(table, column, part), None)?;
        }
    }
    Ok(())
}
fn share(_: &Show, from: &mut Source<'_>, push: ReportRow<'_>) -> Result<()> {
    let Some(l) = from.limits else {
        return push(vec![Value::Null; 5], None);
    };
    use crate::types::Ceiling;
    let limit = crate::memory::reader_ceiling(l.memory);
    let share = l.cache_share;
    let cache = |share| crate::memory::reader_page_cache_bytes(limit, share);
    let percent = |bytes: u64| match limit {
        Ceiling::Bytes(b) => whole((u128::from(bytes) * 100 / u128::from(b.max(1))) as u64),
        Ceiling::Unlimited => Value::Null,
    };
    let row = vec![
        share.map_or(Value::Null, whole),
        percent(cache(None)),
        percent(cache(share)),
        whole(cache(share)),
        bytes(limit.bytes()),
    ];
    push(row, None)
}
fn runs(show: &Show, from: &mut Source<'_>, push: ReportRow<'_>) -> Result<()> {
    from.statements
        .map_or(Ok(()), |kept| kept.rows(show, &mut |row| push(row, None)))
}
fn content(_: &Show, from: &mut Source<'_>, push: ReportRow<'_>) -> Result<()> {
    // Every handle's statement and cursor page gives the check.
    let Some(verify) = from.verify else {
        return Ok(());
    };
    let view = from.read.committed();
    let report = verify(view, &Catalog::load(view, from.quota)?, from.quota)?;
    for t in &report.tables {
        let values = [
            t.rows,
            t.large_values,
            t.indexes,
            t.vectors,
            t.blocks,
            t.versions,
        ];
        push(
            [text(&t.table)]
                .into_iter()
                .chain(values.into_iter().chain([values.iter().sum()]).map(whole))
                .collect(),
            None,
        )?;
    }
    Ok(())
}

/// The VECTOR column after `FOR`, or every VECTOR column in the order of table name and
/// column.
fn columns<'a>(
    catalog: &'a Catalog,
    named: Option<&(String, String)>,
    allowed: Option<&BTreeSet<String>>,
) -> Result<Vec<(&'a Table, &'a VectorColumn)>> {
    if let Some((table, column)) = named {
        let table = catalog.require_table(table)?;
        let index = VectorIndexRef {
            table: table.name.clone(),
            column: column.clone(),
        };
        let column = table.vector(column);
        return Ok(vec![(
            table,
            column.ok_or(Error::UnknownVectorIndex { index })?,
        )]);
    }
    let mut found = Vec::new();
    for table in catalog
        .tables()
        .into_iter()
        .filter(|table| allowed.is_none_or(|names| names.contains(&table.name)))
    {
        let mut vectors: Vec<_> = table.vectors.iter().map(|column| (table, column)).collect();
        vectors.sort_by(|left, right| left.1.column.cmp(&right.1.column));
        found.extend(vectors);
    }
    Ok(found)
}

fn bytes(n: Option<u64>) -> Value {
    n.map_or_else(|| text("unlimited"), whole)
}

fn whole(number: u64) -> Value {
    Value::Int64(i64::try_from(number).unwrap_or(i64::MAX))
}

fn text(word: &str) -> Value {
    Value::Text(word.to_owned())
}

fn mode_name(mode: VectorSearchMode) -> &'static str {
    match mode {
        VectorSearchMode::Auto => "AUTO",
        VectorSearchMode::Exact => "EXACT",
        VectorSearchMode::Indexed => "INDEXED",
    }
}

fn state_name(state: State) -> &'static str {
    match state {
        State::Idle => "idle",
        State::Pending => "pending",
        State::Building => "building",
        State::Stalled | State::Full(_) => "stalled",
    }
}

/// What brings a partition, or a column, out of this state.
fn recovery(state: State) -> Recovery {
    match state {
        State::Idle | State::Pending | State::Building => Recovery::Nothing,
        State::Stalled => Recovery::RaiseMemoryLimit,
        State::Full(false) => Recovery::RaiseDiskLimit,
        State::Full(true) => Recovery::FreeDisk,
    }
}

/// The names of the PARTITION_KEY columns as a JSON array.
fn key_columns(column: &VectorColumn) -> String {
    json!(column.partition_key).to_string()
}

/// A partition's key tuple as a JSON object of the key columns, in declared order, and their
/// values.
fn key_object(column: &VectorColumn, tuple: &Key) -> String {
    let values = tuple.values().unwrap_or_default();
    let members = column
        .partition_key
        .iter()
        .zip(values)
        .map(|(name, value)| format!("{}:{}", json!(name), super::events::value_json(value)));
    format!("{{{}}}", members.collect::<Vec<_>>().join(","))
}

/// The row of `SHOW VECTOR_INDEXES` for one column, from all its partitions.
fn index_row(table: &Table, column: &VectorColumn, parts: &[Inspected]) -> Option<Vec<Value>> {
    let sum = |of: fn(&Inspected) -> u64| parts.iter().map(of).try_fold(0_u64, u64::checked_add);
    let count = |of: fn(&Inspected) -> bool| parts.iter().filter(|part| of(part)).count() as u64;
    let optional = |number: Option<u64>| number.map_or(Value::Null, whole);
    let percent = |number: Option<u8>| optional(number.map(u64::from));
    let (declared, change, tombstone) = match column.compaction {
        None => (Value::Null, None, None),
        Some(Compaction::None) => (text("NONE"), None, None),
        Some(Compaction::Percent { change, tombstone }) => (text("PERCENT"), change, tombstone),
    };
    let in_force = column.compaction();
    let state = parts.iter().map(|part| part.state).max();
    let state = state.unwrap_or(State::Idle);
    let (slot_bytes, index_bytes) = (sum(|part| part.slot_bytes)?, sum(|part| part.index_bytes)?);
    let (total, done) = (sum(|part| part.total)?, sum(|part| part.done)?);
    let unavailable = count(|part| !part.usable);
    Some(vec![
        text(&table.name),
        text(&column.column),
        whole(table.dimension(column).get() as u64),
        text(match column.quantization {
            Quantization::F32 => "F32",
            Quantization::Sq8 => "SQ8",
        }),
        whole(sum(|part| part.live)?),
        whole(slot_bytes.checked_add(index_bytes)?),
        text(&key_columns(column)),
        optional(column.limit().map(u64::from)),
        whole(count(|part| part.live > 0)),
        text(mode_name(column.mode())),
        optional(column.indexing_threshold),
        whole(column.index_at()),
        optional(column.probes.map(u64::from)),
        declared,
        percent(change),
        percent(tombstone),
        text(in_force.map_or("NONE", |_| "PERCENT")),
        percent(in_force.map(|(change, _)| change)),
        percent(in_force.map(|(_, tombstone)| tombstone)),
        whole(sum(|part| part.pending)?),
        whole(sum(|part| part.stale)?),
        whole(slot_bytes),
        whole(index_bytes),
        Value::Bool(unavailable == 0),
        text(state_name(state)),
        whole(total),
        whole(done),
        whole(total - done),
        whole(unavailable),
        whole(count(|part| part.state >= State::Stalled)),
        text("fan_out"),
        text(&recovery(state).to_string()),
    ])
}

/// The row of `SHOW VECTOR_PARTITIONS` for one partition of a column.
fn partition_row(table: &Table, column: &VectorColumn, part: &Inspected) -> Vec<Value> {
    // Why the IVF is due or being built: the slots rows have left behind, when they
    // alone are enough; else what has changed since.
    let reason = match part.state {
        _ if part.damage => "damaged",
        State::Idle => "none",
        State::Stalled => "memory_limit",
        State::Full(false) => "disk_limit",
        State::Full(true) => "disk_full",
        _ if part.groups == 0 => "unindexed",
        _ if part.left_behind => "tombstones",
        _ => "changes",
    };
    let ivf = |number: u32| match part.groups {
        0 => Value::Null,
        _ => whole(u64::from(number)),
    };
    vec![
        text(&table.name),
        text(&column.column),
        text(&key_object(column, &part.tuple)),
        whole(part.live),
        whole(part.pending),
        whole(part.stale),
        whole(part.slot_bytes),
        whole(part.index_bytes),
        Value::Bool(part.usable),
        text(if part.usable { "none" } else { "behind_writes" }),
        text(state_name(part.state)),
        text(reason),
        whole(part.total),
        whole(part.done),
        whole(part.total - part.done),
        ivf(part.groups),
        ivf(part.probes),
        text(&recovery(part.state).to_string()),
    ]
}

/// What a statement would do, as text of one `name: value` to a line, made ready as running
/// it makes it with `params` and no row read. For a similarity search: its table and column, the mode asked for and
/// the one in force, the column's `INDEXING_THRESHOLD`, how many partitions the filter selects, and
/// for each of them how it is searched; the path of the filter; then what refuses the search,
/// or `none`. A partition named through a `$name` with no value is not known: every partition
/// is then listed, and the line of their count says so. A narrowed handle is told no count.
/// For any other statement: the path each table is read by, and each count read from a kept
/// number.
pub(crate) fn explain(
    plan: &Plan,
    params: &HashMap<String, Value>,
    catalog: &Catalog,
    read: &dyn Read,
    reader: &Reader,
    quota: &Quota,
    (now, work, parsing): (i64, Option<&super::Work<'_>>, u64),
) -> Result<crate::Owned<String>> {
    let allowed = work.and_then(|work| work.limits.tables.as_ref());
    let given = (catalog, read, reader, quota);
    let (said, mut held) = check_and_explain(plan, params, given, (now, allowed, Some(parsing)))?;
    if said.is_empty() {
        return Err(Error::ExplainNotSupported);
    }
    let text = said.join("\n");
    drop(said);
    held.shrink(held.bytes().saturating_sub(text.capacity() as u64));
    Ok(crate::Owned::charged(text, held))
}

/// Checks a function's plan without running it. Refuses built-in names and
/// resolves statement references. RAISE is checked without raising its message.
/// Bind each reference with its declared type. Actual values are checked
/// when the trigger or sink runs the plan.
pub(crate) fn check_function(
    function: &Function,
    catalog: &Catalog,
    read: &dyn Read,
    quota: &Quota,
) -> Result<()> {
    let name = &function.declared.name;
    let built_in = crate::sql::AGGREGATES
        .iter()
        .chain(&["raise", "row_number"])
        .any(|a| a.eq_ignore_ascii_case(name));
    if built_in || super::expression::scalar(name).is_some() {
        return Err(Error::FunctionBuiltIn {
            name: excerpt(name),
        });
    }
    let mut held = quota.lease(0, "query")?;
    let mut params = HashMap::new();
    let mut has_text = false;
    if let RowRead::Columns { table, columns } = &function.reads {
        let firing = catalog.require_table(table)?;
        let entry = crate::memory::node::<(String, Value)>() + 1;
        held.grow(
            columns
                .iter()
                .map(|c| entry + (table.len() + c.len()) as u64)
                .sum(),
        )?;
        params.reserve(columns.len());
        for column in columns {
            let at = firing.column(column)?;
            // A vector search checks dimension, and LIMIT and OFFSET require a
            // nonnegative integer. No spelling of TEXT represents every possible
            // conversion, so leave the value absent until the row is available.
            let value = match firing.meta.columns[at].column_type {
                ColumnType::Integer => Value::Int64(0),
                ColumnType::Real => Value::Float64(0.0),
                ColumnType::Boolean => Value::Bool(false),
                ColumnType::Text => {
                    has_text = true;
                    held.grow(entry + column.len() as u64)?;
                    params.insert(crate::schema::param_name("", column), Value::Null);
                    Value::Null
                }
                ColumnType::Json => Value::Json(serde_json::Value::Null),
                ColumnType::Timestamp => Value::Timestamp(0),
                ColumnType::TxId => Value::TxId(Default::default()),
                ColumnType::Uuid => Value::Uuid(Default::default()),
                ColumnType::Vector(n) => {
                    held.grow((n * size_of::<f32>()) as u64)?;
                    Value::Vector(vec![0.0; n])
                }
            };
            params.insert(crate::schema::param_name(table, column), value);
        }
    }
    // SQL requires an identifier after $. In a private copy, $.column marks
    // unknown TEXT without making distinct columns equal. LIMIT and OFFSET
    // still use the original names, as does the plan kept for firing.
    let mut plan = std::borrow::Cow::Borrowed(&function.plan);
    if has_text {
        held.grow(crate::sql::planning(&function.declared.text))?;
        subquery::parameters(plan.to_mut(), &|name| {
            if let Some(dot) = name.find('.')
                && params.contains_key(&name[dot..])
            {
                name.drain(..dot);
            }
        });
    }
    let given = (catalog, read, &Reader::admin(), quota);
    check_and_explain(&plan, &params, given, (0, None, None)).map(drop)
}

/// Runs the checks EXPLAIN runs on `plan`, with `params` bound and no row read, and returns the
/// lines EXPLAIN prints for it, with the lease that holds their memory. With no `parsing`, the
/// size of an EXPLAIN's own text, it checks and plans no search.
fn check_and_explain(
    plan: &Plan,
    params: &HashMap<String, Value>,
    (catalog, read, reader, quota): (&Catalog, &dyn Read, &Reader, &Quota),
    (now, allowed, parsing): (i64, Option<&BTreeSet<String>>, Option<u64>),
) -> Result<(Vec<String>, Lease)> {
    let named = subquery::tables_read(plan, Some(catalog), None)?;
    let bytes: u64 = named
        .iter()
        .filter_map(|n| catalog.table(n))
        .map(|t| t.heap)
        .sum();
    let held = RefCell::new(quota.lease(3 * (parsing.unwrap_or(0) + bytes), "explanation")?);
    let said = RefCell::new(Vec::new());
    let kept = super::Kept::new(quota.peak_lease("expression evaluation")?);
    let mut ctx = EvalContext::new(params, now, &kept);
    (ctx.said, ctx.explained, ctx.held) = (Some(&said), parsing.map(|_| plan), Some(&held));
    let given = Given {
        allowed,
        params,
        catalog,
        read,
        reader,
        quota,
        ctx,
        evaluations: &Cell::default(),
        examined: None,
        named: None,
        bound: None,
    };
    let mut filter_lease = quota.lease(0, "query")?;
    let mut graph_columns = Vec::new();
    match plan {
        Plan::Select(select) => {
            drop(plan::select(
                select,
                &given,
                &mut graph_columns,
                &mut filter_lease,
            )?);
        }
        Plan::Insert(insert) => {
            let table = catalog.require_table(&insert.table)?;
            table.insert(insert)?;
            said.borrow_mut()
                .push(format!("Insert(table={})", table.name));
        }
        Plan::Delete(delete) => path(&given, &delete.table, delete.where_clause.as_ref(), &[])?,
        Plan::Update(update) => {
            let filter = update.where_clause.as_ref();
            path(&given, &update.table, filter, &update.assignments)?;
        }
        _ => {}
    }
    subquery::written(plan, &given, &mut filter_lease)?;
    Ok((said.take(), held.into_inner()))
}

/// Says the path the rows of the table `name` that pass `filter` are read by, with no index
/// over a column `set` assigns walked.
fn path(given: &Given, name: &str, filter: Option<&Expr>, set: &[(String, Expr)]) -> Result<()> {
    let table = given.catalog.require_table(name)?;
    let set = table.targets(set.iter().map(|(name, _)| name))?;
    let mut filter_lease = given.quota.lease(0, "query")?;
    let visible = Visible::new(table, given.catalog, given.reader, &mut filter_lease)?;
    let source = table::Source::new(table, filter, &given.ctx, given.read, visible);
    source.say(&[], &[], &set)
}

/// The explanation of a similarity search, as it is planned.
pub(super) fn searched(search: &Search) -> Result<String> {
    let (table, vector, select, given) = (search.table, search.vector, search.select, search.given);
    let further = usize::from(select.order_by.len() > 1);
    let k = search.most.saturating_add(further);
    let (mode, reader) = (&select.use_vector, given.reader);
    let (bound, filter) = search::bound(select, &given.ctx);
    let mode = mode.unwrap_or_else(|| vector.mode());
    let scope = Scope::new(table, search.qualifier, vector, given);
    // A narrowed handle is told nothing the state of the index decides: no partition is planned.
    let narrowed = !reader.is_admin();
    let mut lines = vec![
        format!("search: {}", table.vector_ref(vector)),
        format!("requested_mode: {}", mode_name(mode)),
        format!("effective_indexing_threshold: {}", vector.index_at()),
        format!("partition_key_columns: {}", key_columns(vector)),
    ];
    if let Some(n) = vector.probes {
        lines.push(format!("effective_probes: {n} (declared)"));
    }
    if let Some((most, equal)) = bound {
        let op = if equal { "<=" } else { "<" };
        lines.push(format!("distance_bound: {op} {most}"));
    }
    let (keys, on_rows) = scope.keys(filter.as_ref())?;
    let matching = |tuple: &Key| scope.matches(tuple);
    let every = scope.unbound.take().pop();
    // The list is let go with the text made from it; a reader with no partition plans none.
    let mut lease = given.quota.lease(0, "query")?;
    let planned = match &keys {
        Some(scope) if !narrowed => {
            let nearest = Nearest {
                count: None,
                table: table.id,
                vector: vector.id,
                column: vector,
                mode,
                scope,
                matching: Some(&matching),
                query: &[],
                k,
                ranked: false,
                bound: None,
                filtered: on_rows,
            };
            vector::plan(&nearest, given.read, &mut lease)?
        }
        _ => Vec::new(),
    };

    let names = vector.partition_key.iter().map(String::len).sum::<usize>();
    let fixed = 128 * vector.partition_key.len() + 6 * (64 + size_of::<String>());
    let bytes = planned
        .iter()
        .map(|p| 3 * (6 * (p.tuple.as_bytes().len() + names) + fixed) as u64)
        .sum();
    let held = given.ctx.held.expect("explanation lease");
    held.borrow_mut().grow(bytes)?;
    let allowed: u64 = planned.iter().map(|partition| partition.live).sum();
    // AUTO over fewer vectors than the column's size is EXACT, as the search settles it.
    let resolved = match mode {
        VectorSearchMode::Auto if allowed < vector.index_at() => VectorSearchMode::Exact,
        mode => mode,
    };
    // A narrowed handle is told no count of vectors or partitions.
    if !narrowed {
        lines.insert(2, format!("resolved_mode: {}", mode_name(resolved)));
        lines.insert(4, format!("aggregate_allowed_vectors: {allowed}"));
        lines.push(match &every {
            None => format!("partitions: {}", planned.len()),
            Some(name) => {
                let parameter = name.to_string();
                PlanLine::EveryPartition { parameter }.to_string()
            }
        });
    }
    let mut filter_lease = given.quota.lease(0, "query")?;
    let visible = Visible::new(table, given.catalog, reader, &mut filter_lease)?;
    let source = table::Source::new(table, filter.as_ref(), &given.ctx, given.read, visible);
    let source = source.named(search.qualifier);
    let rest = filter.as_ref().filter(|_| on_rows);
    let named = rest.is_some() && search::reads_named_keys(&source.choose(&[], &[])?, mode);
    let how = (mode, k, search.rank.is_some());
    let decided = search::decide(&source, (table, &scope.key, rest), &planned, how)?;
    let refused = search::refusal(mode, &planned, &decided, table.vector_ref(vector));
    for (partition, decided) in planned.iter().zip(&decided) {
        let route = match partition.route {
            Route::Exact => "exact",
            Route::Indexed => "indexed",
        };
        let ivf = |number: u32| match partition.groups {
            0 => "none".to_owned(),
            _ => number.to_string(),
        };
        let key = key_object(vector, &partition.tuple);
        lines.extend([
            format!("partition: {key}"),
            format!("  route: {route}"),
            format!("  lists: {}", ivf(partition.groups)),
            format!("  probes: {}", ivf(partition.probes)),
            format!("  live_rows: {}", partition.live),
            format!("  unindexed_rows: {}", partition.tail + partition.pending),
        ]);
        // A refusal made when planning has no walk and no cost to print.
        if rest.is_none() || refused.is_some() {
            continue;
        }
        let way = if named || decided.direct {
            "direct"
        } else {
            "walk"
        };
        lines.push(format!("  filter_route: {way}"));
        if decided.path.is_some() {
            let (m, crossing) = (decided.m, decided.crossing);
            let m = if m > crossing {
                format!("more than {crossing}")
            } else {
                m.to_string()
            };
            lines.push(format!("  direct_cost: {m}"));
            lines.push(format!("  walk_cost: {}", decided.walk));
        }
    }
    // The path the filter is read by, as its table source says it, when every name has a value.
    if filter.is_some() && every.is_none() {
        source.say(&[], &[], &[])?;
        let said = given.ctx.said.map(|said| said.take()).unwrap_or_default();
        let mut said = said.iter().map(|line| line.trim_start());
        let path = said.next().filter(|path| *path != "Scan");
        lines.push(format!("filter_path: {}", path.unwrap_or("none")));
        lines.extend(said.map(str::to_owned));
        // For a filter of one case that is not countable for a selected partition: the index
        // that would be, by the partition's columns, the columns the case gives values, then
        // one it gives a range.
        let (columns, cases) = (&table.meta.columns, &source.facts()?.cases);
        let case = cases.iter().flatten().filter(|_| cases.len() == 1);
        let (values, ranges): (Vec<_>, Vec<_>) = case
            .filter(|(at, _)| *at < columns.len() && !scope.key.contains(at))
            .partition(|(_, fact)| matches!(fact, filter::Fact::Among { .. }));
        let wanted = values.iter().chain(ranges.first()).map(|(at, _)| at);
        let wanted: Vec<usize> = scope.key.iter().chain(wanted).copied().collect();
        let named: Vec<&str> = wanted.iter().map(|at| &*columns[*at].name).collect();
        let uncountable = rest.is_some() && decided.iter().any(|d| d.path.is_none());
        if (uncountable || planned.is_empty() && path.is_none()) && !wanted.is_empty() {
            let missing = PlanLine::IndexMissing {
                index: render::name(&format!("{}_{}_idx", table.name, named.join("_"))),
                table: render::name(&table.name),
                columns: super::counts::names(table, wanted.into_iter()),
            };
            lines.push(missing.to_string());
        }
    }
    // A narrowed handle is told the refusal that what it may see decides, and no other.
    let owned = source.screen_owned(scope.context_leads());
    let index = table.vector_ref(vector);
    let unseen = search::check_reader_sees_partitions(mode, owned, index).err();
    if unseen.is_some() || !narrowed && keys.is_some() {
        match unseen.or(refused).map(|refused| refused.diagnostic()) {
            Some(told) => {
                lines.push(format!("refusal: {}", told.message));
                lines.extend(told.note.map(|note| format!("note: {note}")));
                lines.extend(told.help.iter().map(|help| format!("help: {help}")));
            }
            None => lines.push("refusal: none".into()),
        }
    }
    Ok(lines.join("\n"))
}
