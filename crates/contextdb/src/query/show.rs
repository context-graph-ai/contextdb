//! One dispatcher for declared settings and table-driven reports.

use crate::settings::{DiskLimit, MemoryLimit, UnindexedVectorLimit};
use crate::user_texts::{AvailabilityReason, Quantity, Recovery};
use std::collections::HashMap;

use serde_json::json;

use super::expression::{EvalContext, Kept};
use super::select::Given;
use super::{Gateway, QueryResult, Reports, row_bytes};
use crate::memory::{Lease, Quota};
use crate::schema::{Catalog, Compaction, Quantization, Table, VectorColumn};
use crate::sql::Plan;
use crate::sql::ast::{Report, Show};
use crate::store::{Key, Read, ReportedJobs, VectorNumber};
use crate::types::{
    ContentSize, Damage, Error, Result, SinkOverflowPolicy, Value, VectorIndexRef,
    VectorSearchMode, run_state,
};
use crate::vector::{self, Inspected, State};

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
    "unindexed_vectors",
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
    "unindexed_vectors",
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

pub(crate) const DISK_LIMIT_FIELDS: [&str; 4] = ["limit", "used", "available", "on_disk"];

/// The row `SHOW DISK_LIMIT` gives under the disk limit `limit`: what the data takes, what still
/// fits, and what the files take. What still fits are the empty pages of `data` and what the disk
/// has free, as far as the limit allows it. Where nobody can count the empty pages, neither is
/// known.
pub(crate) fn disk_row(limit: Option<u64>, measured: crate::store::DiskMeasurement) -> Vec<Value> {
    let value = |n| crate::settings::value(DiskLimit as usize, n);
    let (used, available) = match measured.empty_and_free {
        Some((empty, free)) => {
            let (used, fits) = (measured.file_bytes.saturating_sub(empty), empty + free);
            let available = limit.map_or(fits, |limit| limit.saturating_sub(used).min(fits));
            (value(used), value(available))
        }
        None => (Value::Null, Value::Null),
    };
    vec![
        limit.map_or(text("unlimited"), value),
        used,
        available,
        value(measured.file_bytes),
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
    gateway: Gateway<'a>,
    reports: &'a Reports<'a>,
    params: &'a HashMap<String, Value>,
    now: i64,
    read: &'a dyn Read,
    quota: &'a Quota,
    held: &'a mut Lease,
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
    gateway: Gateway<'_>,
    read: &dyn Read,
    // Whether its rows are results counted here: the pages of a cursor count their own.
    (reports, counted): (&Reports<'_>, bool),
    (quota, parsing): (&Quota, u64),
    (params, now): (&HashMap<String, Value>, i64),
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
        let bytes = row_bytes(&row);
        if !setting && !funded {
            assembled.grow(bytes)?;
        }
        if counted {
            gateway.count_result_row(bytes)?;
        }
        if !setting {
            assembled.reserve(&mut rows)?;
        }
        rows.push(row);
        Ok(())
    };
    let fields = match plan {
        Plan::ShowSetting(selected) => {
            let current = reports.settings.map(|settings| settings()).transpose()?;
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
                        let empty = reports.empty_bytes.map_or(Ok(None), |count| count())?;
                        let free = |empty| Ok((empty, committed.free_bytes()?));
                        disk_row(
                            disk.bytes(),
                            crate::store::DiskMeasurement {
                                file_bytes: committed.folder_bytes()?,
                                empty_and_free: empty.map(free).transpose()?,
                            },
                        )
                    };
                    push(row, None)?;
                    // The memory limit has the first three.
                    &DISK_LIMIT_FIELDS[..if memory { 3 } else { 4 }]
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
                gateway,
                reports,
                params,
                now,
                read,
                quota,
                held,
            };
            let (fields, fill) = report_fill(show.report);
            fill(show, from, &mut push)?;
            fields
        }
        _ => return Ok(None),
    };
    let fields = fields.iter().map(|name| (*name).to_owned()).collect();
    let mut result = QueryResult::answer(fields, rows, assembled);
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
/// saved events, and what waits for it. A function sink reads as not connected.
fn sinks(_: &Show, from: &mut Source<'_>, push: ReportRow<'_>) -> Result<()> {
    let view = from.read.committed();
    let mut held = from.quota.lease(0, "SHOW SINKS")?;
    let reported = ReportedJobs::read(view, from.reports.status_mode, from.held)?;
    for (declared, _) in from.gateway.policy().named_values() {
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
        let connected = (from.reports.connected).map(|connected| connected(sink));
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
            ReportedJobs::read(from.read.committed(), from.reports.status_mode, from.held)?
        }
        _ => ReportedJobs::default(),
    };
    for (declared, _) in from.gateway.policy().named_values() {
        let (name, detail) = match (show.report, declared) {
            (Report::Schedules, Schedule(s)) => {
                let Some(due) = from.gateway.policy().schedules.get(&s.name) else {
                    continue;
                };
                let state = run_state(
                    due.suspended,
                    (from.reports.status_mode.can_run(&s.kind))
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
    let kept = Kept::new(from.quota.peak_lease("expression evaluation")?);
    let room = crate::store::StatementSpill::new(from.read.committed());
    let mut ctx = EvalContext::new(from.params, from.now, &kept, from.gateway.breaker());
    ctx.disk = Some(&room);
    let given = Given {
        params: from.params,
        gateway: from.gateway,
        read: from.read,
        quota: from.quota,
        ctx,
        named: None,
        bound: None,
    };
    let mut scan = super::show_events::Scan::of(show).expect("SHOW EVENTS");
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
    for (table, column) in columns(from.gateway, None)? {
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
    for (table, column) in columns(from.gateway, show.column.as_ref())? {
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
    let Some(l) = from.reports.limits else {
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
    from.reports.statements.map_or(Ok(()), |kept| {
        kept.rows(show, from.held, &mut |row| push(row, None))
    })
}
fn content(_: &Show, from: &mut Source<'_>, push: ReportRow<'_>) -> Result<()> {
    let view = from.read.committed();
    let report = (from.reports.verify)(view, &Catalog::load(view, from.quota)?, from.quota)?;
    let allowed = from.gateway.tables();
    let listed = |t: &&ContentSize| allowed.is_none_or(|names| names.contains(&t.table));
    for t in report.tables.iter().filter(listed) {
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
    gateway: Gateway<'a>,
    named: Option<&(String, String)>,
) -> Result<Vec<(&'a Table, &'a VectorColumn)>> {
    let (catalog, allowed) = (gateway.policy(), gateway.tables());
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

pub(super) fn mode_name(mode: VectorSearchMode) -> &'static str {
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
        State::MemoryLimit | State::DiskLimit | State::DiskFull => "stalled",
    }
}

/// What brings a partition, or a column, out of this state.
fn recovery(state: State) -> Recovery {
    match state {
        State::Idle | State::Pending | State::Building => Recovery::Nothing,
        State::MemoryLimit => Recovery::RaiseMemoryLimit,
        State::DiskLimit => Recovery::RaiseDiskLimit,
        State::DiskFull => Recovery::FreeDisk,
    }
}

/// The names of the PARTITION_KEY columns as a JSON array.
pub(super) fn key_columns(column: &VectorColumn) -> String {
    json!(column.partition_key).to_string()
}

/// A partition's key tuple as a JSON object of the key columns, in declared order, and their
/// values.
pub(super) fn key_object(column: &VectorColumn, tuple: &Key) -> String {
    let values = tuple.values().unwrap_or_default();
    let members = column
        .partition_key
        .iter()
        .zip(values)
        .map(|(name, value)| format!("{}:{}", json!(name), super::show_events::value_json(value)));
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
    let in_force = column.effective_compaction();
    let state = parts.iter().map(|part| part.state).max();
    let state = state.unwrap_or(State::Idle);
    let (slot_bytes, index_bytes) = (sum(|part| part.slot_bytes)?, sum(|part| part.index_bytes)?);
    let (total, done) = (sum(|part| part.total)?, sum(|part| part.done)?);
    let unavailable = count(|part| part.availability_reason.is_some());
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
        optional(column.effective_max_partitions().map(u64::from)),
        whole(count(|part| part.live > 0)),
        text(mode_name(column.effective_search_mode())),
        optional(column.indexing_threshold),
        whole(column.effective_indexing_threshold()),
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
        // The three that a report calls stalled.
        whole(count(|part| part.state >= State::MemoryLimit)),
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
        State::MemoryLimit => "memory_limit",
        State::DiskLimit => "disk_limit",
        State::DiskFull => "disk_full",
        _ if part.groups == 0 => "not_built",
        _ if part.enough_tombstones => "tombstones",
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
        Value::Bool(part.availability_reason.is_none()),
        text(match part.availability_reason {
            None => "none",
            Some(AvailabilityReason::NotBuilt) => "not_built",
            Some(AvailabilityReason::BehindWrites) => "behind_writes",
            Some(AvailabilityReason::Damaged) => "damaged",
        }),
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
