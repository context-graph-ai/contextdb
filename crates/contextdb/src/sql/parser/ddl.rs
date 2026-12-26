//! The declarations: CREATE TABLE with every clause of a column and of a table, CREATE INDEX,
//! and the declarations kept under a name: triggers, event types, sinks, routes, schedules and
//! functions.

use std::num::NonZeroU32;

use super::{
    Pair, Rule, child, direction, expr, first_ident, has, ident, idents, number, refuse,
    search_mode, signed, string, two_idents, unexpected,
};
use crate::sql::ast::*;
use crate::types::{CatchUpRange, Error, MissedTickPolicy, Result, RowOperation};

/// A clause written twice is refused.
fn once(written: bool, clause: &str) -> Result<()> {
    match written {
        true => Err(refuse(format!("duplicate {clause} clause"))),
        false => Ok(()),
    }
}

/// A list that names a column twice is refused.
fn distinct(what: &str, columns: &[String]) -> Result<()> {
    let twice = (columns.iter().enumerate())
        .find_map(|(at, column)| columns[..at].contains(column).then_some(column));
    match twice {
        Some(twice) => Err(refuse(format!("{what} names '{twice}' twice"))),
        None => Ok(()),
    }
}

/// The first part of what the grammar read as `pair`.
fn first(pair: Pair<'_>) -> Pair<'_> {
    pair.into_inner()
        .next()
        .expect("the grammar reads a part here")
}

/// The first word of a clause, in capitals.
fn keyword(pair: &Pair<'_>) -> String {
    let letters = pair.as_str().chars().take_while(char::is_ascii_alphabetic);
    letters.map(|letter| letter.to_ascii_uppercase()).collect()
}

/// Every quoted text directly inside `pair`, in order.
fn strings(pair: Pair<'_>) -> Vec<String> {
    let texts = pair
        .into_inner()
        .filter(|part| part.as_rule() == Rule::string);
    texts.map(|text| string(&text)).collect()
}

/// Every state and edge type directly inside `pair`, in order.
fn values(pair: Pair<'_>) -> Vec<String> {
    let values = pair
        .into_inner()
        .filter(|part| part.as_rule() == Rule::as_written);
    values.map(|value| ident(&value)).collect()
}

fn indexed_column(pair: Pair<'_>) -> (String, SortDirection) {
    let mut parts = pair.into_inner();
    let name = ident(&parts.next().expect("a column"));
    (name, direction(parts.next()))
}

/// The rule of an `ON STATE` and of a `PROPAGATE ON EDGE`: the last two values written are the
/// state that starts it and the state it sets.
fn propagation(pair: Pair<'_>) -> Result<Propagation> {
    let mut states = values(pair.clone());
    let set = states.pop().expect("a state to set");
    let on_state = states.pop().expect("a state to start from");
    Ok(Propagation {
        on_state,
        set,
        max_depth: child(pair.clone(), Rule::max_depth)
            .map(|depth| number(&first(depth), "MAX DEPTH"))
            .transpose()?,
        abort_on_failure: has(&pair, Rule::abort_on_failure),
    })
}

fn kept_counts(pair: Pair<'_>) -> Result<KeptCounts> {
    let mut lists = Vec::new();
    for part in pair.into_inner() {
        if part.as_rule() == Rule::count_word {
            return match keyword(&part).as_str() {
                "ALL" => Ok(KeptCounts::AllPrefixes),
                "NONE" => Ok(KeptCounts::None),
                _ => Err(refuse(
                    "MAINTAIN COUNT DEFAULT takes a declared list away, and a new table has none",
                )),
            };
        }
        // A list or a column written twice is read as written; the table's check refuses it.
        lists.push(part.into_inner().map(indexed_column).collect());
    }
    Ok(KeptCounts::Lists(lists))
}

pub(super) fn create_table(pair: Pair<'_>) -> Result<CreateTable> {
    let mut table = CreateTable {
        name: first_ident(pair.clone()),
        columns: Vec::new(),
        unique_constraints: Vec::new(),
        primary_key: Vec::new(),
        foreign_keys: Vec::new(),
        if_not_exists: has(&pair, Rule::if_not_exists),
        options: TableOptions::default(),
    };
    for part in pair.into_inner() {
        match part.as_rule() {
            Rule::column_def => table.columns.push(column_def(part)?),
            Rule::unique_table_constraint => {
                let columns = idents(part);
                distinct("UNIQUE", &columns)?;
                table.unique_constraints.push(columns);
            }
            Rule::primary_key_columns => {
                once(!table.primary_key.is_empty(), "PRIMARY KEY")?;
                table.primary_key = idents(first(part));
                distinct("PRIMARY KEY", &table.primary_key)?;
            }
            Rule::foreign_key => {
                let follows_parent_purge = has(&part, Rule::follows_parent_purge);
                let parent = first_ident(part.clone());
                let mut lists = part
                    .into_inner()
                    .filter(|list| list.as_rule() == Rule::columns);
                let [own, columns] = [(); 2].map(|()| idents(lists.next().expect("a list")));
                distinct("FOREIGN KEY", &own)?;
                if own.len() != columns.len() {
                    return Err(refuse(format!(
                        "FOREIGN KEY names {} columns and REFERENCES {}",
                        own.len(),
                        columns.len()
                    )));
                }
                let reference = Reference {
                    follows_parent_purge,
                    table: parent,
                    columns,
                    on_state: None,
                };
                table.foreign_keys.push((own, reference));
            }
            // IF NOT EXISTS and the table's name are read above; the rest is an option.
            _ => table_option(part, &mut table.options)?,
        }
    }
    let unique = table.unique_constraints.iter();
    let foreign = table.foreign_keys.iter();
    let lists = (unique.map(|columns| ("UNIQUE", columns)))
        .chain([("PRIMARY KEY", &table.primary_key)])
        .chain(foreign.map(|(own, _)| ("FOREIGN KEY", own)));
    for (what, columns) in lists {
        let declared = |name: &&String| table.columns.iter().any(|column| column.name == **name);
        if let Some(unknown) = columns.iter().find(|name| !declared(name)) {
            return Err(refuse(format!(
                "{what} constraint references unknown column '{unknown}'"
            )));
        }
    }
    Ok(table)
}

/// Reads one option of a table into `options`, refusing one written twice.
pub(super) fn table_option(part: Pair<'_>, options: &mut TableOptions) -> Result<()> {
    match part.as_rule() {
        Rule::immutable => {
            once(options.immutable, "IMMUTABLE")?;
            options.immutable = true;
        }
        Rule::state_machine => {
            once(options.state_machine.is_some(), "STATE MACHINE")?;
            let transitions = part.clone().into_inner().skip(1).map(|transition| {
                let mut states = values(transition);
                (states.remove(0), states)
            });
            options.state_machine = Some(StateMachine {
                transitions: transitions.collect(),
                column: first_ident(part),
            });
        }
        Rule::dag => {
            once(!options.dag.is_empty(), "DAG")?;
            options.dag = strings(part);
        }
        Rule::propagate_edge => options.propagate_edges.push(EdgePropagation {
            edge_type: values(part.clone()).swap_remove(0),
            direction: keyword(&child(part.clone(), Rule::edge_direction).expect("a direction")),
            rule: propagation(part)?,
        }),
        Rule::exclude_vector => options.exclude_vector_states.extend(values(part)),
        Rule::retain => {
            once(options.retain.is_some(), "RETAIN")?;
            let mut parts = part.into_inner();
            let count = number(&parts.next().expect("a count"), "RETAIN")?;
            let unit = keyword(&parts.next().expect("a unit"));
            let unit = match unit.trim_end_matches('S') {
                "SECOND" => RetainUnit::Seconds,
                "MINUTE" => RetainUnit::Minutes,
                "HOUR" => RetainUnit::Hours,
                _ => RetainUnit::Days,
            };
            let sync_safe = parts.next();
            if let Some(direction) = sync_safe.clone().and_then(|safe| safe.into_inner().next()) {
                let clause = match keyword(&direction).as_str() {
                    "PUSH" => "SYNC PUSH ONLY",
                    _ => "SYNC TWO WAY",
                };
                return Err(refuse(format!(
                    "RETAIN names no direction: write {clause} as a clause of its own"
                )));
            }
            options.retain = Some(Retain {
                count,
                unit,
                sync_safe: sync_safe.is_some(),
            });
        }
        Rule::history => {
            once(options.history.is_some(), "HISTORY")?;
            options.history = Some(match keyword(&first(part)).as_str() {
                "ALL" => History::All,
                _ => History::CurrentOnly,
            });
        }
        Rule::sync => {
            once(options.sync.is_some(), "SYNC")?;
            options.sync = Some(match keyword(&first(part)).as_str() {
                "OFF" => SyncDirection::Off,
                "PUSH" => SyncDirection::PushOnly,
                "PULL" => SyncDirection::PullOnly,
                _ => SyncDirection::TwoWay,
            });
        }
        Rule::sync_conflict => {
            once(options.conflict.is_some(), "SYNC CONFLICT")?;
            options.conflict = Some(match keyword(&first(part)).as_str() {
                "FIRST" => ConflictPolicy::KeepFirst,
                _ => ConflictPolicy::KeepLatest,
            });
        }
        Rule::maintain_count => {
            once(options.kept_counts.is_some(), "MAINTAIN COUNT")?;
            options.kept_counts = Some(kept_counts(part)?);
        }
        Rule::delivery_manifest => {
            once(!options.delivery_manifest.is_empty(), "DELIVERY MANIFEST")?;
            options.delivery_manifest = idents(part);
        }
        Rule::edge_discard => {
            once(options.edge_discard.is_some(), "EDGE DISCARD")?;
            options.edge_discard = Some(match keyword(&first(part)).as_str() {
                "NEVER" => EdgeDiscard::Never,
                "AFTER" => EdgeDiscard::AfterOutcome,
                _ => EdgeDiscard::Always,
            });
        }
        _ => {}
    }
    Ok(())
}

/// `COMPACTION NONE` or `COMPACTION (...)`, which is NONE when it has no member.
pub(super) fn compaction(clause: Pair<'_>) -> CompactionClause {
    let member = |rule| child(clause.clone(), rule).and_then(signed);
    let [change, tombstone] = [Rule::change_percent, Rule::tombstone_percent].map(member);
    match (change, tombstone) {
        (None, None) => CompactionClause::None,
        (change, tombstone) => CompactionClause::Percent { change, tombstone },
    }
}

pub(super) fn column_def(pair: Pair<'_>) -> Result<ColumnDef> {
    let mut parts = pair.into_inner();
    let name = ident(&parts.next().expect("a column name"));
    let type_pair = parts.next().expect("a column type");
    let type_name = type_pair.as_str().to_ascii_uppercase();
    let mut vector = VectorClauses::default();
    let data_type = match (type_pair.into_inner().next(), type_name.as_str()) {
        (Some(declared), _) => {
            let mut parts = declared.into_inner();
            let dimension = parts.next().expect("a dimension");
            for clause in parts {
                match clause.as_rule() {
                    Rule::quantization => {
                        let text = clause.into_inner().next().expect("a quoted text");
                        vector.quantization = Some(string(&text));
                    }
                    Rule::partition_key => vector.partition_key = idents(clause),
                    Rule::max_partitions => vector.max_partitions = signed(clause),
                    Rule::search_mode => vector.search_mode = Some(search_mode(&clause)),
                    Rule::indexing_threshold => vector.indexing_threshold = signed(clause),
                    Rule::probes => vector.probes = signed(clause),
                    // The one clause left: COMPACTION.
                    _ => vector.compaction = Some(compaction(clause)),
                }
            }
            DataType::Vector(number::<u32>(&dimension, "the VECTOR dimension")? as usize)
        }
        (None, "UUID") => DataType::Uuid,
        (None, "TEXT") => DataType::Text,
        (None, "INTEGER" | "INT") => DataType::Integer,
        (None, "REAL" | "FLOAT") => DataType::Real,
        (None, "BOOLEAN" | "BOOL") => DataType::Boolean,
        (None, "TIMESTAMP") => DataType::Timestamp,
        (None, "TXID") => DataType::TxId,
        (None, _) => DataType::Json,
    };
    let mut column = ColumnDef {
        name,
        data_type,
        nullable: true,
        primary_key: false,
        unique: false,
        default: None,
        vector,
        references: None,
        immutable: false,
        not_in_events: false,
        context_id: false,
        scope_labels: None,
        acl: None,
        rank_policy: None,
        expires: false,
    };
    for constraint in parts {
        match constraint.as_rule() {
            Rule::expires => {
                once(column.expires, "EXPIRES")?;
                column.expires = true;
            }
            Rule::not_in_events => {
                once(column.not_in_events, "NOT IN EVENTS")?;
                column.not_in_events = true;
            }
            Rule::not_null => {
                once(!column.nullable, "NOT NULL")?;
                column.nullable = false;
            }
            Rule::nullable_marker => {}
            Rule::primary_key => {
                once(column.primary_key, "PRIMARY KEY")?;
                column.primary_key = true;
            }
            Rule::unique => {
                once(column.unique, "UNIQUE")?;
                column.unique = true;
            }
            Rule::references => {
                once(column.references.is_some(), "REFERENCES")?;
                let [table, parent] = two_idents(constraint.clone());
                column.references = Some(Reference {
                    follows_parent_purge: has(&constraint, Rule::follows_parent_purge),
                    table,
                    columns: vec![parent],
                    on_state: child(constraint, Rule::propagation)
                        .map(propagation)
                        .transpose()?,
                });
            }
            Rule::immutable => {
                once(column.immutable, "IMMUTABLE")?;
                column.immutable = true;
            }
            Rule::context_id => {
                once(column.context_id, "CONTEXT_ID")?;
                column.context_id = true;
            }
            Rule::scope_labels => {
                once(column.scope_labels.is_some(), "SCOPE_LABEL")?;
                let mut lists = constraint.into_inner().map(strings);
                column.scope_labels = Some(ScopeLabels {
                    read: lists.next().expect("a list of labels"),
                    write: lists.next(),
                });
            }
            Rule::acl => {
                once(column.acl.is_some(), "ACL")?;
                let [table, granted] = two_idents(constraint);
                column.acl = Some((table, granted));
            }
            Rule::rank_policy => {
                once(column.rank_policy.is_some(), "RANK_POLICY")?;
                let mut names = idents(constraint.clone()).into_iter();
                let mut name = || names.next().expect("the grammar reads three names here");
                column.rank_policy = Some(RankPolicy {
                    table: name(),
                    column: name(),
                    sort_key: name(),
                    formula: strings(constraint).swap_remove(0),
                });
            }
            // The one constraint left: DEFAULT.
            _ => {
                once(column.default.is_some(), "DEFAULT")?;
                column.default = Some(expr::expr(first(constraint))?);
            }
        }
    }
    Ok(column)
}

pub(super) fn create_index(pair: Pair<'_>) -> CreateIndex {
    let [name, table] = two_idents(pair.clone());
    let mut index = CreateIndex {
        name,
        table,
        columns: Vec::new(),
        json_path: Vec::new(),
    };
    for part in pair.into_inner() {
        match part.as_rule() {
            Rule::indexed_column => index.columns.push(indexed_column(part)),
            Rule::json_path => {
                index.json_path = strings(part.clone());
                index.columns.push((first_ident(part), SortDirection::Asc));
            }
            // The index's name and its table's, read above.
            _ => {}
        }
    }
    index
}

/// The row operation one `INSERT`, `UPDATE` or `DELETE` word names.
fn event_word(word: &Pair<'_>) -> RowOperation {
    match word.as_str().to_ascii_uppercase().as_str() {
        "INSERT" => RowOperation::Insert,
        "UPDATE" => RowOperation::Update,
        _ => RowOperation::Delete,
    }
}

/// `CREATE TRIGGER`, in either form. The form that runs a function names one change after
/// `AFTER`: a trigger for two is declared as two triggers.
fn trigger(pair: Pair<'_>) -> Result<crate::types::TriggerDecl> {
    use crate::types::{TriggerDecl, TriggerType};
    let [name, table, function @ ..] = &idents(pair.clone())[..] else {
        unreachable!("a trigger's name and its table")
    };
    let Some(after) = child(pair.clone(), Rule::after_events) else {
        let word = child(pair.clone(), Rule::event_trigger).expect("the change it fires on");
        return Ok(TriggerDecl {
            name: name.clone(),
            table: table.clone(),
            operation: event_word(&word),
            including_sync: has(&pair, Rule::including_sync_clause),
            trigger_type: TriggerType::Callback,
        });
    };
    let [word] = &after.into_inner().collect::<Vec<_>>()[..] else {
        return Err(Error::PlanError(
            "AFTER takes one change per trigger".into(),
        ));
    };
    let [function] = function else {
        unreachable!("the function a trigger runs")
    };
    Ok(TriggerDecl {
        name: name.clone(),
        table: table.clone(),
        operation: event_word(word),
        including_sync: false,
        trigger_type: TriggerType::Function {
            name: function.clone(),
        },
    })
}

/// `EVERY <n> SECONDS` or `EVERY '<n> <unit>'`: a positive interval in milliseconds. A schedule
/// with no callback saves ticks in whole seconds only.
fn schedule_interval(pair: &Pair<'_>, saves_ticks: bool) -> Result<u64> {
    use crate::settings::interval_ms;
    let (every_ms, text) = match child(pair.clone(), Rule::schedule_seconds) {
        Some(seconds) => {
            let text = seconds.as_str().to_owned();
            (
                interval_ms(&format!("{} seconds", first(seconds).as_str())),
                text,
            )
        }
        None => {
            let text = string(&child(pair.clone(), Rule::string).expect("the interval"));
            (interval_ms(&text), text)
        }
    };
    let text = crate::types::excerpt(&text);
    match every_ms.filter(|ms| *ms > 0) {
        Some(ms) if saves_ticks && ms % 1000 != 0 => Err(Error::PlanError(format!(
            "a schedule without a callback runs in whole seconds: {text}"
        ))),
        Some(ms) => Ok(ms),
        None => Err(Error::PlanError(format!(
            "invalid schedule interval: {text}"
        ))),
    }
}

/// `MISSED_TICK_POLICY '<policy>' [<range>]`: what a schedule does with runs it missed. Only
/// `'catch-up'` takes a range, and it has to have one.
fn missed_tick_policy(clause: Pair<'_>) -> Result<MissedTickPolicy> {
    const CATCH_UP: &str = "'catch-up' ALL or 'catch-up' LAST n or 'catch-up' WITHIN n SECONDS \
                            or 'catch-up' LAST n WITHIN n SECONDS";
    let policy = string(&first(clause.clone())).trim().to_ascii_lowercase();
    let refused = |forms: &str| invalid_value("MISSED_TICK_POLICY", &policy, forms);
    match (policy.as_str(), child(clause, Rule::catch_up_range)) {
        ("skip", None) => Ok(MissedTickPolicy::Skip),
        ("catch-up", Some(range)) => Ok(MissedTickPolicy::CatchUp(catch_up_range(&range)?)),
        ("catch-up", None) => Err(refused(CATCH_UP)),
        ("fail-and-audit", None) => Ok(MissedTickPolicy::FailAndAudit),
        ("skip" | "fail-and-audit", Some(range)) => Err(unexpected(
            range.line_col(),
            range.as_str().split_whitespace().next().unwrap_or_default(),
        )),
        _ => Err(refused(&format!(
            "'skip' or {CATCH_UP} or 'fail-and-audit'"
        ))),
    }
}

/// `ALL`, `LAST <n>`, `WITHIN <n> SECONDS`, or the last two together.
fn catch_up_range(range: &Pair<'_>) -> Result<CatchUpRange> {
    let above_zero = |rule, word| {
        child(range.clone(), rule)
            .map(|clause| {
                let given = first(clause);
                given.as_str().parse::<NonZeroU32>().map_err(|_| {
                    let numbers = format!("a whole number from 1 to {}", u32::MAX);
                    invalid_value(word, given.as_str(), &numbers)
                })
            })
            .transpose()
    };
    let runs = above_zero(Rule::catch_up_last, "LAST")?;
    let seconds = above_zero(Rule::catch_up_within, "WITHIN")?;
    Ok(match (runs, seconds) {
        (None, None) => CatchUpRange::All,
        (Some(runs), None) => CatchUpRange::Last { runs },
        (None, Some(seconds)) => CatchUpRange::Within { seconds },
        (Some(runs), Some(seconds)) => CatchUpRange::LastWithin { runs, seconds },
    })
}

/// The refusal of a value that `of` does not take, with the ones it does.
fn invalid_value(of: &str, given: &str, takes: &str) -> Error {
    let given = crate::types::excerpt(given);
    Error::PlanError(format!("invalid value for {of}: '{given}'; give {takes}"))
}

/// Reads the sink's action and policies. Each policy can be declared once.
fn sink(pair: Pair<'_>, name: String) -> Result<crate::types::SinkDecl> {
    use crate::types::{SinkDecl, SinkOverflowPolicy, SinkType};
    let mut sink_type = SinkType::Callback;
    let (mut max_waiting_bytes, mut overflow_policy, mut suspend_after_failures) =
        (None, None, None);
    for clause in pair.into_inner() {
        match clause.as_rule() {
            Rule::sink_function => {
                sink_type = SinkType::Function {
                    name: first_ident(clause),
                };
            }
            Rule::max_waiting_bytes => {
                once(max_waiting_bytes.is_some(), "MAX_WAITING_BYTES")?;
                let bytes = crate::settings::parse_size(first(clause).as_str())
                    .map_err(|_| refuse("MAX_WAITING_BYTES is not a size in bytes, K, M or G"))?;
                max_waiting_bytes = Some(bytes as u64);
            }
            Rule::overflow_policy => {
                once(overflow_policy.is_some(), "OVERFLOW_POLICY")?;
                overflow_policy =
                    Some(match string(&first(clause)).to_ascii_lowercase().as_str() {
                        "drop-oldest" => SinkOverflowPolicy::DropOldest,
                        "refuse-writes" => SinkOverflowPolicy::RefuseWrites,
                        _ => {
                            return Err(refuse(
                                "OVERFLOW_POLICY takes 'drop-oldest' or 'refuse-writes'",
                            ));
                        }
                    });
            }
            Rule::suspend_after_failures => {
                once(suspend_after_failures.is_some(), "SUSPEND_AFTER_FAILURES")?;
                suspend_after_failures = Some(number(&first(clause), "SUSPEND_AFTER_FAILURES")?);
            }
            _ => {}
        }
    }
    Ok(SinkDecl {
        name,
        sink_type,
        max_waiting_bytes,
        overflow_policy: overflow_policy.unwrap_or_default(),
        suspend_after_failures,
    })
}

/// The named declarations, and their DROP, use the same decoded identifiers and strings as
/// tables.
pub(super) fn named_declaration(pair: Pair<'_>) -> Result<Statement> {
    use crate::types::*;
    use NamedDeclaration::*;
    let mut names = idents(pair.clone()).into_iter();
    let name = names.next().expect("a declaration name");
    let declaration = match pair.as_rule() {
        // `CREATE [OR REPLACE] FUNCTION name [()] AS '<statement>'`. The catalog reads its text.
        Rule::create_function_stmt => {
            if child(pair.clone(), Rule::function_arguments)
                .is_some_and(|arguments| has(&arguments, Rule::function_argument_text))
            {
                return Err(Error::PlanError(
                    "a function with arguments is not supported in this version of the library"
                        .into(),
                ));
            }
            Function(FunctionDecl {
                name,
                text: string(&child(pair.clone(), Rule::string).expect("the function's text")),
            })
        }
        Rule::create_trigger_stmt => Trigger(trigger(pair.clone())?),
        Rule::create_event_type_stmt => EventType(EventTypeDecl {
            name,
            source: match child(pair.clone(), Rule::schedule_source) {
                Some(p) if has(&p, Rule::missed) => EventSource::ScheduleMissed {
                    schedule: first_ident(p),
                },
                Some(p) if has(&p, Rule::suspended) => {
                    if p.as_str()[..4].eq_ignore_ascii_case("sink") {
                        EventSource::SinkSuspended {
                            sink: first_ident(p),
                        }
                    } else {
                        EventSource::ScheduleSuspended {
                            schedule: first_ident(p),
                        }
                    }
                }
                Some(schedule) => EventSource::Schedule {
                    schedule: first_ident(schedule),
                },
                None => {
                    let table = names.next().expect("a table");
                    match child(pair.clone(), Rule::event_trigger) {
                        Some(operation) => EventSource::Row {
                            table,
                            operation: event_word(&operation),
                        },
                        None => EventSource::Purge { table },
                    }
                }
            },
            include_columns: child(pair.clone(), Rule::columns).map_or_else(Vec::new, idents),
        }),
        Rule::create_sink_stmt => Sink(sink(pair.clone(), name)?),
        Rule::create_route_stmt => Route(RouteDecl {
            name,
            event_type: names.next().expect("an event type"),
            sink: names.next().expect("a sink"),
            where_in: child(pair.clone(), Rule::route_where_clause).map(|p| RouteWhereIn {
                column: first_ident(p.clone()),
                values: strings(child(p, Rule::labels).expect("labels")),
            }),
        }),
        Rule::create_schedule_stmt => {
            let kind = match names.next() {
                Some(name) => ScheduleKind::Callback {
                    name,
                    missed_tick_policy: child(pair.clone(), Rule::missed_tick_clause)
                        .map_or(Ok(MissedTickPolicy::Skip), missed_tick_policy)?,
                },
                None => ScheduleKind::SaveTick,
            };
            let every_ms = schedule_interval(&pair, kind == ScheduleKind::SaveTick)?;
            Schedule(ScheduleDecl {
                name,
                every_ms,
                suspend_after_failures: child(pair.clone(), Rule::suspend_after_failures)
                    .map(|p| number(&first(p), "SUSPEND_AFTER_FAILURES"))
                    .transpose()?,
                kind,
            })
        }
        rule => {
            return Ok(Statement::DropNamed {
                name,
                if_exists: has(&pair, Rule::if_exists),
                table: child(pair.clone(), Rule::on_table).map(first_ident),
                kind: match rule {
                    Rule::drop_trigger_stmt => Kind::Trigger,
                    Rule::drop_route_stmt => Kind::Route,
                    Rule::drop_function_stmt => Kind::Function,
                    Rule::drop_sink_stmt => Kind::Sink,
                    Rule::drop_event_type_stmt => Kind::EventType,
                    _ => Kind::Schedule,
                },
            });
        }
    };
    let replace = if has(&pair, Rule::or_replace) {
        IfDeclared::Replace
    } else {
        IfDeclared::Refuse
    };
    Ok(Statement::DeclareNamed(declaration, replace))
}
