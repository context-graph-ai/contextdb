# events: which events a commit saves

## What it does
While a commit is made, this module says which events it saves: one for the commit itself, one for each setting or
declaration it changed, one for each row that a route selects, and what a schedule or a sink has to tell, such as a
due time or that it was suspended. It also erases the events of rows that a `PURGE` takes, and keeps the list of
connected sinks (`delivery.rs`).

The path of an event goes through three modules:

| Step | Where |
|---|---|
| the commit saves the event together with its rows | here |
| the event stands in the log, and each sink has its place in it | `store/events.rs`, `store/sinks.rs` |
| the event is handed to a sink, and the place moves on | `maintenance/event_delivery.rs`, the only place |

## What it never does

- It never commits and never calls the program's code.
- It never saves an event outside the write of its commit.

## Where a change goes

| You change | File | Test in `crates/contextdb/tests/` |
|---|---|---|
| a new kind of event | its type in `types/event.rs`; what a commit saves of it: `rows.rs` for a row or a schedule, `notes.rs` for a commit | `behaviour/events/saved.rs` |
| which routes and triggers listen | `select.rs` | `behaviour/events/sinks/route_conditions.rs` |
| what is erased | `erase.rs` | `crash/purge.rs` |
| refused writes that are counted | `denied.rs`; a job saves them | `behaviour/events/show.rs` |
| what a sink answers | `delivery.rs` | `behaviour/background_jobs.rs` |
| what `SHOW EVENTS` prints | not here: `query/show_events.rs` | `behaviour/events/show.rs` |

## What must stay true

- A commit saves one event for each row a route selects, and none for any other. Each sink keeps its own place;
  `seek_sink` moves it and `SHOW SINKS` shows it. For a sink with no code connected nothing is read. `PURGE` and
  `DROP TABLE` leave one byte in place of each row event they erase, and keep the events of the commits themselves.
  An event type may not take a name that the engine uses.
  `a_table_no_route_selects_saves_no_row_event_and_a_pass_reads_none`,
  `each_sink_keeps_its_own_place_and_seek_sink_sends_it_back_or_refuses_by_name`,
  `a_long_backlog_for_a_sink_with_no_code_is_passed_over_while_a_connected_sink_delivers`,
  `purge_and_drop_table_erase_row_event_payloads_and_keep_the_commit_and_schema_events`,
  `an_event_type_may_not_take_a_name_the_engine_saves_its_own_events_under`
- A changed setting saves a `setting.set` event that shows a ratio as its fraction, and `default` and `unlimited` by
  name. A refused sink clause is neither repeated nor saved. A refused declaration or an empty transaction pushes no
  saved event out. `a_setting_event_shows_a_ratio_as_its_fraction_and_default_and_unlimited_by_name`,
  `a_refused_sink_clause_is_neither_repeated_nor_saved`,
  `denied_ddl_and_empty_transactions_do_not_retire_saved_events`
