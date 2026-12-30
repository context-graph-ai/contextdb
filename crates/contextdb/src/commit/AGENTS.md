# commit: the one way anything is saved

## What it does

It holds a store that is open for writing (`OpenStore`) and what a transaction has staged (`Staged`). Every save goes
through the one commit function, whoever it comes from: a statement, a transaction, a setting, a sink, a background
job. [`transaction.rs`](transaction.rs) shows that path in order. A write's triggers run here, inside its transaction.

**What happens before and after the save.** `save_or_roll_back()` in `transaction.rs` runs the steps up to 6, and
`finish_commit()` the rest:

| | Step | Function | If it fails |
|---|---|---|---|
| 1 | the rows are brought up to the last commit | `settle_rows()` | nothing is saved |
| 2 | **before the commit: the triggers run**, and what they write is part of it | `fire()` in `triggers.rs` | nothing is saved |
| 3 | declarations and the rules of all rows are checked | `check_declarations()`, `check_rows()` | nothing is saved |
| 4 | the records for vectors and words are added | `stage_records_for_changed_rows()` | nothing is saved |
| 5 | **the events are added**, for the routes and for the commit itself | `stage_events_of_commit()` in `saved_events.rs` | nothing is saved |
| 6 | **rows and events are saved in one write**, and are visible from here on | `save::to_disk()` | it is saved whole or not at all |
| 7 | **after the commit:** the jobs are woken, and one of them hands the events to the sinks | `finish_commit()`; the job is in `maintenance` | the commit stays; the sink is tried again |
| 8 | the lock is let go, then the subscribers are told | `announce_commit()` in `observers.rs` | the commit stays; a notice can be lost |

What has to stop a write goes before the save: a rule, or a trigger. What only follows from it is a sink.

## What it never does

- There is never a second way to commit. Only two things write to the store beside it, both in this module: deleting
  old events for room (`disk_control.rs`) and the last step of a `PURGE` (`purge.rs`).
- Of two transactions that clash, the first wins. The second is refused, and never waits.
- It starts no thread and does no background work. That is `maintenance`.

## Where a change goes

| You change | File | Test in `crates/contextdb/tests/` |
|---|---|---|
| the path of a commit | `transaction.rs`; the lock: `lock.rs`; the write to disk: `save.rs` | `crash/main.rs`, `behaviour/transactions.rs`, and the models |
| the life of one statement | `statement.rs` | `behaviour/transactions.rs` |
| when two transactions clash | `conflicts.rs` | `behaviour/transactions.rs`, `behaviour/row_guards.rs` |
| triggers | `triggers.rs` | `behaviour/events/triggers_and_delivery.rs` |
| a setting | its kind and its check in [`settings.rs`](../settings.rs), its name in `sql/grammar.pest`, how it comes into force in `settings.rs` here | `limits/memory.rs`, `sql/maintenance.sql` |
| definitions given at open | `definitions.rs` | `behaviour/definitions.rs` |
| room on a full disk | `disk_control.rs`; who gives way is in `src/policy.rs` | `limits/disk_limit.rs` |
| what a commit saves for vectors and words | `write_parts.rs` calls the two modules | `crash/main.rs` |
| what a subscriber hears | `observers.rs` | `behaviour/subscribers.rs` |

## What must stay true

**A commit**

- A refused statement changes nothing.
  `a_statement_that_would_cross_the_limit_is_refused_by_name_and_committed_rows_stay`,
  `a_refused_statement_changes_nothing_and_leaves_the_transaction_usable`
- A refused commit writes nothing, and subscribers hear only of commits that are on the disk. A handle or session
  that sees less than the whole store is refused `event_bus_status`, and a narrowed handle hears only commit
  numbers. `store_wide_reports_require_an_unrestricted_table_list`,
  `scoped_commit_wakeups_coalesce_and_report_only_commit_numbers`,
  `a_refused_commit_leaves_nothing_and_subscribers_hear_only_after_disk_confirms`,
  `a_sink_is_delivered_to_once_for_each_event`,
  `a_narrowed_reader_is_told_the_same_whatever_is_done_to_rows_it_may_not_see`
- Of two transactions that take one key or change one row, exactly one commits. A transaction either declares or
  writes. `of_two_transactions_inserting_one_key_exactly_one_commits`,
  `of_two_transactions_changing_one_row_the_first_commits_and_the_second_is_refused`,
  `a_transaction_that_declares_a_table_may_not_also_write_rows`,
  `a_transaction_sees_its_own_writes_and_a_dropped_or_rolled_back_one_leaves_nothing`
- A `TXID` column holds the number of its transaction, and no commit is numbered below it.
  `a_txid_column_holds_its_transactions_number_and_a_commit_is_never_numbered_below_it`,
  `a_stamp_above_the_transactions_own_number_and_a_stamp_written_as_a_number_are_refused`
- A row guard is true only for a row that is visible and has every value given. The commit is refused when one of
  them changed meanwhile. `a_row_guard_answers_true_only_for_a_row_that_is_there_and_holds_every_value`,
  `a_row_guard_answers_false_for_a_row_hidden_from_its_handle`,
  `a_commit_is_refused_when_a_guarded_value_was_changed_meanwhile_and_writes_nothing`,
  `a_guarded_row_is_not_a_changed_row`

**Triggers**

- A trigger's code has the permissions of the handle that writes. Its writes and the row that fired it are saved
  together or not at all. It may add a parent that the row needs. Past the depth limit the whole commit is refused.
  `trigger_writes_and_the_firing_rows_commit_or_roll_back_together`,
  `callback_writes_fire_triggers_through_the_cap_and_refuse_the_whole_commit_beyond_it`

**Settings and definitions**

- All twelve settings are saved, survive reopen and act as declared, and say the same through the writer, a session
  and a cursor. Only `SHOW MEMORY_LIMIT` tells a session its own limit.
  `a_declared_limit_survives_reopen_however_it_was_set`, `at_the_disk_limit_a_write_that_fits_is_not_refused`,
  `automatic_compaction_waits_its_interval_after_a_sweep_ends`,
  `sealing_advances_only_when_asked_and_in_bounded_cycles`, `the_worker_runs_cycles_until_nothing_is_left`,
  `the_statement_record_has_one_line_per_form_and_adds_up_its_runs`,
  `sink_limits_account_for_overflow_and_keep_owed_events_past_retention`,
  `age_retention_removes_old_unpinned_events_but_keeps_owed_ones`,
  `a_sql_sink_follows_its_own_reactions_past_the_trigger_limit`,
  `a_callback_can_write_past_the_trigger_limit_without_leaking_its_cause`,
  `a_sink_is_delivered_to_once_for_each_event`, `a_cursor_page_reads_its_own_rows`
- Definitions given at open are applied in the order given, in one commit, or not at all. A refused one names its
  file and line and deletes no old event for room. Declarations that need each other are replaced together.
  `the_camera_walkthrough_runs_from_definitions_with_no_code`,
  `a_refused_definition_saves_nothing_and_names_its_file_and_line`,
  `declarations_that_depend_on_each_other_are_replaced_together`,
  `a_refused_definition_deletes_no_old_event_when_the_store_is_short_of_room`,
  `definition_files_run_the_camera_walkthrough_with_no_rust`
