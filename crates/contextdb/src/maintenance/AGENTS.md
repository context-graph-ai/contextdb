# maintenance: all background work, and handing events to sinks

## What it does

All work that runs beside the statements runs here, as a job. `background_worker.rs` is woken and starts the jobs that
can go on. A job does one step and returns a `JobState`: done, more to do, what it waits for, or failed. Between two
steps other work gets its turn, so **nobody waits for anybody**: a sink that never answers holds up only itself.

A sink that receives events and a schedule are jobs like any other. `event_delivery.rs` is the one place that hands an
event to a sink. `verify` and `export` are here too, and run when they are called.

**What belongs here, and what does not:**

| It is about | It goes in |
|---|---|
| a new kind of background work | here: a job in the list of `jobs.rs` |
| the rule for when a job starts, waits or makes way: how many at once, how much memory, which first | not here: `background` in `src/policy.rs` |
| who waits, who is at work and what each needs | here: `jobs.rs` knows it, asks the rule and does what it answers |
| the work that one step does | the module that owns the data; the job here only calls it |
| something the user may set | [`settings.rs`](../settings.rs) for the store, or a clause that `sql` reads and `schema` keeps |

**How jobs are chosen, started and make way is also held by models.** When the function you change has a
`// Model:` line above it, read [`models/AGENTS.md`](../../../../models/AGENTS.md) first.

## What it never does

- It never gets a second way beside the jobs: no thread, no loop that waits and no queue of its own.
- A step never waits for a sink, a schedule or the program's code. It returns what it waits for.
- The worker itself never does a step and never waits for the program's code.
- Nothing here starts a thread except through `system::launch`, or decides by the machine's clock.
- No row and no event is saved except through the one commit function of `commit`. Compaction and the recovery of
  free pages only move pages, through `store`.
- The code of a sink or a schedule is never called while the commit lock is held. The code of a trigger is, in
  `commit`.

## Where a change goes

| You change | File | Test in `crates/contextdb/tests/` |
|---|---|---|
| a new kind of background work | the list `Job` in `jobs.rs`, and a file for its step. It does not compile until every `match` names the new job | `behaviour/background_jobs.rs` |
| how many jobs of one kind run at once | the number in `background` of `src/policy.rs`, as `SINK_RUNS` for sinks | `limits/background_jobs.rs`, and the models |
| which job goes first | `Priority` in `src/policy.rs`, and `Job::priority` in `jobs.rs` | `behaviour/background_jobs.rs`, `limits/background_jobs.rs`, and the models |
| which job waits, runs alone or makes way for another | `background` in `src/policy.rs` | the same, and the models |
| what wakes the worker | `background_worker.rs`, which starts what `jobs.rs` gives it and decides nothing | `behaviour/background_jobs.rs` |
| deleting expired rows | `expired_rows.rs` | `behaviour/clock.rs` |
| freeing what dropped tables and columns leave | `remove.rs` | `behaviour/alter.rs`, `behaviour/background_jobs.rs` |
| making the file smaller | `compaction.rs`; free pages after a crash: `free_page_recovery.rs` | `behaviour/vectors/maintenance/compaction_and_limits.rs`, `limits/vectors/maintenance.rs` |
| when a vector index is built | `vector_builds.rs` runs the steps; the steps are in `src/vector/ivf/` | `behaviour/vectors/maintenance/ivf_builds.rs` |
| handing events to a sink | `event_delivery.rs`; which event is next: `event_delivery/choose.rs`; moving on: `event_delivery/progress.rs`; a sink written in SQL: `event_delivery/sql.rs` | `behaviour/events/sinks/`, `behaviour/events/triggers_and_delivery.rs`, and the models |
| running a schedule | `schedules.rs` | `behaviour/events/schedules.rs` |
| on which thread the code of a sink or schedule runs, and which failures count | `user_code.rs` | `behaviour/background_jobs.rs` |
| what `verify` checks | `verify.rs`; its opening lists every check | a damaged store: `crash/store.rs`, `crash/events/` |
| a snapshot | `export.rs` checks, `src/store/export.rs` copies | `behaviour/store.rs` |

## What must stay true

**Jobs**

- Jobs start without the host. A job that failed keeps what it saved, and runs again after a poll interval, or
  sooner when there is new work for it. When the code of a sink or a schedule failed, it waits for its time.
  `the_worker_runs_cycles_until_nothing_is_left`,
  `a_failed_second_batch_of_expiry_is_reported_keeps_the_first_and_a_later_run_finishes`,
  `a_failure_of_the_clock_on_the_worker_is_published`,
  `the_poll_interval_alone_runs_a_failed_job_again_and_clears_its_failure`,
  `a_last_handle_closed_on_the_worker_is_given_back_and_another_process_can_open`,
  `a_batch_that_panics_is_published_and_its_rows_expire_when_it_runs_again`,
  `a_failure_of_the_clock_after_a_sealing_run_is_told_and_a_wake_runs_it_again`,
  `sealing_advances_only_when_asked_and_in_bounded_cycles`,
  `a_writer_at_the_disk_limit_behind_a_reader_is_refused_while_the_jobs_fail`
- A job does one step at a time. A write waits behind at most one background save, and a waiting job holds up no
  other. `a_job_never_has_two_steps_at_once`, `a_write_waits_for_one_background_save`,
  `one_job_in_need_stops_no_other`, `every_sink_gets_its_turn`, `no_wake_is_lost`, `locks_are_taken_in_one_order`
- Jobs leave half of the free memory to statements. A step that needs more runs alone, before jobs that came
  later. `a_lone_build_leaves_half_the_room_for_a_statement`, `parallel_jobs_leave_half_the_room_for_a_statement`,
  `a_step_refused_beside_another_runs_alone_even_if_the_other_has_ended`,
  `a_job_that_needs_more_than_half_gets_its_turn_before_new_arrivals`
- A job that was refused memory goes on when there is room. Busy sinks and builds both get on.
  `a_build_resumes_when_an_answer_is_dropped`, `a_job_refused_twice_waits_for_more_room`,
  `refused_builds_wait_for_the_room_they_need_and_then_all_finish`, `a_build_chosen_to_run_alone_keeps_its_turn`,
  `small_indexes_are_built_while_a_sink_still_has_events`
- Free space can be found during open. A failed open runs no program code, and `VACUUM` also works below the
  automatic threshold. `a_build_saves_in_the_room_a_writer_frees_beside_it`,
  `a_full_store_opens_after_a_kill_with_a_lower_limit`, `an_open_that_fails_has_run_no_code`,
  `a_write_without_room_is_answered`, `vacuum_gives_back_what_lies_under_the_share`,
  `background_work_stays_inside_memory_and_disk`

**The program's code**

- Code that hangs holds up only its own job. Closing waits for saves and not for code, and nothing left over
  touches a store that was opened again. `code_is_called_with_nothing_held`,
  `code_that_hangs_holds_up_nothing_else`, `letting_go_waits_for_saves_and_for_no_code`,
  `letting_go_ends_a_long_read`, `the_last_database_may_go_inside_a_statement`,
  `what_outlives_the_store_does_not_touch_it`
- An answer counts once, and only for the call that is out. One given before the store closes is kept.
  `an_answer_counts_once`, `an_answer_given_before_the_store_closes_is_kept`,
  `an_event_dropped_while_its_code_is_out_brings_no_second_call`,
  `skipping_another_route_leaves_the_call_that_is_out`, `a_sinks_code_cannot_move_its_own_sink`,
  `code_that_is_let_go_of_may_write`
- Only failures that the code reports can suspend a sink or a schedule. `only_what_the_code_reports_counts`,
  `a_reported_failure_waits_until_someone_acts`, `a_schedules_run_that_another_write_overtook_is_made_again`,
  `a_shell_beside_the_program_sees_its_jobs`

**Sinks and schedules**

- A program sink has one call out at a time. Replacing its code voids the old call. A sink written in SQL saves
  its rows and its place together. `a_sink_is_delivered_to_once_for_each_event`,
  `a_function_sink_commits_its_writes_with_its_bookmark_and_saves_a_refusal_without_its_text`,
  `replacing_sink_code_voids_a_response_kept_after_the_call_returns`,
  `trigger_writes_and_the_firing_rows_commit_or_roll_back_together`
- An event too large for the memory limit stays first until it fits, and a sink with code counts the refusal. A sink
  sees only events that its connection may see. `an_unloadable_head_holds_later_deliveries_in_order`,
  `delivery_reads_a_long_backlog_in_batches_from_the_store_under_a_small_limit`,
  `hidden_events_are_settled_and_only_visible_events_are_delivered`,
  `a_sink_connected_as_a_principal_is_held_to_its_grants_and_to_its_handle`
- A schedule's writes and its next due time are saved together, and other writes go on meanwhile. A failed call
  leaves the run due. No run is made twice, also when the clock goes back.
  `a_schedule_runs_its_callback_on_any_handle`,
  `an_event_schedule_saves_one_tick_each_due_time_and_its_routes_deliver_it`,
  `a_write_goes_through_during_a_schedules_callback`, `all_runs_every_missed_tick_oldest_first`,
  `last_runs_only_the_newest_ticks`, `within_includes_the_tick_exactly_at_the_age_limit`,
  `last_within_requires_both_limits`,
  `catch_up_never_repeats_a_run_when_the_clock_returns_to_the_last_due_time`,
  `reopening_while_the_clock_is_behind_preserves_the_newest_run`,
  `catch_up_keeps_its_interval_while_the_clock_is_behind`
- Another program sees the jobs of the writer with `SHOW MAINTENANCE_JOBS`, and whether a schedule or a sink can run.
  `another_program_sees_a_suspended_schedule_in_both_reports`,
  `show_schedules_and_show_sinks_refuse_a_writer_report_over_the_memory_limit`,
  `another_program_sees_a_running_sink`, `another_program_sees_a_sink_waiting_for_code`,
  `another_program_sees_a_suspended_sink`, `another_program_sees_a_sink_disconnect`,
  `another_program_sees_a_disconnect_with_a_response_outstanding`

**Expiry, file size, verify and export**

- Only rows that are due expire, in small commits that keep pace beside builds.
  `each_retained_row_leaves_at_the_second_its_judgement_gives`, `declarations.sql`,
  `a_kill_inside_a_commit_of_vectors_keeps_rows_and_vectors_together`,
  `memory_in_use_goes_back_when_a_result_is_dropped`, `a_ivf_is_built_in_bounded_cycles_and_switched_in_one`
- After compaction the file is at most twice its content. An ordinary commit leaves its length alone.
  `a_small_fixed_store_stays_within_its_recorded_size`, and in the storage library's own repository
  `whole_file_compaction_terminates_and_the_next_write_commits`
- The sizes that are told are those of each table's rows, kept versions, large values, indexes, vectors and vector
  blocks, and their total. `maintenance.sql`, `a_declared_limit_survives_reopen_however_it_was_set`,
  `a_parse_refusal_names_the_offending_text_the_same_for_a_writer_and_a_reader`
- `verify` tells a saved event that is damaged or missing, a count that does not add up and a damaged setting as
  damage. `verify_checks_the_summaries_and_counts_of_the_saved_events`,
  `a_damaged_saved_event_is_reported_as_damage_by_verify`,
  `a_saved_ratio_that_is_no_fraction_from_0_to_1_is_damage_to_verify_and_show_events`
- A snapshot is a writable store with an id of its own and everything the source holds.
  `store_identity_survives_reopen_and_backup_but_export_and_regeneration_are_distinct`. It starts over when a
  `PURGE` erases rows meanwhile, and changes nothing in the source.
  `an_exported_snapshot_opens_and_answers_as_its_source_did`,
  `an_export_copies_the_saved_events_and_their_counts_and_saves_none_in_its_source`

**A sink written in SQL**

- It unpacks only the values it reads, and saves a refusal as `function failed` without its text. The depth limit of
  triggers does not stop what a sink sets off. `ALTER SINK .. SKIP EVENT` counts what it skips as missed.
  `a_function_sink_commits_its_writes_with_its_bookmark_and_saves_a_refusal_without_its_text`,
  `a_function_sink_decodes_only_the_values_it_reads`, `a_sql_sink_follows_its_own_reactions_past_the_trigger_limit`,
  `a_callback_can_write_past_the_trigger_limit_without_leaking_its_cause`,
  `skip_and_resume_advance_a_suspended_sink`
