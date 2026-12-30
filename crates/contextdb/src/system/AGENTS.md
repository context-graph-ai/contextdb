# system: the one door to the machine

## What it does
Time (`Clock`), random ids, the start of a thread (`launch`), and the wait of the worker (`Signal`). The engine
takes these only here, and a program or a test can give its own clock.

## What it never does

- It does no work of its own. The worker that waits here is in `maintenance`.
- It never waits to put threads in order. It sleeps between two tries only where the operating system offers no
  event: a file lock, a job report that is not there yet, and too many open files.

## Where a change goes

| You change | File | Test in `crates/contextdb/tests/` |
|---|---|---|
| how a thread is started or used again | `launch.rs` | `behaviour/background_jobs.rs` |
| the clock, an id, a wait | `mod.rs` | `behaviour/clock.rs` |

`clippy.toml` refuses a sleep, a new thread, a clock read and a random id everywhere else.

## What must stay true

- Time that passed is read from `Clock::monotonic`, never from the time of day: the time limit of a read, the life
  of a cursor, the wait for a trigger's code, `STORAGE_COMPACTION MIN_INTERVAL`, and when a job is tried again. A
  time of day is only the due time of a schedule, a time saved in the store, and the `deadline` a program gives an
  open. `the_time_of_a_read_is_not_the_time_of_day`, `a_read_times_out_even_when_the_time_of_day_stands_still`,
  `a_cursor_does_not_age_by_the_time_of_day`, `the_writer_releases_a_cursors_file_by_elapsed_time`,
  `a_write_waits_for_a_triggers_code_by_the_time_that_passed`, `the_compaction_interval_counts_elapsed_time`,
  `a_failed_delivery_waits_one_poll_interval_by_elapsed_time`,
  `moving_the_clock_forward_does_not_retry_a_failed_sql_sink_early`
