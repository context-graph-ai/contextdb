# store: the folder, the data file and what is saved in it

## What it does

It keeps rows, index entries, counts, declarations, vector and word records and the saved events under the keys it is
given, and gives them back as they were written. It also holds the locks, the files of the readers, the disk limit and
the `spill/` folder.

Two types here are what the other modules work with:

- **`Read`**: what everything is read through: the store as it was at one commit (`View`), or that with the changes
  of a transaction laid over it (`ChangeSet`).
- **`ChangeSet`**: everything one transaction means to change. A long write goes into the data file in parts, but
  nobody sees any of it until `commit` hands it to `Store::commit`.

## What it never does

- It never knows what a record means: no SQL, no rule of a table, no word, no distance.
- It never decides who may see a row. A read here goes around the gateway; a statement reads through
  [`query/gateway.rs`](../query/gateway.rs).
- A store opened for reading (`ReadStore`) has no commit, no compaction and no recovery.

## Where a change goes

| You change | File | Test in `crates/contextdb/tests/` |
|---|---|---|
| how a key is written | `keys.rs` | `behaviour/values.rs`, `behaviour/long_keys.rs` |
| how a row and its values are written, and what is compressed | `record.rs` | `behaviour/large_values.rs`, `src/store/tests.rs` |
| a new kind of record | `disk.rs`; what a transaction stages of it: `changes.rs` | `behaviour/store.rs`, `crash/main.rs` |
| the files of the folder | `folder.rs`, whose opening lists them | `behaviour/store.rs` |
| the limit on disk space, and what counts towards it | `disk_usage.rs`; who gives way is in `src/policy.rs` | `limits/disk_limit.rs` |
| rows that do not fit in memory | `spill.rs` | `limits/queries.rs` |
| the saved events, and how old ones leave | `events.rs`, `events/log.rs`, `old_events.rs`; the place of each sink: `sinks.rs` | `behaviour/events/`, `crash/events/` |
| readers in other processes, and the one writer | `readers.rs`, `open_for_reading.rs`, `writer_lock.rs` | `behaviour/readers/`, `crash/readers/sessions.rs`, `behaviour/writer_wait.rs` |
| what a `DROP` leaves behind | `drop.rs` | `behaviour/alter.rs` |
| the store format | `format.rs`, and the number in `types/store_format.rs`. Raise it when an older release could not read what you write; write the new line and sync it before the first record of that form is saved | `behaviour/store.rs`, `behaviour/readers/sessions.rs` |
| which pages may be used again, how the file grows | not here: contextdb-redb, in its own repository. Add the change to the list in its `README.md`, then name the new commit in `crates/contextdb/Cargo.toml` | its own tests |

## What must stay true

**A commit, a kill, a damaged file**

- A commit is there wholly or not at all, whichever storage call a kill lands on. A kill during the tidy-up after it
  loses no row, and the tidy-up still ends at the same file size.
  `a_kill_at_any_storage_call_of_a_commit_leaves_all_or_nothing`,
  `a_kill_inside_a_commit_of_many_rows_keeps_rows_index_and_count_together`,
  `a_kill_at_any_storage_call_of_the_tidy_up_keeps_every_row_and_ends_at_the_same_size`
- What was committed is there after reopen. `what_was_committed_is_there_after_close_and_reopen`
- After a kill the store opens by the pages its last commit recorded, and does not read every page.
  `a_killed_open_reads_the_log_and_last_commit_pages`
- A commit that reached the disk is reported as committed. After a failed write or sync the handle refuses every
  answer until the store is opened again. A failed read refuses only its own call.
  `a_commit_on_disk_is_reported_and_served_though_the_read_after_it_fails`
- A damaged page, or a record that contradicts itself, is reported as damage: never a panic, never another value.
  `verify` reports the same. `a_damaged_page_is_refused_as_damage_by_name`,
  `a_page_with_a_wrong_checksum_is_refused_as_damage_when_read`,
  `every_damaged_record_is_told_as_damage_by_each_path_that_meets_it`,
  `every_damaged_vector_record_is_told_as_damage_by_each_path_that_meets_it`,
  `every_damaged_schema_record_is_told_as_damage_or_read_as_tables_that_print`,
  `every_damaged_record_is_told_as_damage_by_each_path_that_meets_it`
- When the newest commit is damaged, the store opens on the one before it, and the writer says so as long as its
  handle lives. A read session says so only on a folder marked read-only. An open that fails after that is
  `OpenedPastDamage`. A commit that a kill cut short is dropped without a report.
  `a_store_killed_with_its_newest_commit_damaged_opens_on_the_one_before_and_says_so`,
  `a_kill_at_any_storage_call_of_a_commit_leaves_all_or_nothing`,
  `an_open_that_fails_after_dropping_a_damaged_commit_says_so_and_names_the_cause`,
  `a_store_opened_past_a_damaged_commit_names_the_commit_once`,
  `a_damaged_synced_commit_opens_on_the_one_before_and_says_so`,
  `a_torn_commit_opens_on_the_one_before_without_saying_so`
- A store of a later format, or a file that contextdb did not make, is refused as `StoreFormatNewer` or `NotAStore`,
  never as damage, and not one byte of it changes. A running reader meets that refusal at its next read when the
  format is raised under it. `a_folder_that_is_no_store_is_told_its_data_file_was_not_changed`,
  `every_new_store_carries_its_line_synced_before_redbs_magic`,
  `a_store_this_release_did_not_mark_is_refused_by_its_line_and_left_unchanged`,
  `a_store_raised_under_a_running_reader_is_refused_at_its_next_read_never_as_damage`,
  `a_reader_reads_the_format_lines_once_for_each_commit_it_comes_to_see`,
  `a_writer_refuses_a_request_that_names_another_store_format`,
  `a_store_killed_with_its_newest_commit_damaged_opens_on_the_one_before_and_says_so`

**Readers and the writer**

- There is one writer. A second waits once, until the first lets go or its own deadline or cancel ends the wait, and
  the refusal names what it waited for. In the process that already writes the store, one with no deadline and no
  cancel is refused at once. `a_second_writer_waits_once_until_the_first_closes_or_the_callers_deadline_or_cancel`
- A reader that reads the head of the file in the middle of a commit gets the last whole commit.
  `a_reader_that_catches_the_file_between_the_header_writes_of_a_commit_reads_the_commit_before`

**Values and versions**

- A text or JSON value reads back byte for byte, compressed or not. It is kept compressed only when that saves an
  eighth. `large_text_and_json_come_back_byte_for_byte`, `a_value_that_does_not_shrink_is_kept_as_it_is`,
  `a_store_of_repeating_text_is_smaller_than_the_text`
- A compressed value whose real size does not fit in the memory left is refused before its bytes exist, and
  compressing never refuses a commit. `a_compressed_value_too_large_for_the_limit_is_refused`,
  `a_commit_with_no_room_to_compress_is_written_plain`, `a_refused_compressed_value_is_never_produced`
- A key that is too long is refused by name. `a_key_of_2704_bytes_is_stored_and_one_of_2705_is_refused_by_name`,
  `a_unique_refusal_names_the_table_and_every_column_of_the_rule`
- A table keeps each replaced or deleted version of a row unless it declares `HISTORY CURRENT ONLY`; one that
  declares `RETAIN` keeps none of a deleted row. `row_versions` lists them newest first and leaves out what the
  reader may not see. A change to `CURRENT ONLY` hides them at once, and they are removed in batches.
  `a_table_keeps_replaced_versions_until_it_declares_current_only_and_a_cleanup_goes_in_cycles`,
  `a_cleanup_goes_in_batches_that_each_leave_the_store_whole`,
  `row_versions_refuses_a_wrong_key_and_values_past_the_memory_limit_and_leaves_out_a_hidden_version`,
  `a_purge_of_kept_versions_reads_only_what_it_tests_within_the_memory_limit`

**Saved events**

- Events leave oldest first, past `EVENT_RETENTION_SIZE` or `EVENT_RETENTION_AGE`. A sink with `MAX_WAITING_BYTES`
  keeps what still waits for it, up to that size; for a sink without it they are counted in `missed_deliveries`. At
  the disk limit a write ends reads first and deletes old events after, and then only a sink that refuses writes
  keeps its own. `a_write_the_room_of_old_rows_suffices_for_deletes_no_saved_event`, Raising the limit deletes none.
  `sink_limits_account_for_overflow_and_keep_owed_events_past_retention`,
  `age_retention_removes_old_unpinned_events_but_keeps_owed_ones`,
  `writes_skip_pinned_events_between_expirations_and_unrelated_deliveries`,
  `a_write_refused_for_room_leaves_the_oldest_events_it_gave_way_given_way`,
  `a_disk_limit_raise_retires_no_saved_event_and_a_lowering_at_a_full_limit_gives_way`

**The disk limit**

- A write that finds no room is refused by name, and what is committed stays whole. The temporary files of statements stop
  a tenth of the limit short of it, 16 MiB at most, so that a commit still has room.
  `rows_that_pass_through_a_statement_are_not_held_by_it`

**Work**

- A commit of one row releases and reads at most a fixed number of pages, however many wait to be released.
  `committed_pages_read_and_release_within_their_allowance`
