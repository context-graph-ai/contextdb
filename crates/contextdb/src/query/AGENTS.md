# query: answering a statement that reads

## What it does

It answers every `SELECT`, `SHOW` and `EXPLAIN`, and finds the rows that an `UPDATE` or `DELETE` is about. Each
file opens with what it does.

**Every row that a statement reads, changes or deletes comes through one gateway: [`gateway.rs`](gateway.rs).** This
holds for the whole engine, not only for this folder. The file opens with the way a row takes. A direct `rows(..)`
or `row(..)` on the store goes around it: a user is shown rows he may not see, a cancel does not stop the read, and
**nothing fails to tell you**. So:

- To read rows for a statement, take the `Gateway` you were given and read through `Source`. For the rows of an
  `UPDATE` or `DELETE`, call `batch_for_write`.
- A rule that a table declares, such as a reference, has to see every row whoever asks. It uses `Asked::raw`, and
  never tells the caller what it found.
- `Work::engine` (in `read_limits.rs`) is for what the engine reads for itself, such as expiry. Never use it, or
  `Reader::admin()`, to answer a statement of a user.

Five questions are answered here **once for the whole engine**. Extend the one place; never write a second:

| Question | The one place |
|---|---|
| What is the value of an expression? | `expression.rs` |
| Which values does a `WHERE` allow for a column? | `filter.rs` |
| How does a statement reach a row at all? | `gateway.rs` |
| Who may see or write a row? | `row_visibility.rs` |
| Which rows of a table are read, and through which index? | `table.rs` |

## What it never does

- It never changes anything. `stage` makes the changes.
- It never hands out a row that did not come through the gateway.
- It never tells a narrowed reader about rows that are hidden from it, not even by a number.

## Where a change goes

| You change | File | Test in `crates/contextdb/tests/` |
|---|---|---|
| a new SQL function | the list `Scalar` in `expression.rs`, and its types in `expression_check.rs`; the text of a refusal in `src/user_texts.rs` | a script in `sql/` |
| a new aggregate, such as `SUM` | `Function` in `aggregate.rs` | `sql/` |
| a condition that an index should serve | `filter.rs` reads it, `table.rs` chooses the index | `operation_counts/counted_work.rs` |
| who is asking, what is counted, what stops a read | `gateway.rs`, `read_limits.rs` | `behaviour/visibility/`, `behaviour/cancel.rs` |
| who may see or write a row | `row_visibility.rs` | `behaviour/visibility/` |
| joins, `ORDER BY`, `UNION`, `WITH`, windows, graph patterns | `join.rs`, `sort.rs`, `union.rs`, `subquery.rs`, `window.rs`, `graph.rs` | `sql/` |
| what a vector search is asked | `vector_search.rs`; the search itself is in `src/vector/` | `behaviour/vectors/search.rs` |
| search by words, or by several clues | `question.rs`, `best_match.rs`, `shortlist.rs`; the words themselves are in `src/words/` | `behaviour/best_match.rs`, `operation_counts/counted_work.rs` |
| what goes to disk when memory is short | `spill.rs` | `limits/queries.rs` |
| a limit on a read, or what stops it | `read_limits.rs` | `limits/readers/session_limits.rs` |
| a `SHOW` report | `show.rs`; `SHOW EVENTS` in `show_events.rs`; the statement statistics in `statement_statistics.rs` | `behaviour/statement_record.rs`, `behaviour/events/show.rs` |
| `EXPLAIN` | `explain.rs`, which asks the same code that runs the statement | `behaviour/explain.rs` |
| new words in SQL | first `src/sql/`, which reads them; then here | `sql/` |

When the expected answer of a script changes, rewrite it and read the difference line by line.

## What must stay true

**Who sees what**

- A narrowed handle sees no row outside its Contexts, labels and grants. A hidden row is answered as one that is
  not there, however the statement names it. `a_row_of_another_context_is_not_there_however_a_read_names_it`,
  `a_row_under_another_label_is_not_there_however_a_read_names_it`,
  `a_row_with_no_grant_is_not_there_however_a_read_names_it`,
  `an_update_or_a_delete_changes_no_row_the_handle_may_not_see`,
  `a_narrowed_reader_is_told_the_same_whatever_is_done_to_rows_it_may_not_see`,
  `a_grant_row_the_reader_may_not_see_gives_no_access`,
  `a_narrowed_reader_naming_a_hidden_row_by_its_key_gets_no_row_and_no_error`
- It writes no row outside what it may see and declares nothing, and a handle made from it sees no more.
  `a_new_or_changed_row_outside_the_handles_contexts_is_refused_and_nothing_is_written`,
  `a_narrowed_handle_with_no_principal_that_holds_grants_is_refused_an_access_controlled_table`,
  `a_narrowed_handle_is_refused_every_declaration_and_setting_and_changes_nothing`,
  `a_handle_made_from_a_narrowed_handle_sees_no_more_than_it`,
  `a_simple_label_is_checked_when_a_row_is_written_and_hides_no_row`,
  `a_label_with_a_read_side_hides_rows_and_is_checked_when_a_row_is_written`
- Its searches and counts hold only rows it may see. `INDEXED` is refused by name on a partition it shares.
  `a_search_returns_the_nearest_rows_the_handle_may_see_and_no_hidden_row`,
  `a_narrowed_reader_is_told_the_same_whatever_is_done_to_rows_it_may_not_see`,
  `a_kept_count_is_the_number_of_rows_after_every_kind_of_write_and_reads_no_row`
- Hidden rows move none of the numbers it is told: not of an answer, a page, its progress or its work limit. It
  gets no totals of the store and no memory peak.
  `a_narrowed_sessions_numbers_do_not_move_with_rows_and_grants_it_may_not_see`,
  `an_update_counts_the_followers_it_read_and_for_a_narrowed_handle_only_its_own_row`,
  `a_count_of_entries_is_work_the_limit_holds`,
  `a_narrowed_reader_is_told_the_same_whatever_is_done_to_rows_it_may_not_see`
- The totals that the owner reads do hold the work on hidden rows.
  `statement_work_totals_include_hidden_reads_and_vector_distances`

**No more work than needed**

- A count of a whole table reads no rows, and a lookup by key reads one. `counted_work.sql`,
  `a_bound_key_a_page_and_a_write_read_only_their_rows`
- Rows with equal values in an index are read once, also when a statement goes on in a next batch.
  `equal_index_values_resume_through_writes_and_a_graph_walk`
- An `UPDATE` through an index inside a transaction reads in proportion to its rows.
  `an_indexed_transaction_update_reads_in_proportion_to_its_rows`

**Room**

- A statement whose rows do not fit in memory goes on in `spill/` and gives the same answer in the same order. Its
  files count towards the disk limit and are gone when it ends.
  `rows_that_pass_through_a_statement_are_not_held_by_it`,
  `a_walk_whose_visited_set_is_over_the_memory_limit_is_answered_from_disk`, `a_cursor_page_reads_its_own_rows`
- A result tells the most memory its statement took, for a write its commit included.
  `a_statements_peak_bytes_do_not_grow_with_the_store`, `a_writes_peak_bytes_cover_its_commit`

**`SHOW EVENTS`**

- It lists the newest events first, a hundred without a `LIMIT`, takes the `WHERE` of a `SELECT`, and unpacks no
  event that the `WHERE` turns away by its header. A cursor pages through an answer larger than memory. Each commit
  names who made it, and a declaration that changes nothing saves no event.
  `without_limit_the_newest_hundred_and_limit_one_stops_before_an_older_failing_condition`,
  `where_is_the_condition_a_select_takes`,
  `each_commit_names_its_principal_and_unchanged_declarations_save_no_schema_event`,
  `a_condition_on_the_header_never_unpacks_the_body_of_an_event_it_rejects`,
  `a_cursor_pages_through_events_whose_whole_answer_is_past_memory`

**Limits, progress and cancel**

- An observer is told rows, bytes, work and active milliseconds while a read runs. A time limit or a cancel ends
  only its statement, with `StatementTimeout` or `QueryCanceled`.
  `progress_reports_the_read_and_time_or_cancel_ends_only_its_statement`
- A cancel also ends a statement among hidden rows, grants or rows that follow, a `PURGE`, and a `CREATE INDEX`, and
  leaves nothing of it. Once a save has begun, the statement is saved and answered as saved.
  `a_cancelled_purge_erases_no_row`, `a_cancelled_purge_stops_reading_saved_events_and_erases_none`,
  `a_cancelled_create_index_leaves_no_index`, `a_cancelled_update_changes_no_row_that_follows_it`,
  `a_read_that_walks_the_grants_ends_at_a_cancel_and_at_its_time_limit`,
  `a_session_walking_rows_it_may_not_see_ends_at_a_cancel_and_at_its_time_limit`,
  `a_cancel_after_a_save_took_hold_does_not_tell_the_statement_as_cancelled`
