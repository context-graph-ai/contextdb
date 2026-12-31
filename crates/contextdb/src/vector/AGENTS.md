# vector: finding the nearest vectors

## What it does

It keeps a small copy of every vector in blocks, sorts the vectors of a partition into groups, and searches
them. The opening of [`mod.rs`](mod.rs) shows what happens to a vector from the moment it is saved, and what
a search reads. The rest of the engine calls only what `mod.rs` makes visible.
`query` calls twice. `plan` says how each partition will be searched, and `search` starts from exactly that plan, so
`EXPLAIN` tells the same. On the way it may still turn to reading the rows themselves, when that is cheaper or,
under AUTO, when the index is damaged.
[`words`](../words/AGENTS.md) is its sibling and finds a text by its words. Neither knows the other. That page says
what both do alike, and `query/best_match.rs` is the one place where a distance and a word score become one order.

## What it never does

- It never decides who may see a row. `query` tells it, row by row.
- It never gives a distance of its own in an answer. `query` works that out from the vector in the row.
- It never reads a clock, takes the commit lock or starts a thread. `maintenance` runs its steps.

## Where a change goes

| You change | File | Test in `crates/contextdb/tests/` |
|---|---|---|
| how a partition is searched | `search.rs` | `behaviour/vectors/search.rs`, `behaviour/vectors/index/`; the work it takes: `operation_counts/vectors/index.rs` |
| when an index is used, or when a partition is grouped again | `search` in `src/policy.rs`, not here | `behaviour/vectors/index/modes.rs`, `behaviour/vectors/maintenance/ivf_builds.rs` |
| a step of a build | the file of that step in `ivf/`; the table of steps opens `ivf/build.rs` | `behaviour/vectors/maintenance/ivf_builds.rs`; a kill inside it: `crash/main.rs` |
| how much of an index a search has to read | `gap_needed()` and `kept_by_width()` in `search.rs`; a build asks them in `ivf/measure_search.rs` | both of the rows above |
| what a commit does to the vectors | `write.rs` | `behaviour/vectors/search.rs`, `crash/main.rs` |
| how waiting vectors get into blocks | `ungrouped_blocks.rs` | `operation_counts/vectors/maintenance.rs` |
| what a `PURGE` takes out | `purge.rs` | `crash/purge.rs` |
| partitions and their limit | `partition.rs`, `partition_limit.rs` | `behaviour/vectors/partitions.rs` |
| what the `SHOW VECTOR_...` statements tell | `inspect.rs` reads it, `query/show.rs` prints it | `behaviour/vectors/inspection.rs` |
| the bytes of a block or a code, or the arithmetic | `calculation/`, which never touches the store | `src/vector/tests.rs` |
| a new clause of a `VECTOR` column | not here: `sql`, then `schema`; what a search is asked is in `query/vector_search.rs` | `behaviour/vectors/statements.rs` |

## What must stay true

**Finding**

- An exact search finds every row that has a vector, wherever the vector stands, except rows in a state that
  `EXCLUDE VECTOR` leaves out, also after a kill. `exact_search_returns_the_true_nearest_vectors`,
  `sealing_advances_only_when_asked_and_in_bounded_cycles`, `a_ivf_holds_every_live_vector_once_and_no_stale_slot`,
  `vectors_sealed_while_a_first_build_starts_are_found_after_the_switch`,
  `a_kill_inside_a_commit_of_vectors_keeps_rows_and_vectors_together`,
  `a_kill_at_any_storage_call_of_a_seal_leaves_every_vector_found`,
  `a_kill_in_any_step_of_a_build_leaves_every_vector_found`, `a_killed_build_goes_on_from_its_record`
- A deleted row, or one whose vector is NULL, is never in an answer.
  `exact_search_returns_the_true_nearest_vectors`, `exact_search_reads_its_own_snapshot`
- No answer holds a row twice. `a_row_is_in_an_answer_once_after_its_vector_changes`
- A write is found at once, before any build. `writes_after_a_ivf_are_found_at_once`
- An answer is never short: with an index too, it has `LIMIT` rows when the partitions hold that many that
  the filter lets through, each with its true distance. `indexed_is_served_at_every_size`,
  `a_nearer_allowed_row_in_a_group_taken_later_is_in_the_answer`,
  `a_filtered_find_is_answered_by_its_cheaper_route_in_every_mode`

**Using the index**

- `AUTO` searches exactly until the partitions hold `INDEXING_THRESHOLD` vectors; from there it uses the index
  of each partition whose index is not behind. `auto_uses_ivfs_from_indexing_threshold_on`,
  `auto_searches_each_partition_by_what_its_ivf_saves`
- `AUTO` is never refused because of an index: where one is behind or damaged, it searches exactly. `INDEXED`
  is refused by name there, and where a filter leaves the index nothing to choose from.
  `auto_answers_exactly_where_a_ivf_is_behind_or_damaged`, `indexed_is_refused_whole_when_one_partition_is_behind`,
  `a_filtered_find_is_answered_by_its_cheaper_route_in_every_mode`,
  `every_damaged_vector_record_is_told_as_damage_by_each_path_that_meets_it`
- Where an index cannot help, the search is an exact one, and a small column pays nothing for an index.
  `a_column_below_its_size_pays_nothing_and_is_searched_whole`,
  `a_ivf_whose_codes_cannot_tell_its_vectors_apart_answers_as_exact`
- On the vectors of the tests, an indexed search for the nearest few compares fewer vectors than an exact one; asked
  for every row it compares more. It reads no more rows, unless it meets damage on the way.
  `an_indexed_search_does_fewer_distance_evaluations_than_exact`,
  `a_filtered_find_is_answered_by_its_cheaper_route_in_every_mode`,
  `a_damaged_ivf_costs_a_find_only_the_work_already_spent`,
  `an_indexed_search_saves_work_for_ten_rows_and_costs_more_for_every_row`

**Building the index**

- A build goes in small steps, and one commit puts it in force. Until then the old index serves, and writes and
  searches run between the steps. `a_ivf_is_built_in_bounded_cycles_and_switched_in_one`,
  `a_statement_commits_while_a_cycle_works_out_a_step`
- A partition is grouped again only when enough of it has changed. It keeps its groups until it has doubled or
  its vectors were replaced; every build works out the centre of each group again.
  `a_partition_is_grouped_again_only_when_its_changes_reach_the_declared_share`,
  `every_build_renews_the_mean_and_each_centroid_from_its_members`
- Every slot of an index has its short code, and so has every block written after the first build.
  `a_ivf_keeps_a_code_of_every_slot_and_measures_its_width`, `sealing_after_a_ivf_keeps_a_code_of_every_slot`
- A statement reads one index whole, also from another process and after a reopen.
  `a_reader_sees_one_ivf_whole_while_the_writer_builds_and_switches`, `a_new_process_searches_a_built_ivf_at_once`,
  `an_ivf_is_there_after_close_and_reopen`

**Room and work**

- A search and a build stay under the memory limit. A step without room is written down and the old index
  serves; a commit without room changes nothing. `an_indexed_search_and_a_build_stay_under_the_limit`,
  `a_cycle_under_a_tight_limit_records_the_stall_and_the_old_ivf_serves`,
  `a_commit_with_no_room_for_its_vector_records_changes_nothing`,
  `a_search_with_no_room_for_its_codes_is_refused_by_the_memory_limit`
- A partition is there exactly while a row that a search may find is in it, and `MAX_PARTITIONS` counts those alone.
  An emptied one leaves no index behind. `vector_partition_limit_counts_and_refuses`,
  `the_partition_cap_counts_live_partitions_while_a_reader_holds_an_earlier_state`,
  `a_partition_that_empties_leaves_no_record_of_its_ivf_or_its_build`
- Inspection and `EXPLAIN` read no block and change nothing.
  `inspection_and_explain_read_no_block_and_change_nothing`, `show_vector_indexes_describes_every_vector_column`,
  `show_vector_partitions_lists_partitions_by_key_with_limit_and_offset`,
  `explain_names_how_each_partition_is_searched`, `a_cursor_page_reads_its_own_rows`
- A column declared `SQ8` keeps each number in one byte, gives back what it keeps, and ranks by it.
  `a_reduced_column_keeps_the_nearest_one_byte_vector`, `exact_on_a_reduced_column_ranks_by_the_kept_vectors`,
  `a_reduced_column_is_grouped_and_searched_as_any_other`
- A `PURGE` of twice as many vectors costs at most 2.5 times as much. The workloads
  `vector_purge_small` and `vector_purge_large` of `benches/instruction_count/statement_cost.rs`
