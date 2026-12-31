# stage: applies a write and holds it to the rules

## What it does

It applies `INSERT`, `UPDATE` and `DELETE` to the `ChangeSet` of a transaction, and checks every rule a table can
declare. It keeps the index entries and the counts, and moves the rows that follow a change (`PROPAGATE`).

## What it never does

- It never works out by itself which rows a `WHERE` means. `query` gives it those (`batch_for_write`,
  `walk_for_write`). For a rule it asks `RawSearch`, or looks up a key.
- It never writes a row without asking `Visible` whether this handle may. See
  [`query/gateway.rs`](../query/gateway.rs).
- It never commits, and never answers a query. It gives back how many rows changed.

## Where a change goes

| You change | File | Test in `crates/contextdb/tests/` |
|---|---|---|
| a rule that one row alone can break | `rules.rs`; column types, `NOT NULL`, keys and `UNIQUE`: `mod.rs` | `behaviour/rules.rs` |
| a rule that only the whole transaction can answer, such as a reference | `commit.rs` | `behaviour/transactions.rs` |
| a rule that another commit can break, such as a `UNIQUE` value or a cycle | one function: `taken()` in `mod.rs`, `acyclic()` in `rules.rs`. The statement asks it, and `commit.rs` asks the same function again when another commit came in between | `behaviour/rules.rs`, `behaviour/transactions.rs` |
| rows that follow another row | `propagate.rs` | `behaviour/propagation.rs` |
| a kept count | `maintained_count.rs` | `behaviour/kept_counts.rs`, `operation_counts/kept_counts.rs` |

A write that is refused gives an `Error` of its own kind; its text goes in `src/user_texts.rs`.

## What must stay true

- The rules of a table hold for every write: an `IMMUTABLE` row or column is never changed (only a vector may still
  be set in such a row), a state moves only along its arrows, no row is left under a parent that is gone, a `DAG`
  never closes a cycle. `an_immutable_refusal_names_the_table_or_the_column_and_changes_nothing`,
  `a_state_refusal_names_the_table_the_column_and_both_states`,
  `a_reference_is_checked_when_its_transaction_commits_and_a_refused_commit_leaves_nothing`,
  `a_parent_is_not_removed_or_given_another_key_under_a_row_that_names_it`,
  `a_cycle_is_refused_by_the_statement_and_by_the_commit_that_would_close_it`,
  `a_table_another_table_references_is_not_dropped_until_the_reference_is_gone`
- Rows follow a change inside its statement, are undone with it, go no deeper than `MAX DEPTH`, and one that the
  handle may not write refuses the statement.
  `rows_follow_inside_the_statement_and_are_seen_and_undone_with_its_transaction`,
  `an_aborting_propagation_names_its_table_and_undoes_its_statement_and_no_other`,
  `max_depth_reaches_rows_at_most_that_many_edges_from_the_changed_row`,
  `a_follower_the_handle_may_not_write_refuses_the_statement_by_kind_and_nothing_changes`
- An append does not read the rows stored before it. `an_append_does_not_read_the_rows_stored_before_it`,
  `an_append_does_not_read_the_rows_stored_before_it_at_a_million_rows`
