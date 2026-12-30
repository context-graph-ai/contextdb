# erase: `PURGE`, and a `DELETE` on its own

## What it does

It removes many rows in one standalone statement. It chooses all of them from one first view, then writes in bounded
parts through the one commit function. A `PURGE` leaves nothing of a row: not its older versions, its vectors, its
words, or its earlier saved events. Only its primary key is told, in the `PURGE` event that a route may ask for.

## What it never does

- It never commits any other way.
- It never runs inside a transaction.
- It never takes a row that the handle may not see, nor tells of one.

## Where a change goes

| You change | File | Test in `crates/contextdb/tests/` |
|---|---|---|
| which rows go, and in which order | `mod.rs` | `behaviour/purge.rs`, `behaviour/purge_orders.rs` |
| **a new place where a value of a row can stand** | the module that owns it gives the call that erases it, and `commit/purge.rs` makes that call | `crash/purge.rs`, which looks for the bytes in the files |
| what happens to readers of the old state | `commit/purge.rs` | `behaviour/readers/sessions.rs` |

## What must stay true

- A `PURGE` erases the rows, everything worked out from their vectors and the contents of their events, also after a
  kill. Erased partitions leave the job reports. It is refused inside a transaction.
  `a_purge_leaves_no_copy_in_either_commit_slot`, `purge_erases_a_partition_from_the_maintenance_report`,
  `a_refused_statement_changes_nothing_and_leaves_the_transaction_usable`
- It also erases the events and kept versions of rows that were deleted earlier, when its condition selects them,
  and follows `FOLLOWS PARENT PURGE` through every generation.
  `a_purge_erases_what_rows_deleted_earlier_left_behind_that_it_selects`,
  `a_purge_follows_every_generation_and_every_clause`,
  `a_purge_follows_each_value_no_row_holds_and_reads_only_the_keys_it_names`
- Before it is saved, it ends every older read, cursor and session with `AuthoritativeErasure`; when it cannot, it
  is not saved. `a_purge_that_cannot_end_a_reader_is_refused_and_has_erased_nothing`, The next statement of the
  session sees the new state. `a_purge_cuts_off_a_reader_holding_an_older_view`
- A long list in its condition (`IN (SELECT ..)`) keeps its index when it goes to `spill/`, so the work grows with
  the rows and no faster. `an_indexed_transaction_update_reads_in_proportion_to_its_rows`
- A `PURGE` of twice as many rows costs at most 2.5 times the instructions. That is held by
  [`benches/instruction_count/`](../../benches/README.md).
