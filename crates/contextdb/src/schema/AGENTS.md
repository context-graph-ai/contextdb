# schema: what the user declared

## What it does

It checks what a `CREATE`, `ALTER` or `DROP` says, stores it and prints it back. From the declaration of a table it
works out its `Rules` once: references, the Context, label and access columns, what may not change, what follows. The
`Catalog` holds all tables, and every other module looks them up there.

## What it never does

- It never changes a row. `stage` holds a write to the rules that are worked out here.
- It never works a rule out twice. Another module reads `Table::rules` or `Table::meta`, not the text of a
  declaration. Only `events/erase.rs` reads a saved `ALTER TABLE` again, to follow a column that was renamed.

## Where a change goes

| You change | File | Test in `crates/contextdb/tests/` |
|---|---|---|
| a new option of a table or a column | `sql` reads it. Here: `check.rs` checks it, `rules.rs` works it out, `record.rs` stores it, `render.rs` prints it back. An option that nothing acts on yet stays in `meta` | `behaviour/declarations.rs`, a script in `sql/` |
| a clause of a `VECTOR` column | `vector_column.rs`, also for the number that holds when the clause is not given | `behaviour/vectors/statements.rs` |
| `ALTER TABLE`, `DROP TABLE`, `DROP INDEX` | `alter.rs`. What would be left without its table is refused there, by name | `behaviour/alter.rs`, `sql/alter_table.sql` |
| what a trigger, sink, event type or route needs | `dependencies.rs` | `behaviour/declared.rs` |
| a stored function | `function.rs` | `sql/functions.sql` |
| whether a definition given at open is new, the same or different | `define.rs`; `commit/definitions.rs` applies it | `behaviour/definitions.rs` |

## What must stay true

- A declaration is printed back as text that declares the same again. One that is refused says why and declares
  nothing. `every_clause_a_table_may_declare_is_printed_back_and_declares_the_same_table_again`,
  `a_rank_policy_finds_the_column_it_joins_by_one_rule_or_is_refused`,
  `a_name_without_quotes_is_stored_in_lower_case_and_a_quoted_name_as_written`, `table_meta_gives_each_tables_rules`
- A second `CREATE TABLE` of a name changes nothing (`sql/declarations.sql`).
  `a_key_of_2704_bytes_is_stored_and_one_of_2705_is_refused_by_name`,
  `a_unique_refusal_names_the_table_and_every_column_of_the_rule`
- `ALTER TABLE` leaves the values of every other column in place. An added column reads its default from older rows.
  The bytes of a dropped column leave the store. A refused change names what depends on it. The number of a dropped
  table is never used again. `dropping_a_column_never_shifts_what_the_other_columns_hold`,
  `an_added_column_reads_its_default_from_a_row_written_before_it`, `a_dropped_columns_bytes_leave_the_store`,
  `each_dependent_refusal_names_what_depends_and_changes_nothing`,
  `an_alter_or_a_drop_in_a_transaction_takes_hold_when_it_commits`,
  `an_altered_table_is_printed_as_what_it_now_declares`,
  `dropping_a_vector_column_leaves_no_record_of_any_kind_for_it`
- Declared events survive reopen and are committed in the order the author wrote. `DROP TABLE` takes the triggers,
  event types and routes of the table with it. `declared_events_and_a_create_tables_table_are_read_from_the_store`,
  `a_transaction_that_declares_a_table_may_not_also_write_rows`
