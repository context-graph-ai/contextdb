# sql: from text to a plan

## What it does
It reads the text of a statement (`parser/`, by the grammar in `grammar.pest`), makes a `Statement` of it
(`ast.rs`), and refuses what no table could make right (`planner.rs`). What passes is the `Plan` that `schema`,
`stage` and `query` take.

## What it never does

- It never touches the store and never knows what a table holds. Whether a column exists is asked in `schema` or
  `query`.
- It never lets a form through that only a later version has. The parser refuses it by name, before any table is
  looked up.

## Where a change goes

| You change | File | Test in `crates/contextdb/tests/` |
|---|---|---|
| a new statement or clause | `grammar.pest`, the file for it in `parser/`, and its type in `ast.rs`. Take its first words out of the grammar's list of what a later version reads. Its help is in `src/user_texts.rs`, and the syntax list of the README repeats it | a script in `sql/` |
| a clause of `CREATE TABLE`, `CREATE INDEX`, a sink, a route, a trigger or a schedule | `parser/ddl.rs`; of `ALTER TABLE`: `parser/alter.rs`. What it means is in `schema` | `behaviour/declarations.rs`, a script in `sql/` |
| a clause of a `SELECT` | `parser/select.rs`; a graph pattern: `parser/graph.rs`. `query` runs it | a script in `sql/` |
| an operator, or which binds first | `parser/expr.rs`; its value is worked out in `query/expression.rs` | `sql/expressions.sql` |
| a refusal that needs no table | `planner.rs` | `sql/refusals.sql` |
| the plans kept for statements that come again | `plan.rs` | `src/database/tests.rs` |

## What must stay true

- A `SELECT` or a write that comes again is not parsed again while its plan is kept.
  `a_kept_plan_is_returned_without_parsing_its_text_again`
