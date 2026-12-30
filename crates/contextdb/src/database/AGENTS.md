# database: the handle a program holds

## What it does

`Database` opens a store for writing, starts the worker, gives out transactions, connects the code of sinks and closes
again. `scoped.rs` makes handles that see less. Most calls hand their work on to another module at once.

## What it never does

- It holds no logic of a read or a write. That is in `commit`, `query` and `stage`. Only what an administrator does
  with sinks, schedules, `VACUUM` and the store id is carried out here.
- It has no second way to commit.
- A narrowed handle is refused what tells of the whole store: jobs, `verify`, `export_snapshot`, event reports. It
  may read the names and declarations of tables.

## Where a change goes

| You change | File | Test in `crates/contextdb/tests/` |
|---|---|---|
| a new public call | the module that owns the work does it, `mod.rs` offers it, `src/lib.rs` exports it, and the crate's [`README.md`](../../README.md) describes it | a test in `behaviour/` |
| opening, making, closing a store | `open.rs` | `behaviour/store.rs`, `behaviour/writer_wait.rs` |
| handles that see less | `scoped.rs`. Who sees what is decided in `query/row_visibility.rs` | `behaviour/visibility/` |
| connecting a sink, moving its place | `events.rs`. The call to its code is in `maintenance` | `behaviour/events/sinks.rs` |
| which statements only an administrator may run | `Plan::admin_only` in `sql/plan.rs` | `behaviour/visibility/rows.rs` |

## What must stay true

- A snapshot is a store of its own, with a new id and every kind of record, but without `identity.key`. When a
  `PURGE` erases rows meanwhile, the copy starts over.
  `store_identity_survives_reopen_and_backup_but_export_and_regeneration_are_distinct`,
  `a_purge_while_a_copy_is_filled_does_not_wait_and_the_copy_starts_over`, It never writes over something that is
  there. `an_exported_snapshot_opens_and_answers_as_its_source_did`
- What a handle may see and write is held in [`query`](../query/AGENTS.md), and what a commit does in
  [`commit`](../commit/AGENTS.md).
