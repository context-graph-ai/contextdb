# reader: sessions that only read

## What it does

A `ReadSession` reads a store, in the same process or in another one while the writer goes on. It has its own memory
limit, and limits on rows, bytes, work and time. A `Cursor` gives an answer page by page. `writer_sock.rs` carries
requests of a program from one process to another; the engine does not look into them.

## What it never does

- It never changes anything the writer stored.
- It has no read path of its own. It asks `query`, through the same gateway as the writer does.

## Where a change goes

| You change | File | Test in `crates/contextdb/tests/` |
|---|---|---|
| the options of a session, and how it opens | `session.rs` | `behaviour/readers/sessions.rs` |
| cursors | `cursor.rs` | `behaviour/readers/cursors.rs`, `operation_counts/readers/cursors.rs` |
| the limits, progress and cancel of one read | not here: `query/read_limits.rs` | `limits/readers/session_limits.rs`, `behaviour/readers/progress.rs` |
| older versions of a row | `row_versions.rs` | `behaviour/row_versions.rs`, `behaviour/history.rs` |
| requests between processes | `writer_sock.rs` | `behaviour/channel.rs` |

## What must stay true

**Sessions**

- A reader in another process reads while the writer commits, and still answers after the writer is killed and
  started again. `a_reader_in_another_process_reads_while_the_writer_commits`,
  `a_reader_keeps_answering_when_the_writer_is_killed_and_follows_the_restarted_writer`
- The limits on result, work and memory allow exactly their value and refuse one more. A read on the writer has none
  of these limits; only its `MEMORY_LIMIT` holds. `each_read_limit_refuses_by_name`
- A session reads only the tables it is allowed, also through a rank policy, and lists only those. A narrowed
  session is told no count of the whole store. `each_read_limit_refuses_by_name`,
  `tables_read_names_the_tables_inside_the_statement_plan`,
  `a_narrowed_reader_is_told_the_same_whatever_is_done_to_rows_it_may_not_see`
- `into_one_moment` keeps one moment through updates, deletes and a reopen of the writer, until a write needs the
  disk space. `a_write_at_the_disk_limit_ends_a_session_held_at_one_moment_and_goes_in`. Each cursor holds the
  moment on its own. `a_cursor_nobody_fetches_again_lets_go_of_its_commit_at_its_limit_or_a_purge`,
  `a_pinned_moment_survives_changes_and_reopen_under_the_handles_memory_cap`

**Cursors**

- A cursor over a table reads each page once, gives back the memory of pages it has delivered, and keeps its moment
  while the writer changes and restarts, until a write needs the disk space. `a_cursor_page_reads_its_own_rows`
- A fetch keeps to the limits on bytes, work and time. Asking for too many rows keeps the place. A final refusal is
  told once, every later fetch is empty, and the session goes on.
  `a_cursor_nobody_fetches_again_lets_go_of_its_commit_at_its_limit_or_a_purge`,
  `a_cursor_holds_one_reader_file_until_it_ends`, `a_cursor_page_reads_its_own_rows`

**Requests between processes**

- Four listeners carry them without holding up a commit. They reach the writer also when the path of the store is
  very long. A failure keeps its kind. Close and drop let the handler go, from any thread, and never wait for
  themselves. `a_request_is_answered_between_two_processes`, `each_way_a_request_fails_has_its_kind`,
  `a_two_hundred_character_store_path_reaches_the_writer`
