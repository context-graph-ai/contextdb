# memory: counts what others are about to take, and says no first

## What it does

A session has one limit, and one `Quota` that counts towards it. Whoever is about to take memory that grows with the
data asks for a `Lease` of that many bytes first. If it does not fit, the answer is `MemoryLimitExceeded` and nothing
was taken. A lease that is dropped gives its bytes back. The opening of [`mod.rs`](mod.rs) explains all of it.

**For every other module:** memory that grows with data is never taken without a lease.

## What it never does

- It takes no memory for another module, except where `Lease::reserve` grows the list of its caller, once it is
  counted.
- It runs no job. When memory comes back, it only wakes the worker, and only while a job waits for it.

## Where a change goes

| You change | File | Test in `crates/contextdb/tests/` |
|---|---|---|
| how the limit is shared out: page cache, plan cache, statements | `mod.rs` | `limits/memory.rs`, `limits/readers/session_limits.rs` |
| what wakes when memory comes back | `limit.rs` | `limits/background_jobs.rs`, and the models |
| how much background jobs may fill | not here: `background` in `src/policy.rs` | `limits/background_jobs.rs` |
| what a statement does when memory runs short | not here: `query/spill.rs` moves its rows to disk | `limits/queries.rs` |

## What must stay true

- A writer that declares no limit uses a quarter of the memory its process may use, a container's limit included, or
  2 GiB when that is not known. `a_process_allowed_32_mib_gets_the_floor_as_its_default`, `UNLIMITED` survives
  reopen, and both caches stay counted. `a_declared_limit_survives_reopen_however_it_was_set`,
  `each_read_limit_refuses_by_name`
- The limit holds for loading, for removal in parts and for delivery, and a failure at any point leaves whole
  commits and whole erasures. `a_million_rows_load_and_scan_under_64_mib`,
  `plain_streaming_keeps_memory_atomicity_and_erasure`, `followers_streaming_keeps_memory_atomicity_and_erasure`,
  `vectors_streaming_keeps_memory_atomicity_and_erasure`, `queue_streaming_keeps_memory_atomicity_and_erasure`,
  `purge_in_streaming_keeps_memory_atomicity_and_erasure`,
  `purge_not_in_streaming_keeps_memory_atomicity_and_erasure`,
  `delete_in_streaming_keeps_memory_atomicity_and_erasure`,
  `delete_not_in_streaming_keeps_memory_atomicity_and_erasure`,
  `delete_route_streaming_keeps_memory_atomicity_and_erasure`,
  `delete_parent_streaming_keeps_memory_atomicity_and_erasure`,
  `purge_text_in_streaming_keeps_memory_atomicity_and_erasure`,
  `delivery_part_0_streaming_keeps_memory_atomicity_and_erasure`,
  `delivery_part_1_streaming_keeps_memory_atomicity_and_erasure`,
  `delivery_part_2_streaming_keeps_memory_atomicity_and_erasure`,
  `delivery_part_3_streaming_keeps_memory_atomicity_and_erasure`
