# How a change is proved

Read this before you change what the library does, and before you write a test.

## Choose the proof by what could go wrong

| What could go wrong | Its proof |
|---|---|
| A wrong answer, a missing refusal, a row shown to someone who may not see it | a test in `behaviour/`; plain SQL is a script in `sql/` with its expected output |
| Committed data is lost or half written after a kill, a failed write or a damaged file | a test in `crash/`, which kills a process and opens the store again |
| More memory or disk is used than the limit allows | a test in `limits/` |
| More rows or bytes are read or written than needed | a test in `operation_counts/` |
| A statement needs more processor instructions than before | [`benches/instruction_count/`](../benches/README.md); add a workload when no listed statement goes through the changed code |
| It goes wrong only when threads take their steps in a certain order | a model: read [`models/AGENTS.md`](../../../models/AGENTS.md) |

One change often needs more than one of these. A new way to store something needs `behaviour/` and
`crash/` at least.

## What makes it proof

- **It fails without the change.** Run a new test against the code as it was, and see it fail for the
  reason you expect. A test that has never failed shows nothing.
- **It asks for the promise, not for today's output.** Write down what a user is entitled to, then what
  the code gives.
- **It tries the refusals too:** no access, no memory, a full disk, a cancel, a value too large.
- **It holds one promise, and its name is that promise.** Two tests of one promise are merged.
- **An existing test changes only when its promise changed:** a user is now entitled to something else.
  Say so in one sentence of the pull request; whoever merges it decides. Never loosen one to let a change pass.

As a second look after the merge, `mutation.yml` makes deliberate mistakes in the changed lines and
names each one that no test noticed. Each is a missing test. No pull request waits for it.

## Write it like this

- It goes through a public call of the library or through the built program, never an inner item. An inner
  test, in a file named `tests.rs` under `src/`, exists only for pure arithmetic or for bytes damaged on
  disk that no public call can write.
- It asserts states, values, error kinds and counts. It never decides by elapsed time and never sleeps
  to wait: it waits for an event that a process announces, or reads a count.
- Its data is fixed, and it has its own store folder (`support::folder` in `support/mod.rs`). Tests that
  share a setup share a function in `support/`.
- Nothing is retried and no test is ignored. A test that fails now and then has a fault, or has found one.
- It takes about a second. Most of what a test proves at a million rows also shows at a thousand,
  because it counts the work.
- A test whose fault shows only at a large size, or only after many kills, goes into the default filter of
  `.config/nextest.toml`, with the reason. That filter is the one list of slow tests. A
  pull request runs them on Linux, and `slow-tests.yml` on all three systems after the change lands.

Run one test, one script, or the slow ones, from the root of the repository:

```sh
cargo nextest run -p contextdb a_fresh_store_is_one_folder_and_works_with_no_configuration
SQL_SCRIPT=keys.sql cargo test -p contextdb --test behaviour every_script_gives_its_expected_output
cargo nextest run --workspace --locked --cargo-profile release --ignore-default-filter -E 'not default()'
```
