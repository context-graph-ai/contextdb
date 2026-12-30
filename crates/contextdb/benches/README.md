# Benchmarks

| Folder | Purpose | Runs |
|---|---|---|
| `instruction_count/` | Counts the processor instructions of a fixed list of SQL statements, with Cachegrind, and fails when one rises by more than 2%. | In CI, on every pull request and every push to `dev`, `main` or `v2` |
| `speed/` | Measures time, memory and disk use. Prints figures; does not pass or fail. | Manually |
| `soak/` | Writes to a store for 24 hours and fails if it does not stay level. | Manually |
| `support/` | Code shared by the benchmarks. | |

CI runs only `instruction_count/`. The others are checked for compile errors and lints, but not run.

## Instruction counts: `instruction_count/`

This check catches a change that makes a statement slower. It counts processor instructions rather
than time, because the speed of a hosted machine varies from run to run, while the number of
instructions a statement takes barely does.

`statement_cost.rs` runs one statement from a fixed list, such as a lookup by key, an insert, or a
word search. `scripts/statement-cost.sh` builds that program twice, from the code before the change
and from the code after it, and runs each statement under
[Cachegrind](https://valgrind.org/docs/manual/cg-manual.html), the Valgrind tool that counts the
instructions a program executes. The cost of opening the store is subtracted. The check fails when:

- a statement takes over 2% more instructions than before the change;
- a statement with a fixed ceiling passes it;
- a purge or an expiry over twice the rows takes over 2.5 times the instructions; or
- a statement was removed from the list.

An instruction count does not show time spent waiting for the disk or for a lock. Those are
measured by `speed/`.

To run the check locally, from the root of the repository:

```sh
python3 scripts/ci-local.py --only instruction-count
```

This requires Linux with systemd, valgrind, jq and gh. It compares the working tree, including
uncommitted changes to tracked files, with the commit where it left `dev`, `main` or `v2`,
whichever is nearest.

If a statement exceeds the limit, make it cheaper, or explain the increase on a line of the commit
message: `cost: <statement> +<change>% <reason>`.

## Speed: `speed/`

| Benchmark | Measures |
|---|---|
| `access_rights` | the same read with and without access rights |
| `commit` | saving one row at a time |
| `graph` | adding edges to a graph that does not allow cycles |
| `import` | loading many rows: rate, memory and store size |
| `key_lookup` | finding rows by an exact text |
| `large_sorts` | sorts and groups that do not fit in memory |
| `open_store` | opening a large store, after a clean close and after a kill |
| `sinks` | event delivery to sinks, and its effect on the writer |
| `vector_search` | vector search as the store grows and during writes |
| `word_search` | full-text search and ranking, and writes with a word index |

To run one benchmark:

```sh
cargo bench -p contextdb --bench commit -- synced 1000 /tmp/commits
```

Use absolute paths: `cargo bench` runs in this crate's folder. The arguments of each benchmark are
described at the top of its file. To run all of them, use `./scripts/numbers.sh`. Run benchmarks on
an otherwise idle machine.

## Soak test: `soak/`

`camera_day` writes 500 rows a second for 24 hours while old rows expire:

```sh
cargo bench -p contextdb --bench camera_day -- 500 86400 /tmp/camera
```

It prints `passed`, or lists what did not hold and exits with an error. The limits are described at
the top of the file. A run shorter than 4,800 seconds prints its figures without a verdict.

## Adding a benchmark

Every promised speed or size needs a test in `tests/` that counts the work done, such as rows read
or bytes written. A benchmark does not replace that test.

- **`instruction_count/`**: for a new kind of statement, or a new way of executing an existing one. Add it to
  `statements` in `statement_cost.rs`. Keep it short, and do not measure time: timings on hosted
  machines vary too much to compare.
- **`speed/`**: for a time or size worth publishing, or worth comparing before and after a change.
  Extend the existing benchmark for that feature, or add a file named after the feature, and add
  the command to `scripts/numbers.sh`.
- **`soak/`**: for problems that appear only after hours of running, such as a memory leak. A soak
  test must pass or fail on its own. If a test with a simulated clock can show the problem, write
  that test instead.

Register a new file as a `[[bench]]` in `crates/contextdb/Cargo.toml`.
