# contextdb 2

This workspace contains the contextdb library (`crates/contextdb/`) and SQL shell
(`crates/contextdb-cli/`). Both use `contextdb-redb`, a storage library based on redb 5.0.0.
The fork is tested in [its own repository](https://github.com/context-graph-ai/redb)
and pinned by commit in `crates/contextdb/Cargo.toml`. The [library guide](crates/contextdb/README.md)
covers SQL, the Rust API, and the shell.

Every command below is run from the repository root. Pull requests go to the `dev` branch, where
`.github/workflows/check.yml` owns the complete hosted check. The commands below are
the local core; hosted jobs also check that every public item the storage library adds has a
caller in the store module, rustdoc, code/test counts and instruction cost. Tests run on Linux x86-64, Linux ARM64 and macOS;
format, lint and the oldest-Rust check run on Linux.

## The whole check

Tests run under [cargo-nextest](https://nexte.st), which stops a test that hangs and names it;
install it once with `cargo install cargo-nextest --version 0.9.138 --locked`.

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo nextest run --workspace --locked
cargo test --workspace --locked --doc
cargo +1.90 check --workspace --locked
```

The last line checks the oldest Rust the packages declare (`rustup toolchain install 1.90`
first). The workflow prints the lines of shipped code. It refuses a shipped file longer
than 1,500 lines, a test-only name in shipped code, an ignored test and an `allow` attribute
beyond the eleven `AGENTS.md` names. `AGENTS.md` says how a change is made so that these hold.

## Hosted checks

The lint job also runs:

```sh
./scripts/fork-entry-points.sh
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --locked --no-deps
```

The workflow also checks file lengths, test-only names, ignored tests, allow attributes and
named documentation guards. The 1,500-line file limit covers the two workspace members' source
trees, excluding `tests.rs`.

The default nextest filter in `.config/nextest.toml` leaves out 17 terms: the million-row
load and the million-row append, the 100,000- and million-sighting scale tests, the whole
`performance_bars` binary, every `streaming::` and every `at_the_cap::` test, the two damage
tables of `store::tests` and `schema::tests`, the standalone `DELETE` membership comparison, the
test that verifies `PURGE` leaves no copy in either commit slot, the same-rows size test, the
vector-build kill test, the event-route kill test, the two bound tests of `bound_find.rs` and
the auto-over-ten-thousand test of `vectors_index.rs`. On each pull request the `release` job
runs all of them in release mode except the million-row append and the million-sighting test,
which no hosted job runs; run those with `--cargo-profile release --profile release`. A
manually dispatched run adds 16 mutation shards. The default command alone does not exercise
these jobs. Read `.config/nextest.toml` and the `release` job for their exact filters.

On each push to `dev`, `main` or `v2` and on each pull request, the `release` job also
compares instructions per consumer statement, using each revision's own `measure` example. A
pull request is compared with its merge base. A push is compared with the newest commit
beneath it whose own push passed the whole check, so a refused rise stays refused in the
next push. When none passed, it is compared with the commit that stood on the branch before,
and a new branch with the commit where it left `dev`. When that is the pushed commit itself,
the job says `nothing to compare with` and fails. A push to another branch is compared once
it has a pull request. A workload that the base does not have, or a base without the
`measure` example, cannot be compared: the job names those workloads and passes them. To see
how far two counts of one commit differ, run `python3 scripts/ci-local.py --only release
--base HEAD`. Removing a workload fails. A rise above 2% fails unless a commit subject or
body contains a line beginning `cost: <workload> +<change>% <reason>`, where `<change>` is
within one percentage point of the measured change, either way, because two counts of one
commit differ a little: for a measured 4.3%, `+4.5%` is accepted and `+3.0%` is not. Use the
measured workload name and explain the cause; the line records an accepted cost, not a
fabricated allowance. The complete base/head measurement procedure is the `release` job in
[the workflow](.github/workflows/check.yml); run it when changing statement cost. Two
scripts test the comparison, and the workflow runs both: `scripts/test_statement_cost.py`
its base and its verdict, `scripts/test_measure_writes.py` the two workloads that write.
Each job has its own timeout; the workflow does not promise a total duration.

## One test

```sh
cargo nextest run -p contextdb a_fresh_store_is_one_folder_and_works_with_no_configuration
```

The Rust tests of the library are in `crates/contextdb/tests/`, the ones that kill a process in
`crates/contextdb/tests/crash/`, and the program's in `crates/contextdb-cli/tests/`. A test uses only what a
user of the library or the program has.

## One SQL script

A script in `crates/contextdb/tests/sql/` is statements with the output expected of each; the format is
described at the top of `crates/contextdb/tests/sql.rs`. One test runs them all. To run one file:

```sh
SQL_SCRIPT=keys.sql cargo test -p contextdb --test sql
```

To rewrite the expected output of the scripts from what the engine now answers, then read the
diff before committing it:

```sh
UPDATE_EXPECTED=1 cargo test -p contextdb --test sql
```

## Measurements

`./scripts/numbers.sh` prints the numbers in the library's README for the commit it is run at. It only
measures: it never passes or fails, and the check does not run it.

The lines about vector search are taken by the programs in `crates/contextdb/examples/`, the generated
vectors always and the groups of lines about real search passages only on data given in the
environment variables named at the head of the script (without them each of those lines prints
`unavailable`). Every time of a search is taken by one thread, in a read session under the memory
limit that a line of the output states; `NUMBERS_LARGE=1` adds five million generated vectors and
takes the better part of an hour. Run it on a machine that is doing nothing else.
