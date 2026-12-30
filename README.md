# contextdb 2

This workspace contains the contextdb library (`crates/contextdb/`) and SQL shell
(`crates/contextdb-cli/`). Both use `contextdb-redb`, a storage library based on redb.
The fork is tested in [its own repository](https://github.com/context-graph-ai/redb)
and pinned by commit in `crates/contextdb/Cargo.toml`. The [library guide](crates/contextdb/README.md)
covers SQL, the Rust API, and the shell.

Every command below is run from the repository root. Pull requests go to the `dev` branch, where
`.github/workflows/ci.yml` and `.github/workflows/models.yml` are the complete hosted check. The commands below are
the local core; hosted jobs also check that every public item the storage library adds has a
caller in the store module, rustdoc, code/test counts and instruction cost. Tests run on Linux x86-64, Linux ARM64 and macOS;
format, lint, the oldest-Rust check and the instruction count run on Linux.

## The whole check

On a Linux machine with systemd, one command runs the Linux part of the hosted check, each job
limited to the processors and memory of a hosted machine:

```sh
python3 scripts/ci-local.py
```

It reads the workflow each time, so it runs what GitHub runs, and its last line names the jobs that
do not run there: the tests on macOS and on Linux on ARM. [`scripts/README.md`](scripts/README.md)
says what it needs. By hand:

Tests run under [cargo-nextest](https://nexte.st), which stops a test that hangs and names it;
install it once with `cargo install cargo-nextest --locked`.

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo nextest run --workspace --locked
cargo test --workspace --locked --doc
./scripts/minimum-rust.sh
```

The last line checks the oldest Rust that `Cargo.toml` names. The workflow prints the lines of shipped code and of tests. It refuses a shipped file longer
than 1,500 lines, a test-only name in shipped code, an ignored test and an `allow` attribute
beyond the thirteen places that need one. Each check runs whatever the ones before it gave.
`AGENTS.md` says how a change is made so that these hold.

## Hosted checks

[`.github/GATES.md`](.github/GATES.md) says what runs when, from a pull request to a release.

The top of [`ci.yml`](.github/workflows/ci.yml) lists what each job protects and how. The `test`
job runs the folders of `crates/contextdb/tests/` as separate steps, so a failure says which kind
of promise broke. The `lint` job also runs:

```sh
./scripts/fork-entry-points.sh
./scripts/code-rules.sh    # lists the rules; give it the names of those to check
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --locked --no-deps
```

The `test` job also checks that no test is ignored and that every test a page names exists. The 1,500-line file limit covers the two workspace members' source
trees, excluding `tests.rs`.

The default filter in `.config/nextest.toml` leaves out the tests that take long. This runs
exactly those:

```sh
cargo nextest run --workspace --locked --cargo-profile release --ignore-default-filter -E 'not default()'
```

A pull request runs all but two of them on Linux. `.github/workflows/slow-tests.yml` runs them all on
the three systems after each push to `dev` or `v2`, and every night on `dev`.

On each pull request and push, `.github/workflows/models.yml` checks the models of the parts that
depend on the order in which threads run. [`models/README.md`](models/README.md) says what they
answer and how to run them.

After each push to `dev` or `v2`, `.github/workflows/mutation.yml` puts deliberate mistakes into
the lines of that push, in 16 parts; nobody waits for it. Its job `mutations` lists the mistakes
that no test noticed, and fails when there is one or a part did not finish.

On each push to `dev`, `main` or `v2` and on each pull request, the `instruction-count` job
compares instructions per consumer statement, using each revision's own `benches/instruction_count/statement_cost.rs`. A
pull request is compared with its merge base. A push is compared with the newest commit
beneath it whose own push passed the whole check, so a refused rise stays refused in the
next push. When none passed, it is compared with the commit that stood on the branch before,
and a new branch with the commit where it left `dev`. When that is the pushed commit itself,
the job says `nothing to compare with` and fails. A push to another branch is compared once
it has a pull request. A workload that the base does not have, or a base without
that program, cannot be compared: the job names those workloads and passes them. To see
how far two counts of one commit differ, run `python3 scripts/ci-local.py --only instruction-count
--base HEAD`. Removing a workload fails. A rise above 2% fails unless a commit subject or
body contains a line beginning `cost: <workload> +<change>% <reason>`, where `<change>` is
within one percentage point of the measured change, either way, because two counts of one
commit differ a little: for a measured 4.3%, `+4.5%` is accepted and `+3.0%` is not. Use the
measured workload name and explain the cause; the line records an accepted cost, not a
fabricated allowance. The complete base/head measurement procedure is
[`scripts/statement-cost.sh`](scripts/statement-cost.sh); run it when changing statement cost. Two
scripts test the comparison, and the workflow runs both: `scripts/test_statement_cost.py`
its base and its verdict, `scripts/test_statement_cost_writes.py` the two workloads that write.
Each job has its own timeout; the workflow does not promise a total duration.

## One test

```sh
cargo nextest run -p contextdb a_fresh_store_is_one_folder_and_works_with_no_configuration
```

The Rust tests of the library are in `crates/contextdb/tests/`, one folder for each kind of promise:

| Folder | What its tests hold |
|---|---|
| `behaviour/` | The right answer, and the right refusal. |
| `operation_counts/` | How much work an operation does: rows read, vectors compared, bytes and pages read or written. No test here reads a clock. |
| `limits/` | Memory and disk stay within what is promised. |
| `crash/` | A kill, a failed write or a damaged file loses nothing that was committed, and damage is reported as damage. |

Each folder is one test program, so `cargo nextest run -p contextdb --test limits` runs one kind. A
feature whose tests are of several kinds has a file of the same name in each folder. `support/` is
code the tests share, `sql/` holds the SQL scripts, and `fixtures/` and `docs/` hold fixed data.

The program's tests are in `crates/contextdb-cli/tests/`. A test uses only what a user of the library
or the program has.

## One SQL script

A script in `crates/contextdb/tests/sql/` is statements with the output expected of each; the format is
described at the top of `crates/contextdb/tests/behaviour/sql.rs`. One test runs them all. To run one file:

```sh
SQL_SCRIPT=keys.sql cargo test -p contextdb --test behaviour every_script_gives_its_expected_output
```

To rewrite the expected output of the scripts from what the engine now answers, then read the
diff before committing it:

```sh
UPDATE_EXPECTED=1 cargo test -p contextdb --test behaviour every_script_gives_its_expected_output
```

## Measurements

`./scripts/numbers.sh` prints the numbers in the library's README for the commit it is run at. It only
measures: it never passes or fails, and the check does not run it.

The benchmarks are in [`crates/contextdb/benches/`](crates/contextdb/benches/README.md). The script
runs those in `speed/`. Vector search is always measured on generated vectors. The lines about real
search passages need data named in the environment variables listed at the head of the script
(without it each of those lines prints `unavailable`). Every time of a search is taken by one thread, in a read session under the memory
limit that a line of the output states; `NUMBERS_LARGE=1` adds five million generated vectors and
takes the better part of an hour. Run it on a machine that is doing nothing else.
