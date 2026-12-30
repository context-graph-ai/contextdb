# Scripts

Run each command from the repository root.

## `ci-local.py`

Runs the pull-request workflow on one machine, each job in a box shaped like a hosted runner. It
needs Linux with systemd user services, Python 3 with PyYAML, a C compiler and the tools the
workflow installs. It is meant for a developer machine.

```sh
python3 scripts/ci-local.py
```

## `statement-cost.sh`

Counts the processor instructions of each statement of `benches/instruction_count/statement_cost.rs` before and
after a change, and refuses a rise of more than 2%. The `instruction-count` job runs it. By hand:

```sh
python3 scripts/ci-local.py --only instruction-count
```

## `tests-named-in-docs.sh`

Refuses a page that names a test or a file that does not exist, and a performance bar that names no test. The
Linux test job runs it. It needs cargo-nextest and jq.

```sh
./scripts/tests-named-in-docs.sh
```

## `test_statement_cost.py`

Tests `statement-cost.sh`: which commit it compares with, and what
it refuses. It needs Git and Python 3 with PyYAML. The `instruction-count` job runs it.

```sh
python3 scripts/test_statement_cost.py
```

## `test_statement_cost_writes.py`

Tests that the two writes of `benches/instruction_count/statement_cost.rs` commit each row by itself and deliver
each event. The `instruction-count` job runs it.

```sh
python3 scripts/test_statement_cost_writes.py
```

## `rerun-without-machine.sh`

Starts the jobs of a run on GitHub again that ended because no machine came. It leaves a run alone in
which a job failed for a reason of its own. The `Rerun` workflow runs it.

```sh
GITHUB_REPOSITORY=context-graph-ai/contextdb ./scripts/rerun-without-machine.sh <run id>
```

## `check-macos.sh`

Checks on Linux that the code, its tests and its benches compile for macOS, without a Mac. It runs
nothing. The lint job runs it.

```sh
./scripts/check-macos.sh
```

## `minimum-rust.sh`

Installs the oldest Rust that contextdb supports, which `rust-version` in `Cargo.toml` names, and checks that
the library and the shell build on it. The `minimum-rust` job runs it.

```sh
./scripts/minimum-rust.sh
```

## `package-shell.sh`

Builds the shell for one system as people download it, lets it write and read a store, and packs it
in `dist/`. The `shell` job runs it for each system.

```sh
./scripts/package-shell.sh x86_64-unknown-linux-gnu
```

## `release.sh`

`check` refuses a commit that cannot be released as it stands, and uploads nothing. `publish` uploads
the library and then the shell to crates.io; only the `Release` workflow runs it.

```sh
./scripts/release.sh check
```

## `code-rules.sh`

Checks the rules of the code that no compiler or lint can. The head of the script is the one list of
them, and the script prints it when it is started without a name.

```sh
./scripts/code-rules.sh
./scripts/code-rules.sh file-length one-version
```

## `line-counts.sh`

Prints the lines of shipped code and of tests, without blank lines and comments. It refuses nothing.

```sh
./scripts/line-counts.sh
```

## `fork-entry-points.sh`

Lists the public items contextdb-redb adds over the published redb, and fails when the library's
store module calls none of one of them. Items in `fork-entry-points.allow`, one per line with the
reason, are skipped. The lint job runs it. It is meant for a developer machine.

```sh
./scripts/fork-entry-points.sh
```

## `user-texts.py`

Lists each sentence for a user that stands in the shipped code outside `user_texts.rs`, and fails
when there is one. The lint job runs it. It needs Python 3 and nothing else.

```sh
python3 scripts/user-texts.py
```

## `numbers.sh`

Prints the numbers the workspace is held to, for the commit it is run at. It measures and never
passes or fails. The head of the script names the environment variables that give it data. It is
meant for a machine that is doing nothing else.

```sh
./scripts/numbers.sh
```

## `box.sh`

Runs one bench of the library inside the processor and memory limits of the `ordinary` or `home`
machine. It needs `systemd-run --user` and `taskset`. It is meant for a machine that is doing
nothing else.

```sh
./scripts/box.sh ordinary|home <bench> <arguments ...>
```
