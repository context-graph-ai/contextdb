# Scripts

Run each command from the repository root.

## `ci-local.py`

Runs the pull-request workflow on one machine, each job in a box shaped like a hosted runner. It
needs Linux with systemd user services, Python 3 with PyYAML, a C compiler and the tools the
workflow installs. It is meant for a developer machine.

```sh
python3 scripts/ci-local.py
```

## `test_statement_cost.py`

Tests the comparison of statement costs in the workflow: which commit it compares with, and what
it refuses. It needs Git and Python 3 with PyYAML. The lint job runs it.

```sh
python3 scripts/test_statement_cost.py
```

## `test_measure_writes.py`

Tests that the two write workloads of the `measure` example commit each row by itself and deliver
each event. The Linux test job runs it.

```sh
cargo build --workspace --locked --example measure --bin contextdb
python3 scripts/test_measure_writes.py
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

Runs one example of the library inside the processor and memory limits of the `ordinary` or `home`
machine. It needs `systemd-run --user` and `taskset`. It is meant for a machine that is doing
nothing else.

```sh
./scripts/box.sh ordinary|home <example> <arguments ...>
```
