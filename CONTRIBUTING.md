# Contributing to contextdb

This is the path of every change, whether a person or an agent makes it. Run each command from the root of
the repository.

## 1. Set up

You need [rustup](https://rustup.rs), which installs the Rust version that `rust-toolchain.toml` names, and a C
compiler. The tests run under
[cargo-nextest](https://nexte.st), which stops a test that hangs and names it. `.config/nextest.toml` names the
version, and nextest refuses to run when yours is older.

```sh
cargo install cargo-nextest --locked
cargo build --workspace --locked
```

## 2. Find where the change belongs

[`AGENTS.md`](AGENTS.md) says what holds everywhere, and how a defect is fixed where it starts. Then read the page of
what you change:

| You | Read |
|---|---|
| change the library | [`crates/contextdb/AGENTS.md`](crates/contextdb/AGENTS.md), which leads to the page of the module |
| change the shell | [`crates/contextdb-cli/AGENTS.md`](crates/contextdb-cli/AGENTS.md) |
| change what the library does, or write a test | [`crates/contextdb/tests/AGENTS.md`](crates/contextdb/tests/AGENTS.md) |
| change code that a model describes, or anything that depends on the order of threads | [`models/AGENTS.md`](models/AGENTS.md) |
| change a workflow or a script it runs, or make the checks longer | [`.github/AGENTS.md`](.github/AGENTS.md) |

## 3. Prove it

Every change to what the library does comes with its proof: a test that fails without the change and
passes with it. The kind of test depends on what could go wrong: a wrong answer, lost data, too much
memory, too much work, or a bad order of threads.
[`crates/contextdb/tests/AGENTS.md`](crates/contextdb/tests/AGENTS.md) says which one to write.

## 4. Check it on your machine

While you work, run the one test you need:

```sh
cargo nextest run -p contextdb a_fresh_store_is_one_folder_and_works_with_no_configuration
```

Before you push, on Linux with systemd, one command runs every Linux job of `ci.yml` as GitHub does,
rules and scripts included. [`scripts/README.md`](scripts/README.md) says what it needs.

```sh
python3 scripts/ci-local.py
```

Anywhere else, run the main part of it by hand; GitHub runs the rest:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo nextest run --workspace --locked
cargo test --workspace --locked --doc
./scripts/minimum-rust.sh    # the oldest Rust that contextdb supports
```

If you changed a model, or code with a `// Model:` line above it, also run
[`./models/check.sh`](models/README.md). It needs Node and Java.

## 5. Open a pull request

Open it against `dev`. It holds one feature or one fix. A person reads it, so say in two or three plain
sentences what changes and why. No lists of files, steps or test results.

A commit message is one plain line: the part you changed, then what changed.

```text
memory: refuse a limit below what is already in use
```

## 6. Stay until it is green

**Your work is done when every check of the pull request is green, on Linux and on macOS.** Not when you
have pushed it.

- **A check failed:** fix the cause. Never loosen a test, raise a limit or skip a check to get past it.
- **A macOS job got no machine:** GitHub cancels it after 15 minutes. Nothing is wrong with your change.
  Start it again with `gh run rerun <run id> --failed`, unless the `Rerun` workflow already did.

[`.github/GATES.md`](.github/GATES.md) says which checks run on a pull request, which run after it lands,
and how a release is made.

## License

By contributing, you agree that your contributions will be licensed under
Apache-2.0.
