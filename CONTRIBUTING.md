# Contributing to contextdb

The Cargo workspace contains the [contextdb library](crates/contextdb/) and the
[SQL shell](crates/contextdb-cli/). See [the contributor guide](AGENTS.md) for
module boundaries and testing rules.

## Build and check

Run commands from the repository root.

```bash
cargo build --workspace --locked
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo nextest run --workspace --locked
cargo test --workspace --locked --doc
cargo +1.90 check --workspace --locked
```

Before a push, `python3 scripts/ci-local.py` runs the Linux part of the hosted check on a Linux
machine with systemd.

The [workspace README](README.md#hosted-checks) describes the full CI checks,
including release tests and the instruction-cost comparison. The
[performance guide](docs/performance/README.md) records the measurement procedures,
and the [scripts index](scripts/README.md) lists the local CI, audit, and measurement scripts.

## Pull requests

Submit pull requests against `dev`. Keep each pull request focused on one feature
or fix, cover changed behavior with tests, and ensure the CI checks pass before
requesting review.

## License

By contributing, you agree that your contributions will be licensed under
Apache-2.0.
