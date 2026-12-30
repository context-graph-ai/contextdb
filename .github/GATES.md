# What a change passes on its way to a release

| When | [`ci.yml`](workflows/ci.yml) | [`models.yml`](workflows/models.yml) | [`slow-tests.yml`](workflows/slow-tests.yml) | [`mutation.yml`](workflows/mutation.yml) | [`release.yml`](workflows/release.yml) |
|---|---|---|---|---|---|
| Pull request into `dev` | **must pass** | **must pass** | | | |
| After it lands in `dev` | runs | runs | runs | runs | |
| Every night, on `dev` | | | runs | | |
| Pull request from `dev` into `main` | **must pass** | **must pass** | | | |
| After it lands in `main` | runs | runs | | | |
| Version tag, such as `v2.0.0` | **must pass** | **must pass** | **must pass** | | publishes when all three passed |

The question each one answers:

- **`ci.yml`:** can this change go in? Its first lines list what it protects and how.
- **`models.yml`:** do the hard parts hold in every order in which threads can run? A test sees one
  order at a time; [`models/`](../models/README.md) says which parts.
- **`slow-tests.yml`:** does it also hold at large sizes, and when the program is killed at every step,
  on all three systems? `ci.yml` already runs these tests on Linux for a pull request, all but the two
  that take longest.
- **`mutation.yml`:** would a test have noticed a mistake in the changed lines? It judges the tests,
  not the change.
- **`release.yml`:** can this commit be published?

Two more workflows check nothing:

- **[`development.yml`](workflows/development.yml):** when `ci.yml` has passed on a push to `dev`, it puts
  the shells built there on the [`dev-latest`](https://github.com/context-graph-ai/contextdb/releases/tag/dev-latest)
  page, and has the website build its development pages.
- **[`rerun.yml`](workflows/rerun.yml):** starts a job again that got no machine from GitHub.

`ci.yml` runs again after a merge because two pull requests can each pass alone and fail together.

## When something is red

- **On a pull request:** it is not merged. Whoever opened it stays with it until it is green.
- **Because a job got no machine:** GitHub gives up after 15 minutes, mostly on macOS.
  [`rerun.yml`](workflows/rerun.yml) starts such a job again, up to three times; nothing is wrong
  with the change.
- **On `dev`, after a merge:** the change is mended or taken out before other work goes on.
- **On a version tag:** nothing is published. Delete the tag, mend the fault on `dev`, bring it to
  `main`, and run `cargo release` with the same version again.

## Making a release

1. Merge `dev` into `main`. This publishes nothing.
2. Rehearse: start `Release` by hand on `main`. It runs everything except the upload, and the shells it
   built can be downloaded from its page.

   ```sh
   gh workflow run release.yml --ref main
   ```

3. On an up-to-date `main`, run [cargo-release](https://github.com/crate-ci/cargo-release) with the
   version. Without `--execute` it only shows what it would do.

   ```sh
   cargo install cargo-release --version 1.1.6 --locked
   cargo release 2.0.0 --execute
   ```

   It gives both crates that version, commits, tags the commit `v2.0.0`, and pushes. It uploads
   nothing, and needs no crates.io login. `patch`, `minor` or `major` in place of the version takes
   the next one.
4. Merge `main` back into `dev`, so that `dev` has the new version too.

The tag starts the release. It publishes `contextdb` and `contextdb-cli` to crates.io, then makes the
GitHub release with the shell for Linux and macOS, and has the website build the pages of that version. A version on crates.io can be withdrawn from new use, but never replaced. If an upload
fails halfway, start the failed job again: it goes on with what is missing.
