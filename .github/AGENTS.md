# Changing the checks

Read this before you change a workflow, a script that a workflow runs, or anything that makes the checks
longer. [`GATES.md`](GATES.md) says what runs when, and what to do when something is red.

## Keep them fast

The jobs of a pull request run side by side, so the longest one decides how long it takes. A job that
passes its time limit is stopped and fails. The limit is written once, at the top of `ci.yml`, and
`models.yml` has its own.

- **When a job comes near its limit,** look at its slowest parts first, then split it over several Linux
  machines if needed.
- **Never drop a check, raise a time limit or move a check out of the pull request to make it fit.** The
  only exceptions are the two tests that the `slow-tests` job of `ci.yml` leaves out by name.
- **The macOS tests are the longest job.** macOS machines are scarce, so that job is not split and no
  macOS job is added.

## Keep them honest

- **A new check is seen to fail.** Make the mistake it is there for, see it refuse, and take the mistake
  out again.
- **A check gives the same answer each time.** It counts; it does not time. Nothing is retried, except a job
  that got no machine.
- **What must hold before a merge must hold before a release.** A new workflow that a pull request waits
  for is also called by `release.yml`, and `publish` needs it.

## Keep them clear

- One workflow answers one question. Its first lines say which, and describe nothing but that file.
- A check that needs more than a line or two is a script in `scripts/`, with an entry in
  [`scripts/README.md`](../scripts/README.md), so that it also runs on a developer's machine.
- Actions are named by commit. Tools have a fixed version.
- **A version or a number that can change is written in one place,** and the rest reads it from there. When a
  page has to show it, `scripts/code-rules.sh one-version` compares the two. A page
  never says how long a job took last time.
- A workflow that is called by another has `github.workflow` in its concurrency group, or the two cancel
  each other.
- A change to when something runs also changes the table in `GATES.md`.

Before a push, `actionlint` reads the workflows, beside what [`CONTRIBUTING.md`](../CONTRIBUTING.md) says.
