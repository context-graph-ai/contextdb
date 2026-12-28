# Models

Some promises depend on the order in which threads run. A test sees one order at a time, and the bad
one may come once in a million. A model is a small description of such a part, in
[Quint](https://quint-lang.org). The checker goes through every order that the model allows and either
finds none that breaks the promise, or prints the steps that do.

| Model | What it answers | What it leaves out |
|---|---|---|
| [`background_jobs.qnt`](memory_limit/background_jobs.qnt) | Two background jobs share the memory for background work. Do they stay within it, and does each keep saving? | statements, helper threads, a changed limit, real bytes. It does not show that `MEMORY_LIMIT` holds; `crates/contextdb/tests/limits/` tests that |
| [`sink_turns.qnt`](event_delivery/sink_turns.qnt) | Three sinks share two places. Does each keep getting turns? | memory, the commit lock, events |
| [`event_delivery.qnt`](event_delivery/event_delivery.qnt) | One event is on its way to a sink while another program writes. Does it arrive, and is what arrives still true? | more than one event or sink, their order, crashes, an event that a `PURGE` itself removes |
| [`group_commit.qnt`](group_commit/group_commit.qnt) | Small writes share one wait for the disk. Is every thread answered, though others come for ever, the disk refuses and code panics? Is nobody answered and no sink told before the disk has it? | waits for a callback, reads that end to give room, an unfinished `PURGE`, crashes, a panic within the storage library's own commit |
| [`line.qnt`](group_commit/line.qnt) | The line before the commit lock, which `group_commit.qnt` uses. Does `Queue` in the code do the same? | waking threads, and the choices listed [below](#what-a-green-check-says) |

Neither model of the jobs promises a turn while jobs of a higher priority come back from a wait for
memory without end. That order is what a priority means.

No check fails when a sink overtakes one that was put off earlier in the same look: each sink still
gets its turn.

## Run them

This needs Node 18 and Java 17, or newer.

```sh
npm ci --prefix models/tools
./models/check.sh                 # all; about five minutes
./models/check.sh memory_limit    # one folder
```

The first run downloads the checker. `models.yml` runs all of them on every pull request.

## What a green check says

It says that the model is right. **It does not say that the Rust follows the model.** The code that a model
describes has a line such as `// Model: models/memory_limit/background_jobs.qnt`, and whoever changes that code
looks at the model too.

There is one exception, the line before the commit lock. `group_commit/line_steps.txt` keeps the steps of one
run of `line.qnt`. The test `the_line_takes_the_steps_of_its_model` makes the same calls on the real `Queue`,
and after each one compares the numbers, the order, the waiting jobs and the answers. It is one of the unit
tests, so it needs neither Quint nor Java. `check.sh` refuses a model whose steps are no longer those kept.
So a change to `Queue` that shows in one of these 200 steps fails the test, and one to `line.qnt` fails
the check. The rest of `commit/lock.rs` and `commit/group.rs` is not compared:

- whether a job that comes has to wait (`Lock::acquire`);
- who steps in and when, who hears that its group is not saved, and `last_refused` (`ensure_group_saved`);
- when a group begins (`try_join_group`), and `disk_waits_ended` (`make_visible`);
- which threads are woken, the next job in `Queue::leave` too;
- that the lock is held from one call to the next where it has to be.

A model that cannot fail shows nothing. So `checks.sh` in each folder also lists copies with one
line broken on purpose, and such a check passes only when the checker finds the promise broken.

[`AGENTS.md`](AGENTS.md) says when a model is needed, how to change or add one, and what to do when a check
fails.
