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

Neither model of the jobs promises a turn while jobs of a higher priority come back from a wait for
memory without end. That order is what a priority means.

No check fails when a sink overtakes one that was put off earlier in the same look: each sink still
gets its turn.

## Run them

This needs Node 18 and Java 17, or newer.

```sh
npm ci --prefix models/tools
./models/check.sh                 # all; about a minute
./models/check.sh memory_limit    # one folder
```

The first run downloads the checker. `models.yml` runs all of them on every pull request.

## What a green check says

It says that the model is right. **It does not say that the Rust follows the model.** The code that a model
describes has a line such as `// Model: models/memory_limit/background_jobs.qnt`, and whoever changes that code
looks at the model too.

A model that cannot fail shows nothing. So `checks.sh` in each folder also lists copies with one
line broken on purpose, and such a check passes only when the checker finds the promise broken.

[`AGENTS.md`](AGENTS.md) says when a model is needed, how to change or add one, and what to do when a check
fails.
