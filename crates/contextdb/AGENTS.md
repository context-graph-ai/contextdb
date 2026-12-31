# contextdb, the library: which module a change goes in
Every module that is a folder has a page of its own that says what it does, what it never does, which file a change
goes in and what must stay true. **Find your module here, then read its page before you write a line.**

## The modules

Each may use only the ones above it.

| Module | What it is for |
|---|---|
| `byte_reader.rs` | reads saved bytes without going past their end |
| `user_texts.rs` | every text a user reads about an error, a statement or an option, each once |
| [`types`](src/types/AGENTS.md) | the words all modules share: `Value`, `Error`, ids, events, who acts |
| `policy.rs` | every rule and number on which more than one module has to agree: who gives way, how much, how many |
| [`memory`](src/memory/AGENTS.md) | the memory limit: ask before you take |
| [`system`](src/system/AGENTS.md) | clock, threads, random ids |
| `settings.rs` | what `SET` can set: each setting once, with its check |
| [`store`](src/store/AGENTS.md) | the folder, the file and every saved record |
| [`sql`](src/sql/AGENTS.md) | from text to a plan |
| [`schema`](src/schema/AGENTS.md) | what the user declared |
| [`vector`](src/vector/AGENTS.md) | finding the nearest vectors |
| [`words`](src/words/AGENTS.md) | finding a text by its words. A sibling of `vector`; neither uses the other |
| [`query`](src/query/AGENTS.md) | answers a statement that reads. **Holds the gateway, through which every row is reached** |
| [`events`](src/events/AGENTS.md) | which events a commit saves |
| [`stage`](src/stage/AGENTS.md) | applies a write and holds it to the rules |
| [`commit`](src/commit/AGENTS.md) | the one way anything is saved |
| [`maintenance`](src/maintenance/AGENTS.md) | all background work, and handing events to sinks |
| [`reader`](src/reader/AGENTS.md) | sessions that only read, also from another process |
| [`erase`](src/erase/AGENTS.md) | `PURGE` |
| [`database`](src/database/AGENTS.md) | the handle a program holds |

A module uses another only through what that one's `mod.rs` makes visible, and `sql` also through `ast` and `plan`.

## One place for each thing

Before you write something that finds, checks, counts or says anything, look here. If it is in the list, extend that
place. A second one is always wrong, also when it is shorter.

**A decision is a thing too, and is made in one function, also when all who need it are in one module.** The others
collect the facts and ask it. They never decide beside it, and never leave the answer in a flag for another to read. If
the code and these pages differ, the code is wrong.

| Thing | Its one place |
|---|---|
| reaching a row for a statement | `query/gateway.rs` |
| who may see or write a row | `query/row_visibility.rs` |
| the value of an expression | `query/expression.rs` |
| what a `WHERE` allows for a column | `query/filter.rs` |
| saving anything | the commit function in `commit/transaction.rs` |
| work in the background | a job in `maintenance/jobs.rs` |
| handing an event to a sink | `maintenance/event_delivery.rs` |
| calling the program's code for a sink or a schedule | `maintenance/user_code.rs` |
| taking memory that grows with data | a `Lease` from `memory` |
| the time, a thread, a random id | `system` |
| a text for a user | `user_texts.rs` |
| a setting | `settings.rs` |
| who gives way, who goes first, how much, how many, which way a search takes | a table in `policy.rs`, which is given kinds and numbers and answers |
| any other rule | one function, in the module that owns what it is about |

## A change that goes through several modules

Most features are not in one module. Go through the places in this order, and read the page of each.

| I want to add | It goes through |
|---|---|
| a statement or a clause | `sql` reads it, then the module that runs it: `schema` for a declaration, `stage` for a write, `query` for a read, `commit` for a setting |
| an option of a table or column | `sql`, then `schema` (check, work out, store, print back), then the module that acts on it |
| a rule for writes | `sql` and `schema` as above, then `stage` |
| a setting | `settings.rs`, its name in `sql/grammar.pest`, then `commit/settings.rs`, then the module that asks for it |
| background work | the module that owns the data gets the step; `maintenance` gets a job that calls it; `policy.rs` says how much and how many |
| a kind of event | `types/event.rs`, `events` saves it, `schema` if the user declares it, `query/show_events.rs` prints it |
| a way to search | a module beside `vector` and `words`, called from the same places as they are ([`words`](src/words/AGENTS.md) lists them), and a clue in `query/best_match.rs` |
| a new thing saved in the store | `store` keeps the record. Then `erase`, so that a `PURGE` takes it out, and `maintenance/verify.rs`, so that damage is found |
| a module | its page, a row in the table above, and its place in `.config/strata.toml`, which says what it may use |
| a public call | the module that does the work, `database` or `reader`, `lib.rs`, and [`README.md`](README.md) |

A fix is different. It goes in one module, the one that holds the broken promise.

## How it is proved
[`tests/AGENTS.md`](tests/AGENTS.md) says which kind of test proves what. When the function you change has a `//
Model:` line above it, read [`models/AGENTS.md`](../../models/AGENTS.md) first.
The promises stand on the pages of the modules, under "What must stay true", each with the tests that hold it.
There, a file stands beside the page or under `src/`, and a test under this folder's `tests/`. A new promise goes on
the page of the module where its fix would go.
