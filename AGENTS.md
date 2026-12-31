# Working on contextdb

**Read [`CONTRIBUTING.md`](CONTRIBUTING.md) first.** It is the path of every change: prove it, check it, open a
pull request, and stay until every check is green. This page says where things are and what holds everywhere.

## Which page to read

Each thing is written in one place. Read the page of what you touch, and nothing else.

| You change | Read |
|---|---|
| the library | [`crates/contextdb/AGENTS.md`](crates/contextdb/AGENTS.md): it leads to the module, and each module has a page |
| the shell | [`crates/contextdb-cli/AGENTS.md`](crates/contextdb-cli/AGENTS.md) |
| a test | [`crates/contextdb/tests/AGENTS.md`](crates/contextdb/tests/AGENTS.md) |
| a model, or code with a `// Model:` line above it | [`models/AGENTS.md`](models/AGENTS.md) |
| a workflow or a script it runs | [`.github/AGENTS.md`](.github/AGENTS.md) |
| the storage library, contextdb-redb | its own repository, <https://github.com/context-graph-ai/redb>, which has its own page. `crates/contextdb/Cargo.toml` names it by commit |
| a page for users: `README.md`, `docs/`, `skills/` | the page itself. Its SQL examples are run as tests |

If you have to find something in a store, or make a table that will be searched, read
[`skills/search`](skills/search/SKILL.md).

## Fixing a defect

1. Say in one sentence which promise is broken. It stands on a module's page under "What must stay true". If it is not
   there, add it.
2. Fix it in that module, once. If you are adding a check at each caller, a flag, a retry or a special case, you are in
   the wrong module.
3. Look for the same mistake in the rest of the module, and fix all of them.
4. Delete what the fix makes unnecessary.
5. Write a test that fails without the fix, and name it on the module's page.

If the fix changes more than two modules, stop. Say in the pull request why one module cannot hold it.

## Never

- Never add a second way to do something. [The library's page](crates/contextdb/AGENTS.md#one-place-for-each-thing) lists
  the one place for each thing.
- Never invent. No new type, flag, file or way of doing something where one that is there can be extended. If you believe
  that none fits, stop and ask before you build it.
- Never change a test so that your change passes. A test changes only when its promise does.
- Never put code for tests into shipped code.
- Never switch off a lint.
- Never write the same thing on two pages. Link to it.
