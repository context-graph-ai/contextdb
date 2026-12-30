# types: the words every module shares

## What it does

It defines what all modules speak of: `Value`, the one `Error`, ids, the description of a table, an event, a limit,
and who acts (`Principal`). Every other module may use it.

## What it never does

- It holds no behaviour: it reads no store, checks no rule of a table and decides no answer. It refuses only a value
  that is not what it claims to be: of another type than its column, a size or time that cannot be read, a malformed
  id, an empty name.
- It holds no sentence for a user. An `Error` has a name and values; its text is in
  [`user_texts.rs`](../user_texts.rs).

## Where a change goes

| You change | File | Test in `crates/contextdb/tests/` |
|---|---|---|
| a new refusal | its name, values, message and advice in the lists of `src/user_texts.rs`, in the block of its class. `--json` prints its numbers: `crates/contextdb-cli/src/output.rs` | `behaviour/refusals.rs`, `sql/refusals.sql` |
| what an event or its id is | `event.rs` | `behaviour/events/saved.rs` |
| who a handle acts as | `principal.rs` | `behaviour/visibility/grants.rs` |
| how a size, a time or a ratio is read | `quantity.rs`; a limit a user declares: `limit.rs` | `limits/memory.rs` |
| a language of a word index | `language.rs` | `src/words/tests.rs` |
| a vector kept at one byte a number | `reduced_vector.rs` | `behaviour/vectors/reduced.rs` |
| the number of the store format | `store_format.rs`; when to raise it: [`store/AGENTS.md`](../store/AGENTS.md) | `behaviour/store.rs` |

## What must stay true

- Every refusal has its own kind, and its text is filled in from its values. `every_error_fills_in_its_texts`,
  `no_two_errors_have_one_kind`
