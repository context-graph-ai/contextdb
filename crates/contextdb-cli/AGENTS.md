# contextdb-cli: the shell

## What it does
It is the `contextdb` program: it collects a statement from what is typed or piped, hands it to the library, and
prints the answer or the refusal as text or as JSON.

## What it never does

- It never opens a file of a store. Everything goes through the public calls of the library, as in any program.
- It never writes its own text for an error. The texts, the help included, are in
  `crates/contextdb/src/user_texts.rs`.

## Where a change goes

| You change | File | Test in `crates/contextdb-cli/tests/` |
|---|---|---|
| an option of the program | `main.rs`, and its help in `crates/contextdb/src/user_texts.rs` | `shell/flags_and_scripts.rs` |
| a dot command | `shell.rs`, and its help in the same place | `shell/commands_and_sessions.rs` |
| a command after the name, as `contextdb doctor` | `main.rs` lists it with its options, `commands.rs` does it | `shell/commands_and_sessions.rs`, `shell/open_and_run.rs` |
| how an answer or a refusal is printed | `output.rs` | `shell/diagnostics.rs`, `src/tests.rs` |
| where a statement ends in the text typed so far | `input.rs` | `src/tests.rs` |
| Ctrl-C | `interrupt.rs` | `shell/commands_and_sessions.rs` |

A new SQL statement needs nothing here but its help: the shell sends every statement on as it is.

## What must stay true

- A syntax error in a script names its line and column once.
  `a_syntax_error_in_a_script_names_its_line_and_column_once`
- A refusal of the shell and an error of the library never have the same kind.
  `a_shell_refusal_and_a_library_error_never_share_a_kind`
