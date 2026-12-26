//! What the shell itself tells a user, and the search of `.help`. The texts stand with all others,
//! in the library's `user_texts.rs`.

use contextdb::{Diagnostic, Error, HelpEntry, SqlStatement, StoreFormat, TxId};
use std::path::PathBuf;

contextdb::user_texts!(shell);

impl From<Error> for Refusal {
    fn from(error: Error) -> Self {
        Refusal::Engine { error }
    }
}

impl ShellCommand {
    /// The dot command that a line begins with, in any of its spellings, and what stands behind it.
    pub(crate) fn read(line: &str) -> Option<(ShellCommand, &str)> {
        ShellCommand::ALL.iter().find_map(|command| {
            let HelpEntry { name, usage, .. } = command.help_entry();
            let others = usage.split(' ').skip(1);
            let others = others.filter(|word| word.starts_with(['.', '\\']));
            let mut spellings = [name].into_iter().chain(others);
            let rest = spellings.find_map(|name| rest_after(line, name))?;
            Some((*command, rest))
        })
    }

    /// The statement of the shell that begins with this word: a cursor's or the transaction's.
    pub(crate) fn named(word: &str) -> Option<ShellCommand> {
        let named = |command: &&ShellCommand| command.help_entry().name.eq_ignore_ascii_case(word);
        let command = ShellCommand::ALL.iter().find(named).copied();
        command.filter(|_| !word.starts_with('.'))
    }
}

/// What stands in `line` behind these words, when it begins with them.
fn rest_after<'a>(line: &'a str, words: &str) -> Option<&'a str> {
    words.split(' ').try_fold(line, |line, word| {
        let rest = line.trim_start().strip_prefix(word)?;
        (rest.is_empty() || rest.starts_with(char::is_whitespace)).then_some(rest)
    })
}

/// What `.help words` shows: every entry whose name begins with the words, or else, of every entry
/// that has them in its syntax, the lines about them.
pub(crate) fn find_help(words: &str) -> Vec<HelpEntry> {
    let words = words.split_whitespace().collect::<Vec<_>>();
    let words = words.join(" ").to_lowercase();
    let all = || SqlStatement::help_entries().chain(ShellCommand::help_entries());
    let named = all().filter(|entry| entry.name.to_lowercase().starts_with(&words));
    let named: Vec<HelpEntry> = named.collect();
    if !named.is_empty() {
        return named;
    }
    let about = |entry: HelpEntry| {
        let usage = lines_about(&entry.usage, &words);
        (!usage.is_empty()).then(|| HelpEntry {
            usage: usage.into(),
            ..entry
        })
    };
    all().filter_map(about).collect()
}

/// The lines of a syntax that have these words, each with the lines it stands in and those that
/// stand in it: a line stands in the one above that is less far in.
fn lines_about(usage: &str, words: &str) -> String {
    let lines: Vec<&str> = usage.lines().collect();
    let has = |at: usize| lines[at].to_lowercase().contains(words);
    let depth = |at: usize| lines[at].len() - lines[at].trim_start().len();
    let within =
        |line, outer| outer < line && (outer + 1..=line).all(|at| depth(at) > depth(outer));
    let belongs = |at, found| at == found || within(at, found) || within(found, at);
    let all = || 0..lines.len();
    let shown = all().filter(|at| all().any(|found| has(found) && belongs(*at, found)));
    shown.map(|at| lines[at]).collect::<Vec<_>>().join("\n")
}

/// What `contextdb --help` shows: each command that begins with these words, and its flags.
pub(crate) fn program_help(command: &str) -> Vec<HelpEntry> {
    let commands = ProgramCommand::help_entries().filter(|entry| entry.name.starts_with(command));
    let commands: Vec<_> = commands.collect();
    let program = command == ProgramCommand::Shell.help_entry().name;
    let taken = |flag: &HelpEntry| {
        program || flag.name == "--json" || commands.iter().any(|c| c.usage.contains(flag.name))
    };
    let flags: Vec<_> = Flag::help_entries().filter(taken).collect();
    [commands, flags].concat()
}
