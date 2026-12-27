//! SQL shell and operational commands, all through the library's public doors.
mod commands;
mod input;
mod interrupt;
mod output;
mod progress;
mod shell;
#[cfg(test)]
mod tests;
mod user_texts;

use clap::error::{ContextKind, ErrorKind};
use clap::parser::ValueSource;
use clap::{ArgMatches, CommandFactory, FromArgMatches, Parser, Subcommand};
use contextdb::{
    Database, DatabaseOpenOptions, Diagnostic, DiskLimit, Error, MemoryLimit, Quantity, ReadLimits,
    ReadSession, ReadSessionOptions, Takes,
};
use output::Output;
use std::{
    error::Error as _,
    io::IsTerminal,
    path::{Path, PathBuf},
    process::ExitCode,
    sync::Arc,
    time::Duration,
};
use user_texts::{Flag, Notice, ProgramCommand, Refusal, program_help};

/// A flag that some command goes by is `global`: it stands in front of the command or behind it.
/// Which command goes by which is told in its line of usage, see [`flags_not_applied`].
#[derive(Parser)]
#[command(name = "contextdb", version)]
struct Args {
    #[arg(env = "CONTEXTDB_DB_PATH")]
    store: Option<PathBuf>,
    #[command(subcommand)]
    command: Option<Command>,
    #[arg(long, global = true)]
    write: bool,
    #[arg(long, global = true)]
    json: bool,
    #[arg(long, global = true, default_value = "default", value_parser = memory_limit)]
    memory_limit: MemoryLimit,
    #[arg(long, global = true)]
    disk_limit: Option<DiskLimit>,
    #[arg(long, requires = "write")]
    definition: Vec<PathBuf>,
    #[arg(long, value_parser=clap::value_parser!(u64).range(1..), requires="write")]
    maintenance_poll_ms: Option<u64>,
    #[arg(long)]
    stop_at_first_refusal: bool,
    #[arg(long, global = true, value_parser=clap::value_parser!(u64).range(1..))]
    read_result_rows: Option<u64>,
    #[arg(long, global = true, value_parser=clap::value_parser!(u64).range(1..))]
    read_result_bytes: Option<u64>,
    #[arg(long, global = true, value_parser=clap::value_parser!(u64).range(1..))]
    read_work: Option<u64>,
    #[arg(long, global = true, value_parser=clap::value_parser!(u64).range(1..))]
    read_statement_timeout_ms: Option<u64>,
    #[arg(long, global = true, default_value = "default", value_parser = memory_limit)]
    read_memory: MemoryLimit,
    #[arg(long, global = true, value_parser=clap::value_parser!(u64).range(0..=100))]
    read_cache_share: Option<u64>,
    #[arg(long, value_parser=clap::value_parser!(u64).range(1..))]
    read_cursor_page_rows: Option<u64>,
    #[arg(long, value_parser=clap::value_parser!(u64).range(1..))]
    read_cursor_page_bytes: Option<u64>,
    #[arg(long, value_parser=clap::value_parser!(u64).range(1..))]
    read_cursor_idle_ms: Option<u64>,
    #[arg(long, value_parser=clap::value_parser!(u64).range(1..))]
    read_cursor_lifetime_ms: Option<u64>,
    #[arg(long, default_value_t = 1000)]
    read_hydration_notice_ms: u64,
}
#[derive(Subcommand)]
enum Command {
    Purge {
        store: PathBuf,
        #[arg(long)]
        table: String,
        #[arg(long, required = true)]
        force: bool,
    },
    Snapshot {
        #[command(subcommand)]
        command: Snapshot,
    },
    Inspect {
        #[command(subcommand)]
        command: Inspect,
    },
    Doctor {
        store: PathBuf,
    },
    Reset {
        store: PathBuf,
        #[arg(long, required = true)]
        force: bool,
    },
}
#[derive(Subcommand)]
enum Snapshot {
    Export { store: PathBuf, copy: PathBuf },
}
#[derive(Subcommand)]
enum Inspect {
    Key {
        store: PathBuf,
        #[arg(long)]
        table: String,
        #[arg(long)]
        key_json: String,
        #[arg(long)]
        column: Vec<String>,
    },
    Blob {
        store: PathBuf,
        #[arg(long)]
        hash: String,
    },
    SyncApplyState {
        store: PathBuf,
    },
}
impl Args {
    /// How a store is opened for writing: with the memory and the disk that the flags allow.
    fn options_for_writing(&self) -> DatabaseOpenOptions {
        let mut options = DatabaseOpenOptions::default();
        options.memory_limit = self.memory_limit;
        options.disk_limit = self.disk_limit;
        options
    }
    /// What prints how a read of this session goes, while it goes.
    fn printer(&self, output: Output) -> Arc<progress::Printer> {
        Arc::new(progress::Printer {
            output,
            interval_ms: self.read_hydration_notice_ms,
            next: std::sync::atomic::AtomicU64::new(self.read_hydration_notice_ms),
        })
    }
    /// How a store is opened for reading: with the limits that the flags give a read.
    fn options_for_reading(&self) -> ReadSessionOptions {
        let mut options = ReadSessionOptions::default();
        options.limits = self.limits_for_reading();
        options
    }
    fn limits_for_reading(&self) -> ReadLimits {
        let mut l = ReadLimits::default();
        l.result_rows = self.read_result_rows;
        l.result_bytes = self.read_result_bytes;
        l.caller_checks_metadata = true;
        l.work = self.read_work.or(l.work);
        l.statement_timeout = self
            .read_statement_timeout_ms
            .map(Duration::from_millis)
            .or(l.statement_timeout);
        let read = [self.read_memory, self.memory_limit]
            .into_iter()
            .find(|m| !m.is_default())
            .unwrap_or(l.memory);
        l.memory = match (read, self.memory_limit) {
            (MemoryLimit::Bytes(r), MemoryLimit::Bytes(w)) => MemoryLimit::Bytes(r.min(w)),
            (MemoryLimit::Unlimited, MemoryLimit::Bytes(w)) => MemoryLimit::Bytes(w),
            (read, _) => read,
        };
        l.cache_share = self.read_cache_share;
        l.cursor_page_rows = self.read_cursor_page_rows.unwrap_or(l.cursor_page_rows);
        l.cursor_page_bytes = self.read_cursor_page_bytes.unwrap_or(l.cursor_page_bytes);
        l.cursor_idle = (self.read_cursor_idle_ms.map(Duration::from_millis)).or(l.cursor_idle);
        l.cursor_lifetime =
            (self.read_cursor_lifetime_ms.map(Duration::from_millis)).or(l.cursor_lifetime);
        l
    }
}
/// Reads what was typed, does it, and ends with the status.
fn main() -> ExitCode {
    let typed = Args::command().try_get_matches();
    let read = typed.and_then(|typed| Ok((Args::from_arg_matches(&typed)?, typed)));
    let (args, typed) = match read {
        Ok(read) => read,
        Err(error) => {
            let output = Output {
                json: std::env::args_os().any(|arg| arg == "--json"),
                raise_read: "--memory-limit",
                result_bytes: u64::MAX,
            };
            let printed = match error.kind() {
                ErrorKind::DisplayVersion => error.print(),
                ErrorKind::DisplayHelp => {
                    output.help(&program_help(&command_in_usage(&error.to_string())))
                }
                _ => return output.refuse_command_line(&refusal_from_clap(&error)),
            };
            return ExitCode::from(u8::from(
                printed.is_err_and(|e| output.report_unwritten(&e)),
            ));
        }
    };
    let l = args.limits_for_reading();
    let output = Output {
        json: args.json,
        raise_read: match args.read_memory {
            MemoryLimit::Default => "--memory-limit",
            read if read == args.memory_limit => "--memory-limit and --read-memory",
            _ if l.memory == args.memory_limit => "--memory-limit",
            _ => "--read-memory",
        },
        result_bytes: l.result_bytes.unwrap_or(u64::MAX),
    };
    let path = args.store.as_ref();
    if args.command.is_none() && path.as_ref().is_none_or(|p| p.as_os_str() == "server") {
        return output.refuse_command_line(&Refusal::NoStoreNamed);
    }
    // Asked here, as clap sees a flag in front of a command and one behind it apart.
    if args.disk_limit.is_some() && !args.write {
        return output.refuse_command_line(&Refusal::DiskLimitWithoutWrite);
    }
    if let Some(refusal) = flags_not_applied(&typed) {
        return output.refuse_command_line(&refusal);
    }
    let definitions = match read_definition_files(&args.definition) {
        Ok(definitions) => definitions,
        Err(refusal) => return output.refuse_command_line(&refusal),
    };
    // ONE of these two
    let result = match &args.command {
        Some(command) => commands::run(command, &args, output).map(|ok| u8::from(!ok)),
        None => open_and_run_shell(path.unwrap(), &args, &definitions, output),
    };
    ExitCode::from(match result {
        Ok(code) => code,
        Err(error) => {
            output.error(&error, None, false);
            1
        }
    })
}
/// The refusal of the flags typed beside a command that it does not go by: those that its line of
/// usage does not name. `--json` says how it prints, and every command goes by it.
fn flags_not_applied(typed: &ArgMatches) -> Option<Refusal> {
    typed.subcommand()?;
    let mut command = ProgramCommand::Shell.help_entry().name.to_owned();
    let mut behind = typed.subcommand();
    while let Some((name, matches)) = behind {
        command = format!("{command} {name}");
        behind = matches.subcommand();
    }
    let named = ProgramCommand::help_entries().find(|entry| entry.name == command)?;
    let given = |id: &&clap::Id| typed.value_source(id.as_str()) == Some(ValueSource::CommandLine);
    let given = typed.ids().filter(given);
    let given = given.map(|id| format!("--{}", id.as_str().replace('_', "-")));
    let is_flag = |given: &String| Flag::help_entries().any(|flag| flag.name == given);
    let flags =
        given.filter(|flag| is_flag(flag) && flag != "--json" && !named.usage.contains(flag));
    let flags: Vec<String> = flags.collect();
    match &flags[..] {
        [] => None,
        all if all.iter().any(|flag| flag == "--definition") => {
            Some(Refusal::DefinitionNotApplied { command })
        }
        all => {
            let flags = all.join(" and ");
            Some(Refusal::FlagsNotApplied { command, flags })
        }
    }
}
/// A memory limit as its flag takes it. In no memory at all nothing can be read.
fn memory_limit(text: &str) -> contextdb::Result<MemoryLimit> {
    let limit = text.parse()?;
    if limit == MemoryLimit::Bytes(0) {
        let size = Quantity::Size;
        let words = ["UNLIMITED", "DEFAULT"].map(|word| Takes::Word { word });
        return Err(Error::InvalidValue {
            name: "MEMORY_LIMIT".into(),
            value: text.into(),
            takes: [vec![Takes::Quantity { quantity: size }], words.into()].concat(),
        });
    }
    Ok(limit)
}
/// What clap refuses on the command line, as the diagnostic that every other refusal is.
fn refusal_from_clap(error: &clap::Error) -> Refusal {
    let part = |kind| error.get(kind).map(ToString::to_string).unwrap_or_default();
    let [value, flag] = [ContextKind::InvalidValue, ContextKind::InvalidArg].map(part);
    let entry = Flag::help_entries().find(|entry| flag.split(' ').next() == Some(entry.name));
    let value_refused = [ErrorKind::ValueValidation, ErrorKind::InvalidValue];
    if let Some(entry) = entry.filter(|_| value_refused.contains(&error.kind())) {
        let ours = error.source().and_then(|e| e.downcast_ref::<Error>());
        let reason = ours.map_or_else(
            || Diagnostic {
                note: error.source().map(ToString::to_string),
                ..Default::default()
            },
            Error::diagnostic,
        );
        return Refusal::FlagValue {
            value,
            flag: entry.name,
            reason: Box::new(Diagnostic {
                usage: Some(entry.usage.into_owned()),
                ..reason
            }),
        };
    }
    let text = error.to_string();
    let command = command_in_usage(&text);
    if error.kind() == ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand {
        return Refusal::CommandMissing { command };
    }
    let message = text.split("\n\n").next().unwrap_or(&text);
    let message = message.trim_start_matches("error: ").split_whitespace();
    let usage = ProgramCommand::help_entries().find(|entry| entry.name == command);
    let tip = text
        .lines()
        .find_map(|line| line.trim().strip_prefix("tip: "));
    let reason = Diagnostic {
        message: message.collect::<Vec<_>>().join(" "),
        note: None,
        help: tip.into_iter().map(str::to_owned).collect(),
        usage: usage.map(|entry| entry.usage.into_owned()),
    };
    Refusal::CommandLine { reason }
}
/// The command that clap was reading, as its line of usage begins: `contextdb purge`. That line is
/// the last of its kind: a value that the user typed can stand above it.
fn command_in_usage(text: &str) -> String {
    let mut lines = text.lines().rev();
    let usage = lines.find_map(|line| line.trim().strip_prefix("Usage: "));
    let words = usage.unwrap_or("contextdb").split(' ');
    let words = words.take_while(|word| !word.starts_with(['[', '<', '-']));
    words.collect::<Vec<_>>().join(" ")
}
/// A definition file as read: its name without its folder, which a refusal names, and its text.
struct DefinitionFile {
    name: String,
    text: String,
}

/// Each definition file, read once. A file that cannot be read is refused, and so are two files of
/// one name.
fn read_definition_files(files: &[PathBuf]) -> Result<Vec<DefinitionFile>, Refusal> {
    let mut read: Vec<DefinitionFile> = Vec::new();
    for file in files {
        let name = file.file_name().unwrap_or(file.as_os_str());
        let name = name.to_string_lossy().into_owned();
        // A definition is named by its file name alone, so two paths can give one name. The
        // open would refuse them too, but here it is a mistake in the command line: it ends
        // the run with status 2, as an unreadable file does, before the store is opened.
        if read.iter().any(|known| known.name == name) {
            return Err(Refusal::DefinitionFileTwice { name });
        }
        let text = std::fs::read_to_string(file).map_err(|e| Refusal::FileUnreadable {
            file: file.display().to_string(),
            reason: e.to_string(),
        })?;
        read.push(DefinitionFile { name, text });
    }
    Ok(read)
}
/// Opens the store, runs the shell on it until that ends, closes the store, and gives the status.
fn open_and_run_shell(
    path: &Path,
    args: &Args,
    definitions: &[DefinitionFile],
    output: Output,
) -> Result<u8, Refusal> {
    let terminal = std::io::stdin().is_terminal();
    let writer = if args.write {
        let mut options = args.options_for_writing();
        for file in definitions {
            options.definition(&file.name, &file.text);
        }
        let db = open_for_writing(path, options, true, output)?;
        if args.disk_limit.is_some() {
            output.disk_limit_notices(&db.execute("SHOW DISK_LIMIT", &Default::default())?);
        }
        if db.created()? {
            output.notice(&Notice::Created { path: path.into() });
        }
        if let Some(n) = args.maintenance_poll_ms {
            db.execute(
                &format!("SET MAINTENANCE_POLL_INTERVAL '{n} milliseconds'"),
                &Default::default(),
            )?;
        }
        Some(db)
    } else {
        None
    };
    let observer = args.printer(output);
    // ONE of these two: with --write the reads go through the store that is open already.
    let reader = Arc::new(match &writer {
        Some(db) => db.read_session_with_progress(args.limits_for_reading(), observer)?,
        None => {
            let mut options = args.options_for_reading();
            options.observer = Some(observer);
            open_for_reading(path, options, output)?
        }
    });
    interrupt::install().expect("installing the Ctrl-C handler");
    let store = shell::Store { reader, writer };
    let (ok, interrupted) = shell::run(&store, output, args.stop_at_first_refusal, terminal);
    drop(store.reader);
    if let Some(db) = store.writer {
        db.close().map_err(contextdb::CloseError::into_error)?;
    }
    Ok(if interrupted { 130 } else { u8::from(!ok) })
}
/// Opens for writing without the store's code, which the program owns: its schedules wait, and
/// a write to a table with a trigger is refused. It waits for the program that writes the store,
/// and with `wait_for_readers` also for the programs that read it, which else refuse it at once.
fn open_for_writing(
    path: &Path,
    mut options: DatabaseOpenOptions,
    wait_for_readers: bool,
    out: Output,
) -> contextdb::Result<Database> {
    options.without_code();
    options.deadline = Some(std::time::UNIX_EPOCH);
    let first = Database::open_with_options(path, options.clone());
    let (refused, dropped) = match &first {
        Err(Error::OpenedPastDamage { error, .. }) => (Some(&**error), true),
        opened => (opened.as_ref().err(), false),
    };
    let store_path = path.to_owned();
    // ONE of these three: another program writes it, others read it, or nobody is in the way.
    let waiting = match refused {
        Some(Error::DatabaseLocked { .. }) => Some(Notice::WaitingForWriter { path: store_path }),
        Some(Error::HeldByReaders { .. }) if wait_for_readers => {
            Some(Notice::WaitingForReaders { path: store_path })
        }
        _ => None,
    };
    let db = match waiting {
        Some(waiting) => {
            if dropped {
                // The next open finds a whole store and tells nothing.
                out.notice(&Notice::NewestCommitDropped);
            }
            out.notice(&waiting);
            options.deadline = None;
            Database::open_with_options(path, options)
        }
        None => first,
    }?;
    announce_opened_past_damage(db.opened_past_damage()?, out);
    Ok(db)
}
/// Every read session the shell opens on a store, which tells as a writer's open does.
fn open_for_reading(
    path: &Path,
    options: ReadSessionOptions,
    out: Output,
) -> contextdb::Result<ReadSession> {
    let session = ReadSession::open_with_options(path, options)?;
    announce_opened_past_damage(session.opened_past_damage()?, out);
    Ok(session)
}
/// The notice of an open that dropped a damaged newest commit for the commit before it.
fn announce_opened_past_damage(commit: Option<contextdb::TxId>, out: Output) {
    if let Some(commit) = commit {
        out.notice(&Notice::OpenedPastDamage { commit });
    }
}
