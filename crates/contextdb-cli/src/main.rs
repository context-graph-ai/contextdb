//! SQL shell and operational commands, all through the library's public doors.
mod commands;
mod input;
mod interrupt;
mod output;
mod progress;
mod shell;
#[cfg(test)]
mod tests;

use clap::{CommandFactory, Parser, Subcommand};
use contextdb::{
    Database, DatabaseOpenOptions, DiskLimit, Maintenance, MemoryLimit, ReadLimits, ReadSession,
    ReadSessionOptions,
};
use output::Output;
use std::{
    io::IsTerminal,
    path::{Path, PathBuf},
    process::ExitCode,
    sync::Arc,
    time::Duration,
};

#[derive(Parser)]
#[command(
    name = "contextdb",
    version,
    after_help = "SQL ends at ;. .help lists shell commands. Refusals continue by default and fail piped runs.
Read sessions create nothing. --write creates a missing store and waits for an existing writer.
Read statements have no row or byte ceiling unless given; time defaults to 5,000 ms; read memory to 16 MiB.
A piped writer defaults to caller-driven maintenance and runs one cycle before close.
Exit: 0 success; 1 refused input or storage failure; 2 invalid arguments; 130 interrupted."
)]
struct Args {
    /// Store folder.
    #[arg(env = "CONTEXTDB_DB_PATH")]
    path: Option<PathBuf>,
    #[command(subcommand)]
    command: Option<Command>,
    /// Open for writing, creating a missing store.
    #[arg(long)]
    write: bool,
    /// One JSON document per answer; diagnostics go to stderr.
    #[arg(long, global = true)]
    json: bool,
    #[arg(long, default_value = "default")]
    memory_limit: MemoryLimit,
    /// The store's disk limit, a size or unlimited, saved as SET DISK_LIMIT saves it.
    #[arg(long, requires = "write")]
    disk_limit: Option<DiskLimit>,
    /// A file of declarations, applied when the store is opened. May be given more than once.
    #[arg(long, requires = "write")]
    definition: Vec<PathBuf>,
    /// engine or caller; requires --write.
    #[arg(long, value_parser=maintenance, requires="write")]
    maintenance: Option<Maintenance>,
    #[arg(long, value_parser=clap::value_parser!(u64).range(1..), requires="write")]
    maintenance_poll_ms: Option<u64>,
    #[arg(long)]
    stop_at_first_refusal: bool,
    #[arg(long, value_parser=clap::value_parser!(u64).range(1..))]
    read_result_rows: Option<u64>,
    #[arg(long, value_parser=clap::value_parser!(u64).range(1..))]
    read_result_bytes: Option<u64>,
    #[arg(long, value_parser=clap::value_parser!(u64).range(1..))]
    read_work: Option<u64>,
    #[arg(long, value_parser=clap::value_parser!(u64).range(1..))]
    read_active_ms: Option<u64>,
    #[arg(long, default_value = "default")]
    read_memory: MemoryLimit,
    #[arg(long, value_parser=clap::value_parser!(u64).range(0..=100))]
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
    /// Erase a table's rows in one commit.
    Purge {
        path: PathBuf,
        #[arg(long)]
        table: String,
        #[arg(long, required = true)]
        force: bool,
    },
    /// Export a committed snapshot.
    Snapshot {
        #[command(subcommand)]
        command: Snapshot,
    },
    /// Inspect current values, also beside a live writer.
    Inspect {
        #[command(subcommand)]
        command: Inspect,
    },
    /// Check every stored record without changing data.
    Doctor { path: PathBuf },
    /// Recreate an existing store, destroying its data.
    Reset {
        path: PathBuf,
        #[arg(long, required = true)]
        force: bool,
    },
}
#[derive(Subcommand)]
enum Snapshot {
    Export { path: PathBuf, artifact: PathBuf },
}
#[derive(Subcommand)]
enum Inspect {
    Key {
        path: PathBuf,
        #[arg(long)]
        table: String,
        #[arg(long)]
        key_json: String,
        #[arg(long)]
        column: Vec<String>,
    },
    Blob {
        path: PathBuf,
        #[arg(long)]
        hash: String,
    },
    SyncApplyState {
        path: PathBuf,
    },
}
fn maintenance(text: &str) -> Result<Maintenance, String> {
    match text {
        "engine" => Ok(Maintenance::Engine),
        "caller" => Ok(Maintenance::Caller),
        _ => Err("use engine or caller".into()),
    }
}
impl Args {
    fn limits(&self) -> ReadLimits {
        let mut l = ReadLimits::default();
        l.result_rows = self.read_result_rows;
        l.result_bytes = self.read_result_bytes;
        l.caller_checks_metadata = true;
        l.work = self.read_work.or(l.work);
        l.active = self.read_active_ms.map(Duration::from_millis).or(l.active);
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
fn main() -> ExitCode {
    let args = Args::parse();
    let l = args.limits();
    let snap = matches!(args.command, Some(Command::Snapshot { .. }));
    let both = l.memory == args.memory_limit;
    let read = !args.read_memory.is_default() || snap;
    let flag = ["--read-memory", "--memory-limit and --read-memory"][usize::from(both)];
    let output = Output {
        json: args.json,
        read: match l.memory {
            MemoryLimit::Bytes(memory) if read => Some((memory, flag)),
            _ => None,
        },
        result: l.result_bytes.unwrap_or(u64::MAX),
    };
    let invalid = l.memory == MemoryLimit::Bytes(0)
        || (args.read_cursor_page_rows.and(l.result_rows))
            .is_some_and(|rows| l.cursor_page_rows > rows)
        || l.result_bytes
            .is_some_and(|bytes| l.cursor_page_bytes > bytes)
        || l.cursor_idle.unwrap_or(Duration::MAX) > l.cursor_lifetime.unwrap_or(Duration::MAX);
    if invalid {
        Args::command()
            .error(
                clap::error::ErrorKind::ValueValidation,
                "invalid read memory or cursor limit relationships",
            )
            .exit();
    }
    let path = args.path.as_ref();
    if args.command.is_none() && path.as_ref().is_none_or(|p| p.as_os_str() == "server") {
        eprintln!(
            "give a store path; this program has no server or sync (use ./server for that folder)"
        );
        return ExitCode::from(2);
    }
    let definitions = match definitions(&args.definition) {
        Ok(definitions) => definitions,
        Err(refusal) => {
            eprintln!("{refusal}");
            return ExitCode::from(2);
        }
    };
    let result = match &args.command {
        Some(command) => commands::run(command, &args, output).map(|ok| u8::from(!ok)),
        None => run(path.unwrap(), &args, &definitions, output),
    };
    ExitCode::from(match result {
        Ok(code) => code,
        Err(error) => {
            output.error(&error, None);
            1
        }
    })
}
/// A definition file as read: its name without its folder, which a refusal names, and its text.
struct DefinitionFile {
    name: String,
    text: String,
}

/// Each definition file, read once. A file that cannot be read is refused; two files of one
/// name are refused by the open.
fn definitions(files: &[PathBuf]) -> Result<Vec<DefinitionFile>, String> {
    let mut read: Vec<DefinitionFile> = Vec::new();
    for file in files {
        let name = file.file_name().unwrap_or(file.as_os_str());
        let name = name.to_string_lossy().into_owned();
        // A definition is named by its file name alone, so two paths can give one name. The
        // open would refuse them too, but here it is a mistake in the command line: it ends
        // the run with status 2, as an unreadable file does, before the store is opened.
        if read.iter().any(|known| known.name == name) {
            return Err(format!(
                "two definition files are named '{name}': --definition knows a file by its \
                 name alone, not its folder, so rename one of them, or give the file once"
            ));
        }
        let text = std::fs::read_to_string(file);
        let text = text.map_err(|e| format!("cannot read {}: {e}", file.display()))?;
        read.push(DefinitionFile { name, text });
    }
    Ok(read)
}
fn run(
    path: &Path,
    args: &Args,
    definitions: &[DefinitionFile],
    output: Output,
) -> contextdb::Result<u8> {
    let terminal = std::io::stdin().is_terminal();
    let mode = args.maintenance.unwrap_or(if terminal {
        Maintenance::Engine
    } else {
        Maintenance::Caller
    });
    let writer = if args.write {
        let mut options = DatabaseOpenOptions::default();
        options.memory_limit = args.memory_limit;
        options.disk_limit = args.disk_limit;
        options.maintenance = mode;
        for file in definitions {
            options.definition(&file.name, &file.text);
        }
        let db = open(path, options, output)?;
        if args.disk_limit.is_some() {
            output.limit_notes(&db.execute("SHOW DISK_LIMIT", &Default::default())?);
        }
        if db.created()? {
            output.notice(
                "created",
                &format!("created a new store at {}", path.display()),
            );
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
    let observer = Arc::new(progress::Progress {
        output,
        threshold: args.read_hydration_notice_ms,
        next: std::sync::atomic::AtomicU64::new(args.read_hydration_notice_ms),
    });
    let reader = Arc::new(match &writer {
        Some(db) => db.read_session_with_progress(args.limits(), observer)?,
        None => {
            let mut options = ReadSessionOptions::default();
            options.limits = args.limits();
            options.observer = Some(observer);
            read(path, options, output)?
        }
    });
    interrupt::install().expect("installing the Ctrl-C handler");
    let store = shell::Store {
        reader,
        writer,
        mode,
    };
    let (ok, interrupted) = shell::run(&store, output, args.stop_at_first_refusal, terminal);
    let cycled = finish(store, terminal, output)?;
    Ok(if interrupted {
        130
    } else {
        u8::from(!(ok && cycled))
    })
}
/// The run's end, however it ended: a piped caller-driven writer's closing cycle, whether it
/// succeeded, and the close, whose failure is the run's.
fn finish(store: shell::Store, terminal: bool, output: Output) -> contextdb::Result<bool> {
    drop(store.reader);
    let Some(db) = store.writer else {
        return Ok(true);
    };
    let cycle = || {
        db.run_maintenance_cycle()
            .map_err(|e| output.error(&e, None))
    };
    let cycled = terminal || store.mode != Maintenance::Caller || cycle().is_ok();
    db.close()
        .map(|()| cycled)
        .map_err(contextdb::CloseError::into_error)
}
/// Opens for writing without the store's code, which the program owns: its schedules wait, and
/// a write to a table with a trigger is refused.
fn open(path: &Path, mut options: DatabaseOpenOptions, out: Output) -> contextdb::Result<Database> {
    options.without_code();
    options.deadline = Some(std::time::UNIX_EPOCH);
    let db = match Database::open_with_options(path, options.clone()) {
        Err(contextdb::Error::DatabaseLocked { path }) => {
            let waiting = format!("waiting for the writer that holds {}", path.display());
            out.notice("waiting", &waiting);
            options.deadline = None;
            Database::open_with_options(path, options)
        }
        opened => opened,
    }?;
    opened_past_damage(db.opened_past_damage()?, out);
    Ok(db)
}
/// Every read session the shell opens on a store, which tells as a writer's open does.
fn read(path: &Path, options: ReadSessionOptions, out: Output) -> contextdb::Result<ReadSession> {
    let session = ReadSession::open_with_options(path, options)?;
    opened_past_damage(session.opened_past_damage()?, out);
    Ok(session)
}
/// The notice of an open that dropped a damaged newest commit for the commit `n` before it.
fn opened_past_damage(n: Option<contextdb::TxId>, out: Output) {
    if let Some(n) = n {
        let said = "the newest saved commit was damaged on disk and dropped; the store opened on";
        out.notice("opened_past_damage", &format!("{said} commit {}", n.get()));
    }
}
