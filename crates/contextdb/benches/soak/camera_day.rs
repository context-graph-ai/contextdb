//! Does a camera store stay level when it is written to for a day while old sightings expire?
//! Passes, or fails and says what did not hold.
//!
//! `camera_day <rows a second> <seconds> [period seconds] <folder>`; [`camera`] says what it does.
//! The day is `camera_day 500 86400 <folder>`. It fails when:
//!
//! - after any turnover the store takes more than twice the bytes of the rows it holds;
//! - after a later turnover the store, the memory the engine counts, the memory the process
//!   holds, or the vectors a find compares are more than a tenth above the first turnover's;
//! - a write is refused;
//! - the writer is more than a second behind when a turnover ends.
//!
//! Expired rows are removed about once a minute, so a run in which a row lives for less than
//! [`SHORTEST_TURNOVER`] shows nothing about staying level: it prints its figures, gives no
//! verdict and ends with 2.

#[path = "../../tests/support/sightings.rs"]
mod sightings;
#[path = "../support/mod.rs"]
pub mod support;

use std::path::Path;
use std::time::Duration;

use contextdb::{Database, params};
use sightings::{DIMENSIONS, Sightings};
use support::{Fallible, bytes_on_disk, line, mebibytes, milliseconds, ratio, timed};

#[global_allocator]
static ALLOCATOR: support::Counting = support::Counting;

/// The shortest time a row is kept, in seconds, for which a run gives a verdict.
const SHORTEST_TURNOVER: u64 = 600;

/// What is read when a turnover ends. The first four are held level.
#[derive(Clone, Copy)]
struct Mark {
    store_size: u64,
    memory_used: u64,
    resident: u64,
    find_distance_evaluations: u64,
    held: u64,
}

impl Mark {
    fn level(&self) -> [(&'static str, u64); 4] {
        [
            ("store_size", self.store_size),
            ("memory_used", self.memory_used),
            ("resident", self.resident),
            ("find_distance_evaluations", self.find_distance_evaluations),
        ]
    }
}

/// What did not hold, a sentence each: `marks` are the first fill's and each turnover's.
fn broken(marks: &[Mark], refused: u64, behind: Duration) -> Vec<String> {
    let mut broken = Vec::new();
    for (n, mark) in marks.iter().enumerate() {
        if mark.store_size > 2 * mark.held {
            let times = ratio(mark.store_size, mark.held.max(1));
            broken.push(format!(
                "after turnover {n} the store takes {times} times its data"
            ));
        }
    }
    if let [_, first, later @ ..] = marks {
        for (n, mark) in later.iter().enumerate() {
            for ((what, now), (_, was)) in mark.level().into_iter().zip(first.level()) {
                if now * 10 > was * 11 {
                    let turnover = n + 2;
                    let rise = format!("{what} is {now} after turnover {turnover}");
                    broken.push(format!("{rise}, and was {was} after turnover 1"));
                }
            }
        }
    }
    if refused > 0 {
        broken.push(format!("{refused} writes were refused"));
    }
    if behind > Duration::from_secs(1) {
        let behind = milliseconds(behind);
        broken.push(format!(
            "the writer was {behind} ms behind when a turnover ended"
        ));
    }
    broken
}

/// Processor time in ticks of 1/100 s (Linux's `USER_HZ`): the whole process's, its ended
/// threads included, and its first thread's.
fn ticks() -> Fallible<(u64, u64)> {
    let read = |path: &str| -> Fallible<u64> {
        let stat = std::fs::read_to_string(path)?;
        let after = stat.rsplit_once(')').ok_or("no stat")?.1;
        let fields: Vec<&str> = after.split_whitespace().collect();
        Ok(fields[11].parse::<u64>()? + fields[12].parse::<u64>()?)
    };
    let first = format!("/proc/self/task/{}/stat", std::process::id());
    Ok((read("/proc/self/stat")?, read(&first)?))
}

/// A camera store's day: 20 cameras writing `rate` sightings a second in all, one commit a
/// second, for `seconds`. The table keeps a row for a turnover, an eighth of the run, so that
/// the run turns the table over eight times; its vectors are partitioned by camera and by
/// period, `period` seconds long (a turnover when not given). Before the paced writes it is
/// filled at full speed to a turnover's rows, their due times spread over the first turnover as
/// if written at the rate before it, and its maintenance drained: the table's first fill.
/// Prints, at the first fill and at the end of each turnover, the store's size, the memory held
/// and one fixed find's work; at the end the statements refused, how far the writer fell
/// behind its second, and the share of a core the threads other than the writer's were busy.
/// Answers what did not hold, or nothing when the run was too short to tell.
fn camera(
    rate: usize,
    seconds: u64,
    period: Option<u64>,
    folder: &Path,
) -> Fallible<Option<Vec<String>>> {
    use std::sync::mpsc::channel;
    let turnover = (seconds / 8).max(1);
    let period = 1000 * period.unwrap_or(turnover).max(1) as i64;
    let live = rate * turnover as usize;
    let store = folder.join("store");
    let db = Database::open(&store)?;
    db.execute(&format!("CREATE TABLE sightings (id INTEGER PRIMARY KEY, camera INTEGER NOT NULL, period INTEGER NOT NULL, due TIMESTAMP EXPIRES, embedding VECTOR(768) PARTITION_KEY (camera, period) MAX_PARTITIONS 4096) RETAIN {turnover} SECONDS"), &params! {})?;
    let now = || -> Fallible<i64> {
        match db.execute("SELECT NOW() AS now", &params! {})?.rows()[0].first() {
            Some(contextdb::Value::Timestamp(at)) => Ok(*at),
            _ => Err("NOW() is not a timestamp".into()),
        }
    };
    let start = now()?;
    let sightings = Sightings::new(live);
    let mut vectors = sightings.rows(usize::MAX);
    let mut row = 0_usize;
    // Writes `count` rows in one commit, as if `at` milliseconds after the start; a row of the
    // first fill names its due time.
    let mut write = |count: usize, at: i64, due: bool| -> Fallible<()> {
        let tx = db.transaction()?;
        for _ in 0..count {
            let at = at + (row % rate * 1000 / rate) as i64;
            let due = due.then(|| contextdb::Value::Timestamp(start + at + 1000 * turnover as i64));
            let values = params! { "id" => row as i64, "camera" => (row / 10 % 20) as i64, "period" => at.div_euclid(period), "due" => due.unwrap_or(contextdb::Value::Null), "embedding" => vectors.next().ok_or("no sighting")? };
            tx.execute(
                "INSERT INTO sightings VALUES ($id, $camera, $period, $due, $embedding)",
                &values,
            )?;
            row += 1;
        }
        Ok(tx.commit()?)
    };
    for second in 0..turnover as i64 {
        write(rate, 1000 * (second - turnover as i64), true)?;
    }
    support::maintenance(&db)?;
    let name = |what: &str| format!("camera_{rate}_{seconds}_{what}");
    line(&name("turnover"), turnover, "s");
    line(&name("period"), period / 1000, "s");
    let question = sightings.questions().swap_remove(0);
    let find = "SELECT id, embedding <=> $q AS distance FROM sightings ORDER BY distance LIMIT 10";
    let figures = |mark: u64| -> Fallible<Mark> {
        let label = |what: &str| name(&format!("turnover_{mark}_{what}"));
        let rows = db.execute("SELECT COUNT(*) AS n FROM sightings", &params! {})?;
        let rows = match rows.rows()[0].first() {
            Some(contextdb::Value::Int64(n)) => *n as u64,
            _ => 0,
        };
        let size = bytes_on_disk(&store)?;
        let (found, time) = timed(|| db.execute(find, &params! { "q" => question.clone() }));
        let found = found?;
        let used = db.memory_used()?;
        line(&label("live_rows"), rows, "rows");
        line(&label("store_size"), mebibytes(size), "MiB");
        let held = rows * (8 * 4 + 4 * DIMENSIONS as u64);
        line(&label("size_over_held"), ratio(size, held.max(1)), "x");
        line(&label("memory_used"), mebibytes(used), "MiB");
        let resident = support::status_bytes("VmRSS:").unwrap_or(0);
        line(&label("resident"), mebibytes(resident), "MiB");
        let evaluations = found.distance_evaluations();
        line(
            &label("find_distance_evaluations"),
            evaluations,
            "evaluations",
        );
        line(&label("find_rows_examined"), found.rows_examined(), "rows");
        line(&label("find"), milliseconds(time), "ms");
        let c = db.step_background_work()?;
        let show = |what: &str, x: Option<f64>| line(&label(what), x.unwrap_or(f64::NAN), "");
        show("compaction_free_ratio", c.compaction_free_ratio);
        show("cycle_compacted_pages", c.compacted_pages.map(|p| p as f64));
        Ok(Mark {
            store_size: size,
            memory_used: used,
            resident,
            find_distance_evaluations: evaluations,
            held,
        })
    };
    let mut marks = vec![figures(0)?];
    let (mut refused, mut lag, mut behind) = (0_u64, Duration::ZERO, Duration::ZERO);
    let (_keep, idle) = channel::<()>();
    let (from, before) = (now()? - start, ticks()?);
    let mut elapsed = Duration::ZERO;
    for second in 0..seconds {
        let (written, spent) = timed(|| write(rate, from + 1000 * second as i64, false));
        elapsed += spent;
        if let Err(error) = written {
            match error.downcast_ref::<contextdb::Error>() {
                Some(refusal) if refused == 0 => eprintln!("refused: {refusal}"),
                Some(_) => {}
                None => return Err(error),
            }
            refused += 1;
        }
        if (second + 1) % turnover == 0 {
            // Before the figures are read, which takes time of its own.
            behind = behind.max(elapsed.saturating_sub(Duration::from_secs(second + 1)));
            let (taken, spent) = timed(|| figures((second + 1) / turnover));
            elapsed += spent;
            marks.push(taken?);
        }
        let target = Duration::from_secs(second + 1);
        lag = lag.max(elapsed.saturating_sub(target));
        let (_, waited) = timed(|| idle.recv_timeout(target.saturating_sub(elapsed)));
        elapsed += waited;
    }
    let after = ticks()?;
    let others = (after.0 - before.0).saturating_sub(after.1 - before.1);
    line(&name("refused"), refused, "statements");
    line(&name("wall"), support::seconds(elapsed), "s");
    line(&name("writer_lag_max"), milliseconds(lag), "ms");
    line(
        &name("writer_behind_at_turnover_max"),
        milliseconds(behind),
        "ms",
    );
    let busy = others as f64 / 100.0 / elapsed.as_secs_f64();
    line(&name("worker_busy_host"), format!("{busy:.3}"), "cores");
    let khz = std::env::var("BOX_HOST_KHZ").unwrap_or_default();
    let at = busy * khz.parse().unwrap_or(f64::NAN) / 2_300_000.0;
    line(&name("worker_busy_2300mhz"), format!("{at:.3}"), "cores");
    if let [_, first, later @ ..] = marks.as_slice() {
        for (at, (what, was)) in first.level().into_iter().enumerate() {
            let most = later.iter().map(|mark| mark.level()[at].1).max();
            let most = ratio(most.unwrap_or(0), was.max(1));
            line(&name(&format!("{what}_last_over_first")), most, "x");
        }
    }
    db.close()?;
    Ok((turnover >= SHORTEST_TURNOVER).then(|| broken(&marks, refused, behind)))
}

fn main() -> Fallible<()> {
    let arguments = support::arguments();
    let arguments: Vec<&str> = arguments.iter().map(String::as_str).collect();
    let (rate, seconds, period, folder) = match arguments.as_slice() {
        [rate, seconds, folder] => (rate, seconds, None, folder),
        [rate, seconds, period, folder] => (rate, seconds, Some(period.parse()?), folder),
        _ => support::usage("camera_day <rows a second> <seconds> [period seconds] <folder>"),
    };
    let folder = Path::new(folder);
    support::must_be_empty(folder);
    let folder = support::create(folder)?;
    match camera(rate.parse()?, seconds.parse()?, period, folder)? {
        None => {
            let shortest = 8 * SHORTEST_TURNOVER;
            eprintln!(
                "no verdict: give {shortest} seconds or more to see whether the store stays level"
            );
            std::process::exit(2);
        }
        Some(broken) if broken.is_empty() => println!("passed"),
        Some(broken) => {
            eprintln!("failed:\n- {}", broken.join("\n- "));
            std::process::exit(1);
        }
    }
    Ok(())
}
