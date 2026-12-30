//! Measures how fast saved events reach connected sinks, and what that costs the writer beside them.
//!
//! `sinks <sinks> <slow 0|1> <events> <seconds> <folder>` saves a backlog of `events`
//! events for each sink and prints the events a second that reach them; then the time of an
//! INSERT every 10 ms for `seconds`. With `slow` 1, one sink takes 100 ms an event.

#[path = "../support/mod.rs"]
pub mod support;

use std::path::Path;
use std::time::Duration;

use contextdb::{Database, Result};
use support::events::{INSERT_NOTE, connect, note, notes, route};
use support::{Fallible, line, milliseconds, percentile, timed};

#[global_allocator]
static ALLOCATOR: support::Counting = support::Counting;

/// Keeps a pace: waits out `time` on a channel that nobody sends to.
fn pause(time: Duration) {
    let (_keep, idle) = std::sync::mpsc::channel::<()>();
    let _ = idle.recv_timeout(time);
}

/// The two measurements of `count` connected sinks, the first taking 100 ms an event when `slow`:
/// a backlog of `events` events for each, then `seconds` of INSERTs beside them.
fn sinks(count: usize, slow: bool, events: i64, seconds: u64, folder: &Path) -> Fallible<()> {
    let db = Database::open(folder)?;
    notes(&db, 0..0)?;
    route(&db, count)?;
    for id in 0..events {
        db.execute(INSERT_NOTE, &note(id))?;
    }
    let name = format!("sinks_{count}{}", if slow { "_one_slow" } else { "" });
    backlog_rate(&db, &name, count, slow, events)?;
    insert_times(&db, &name, events..events + 100 * seconds as i64)?;
    Ok(db.close()?)
}

/// Connects the sinks and prints the events a second of the backlog that reach the quick ones.
fn backlog_rate(db: &Database, name: &str, count: usize, slow: bool, events: i64) -> Result<()> {
    let (sender, received) = std::sync::mpsc::channel();
    let quick = (count - usize::from(slow)) * events as usize;
    let (connected, drain) = timed(|| -> Result<()> {
        for n in 0..count {
            let sender = sender.clone();
            connect(db, n, move || match slow && n == 0 {
                true => pause(Duration::from_millis(100)),
                false => drop(sender.send(())),
            })?;
        }
        received.iter().take(quick).for_each(drop);
        Ok(())
    });
    connected?;
    let rate = quick as f64 / drain.as_secs_f64();
    line(&format!("{name}_events"), format!("{rate:.0}"), "events/s");
    Ok(())
}

/// Prints the time of one INSERT every 10 ms, one for each of `ids`.
fn insert_times(db: &Database, name: &str, ids: std::ops::Range<i64>) -> Result<()> {
    let mut inserts = Vec::new();
    for id in ids {
        let (done, time) = timed(|| db.execute(INSERT_NOTE, &note(id)));
        done?;
        inserts.push(time);
        pause(Duration::from_millis(10).saturating_sub(time));
    }
    for (at, share) in [("p50", 0.5), ("p95", 0.95)] {
        let value = milliseconds(percentile(&inserts, share));
        line(&format!("{name}_insert_{at}"), value, "ms");
    }
    Ok(())
}

fn main() -> Fallible<()> {
    let arguments = support::arguments();
    let arguments: Vec<&str> = arguments.iter().map(String::as_str).collect();
    match arguments.as_slice() {
        [count, slow, events, seconds, folder] => {
            let folder = Path::new(folder);
            support::must_be_empty(folder);
            let (events, seconds) = (events.parse()?, seconds.parse()?);
            sinks(count.parse()?, *slow == "1", events, seconds, folder)
        }
        _ => support::usage("sinks <sinks> <slow 0|1> <events> <seconds> <folder>"),
    }
}
