//! How much work an operation does, in rows read, vectors compared, and bytes and pages read or
//! written. No test here reads a clock, so a count that grows fails on every machine.

#[path = "../support/mod.rs"]
mod support;

mod alter;
mod background_jobs;
mod counted_work;
mod cycle_work;
mod events {
    mod retention;
    mod show;
}
mod explain;
mod graph;
#[cfg(target_os = "linux")]
mod group_commit;
mod kept_counts;
mod long_keys;
mod performance_bars;
mod propagation;
mod readers {
    mod cursors;
    mod sessions;
}
mod store;
mod table_source;
mod updates;
mod vectors {
    mod exact_search;
    mod find_at_scale;
    mod index;
    mod inspection;
    mod maintenance;
    mod partitions;
    mod search;
    mod statements;
}
