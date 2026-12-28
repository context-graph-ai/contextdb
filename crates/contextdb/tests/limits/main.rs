//! What is held stays within its limit: the memory of a statement and of a store, and the room
//! that a store takes on disk.

#[path = "../support/mod.rs"]
mod support;

mod alter;
mod background_jobs;
mod channel;
mod definitions;
mod disk_limit;
mod events {
    mod retention;
    mod show;
    mod sinks;
    mod triggers_and_delivery;
}
mod graph;
#[cfg(target_os = "linux")]
mod group_commit;
mod history;
mod large_values;
mod long_keys;
mod memory;
mod memory_ceiling;
mod peak_bytes;
mod performance_bars;
mod queries;
mod readers {
    mod cursor_limits;
    mod cursors;
    mod session_limits;
    mod sessions;
    mod tables;
}
mod rules;
mod statement_limits;
mod subscribers;
mod transactions;
mod updates;
mod vectors {
    mod index;
    mod inspection;
    mod maintenance;
    mod memory;
    mod reduced;
    mod search;
}
mod visibility {
    mod rows;
}
