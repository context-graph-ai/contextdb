//! What a program is told and finds stored: the right answer, and the right refusal.

#[path = "../support/mod.rs"]
mod support;

mod alter;
mod background_jobs;
mod best_match;
mod cancel;
mod channel;
mod clock;
mod declarations;
mod declared;
mod definitions;
mod diagnostics;
mod docs;
mod events {
    mod retention;
    mod saved;
    mod schedules;
    mod show;
    mod sinks;
    mod triggers_and_delivery;
}
mod explain;
mod graph;
#[cfg(target_os = "linux")]
mod group_commit;
mod history;
mod kept_counts;
mod large_value_updates;
mod large_values;
mod long_keys;
mod propagation;
mod purge;
mod purge_orders;
mod queries;
mod readers {
    mod cursors;
    mod progress;
    mod session_limits;
    mod sessions;
    mod snapshots;
    mod tables;
    mod writer_check;
}
mod refusal_details;
mod refusals;
mod row_guards;
mod row_versions;
mod rules;
mod schema_shared;
mod spilled_sorts;
mod sql;
mod statement_record;
mod store;
mod subscribers;
mod table_meta;
mod table_source;
mod transaction_numbers;
mod transactions;
mod updates;
mod values;
mod vectors {
    mod bound_find;
    mod index;
    mod inspection;
    mod maintenance;
    mod partitions;
    mod reduced;
    mod search;
    mod statements;
}
mod visibility {
    mod grants;
    mod rows;
    mod search;
}
mod writer_wait;
