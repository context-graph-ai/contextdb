//! Shared by `behaviour/events/sinks.rs` and `limits/events/sinks.rs`.

use contextdb::Database;

pub fn sink_job(db: &Database, name: &str) -> contextdb::MaintenanceJob {
    db.maintenance_jobs()
        .unwrap()
        .iter()
        .find(|job| matches!(&job.job,contextdb::JobName::Sink{sink} if sink == name))
        .unwrap()
        .clone()
}

pub fn sink_state(db: &Database, name: &str) -> contextdb::JobState {
    sink_job(db, name).state
}
