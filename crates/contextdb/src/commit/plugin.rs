//! The carried host hooks, with the lean transaction's own change set.
use crate::types::CommitSource;
use crate::{ChangeSet, Error, Result};
use std::time::Duration;

/// The result of executing a submitted statement.
#[derive(Debug, Clone, PartialEq)]
pub enum QueryOutcome {
    Success { row_count: usize },
    Error { error: String },
}
/// Health reported by the installed host plug-in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PluginHealth {
    Healthy,
    Degraded(String),
    Unhealthy(String),
}
/// Hooks for an open store. A veto returns its original error.
pub trait DatabasePlugin: Send + Sync {
    /// Receives all changes in the transaction, including trigger writes,
    /// before final row checks. Return an error to roll back the entire write.
    fn before_commit(&self, _changes: &ChangeSet, _source: CommitSource) -> Result<()> {
        Ok(())
    }
    /// Receives the saved changes synchronously after the commit is durable on
    /// disk and other writers can proceed. This hook cannot undo the commit.
    fn after_commit(&self, _changes: &ChangeSet, _source: CommitSource) {}
    /// Reports a refused commit with its changes and refusal, also a `COMMIT` that was refused
    /// while it waited for its turn to write.
    fn commit_failed(&self, _changes: &ChangeSet, _source: CommitSource, _error: &Error) {}
    /// May refuse opening the store.
    fn on_open(&self) -> Result<()> {
        Ok(())
    }
    /// Runs once before storage closes. A storage error takes precedence
    /// over a hook error on explicit close. Drop ignores the hook result.
    fn on_close(&self) -> Result<()> {
        Ok(())
    }
    /// Receives the SQL that creates, changes or drops a schema object.
    /// Return an error to stop the statement before it changes the catalog.
    fn on_ddl(&self, _sql: &str) -> Result<()> {
        Ok(())
    }
    /// May refuse a statement, including a SQL function's statement.
    fn on_query(&self, _sql: &str) -> Result<()> {
        Ok(())
    }
    /// Reports the observed statement's outcome, including a query veto.
    fn post_query(&self, _sql: &str, _duration: Duration, _outcome: &QueryOutcome) {}
    /// Reports the installed plug-in's current health. Defaults to
    /// [`PluginHealth::Healthy`].
    fn health(&self) -> PluginHealth {
        PluginHealth::Healthy
    }
    /// Describes the installed plug-in to the host.
    fn describe(&self) -> serde_json::Value {
        serde_json::json!({})
    }
}
/// Default host plug-in; all hooks are no-ops.
pub struct CorePlugin;
impl DatabasePlugin for CorePlugin {}
