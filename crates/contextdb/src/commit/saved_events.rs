//! The events a commit saves, and the old ones it deletes.

use super::disk_control::resolve_retention_size;
use super::*;
use crate::events;
use crate::settings::{EventInlineLimit, EventRetentionAge, EventRetentionSize};
use crate::sql::ast::NamedDeclaration::Sink;
use crate::store::{DELETE_BATCH_KEYS, Retention};
use crate::types::event::{Commit, CommitCause};

impl OpenStore {
    /// Stages the commit's statements, selected row or purge events, schedule tick and summary.
    /// A dropped table's saved row events go. The summary is the subscriber notice, and selected routes wake delivery. Bookkeeping
    /// saves a summary only when a route selects its rows.
    pub(super) fn stage_events_of_commit(
        &self,
        staged: &mut Staged,
        kind: CommitKind<'_>,
        cause: Option<CommitCause>,
    ) -> Result<StagedEvents> {
        let (changes, catalog, quota) = (&mut staged.changes, &staged.catalog, &staged.quota);
        if staged.kind == Staging::Schema {
            self.row_events(|saved| events::erase_table(changes, saved))?;
        }
        let event = events::summary(changes, catalog, staged.source)?;
        let at = system::now_millis(&*self.clock);
        let principal = kind.principal(&staged.reader);
        let commit = Commit::new(changes.commit_number(), at, principal, cause);
        if !matches!(kind, CommitKind::Bookkeeping | CommitKind::Refusals { .. }) {
            let declared = staged
                .declared
                .iter()
                .filter(|declaration| declaration.effect != CatalogEffect::Unchanged)
                .map(|declaration| events::RanDeclaration {
                    plan: &declaration.plan,
                    statement: &declaration.text,
                    replaced: declaration.effect == CatalogEffect::Replaced,
                });
            events::save_statements(changes, commit, declared)?;
        }
        let mut routed = if staged.erasing == Erasure::Purge {
            events::save_purges(changes, commit, catalog, quota)?
        } else if event.row_count != 0 {
            let inline = changes
                .effective(EventInlineLimit)?
                .map_or(Ceiling::Unlimited, Ceiling::Bytes);
            events::stage_row_events(changes, commit, catalog, quota, inline)?
        } else {
            false
        };
        let rows_routed = routed;
        if let CommitKind::Job(kind, name, count) = kind {
            routed |= events::save_job_event(changes, commit, catalog, kind, name, count, quota)?;
        }
        let summary_saved = kind != CommitKind::Bookkeeping || routed;
        if summary_saved {
            events::stage_commit_summary(changes, commit, &event)?;
        }
        Ok(StagedEvents {
            event,
            wakes_delivery: routed,
            rows_routed,
            at,
            summary_saved,
        })
    }

    /// Stages the first batch of events over the size limit, which goes with the write, and
    /// answers what the scan of old events knows once it is saved. A change of retention or disk
    /// limits leaves all the work to the job, and so does a commit that saves no summary.
    pub(super) fn stage_deletion_of_old_events_past_retention(
        &self,
        staged: &mut Staged,
        events: &StagedEvents,
    ) -> Result<Retention> {
        let (changes, catalog) = (&mut staged.changes, &staged.catalog);
        let mut scan = std::mem::take(&mut *locked(&self.old_event_scan));
        let mut tables = scan.row_events;
        if events.rows_routed
            && let Some(saved) = &mut tables
        {
            for table in changes.changed_tables() {
                *saved |= table.id.event_bit();
            }
        }
        // A settlement, seek or DROP can release a pin even in a bookkeeping commit.
        // A replaced declaration can also change which outstanding deliveries pin events.
        let size = changes.changed_setting(EventRetentionSize as usize);
        let age = changes.changed_setting(EventRetentionAge as usize);
        let settings_changed = size.is_some() || age.is_some();
        let replaced = staged.declared.iter().any(|decl| {
            decl.effect == CatalogEffect::Replaced
                && matches!(decl.plan, Plan::DeclareNamed(Sink(_), _))
        });
        if changes.retention_changed || settings_changed || replaced {
            scan = Retention::default();
        } else {
            for &id in &changes.released.events {
                scan.release(id);
            }
        }
        scan.row_events = tables;
        if !events.summary_saved {
            return Ok(scan);
        }
        scan.include_time(events.at);
        if settings_changed || changes.changed_setting(DiskLimit as usize).is_some() {
            changes.more_retention = Some(0);
            return Ok(scan);
        }
        let keep = resolve_retention_size(changes)?;
        let holds = |name: &str| {
            let sink = catalog.sink(name);
            sink.is_some_and(|(_, sink)| sink.holds_events_past_retention())
        };
        scan.cache(&self.quota);
        changes.stage_old_events_deletion(
            keep,
            DELETE_BATCH_KEYS,
            &mut scan,
            None,
            None,
            &holds,
        )?;
        Ok(scan)
    }

    /// Lends the cached set of tables that may have saved row events while the writer
    /// holds the commit lock.
    pub(crate) fn row_events<T>(&self, run: impl FnOnce(&mut Option<u128>) -> T) -> T {
        run(&mut locked(&self.old_event_scan).row_events)
    }
}

/// What staging a commit's events hands on to the rest of the commit.
pub(super) struct StagedEvents {
    /// The commit's summary, for the plug-in and subscribers.
    pub(super) event: CommitEvent,
    /// Whether a route selected an event the commit saved, so delivery has work to wake for.
    pub(super) wakes_delivery: bool,
    /// Whether a route selected an event of a changed row.
    pub(super) rows_routed: bool,
    /// When the commit saved its events.
    pub(super) at: i64,
    /// Whether the commit saved its summary, as every commit but an unrouted bookkeeping one
    /// does. Only such a commit deletes a batch of old events past retention.
    pub(super) summary_saved: bool,
}
